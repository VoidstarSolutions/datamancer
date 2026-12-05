//! The `yahoo` provider's behaviour, against local script servers. Timing
//! tests run on tokio's paused clock, which only the test advances (see
//! [`serve_script`]).

use std::time::Duration;

use datamancer_core::{
    Adjustment, AssetClass, Bar, BarInterval, Control, ControlKind, DisconnectCause, Error,
    EventKind, HistoryRequest, Instrument, MarketDataState, MarketEvent, Provider, Quantity,
    Surface, Timestamp,
};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use super::client::MIN_REQUEST_GAP;
use super::client::tests::{Script, Served, serve_script, serve_slow_script};
use super::*;

const AAPL: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/aapl_5d.json");
const SPY: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/spy_5d.json");
const BTC: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/btc_usd_5d.json");
const NOT_FOUND: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/not_found.json");

const SECOND: Duration = Duration::from_secs(1);

fn aapl() -> Instrument {
    yahoo_instrument(AssetClass::Equity, "AAPL")
}

fn spy() -> Instrument {
    yahoo_instrument(AssetClass::Etf, "SPY")
}

fn provider_at(base: &str, poll_secs: u64) -> YahooProvider {
    watched_at(
        base,
        SettingsSource::Static(YahooSettings::new(Duration::from_secs(poll_secs))),
    )
}

fn watched_at(base: &str, settings: SettingsSource<YahooSettings>) -> YahooProvider {
    YahooProvider::at(YahooProviderConfig { settings }, Url::parse(base).unwrap())
}

/// A provider asking `base` whose clock stands five minutes after the start
/// of the last day in the rollover fixture, when that answer was given.
fn provider_at_the_rollover(base: &str, poll_secs: u64) -> YahooProvider {
    let settings = SettingsSource::Static(YahooSettings::new(Duration::from_secs(poll_secs)));
    YahooProvider::clocked(
        YahooProviderConfig { settings },
        Url::parse(base).unwrap(),
        || Timestamp((1_796_342_400 + 300) * 1_000_000_000),
    )
}

/// `text` with the first number after `key` (searched from the first
/// `within`) set to `value`.
fn set_number(text: &str, within: &str, key: &str, value: i64) -> String {
    let from = text.find(within).unwrap();
    let start = from + text[from..].find(key).unwrap() + key.len();
    let len = text[start..].find(|c: char| !c.is_ascii_digit()).unwrap();
    format!("{}{value}{}", &text[..start], &text[start + len..])
}

fn leak(text: String) -> &'static [u8] {
    Box::leak(text.into_bytes().into_boxed_slice())
}

/// `body` with its `regularMarketTime` set to `secs` and its last row's
/// volume to `secs` units, so that its last bar has moved on with the time.
fn at_market_time(body: &[u8], secs: i64) -> &'static [u8] {
    let mut json: serde_json::Value = serde_json::from_slice(body).unwrap();
    let result = &mut json["chart"]["result"][0];
    result["meta"]["regularMarketTime"] = secs.into();
    let volumes = result["indicators"]["quote"][0]["volume"]
        .as_array_mut()
        .unwrap();
    *volumes.last_mut().unwrap() = secs.into();
    leak(json.to_string())
}

/// `body` with its `regularMarketTime` set to `secs` and its rows as they
/// were.
fn with_market_time(body: &[u8], secs: i64) -> &'static [u8] {
    let mut json: serde_json::Value = serde_json::from_slice(body).unwrap();
    json["chart"]["result"][0]["meta"]["regularMarketTime"] = secs.into();
    leak(json.to_string())
}

/// `body` with its `regularMarketTime` set to `secs` and its last row's
/// values all null, as Yahoo sends a day it has no values for yet.
fn with_last_row_null(body: &[u8], secs: i64) -> &'static [u8] {
    let mut json: serde_json::Value = serde_json::from_slice(body).unwrap();
    let result = &mut json["chart"]["result"][0];
    result["meta"]["regularMarketTime"] = secs.into();
    let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
    for column in quote.values_mut() {
        *column.as_array_mut().unwrap().last_mut().unwrap() = serde_json::Value::Null;
    }
    leak(json.to_string())
}

/// `body` with its regular session set to `[start, end)`, in seconds.
fn with_session(body: &[u8], start: i64, end: i64) -> &'static [u8] {
    let text = std::str::from_utf8(body).unwrap();
    let text = set_number(text, "\"regular\":{", "\"start\":", start);
    leak(set_number(&text, "\"regular\":{", "\"end\":", end))
}

/// `body` with a regular session long over.
fn closed(body: &[u8]) -> &'static [u8] {
    with_session(body, 1_000_000_000, 1_000_023_400)
}

/// `body` with a regular session open now and for decades.
fn open(body: &[u8]) -> &'static [u8] {
    with_session(body, 1_000_000_000, 4_000_000_000)
}

/// `body` with its `instrumentType` set to `kind`.
fn with_instrument_type(body: &[u8], kind: &str) -> &'static [u8] {
    let text = std::str::from_utf8(body).unwrap().replacen(
        "\"instrumentType\":\"EQUITY\"",
        &format!("\"instrumentType\":\"{kind}\""),
        1,
    );
    leak(text)
}

/// The fixture's market time.
const AAPL_TIME: i64 = 1_796_310_067;

/// Let every task run until it waits on the clock or on the network. The
/// local servers answer at once, so a handful of turns finishes a request
/// already answered.
async fn settle() {
    for _ in 0..100 {
        tokio::task::yield_now().await;
    }
}

/// Let the request gate's minimum gap pass, so the next call is not held
/// back by the one before.
async fn next_turn() {
    tokio::time::advance(MIN_REQUEST_GAP).await;
}

/// Everything already on the sink.
fn drain(rx: &mut mpsc::Receiver<MarketEvent>) -> Vec<MarketEvent> {
    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev);
    }
    events
}

fn control(ev: &MarketEvent) -> Option<&ControlKind> {
    match ev {
        MarketEvent::Control(Control { kind, .. }) => Some(kind),
        _ => None,
    }
}

fn bars(events: &[MarketEvent]) -> Vec<&Bar> {
    events
        .iter()
        .filter_map(|ev| match ev {
            MarketEvent::Bar(bar) => Some(bar),
            _ => None,
        })
        .collect()
}

fn disconnects(events: &[MarketEvent]) -> Vec<DisconnectCause> {
    events
        .iter()
        .filter_map(|ev| match control(ev) {
            Some(ControlKind::ProviderDisconnected { cause, .. }) => Some(*cause),
            _ => None,
        })
        .collect()
}

fn connects(events: &[MarketEvent]) -> usize {
    events
        .iter()
        .filter(|ev| matches!(control(ev), Some(ControlKind::ProviderConnected { .. })))
        .count()
}

fn states(events: &[MarketEvent]) -> Vec<MarketDataState> {
    events
        .iter()
        .filter_map(|ev| match control(ev) {
            Some(ControlKind::MarketDataState { state, .. }) => Some(*state),
            _ => None,
        })
        .collect()
}

/// The subscription errors in `events`, as `(symbol, message)`.
fn subscription_errors(events: &[MarketEvent]) -> Vec<(String, String)> {
    events
        .iter()
        .filter_map(|ev| match control(ev) {
            Some(ControlKind::ProviderError {
                provider,
                message,
                subscription: Some(sub),
                ..
            }) => {
                assert_eq!(provider, PROVIDER_ID);
                assert_eq!(sub.kind, DAILY);
                Some((sub.instrument.symbol().to_string(), message.clone()))
            }
            _ => None,
        })
        .collect()
}

/// How long, in real time, a test waits for a request it expects.
const REAL_WAIT: Duration = Duration::from_secs(5);

/// The next request the script server answers, waited for in real time: the
/// paused clock cannot time the wait out while the script holds its
/// auto-advance off, so a provider that stops asking fails the test here
/// instead of hanging it. Panics naming `expected` when none comes.
async fn served_as(script: &mut Script, expected: &str) -> Served {
    let deadline = std::time::Instant::now() + REAL_WAIT;
    loop {
        match script.served.try_recv() {
            Ok(served) => return served,
            Err(mpsc::error::TryRecvError::Empty) if std::time::Instant::now() < deadline => {
                tokio::task::yield_now().await;
            }
            Err(why) => panic!("expected {expected} within {REAL_WAIT:?} of real time: {why}"),
        }
    }
}

/// The next request the script server answers; see [`served_as`].
async fn served(script: &mut Script) -> Served {
    served_as(script, "a request").await
}

/// Advance the paused clock to `at`, then wait for the request the provider
/// makes there and for the provider to finish with its answer, returning the
/// request's head. Panics if the request was made at another time, or not
/// at all.
async fn request_at(script: &mut Script, at: Instant) -> String {
    tokio::time::advance(at.saturating_duration_since(Instant::now())).await;
    let served = served_as(script, &format!("a request at {at:?}")).await;
    settle().await;
    assert_eq!(
        served.at.duration_since(at),
        Duration::ZERO,
        "request made {:?} after the expected time",
        served.at.duration_since(at)
    );
    served.head
}

/// Advance the paused clock to `at` and assert no request was made on the way.
async fn quiet_until(script: &mut Script, at: Instant) {
    tokio::time::advance(at.saturating_duration_since(Instant::now())).await;
    settle().await;
    assert!(
        script.served.try_recv().is_err(),
        "no request before {at:?}"
    );
}

/// The symbol a request head asks for.
fn asked(head: &str) -> &str {
    let path = head.split(' ').nth(1).unwrap();
    path.trim_start_matches("/v8/finance/chart/")
        .split('?')
        .next()
        .unwrap()
}

#[test]
fn supports_only_daily_bars_on_both_surfaces() {
    let provider = provider_at("http://127.0.0.1:1", 10);
    for surface in [Surface::Live, Surface::History] {
        for inst in [
            aapl(),
            spy(),
            yahoo_instrument(AssetClass::Crypto, "ANYTHING-USD"),
        ] {
            for kind in EventKind::enumerate() {
                assert_eq!(
                    provider.supports(&inst, kind, surface),
                    kind == DAILY,
                    "{kind:?} on {surface:?} for {inst}"
                );
            }
        }
    }
}

#[test]
fn data_notes_disclose_the_source_and_the_missing_fields() {
    let provider = provider_at("http://127.0.0.1:1", 10);
    let notes = provider.data_notes();
    let note = |class, kind, surface| {
        let found: Vec<_> = notes
            .iter()
            .filter(|n| n.asset_class == class && n.kind == kind && n.surface == surface)
            .map(|n| n.text.as_str())
            .collect();
        assert_eq!(
            found.len(),
            1,
            "one note for {class:?} {kind:?} {surface:?}"
        );
        found[0]
    };
    for class in [AssetClass::Equity, AssetClass::Etf, AssetClass::Crypto] {
        for surface in [Surface::Live, Surface::History] {
            let source = "Unofficial Yahoo Finance data, polled and delayed. Not for trading \
                          decisions.";
            let daily = note(class, DAILY, surface);
            if class == AssetClass::Crypto {
                assert_eq!(
                    daily,
                    format!(
                        "{source} Crypto daily bars carry no volume: Yahoo reports it in US \
                         dollars, not coins."
                    )
                );
                assert!(!daily.contains("adjusted"), "{daily}");
            } else {
                assert_eq!(daily, format!("{source} Daily bars are split-adjusted."));
            }
            for kind in [EventKind::Trade, EventKind::Quote] {
                assert_eq!(
                    note(class, kind, surface),
                    "Yahoo Finance reports no last-trade size and no bid or ask here; \
                     use the daily bar."
                );
            }
        }
    }
}

#[test]
fn a_disabled_source_is_not_enabled() {
    let (tx, rx) = watch::channel(None);
    let provider = YahooProvider::new(YahooProviderConfig {
        settings: SettingsSource::Watch(rx),
    });
    assert!(!provider.enabled());
    tx.send(Some(YahooSettings::default())).unwrap();
    assert!(provider.enabled());
    assert!(YahooProvider::new(YahooProviderConfig::default()).enabled());
}

#[test]
fn settings_default_to_ten_seconds_with_a_five_second_floor() {
    assert_eq!(
        YahooSettings::default().poll_interval(),
        Duration::from_secs(10)
    );
    assert_eq!(YahooSettings::MIN_POLL_INTERVAL, Duration::from_secs(5));
    assert_eq!(
        YahooSettings::new(Duration::from_secs(1)).poll_interval(),
        YahooSettings::MIN_POLL_INTERVAL
    );
    assert_eq!(
        YahooProvider::new(YahooProviderConfig::default())
            .client
            .base()
            .as_str(),
        "https://query1.finance.yahoo.com/"
    );
}

#[tokio::test]
async fn starter_list_holds_the_twelve_starter_symbols() {
    let provider = provider_at("http://127.0.0.1:1", 10);
    let entries = provider.list_instruments().await.unwrap();
    let want = [
        ("AAPL", AssetClass::Equity),
        ("MSFT", AssetClass::Equity),
        ("NVDA", AssetClass::Equity),
        ("AMZN", AssetClass::Equity),
        ("GOOGL", AssetClass::Equity),
        ("TSLA", AssetClass::Equity),
        ("SPY", AssetClass::Etf),
        ("QQQ", AssetClass::Etf),
        ("IWM", AssetClass::Etf),
        ("GLD", AssetClass::Etf),
        ("BTC-USD", AssetClass::Crypto),
        ("ETH-USD", AssetClass::Crypto),
    ];
    for (symbol, class) in want {
        assert!(
            entries
                .iter()
                .any(|e| e.instrument.symbol() == symbol && e.instrument.asset_class() == class),
            "{symbol} as {class:?}"
        );
    }
    let mut symbols: Vec<_> = entries.iter().map(|e| e.instrument.symbol()).collect();
    symbols.sort_unstable();
    let total = symbols.len();
    symbols.dedup();
    assert_eq!(symbols.len(), total, "no symbol repeats");
    assert!(
        entries
            .iter()
            .all(|e| e.instrument.provider().as_str() == PROVIDER_ID)
    );
}

#[tokio::test]
async fn capabilities_take_yahoos_class_or_none() {
    let script = serve_script(vec![
        (200, AAPL),
        (200, SPY),
        (200, with_instrument_type(AAPL, "MUTUALFUND")),
        (404, NOT_FOUND),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    // The class asked with is a placeholder; Yahoo's class wins.
    let asked = yahoo_instrument(AssetClass::Crypto, "AAPL");
    let entry = provider.capabilities(&asked).await.unwrap().unwrap();
    assert_eq!(entry.instrument, aapl());
    let entry = provider.capabilities(&spy()).await.unwrap().unwrap();
    assert_eq!(entry.instrument.asset_class(), AssetClass::Etf);
    assert!(provider.capabilities(&aapl()).await.unwrap().is_none());
    assert!(provider.capabilities(&aapl()).await.unwrap().is_none());
}

#[tokio::test]
async fn capabilities_report_a_refusal_other_than_not_found_in_yahoos_words() {
    let refused = leak(
        std::str::from_utf8(NOT_FOUND)
            .unwrap()
            .replacen("\"Not Found\"", "\"Bad Request\"", 1)
            .replacen(
                "No data found, symbol may be delisted",
                "Invalid input - range is not valid",
                1,
            ),
    );
    assert_ne!(refused, NOT_FOUND, "fixture carries the code");
    let script = serve_script(vec![(400, refused), (404, NOT_FOUND)]).await;
    let provider = provider_at(&script.base, 10);
    let err = provider.capabilities(&aapl()).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("Invalid input - range is not valid"),
        "{err:?}"
    );
    assert!(provider.capabilities(&aapl()).await.unwrap().is_none());
}

#[tokio::test]
async fn latest_is_the_last_bar_stamped_at_its_start() {
    let script = serve_script(vec![(200, AAPL)]).await;
    let provider = provider_at(&script.base, 10);
    let Some(MarketEvent::Bar(bar)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    let chart = chart::parse_chart(AAPL, wall_clock_ts()).unwrap();
    let last = chart.bars.last().unwrap();
    assert_eq!(bar.source_ts, last.start);
    assert_eq!(bar.close, last.close);
    assert_eq!(bar.instrument, aapl());
    assert_eq!(bar.interval, BarInterval::OneDay);
}

#[tokio::test]
async fn latest_is_the_most_recent_bar_whatever_order_yahoos_rows_come_in() {
    let mut json: serde_json::Value = serde_json::from_slice(AAPL).unwrap();
    let result = &mut json["chart"]["result"][0];
    result["timestamp"].as_array_mut().unwrap().reverse();
    let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
    for column in quote.values_mut() {
        column.as_array_mut().unwrap().reverse();
    }
    let newest_first = leak(json.to_string());
    let most_recent = chart::parse_chart(AAPL, wall_clock_ts())
        .unwrap()
        .bars
        .pop()
        .unwrap();

    let script = serve_script(vec![(200, newest_first)]).await;
    let provider = provider_at(&script.base, 10);
    let Some(MarketEvent::Bar(bar)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    assert_eq!(bar.source_ts, most_recent.start);
}

#[tokio::test]
async fn fetch_history_sends_split_adjusted_daily_bars_in_order() {
    let mut script = serve_script(vec![(200, AAPL)]).await;
    let provider = provider_at(&script.base, 10);
    let from = Timestamp(1_795_000_000_000_000_000);
    let to = Timestamp(1_797_000_000_000_000_000);
    let (tx, mut rx) = mpsc::channel(64);
    provider
        .fetch_history(
            HistoryRequest {
                instrument: aapl(),
                kind: DAILY,
                from,
                to,
                adjustment: Adjustment::Split,
            },
            tx,
        )
        .await
        .unwrap();
    let head = served(&mut script).await.head;
    assert!(head.contains("period1=1795000000"), "{head}");
    assert!(head.contains("period2=1797000000"), "{head}");
    let events = drain(&mut rx);
    let got = bars(&events);
    assert_eq!(got.len(), 5);
    assert!(got.windows(2).all(|w| w[0].source_ts < w[1].source_ts));
}

#[tokio::test]
async fn fetch_history_refuses_other_kinds() {
    let provider = provider_at("http://127.0.0.1:1", 10);
    for kind in [EventKind::Trade, EventKind::Bar(BarInterval::OneMinute)] {
        let (tx, _rx) = mpsc::channel(1);
        let err = provider
            .fetch_history(history(aapl(), kind, Adjustment::Split), tx)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::UnsupportedEventKind {
                    surface: Surface::History,
                    ..
                }
            ),
            "{kind:?}: {err:?}"
        );
    }
}

/// A daily history request over the fixtures' days.
fn history(instrument: Instrument, kind: EventKind, adjustment: Adjustment) -> HistoryRequest {
    HistoryRequest {
        instrument,
        kind,
        from: Timestamp(1_795_000_000_000_000_000),
        to: Timestamp(1_797_000_000_000_000_000),
        adjustment,
    }
}

/// Whether `err` is the refusal of an adjustment other than split.
fn is_split_only_refusal(err: &Error) -> bool {
    matches!(
        err,
        Error::Provider { provider, message }
            if provider == PROVIDER_ID
                && message.contains("split-adjusted only")
                && message.contains("Adjustment::Split")
    )
}

#[tokio::test]
async fn stock_history_refuses_other_adjustments() {
    let mut script = serve_script(vec![(200, AAPL), (200, AAPL), (200, AAPL), (200, SPY)]).await;
    let provider = provider_at(&script.base, 10);
    for inst in [aapl(), spy()] {
        for adjustment in [Adjustment::All, Adjustment::Raw, Adjustment::Dividend] {
            let (tx, _rx) = mpsc::channel(64);
            let err = provider
                .fetch_history(history(inst.clone(), DAILY, adjustment), tx)
                .await
                .unwrap_err();
            assert!(
                is_split_only_refusal(&err),
                "{inst} at {adjustment:?}: {err:?}"
            );
            assert_eq!(asked(&served(&mut script).await.head), inst.symbol());
        }
    }
}

#[tokio::test]
async fn crypto_history_takes_any_adjustment() {
    let script = serve_script(vec![(200, BTC)]).await;
    let provider = provider_at(&script.base, 10);
    let btc = yahoo_instrument(AssetClass::Crypto, "BTC-USD");
    for adjustment in [Adjustment::All, Adjustment::Raw, Adjustment::Split] {
        let (tx, mut rx) = mpsc::channel(64);
        provider
            .fetch_history(history(btc.clone(), DAILY, adjustment), tx)
            .await
            .unwrap();
        assert!(!bars(&drain(&mut rx)).is_empty(), "{adjustment:?}");
    }
}

#[tokio::test]
async fn a_placeholder_class_is_decided_on_yahoos_class() {
    let mut script = serve_script(vec![(200, AAPL), (200, AAPL), (200, BTC)]).await;
    let provider = provider_at(&script.base, 10);
    for asked in [
        yahoo_instrument(AssetClass::Crypto, "AAPL"),
        yahoo_instrument(AssetClass::Future, "AAPL"),
    ] {
        let (tx, mut rx) = mpsc::channel(64);
        let err = provider
            .fetch_history(history(asked.clone(), DAILY, Adjustment::All), tx)
            .await
            .unwrap_err();
        assert!(is_split_only_refusal(&err), "{asked}: {err:?}");
        assert!(drain(&mut rx).is_empty());
        served(&mut script).await;
    }
    let (tx, mut rx) = mpsc::channel(64);
    provider
        .fetch_history(
            history(
                yahoo_instrument(AssetClass::Future, "BTC-USD"),
                DAILY,
                Adjustment::All,
            ),
            tx,
        )
        .await
        .unwrap();
    assert!(!bars(&drain(&mut rx)).is_empty());
}

#[tokio::test]
async fn crypto_history_under_the_equity_placeholder_takes_any_adjustment() {
    let script = serve_script(vec![(200, BTC)]).await;
    let provider = provider_at(&script.base, 10);
    let asked = yahoo_instrument(AssetClass::Equity, "BTC-USD");
    let (tx, mut rx) = mpsc::channel(64);
    let result = provider
        .fetch_history(history(asked, DAILY, Adjustment::All), tx)
        .await;
    assert!(result.is_ok(), "crypto history refused: {result:?}");
    assert!(!bars(&drain(&mut rx)).is_empty());
}

/// The positions in `events` of `instrument`'s `SubscriptionChanged`,
/// its `MarketDataState` (which must be `state`) and its bar.
fn subscribe_order(
    events: &[MarketEvent],
    instrument: &Instrument,
    want: MarketDataState,
) -> (usize, usize, usize) {
    let changed = events
        .iter()
        .position(|ev| {
            matches!(
                control(ev),
                Some(ControlKind::SubscriptionChanged { provider, instrument: i, kind, active: true })
                    if provider == PROVIDER_ID && i == instrument && *kind == DAILY
            )
        })
        .expect("SubscriptionChanged");
    let state = events
        .iter()
        .position(|ev| {
            matches!(
                control(ev),
                Some(ControlKind::MarketDataState { instrument: i, kind, state })
                    if i == instrument && *kind == DAILY && *state == want
            )
        })
        .expect("MarketDataState");
    let bar = events
        .iter()
        .position(|ev| matches!(ev, MarketEvent::Bar(bar) if bar.instrument == *instrument))
        .expect("the last bar");
    (changed, state, bar)
}

#[tokio::test(start_paused = true)]
async fn subscribe_sends_the_change_the_state_and_the_last_bar() {
    let script = serve_script(vec![(200, open(AAPL)), (200, closed(SPY))]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();

    handle.subscribe(aapl(), DAILY).await.unwrap();
    let events = drain(&mut rx);
    let (changed, state, bar) = subscribe_order(&events, &aapl(), MarketDataState::Delayed);
    assert!(changed < state && state < bar, "{events:?}");
    let last = chart::parse_chart(AAPL, wall_clock_ts())
        .unwrap()
        .bars
        .pop()
        .unwrap();
    assert_eq!(bars(&events)[0].source_ts, last.start);

    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    let events = drain(&mut rx);
    let (changed, state, bar) = subscribe_order(&events, &spy(), MarketDataState::DelayedFrozen);
    assert!(changed < state && state < bar, "{events:?}");
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_state_is_sent_only_when_it_changes() {
    let mut script = serve_script(vec![
        (200, open(AAPL)),
        (200, open(AAPL)),
        (200, closed(AAPL)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    assert_eq!(states(&drain(&mut rx)), [MarketDataState::Delayed]);
    let t0 = Instant::now();
    request_at(&mut script, t0 + 10 * SECOND).await;
    assert!(drain(&mut rx).is_empty());
    request_at(&mut script, t0 + 20 * SECOND).await;
    assert_eq!(states(&drain(&mut rx)), [MarketDataState::DelayedFrozen]);
    request_at(&mut script, t0 + 30 * SECOND).await;
    assert!(drain(&mut rx).is_empty());
    assert!(handle.close().await.is_ok());
}

#[test]
fn a_stock_is_delayed_only_inside_its_session_with_yahoos_time_in_it() {
    use MarketDataState::{Delayed, DelayedFrozen};
    let session = (Timestamp(100), Timestamp(200));
    // (market time, now, state), for every class but crypto.
    let table = [
        (150, 99, DelayedFrozen),
        (100, 100, Delayed),
        (150, 199, Delayed),
        (150, 200, DelayedFrozen),
        // The clock is inside the window but Yahoo's time is from before
        // the session: the market has not opened today.
        (99, 150, DelayedFrozen),
        (50, 199, DelayedFrozen),
    ];
    for class in [Some(AssetClass::Equity), Some(AssetClass::Etf), None] {
        for (market, now, want) in table {
            assert_eq!(
                data_state(class, session, Timestamp(market), Timestamp(now)),
                want,
                "{class:?} market time {market} at {now}"
            );
        }
    }
}

#[test]
fn crypto_is_always_delayed() {
    let session = (Timestamp(100), Timestamp(200));
    for (market, now) in [(150, 99), (100, 100), (150, 200), (99, 150), (50, 10_000)] {
        assert_eq!(
            data_state(
                Some(AssetClass::Crypto),
                session,
                Timestamp(market),
                Timestamp(now)
            ),
            MarketDataState::Delayed,
            "market time {market} at {now}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn subscribe_to_an_unknown_symbol_fails_in_yahoos_words() {
    let script = serve_script(vec![(404, NOT_FOUND), (200, SPY)]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let nope = yahoo_instrument(AssetClass::Equity, "NOPE");
    let err = handle.subscribe(nope.clone(), DAILY).await.unwrap_err();
    assert!(
        err.to_string()
            .contains("No data found, symbol may be delisted"),
        "{err}"
    );
    assert!(drain(&mut rx).is_empty(), "nothing sent for a refused pair");
    handle.unsubscribe(nope, DAILY).await.unwrap();
    assert!(
        drain(&mut rx).is_empty(),
        "nothing sent for a pair not held"
    );
    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    assert_eq!(bars(&drain(&mut rx)).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn polling_spaces_symbols_across_the_interval_and_sends_only_newer_bars() {
    let later = at_market_time(AAPL, AAPL_TIME + 60);
    let mut script = serve_script(vec![
        (200, AAPL),
        (200, SPY),
        (200, AAPL),
        (200, SPY),
        (200, later),
        (200, SPY),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    for _ in 0..2 {
        served(&mut script).await;
    }
    drain(&mut rx);

    // One round every ten seconds, the two symbols five seconds apart.
    quiet_until(&mut script, t0 + 9 * SECOND).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    quiet_until(&mut script, t0 + 14 * SECOND).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 15 * SECOND).await),
        "SPY"
    );
    assert!(drain(&mut rx).is_empty(), "no newer bar, no changed state");

    assert_eq!(
        asked(&request_at(&mut script, t0 + 20 * SECOND).await),
        "AAPL"
    );
    let events = drain(&mut rx);
    assert_eq!(bars(&events).len(), 1, "AAPL's market time advanced");
    assert!(states(&events).is_empty(), "the state did not change");
    assert_eq!(
        asked(&request_at(&mut script, t0 + 25 * SECOND).await),
        "SPY"
    );
    assert!(drain(&mut rx).is_empty());
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_bar_already_sent_is_not_sent_again_while_todays_row_is_empty() {
    let mut script = serve_script(vec![
        (200, with_last_row_null(AAPL, AAPL_TIME)),
        (200, with_last_row_null(AAPL, AAPL_TIME + 60)),
        (200, with_last_row_null(AAPL, AAPL_TIME + 120)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    let first: Vec<Bar> = bars(&events).into_iter().cloned().collect();
    assert_eq!(first.len(), 1, "the subscribe sends the last bar Yahoo has");

    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 20 * SECOND).await;
    let events = drain(&mut rx);
    let again: Vec<&Bar> = bars(&events);
    assert!(
        again.is_empty(),
        "the same bar (source_ts {:?}) was sent {} more time(s): {again:?}",
        first[0].source_ts,
        again.len()
    );
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn an_older_bar_is_never_sent_after_a_newer_one_nor_the_same_bar_twice() {
    let mut script = serve_script(vec![
        (200, AAPL),
        (200, with_last_row_null(AAPL, AAPL_TIME + 60)),
        (200, with_market_time(AAPL, AAPL_TIME + 120)),
        (200, at_market_time(AAPL, AAPL_TIME + 180)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    let today: Bar = bars(&events)[0].clone();

    // Yahoo's time moves on, but today's row is empty in this answer.
    request_at(&mut script, t0 + 10 * SECOND).await;
    let events = drain(&mut rx);
    assert!(bars(&events).is_empty(), "an earlier day's bar was sent");

    // Today's row is back, unchanged from the bar already sent.
    request_at(&mut script, t0 + 20 * SECOND).await;
    let events = drain(&mut rx);
    assert!(bars(&events).is_empty(), "today's bar was sent again");

    // Today's row has changed.
    request_at(&mut script, t0 + 30 * SECOND).await;
    let events = drain(&mut rx);
    let changed = bars(&events);
    assert_eq!(changed.len(), 1);
    assert_eq!(changed[0].source_ts, today.source_ts);
    assert_ne!(changed[0].volume, today.volume);
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_failed_fetch_for_one_symbol_does_not_stop_the_others() {
    let mut script = serve_script(vec![
        (200, AAPL),
        (200, SPY),
        (500, b""),
        (200, at_market_time(SPY, AAPL_TIME + 600)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    for _ in 0..2 {
        served(&mut script).await;
    }
    drain(&mut rx);
    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 15 * SECOND).await;
    let events = drain(&mut rx);
    let got = bars(&events);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].instrument, spy());
    assert!(disconnects(&events).is_empty());
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_symbol_failing_alone_is_reported_once_per_failure_and_told_unknown() {
    let spy_at = |n: i64| at_market_time(SPY, AAPL_TIME + n * 60);
    let mut script = serve_script(vec![
        (200, open(AAPL)),
        (200, SPY),
        (500, b""),
        (200, spy_at(1)),
        (500, b""),
        (200, spy_at(2)),
        (200, b"<html>"),
        (200, spy_at(3)),
        (200, open(AAPL)),
        (200, spy_at(4)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    for _ in 0..2 {
        served(&mut script).await;
    }
    drain(&mut rx);
    let aapl_states = |events: &[MarketEvent]| {
        events
            .iter()
            .filter_map(|ev| match control(ev) {
                Some(ControlKind::MarketDataState {
                    instrument, state, ..
                }) if *instrument == aapl() => Some(*state),
                _ => None,
            })
            .collect::<Vec<_>>()
    };

    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 15 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(
        subscription_errors(&events),
        [("AAPL".to_string(), "yahoo answered HTTP 500".to_string())]
    );
    assert_eq!(aapl_states(&events), [MarketDataState::Unknown]);
    assert_eq!(bars(&events).len(), 1, "SPY still comes through");
    assert!(disconnects(&events).is_empty());

    // The same failure again says nothing more.
    request_at(&mut script, t0 + 20 * SECOND).await;
    request_at(&mut script, t0 + 25 * SECOND).await;
    let events = drain(&mut rx);
    assert!(subscription_errors(&events).is_empty(), "{events:?}");
    assert!(aapl_states(&events).is_empty());

    // A different failure is reported; the state is already Unknown.
    request_at(&mut script, t0 + 30 * SECOND).await;
    request_at(&mut script, t0 + 35 * SECOND).await;
    let events = drain(&mut rx);
    let errors = subscription_errors(&events);
    assert_eq!(errors.len(), 1, "{events:?}");
    assert!(errors[0].1.contains("malformed"), "{errors:?}");
    assert!(aapl_states(&events).is_empty());

    // A success restores the state.
    request_at(&mut script, t0 + 40 * SECOND).await;
    request_at(&mut script, t0 + 45 * SECOND).await;
    let events = drain(&mut rx);
    assert!(subscription_errors(&events).is_empty());
    assert_eq!(aapl_states(&events), [MarketDataState::Delayed]);
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_pair_failing_again_after_a_resubscribe_is_reported_again() {
    let mut script = serve_script(vec![
        (200, open(AAPL)),
        (404, NOT_FOUND),
        (200, open(AAPL)),
        (404, NOT_FOUND),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    assert_eq!(states(&drain(&mut rx)), [MarketDataState::Delayed]);

    request_at(&mut script, t0 + 10 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(subscription_errors(&events).len(), 1);
    assert_eq!(states(&events), [MarketDataState::Unknown]);

    // The re-subscribe's fetch succeeds.
    tokio::time::advance(SECOND).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    assert_eq!(states(&drain(&mut rx)), [MarketDataState::Delayed]);

    request_at(&mut script, t0 + 20 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(states(&events), [MarketDataState::Unknown], "{events:?}");
    assert_eq!(subscription_errors(&events).len(), 1, "{events:?}");
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_yahoo_refusal_for_the_only_symbol_is_not_a_disconnect() {
    let mut script = serve_script(vec![(200, AAPL), (404, NOT_FOUND)]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    drain(&mut rx);
    let t0 = Instant::now();
    for round in 1..=5 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
    }
    let events = drain(&mut rx);
    assert!(disconnects(&events).is_empty(), "Yahoo answered every time");
    assert_eq!(
        subscription_errors(&events),
        [(
            "AAPL".to_string(),
            "yahoo chart: Not Found: No data found, symbol may be delisted".to_string()
        )]
    );
    assert_eq!(states(&events), [MarketDataState::Unknown]);
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_doubles_the_interval_up_to_five_minutes_until_a_round_succeeds() {
    let mut answers = vec![(200, AAPL)];
    answers.extend([(429, &b"Too Many Requests"[..]); 7]);
    answers.push((200, AAPL));
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let (tx, _rx) = mpsc::channel(256);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let mut at = Instant::now();
    // The interval a round is due at: the base, doubled after each rate
    // limit up to five minutes, then the base again once a round succeeds.
    for gap in [10, 20, 40, 80, 160, 300, 300, 300, 10, 10] {
        quiet_until(&mut script, at + (gap - 1) * SECOND).await;
        at += gap * SECOND;
        request_at(&mut script, at).await;
    }
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn three_failed_rounds_disconnect_then_recover() {
    let mut script = serve_script(vec![
        (200, closed(AAPL)),
        (429, b"Too Many Requests"),
        (500, b""),
        (200, b"<html>"),
        (200, at_market_time(closed(AAPL), AAPL_TIME + 86_400)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let subscribed = drain(&mut rx);
    assert_eq!(
        connects(&subscribed),
        1,
        "the first subscribe tells the sink"
    );
    let t0 = Instant::now();

    // 429 at 10 s doubles the interval to 20 s; the 500 and the HTML follow.
    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 30 * SECOND).await;
    assert!(drain(&mut rx).is_empty(), "two failed rounds say nothing");
    request_at(&mut script, t0 + 50 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(disconnects(&events), [DisconnectCause::Error]);
    let reason = events.iter().find_map(|ev| match control(ev) {
        Some(ControlKind::ProviderDisconnected { reason, .. }) => Some(reason.clone()),
        _ => None,
    });
    assert!(
        reason.as_deref().is_some_and(|r| r.contains("malformed")),
        "the last error's text: {reason:?}"
    );
    assert_eq!(states(&events), [MarketDataState::Unknown]);

    // The good answer reconnects, restores the interval and sends the bar.
    request_at(&mut script, t0 + 70 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(connects(&events), 1);
    assert!(disconnects(&events).is_empty());
    assert_eq!(bars(&events).len(), 1);
    assert_eq!(states(&events), [MarketDataState::DelayedFrozen]);
    request_at(&mut script, t0 + 80 * SECOND).await;
    assert!(drain(&mut rx).is_empty());
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn disabling_stops_polling_and_reenabling_resumes() {
    let mut script = serve_script(vec![
        (200, AAPL),
        (200, at_market_time(AAPL, AAPL_TIME + 60)),
    ])
    .await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    drain(&mut rx);

    settings_tx.send(None).unwrap();
    settle().await;
    let events = drain(&mut rx);
    assert_eq!(disconnects(&events), [DisconnectCause::Disabled]);
    assert_eq!(states(&events), [MarketDataState::Unknown]);
    quiet_until(&mut script, Instant::now() + 60 * SECOND).await;
    assert!(matches!(
        handle.subscribe(spy(), DAILY).await,
        Err(Error::ProviderDisabled { .. })
    ));
    assert!(drain(&mut rx).is_empty(), "one disabled disconnect");

    settings_tx.send(Some(YahooSettings::default())).unwrap();
    settle().await;
    let resumed = Instant::now();
    request_at(&mut script, resumed + 10 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(connects(&events), 1);
    assert_eq!(bars(&events).len(), 1);
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn an_interval_below_the_floor_is_raised_to_it() {
    let mut script = serve_script(vec![(200, AAPL)]).await;
    let provider = provider_at(&script.base, 1);
    let (tx, _rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let t0 = Instant::now();
    quiet_until(&mut script, t0 + 4 * SECOND).await;
    request_at(&mut script, t0 + 5 * SECOND).await;
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_huge_poll_interval_does_not_end_the_poll_task() {
    let mut script = serve_script(vec![(200, AAPL)]).await;
    let provider = watched_at(
        &script.base,
        SettingsSource::Static(YahooSettings::new(Duration::MAX)),
    );
    let (tx, _rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    settle().await;
    let task = provider.poller.take_task().unwrap();
    assert!(
        !task.is_finished(),
        "the poll task ended with a live handle: {:?}",
        task.await
    );
    assert!(handle.unsubscribe(aapl(), DAILY).await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn the_loop_reads_the_interval_each_round() {
    let mut script = serve_script(vec![(200, AAPL)]).await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (tx, _rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let t0 = Instant::now();
    request_at(&mut script, t0 + 10 * SECOND).await;
    settings_tx
        .send(Some(YahooSettings::new(Duration::from_secs(30))))
        .unwrap();
    quiet_until(&mut script, t0 + 39 * SECOND).await;
    request_at(&mut script, t0 + 40 * SECOND).await;
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn unsubscribe_ends_the_pair_and_close_drops_the_sink() {
    let mut script = serve_script(vec![(200, AAPL)]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    drain(&mut rx);
    handle.unsubscribe(aapl(), EventKind::Trade).await.unwrap();
    assert!(drain(&mut rx).is_empty(), "the daily pair stays active");
    handle.unsubscribe(aapl(), DAILY).await.unwrap();
    assert!(matches!(
        drain(&mut rx).as_slice(),
        [ev] if matches!(
            control(ev),
            Some(ControlKind::SubscriptionChanged { active: false, .. })
        )
    ));
    handle.unsubscribe(aapl(), DAILY).await.unwrap();
    assert!(
        drain(&mut rx).is_empty(),
        "a second unsubscribe sends nothing"
    );
    quiet_until(&mut script, Instant::now() + 60 * SECOND).await;

    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    drain(&mut rx);
    handle.close().await.unwrap();
    let tail = drain(&mut rx);
    assert!(
        matches!(
            tail.as_slice(),
            [ev] if matches!(
                control(ev),
                Some(ControlKind::SubscriptionChanged { active: false, .. })
            )
        ),
        "{tail:?}"
    );
    assert!(rx.recv().await.is_none(), "close drops the sink");
}

#[tokio::test]
async fn a_disabled_provider_refuses_its_calls() {
    let (_tx, rx) = watch::channel(None);
    let provider = watched_at("http://127.0.0.1:1", SettingsSource::Watch(rx));
    let (sink, _events) = mpsc::channel(1);
    let request = HistoryRequest {
        instrument: aapl(),
        kind: DAILY,
        from: Timestamp(0),
        to: Timestamp(1),
        adjustment: Adjustment::Split,
    };
    assert!(matches!(
        provider.fetch_history(request, sink).await,
        Err(Error::ProviderDisabled { .. })
    ));
    assert!(matches!(
        provider.latest(&aapl(), DAILY).await,
        Err(Error::ProviderDisabled { .. })
    ));
    let (sink, _events) = mpsc::channel(1);
    let handle = provider.start_live(sink).await.unwrap();
    assert!(matches!(
        handle.subscribe(aapl(), DAILY).await,
        Err(Error::ProviderDisabled { .. })
    ));
}

#[tokio::test(start_paused = true)]
async fn crypto_bars_come_through_with_no_volume() {
    let script = serve_script(vec![(200, BTC), (200, BTC), (200, closed(BTC))]).await;
    let provider = provider_at(&script.base, 10);
    let btc = yahoo_instrument(AssetClass::Crypto, "BTC-USD");

    let Some(MarketEvent::Bar(latest)) = provider.latest(&btc, DAILY).await.unwrap() else {
        panic!("a bar");
    };
    assert_eq!(latest.volume, Quantity::ZERO);

    next_turn().await;
    let (tx, mut rx) = mpsc::channel(64);
    provider
        .fetch_history(
            HistoryRequest {
                instrument: btc.clone(),
                kind: DAILY,
                from: Timestamp(1_795_000_000_000_000_000),
                to: Timestamp(1_797_000_000_000_000_000),
                adjustment: Adjustment::Split,
            },
            tx,
        )
        .await
        .unwrap();
    let history = drain(&mut rx);
    let history = bars(&history);
    assert!(!history.is_empty());
    assert!(history.iter().all(|bar| bar.volume == Quantity::ZERO));

    next_turn().await;
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(btc, DAILY).await.unwrap();
    let live = drain(&mut rx);
    assert_eq!(
        states(&live),
        [MarketDataState::Delayed],
        "a market that never closes, whatever Yahoo's session says"
    );
    let live = bars(&live);
    assert_eq!(live.len(), 1, "the last bar on subscribe");
    assert_eq!(live[0].volume, Quantity::ZERO);
    assert!(handle.close().await.is_ok());
}

// ---------------------------------------------------------------------------
// One poll task for the whole provider
// ---------------------------------------------------------------------------

/// A session's handle and the receiving end of its sink.
type Session = (Box<dyn LiveHandle>, mpsc::Receiver<MarketEvent>);

/// Two handles on `provider`, AAPL subscribed on the first and SPY on the
/// second, with the subscribes' requests served and their events drained.
async fn aapl_and_spy_apart(provider: &YahooProvider, script: &mut Script) -> (Session, Session) {
    let (tx, mut a_rx) = mpsc::channel(64);
    let a = provider.start_live(tx).await.unwrap();
    let (tx, mut b_rx) = mpsc::channel(64);
    let b = provider.start_live(tx).await.unwrap();
    a.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    b.subscribe(spy(), DAILY).await.unwrap();
    for _ in 0..2 {
        served(script).await;
    }
    drain(&mut a_rx);
    drain(&mut b_rx);
    ((a, a_rx), (b, b_rx))
}

/// Every instrument `events` carry a bar or a state for.
fn instruments_in(events: &[MarketEvent]) -> Vec<Instrument> {
    events
        .iter()
        .filter_map(|ev| match ev {
            MarketEvent::Bar(bar) => Some(bar.instrument.clone()),
            MarketEvent::Control(Control {
                kind: ControlKind::MarketDataState { instrument, .. },
                ..
            }) => Some(instrument.clone()),
            _ => None,
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn two_handles_share_one_poller_spaced_half_an_interval_apart() {
    let mut script = serve_script(vec![
        (200, AAPL),
        (200, SPY),
        (200, at_market_time(AAPL, AAPL_TIME + 60)),
        (200, at_market_time(SPY, AAPL_TIME + 60)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    assert_eq!(
        provider.poller.spawns(),
        1,
        "one poll task for both handles"
    );

    quiet_until(&mut script, t0 + 9 * SECOND).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    quiet_until(&mut script, t0 + 14 * SECOND).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 15 * SECOND).await),
        "SPY"
    );
    // Each pair's events reach only its own handle's sink.
    let a_events = drain(&mut a_rx);
    let b_events = drain(&mut b_rx);
    assert_eq!(bars(&a_events).len(), 1);
    assert_eq!(bars(&b_events).len(), 1);
    assert!(instruments_in(&a_events).iter().all(|i| *i == aapl()));
    assert!(instruments_in(&b_events).iter().all(|i| *i == spy()));
    assert!(a.close().await.is_ok());
    assert!(b.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_for_one_handles_symbol_backs_off_the_others_too() {
    let mut script = serve_script(vec![
        (200, AAPL),
        (200, SPY),
        (429, b"Too Many Requests"),
        (200, AAPL),
        (200, SPY),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, _a_rx), (b, _b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    // AAPL's 429 ends the round before SPY, the other handle's, is asked.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    // The doubled interval holds for both symbols.
    quiet_until(&mut script, t0 + 29 * SECOND).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 30 * SECOND).await),
        "SPY"
    );
    quiet_until(&mut script, t0 + 39 * SECOND).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 40 * SECOND).await),
        "AAPL"
    );
    assert!(a.close().await.is_ok());
    assert!(b.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn any_rate_limit_ends_the_round_and_only_a_clean_round_restores_the_interval() {
    let mut script = serve_script(vec![
        (200, AAPL),
        (200, SPY),
        (429, b"Too Many Requests"),
        (200, AAPL),
        (429, b"Too Many Requests"),
        (200, AAPL),
        (200, SPY),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, _a_rx), (b, _b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    let ms = Duration::from_millis;

    // AAPL's 429 ends the round: SPY is not asked at 15 s, and the interval
    // doubles to 20 s.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    quiet_until(&mut script, t0 + 30 * SECOND - ms(1)).await;
    // A round with a success and a 429 still doubles it, to 40 s.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 30 * SECOND).await),
        "SPY"
    );
    quiet_until(&mut script, t0 + 40 * SECOND - ms(1)).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 40 * SECOND).await),
        "AAPL"
    );
    // The limit holds until 40 s after the 429, past the round's plan.
    quiet_until(&mut script, t0 + 80 * SECOND - ms(1)).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 80 * SECOND).await),
        "SPY"
    );
    quiet_until(&mut script, t0 + 100 * SECOND - ms(1)).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 100 * SECOND).await),
        "AAPL"
    );
    // That round was clean: back to ten seconds, five between the symbols.
    // It ran past its plan, so the next starts at once, a request gap after
    // AAPL.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 100 * SECOND + MIN_REQUEST_GAP).await),
        "SPY"
    );
    quiet_until(&mut script, t0 + 105 * SECOND - ms(1)).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 105 * SECOND).await),
        "AAPL"
    );
    assert!(a.close().await.is_ok());
    assert!(b.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn no_symbol_is_starved_by_rate_limits_and_a_rate_limited_symbol_is_told_so() {
    let limited: &[u8] = b"Too Many Requests";
    let mut script = serve_script(vec![
        (200, open(AAPL)),
        (200, open(SPY)),
        (429, limited),
        (429, limited),
        (200, open(AAPL)),
        (429, limited),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(256);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    for _ in 0..2 {
        served(&mut script).await;
    }
    drain(&mut rx);

    // Each of two rounds is ended by a rate limit on its first request.
    let first = asked(&request_at(&mut script, t0 + 10 * SECOND).await).to_string();
    let second = asked(&request_at(&mut script, t0 + 30 * SECOND).await).to_string();
    let mut asked_in_two_rounds = [first, second];
    asked_in_two_rounds.sort();
    assert_eq!(asked_in_two_rounds, ["AAPL", "SPY"]);
    assert!(subscription_errors(&drain(&mut rx)).is_empty());

    // Yahoo answers one symbol of the next round and rate limits the other.
    request_at(&mut script, t0 + 70 * SECOND).await;
    let limited_symbol = asked(&request_at(&mut script, t0 + 90 * SECOND).await).to_string();
    let limited_instrument = if limited_symbol == "AAPL" {
        aapl()
    } else {
        spy()
    };
    let events = drain(&mut rx);
    assert_eq!(
        subscription_errors(&events),
        [(limited_symbol, FetchError::RateLimited.to_string())]
    );
    let told_unknown = events.iter().any(|ev| {
        matches!(
            control(ev),
            Some(ControlKind::MarketDataState { instrument, state: MarketDataState::Unknown, .. })
                if *instrument == limited_instrument
        )
    });
    assert!(told_unknown, "{events:?}");
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn late_answers_bring_no_unspaced_catch_up() {
    let late = Duration::from_secs(8);
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL),
        (late, 200, AAPL),
        (late, 200, AAPL),
        (late, 200, AAPL),
        (Duration::ZERO, 200, AAPL),
    ])
    .await;
    let provider = provider_at(&script.base, 5);
    let (tx, _rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;

    // Each round starts when the late one before it ends, never earlier.
    for (asked_at, answered_at) in [(5, 13), (13, 21), (21, 29)] {
        tokio::time::advance((t0 + asked_at * SECOND).saturating_duration_since(Instant::now()))
            .await;
        settle().await;
        tokio::time::advance(t0 + answered_at * SECOND - Instant::now()).await;
        let served = served_as(&mut script, &format!("an answer at {answered_at} s")).await;
        assert_eq!(served.asked, t0 + asked_at * SECOND);
        assert_eq!(served.at, t0 + answered_at * SECOND);
    }
    // Once answers are prompt again, rounds are a full interval apart: the
    // time lost is not made up in a burst.
    request_at(&mut script, t0 + 29 * SECOND).await;
    quiet_until(&mut script, t0 + 34 * SECOND - Duration::from_millis(1)).await;
    request_at(&mut script, t0 + 34 * SECOND).await;
    quiet_until(&mut script, t0 + 39 * SECOND - Duration::from_millis(1)).await;
    request_at(&mut script, t0 + 39 * SECOND).await;
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_late_answer_inside_a_round_keeps_the_rest_of_the_round_spaced() {
    let late = Duration::from_secs(8);
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL),
        (Duration::ZERO, 200, SPY),
        (Duration::ZERO, 200, BTC),
        (late, 200, AAPL),
        (Duration::ZERO, 200, AAPL),
    ])
    .await;
    // Three symbols over nine seconds: a slot every three seconds.
    let provider = provider_at(&script.base, 9);
    let slot = 3 * SECOND;
    let (tx, _rx) = mpsc::channel(256);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    next_turn().await;
    let btc = yahoo_instrument(AssetClass::Crypto, "BTC-USD");
    handle.subscribe(btc, DAILY).await.unwrap();
    for _ in 0..3 {
        served(&mut script).await;
    }

    // The round's first request, at 9 s, is answered eight seconds late.
    tokio::time::advance(t0 + 9 * SECOND - Instant::now()).await;
    settle().await;
    tokio::time::advance(t0 + 17 * SECOND - Instant::now()).await;
    let first = served_as(&mut script, "the late answer at 17 s").await;
    assert_eq!(first.asked, t0 + 9 * SECOND);

    // The other two follow a slot apart.
    let second = served_as(&mut script, "the round's second request").await;
    quiet_until(&mut script, second.asked + slot - Duration::from_millis(1)).await;
    request_at(&mut script, second.asked + slot).await;
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_close_during_a_hung_fetch_returns_promptly() {
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL),
        (Duration::from_hours(24 * 365), 200, AAPL),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, _rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    tokio::time::advance(t0 + 10 * SECOND - Instant::now()).await;
    settle().await;

    let close = tokio::spawn(handle.close());
    let deadline = std::time::Instant::now() + REAL_WAIT;
    while !close.is_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "the close waited on the fetch in flight"
        );
        tokio::task::yield_now().await;
    }
    assert!(close.await.unwrap().is_ok());
}

/// Whether `err` is the rate-limit refusal.
fn is_rate_limited(err: &Error) -> bool {
    matches!(err, Error::Provider { message, .. } if message.contains("rate limit"))
}

#[tokio::test(start_paused = true)]
async fn direct_calls_fail_fast_while_rate_limited() {
    let mut script = serve_script(vec![(429, b"Too Many Requests"), (200, AAPL)]).await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    served(&mut script).await;

    // For the doubled interval nothing is asked of Yahoo.
    tokio::time::advance(SECOND).await;
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "latest: {err:?}");
    let err = provider.capabilities(&aapl()).await.unwrap_err();
    assert!(is_rate_limited(&err), "capabilities: {err:?}");
    let (tx, _history) = mpsc::channel(64);
    let err = provider
        .fetch_history(history(aapl(), DAILY, Adjustment::Split), tx)
        .await
        .unwrap_err();
    assert!(is_rate_limited(&err), "fetch_history: {err:?}");
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let err = handle.subscribe(aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "subscribe: {err:?}");
    assert!(drain(&mut rx).is_empty());
    quiet_until(&mut script, t0 + 20 * SECOND - Duration::from_millis(1)).await;

    tokio::time::advance(t0 + 20 * SECOND - Instant::now()).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    assert_eq!(served(&mut script).await.asked, t0 + 20 * SECOND);
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_answered_to_a_direct_call_doubles_the_interval() {
    let mut script = serve_script(vec![(429, b"Too Many Requests"), (200, AAPL)]).await;
    let provider = provider_at(&script.base, 10);
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    served(&mut script).await;
    assert_eq!(provider.client.interval(), 20 * SECOND);
}

#[tokio::test(start_paused = true)]
async fn a_poll_fetch_waiting_at_the_gate_when_a_rate_limit_lands_does_not_double_it_again() {
    let ms = Duration::from_millis;
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL),
        (ms(70), 429, b"Too Many Requests"),
        (Duration::ZERO, 200, AAPL),
    ])
    .await;
    let provider = std::sync::Arc::new(provider_at(&script.base, 10));
    let (tx, _rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;

    // A direct call asks at 9.95 s and is answered 429 at 10.02 s; the poll
    // fetch due at 10 s waits at the gate until 10.05 s.
    tokio::time::advance(t0 + 10 * SECOND - ms(50) - Instant::now()).await;
    let caller = std::sync::Arc::clone(&provider);
    let call = tokio::spawn(async move { caller.latest(&aapl(), DAILY).await });
    settle().await;
    tokio::time::advance(ms(50)).await;
    settle().await;
    tokio::time::advance(ms(20)).await;
    assert_eq!(served(&mut script).await.asked, t0 + 10 * SECOND - ms(50));
    let err = call.await.unwrap().unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    tokio::time::advance(ms(30)).await;
    settle().await;
    assert_eq!(provider.client.interval(), 20 * SECOND);

    // The next round is one doubled interval after the last.
    quiet_until(&mut script, t0 + 30 * SECOND + ms(20) - ms(1)).await;
    request_at(&mut script, t0 + 30 * SECOND + ms(20)).await;
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_huge_poll_interval_does_not_panic_a_rate_limited_call() {
    let script = serve_script(vec![(429, b"Too Many Requests")]).await;
    let provider = watched_at(
        &script.base,
        SettingsSource::Static(YahooSettings::new(Duration::MAX)),
    );
    let call = tokio::spawn(async move { provider.latest(&aapl(), DAILY).await });
    let deadline = std::time::Instant::now() + REAL_WAIT;
    while !call.is_finished() && std::time::Instant::now() < deadline {
        tokio::task::yield_now().await;
    }
    let outcome = call.await;
    assert!(
        matches!(&outcome, Ok(Err(err)) if is_rate_limited(err)),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_poll_rate_limit_holds_the_direct_calls_back_too() {
    let mut script =
        serve_script(vec![(200, AAPL), (429, b"Too Many Requests"), (200, AAPL)]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, _rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    request_at(&mut script, t0 + 10 * SECOND).await;
    // The 429 doubled the interval to 20 s, and limits everyone for as long.
    tokio::time::advance(5 * SECOND).await;
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    quiet_until(&mut script, t0 + 30 * SECOND - Duration::from_millis(1)).await;
    request_at(&mut script, t0 + 30 * SECOND).await;
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn requests_are_spaced_by_the_minimum_gap_whoever_makes_them() {
    let mut script = serve_script(vec![(200, AAPL)]).await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    provider.latest(&aapl(), DAILY).await.unwrap();
    assert_eq!(served(&mut script).await.asked, t0);
    let spy = spy();
    let (second, ()) = tokio::join!(provider.latest(&spy, DAILY), async {
        quiet_until(&mut script, t0 + MIN_REQUEST_GAP - Duration::from_millis(1)).await;
        assert_eq!(
            asked(&request_at(&mut script, t0 + MIN_REQUEST_GAP).await),
            "SPY"
        );
    });
    second.unwrap();
}

#[tokio::test(start_paused = true)]
async fn calls_woken_together_still_start_a_gap_apart() {
    let mut script = serve_script(vec![(200, AAPL)]).await;
    let provider = std::sync::Arc::new(provider_at(&script.base, 10));
    let t0 = Instant::now();
    provider.latest(&aapl(), DAILY).await.unwrap();
    assert_eq!(served(&mut script).await.asked, t0);
    let calls: Vec<_> = (0..3)
        .map(|_| {
            let caller = std::sync::Arc::clone(&provider);
            tokio::spawn(async move { caller.latest(&aapl(), DAILY).await })
        })
        .collect();
    settle().await;
    for k in 1..=3 {
        next_turn().await;
        assert_eq!(served(&mut script).await.asked, t0 + MIN_REQUEST_GAP * k);
        settle().await;
    }
    for call in calls {
        call.await.unwrap().unwrap();
    }
    assert!(script.served.try_recv().is_err());
}

#[tokio::test(start_paused = true)]
async fn cancelled_calls_do_not_hold_later_requests_back() {
    let mut script = serve_script(vec![(200, AAPL)]).await;
    let provider = std::sync::Arc::new(provider_at(&script.base, 10));
    let t0 = Instant::now();
    provider.latest(&aapl(), DAILY).await.unwrap();
    assert_eq!(served(&mut script).await.asked, t0);
    // 600 calls queue at the gate and are dropped before their turn.
    let instrument = aapl();
    for _ in 0..600 {
        let call = provider.latest(&instrument, DAILY);
        tokio::pin!(call);
        assert!(futures::poll!(&mut call).is_pending());
    }
    settle().await;
    assert!(script.served.try_recv().is_err(), "none of them asked");
    // The next real call is due one gap after the only request made.
    let caller = std::sync::Arc::clone(&provider);
    let call = tokio::spawn(async move { caller.latest(&aapl(), DAILY).await });
    tokio::time::advance(SECOND).await;
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while !call.is_finished() && std::time::Instant::now() < deadline {
        tokio::task::yield_now().await;
    }
    assert!(
        call.is_finished(),
        "one second on, the call has still not been made"
    );
}

#[test]
fn slots_are_spread_across_the_interval_but_never_closer_than_the_gap() {
    assert_eq!(poller::slot_spacing(10 * SECOND, 2), 5 * SECOND);
    assert_eq!(poller::slot_spacing(10 * SECOND, 1), 10 * SECOND);
    assert_eq!(poller::slot_spacing(5 * SECOND, 50), MIN_REQUEST_GAP);
    // 358 symbols in five seconds: the round stretches to 35.8 s.
    assert_eq!(poller::slot_spacing(5 * SECOND, 358), MIN_REQUEST_GAP);
}

#[tokio::test(start_paused = true)]
async fn three_failed_rounds_disconnect_every_handle_once() {
    let mut script = serve_script(vec![(200, closed(AAPL)), (200, closed(SPY)), (500, b"")]).await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    for round in 1..=4 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    let a_events = drain(&mut a_rx);
    let b_events = drain(&mut b_rx);
    assert_eq!(disconnects(&a_events), [DisconnectCause::Error]);
    assert_eq!(disconnects(&b_events), [DisconnectCause::Error]);
    assert!(
        subscription_errors(&a_events).is_empty() && subscription_errors(&b_events).is_empty(),
        "an outage is the provider's, not each pair's"
    );
    assert_eq!(states(&a_events), [MarketDataState::Unknown]);
    assert_eq!(states(&b_events), [MarketDataState::Unknown]);
    assert!(instruments_in(&a_events).iter().all(|i| *i == aapl()));
    assert!(instruments_in(&b_events).iter().all(|i| *i == spy()));
    assert!(a.close().await.is_ok());
    assert!(b.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn closing_one_handle_leaves_the_other_served() {
    let mut script = serve_script(vec![
        (200, AAPL),
        (200, SPY),
        (200, AAPL),
        (200, SPY),
        (200, at_market_time(SPY, AAPL_TIME + 60)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 15 * SECOND).await;

    a.close().await.unwrap();
    let tail = drain(&mut a_rx);
    assert!(
        matches!(
            tail.as_slice(),
            [ev] if matches!(
                control(ev),
                Some(ControlKind::SubscriptionChanged { active: false, .. })
            )
        ),
        "{tail:?}"
    );
    assert!(a_rx.recv().await.is_none(), "close drops the closed sink");

    // SPY alone now, at the start of each round.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 20 * SECOND).await),
        "SPY"
    );
    assert_eq!(bars(&drain(&mut b_rx)).len(), 1);
    quiet_until(&mut script, t0 + 29 * SECOND).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 30 * SECOND).await),
        "SPY"
    );
    assert!(b.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn the_poll_task_ends_after_the_last_close() {
    let mut script = serve_script(vec![(200, AAPL), (200, SPY)]).await;
    let provider = provider_at(&script.base, 10);
    let ((a, _a_rx), (b, _b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    let task = provider.poller.take_task().expect("the poll task runs");
    a.close().await.unwrap();
    settle().await;
    assert!(!task.is_finished(), "one handle remains");
    b.close().await.unwrap();
    // Let the clock auto-advance, so a task that never ends fails the
    // timeout rather than hanging the test.
    drop(script);
    tokio::time::timeout(Duration::from_mins(1), task)
        .await
        .expect("the poll task ends")
        .expect("without a panic");
}

#[tokio::test(start_paused = true)]
async fn the_poll_task_ends_when_the_last_handle_is_dropped() {
    let mut script = serve_script(vec![(200, AAPL), (200, SPY)]).await;
    let provider = provider_at(&script.base, 10);
    let ((a, _a_rx), (b, _b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    let task = provider.poller.take_task().expect("the poll task runs");
    drop(a);
    drop(b);
    drop(script);
    tokio::time::timeout(Duration::from_mins(1), task)
        .await
        .expect("the poll task ends")
        .expect("without a panic");
    // The next handle gets a fresh task.
    let (tx, _rx) = mpsc::channel(1);
    let _c = provider.start_live(tx).await.unwrap();
    assert_eq!(provider.poller.spawns(), 2);
}

#[tokio::test(start_paused = true)]
async fn disabling_and_resuming_restart_the_failed_round_count() {
    let mut script = serve_script(vec![(200, AAPL), (500, b"")]).await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let t0 = Instant::now();
    // Two failed rounds, then a disable.
    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 20 * SECOND).await;
    settings_tx.send(None).unwrap();
    settle().await;
    assert_eq!(disconnects(&drain(&mut rx)), [DisconnectCause::Disabled]);

    settings_tx.send(Some(YahooSettings::default())).unwrap();
    settle().await;
    let resumed = Instant::now();
    // After the resume it takes three failed rounds again, not one.
    request_at(&mut script, resumed + 10 * SECOND).await;
    request_at(&mut script, resumed + 20 * SECOND).await;
    assert!(disconnects(&drain(&mut rx)).is_empty());
    request_at(&mut script, resumed + 30 * SECOND).await;
    assert_eq!(disconnects(&drain(&mut rx)), [DisconnectCause::Error]);
    assert!(handle.close().await.is_ok());
}

/// A pair reads `Unknown` only until a fetch for it succeeds, so a round's
/// failure is dropped when the handle re-subscribes the pair before the
/// round ends.
#[tokio::test(start_paused = true)]
async fn a_failure_from_before_a_successful_resubscribe_is_not_reported() {
    let mut script = serve_script(vec![
        (200, open(AAPL)),                          // subscribe AAPL
        (200, SPY),                                 // subscribe SPY
        (500, b""),                                 // round: AAPL at 10 s fails
        (200, open(AAPL)),                          // re-subscribe AAPL at 12 s
        (200, at_market_time(SPY, AAPL_TIME + 60)), // round: SPY at 15 s
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    for _ in 0..2 {
        served(&mut script).await;
    }
    drain(&mut rx);

    // The round's first request, AAPL's, fails.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    // Before the round's second request the handle re-subscribes AAPL, and
    // that fetch succeeds.
    tokio::time::advance(2 * SECOND).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    assert_eq!(asked(&served(&mut script).await.head), "AAPL");
    settle().await;
    let before = drain(&mut rx);
    assert!(subscription_errors(&before).is_empty(), "{before:?}");

    // SPY is answered, which ends the round.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 15 * SECOND).await),
        "SPY"
    );
    let events = drain(&mut rx);
    let aapl_unknown = events.iter().any(|ev| {
        matches!(
            control(ev),
            Some(ControlKind::MarketDataState { instrument, state: MarketDataState::Unknown, .. })
                if *instrument == aapl()
        )
    });
    assert!(
        subscription_errors(&events).is_empty() && !aapl_unknown,
        "AAPL's latest fetch succeeded, yet after it the pair was told: {:?} (Unknown: {aapl_unknown})",
        subscription_errors(&events)
    );
    assert!(handle.close().await.is_ok());
}

/// A pair is told its state again only when the state changes: a pair the
/// outage already told `Unknown` is not told `Unknown` a second time when
/// its fetch goes on failing after the provider is back.
#[tokio::test(start_paused = true)]
async fn a_pair_told_unknown_by_an_outage_is_not_told_unknown_again() {
    let mut answers = vec![(200, open(AAPL)), (200, open(SPY))];
    // Three rounds Yahoo answers nothing of, then AAPL still failing while
    // SPY is answered.
    answers.extend([(500, &b""[..]); 7]);
    answers.push((200, open(SPY)));
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(256);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    for _ in 0..2 {
        served(&mut script).await;
    }
    drain(&mut rx);

    for round in 1..=3 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    let outage = drain(&mut rx);
    assert_eq!(disconnects(&outage), [DisconnectCause::Error]);
    let unknown_for = |events: &[MarketEvent], wanted: &Instrument| {
        events
            .iter()
            .filter(|ev| {
                matches!(
                    control(ev),
                    Some(ControlKind::MarketDataState { instrument, state: MarketDataState::Unknown, .. })
                        if instrument == wanted
                )
            })
            .count()
    };
    assert_eq!(unknown_for(&outage, &aapl()), 1, "{outage:?}");

    // The provider comes back for SPY; AAPL's fetch still fails.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 40 * SECOND).await),
        "AAPL"
    );
    assert_eq!(
        asked(&request_at(&mut script, t0 + 45 * SECOND).await),
        "SPY"
    );
    let back = drain(&mut rx);
    assert_eq!(connects(&back), 1, "{back:?}");
    assert_eq!(subscription_errors(&back).len(), 1, "{back:?}");
    assert_eq!(
        unknown_for(&back, &aapl()),
        0,
        "AAPL was told Unknown by the outage and has been told nothing since, \
         yet it is told Unknown again: {back:?}"
    );
    assert!(handle.close().await.is_ok());
}

/// A day's row that changed after the bar last sent for it is still
/// delivered when the answer that carries the change also carries the next
/// day's row: `LiveHandle::subscribe` returns once "every event the venue
/// produces for the pair from now on reaches the sink".
#[tokio::test(start_paused = true)]
async fn a_days_last_change_is_not_lost_when_the_next_days_row_appears() {
    const DAY: i64 = 86_400;
    // The fixture's last row is the day in progress. The next answer has
    // that day finished at another close, and a first row for the day after.
    let rolled: &'static [u8] = {
        let mut json: serde_json::Value = serde_json::from_slice(BTC).unwrap();
        let result = &mut json["chart"]["result"][0];
        let last_start = result["timestamp"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()
            .as_i64()
            .unwrap();
        result["meta"]["regularMarketTime"] = (last_start + DAY + 5).into();
        result["timestamp"]
            .as_array_mut()
            .unwrap()
            .push((last_start + DAY).into());
        let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
        for (name, column) in quote.iter_mut() {
            let column = column.as_array_mut().unwrap();
            if name == "close" {
                *column.last_mut().unwrap() = 53000.5.into();
            }
            column.push(if name == "volume" {
                1.into()
            } else {
                53001.5.into()
            });
        }
        leak(json.to_string())
    };
    let mut script = serve_script(vec![(200, BTC), (200, rolled)]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle
        .subscribe(yahoo_instrument(AssetClass::Crypto, "BTC-USD"), DAILY)
        .await
        .unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    let partial: Bar = bars(&events)[0].clone();

    request_at(&mut script, t0 + 10 * SECOND).await;
    let events = drain(&mut rx);
    let sent = bars(&events);
    let rolled = chart::parse_chart(rolled, wall_clock_ts()).unwrap();
    let [.., finished, next] = rolled.bars.as_slice() else {
        panic!("two rows at least");
    };
    assert_eq!(finished.start, partial.source_ts);
    assert_ne!(finished.close, partial.close, "the day's row changed");
    assert!(
        sent.iter().any(|bar| bar.source_ts == next.start),
        "the new day's bar is sent: {sent:?}"
    );
    assert!(
        sent.iter()
            .any(|bar| bar.source_ts == finished.start && bar.close == finished.close),
        "the sink holds the day at close {:?} and was never sent its last change to {:?}: {sent:?}",
        partial.close,
        finished.close
    );
    assert!(handle.close().await.is_ok());
}

/// What Yahoo really answers across 00:00 UTC (fixture `btc_usd_rollover`):
/// for a while the finished day's row is null and the new day's row holds the
/// finished day's values. Nothing is sent from such an answer; once Yahoo has
/// split the days, the finished day's last values go out and then the new
/// day, so no bar carries another day's values and the finished day is not
/// lost.
#[tokio::test(start_paused = true)]
async fn a_new_day_is_not_sent_until_yahoo_has_split_it_from_the_day_before() {
    const ROLLOVER: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/btc_usd_rollover.json");
    /// The rollover answer with its rows changed by `edit`.
    fn edited(edit: impl FnOnce(&mut serde_json::Value)) -> &'static [u8] {
        let mut json: serde_json::Value = serde_json::from_slice(ROLLOVER).unwrap();
        edit(&mut json["chart"]["result"][0]);
        leak(json.to_string())
    }
    let stamps: Vec<i64> = {
        let json: serde_json::Value = serde_json::from_slice(ROLLOVER).unwrap();
        let stamps = json["chart"]["result"][0]["timestamp"].as_array().unwrap();
        stamps.iter().map(|t| t.as_i64().unwrap()).collect()
    };
    let (finished_day, new_day) = (stamps[stamps.len() - 2], stamps[stamps.len() - 1]);
    // Before midnight: the day in progress is the last row, with the values
    // the rollover answer later shows under the new day.
    let before = edited(|result| {
        result["meta"]["regularMarketTime"] = (new_day - 5).into();
        result["timestamp"].as_array_mut().unwrap().pop();
        let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
        for column in quote.values_mut() {
            let column = column.as_array_mut().unwrap();
            let moved = column.pop().unwrap();
            *column.last_mut().unwrap() = moved;
        }
    });
    // After Yahoo has split the days: the finished day at its own last
    // close, and the new day starting from there.
    let settled = edited(|result| {
        result["meta"]["regularMarketTime"] = (new_day + 3600).into();
        let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
        for (name, column) in quote.iter_mut() {
            let column = column.as_array_mut().unwrap();
            let rows = column.len();
            if name == "volume" {
                column[rows - 2] = 1.into();
                continue;
            }
            column[rows - 2] = column[rows - 1].clone();
            if name == "close" {
                column[rows - 2] = 52750.5.into();
            }
            column[rows - 1] = 52800.5.into();
        }
    });
    let mut script = serve_script(vec![(200, before), (200, ROLLOVER), (200, settled)]).await;
    let provider = provider_at_the_rollover(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle
        .subscribe(yahoo_instrument(AssetClass::Crypto, "BTC-USD"), DAILY)
        .await
        .unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    let first = bars(&events);
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0].source_ts, Timestamp(finished_day * 1_000_000_000));

    request_at(&mut script, t0 + 10 * SECOND).await;
    let events = drain(&mut rx);
    assert!(
        bars(&events).is_empty(),
        "nothing is a bar of either day yet: {:?}",
        bars(&events)
    );

    request_at(&mut script, t0 + 20 * SECOND).await;
    let events = drain(&mut rx);
    let sent = bars(&events);
    let days: Vec<i64> = sent
        .iter()
        .map(|bar| bar.source_ts.0 / 1_000_000_000)
        .collect();
    assert_eq!(days, [finished_day, new_day], "{sent:?}");
    assert_eq!(
        sent[0].close,
        datamancer_core::Price::from_f64_round(52750.5)
    );
    assert_eq!(
        sent[1].open,
        datamancer_core::Price::from_f64_round(52800.5)
    );
    assert!(handle.close().await.is_ok());
}

/// The module doc: "Any rate-limit answer, to the poller or to a direct
/// call, doubles the interval". A round spreads its requests across the
/// interval (`Poller::round`: "each request an even share of `interval`
/// after the one before"), so the round that follows a rate limit is spaced
/// by the doubled interval whoever was rate-limited, as
/// `a_rate_limit_for_one_handles_symbol_backs_off_the_others_too` pins for a
/// rate limit answered to the poller.
#[tokio::test(start_paused = true)]
async fn a_direct_calls_rate_limit_between_rounds_spaces_the_next_round_by_the_doubled_interval() {
    let mut script = serve_script(vec![
        (200, AAPL),
        (200, SPY),
        (429, b"Too Many Requests"),
        (200, AAPL),
        (200, SPY),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, _a_rx), (b, _b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    let ms = Duration::from_millis;

    // A direct call is rate-limited at 9 s, while the poller waits for the
    // round due at 10 s: the interval doubles to 20 s and requests are held
    // back until 29 s.
    tokio::time::advance(t0 + 9 * SECOND - Instant::now()).await;
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    served(&mut script).await;
    assert_eq!(provider.client.interval(), 20 * SECOND);
    quiet_until(&mut script, t0 + 29 * SECOND - ms(1)).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 29 * SECOND).await),
        "AAPL"
    );

    // Two symbols over the doubled interval are ten seconds apart: nothing
    // is asked in the nine seconds after AAPL. Each second is given a little
    // real time, so a request made in it is seen in it.
    for second in 30..39 {
        tokio::time::advance(t0 + second * SECOND - Instant::now()).await;
        let seen_by = std::time::Instant::now() + ms(50);
        while std::time::Instant::now() < seen_by {
            tokio::task::yield_now().await;
        }
        if let Ok(early) = script.served.try_recv() {
            panic!(
                "{} asked {} s after AAPL, not the 10 s a doubled interval gives two symbols",
                asked(&early.head),
                second - 29
            );
        }
    }
    assert_eq!(
        asked(&request_at(&mut script, t0 + 39 * SECOND).await),
        "SPY"
    );
    assert!(a.close().await.is_ok());
    assert!(b.close().await.is_ok());
}

/// A last row is left out after an empty row only within the first half
/// hour of its day. Here the day before today has no values for good and
/// today's row is half an hour old and moves with Yahoo's time: today's bar
/// is sent, live and by `latest`.
#[tokio::test(start_paused = true)]
async fn todays_bar_is_sent_when_the_day_before_has_no_values_for_good() {
    /// AAPL at market time `secs`, today's row moved on with it, the day
    /// before all null.
    fn day_before_null(secs: i64) -> &'static [u8] {
        let mut json: serde_json::Value =
            serde_json::from_slice(at_market_time(AAPL, secs)).unwrap();
        let quote = json["chart"]["result"][0]["indicators"]["quote"][0]
            .as_object_mut()
            .unwrap();
        for column in quote.values_mut() {
            let column = column.as_array_mut().unwrap();
            let rows = column.len();
            column[rows - 2] = serde_json::Value::Null;
        }
        leak(json.to_string())
    }
    let today = chart::parse_chart(AAPL, wall_clock_ts())
        .unwrap()
        .bars
        .pop()
        .unwrap()
        .start;
    let mut script = serve_script(vec![
        (200, day_before_null(AAPL_TIME)),
        (200, day_before_null(AAPL_TIME + 60)),
        (200, day_before_null(AAPL_TIME + 120)),
        (200, day_before_null(AAPL_TIME + 180)),
        (200, day_before_null(AAPL_TIME + 240)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let Some(MarketEvent::Bar(latest)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    served(&mut script).await;
    next_turn().await;

    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let mut events = drain(&mut rx);
    for round in 1..=3 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        events.extend(drain(&mut rx));
    }
    let sent: Vec<Timestamp> = bars(&events).iter().map(|bar| bar.source_ts).collect();
    assert!(
        sent.contains(&today) && latest.source_ts == today,
        "today is {today:?}; over a subscribe and three polls, each with a later market time \
         and a changed row for today, the sink got bars for {sent:?} and states {:?}; \
         `latest` answered the bar of {:?}",
        states(&events),
        latest.source_ts
    );
    assert!(handle.close().await.is_ok());
}

/// A past range whose last day follows a day Yahoo has no values for:
/// Yahoo's market time is far past that last day, so it is the day's own bar
/// and history serves it.
#[tokio::test]
async fn history_serves_the_last_day_of_a_past_range_after_a_day_without_values() {
    let mut json: serde_json::Value = serde_json::from_slice(AAPL).unwrap();
    let result = &mut json["chart"]["result"][0];
    result["meta"]["regularMarketTime"] = (AAPL_TIME + 30 * 86_400).into();
    let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
    for column in quote.values_mut() {
        let column = column.as_array_mut().unwrap();
        let rows = column.len();
        column[rows - 2] = serde_json::Value::Null;
    }
    let past = leak(json.to_string());
    let whole = chart::parse_chart(AAPL, wall_clock_ts()).unwrap().bars;
    let (missing_day, last_day) = (whole[3].start, whole[4].start);

    let script = serve_script(vec![(200, past)]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    provider
        .fetch_history(history(aapl(), DAILY, Adjustment::Split), tx)
        .await
        .unwrap();
    let events = drain(&mut rx);
    let days: Vec<Timestamp> = bars(&events).iter().map(|bar| bar.source_ts).collect();
    assert!(!days.contains(&missing_day));
    assert_eq!(
        days,
        [whole[0].start, whole[1].start, whole[2].start, last_day],
        "the range's last day, {last_day:?}, has values of its own"
    );
}

/// A row whose day starts after Yahoo's market time cannot hold that day's
/// trades. Here Yahoo adds the new day's row, with the finished day's values
/// under it and the finished day's row null, while its market time is still
/// a few seconds before 00:00 UTC. Nothing may be sent for the new day from
/// such an answer, and the finished day's last values must still go out once
/// Yahoo has split the days.
#[tokio::test(start_paused = true)]
async fn a_new_days_row_ahead_of_yahoos_market_time_is_not_sent() {
    const ROLLOVER: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/btc_usd_rollover.json");
    fn edited(edit: impl FnOnce(&mut serde_json::Value)) -> &'static [u8] {
        let mut json: serde_json::Value = serde_json::from_slice(ROLLOVER).unwrap();
        edit(&mut json["chart"]["result"][0]);
        leak(json.to_string())
    }
    let stamps: Vec<i64> = {
        let json: serde_json::Value = serde_json::from_slice(ROLLOVER).unwrap();
        let stamps = json["chart"]["result"][0]["timestamp"].as_array().unwrap();
        stamps.iter().map(|t| t.as_i64().unwrap()).collect()
    };
    let (finished_day, new_day) = (stamps[stamps.len() - 2], stamps[stamps.len() - 1]);
    let before = edited(|result| {
        result["meta"]["regularMarketTime"] = (new_day - 60).into();
        result["timestamp"].as_array_mut().unwrap().pop();
        let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
        for column in quote.values_mut() {
            let column = column.as_array_mut().unwrap();
            let moved = column.pop().unwrap();
            *column.last_mut().unwrap() = moved;
        }
    });
    // The rollover rows, served while Yahoo's market time has not yet
    // reached the new day.
    let early = edited(|result| {
        result["meta"]["regularMarketTime"] = (new_day - 20).into();
    });
    let settled = edited(|result| {
        result["meta"]["regularMarketTime"] = (new_day + 3600).into();
        let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
        for (name, column) in quote.iter_mut() {
            let column = column.as_array_mut().unwrap();
            let rows = column.len();
            if name == "volume" {
                column[rows - 2] = 1.into();
                continue;
            }
            column[rows - 2] = column[rows - 1].clone();
            if name == "close" {
                column[rows - 2] = 52750.5.into();
            }
            column[rows - 1] = 52800.5.into();
        }
    });
    let mut script = serve_script(vec![
        (200, before),
        (200, early),
        (200, ROLLOVER),
        (200, settled),
    ])
    .await;
    let provider = provider_at_the_rollover(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle
        .subscribe(yahoo_instrument(AssetClass::Crypto, "BTC-USD"), DAILY)
        .await
        .unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    assert_eq!(bars(&events).len(), 1);

    let mut sent: Vec<Bar> = Vec::new();
    for round in 1..=3 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        sent.extend(bars(&drain(&mut rx)).into_iter().cloned());
    }
    let days: Vec<i64> = sent
        .iter()
        .map(|bar| bar.source_ts.0 / 1_000_000_000)
        .collect();
    assert_eq!(
        days,
        [finished_day, new_day],
        "the finished day's last values, then the new day once: {sent:?}"
    );
    assert_eq!(
        sent[0].close,
        datamancer_core::Price::from_f64_round(52750.5)
    );
    assert!(handle.close().await.is_ok());
}

/// `unsplit_day`: "Later than that, or in an answer for a past range, a null
/// row is a day Yahoo has no values for", and the module doc: "a new day's
/// bar can therefore start up to half an hour late". Yahoo's market time is
/// the time of its last price, not the clock: a symbol whose last trade came
/// ten minutes into a day that follows a day without values keeps that market
/// time for good. Asked a month later, history must serve that last day.
#[tokio::test]
async fn history_serves_a_last_day_whose_only_trades_came_in_its_first_half_hour() {
    let mut json: serde_json::Value = serde_json::from_slice(AAPL).unwrap();
    let result = &mut json["chart"]["result"][0];
    let last_start = result["timestamp"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .as_i64()
        .unwrap();
    // The last trade, ten minutes after the open; nothing has traded since.
    result["meta"]["regularMarketTime"] = (last_start + 600).into();
    let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
    for column in quote.values_mut() {
        let column = column.as_array_mut().unwrap();
        let rows = column.len();
        column[rows - 2] = serde_json::Value::Null;
    }
    let stuck = leak(json.to_string());
    let last_day = chart::parse_chart(AAPL, wall_clock_ts())
        .unwrap()
        .bars
        .pop()
        .unwrap()
        .start;

    let script = serve_script(vec![(200, stuck), (200, stuck)]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    provider
        .fetch_history(history(aapl(), DAILY, Adjustment::Split), tx)
        .await
        .unwrap();
    let events = drain(&mut rx);
    let days: Vec<Timestamp> = bars(&events).iter().map(|bar| bar.source_ts).collect();
    let Some(MarketEvent::Bar(latest)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    assert!(
        days.contains(&last_day) && latest.source_ts == last_day,
        "the last day, {last_day:?}, is final and has values of its own; history served \
         {days:?} and `latest` answered the bar of {:?}",
        latest.source_ts
    );
}

/// The module doc: "a new day's bar can therefore start up to half an hour
/// late". A subscribe that arrives while the last row is held back sends the
/// last bar the answer still holds, an older day's, and remembers that
/// answer's market time. Yahoo's market time stands still while nothing
/// trades, so once the clock ends the hold the same answer holds today's bar,
/// which must then be sent.
#[tokio::test(start_paused = true)]
async fn a_bar_held_back_at_subscribe_is_sent_once_the_hold_ends_though_nothing_trades() {
    use std::sync::atomic::{AtomicI64, Ordering};
    static NOW: AtomicI64 = AtomicI64::new(0);

    let mut json: serde_json::Value = serde_json::from_slice(AAPL).unwrap();
    let result = &mut json["chart"]["result"][0];
    let last_start = result["timestamp"]
        .as_array()
        .unwrap()
        .last()
        .unwrap()
        .as_i64()
        .unwrap();
    // The day's only trade, ten minutes after the open; the day before has
    // no values.
    result["meta"]["regularMarketTime"] = (last_start + 600).into();
    let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
    for column in quote.values_mut() {
        let column = column.as_array_mut().unwrap();
        let rows = column.len();
        column[rows - 2] = serde_json::Value::Null;
    }
    let stuck = leak(json.to_string());
    let whole = chart::parse_chart(AAPL, wall_clock_ts()).unwrap().bars;
    let (older_day, today) = (whole[2].start, whole[4].start);

    let mut script = serve_script(vec![(200, stuck)]).await;
    let settings = SettingsSource::Static(YahooSettings::new(Duration::from_secs(10)));
    let provider = YahooProvider::clocked(
        YahooProviderConfig { settings },
        Url::parse(&script.base).unwrap(),
        || Timestamp(NOW.load(Ordering::Relaxed) * 1_000_000_000),
    );
    // Asked twelve minutes into the day: today's row is held back.
    NOW.store(last_start + 720, Ordering::Relaxed);
    let (tx, mut rx) = mpsc::channel(64);
    let handle = provider.start_live(tx).await.unwrap();
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let at_subscribe: Vec<Timestamp> = bars(&drain(&mut rx))
        .iter()
        .map(|bar| bar.source_ts)
        .collect();
    assert_eq!(at_subscribe, [older_day], "today's row is held back");

    // Half an hour into the day the hold is over; nothing has traded since.
    NOW.store(last_start + 1800, Ordering::Relaxed);
    let mut sent = Vec::new();
    for round in 1..=3 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        sent.extend(bars(&drain(&mut rx)).iter().map(|bar| bar.source_ts));
    }
    next_turn().await;
    let Some(MarketEvent::Bar(latest)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    assert_eq!(latest.source_ts, today, "`latest` answers today's bar");
    assert!(
        sent.contains(&today),
        "today is {today:?} and the hold is over, yet three polls sent the sink bars for \
         {sent:?}; its last bar is still that of {older_day:?}"
    );
    assert!(handle.close().await.is_ok());
}
