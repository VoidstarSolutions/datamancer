//! The `yahoo` provider's behaviour, against local script servers. Timing
//! tests run on tokio's paused clock, which only the test advances (see
//! [`serve_script`]).

use std::time::Duration;

use datamancer_core::{
    Adjustment, AssetClass, BarInterval, CloseOutcome, DisconnectCause, Error, EventKind,
    HistoryRequest, Instrument, LiveHandle, LiveSubscription, MarketDataState, Provider,
    ProviderBar, ProviderData, ProviderEvent, Quantity, Result, SubscriptionRef, Surface,
    Timestamp,
};
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;

use super::chart::{NANOS_PER_SECOND, SECS_PER_DAY};
use super::client::TIMEOUT;
use super::test_support::{
    AAPL, BTC, NOT_FOUND, PINNED_NOW, ROLLOVER, SPY, Script, Served, pinned_clock, serve_script,
    serve_slow_script, serve_slow_script_until_hang_up,
};
use super::throttle::MIN_REQUEST_GAP;
use super::*;
use crate::providers::runtime::Spawned;

mod direct_calls;
mod polling;
mod rate_limit;
mod rollover;
mod sessions;

const SECOND: Duration = Duration::from_secs(1);

/// A `yahoo` instrument from a test's literal symbol.
fn yahoo_instrument(symbol: &'static str) -> Instrument {
    Instrument::from_static(PROVIDER_ID, symbol)
}

fn aapl() -> Instrument {
    yahoo_instrument("AAPL")
}

fn spy() -> Instrument {
    yahoo_instrument("SPY")
}

fn btc() -> Instrument {
    yahoo_instrument("BTC-USD")
}

/// `body` decoded, its bars as live polling sends them at [`PINNED_NOW`].
fn decoded(body: &[u8]) -> chart::Chart {
    let mut chart = chart::parse_chart(body).unwrap();
    chart.bars = chart.live_bars(PINNED_NOW);
    chart
}

fn provider_at(base: &str, poll_secs: u64) -> YahooProvider {
    watched_at(
        base,
        SettingsSource::Static(YahooSettings::new(Duration::from_secs(poll_secs))),
    )
}

/// A provider asking `base`, with `settings`, whose clock reads
/// [`PINNED_NOW`].
fn watched_at(base: &str, settings: SettingsSource<YahooSettings>) -> YahooProvider {
    YahooProvider::clocked(
        YahooProviderConfig { settings },
        Url::parse(base).unwrap(),
        pinned_clock,
    )
}

/// Give `provider` a poll slot that keeps every task it spawns, for a test
/// to count them and await one's end; before the provider's first live
/// session.
fn record_poll_tasks(provider: &mut YahooProvider) -> Spawned {
    let (slot, spawned) =
        PollerSlot::recorded(Arc::clone(&provider.client), provider.settings.clone());
    provider.poller = slot;
    spawned
}

/// A provider asking `base` whose clock stands five minutes after the start
/// of the last day in the rollover fixture, when that answer was given.
fn provider_at_the_rollover(base: &str, poll_secs: u64) -> YahooProvider {
    let settings = SettingsSource::Static(YahooSettings::new(Duration::from_secs(poll_secs)));
    YahooProvider::clocked(
        YahooProviderConfig { settings },
        Url::parse(base).unwrap(),
        || Timestamp((1_796_342_400 + 300) * NANOS_PER_SECOND),
    )
}

/// `body` with its one result changed by `edit`.
fn edited(body: impl AsRef<[u8]>, edit: impl FnOnce(&mut serde_json::Value)) -> Vec<u8> {
    let mut json: serde_json::Value = serde_json::from_slice(body.as_ref()).unwrap();
    edit(&mut json["chart"]["result"][0]);
    json.to_string().into_bytes()
}

/// The columns of a result's quote, each with its name.
fn columns(
    result: &mut serde_json::Value,
) -> impl Iterator<Item = (&str, &mut Vec<serde_json::Value>)> {
    let quote = result["indicators"]["quote"][0].as_object_mut().unwrap();
    quote
        .iter_mut()
        .map(|(name, column)| (name.as_str(), column.as_array_mut().unwrap()))
}

/// The starts of `body`'s rows, in seconds, in the order Yahoo sent them.
fn row_starts(body: &[u8]) -> Vec<i64> {
    let json: serde_json::Value = serde_json::from_slice(body).unwrap();
    let stamps = json["chart"]["result"][0]["timestamp"].as_array().unwrap();
    stamps.iter().map(|t| t.as_i64().unwrap()).collect()
}

/// `body` with its `regularMarketTime` set to `secs` and its last row's
/// volume to `secs` units, so that its last bar has moved on with the time.
fn at_market_time(body: impl AsRef<[u8]>, secs: i64) -> Vec<u8> {
    edited(body, |result| {
        result["meta"]["regularMarketTime"] = secs.into();
        let volumes = result["indicators"]["quote"][0]["volume"]
            .as_array_mut()
            .unwrap();
        *volumes.last_mut().unwrap() = secs.into();
    })
}

/// `body` with its `regularMarketTime` set to `secs` and its rows as they
/// were.
fn with_market_time(body: impl AsRef<[u8]>, secs: i64) -> Vec<u8> {
    edited(body, |result| {
        result["meta"]["regularMarketTime"] = secs.into();
    })
}

/// `body` with its `regularMarketTime` set to `secs` and its last row's
/// values all null, as Yahoo sends a day it has no values for yet.
fn with_last_row_null(body: impl AsRef<[u8]>, secs: i64) -> Vec<u8> {
    edited(body, |result| {
        result["meta"]["regularMarketTime"] = secs.into();
        for (_, column) in columns(result) {
            *column.last_mut().unwrap() = serde_json::Value::Null;
        }
    })
}

/// `body` with the values of the row before its last all null, as Yahoo
/// sends a day it has no values for.
fn with_day_before_null(body: impl AsRef<[u8]>) -> Vec<u8> {
    edited(body, |result| {
        for (_, column) in columns(result) {
            let rows = column.len();
            column[rows - 2] = serde_json::Value::Null;
        }
    })
}

/// `body` with its regular session set to `[start, end)`, in seconds.
fn with_session(body: impl AsRef<[u8]>, start: i64, end: i64) -> Vec<u8> {
    edited(body, |result| {
        let regular = &mut result["meta"]["currentTradingPeriod"]["regular"];
        regular["start"] = start.into();
        regular["end"] = end.into();
    })
}

/// `body` with a regular session long over.
fn closed(body: impl AsRef<[u8]>) -> Vec<u8> {
    with_session(body, 1_000_000_000, 1_000_023_400)
}

/// `body` with a regular session open now and for decades.
fn open(body: impl AsRef<[u8]>) -> Vec<u8> {
    with_session(body, 1_000_000_000, 4_000_000_000)
}

/// `body` as Yahoo would answer it for `symbol`: Yahoo names the symbol it
/// answered for, and the provider serves only an answer naming the symbol
/// asked.
fn answered_for(body: impl AsRef<[u8]>, symbol: &str) -> Vec<u8> {
    edited(body, |result| {
        result["meta"]["symbol"] = symbol.into();
    })
}

/// `body` with its `instrumentType` set to `kind`.
fn with_instrument_type(body: impl AsRef<[u8]>, kind: &str) -> Vec<u8> {
    edited(body, |result| {
        result["meta"]["instrumentType"] = kind.into();
    })
}

/// Whether `err` is the refusal of `asked`, a symbol Yahoo answered for
/// under its own spelling `answered`.
fn is_spelling_refusal(err: &Error, asked: &str, answered: &str) -> bool {
    matches!(
        err,
        Error::ProviderRefused { provider, message }
            if provider == &PROVIDER_ID
                && message.contains(&format!("`{asked}`"))
                && message.contains(&format!("`{answered}`"))
    )
}

/// A session's live handle, then the subscription it became, and the
/// receiving end of its sink.
type Session = (Live, mpsc::Receiver<ProviderEvent>);

/// A live handle on `provider` and the receiving end of its sink, which
/// holds `capacity` events.
async fn live(provider: &YahooProvider, capacity: usize) -> Session {
    let (tx, rx) = mpsc::channel(capacity);
    (Live::new(provider.start_live(tx).await.unwrap()), rx)
}

/// A session's live handle until it subscribes, then the subscription it
/// became: what a session holds, in one place a test can name.
struct Live(std::sync::Mutex<Held>);

/// What a [`Live`] holds.
enum Held {
    Handle(Box<dyn LiveHandle>),
    Subscription(Box<dyn LiveSubscription>),
    /// A refused subscribe consumed the handle.
    Spent,
}

impl Live {
    fn new(handle: Box<dyn LiveHandle>) -> Self {
        Self(std::sync::Mutex::new(Held::Handle(handle)))
    }

    /// Subscribe the handle, as [`LiveHandle::subscribe`] does; a refusal
    /// spends it. A handle subscribes once.
    async fn subscribe(&self, instrument: Instrument, kind: EventKind) -> Result<()> {
        let held = std::mem::replace(&mut *self.0.lock().unwrap(), Held::Spent);
        let Held::Handle(handle) = held else {
            panic!("a live handle subscribes once");
        };
        let subscription = handle
            .subscribe(instrument.clone(), kind)
            .await
            .map_err(|refusal| {
                refusal.into_error(&SubscriptionRef {
                    instrument: instrument.clone(),
                    kind,
                })
            })?;
        *self.0.lock().unwrap() = Held::Subscription(subscription);
        Ok(())
    }

    /// Close the subscription, as [`LiveSubscription::close`] does; a
    /// handle never subscribed is dropped.
    async fn close(self) -> CloseOutcome {
        match self.0.into_inner().unwrap() {
            Held::Subscription(subscription) => subscription.close().await,
            Held::Handle(_) | Held::Spent => CloseOutcome::AlreadyClosed,
        }
    }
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

/// An event on a sink: a live handle's event, or the data a fetch sent.
trait OnSink {
    /// The event as a live handle's sink takes it.
    fn into_event(self) -> ProviderEvent;
}

impl OnSink for ProviderEvent {
    fn into_event(self) -> ProviderEvent {
        self
    }
}

impl OnSink for ProviderData {
    fn into_event(self) -> ProviderEvent {
        ProviderEvent::Data(self)
    }
}

/// Everything already on the sink.
fn drain<T: OnSink>(rx: &mut mpsc::Receiver<T>) -> Vec<ProviderEvent> {
    let mut events = Vec::new();
    while let Ok(ev) = rx.try_recv() {
        events.push(ev.into_event());
    }
    events
}

fn bars(events: &[ProviderEvent]) -> Vec<&ProviderBar> {
    events
        .iter()
        .filter_map(|ev| match ev {
            ProviderEvent::Data(ProviderData::Bar(bar)) => Some(bar),
            _ => None,
        })
        .collect()
}

fn disconnects(events: &[ProviderEvent]) -> Vec<DisconnectCause> {
    events
        .iter()
        .filter_map(|ev| match ev {
            ProviderEvent::Disconnected { cause, .. } => Some(*cause),
            _ => None,
        })
        .collect()
}

fn connects(events: &[ProviderEvent]) -> usize {
    events
        .iter()
        .filter(|ev| matches!(ev, ProviderEvent::Connected))
        .count()
}

fn states(events: &[ProviderEvent]) -> Vec<MarketDataState> {
    events
        .iter()
        .filter_map(|ev| match ev {
            ProviderEvent::DataState { state } => Some(*state),
            _ => None,
        })
        .collect()
}

/// The subscription changes in `events`, as whether each said active.
fn subscription_changes(events: &[ProviderEvent]) -> Vec<bool> {
    events
        .iter()
        .filter_map(|ev| match ev {
            ProviderEvent::Subscription { active } => Some(*active),
            _ => None,
        })
        .collect()
}

/// The messages of the failed subscribes in `events`.
fn subscribe_failures(events: &[ProviderEvent]) -> Vec<String> {
    events
        .iter()
        .filter_map(|ev| match ev {
            ProviderEvent::SubscribeFailed { message } => Some(message.clone()),
            _ => None,
        })
        .collect()
}

/// The message of the [`Error::Provider`] that `err` is.
fn provider_message(err: Error) -> String {
    match err {
        Error::Provider { provider, message } => {
            assert_eq!(provider, PROVIDER_ID);
            message
        }
        other => panic!("not a provider error: {other:?}"),
    }
}

/// How long, in real time, a test waits for a request it expects.
const REAL_WAIT: Duration = Duration::from_secs(5);

/// What `poll` finds, polled until it finds something, waited for in real
/// time: the paused clock cannot time the wait out while a script holds its
/// auto-advance off, so a provider that stops asking fails the test here
/// instead of hanging it. Panics naming `expected` when nothing comes.
async fn in_real_time<T>(
    expected: &str,
    mut poll: impl FnMut() -> std::result::Result<T, String>,
) -> T {
    let deadline = std::time::Instant::now() + REAL_WAIT;
    loop {
        match poll() {
            Ok(found) => return found,
            Err(_) if std::time::Instant::now() < deadline => tokio::task::yield_now().await,
            Err(why) => panic!("expected {expected} within {REAL_WAIT:?} of real time: {why}"),
        }
    }
}

/// The next request the script server answers, waited for in real time
/// (see [`in_real_time`]). Panics naming `expected` when none comes, or at
/// once if the server has gone.
async fn served_as(script: &mut Script, expected: &str) -> Served {
    in_real_time(expected, || match script.served.try_recv() {
        Ok(served) => Ok(served),
        Err(mpsc::error::TryRecvError::Empty) => Err("no request answered".to_string()),
        Err(why) => panic!("expected {expected}: {why}"),
    })
    .await
}

/// When the request the script server now holds was asked, waited for in
/// real time (see [`in_real_time`]): the request has reached the server, so
/// its answer's delay runs from then on the paused clock. A test advancing
/// the clock past an answer's delay waits here first, or the request could
/// still be on its way and its delay start only after the advance.
async fn in_flight_as(script: &Script, expected: &str) -> Instant {
    in_real_time(expected, || {
        script
            .in_flight
            .borrow()
            .ok_or_else(|| "no request held".to_string())
    })
    .await
}

/// Advance the paused clock to `at` and wait for the request the provider
/// makes there to reach the script server, which holds it for its answer's
/// delay. Panics if the request was made at another time, or not at all.
async fn held_from(script: &Script, at: Instant) {
    tokio::time::advance(at.saturating_duration_since(Instant::now())).await;
    let asked = in_flight_as(script, &format!("a request held from {at:?}")).await;
    assert_eq!(asked, at, "request held from another time");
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

/// Two handles on `provider`, AAPL subscribed on the first and SPY on the
/// second, with the subscribes' requests served and their events drained.
async fn aapl_and_spy_apart(provider: &YahooProvider, script: &mut Script) -> (Session, Session) {
    let (a, mut a_rx) = live(provider, 64).await;
    let (b, mut b_rx) = live(provider, 64).await;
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
