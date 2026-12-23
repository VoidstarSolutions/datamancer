//! The provider's direct calls: latest, history, capabilities, list and
//! lookup, adjustments and the data state.

use super::*;

#[test]
fn supports_only_daily_bars_on_both_surfaces() {
    let provider = provider_at("http://127.0.0.1:1", 10);
    for surface in [Surface::Live, Surface::History] {
        for inst in [aapl(), spy(), yahoo_instrument("ANYTHING-USD")] {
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
            .filter(|n| n.asset_class == Some(class) && n.kind == kind && n.surface == surface)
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
async fn the_starter_list_holds_well_known_symbols_of_each_class_once_each() {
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
                .any(|(listed, metadata)| listed == symbol && metadata.asset_class == Some(class)),
            "{symbol} as {class:?}"
        );
    }
    let mut symbols: Vec<_> = entries.iter().map(|(symbol, _)| symbol.as_str()).collect();
    symbols.sort_unstable();
    let total = symbols.len();
    symbols.dedup();
    assert_eq!(symbols.len(), total, "no symbol repeats");
}

#[tokio::test]
async fn capabilities_take_yahoos_class_or_none() {
    let script = serve_script(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (200, with_instrument_type(AAPL, "MUTUALFUND")),
        (404, NOT_FOUND.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let metadata = provider.capabilities(&aapl()).await.unwrap().unwrap();
    assert_eq!(metadata.asset_class, Some(AssetClass::Equity));
    let metadata = provider.capabilities(&spy()).await.unwrap().unwrap();
    assert_eq!(metadata.asset_class, Some(AssetClass::Etf));
    assert!(provider.capabilities(&aapl()).await.unwrap().is_none());
    assert!(provider.capabilities(&aapl()).await.unwrap().is_none());
}

#[tokio::test]
async fn capabilities_report_a_refusal_other_than_not_found_in_yahoos_words() {
    let refused = std::str::from_utf8(NOT_FOUND)
        .unwrap()
        .replacen("\"Not Found\"", "\"Bad Request\"", 1)
        .replacen(
            "No data found, symbol may be delisted",
            "Invalid input - range is not valid",
            1,
        )
        .into_bytes();
    assert_ne!(refused, NOT_FOUND, "fixture carries the code");
    let script = serve_script(vec![(400, refused), (404, NOT_FOUND.into())]).await;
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
    let script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let Some(ProviderData::Bar(bar)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    let chart = decoded(AAPL);
    let last = chart.bars.last().unwrap();
    assert_eq!(bar.source_ts, last.start);
    assert_eq!(bar.close, last.close);
    assert_eq!(bar.instrument, aapl());
    assert_eq!(bar.interval, BarInterval::OneDay);
}

#[tokio::test]
async fn latest_is_the_most_recent_bar_whatever_order_yahoos_rows_come_in() {
    let newest_first = edited(AAPL, |result| {
        result["timestamp"].as_array_mut().unwrap().reverse();
        for (_, column) in columns(result) {
            column.reverse();
        }
    });
    let most_recent = decoded(AAPL).bars.pop().unwrap();

    let script = serve_script(vec![(200, newest_first)]).await;
    let provider = provider_at(&script.base, 10);
    let Some(ProviderData::Bar(bar)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    assert_eq!(bar.source_ts, most_recent.start);
}

#[tokio::test]
async fn fetch_history_sends_split_adjusted_daily_bars_in_order() {
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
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

/// Yahoo's answer can hold rows outside the range asked for (the script
/// server always sends all five). History sends only the bars whose start
/// is in `from <= start < to`: here the first row lies before the range and
/// the last starts at its `to`, so neither is sent, while the row starting
/// at `from` is.
#[tokio::test]
async fn fetch_history_leaves_out_rows_outside_the_range_asked_for() {
    let script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let whole = decoded(AAPL).bars;
    assert_eq!(whole.len(), 5);
    let (tx, mut rx) = mpsc::channel(64);
    provider
        .fetch_history(
            HistoryRequest {
                instrument: aapl(),
                kind: DAILY,
                from: whole[1].start,
                to: whole[4].start,
                adjustment: Adjustment::Split,
            },
            tx,
        )
        .await
        .unwrap();
    let events = drain(&mut rx);
    let days: Vec<Timestamp> = bars(&events).iter().map(|bar| bar.source_ts).collect();
    assert_eq!(days, [whole[1].start, whole[2].start, whole[3].start]);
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

/// Whether `err` is the refusal of an adjustment other than split.
fn is_split_only_refusal(err: &Error) -> bool {
    matches!(
        err,
        Error::ProviderRefused { provider, message }
            if provider == &PROVIDER_ID
                && message.contains("split-adjusted only")
                && message.contains("Adjustment::Split")
    )
}

/// A symbol of the starter list has a known class, so its refusal costs
/// Yahoo no request.
#[tokio::test]
async fn a_starter_stocks_history_refuses_other_adjustments_without_asking() {
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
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
        }
    }
    assert!(script.served.try_recv().is_err(), "nothing was asked");
}

/// Yahoo decides the class of a symbol the starter list does not hold, so
/// the refusal follows its answer.
#[tokio::test]
async fn an_unlisted_stocks_history_refuses_other_adjustments_on_yahoos_class() {
    let mut script = serve_script(vec![(200, answered_for(AAPL, "ZZZZ"))]).await;
    let provider = provider_at(&script.base, 10);
    for inst in [yahoo_instrument("ZZZZ")] {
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
    let script = serve_script(vec![(200, BTC.into())]).await;
    let provider = provider_at(&script.base, 10);
    let btc = btc();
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
async fn an_unlisted_symbols_class_is_decided_on_yahoos_answer() {
    let mut script = serve_script(vec![
        (200, answered_for(AAPL, "ZZZZ")),
        (200, answered_for(AAPL, "ZZZZ")),
        (200, BTC.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    // A symbol the starter list does not hold, so Yahoo's answer decides,
    // on every ask.
    for asked in [yahoo_instrument("ZZZZ"), yahoo_instrument("ZZZZ")] {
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
            history(yahoo_instrument("BTC-USD"), DAILY, Adjustment::All),
            tx,
        )
        .await
        .unwrap();
    assert!(!bars(&drain(&mut rx)).is_empty());
}

/// [`pinned_clock`] stands outside the provider's hold on crypto history at
/// the start of each UTC day.
#[test]
fn the_pinned_clock_stands_outside_the_hold() {
    assert!(chart::unsettled_days(pinned_clock()).is_none());
}

/// [`pinned_clock`] reads at least a day after the market time of every
/// recorded answer, so each recorded session is over by the tests' clock.
#[test]
fn the_pinned_clock_stands_a_day_after_every_recording() {
    let now = pinned_clock();
    for (name, body) in [
        ("AAPL", AAPL),
        ("SPY", SPY),
        ("BTC", BTC),
        ("ROLLOVER", ROLLOVER),
    ] {
        let answered = chart::parse_chart(body).unwrap().market_time;
        assert!(
            answered.0 + SECS_PER_DAY * NANOS_PER_SECOND <= now.0,
            "{name} was answered at {answered:?}, less than a day before {now:?}"
        );
    }
}

/// Whether `err` is the refusal of a symbol whose Yahoo instrument type is
/// `kind`, a type the provider does not serve.
fn is_unserved_type_refusal(err: &Error, symbol: &str, kind: &str) -> bool {
    matches!(
        err,
        Error::ProviderRefused { provider, message }
            if provider == &PROVIDER_ID
                && message.contains(symbol)
                && message.contains(kind)
                && message.contains("not served")
    )
}

#[tokio::test(start_paused = true)]
async fn latest_refuses_a_symbol_whose_type_yahoo_does_not_serve_naming_the_type() {
    let fund = answered_for(with_instrument_type(AAPL, "MUTUALFUND"), "VFIAX");
    let script = serve_script(vec![(200, fund)]).await;
    let provider = provider_at(&script.base, 10);
    let fund = yahoo_instrument("VFIAX");
    let result = provider.latest(&fund, DAILY).await;
    assert!(
        matches!(&result, Err(err) if is_unserved_type_refusal(err, "VFIAX", "MUTUALFUND")),
        "{result:?}"
    );
}

/// The type is refused before the adjustment is looked at: a request at
/// the one adjustment stocks are served at and one at the default are told
/// the same thing.
#[tokio::test(start_paused = true)]
async fn fetch_history_refuses_a_symbol_whose_type_yahoo_does_not_serve_naming_the_type() {
    let index = answered_for(with_instrument_type(AAPL, "INDEX"), "^GSPC");
    let mut script = serve_script(vec![(200, index)]).await;
    let provider = provider_at(&script.base, 10);
    let index = yahoo_instrument("^GSPC");
    for adjustment in [Adjustment::Split, Adjustment::All] {
        let (tx, mut rx) = mpsc::channel(64);
        let result = provider
            .fetch_history(history(index.clone(), DAILY, adjustment), tx)
            .await;
        assert!(
            matches!(&result, Err(err) if is_unserved_type_refusal(err, "^GSPC", "INDEX")),
            "{adjustment:?}: {result:?}"
        );
        assert!(drain(&mut rx).is_empty(), "no bar of a refused symbol");
        served(&mut script).await;
        next_turn().await;
    }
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
fn crypto_with_a_recent_price_is_delayed_whatever_its_session() {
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
        Err(SubscribeError::ProviderDisabled)
    ));
}

#[tokio::test(start_paused = true)]
async fn crypto_bars_come_through_with_no_volume() {
    let script = serve_script(vec![
        (200, BTC.into()),
        (200, BTC.into()),
        (200, closed(BTC)),
    ])
    .await;
    // A minute after Yahoo's time for the fixture's latest price.
    let provider = YahooProvider::clocked(
        YahooProviderConfig::default(),
        Url::parse(&script.base).unwrap(),
        || Timestamp((1_796_310_063 + 60) * NANOS_PER_SECOND),
    );
    let btc = btc();

    let Some(ProviderData::Bar(latest)) = provider.latest(&btc, DAILY).await.unwrap() else {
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
    let (handle, mut rx) = live(&provider, 64).await;
    handle.subscribe(btc, DAILY).await.unwrap();
    let live = drain(&mut rx);
    assert_eq!(
        states(&live),
        [MarketDataState::Delayed],
        "a market that never closes: Yahoo's session is not what decides"
    );
    let live = bars(&live);
    assert_eq!(live.len(), 1, "the last bar on subscribe");
    assert_eq!(live[0].volume, Quantity::ZERO);
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// The bytes of an answer refused as too large were read all the same.
#[tokio::test]
async fn the_bytes_of_an_answer_refused_as_too_large_are_counted() {
    const OVERSIZED: &[u8] = &[b' '; 2 * 1024 * 1024 + 1];
    let base = super::super::test_support::serve_unsized(OVERSIZED).await;
    let provider = provider_at(&base, 10);
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(err.to_string().contains("more than"), "{err}");
    let bytes = provider.metrics().expect("yahoo keeps metrics").bytes();
    assert!(bytes > 0, "over 2 MiB was read; counted {bytes}");
}

/// Yahoo answers `aapl` with the chart of `AAPL`. Served, `yahoo:aapl` and
/// `yahoo:AAPL` would be two instruments for one security, so the spelling
/// Yahoo does not use is refused, naming the one it does.
#[tokio::test]
async fn latest_refuses_a_symbol_yahoo_answers_under_another_spelling() {
    let script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let result = provider.latest(&yahoo_instrument("aapl"), DAILY).await;
    assert!(
        matches!(&result, Err(err) if is_spelling_refusal(err, "aapl", "AAPL")),
        "{result:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn fetch_history_refuses_a_symbol_yahoo_answers_under_another_spelling() {
    let script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let request = HistoryRequest {
        instrument: yahoo_instrument("aapl"),
        kind: DAILY,
        from: Timestamp(1_795_000_000_000_000_000),
        to: PINNED_NOW,
        adjustment: Adjustment::Split,
    };
    let result = provider.fetch_history(request, tx).await;
    assert!(
        matches!(&result, Err(err) if is_spelling_refusal(err, "aapl", "AAPL")),
        "{result:?}"
    );
    assert!(
        drain(&mut rx).is_empty(),
        "no bar sent for a refused symbol"
    );
}

/// A spelling Yahoo does not use names no instrument, so its capabilities
/// are unknown, as an unknown symbol's are.
#[tokio::test]
async fn capabilities_of_a_symbol_yahoo_answers_under_another_spelling_are_none() {
    let script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let metadata = provider
        .capabilities(&yahoo_instrument("aapl"))
        .await
        .unwrap();
    assert!(metadata.is_none(), "{metadata:?}");
}

/// Yahoo's symbols are not one shape: a symbol Yahoo answers under its own
/// spelling is served whatever that shape.
#[tokio::test(start_paused = true)]
async fn a_symbol_in_yahoos_own_spelling_is_served() {
    let script = serve_script(vec![(200, AAPL.into()), (200, BTC.into())]).await;
    let provider = provider_at(&script.base, 10);
    for instrument in [aapl(), btc()] {
        let latest = provider.latest(&instrument, DAILY).await;
        assert!(
            matches!(&latest, Ok(Some(ProviderData::Bar(bar))) if bar.instrument == instrument),
            "{instrument}: {latest:?}"
        );
        next_turn().await;
    }
}
