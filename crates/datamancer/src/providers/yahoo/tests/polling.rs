//! Live subscription and the poll task.

use super::*;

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
                Some(ControlKind::SubscriptionChanged { instrument: i, kind, active: true })
                    if i == instrument && *kind == DAILY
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
    let (handle, mut rx) = live(&provider, 64).await;

    handle.subscribe(aapl(), DAILY).await.unwrap();
    let events = drain(&mut rx);
    let (changed, state, bar) = subscribe_order(&events, &aapl(), MarketDataState::Delayed);
    assert!(changed < state && state < bar, "{events:?}");
    let last = decoded(AAPL).bars.pop().unwrap();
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
    let (handle, mut rx) = live(&provider, 64).await;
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

#[tokio::test(start_paused = true)]
async fn subscribe_to_an_unknown_symbol_fails_in_yahoos_words() {
    let script = serve_script(vec![(404, NOT_FOUND.into()), (200, SPY.into())]).await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let nope = yahoo_instrument("NOPE");
    let err = handle.subscribe(nope.clone(), DAILY).await.unwrap_err();
    assert!(
        matches!(
            &err,
            Error::ProviderRefused { message, .. }
                if message.contains("No data found, symbol may be delisted")
        ),
        "{err:?}"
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

/// A symbol Yahoo answers under another spelling is refused at subscribe,
/// at once and in words, the way an unknown one is: nothing on the sink and
/// no route to poll.
#[tokio::test(start_paused = true)]
async fn subscribe_to_a_symbol_yahoo_answers_under_another_spelling_fails_at_once() {
    let mut script = serve_script(vec![(200, AAPL.into()), (200, SPY.into())]).await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    let lower = yahoo_instrument("aapl");
    let result = handle.subscribe(lower.clone(), DAILY).await;
    assert!(
        matches!(&result, Err(err) if is_spelling_refusal(err, "aapl", "AAPL")),
        "{result:?}"
    );
    served(&mut script).await;
    assert!(drain(&mut rx).is_empty(), "nothing sent for a refused pair");
    quiet_until(&mut script, t0 + 11 * SECOND).await;
    handle.unsubscribe(lower, DAILY).await.unwrap();
}

/// A symbol Yahoo knows, of a type the provider does not serve, is refused
/// at subscribe the way an unknown one is: with an error, nothing on the
/// sink, and no route to poll.
#[tokio::test(start_paused = true)]
async fn subscribe_to_a_symbol_whose_type_yahoo_does_not_serve_fails_naming_the_type() {
    let mut script = serve_script(vec![
        (
            200,
            answered_for(with_instrument_type(AAPL, "MUTUALFUND"), "VFIAX"),
        ),
        (200, SPY.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    let fund = yahoo_instrument("VFIAX");
    let result = handle.subscribe(fund.clone(), DAILY).await;
    assert!(
        matches!(
            &result,
            Err(Error::ProviderRefused { provider, message })
                if provider == &PROVIDER_ID
                    && message.contains("VFIAX")
                    && message.contains("MUTUALFUND")
        ),
        "{result:?}"
    );
    served(&mut script).await;
    assert!(drain(&mut rx).is_empty(), "nothing sent for a refused pair");
    // No route was made, so no round asks for it.
    quiet_until(&mut script, t0 + 11 * SECOND).await;
    handle.unsubscribe(fund, DAILY).await.unwrap();
    assert!(
        drain(&mut rx).is_empty(),
        "nothing sent for a pair not held"
    );
    handle.subscribe(spy(), DAILY).await.unwrap();
    assert_eq!(bars(&drain(&mut rx)).len(), 1);
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn polling_spaces_symbols_across_the_interval_and_sends_only_newer_bars() {
    let later = at_market_time(AAPL, AAPL_TIME + 60);
    let mut script = serve_script(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (200, AAPL.into()),
        (200, SPY.into()),
        (200, later),
        (200, SPY.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    subscribe_aapl_and_spy(&*handle, &mut script, &mut rx).await;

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
    let (handle, mut rx) = live(&provider, 64).await;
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
        (200, AAPL.into()),
        (200, with_last_row_null(AAPL, AAPL_TIME + 60)),
        (200, with_market_time(AAPL, AAPL_TIME + 120)),
        (200, at_market_time(AAPL, AAPL_TIME + 180)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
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
        (200, AAPL.into()),
        (200, SPY.into()),
        (500, b"".into()),
        (200, at_market_time(SPY, AAPL_TIME + 600)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    subscribe_aapl_and_spy(&*handle, &mut script, &mut rx).await;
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
        (200, SPY.into()),
        (500, b"".into()),
        (200, spy_at(1)),
        (500, b"".into()),
        (200, spy_at(2)),
        (200, b"<html>".into()),
        (200, spy_at(3)),
        (200, open(AAPL)),
        (200, spy_at(4)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    subscribe_aapl_and_spy(&*handle, &mut script, &mut rx).await;
    let aapl_states = |events: &[MarketEvent]| states_of(events, &aapl());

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
        (404, NOT_FOUND.into()),
        (200, open(AAPL)),
        (404, NOT_FOUND.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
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
    let mut script = serve_script(vec![(200, AAPL.into()), (404, NOT_FOUND.into())]).await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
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
async fn three_failed_rounds_disconnect_then_recover() {
    let mut script = serve_script(vec![
        (200, closed(AAPL)),
        (500, b"".into()),
        (500, b"".into()),
        (200, b"<html>".into()),
        (200, at_market_time(closed(AAPL), AAPL_TIME + SECS_PER_DAY)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let subscribed = drain(&mut rx);
    assert_eq!(
        connects(&subscribed),
        1,
        "the first subscribe tells the sink"
    );
    let t0 = Instant::now();

    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 20 * SECOND).await;
    assert!(drain(&mut rx).is_empty(), "two failed rounds say nothing");
    request_at(&mut script, t0 + 30 * SECOND).await;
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

    // The good answer reconnects and sends the bar.
    request_at(&mut script, t0 + 40 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(connects(&events), 1);
    assert!(disconnects(&events).is_empty());
    assert_eq!(bars(&events).len(), 1);
    assert_eq!(states(&events), [MarketDataState::DelayedFrozen]);
    request_at(&mut script, t0 + 50 * SECOND).await;
    assert!(drain(&mut rx).is_empty());
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn disabling_stops_polling_and_reenabling_resumes() {
    let mut script = serve_script(vec![
        (200, AAPL.into()),
        (200, at_market_time(AAPL, AAPL_TIME + 60)),
    ])
    .await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (handle, mut rx) = live(&provider, 64).await;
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

/// A handle with no route while the provider is down is sent no
/// `ProviderDisconnected`, so its next subscribe does not tell it
/// `ProviderConnected` a second time: it was last told connected, and still
/// is.
#[tokio::test(start_paused = true)]
async fn a_handle_unrouted_through_an_outage_is_not_told_connected_again() {
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (handle, mut rx) = live(&provider, 64).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    handle.unsubscribe(aapl(), DAILY).await.unwrap();
    let mut events = drain(&mut rx);

    settings_tx.send(None).unwrap();
    settle().await;
    settings_tx.send(Some(YahooSettings::default())).unwrap();
    settle().await;
    next_turn().await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    events.extend(drain(&mut rx));

    assert_eq!(
        (connects(&events), disconnects(&events).len()),
        (1, 0),
        "connected twice, never told disconnected: {events:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_interval_below_the_floor_is_raised_to_it() {
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 1);
    let (handle, _rx) = live(&provider, 64).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let t0 = Instant::now();
    quiet_until(&mut script, t0 + 4 * SECOND).await;
    request_at(&mut script, t0 + 5 * SECOND).await;
    assert!(handle.close().await.is_ok());
}

#[tokio::test(start_paused = true)]
async fn a_huge_poll_interval_does_not_end_the_poll_task() {
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = watched_at(
        &script.base,
        SettingsSource::Static(YahooSettings::new(Duration::MAX)),
    );
    let (handle, _rx) = live(&provider, 64).await;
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
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (handle, _rx) = live(&provider, 64).await;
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
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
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

// ---------------------------------------------------------------------------
// One poll task for the whole provider
// ---------------------------------------------------------------------------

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
        (200, AAPL.into()),
        (200, SPY.into()),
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
async fn late_answers_bring_no_unspaced_catch_up() {
    let late = Duration::from_secs(8);
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL.into()),
        (late, 200, AAPL.into()),
        (late, 200, AAPL.into()),
        (late, 200, AAPL.into()),
        (Duration::ZERO, 200, AAPL.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 5);
    let (handle, _rx) = live(&provider, 64).await;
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
        (Duration::ZERO, 200, AAPL.into()),
        (Duration::ZERO, 200, SPY.into()),
        (Duration::ZERO, 200, BTC.into()),
        (late, 200, AAPL.into()),
        (Duration::ZERO, 200, AAPL.into()),
    ])
    .await;
    // Three symbols over nine seconds: a slot every three seconds.
    let provider = provider_at(&script.base, 9);
    let slot = 3 * SECOND;
    let (handle, _rx) = live(&provider, 256).await;
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    next_turn().await;
    handle.subscribe(btc(), DAILY).await.unwrap();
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
        (Duration::ZERO, 200, AAPL.into()),
        (Duration::from_hours(24 * 365), 200, AAPL.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, _rx) = live(&provider, 64).await;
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

/// Let the tasks and the local server run for a while of real time.
async fn real_settle() {
    let until = std::time::Instant::now() + Duration::from_millis(200);
    while std::time::Instant::now() < until {
        tokio::task::yield_now().await;
    }
}

/// A request in flight is still driven while the poll task waits for room in
/// another handle's full sink: Yahoo answers SPY's poll one second after it
/// was asked, well inside the HTTP timeout, and the answer reaches SPY's
/// handle once the full sink is read, however long that took.
#[tokio::test(start_paused = true)]
async fn an_answer_given_while_another_handles_sink_is_full_is_sent_once_it_is_read() {
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL.into()),
        (Duration::ZERO, 200, SPY.into()),
        (Duration::ZERO, 200, AAPL.into()),
        (SECOND, 200, at_market_time(SPY, AAPL_TIME + 60)),
        (Duration::ZERO, 200, at_market_time(SPY, AAPL_TIME + 120)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    // Room for exactly what a subscribe sends: connected, change, state, bar.
    let (a, mut a_rx) = live(&provider, 4).await;
    let (b, mut b_rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    a.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    b.subscribe(spy(), DAILY).await.unwrap();
    for _ in 0..2 {
        served(&mut script).await;
    }
    assert_eq!(a_rx.len(), 4, "the first handle's sink is full and unread");
    drain(&mut b_rx);

    // The round: AAPL at 10 s (unchanged, nothing sent), SPY at 15 s.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    tokio::time::advance(t0 + 15 * SECOND - Instant::now()).await;
    real_settle().await;
    // SPY's request is in flight. The first handle unsubscribes: the poll
    // task waits for room in its sink to say so.
    let a = std::sync::Arc::new(a);
    let unsubscribing = {
        let a = std::sync::Arc::clone(&a);
        tokio::spawn(async move { a.unsubscribe(aapl(), DAILY).await })
    };
    real_settle().await;
    assert!(
        !unsubscribing.is_finished(),
        "the unsubscribe waits for room"
    );

    // Yahoo answers SPY after one second; the sink stays unread for ten
    // more, past the HTTP timeout.
    tokio::time::advance(SECOND).await;
    let spy_poll = served_as(&mut script, "SPY's poll answer").await;
    real_settle().await;
    tokio::time::advance(10 * SECOND).await;
    assert_eq!(asked(&spy_poll.head), "SPY");
    assert_eq!(
        spy_poll.at - spy_poll.asked,
        SECOND,
        "answered in one second"
    );
    real_settle().await;

    // The full sink is read at last.
    drain(&mut a_rx);
    real_settle().await;
    assert!(unsubscribing.is_finished());
    real_settle().await;
    let b_events = drain(&mut b_rx);
    let volumes: Vec<Quantity> = bars(&b_events).iter().map(|bar| bar.volume).collect();
    let units = |secs: i64| Quantity(u64::try_from(secs).unwrap() * Quantity::SCALE);
    assert!(
        volumes.contains(&units(AAPL_TIME + 60)),
        "the answer Yahoo gave within a second was thrown away: {b_events:?}"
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
    let mut script = serve_script(vec![
        (200, closed(AAPL)),
        (200, closed(SPY)),
        (500, b"".into()),
    ])
    .await;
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
        (200, AAPL.into()),
        (200, SPY.into()),
        (200, AAPL.into()),
        (200, SPY.into()),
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
    let mut script = serve_script(vec![(200, AAPL.into()), (200, SPY.into())]).await;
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
    let mut script = serve_script(vec![(200, AAPL.into()), (200, SPY.into())]).await;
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
    let mut script = serve_script(vec![(200, AAPL.into()), (500, b"".into())]).await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (handle, mut rx) = live(&provider, 64).await;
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
        (200, SPY.into()),                          // subscribe SPY
        (500, b"".into()),                          // round: AAPL at 10 s fails
        (200, open(AAPL)),                          // re-subscribe AAPL at 12 s
        (200, at_market_time(SPY, AAPL_TIME + 60)), // round: SPY at 15 s
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    subscribe_aapl_and_spy(&*handle, &mut script, &mut rx).await;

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
    let aapl_unknown = states_of(&events, &aapl()).contains(&MarketDataState::Unknown);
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
    answers.extend(vec![(500, Vec::new()); 7]);
    answers.push((200, open(SPY)));
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 256).await;
    let t0 = Instant::now();
    subscribe_aapl_and_spy(&*handle, &mut script, &mut rx).await;

    for round in 1..=3 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    let outage = drain(&mut rx);
    assert_eq!(disconnects(&outage), [DisconnectCause::Error]);
    let unknown_for = |events: &[MarketEvent], wanted: &Instrument| {
        states_of(events, wanted)
            .iter()
            .filter(|state| **state == MarketDataState::Unknown)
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

/// Crypto has no session to judge by, so its state follows Yahoo's own time
/// for its latest price: updating while that is recent, frozen once it has
/// stood still for [`CRYPTO_FROZEN_AFTER`], however long the poll interval.
#[test]
fn crypto_reads_frozen_once_yahoos_time_for_it_stands_still() {
    let now = Timestamp(1_796_342_400 * NANOS_PER_SECOND);
    let limit = i64::try_from(CRYPTO_FROZEN_AFTER.as_nanos()).unwrap();
    let no_session = (Timestamp(0), Timestamp(0));
    let state = |age: i64| {
        data_state(
            Some(AssetClass::Crypto),
            no_session,
            Timestamp(now.0 - age),
            now,
        )
    };
    assert_eq!(state(0), MarketDataState::Delayed);
    assert_eq!(state(limit - 1), MarketDataState::Delayed);
    assert_eq!(state(limit), MarketDataState::DelayedFrozen);
    // A market time ahead of the clock is recent, not stale.
    assert_eq!(state(-60_000_000_000), MarketDataState::Delayed);
}

/// A day Yahoo sends as two rows is one bar, the later row's: a poll that
/// finds nothing changed sends nothing again.
#[tokio::test(start_paused = true)]
async fn a_day_sent_as_two_rows_is_not_sent_again_when_nothing_changed() {
    // AAPL with its last row doubled: same timestamp, a slightly larger volume.
    let doubled = edited(AAPL, |result| {
        let stamps = result["timestamp"].as_array_mut().unwrap();
        let last = stamps.last().unwrap().clone();
        stamps.push(last);
        for (name, column) in columns(result) {
            let last = column.last().unwrap().clone();
            column.push(if name == "volume" {
                (last.as_u64().unwrap() + 100).into()
            } else {
                last
            });
        }
    });
    // The same rows, Yahoo's market time one minute on.
    let later = with_market_time(&doubled, AAPL_TIME + 60);
    let mut script = serve_script(vec![(200, doubled), (200, later)]).await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    let first: Vec<Bar> = bars(&events).into_iter().cloned().collect();
    assert_eq!(first.len(), 1, "{first:?}");

    request_at(&mut script, t0 + 10 * SECOND).await;
    let events = drain(&mut rx);
    let again = bars(&events);
    assert!(
        again
            .iter()
            .all(|bar| (bar.source_ts, bar.close, bar.volume)
                != (first[0].source_ts, first[0].close, first[0].volume)),
        "the bar already sent was sent again: {again:?}"
    );
    assert!(
        again.is_empty(),
        "no row changed, yet bars were sent: {again:?}"
    );
    assert!(handle.close().await.is_ok());
}

/// AAPL and SPY polled from `answers` by a provider that watches its
/// settings, the same settings sent again two seconds after the first
/// round's AAPL request, and SPY then asked for five seconds after AAPL,
/// as in every round. The script and the settings' sender are given back
/// to outlive the session.
async fn settings_resent_mid_round(
    answers: Vec<(u16, Vec<u8>)>,
) -> (Session, Script, watch::Sender<Option<YahooSettings>>) {
    let mut script = serve_script(answers).await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    subscribe_aapl_and_spy(&*handle, &mut script, &mut rx).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    tokio::time::advance(2 * SECOND).await;
    settings_tx.send(Some(YahooSettings::default())).unwrap();
    settle().await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 15 * SECOND).await),
        "SPY"
    );
    ((handle, rx), script, settings_tx)
}

/// Module doc, Polling: "once every poll interval it fetches each subscribed
/// symbol", and a change that leaves the provider enabled "takes effect
/// from the next" round. The same settings sent again mid-round do not
/// push the rest of the round back by an interval.
#[tokio::test(start_paused = true)]
async fn the_same_settings_sent_again_mid_round_do_not_delay_the_rest_of_it() {
    let ((handle, _rx), _script, _settings) = settings_resent_mid_round(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (200, AAPL.into()),
        (200, SPY.into()),
    ])
    .await;
    assert!(handle.close().await.is_ok());
}

/// Module doc, Faults: when Yahoo "refused the symbol in its own words ...,
/// the pair's handle is told a `subscription_error`". Settings sent again
/// between the refusal and the round's next request do not lose it.
#[tokio::test(start_paused = true)]
async fn a_refusal_is_told_though_the_settings_are_sent_again_mid_round() {
    let ((handle, mut rx), _script, _settings) = settings_resent_mid_round(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (404, NOT_FOUND.into()),
        (200, SPY.into()),
    ])
    .await;
    settle().await;

    let errors = subscription_errors(&drain(&mut rx));
    assert!(
        errors.iter().any(|(symbol, _)| symbol == "AAPL"),
        "AAPL was refused in Yahoo's words and not told: {errors:?}"
    );
    assert!(handle.close().await.is_ok());
}

/// Module doc: "a disabled source stops the polling at once and tells every
/// handle with a subscription `ProviderDisconnected`". Disabled while a poll
/// fetch is in flight (Yahoo slow to answer), the handle is told at once,
/// and the answer, when it lands, sends no bar.
#[tokio::test(start_paused = true)]
async fn disabling_during_an_in_flight_poll_fetch_tells_the_handle_at_once() {
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL.into()),
        (
            Duration::from_secs(8),
            200,
            at_market_time(AAPL, AAPL_TIME + 60),
        ),
    ])
    .await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    drain(&mut rx);

    // The round's fetch goes out at t0 + 10 s; Yahoo takes 8 s to answer.
    tokio::time::advance(t0 + 10 * SECOND - Instant::now()).await;
    settle().await;
    settings_tx.send(None).unwrap();
    settle().await;
    let at_once = drain(&mut rx);
    tokio::time::advance(8 * SECOND).await;
    served(&mut script).await;
    settle().await;
    let later = drain(&mut rx);
    assert_eq!(
        disconnects(&at_once),
        [DisconnectCause::Disabled],
        "told at once: {at_once:?}; told after the answer: {later:?}"
    );
    assert!(
        bars(&later).is_empty(),
        "a bar sent after the provider was disabled: {later:?}"
    );
}

/// Module doc: "a disabled source stops the polling at once and
/// tells every handle with a subscription `ProviderDisconnected`"; `Poller::fetch`
/// rustdoc: settings that disable the provider abandon the request. Here the
/// answer lands while the poll task is busy with another handle's command
/// (waiting for room in a full sink), and the provider is disabled before that
/// command finishes. The answer must not be sent as a bar after the disable.
#[tokio::test(start_paused = true)]
async fn disabling_while_an_answer_waits_behind_a_command_sends_no_bar() {
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL.into()),
        (Duration::ZERO, 200, SPY.into()),
        (Duration::ZERO, 200, AAPL.into()),
        (SECOND, 200, at_market_time(SPY, AAPL_TIME + 60)),
        (Duration::ZERO, 200, at_market_time(SPY, AAPL_TIME + 120)),
    ])
    .await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let (a, mut a_rx) = live(&provider, 4).await;
    let (b, mut b_rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    a.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    b.subscribe(spy(), DAILY).await.unwrap();
    for _ in 0..2 {
        served(&mut script).await;
    }
    assert_eq!(a_rx.len(), 4);
    drain(&mut b_rx);
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    tokio::time::advance(t0 + 15 * SECOND - Instant::now()).await;
    real_settle().await;
    let a = std::sync::Arc::new(a);
    let unsubscribing = {
        let a = std::sync::Arc::clone(&a);
        tokio::spawn(async move { a.unsubscribe(aapl(), DAILY).await })
    };
    real_settle().await;
    assert!(!unsubscribing.is_finished());
    tokio::time::advance(SECOND).await;
    let spy_poll = served_as(&mut script, "SPY's poll answer").await;
    assert_eq!(asked(&spy_poll.head), "SPY");
    real_settle().await;

    // Disabled while the answer waits behind the blocked command.
    settings_tx.send(None).unwrap();
    real_settle().await;
    drain(&mut a_rx);
    real_settle().await;
    assert!(unsubscribing.is_finished());
    let b_events = drain(&mut b_rx);
    assert!(
        bars(&b_events).is_empty(),
        "a bar was sent after the provider was disabled: {b_events:?}"
    );
    drop(b);
}

/// Module doc: a bar is sent when it is "neither older than nor the same as
/// the one last sent: a day whose values go back to ones sent earlier is
/// sent again with them". A day's values A, then B, then A
/// again, Yahoo's time moving on each time, send A, B and A.
#[tokio::test(start_paused = true)]
async fn a_day_whose_values_return_to_earlier_ones_is_sent_again_with_them() {
    let mut script = serve_script(vec![
        (200, AAPL.into()),
        (200, at_market_time(AAPL, AAPL_TIME + 60)),
        (200, with_market_time(AAPL, AAPL_TIME + 120)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let mut sent: Vec<Bar> = bars(&drain(&mut rx)).into_iter().cloned().collect();
    request_at(&mut script, t0 + 10 * SECOND).await;
    sent.extend(bars(&drain(&mut rx)).into_iter().cloned());
    request_at(&mut script, t0 + 20 * SECOND).await;
    sent.extend(bars(&drain(&mut rx)).into_iter().cloned());
    let values: Vec<_> = sent.iter().map(|b| (b.source_ts, b.volume)).collect();
    assert_eq!(values.len(), 3, "{sent:?}");
    assert_eq!(
        values[0], values[2],
        "the first values sent again: {sent:?}"
    );
    assert_ne!(values[0], values[1], "{sent:?}");
    assert!(handle.close().await.is_ok());
}
