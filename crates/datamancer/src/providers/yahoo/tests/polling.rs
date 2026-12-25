//! Live subscription and the poll task.

use super::*;

/// The positions in `events` of the subscription's acknowledgement, its
/// state (which must be `want`) and `instrument`'s bar.
fn subscribe_order(
    events: &[ProviderEvent],
    instrument: &Instrument,
    want: MarketDataState,
) -> (usize, usize, usize) {
    let changed = events
        .iter()
        .position(|ev| matches!(ev, ProviderEvent::Subscription { active: true }))
        .expect("Subscription");
    let state = events
        .iter()
        .position(|ev| matches!(ev, ProviderEvent::DataState { state } if *state == want))
        .expect("DataState");
    let bar = events
        .iter()
        .position(|ev| {
            matches!(ev, ProviderEvent::Data(ProviderData::Bar(bar)) if bar.instrument == *instrument)
        })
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
    let (other, mut other_rx) = live(&provider, 64).await;
    other.subscribe(spy(), DAILY).await.unwrap();
    let events = drain(&mut other_rx);
    let (changed, state, bar) = subscribe_order(&events, &spy(), MarketDataState::DelayedFrozen);
    assert!(changed < state && state < bar, "{events:?}");
    assert_eq!(handle.close().await, CloseOutcome::Released);
    assert_eq!(other.close().await, CloseOutcome::Released);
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn subscribe_to_an_unknown_symbol_fails_in_yahoos_words() {
    let script = serve_script(vec![(404, NOT_FOUND.into()), (200, SPY.into())]).await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let nope = yahoo_instrument("NOPE");
    let err = handle.subscribe(nope, DAILY).await.unwrap_err();
    assert!(
        matches!(
            &err,
            Error::ProviderRefused { message, .. }
                if message.contains("No data found, symbol may be delisted")
        ),
        "{err:?}"
    );
    assert!(drain(&mut rx).is_empty(), "nothing sent for a refused pair");
    next_turn().await;
    let (handle, mut rx) = live(&provider, 64).await;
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
    let result = handle.subscribe(lower, DAILY).await;
    assert!(
        matches!(&result, Err(err) if is_spelling_refusal(err, "aapl", "AAPL")),
        "{result:?}"
    );
    served(&mut script).await;
    assert!(drain(&mut rx).is_empty(), "nothing sent for a refused pair");
    quiet_until(&mut script, t0 + 11 * SECOND).await;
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
    let result = handle.subscribe(fund, DAILY).await;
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
    let (handle, mut rx) = live(&provider, 64).await;
    handle.subscribe(spy(), DAILY).await.unwrap();
    assert_eq!(bars(&drain(&mut rx)).len(), 1);
    assert_eq!(handle.close().await, CloseOutcome::Released);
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
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;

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
    for rx in [&mut a_rx, &mut b_rx] {
        assert!(drain(rx).is_empty(), "no newer bar, no changed state");
    }

    assert_eq!(
        asked(&request_at(&mut script, t0 + 20 * SECOND).await),
        "AAPL"
    );
    let events = drain(&mut a_rx);
    assert_eq!(bars(&events).len(), 1, "AAPL's market time advanced");
    assert!(states(&events).is_empty(), "the state did not change");
    assert!(drain(&mut b_rx).is_empty());
    assert_eq!(
        asked(&request_at(&mut script, t0 + 25 * SECOND).await),
        "SPY"
    );
    for rx in [&mut a_rx, &mut b_rx] {
        assert!(drain(rx).is_empty());
    }
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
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
    let first: Vec<ProviderBar> = bars(&events).into_iter().cloned().collect();
    assert_eq!(first.len(), 1, "the subscribe sends the last bar Yahoo has");

    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 20 * SECOND).await;
    let events = drain(&mut rx);
    let again: Vec<&ProviderBar> = bars(&events);
    assert!(
        again.is_empty(),
        "the same bar (source_ts {:?}) was sent {} more time(s): {again:?}",
        first[0].source_ts,
        again.len()
    );
    assert_eq!(handle.close().await, CloseOutcome::Released);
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
    let today: ProviderBar = bars(&events)[0].clone();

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
    assert_eq!(handle.close().await, CloseOutcome::Released);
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
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 15 * SECOND).await;
    let a_events = drain(&mut a_rx);
    let b_events = drain(&mut b_rx);
    assert!(bars(&a_events).is_empty());
    let got = bars(&b_events);
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].instrument, spy());
    assert!(disconnects(&a_events).is_empty());
    assert!(disconnects(&b_events).is_empty());
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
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
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;

    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 15 * SECOND).await;
    let events = drain(&mut a_rx);
    let spy_events = drain(&mut b_rx);
    assert_eq!(subscribe_failures(&events), ["yahoo answered HTTP 500"]);
    assert!(subscription_changes(&events).is_empty(), "{events:?}");
    assert_eq!(states(&events), [MarketDataState::Unknown]);
    assert_eq!(bars(&spy_events).len(), 1, "SPY still comes through");
    assert!(subscribe_failures(&spy_events).is_empty(), "{spy_events:?}");
    assert!(disconnects(&events).is_empty() && disconnects(&spy_events).is_empty());

    // The same failure again says nothing more.
    request_at(&mut script, t0 + 20 * SECOND).await;
    request_at(&mut script, t0 + 25 * SECOND).await;
    let events = drain(&mut a_rx);
    assert!(subscribe_failures(&events).is_empty(), "{events:?}");
    assert!(states(&events).is_empty());

    // A different failure is reported; the state is already Unknown.
    request_at(&mut script, t0 + 30 * SECOND).await;
    request_at(&mut script, t0 + 35 * SECOND).await;
    let events = drain(&mut a_rx);
    let errors = subscribe_failures(&events);
    assert_eq!(errors.len(), 1, "{events:?}");
    assert!(errors[0].contains("malformed"), "{errors:?}");
    assert!(states(&events).is_empty());

    // A success restores the state and acknowledges the pair again, the
    // acknowledgement first; SPY, never failing, is not acknowledged again.
    request_at(&mut script, t0 + 40 * SECOND).await;
    request_at(&mut script, t0 + 45 * SECOND).await;
    let events = drain(&mut a_rx);
    assert!(subscribe_failures(&events).is_empty());
    assert_eq!(states(&events), [MarketDataState::Delayed]);
    assert_eq!(subscription_changes(&events), [true], "{events:?}");
    assert!(
        matches!(
            events.first(),
            Some(ProviderEvent::Subscription { active: true })
        ),
        "{events:?}"
    );
    let spy_events = drain(&mut b_rx);
    assert!(subscribe_failures(&spy_events).is_empty());
    assert!(
        subscription_changes(&spy_events).is_empty(),
        "{spy_events:?}"
    );
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

/// A pair failing, closed and subscribed afresh on another handle, is
/// reported again when it fails again.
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
    assert_eq!(subscribe_failures(&events).len(), 1);
    assert_eq!(states(&events), [MarketDataState::Unknown]);

    // The re-subscribe's fetch succeeds.
    tokio::time::advance(SECOND).await;
    let (again, mut rx) = live(&provider, 64).await;
    assert_eq!(handle.close().await, CloseOutcome::Released);
    again.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    assert_eq!(states(&drain(&mut rx)), [MarketDataState::Delayed]);

    request_at(&mut script, t0 + 20 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(states(&events), [MarketDataState::Unknown], "{events:?}");
    assert_eq!(subscribe_failures(&events).len(), 1, "{events:?}");
    assert_eq!(again.close().await, CloseOutcome::Released);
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
        subscribe_failures(&events),
        ["yahoo chart: Not Found: No data found, symbol may be delisted"]
    );
    assert_eq!(states(&events), [MarketDataState::Unknown]);
    assert_eq!(handle.close().await, CloseOutcome::Released);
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
    let reason = events.iter().find_map(|ev| match ev {
        ProviderEvent::Disconnected { reason, .. } => Some(reason.clone()),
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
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
    let (other, mut other_rx) = live(&provider, 64).await;
    assert!(matches!(
        other.subscribe(spy(), DAILY).await,
        Err(Error::ProviderDisabled { .. })
    ));
    assert!(drain(&mut rx).is_empty(), "one disabled disconnect");
    assert!(drain(&mut other_rx).is_empty());
    drop(other);

    settings_tx.send(Some(YahooSettings::default())).unwrap();
    settle().await;
    let resumed = Instant::now();
    request_at(&mut script, resumed + 10 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(connects(&events), 1);
    assert_eq!(
        subscription_changes(&events),
        [true],
        "the resumed pair is acknowledged: {events:?}"
    );
    assert_eq!(bars(&events).len(), 1);
    assert_eq!(handle.close().await, CloseOutcome::Released);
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn a_huge_poll_interval_does_not_end_the_poll_task() {
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
    let mut provider = watched_at(
        &script.base,
        SettingsSource::Static(YahooSettings::new(Duration::MAX)),
    );
    let spawned = record_poll_tasks(&mut provider);
    let (handle, _rx) = live(&provider, 64).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    settle().await;
    let task = spawned.take_last().unwrap();
    assert!(
        !task.is_finished(),
        "the poll task ended with a live handle: {:?}",
        task.await
    );
    assert_eq!(handle.close().await, CloseOutcome::Released);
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn close_ends_the_pair_and_drops_the_sink() {
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let (other, _other_rx) = live(&provider, 64).await;
    let (handle, mut rx) = live(&provider, 64).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    drain(&mut rx);
    assert_eq!(handle.close().await, CloseOutcome::Released);
    assert_eq!(
        drain(&mut rx),
        [ProviderEvent::Subscription { active: false }]
    );
    assert!(rx.recv().await.is_none(), "close drops the sink");
    // The task lives on for the other handle, and polls nothing.
    quiet_until(&mut script, Instant::now() + 60 * SECOND).await;
    assert_eq!(other.close().await, CloseOutcome::AlreadyClosed);
}

/// A subscribe whose session has gone, its sink closed, finds no session
/// to carry the pair and fails as a fault of the provider, not as a closed
/// session.
#[tokio::test(start_paused = true)]
async fn a_subscribe_whose_sink_has_closed_is_a_provider_fault() {
    let script = serve_script(vec![(200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let (handle, rx) = live(&provider, 64).await;
    drop(rx);
    let refused = handle
        .subscribe(aapl(), DAILY)
        .await
        .expect_err("no session to carry the pair");
    provider_message(refused);
}

/// A subscribe to a kind Yahoo does not serve live is refused as
/// unsupported.
#[tokio::test(start_paused = true)]
async fn a_subscribe_to_a_kind_yahoo_does_not_serve_live_is_unsupported() {
    // Refused before Yahoo is asked: no request reaches this address.
    let provider = provider_at("http://127.0.0.1:9", 10);
    let (handle, _rx) = live(&provider, 64).await;
    let err = handle.subscribe(spy(), EventKind::Trade).await.unwrap_err();
    assert!(
        matches!(&err, Error::UnsupportedEventKind { .. }),
        "{err:?}"
    );
}

// ---------------------------------------------------------------------------
// One poll task for the whole provider
// ---------------------------------------------------------------------------

/// Every instrument `events` carry a bar for.
fn instruments_in(events: &[ProviderEvent]) -> Vec<Instrument> {
    bars(events)
        .into_iter()
        .map(|bar| bar.instrument.clone())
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
    let mut provider = provider_at(&script.base, 10);
    let spawned = record_poll_tasks(&mut provider);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    assert_eq!(spawned.count(), 1, "one poll task for both handles");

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
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

/// A subscribe that takes over a pair another handle still routes, its
/// close never having arrived, tells that handle its subscription ended
/// before the pair moves.
#[tokio::test(start_paused = true)]
async fn a_pair_taken_over_by_another_handle_tells_the_first_its_subscription_ended() {
    let mut script = serve_script(vec![(200, AAPL.into()), (200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let (a, mut a_rx) = live(&provider, 64).await;
    let (b, mut b_rx) = live(&provider, 64).await;
    a.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    drain(&mut a_rx);

    next_turn().await;
    b.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    assert_eq!(
        drain(&mut a_rx),
        [ProviderEvent::Subscription { active: false }]
    );
    let taken = drain(&mut b_rx);
    assert_eq!(subscription_changes(&taken), [true], "{taken:?}");
    assert_eq!(bars(&taken).len(), 1, "{taken:?}");

    // The first handle no longer holds the pair: its close sends nothing,
    // and the pair stays with the second.
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert!(drain(&mut a_rx).is_empty());
    assert!(drain(&mut b_rx).is_empty());
    assert_eq!(b.close().await, CloseOutcome::Released);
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
        held_from(&script, t0 + asked_at * SECOND).await;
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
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
    let (spy_handle, _spy_rx) = live(&provider, 256).await;
    let (btc_handle, _btc_rx) = live(&provider, 256).await;
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    next_turn().await;
    spy_handle.subscribe(spy(), DAILY).await.unwrap();
    next_turn().await;
    btc_handle.subscribe(btc(), DAILY).await.unwrap();
    for _ in 0..3 {
        served(&mut script).await;
    }

    // The round's first request, at 9 s, is answered eight seconds late.
    held_from(&script, t0 + 9 * SECOND).await;
    tokio::time::advance(t0 + 17 * SECOND - Instant::now()).await;
    let first = served_as(&mut script, "the late answer at 17 s").await;
    assert_eq!(first.asked, t0 + 9 * SECOND);

    // The other two follow a slot apart.
    let second = served_as(&mut script, "the round's second request").await;
    quiet_until(&mut script, second.asked + slot - Duration::from_millis(1)).await;
    request_at(&mut script, second.asked + slot).await;
    assert_eq!(handle.close().await, CloseOutcome::Released);
    assert_eq!(spy_handle.close().await, CloseOutcome::Released);
    assert_eq!(btc_handle.close().await, CloseOutcome::Released);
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
    held_from(&script, t0 + 10 * SECOND).await;

    let close = tokio::spawn(handle.close());
    let deadline = std::time::Instant::now() + REAL_WAIT;
    while !close.is_finished() {
        assert!(
            std::time::Instant::now() < deadline,
            "the close waited on the fetch in flight"
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(close.await.unwrap(), CloseOutcome::Released);
}

/// One handle that stops reading stalls no other: the poll task never waits
/// on a sink. AAPL's handle has room for what its subscribe sends and is
/// never read while SPY's handle gets its bars, the outage and the recovery
/// on time. AAPL's sink, read at last, is owed a gap for the bars it lost
/// and the latest control of each class, its end among them, after a close
/// made while it was full; then it closes.
#[tokio::test(start_paused = true)]
async fn a_handle_that_stops_reading_stalls_no_other() {
    let mut answers = vec![
        (200, closed(AAPL)),
        (200, closed(SPY)),
        (200, at_market_time(closed(AAPL), AAPL_TIME + 60)),
        (200, at_market_time(closed(SPY), AAPL_TIME + 60)),
    ];
    answers.extend(vec![(500, Vec::new()); 6]);
    answers.extend([
        (200, at_market_time(closed(AAPL), AAPL_TIME + 120)),
        (200, at_market_time(closed(SPY), AAPL_TIME + 120)),
    ]);
    let mut script = serve_script(answers).await;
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
    assert_eq!(a_rx.len(), 4, "AAPL's sink is full and unread");
    drain(&mut b_rx);

    // AAPL's new bar finds no room; SPY's reaches its handle at once.
    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 15 * SECOND).await;
    assert_eq!(bars(&drain(&mut b_rx)).len(), 1, "SPY's bar on time");

    // Three failed rounds: SPY's handle hears the outage at once.
    for round in 2..=4 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    let outage = drain(&mut b_rx);
    assert_eq!(disconnects(&outage), [DisconnectCause::Error], "{outage:?}");

    // AAPL's answer brings the provider back: SPY's handle is told it is
    // connected and its pair active, then gets its own bar.
    request_at(&mut script, t0 + 50 * SECOND).await;
    let back = drain(&mut b_rx);
    assert_eq!(connects(&back), 1, "{back:?}");
    assert_eq!(subscription_changes(&back), [true], "{back:?}");
    request_at(&mut script, t0 + 55 * SECOND).await;
    assert_eq!(bars(&drain(&mut b_rx)).len(), 1, "SPY's bar on time");
    assert_eq!(a_rx.len(), 4, "AAPL's sink is still full and unread");

    // AAPL's handle closes while its sink is full, and is not kept waiting.
    let closed = tokio::time::timeout(SECOND, a.close())
        .await
        .expect("the close waits on no sink");
    assert_eq!(closed, CloseOutcome::Released, "the handle was known");

    // AAPL's sink is read at last: what its subscribe sent, then what it
    // was owed, as it has room, then its end, and the sink closes.
    let subscribed = drain(&mut a_rx);
    let lost_at = bars(&subscribed)[0].source_ts;
    let mut owed = Vec::new();
    for _ in 0..10 {
        tokio::time::advance(crate::providers::delivery::CATCH_UP_EVERY).await;
        settle().await;
        while let Ok(ev) = a_rx.try_recv() {
            owed.push(ev);
        }
        if a_rx.is_closed() && a_rx.is_empty() {
            break;
        }
    }
    let state = states(&subscribed)[0];
    assert_eq!(
        owed,
        [
            ProviderEvent::Gap {
                span: datamancer_core::GapSpan::new(lost_at, Timestamp(lost_at.0 + 1)),
            },
            ProviderEvent::Disconnected {
                reason: "yahoo answered HTTP 500".to_string(),
                cause: DisconnectCause::Error,
            },
            ProviderEvent::Connected,
            ProviderEvent::DataState { state },
            ProviderEvent::Subscription { active: false },
        ],
    );
    assert!(a_rx.recv().await.is_none(), "the sink closes after its end");
    assert_eq!(b.close().await, CloseOutcome::Released);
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
        subscribe_failures(&a_events).is_empty() && subscribe_failures(&b_events).is_empty(),
        "an outage is the provider's, not each pair's"
    );
    assert_eq!(states(&a_events), [MarketDataState::Unknown]);
    assert_eq!(states(&b_events), [MarketDataState::Unknown]);
    assert!(instruments_in(&a_events).iter().all(|i| *i == aapl()));
    assert!(instruments_in(&b_events).iter().all(|i| *i == spy()));
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

/// With the network gone, a round ends at its first unanswered fetch: a
/// long watch list is reported down after three short rounds, each one
/// request held to the client's limit, not after three rounds of a request
/// per symbol.
#[tokio::test(start_paused = true)]
async fn an_unreachable_yahoo_disconnects_in_three_rounds_however_long_the_list() {
    let interval = 10 * SECOND;
    let watched: Vec<Instrument> = (0..20)
        .map(|n| Instrument::new(PROVIDER_ID, format!("S{n:02}")).unwrap())
        .collect();
    let mut answers: Vec<_> = watched
        .iter()
        .map(|instrument| {
            let body = answered_for(closed(AAPL), instrument.symbol());
            (Duration::ZERO, 200, body)
        })
        .collect();
    answers.push((Duration::from_hours(1), 200, AAPL.into()));
    let mut script = serve_slow_script_until_hang_up(answers).await;
    let provider = provider_at(&script.base, interval.as_secs());
    let t0 = Instant::now();
    let mut sessions = one_session_each(&provider, &mut script, &watched).await;

    let first_silent = t0 + interval;
    let mut polls = Vec::new();
    for round in 0..3 {
        held_from(&script, first_silent + round * TIMEOUT).await;
        tokio::time::advance(TIMEOUT).await;
        polls.push(served_as(&mut script, "a poll the client gave up on").await);
    }
    let mut told = vec![Vec::new(); sessions.len()];
    in_real_time("every handle told the provider is down", || {
        for ((_, rx), events) in sessions.iter_mut().zip(&mut told) {
            events.extend(drain(rx));
        }
        let down = told.iter().filter(|e| !disconnects(e).is_empty()).count();
        if down == told.len() {
            Ok(())
        } else {
            Err(format!(
                "{down} of {} told after {} polls",
                told.len(),
                polls.len()
            ))
        }
    })
    .await;
    for events in &told {
        assert_eq!(disconnects(events), [DisconnectCause::Error], "{events:?}");
    }
    assert!(
        Instant::now() - first_silent <= 3 * (TIMEOUT + interval) + SECOND,
        "down {:?} after the first silent poll",
        Instant::now() - first_silent
    );
    assert!(
        script.served.try_recv().is_err(),
        "a fourth poll was given up on before the disconnect"
    );
    let asked: Vec<_> = polls.iter().map(|poll| poll.asked).collect();
    assert_eq!(
        asked,
        [0, 1, 2].map(|round| first_silent + round * TIMEOUT),
        "one poll a round"
    );
    for (handle, _) in sessions {
        assert_eq!(handle.close().await, CloseOutcome::Released);
    }
}

/// The network going away partway through a round Yahoo has answered ends
/// that round at its second silent fetch in a row, so a long watch list is
/// reported down after three short rounds more, not after a request per
/// symbol still left in the round.
#[tokio::test(start_paused = true)]
async fn an_outage_partway_through_a_round_ends_it_at_two_silent_fetches() {
    let interval = 10 * SECOND;
    let watched: Vec<Instrument> = (0..20)
        .map(|n| Instrument::new(PROVIDER_ID, format!("S{n:02}")).unwrap())
        .collect();
    let mut answers: Vec<_> = watched
        .iter()
        .map(|instrument| {
            let body = answered_for(closed(AAPL), instrument.symbol());
            (Duration::ZERO, 200, body)
        })
        .collect();
    answers.push((Duration::ZERO, 200, answered_for(closed(AAPL), "S00")));
    answers.push((Duration::from_hours(1), 200, AAPL.into()));
    let mut script = serve_slow_script_until_hang_up(answers).await;
    let provider = provider_at(&script.base, interval.as_secs());
    let t0 = Instant::now();
    let mut sessions = one_session_each(&provider, &mut script, &watched).await;

    let round = t0 + interval;
    assert_eq!(asked(&request_at(&mut script, round).await), "S00");
    let first_silent = round + interval / 20;
    for poll in 0..5 {
        held_from(&script, first_silent + poll * TIMEOUT).await;
        tokio::time::advance(TIMEOUT).await;
        served_as(&mut script, "a poll the client gave up on").await;
    }
    let mut told = vec![Vec::new(); sessions.len()];
    in_real_time("every handle told the provider is down", || {
        for ((_, rx), events) in sessions.iter_mut().zip(&mut told) {
            events.extend(drain(rx));
        }
        let down = told.iter().filter(|e| !disconnects(e).is_empty()).count();
        if down == told.len() {
            Ok(())
        } else {
            Err(format!(
                "{down} of {} told after five silent polls",
                told.len()
            ))
        }
    })
    .await;
    for events in &told {
        assert_eq!(disconnects(events), [DisconnectCause::Error], "{events:?}");
    }
    for (handle, _) in sessions {
        assert_eq!(handle.close().await, CloseOutcome::Released);
    }
}

/// A silent fetch in a round Yahoo has answered is that symbol's failure
/// alone: the round goes on to the symbols after it.
#[tokio::test(start_paused = true)]
async fn a_silent_fetch_after_an_answer_does_not_end_the_round() {
    let interval = 12 * SECOND;
    let mut script = serve_slow_script_until_hang_up(vec![
        (Duration::ZERO, 200, closed(AAPL)),
        (Duration::ZERO, 200, closed(BTC)),
        (Duration::ZERO, 200, closed(SPY)),
        (Duration::ZERO, 200, closed(AAPL)),
        (Duration::from_hours(1), 200, closed(BTC)),
        (Duration::ZERO, 200, closed(SPY)),
        (Duration::ZERO, 200, closed(AAPL)),
    ])
    .await;
    let provider = provider_at(&script.base, interval.as_secs());
    let t0 = Instant::now();
    let mut sessions = one_session_each(&provider, &mut script, &[aapl(), btc(), spy()]).await;

    let spacing = interval / 3;
    let round = t0 + interval;
    assert_eq!(asked(&request_at(&mut script, round).await), "AAPL");
    held_from(&script, round + spacing).await;
    tokio::time::advance(TIMEOUT).await;
    served_as(&mut script, "BTC-USD's poll, given up on").await;
    let after_btc = round + spacing + TIMEOUT;
    assert_eq!(
        asked(&request_at(&mut script, after_btc).await),
        "SPY",
        "the round asks the symbol after the silent one"
    );
    // SPY ended the first round; the next, overdue, starts at once.
    assert_eq!(
        asked(&request_at(&mut script, after_btc + MIN_REQUEST_GAP).await),
        "AAPL"
    );
    let told: Vec<_> = sessions.iter_mut().map(|(_, rx)| drain(rx)).collect();
    assert!(told.iter().all(|e| disconnects(e).is_empty()), "{told:?}");
    let failed: Vec<_> = told.iter().map(|e| subscribe_failures(e).len()).collect();
    assert_eq!(failed, [0, 1, 0], "only BTC-USD failed: {told:?}");
    for (handle, _) in sessions {
        assert_eq!(handle.close().await, CloseOutcome::Released);
    }
}

/// A live handle on `provider` for each of `instruments`, each subscribed
/// in turn with its subscribe's request served, and its events drained.
async fn one_session_each(
    provider: &YahooProvider,
    script: &mut Script,
    instruments: &[Instrument],
) -> Vec<Session> {
    let mut sessions = Vec::new();
    for instrument in instruments {
        let (handle, mut rx) = live(provider, 64).await;
        handle.subscribe(instrument.clone(), DAILY).await.unwrap();
        served(script).await;
        next_turn().await;
        drain(&mut rx);
        sessions.push((handle, rx));
    }
    sessions
}

/// After an outage, the answer that brings the provider back tells every
/// handle with a route that it is connected and then that each of its pairs
/// is active again, before any other pair is asked: a session whose pair the
/// outage left in doubt does not wait for a bar, which can be hours away,
/// to hear it.
#[tokio::test(start_paused = true)]
async fn the_answer_after_an_outage_acknowledges_every_routed_pair() {
    let mut answers = vec![(200, closed(AAPL)), (200, closed(SPY))];
    answers.extend(vec![(500, Vec::new()); 6]);
    answers.extend([(200, closed(AAPL)), (200, closed(SPY))]);
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    for round in 1..=3 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    for rx in [&mut a_rx, &mut b_rx] {
        let outage = drain(rx);
        assert_eq!(disconnects(&outage), [DisconnectCause::Error]);
        assert!(subscription_changes(&outage).is_empty(), "{outage:?}");
    }

    // AAPL's answer brings the provider back; SPY is not yet asked.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 40 * SECOND).await),
        "AAPL"
    );
    for rx in [&mut a_rx, &mut b_rx] {
        let back = drain(rx);
        assert_eq!(connects(&back), 1, "{back:?}");
        assert_eq!(subscription_changes(&back), [true], "{back:?}");
        let connected = back.iter().position(|ev| *ev == ProviderEvent::Connected);
        let active = back
            .iter()
            .position(|ev| *ev == ProviderEvent::Subscription { active: true });
        assert!(connected < active, "{back:?}");
    }

    // SPY's own answer acknowledges nothing again.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 45 * SECOND).await),
        "SPY"
    );
    let spy_events = drain(&mut b_rx);
    assert!(
        subscription_changes(&spy_events).is_empty(),
        "{spy_events:?}"
    );
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

/// After an outage, when the answer that brings the provider back is a
/// rate limit or a refusal of AAPL, AAPL's handle is told the provider is
/// connected and that AAPL's subscribe failed, but not that AAPL is active;
/// SPY's handle is acknowledged once SPY's round comes, after `aapl_answer`'s.
/// The events of each handle from the answer on are given back.
async fn outage_then_aapl_answered_with(
    aapl_answer: (u16, Vec<u8>),
    spy_after: u32,
) -> (Vec<ProviderEvent>, Vec<ProviderEvent>) {
    let mut answers = vec![(200, closed(AAPL)), (200, closed(SPY))];
    answers.extend(vec![(500, Vec::new()); 6]);
    answers.extend([aapl_answer, (200, closed(SPY))]);
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    for round in 1..=3 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    drain(&mut a_rx);
    drain(&mut b_rx);
    assert_eq!(
        asked(&request_at(&mut script, t0 + 40 * SECOND).await),
        "AAPL"
    );
    assert_eq!(
        asked(&request_at(&mut script, t0 + spy_after * SECOND).await),
        "SPY"
    );
    let aapl_events = drain(&mut a_rx);
    let spy_events = drain(&mut b_rx);
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
    (aapl_events, spy_events)
}

/// The two handles' events from [`outage_then_aapl_answered_with`]: AAPL
/// connected and failed, never acknowledged; SPY connected and acknowledged.
fn assert_only_spy_acknowledged(aapl_events: &[ProviderEvent], spy_events: &[ProviderEvent]) {
    assert_eq!(connects(aapl_events), 1, "{aapl_events:?}");
    assert_eq!(subscribe_failures(aapl_events).len(), 1, "{aapl_events:?}");
    assert!(
        subscription_changes(aapl_events).is_empty(),
        "AAPL's own answer failed, yet it was acknowledged: {aapl_events:?}"
    );
    assert_eq!(connects(spy_events), 1, "{spy_events:?}");
    assert_eq!(subscription_changes(spy_events), [true], "{spy_events:?}");
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_ending_an_outage_does_not_acknowledge_the_limited_pair() {
    // The rate limit ends the round and doubles the interval: SPY is asked
    // first in the next round, twenty seconds on.
    let (aapl_events, spy_events) =
        outage_then_aapl_answered_with((429, b"Too Many Requests".to_vec()), 60).await;
    assert_only_spy_acknowledged(&aapl_events, &spy_events);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_ending_an_outage_does_not_acknowledge_the_refused_pair() {
    let (aapl_events, spy_events) =
        outage_then_aapl_answered_with((404, NOT_FOUND.into()), 45).await;
    assert_only_spy_acknowledged(&aapl_events, &spy_events);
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

    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(
        drain(&mut a_rx),
        [ProviderEvent::Subscription { active: false }]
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
    assert_eq!(b.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn the_poll_task_ends_after_the_last_close() {
    let mut script = serve_script(vec![(200, AAPL.into()), (200, SPY.into())]).await;
    let mut provider = provider_at(&script.base, 10);
    let spawned = record_poll_tasks(&mut provider);
    let ((a, _a_rx), (b, _b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    let task = spawned.take_last().expect("the poll task runs");
    assert_eq!(a.close().await, CloseOutcome::Released);
    settle().await;
    assert!(!task.is_finished(), "one handle remains");
    assert_eq!(b.close().await, CloseOutcome::Released);
    // Let the clock auto-advance, so a task that never ends fails the
    // timeout rather than hanging the test.
    drop(script);
    tokio::time::timeout(Duration::from_mins(1), task)
        .await
        .expect("the poll task ends")
        .expect("without a panic");
}

/// A subscription dropped without a close, its sink's receiver gone,
/// releases its pair, as `LiveSubscription` says: the poll task stops
/// polling it while another handle keeps the task running.
#[tokio::test(start_paused = true)]
async fn a_subscription_dropped_without_close_is_polled_no_more() {
    let mut script = serve_script(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (200, SPY.into()),
        (200, SPY.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, a_rx), (b, _b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    drop((a, a_rx));
    settle().await;
    // Each round asks SPY alone, at the round's start.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "SPY"
    );
    quiet_until(&mut script, t0 + 20 * SECOND - Duration::from_millis(1)).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 20 * SECOND).await),
        "SPY"
    );
    assert_eq!(b.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn the_poll_task_ends_when_the_last_handle_is_dropped() {
    let mut script = serve_script(vec![(200, AAPL.into()), (200, SPY.into())]).await;
    let mut provider = provider_at(&script.base, 10);
    let spawned = record_poll_tasks(&mut provider);
    let ((a, _a_rx), (b, _b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    let task = spawned.take_last().expect("the poll task runs");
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
    assert_eq!(spawned.count(), 2);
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// A pair reads `Unknown` only until a fetch for it succeeds, so a round's
/// failure is dropped when another handle subscribes the pair afresh before
/// the round ends.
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
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;

    // The round's first request, AAPL's, fails.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    // Before the round's second request another handle subscribes AAPL,
    // taking it over, and that fetch succeeds.
    tokio::time::advance(2 * SECOND).await;
    let (c, mut c_rx) = live(&provider, 64).await;
    c.subscribe(aapl(), DAILY).await.unwrap();
    assert_eq!(asked(&served(&mut script).await.head), "AAPL");
    settle().await;
    drain(&mut a_rx);
    let before = drain(&mut c_rx);
    assert!(subscribe_failures(&before).is_empty(), "{before:?}");

    // SPY is answered, which ends the round.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 15 * SECOND).await),
        "SPY"
    );
    let events = drain(&mut c_rx);
    let aapl_unknown = states(&events).contains(&MarketDataState::Unknown);
    assert!(
        subscribe_failures(&events).is_empty() && !aapl_unknown,
        "AAPL's latest fetch succeeded, yet after it the pair was told: {:?} (Unknown: {aapl_unknown})",
        subscribe_failures(&events)
    );
    assert!(
        drain(&mut a_rx).is_empty(),
        "the first handle was told it ended"
    );
    assert!(subscribe_failures(&drain(&mut b_rx)).is_empty());
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
    assert_eq!(c.close().await, CloseOutcome::Released);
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
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;

    for round in 1..=3 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    let outage = drain(&mut a_rx);
    assert_eq!(disconnects(&outage), [DisconnectCause::Error]);
    let unknowns = |events: &[ProviderEvent]| {
        states(events)
            .iter()
            .filter(|state| **state == MarketDataState::Unknown)
            .count()
    };
    assert_eq!(unknowns(&outage), 1, "{outage:?}");
    drain(&mut b_rx);

    // The provider comes back for SPY; AAPL's fetch still fails.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 40 * SECOND).await),
        "AAPL"
    );
    assert_eq!(
        asked(&request_at(&mut script, t0 + 45 * SECOND).await),
        "SPY"
    );
    let back = drain(&mut a_rx);
    assert_eq!(connects(&back), 1, "{back:?}");
    assert_eq!(subscribe_failures(&back).len(), 1, "{back:?}");
    assert_eq!(
        unknowns(&back),
        0,
        "AAPL was told Unknown by the outage and has been told nothing since, \
         yet it is told Unknown again: {back:?}"
    );
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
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
    let first: Vec<ProviderBar> = bars(&events).into_iter().cloned().collect();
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// AAPL and SPY, each on its own handle, polled from `answers` by a
/// provider that watches its settings, the same settings sent again two
/// seconds after the first round's AAPL request, and SPY then asked for five
/// seconds after AAPL, as in every round. AAPL's session and then SPY's are
/// given back, with the script and the settings' sender, to outlive the
/// sessions.
async fn settings_resent_mid_round(
    answers: Vec<(u16, Vec<u8>)>,
) -> (
    Session,
    Session,
    Script,
    watch::Sender<Option<YahooSettings>>,
) {
    let mut script = serve_script(answers).await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let t0 = Instant::now();
    let (aapl_session, spy_session) = aapl_and_spy_apart(&provider, &mut script).await;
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
    (aapl_session, spy_session, script, settings_tx)
}

/// Module doc, Polling: "once every poll interval it fetches each subscribed
/// symbol", and a change that leaves the provider enabled "takes effect
/// from the next" round. The same settings sent again mid-round do not
/// push the rest of the round back by an interval.
#[tokio::test(start_paused = true)]
async fn the_same_settings_sent_again_mid_round_do_not_delay_the_rest_of_it() {
    let ((a, _a_rx), (b, _b_rx), _script, _settings) = settings_resent_mid_round(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (200, AAPL.into()),
        (200, SPY.into()),
    ])
    .await;
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

/// Module doc, Faults: when Yahoo "refused the symbol in its own words ...,
/// the pair's handle is sent `ProviderEvent::SubscribeFailed`". Settings sent again
/// between the refusal and the round's next request do not lose it.
#[tokio::test(start_paused = true)]
async fn a_refusal_is_told_though_the_settings_are_sent_again_mid_round() {
    let ((a, mut a_rx), (b, _b_rx), _script, _settings) = settings_resent_mid_round(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (404, NOT_FOUND.into()),
        (200, SPY.into()),
    ])
    .await;
    settle().await;

    let errors = subscribe_failures(&drain(&mut a_rx));
    assert_eq!(
        errors.len(),
        1,
        "AAPL was refused in Yahoo's words and not told: {errors:?}"
    );
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

/// Module doc: "a disabled source stops the polling at once and sends every
/// handle with a subscription `ProviderEvent::Disconnected`". Disabled while a poll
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
    held_from(&script, t0 + 10 * SECOND).await;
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
    let mut sent: Vec<ProviderBar> = bars(&drain(&mut rx)).into_iter().cloned().collect();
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// A pair already failing alone (refused) goes through an
/// outage; the answer that brings the provider back refuses it the same way
/// again. After that reconnect its handle hears `Connected`, so per
/// `LiveHandle::subscribe` it must then hear `Subscription { active: true }`
/// or `SubscribeFailed` for its pair.
#[tokio::test(start_paused = true)]
async fn a_pair_failing_before_an_outage_is_answered_after_the_reconnect() {
    let mut answers = vec![(200, closed(AAPL)), (200, closed(SPY))];
    answers.extend([(404, NOT_FOUND.into()), (200, closed(SPY))]);
    answers.extend(vec![(500, Vec::new()); 6]);
    answers.extend([(404, NOT_FOUND.into()), (200, closed(SPY))]);
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;

    // Round 1: AAPL refused alone, SPY answered.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    assert_eq!(
        asked(&request_at(&mut script, t0 + 15 * SECOND).await),
        "SPY"
    );
    let failed = drain(&mut a_rx);
    assert_eq!(subscribe_failures(&failed).len(), 1, "{failed:?}");

    // Rounds 2-4: the outage.
    for round in 2..=4 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    let outage = drain(&mut a_rx);
    assert_eq!(disconnects(&outage), [DisconnectCause::Error], "{outage:?}");
    drain(&mut b_rx);

    // Round 5: AAPL's refusal is Yahoo's answer, so the provider is back.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 50 * SECOND).await),
        "AAPL"
    );
    assert_eq!(
        asked(&request_at(&mut script, t0 + 55 * SECOND).await),
        "SPY"
    );
    let back = drain(&mut a_rx);
    assert_eq!(connects(&back), 1, "{back:?}");
    assert!(
        !subscription_changes(&back).is_empty() || !subscribe_failures(&back).is_empty(),
        "AAPL's handle heard Connected but neither an acknowledgement nor a failure: {back:?}"
    );
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

/// As the test above, but the pair failing alone is asked second in each
/// round, after the answer that brings the provider back: still failing, it
/// is not acknowledged before a fetch of its own, which is refused again
/// and reported.
#[tokio::test(start_paused = true)]
async fn a_pair_failing_before_an_outage_is_not_acknowledged_before_its_own_fetch() {
    let mut answers = vec![(200, closed(AAPL)), (200, closed(SPY))];
    answers.extend([(200, closed(AAPL)), (404, NOT_FOUND.into())]);
    answers.extend(vec![(500, Vec::new()); 6]);
    answers.extend([(200, closed(AAPL)), (404, NOT_FOUND.into())]);
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;

    // Round 1: AAPL answered, SPY refused alone.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    assert_eq!(
        asked(&request_at(&mut script, t0 + 15 * SECOND).await),
        "SPY"
    );
    let failed = drain(&mut b_rx);
    assert_eq!(subscribe_failures(&failed).len(), 1, "{failed:?}");

    // Rounds 2-4: the outage.
    for round in 2..=4 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    let outage = drain(&mut b_rx);
    assert_eq!(disconnects(&outage), [DisconnectCause::Error], "{outage:?}");
    drain(&mut a_rx);

    // Round 5: AAPL answers (provider back), SPY refused again.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 50 * SECOND).await),
        "AAPL"
    );
    assert_eq!(
        asked(&request_at(&mut script, t0 + 55 * SECOND).await),
        "SPY"
    );
    let back = drain(&mut b_rx);
    assert_eq!(connects(&back), 1, "{back:?}");
    assert!(
        subscription_changes(&back).is_empty(),
        "SPY, refused by the venue on this connection, was told it is active: {back:?}"
    );
    assert_eq!(subscribe_failures(&back).len(), 1, "{back:?}");
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

/// Module doc: after the provider is disabled and enabled again, "the next
/// answer sends them `Connected` and then each of their pairs
/// `Subscription { active: true }` ...; a pair failing alone waits for a
/// fetch of its own". AAPL's fetch fails in a round the disable cuts short,
/// before Yahoo answered anything else in it, so AAPL was never reported
/// failing. Once the provider is enabled again, the answer to another
/// handle's subscribe brings it back: AAPL's handle hears `Connected`, and
/// must hear AAPL acknowledged with it, as SPY's handle hears SPY.
#[tokio::test(start_paused = true)]
async fn a_pair_whose_fetch_failed_in_a_round_cut_short_by_a_disable_is_acknowledged_on_the_next_answer()
 {
    let mut script = serve_script(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (500, Vec::new()),
        (200, BTC.into()),
    ])
    .await;
    let (settings_tx, settings_rx) = watch::channel(Some(YahooSettings::default()));
    let provider = watched_at(&script.base, SettingsSource::Watch(settings_rx));
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;

    // Round 1: AAPL's fetch fails; the provider is disabled before SPY's turn.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 10 * SECOND).await),
        "AAPL"
    );
    tokio::time::advance(2 * SECOND).await;
    settings_tx.send(None).unwrap();
    settle().await;
    for rx in [&mut a_rx, &mut b_rx] {
        let down = drain(rx);
        assert_eq!(disconnects(&down), [DisconnectCause::Disabled], "{down:?}");
        assert!(subscribe_failures(&down).is_empty(), "{down:?}");
    }

    settings_tx.send(Some(YahooSettings::default())).unwrap();
    settle().await;
    next_turn().await;
    let (c, _c_rx) = live(&provider, 64).await;
    c.subscribe(btc(), DAILY).await.unwrap();
    assert_eq!(asked(&served(&mut script).await.head), "BTC-USD");
    settle().await;

    for rx in [&mut a_rx, &mut b_rx] {
        let back = drain(rx);
        assert_eq!(connects(&back), 1, "{back:?}");
        assert_eq!(
            subscription_changes(&back),
            [true],
            "a handle heard Connected but not its pair acknowledged: {back:?}"
        );
    }
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
    assert_eq!(c.close().await, CloseOutcome::Released);
}

/// As `LiveHandle::subscribe` promises, after every connect each live subscription is told
/// it is active or that its subscribe failed. After an outage, AAPL's fetch
/// in the first round back fails; before the round's next request another
/// handle subscribes BTC-USD, whose fetch succeeds and tells AAPL's handle
/// the provider is connected. The rest of the round fails too, and the
/// rounds after it, until the provider is reported down again: AAPL's
/// handle is owed an answer for AAPL on the connection between.
#[tokio::test(start_paused = true)]
async fn a_pair_failing_when_another_subscribe_reconnects_is_answered_on_that_connection() {
    let mut answers = vec![(200, closed(AAPL)), (200, closed(SPY))];
    answers.extend(vec![(500, Vec::new()); 6]); // rounds 1-3 fail: outage
    answers.push((500, Vec::new())); // round 4: AAPL fails
    answers.push((200, BTC.into())); // subscribe BTC-USD
    answers.push((500, Vec::new())); // every later request fails
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;
    for round in 1..=3 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    assert_eq!(disconnects(&drain(&mut a_rx)), [DisconnectCause::Error]);
    drain(&mut b_rx);

    assert_eq!(
        asked(&request_at(&mut script, t0 + 40 * SECOND).await),
        "AAPL"
    );
    tokio::time::advance(2 * SECOND).await;
    let (c, mut c_rx) = live(&provider, 64).await;
    c.subscribe(btc(), DAILY).await.unwrap();
    assert_eq!(asked(&served(&mut script).await.head), "BTC-USD");
    settle().await;

    // Run on until AAPL's handle hears the provider down again.
    let mut events = Vec::new();
    for _ in 0..120 {
        tokio::time::advance(SECOND).await;
        settle().await;
        while script.served.try_recv().is_ok() {}
        events.extend(drain(&mut a_rx));
        if !disconnects(&events).is_empty() {
            break;
        }
    }
    let connected = events
        .iter()
        .position(|ev| *ev == ProviderEvent::Connected)
        .expect("AAPL's handle is told the provider is back");
    let down = events
        .iter()
        .position(|ev| matches!(ev, ProviderEvent::Disconnected { .. }))
        .expect("the provider is reported down again");
    let between = &events[connected..down];
    assert!(
        subscription_changes(between).contains(&true) || !subscribe_failures(between).is_empty(),
        "AAPL was left unanswered on the connection: {events:?}"
    );
    drain(&mut c_rx);
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
    assert_eq!(c.close().await, CloseOutcome::Released);
}

/// As `LiveHandle::subscribe` promises, after every connect each live
/// subscription is told it is active or that its subscribe failed. AAPL
/// fails alone, then the provider goes down. Between rounds another handle
/// subscribes BTC-USD, whose answer brings the provider back and tells
/// AAPL's handle it is connected; AAPL, still failing, waits for a fetch of
/// its own. That fetch fails in a round Yahoo answers nothing else, and so
/// do the rounds after it, until the provider is reported down again:
/// AAPL's handle is owed an answer for AAPL on the connection between.
#[tokio::test(start_paused = true)]
async fn a_pair_failing_before_an_outage_is_answered_when_a_subscribe_between_rounds_reconnects() {
    let mut answers = vec![(200, closed(AAPL)), (200, closed(SPY))];
    answers.extend([(500, Vec::new()), (200, closed(SPY))]); // round 1: AAPL fails alone
    answers.extend(vec![(500, Vec::new()); 6]); // rounds 2-4: outage
    answers.push((200, BTC.into())); // subscribe BTC-USD between rounds
    answers.push((500, Vec::new())); // every later request fails
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;

    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 15 * SECOND).await;
    assert_eq!(subscribe_failures(&drain(&mut a_rx)).len(), 1);
    for round in 2..=4 {
        request_at(&mut script, t0 + round * 10 * SECOND).await;
        request_at(&mut script, t0 + (round * 10 + 5) * SECOND).await;
    }
    assert_eq!(disconnects(&drain(&mut a_rx)), [DisconnectCause::Error]);
    drain(&mut b_rx);

    // Between round 4's last request and round 5.
    tokio::time::advance(2 * SECOND).await;
    let (c, mut c_rx) = live(&provider, 64).await;
    c.subscribe(btc(), DAILY).await.unwrap();
    assert_eq!(asked(&served(&mut script).await.head), "BTC-USD");
    settle().await;

    let mut events = Vec::new();
    for _ in 0..120 {
        tokio::time::advance(SECOND).await;
        settle().await;
        while script.served.try_recv().is_ok() {}
        events.extend(drain(&mut a_rx));
        if !disconnects(&events).is_empty() {
            break;
        }
    }
    let connected = events
        .iter()
        .position(|ev| *ev == ProviderEvent::Connected)
        .expect("AAPL's handle is told the provider is back");
    let down = events
        .iter()
        .position(|ev| matches!(ev, ProviderEvent::Disconnected { .. }))
        .expect("the provider is reported down again");
    let between = &events[connected..down];
    assert!(
        subscription_changes(between).contains(&true) || !subscribe_failures(between).is_empty(),
        "AAPL was left unanswered on the connection: {events:?}"
    );
    drain(&mut c_rx);
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
    assert_eq!(c.close().await, CloseOutcome::Released);
}

/// A pair already told its subscribe failed is answered on this connection:
/// a later round Yahoo answered none of is a failed round, and its failure is
/// not the pair's to report.
#[tokio::test(start_paused = true)]
async fn a_failed_round_reports_nothing_to_a_pair_already_told_it_failed() {
    let mut script = serve_script(vec![
        (200, AAPL.into()),
        (404, NOT_FOUND.into()),
        (500, b"".into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    drain(&mut rx);
    let t0 = Instant::now();

    request_at(&mut script, t0 + 10 * SECOND).await;
    let refused = drain(&mut rx);
    assert_eq!(subscribe_failures(&refused).len(), 1, "{refused:?}");

    // Yahoo answers nothing this round: a failed round, the provider's.
    request_at(&mut script, t0 + 20 * SECOND).await;
    let events = drain(&mut rx);
    assert!(subscribe_failures(&events).is_empty(), "{events:?}");
    assert_eq!(handle.close().await, CloseOutcome::Released);
}
