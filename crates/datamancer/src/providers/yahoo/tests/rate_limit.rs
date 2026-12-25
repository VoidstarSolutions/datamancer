//! Rate limits: the 429 answer, the doubled interval and the request gate.

use super::super::test_support::{answer, hold_the_clock, read_head};
use super::*;

#[tokio::test(start_paused = true)]
async fn a_rate_limit_doubles_the_interval_up_to_five_minutes_and_clean_rounds_halve_it_back() {
    let mut answers = vec![(200, AAPL.to_vec())];
    answers.extend(vec![(429, b"Too Many Requests".to_vec()); 7]);
    answers.extend(vec![(200, AAPL.to_vec()); 7]);
    let mut script = serve_script(answers).await;
    let provider = provider_at(&script.base, 10);
    let (handle, _rx) = live(&provider, 256).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    let mut at = Instant::now();
    // The interval a round is due at, in milliseconds: the base, doubled
    // after each rate limit up to five minutes, then halved by each round
    // that succeeds until it is the base again.
    for gap in [
        10_000, 20_000, 40_000, 80_000, 160_000, 300_000, 300_000, 300_000, 150_000, 75_000,
        37_500, 18_750, 10_000, 10_000,
    ] {
        let gap = Duration::from_millis(gap);
        quiet_until(&mut script, at + gap - SECOND).await;
        at += gap;
        request_at(&mut script, at).await;
    }
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_for_one_handles_symbol_backs_off_the_others_too() {
    let mut script = serve_script(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (429, b"Too Many Requests".into()),
        (200, AAPL.into()),
        (200, SPY.into()),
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
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn any_rate_limit_ends_the_round_and_only_a_clean_round_eases_the_interval() {
    let mut script = serve_script(vec![
        (200, AAPL.into()),
        (200, SPY.into()),
        (429, b"Too Many Requests".into()),
        (200, SPY.into()),
        (429, b"Too Many Requests".into()),
        (200, SPY.into()),
        (200, AAPL.into()),
        (200, SPY.into()),
        (200, AAPL.into()),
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
    // That round was clean: the interval halves to twenty seconds, ten
    // between the symbols. It ran up to its plan, so the next starts at
    // once, a request gap after AAPL.
    assert_eq!(
        asked(&request_at(&mut script, t0 + 100 * SECOND + MIN_REQUEST_GAP).await),
        "SPY"
    );
    quiet_until(&mut script, t0 + 110 * SECOND - ms(1)).await;
    assert_eq!(
        asked(&request_at(&mut script, t0 + 110 * SECOND).await),
        "AAPL"
    );
    assert_eq!(provider.client.throttle().interval(), 10 * SECOND);
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn no_symbol_is_starved_by_rate_limits_and_each_rate_limited_symbol_is_told_once() {
    let limited: &[u8] = b"Too Many Requests";
    let mut script = serve_script(vec![
        (200, open(AAPL)),
        (200, open(SPY)),
        (429, limited.into()),
        (429, limited.into()),
        (200, open(AAPL)),
        (429, limited.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let t0 = Instant::now();
    let ((a, mut a_rx), (b, mut b_rx)) = aapl_and_spy_apart(&provider, &mut script).await;

    // Each of two rounds is ended by a rate limit on its first request.
    let first = asked(&request_at(&mut script, t0 + 10 * SECOND).await).to_string();
    let second = asked(&request_at(&mut script, t0 + 30 * SECOND).await).to_string();
    let mut asked_in_two_rounds = [first.clone(), second];
    asked_in_two_rounds.sort();
    assert_eq!(asked_in_two_rounds, ["AAPL", "SPY"]);
    // Each is told as its round ends, with the hold its rate limit began
    // still whole: twenty seconds for the first asked, then forty.
    let aapl_events = drain(&mut a_rx);
    let spy_events = drain(&mut b_rx);
    let (first_told, second_told) = if first == "AAPL" {
        (&aapl_events, &spy_events)
    } else {
        (&spy_events, &aapl_events)
    };
    assert_eq!(
        subscribe_failures(first_told),
        ["yahoo rate limit reached; requests are held for 20s more"]
    );
    assert_eq!(
        subscribe_failures(second_told),
        ["yahoo rate limit reached; requests are held for 40s more"]
    );
    assert!(disconnects(&aapl_events).is_empty() && disconnects(&spy_events).is_empty());

    // Yahoo answers one symbol of the next round and rate limits the other.
    request_at(&mut script, t0 + 70 * SECOND).await;
    let limited_symbol = asked(&request_at(&mut script, t0 + 90 * SECOND).await).to_string();
    let aapl_events = drain(&mut a_rx);
    let spy_events = drain(&mut b_rx);
    let limited_events = if limited_symbol == "AAPL" {
        &aapl_events
    } else {
        &spy_events
    };
    assert!(
        subscribe_failures(&aapl_events).is_empty() && subscribe_failures(&spy_events).is_empty(),
        "{limited_symbol} was already told: {limited_events:?}"
    );
    let told_unknown = states(limited_events).contains(&MarketDataState::Unknown);
    assert!(!told_unknown, "{limited_events:?}");
    assert!(disconnects(&aapl_events).is_empty() && disconnects(&spy_events).is_empty());
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

/// Whether `err` is the rate-limit refusal.
fn is_rate_limited(err: &Error) -> bool {
    matches!(err, Error::Provider { message, .. } if message.contains("rate limit"))
}

#[tokio::test(start_paused = true)]
async fn latest_capabilities_and_subscribe_fail_fast_while_rate_limited() {
    let mut script =
        serve_script(vec![(429, b"Too Many Requests".into()), (200, AAPL.into())]).await;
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
    let (handle, mut rx) = live(&provider, 64).await;
    let err = handle.subscribe(aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "subscribe: {err:?}");
    assert!(drain(&mut rx).is_empty());
    quiet_until(&mut script, t0 + 20 * SECOND - Duration::from_millis(1)).await;

    tokio::time::advance(t0 + 20 * SECOND - Instant::now()).await;
    let (handle, _rx) = live(&provider, 64).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    assert_eq!(served(&mut script).await.asked, t0 + 20 * SECOND);
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// The call Yahoo answers with a rate limit and a call the hold then refuses
/// both say how long requests stay held, in whole seconds, rounded up.
#[tokio::test(start_paused = true)]
async fn the_rate_limit_error_says_how_long_requests_stay_held() {
    let mut script = serve_script(vec![(429, b"Too Many Requests".into())]).await;
    let provider = provider_at(&script.base, 10);

    let answered = provider.latest(&aapl(), DAILY).await.unwrap_err();
    served(&mut script).await;
    assert_eq!(
        provider_message(answered),
        "yahoo rate limit reached; requests are held for 20s more"
    );

    tokio::time::advance(Duration::from_millis(7_500)).await;
    let refused = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert_eq!(
        provider_message(refused),
        "yahoo rate limit reached; requests are held for 13s more"
    );
    tokio::time::advance(Duration::from_millis(12_499)).await;
    let refused = provider.capabilities(&aapl()).await.unwrap_err();
    assert_eq!(
        provider_message(refused),
        "yahoo rate limit reached; requests are held for 1s more"
    );
    assert!(script.served.try_recv().is_err(), "the hold asks nothing");
}

/// A history call on `provider` for AAPL's daily bars, running on its own
/// task, and the receiving end of its sink.
fn history_call(
    provider: &std::sync::Arc<YahooProvider>,
) -> (
    tokio::task::JoinHandle<datamancer_core::Result<()>>,
    mpsc::Receiver<ProviderData>,
) {
    let (tx, rx) = mpsc::channel(64);
    let caller = std::sync::Arc::clone(provider);
    let call = tokio::spawn(async move {
        caller
            .fetch_history(history(aapl(), DAILY, Adjustment::Split), tx)
            .await
    });
    (call, rx)
}

/// `Provider::fetch_history`: "rate-limit handling [is] the provider's
/// responsibility". A history call that arrives while a rate limit holds
/// requests back waits for the hold to end, asks then, and returns the bars.
#[tokio::test(start_paused = true)]
async fn a_history_call_made_during_a_hold_waits_it_out_and_returns_the_bars() {
    let mut script =
        serve_script(vec![(429, b"Too Many Requests".into()), (200, AAPL.into())]).await;
    let provider = std::sync::Arc::new(provider_at(&script.base, 10));
    let t0 = Instant::now();
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    served(&mut script).await;

    // The 429 holds every request back until 20 s.
    tokio::time::advance(SECOND).await;
    let (call, mut rx) = history_call(&provider);
    quiet_until(&mut script, t0 + 20 * SECOND - Duration::from_millis(1)).await;
    assert!(
        !call.is_finished(),
        "the call ended during the hold: {:?}",
        call.await
    );
    request_at(&mut script, t0 + 20 * SECOND).await;
    call.await.unwrap().unwrap();
    assert_eq!(bars(&drain(&mut rx)).len(), 5);
}

/// Only history waits. While a history call waits out a hold, `latest` and
/// `capabilities` made during the same hold still fail at once, and the
/// waiting call is not disturbed by them.
#[tokio::test(start_paused = true)]
async fn latest_and_capabilities_fail_at_once_during_a_hold_a_history_call_waits_out() {
    let mut script =
        serve_script(vec![(429, b"Too Many Requests".into()), (200, AAPL.into())]).await;
    let provider = std::sync::Arc::new(provider_at(&script.base, 10));
    let t0 = Instant::now();
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    served(&mut script).await;

    tokio::time::advance(SECOND).await;
    let (call, mut rx) = history_call(&provider);
    settle().await;
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "latest: {err:?}");
    let err = provider.capabilities(&aapl()).await.unwrap_err();
    assert!(is_rate_limited(&err), "capabilities: {err:?}");
    assert_eq!(Instant::now(), t0 + SECOND, "neither of them waited");
    quiet_until(&mut script, t0 + 20 * SECOND - Duration::from_millis(1)).await;

    request_at(&mut script, t0 + 20 * SECOND).await;
    call.await.unwrap().unwrap();
    assert_eq!(bars(&drain(&mut rx)).len(), 5);
}

/// A history call whose own request is rate limited waits out the new hold
/// and asks again, three times in all, then returns the rate-limit error.
#[tokio::test(start_paused = true)]
async fn a_history_call_rate_limited_on_every_try_gives_up_after_three() {
    let mut script = serve_script(vec![(429, b"Too Many Requests".into())]).await;
    let provider = std::sync::Arc::new(provider_at(&script.base, 10));
    let t0 = Instant::now();
    let (call, mut rx) = history_call(&provider);
    assert_eq!(served(&mut script).await.asked, t0);
    // The answer is written; give the call real time to read it, so that
    // the hold starts at `t0` and not wherever the clock is moved to next.
    let deadline = std::time::Instant::now() + REAL_WAIT;
    while provider.client.throttle().interval() != 20 * SECOND {
        assert!(std::time::Instant::now() < deadline, "the 429 was not read");
        tokio::task::yield_now().await;
    }
    // Each 429 doubles the interval and holds for it: 20 s, then 40 s.
    let ms = Duration::from_millis;
    quiet_until(&mut script, t0 + 20 * SECOND - ms(1)).await;
    request_at(&mut script, t0 + 20 * SECOND).await;
    quiet_until(&mut script, t0 + 60 * SECOND - ms(1)).await;
    assert!(!call.is_finished(), "two tries are not yet the bound");
    request_at(&mut script, t0 + 60 * SECOND).await;
    let err = call.await.unwrap().unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    assert!(drain(&mut rx).is_empty());
    let metrics = provider.metrics().expect("yahoo keeps metrics");
    assert_eq!(metrics.rate_limit_hits(), 3);
    // The third answer ended the call: it does not wait or ask again.
    quiet_until(&mut script, t0 + 600 * SECOND).await;
}

/// A provider disabled while a history call waits out a hold is not asked
/// for that call once the hold ends: the call is refused as disabled.
#[tokio::test(start_paused = true)]
async fn a_history_call_waiting_out_a_hold_is_refused_if_the_provider_is_disabled_meanwhile() {
    let mut script =
        serve_script(vec![(429, b"Too Many Requests".into()), (200, AAPL.into())]).await;
    let (settings, rx) = watch::channel(Some(YahooSettings::new(10 * SECOND)));
    let provider = std::sync::Arc::new(watched_at(&script.base, SettingsSource::Watch(rx)));
    let t0 = Instant::now();
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    served(&mut script).await;

    let (call, mut rx) = history_call(&provider);
    settle().await;
    settings.send(None).unwrap();
    quiet_until(&mut script, t0 + 30 * SECOND).await;
    let outcome = call.await.unwrap();
    assert!(
        matches!(outcome, Err(Error::ProviderDisabled { .. })),
        "{outcome:?}"
    );
    assert!(drain(&mut rx).is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_rate_limit_answered_to_a_direct_call_doubles_the_interval() {
    let mut script =
        serve_script(vec![(429, b"Too Many Requests".into()), (200, AAPL.into())]).await;
    let provider = provider_at(&script.base, 10);
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    served(&mut script).await;
    assert_eq!(provider.client.throttle().interval(), 20 * SECOND);
}

#[tokio::test(start_paused = true)]
async fn a_poll_fetch_waiting_at_the_gate_when_a_rate_limit_lands_does_not_double_it_again() {
    let ms = Duration::from_millis;
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL.into()),
        (ms(70), 429, b"Too Many Requests".into()),
        (Duration::ZERO, 200, AAPL.into()),
    ])
    .await;
    let provider = std::sync::Arc::new(provider_at(&script.base, 10));
    let (handle, _rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;

    // A direct call asks at 9.95 s and is answered 429 at 10.02 s; the poll
    // fetch due at 10 s waits at the gate until 10.05 s.
    tokio::time::advance(t0 + 10 * SECOND - ms(50) - Instant::now()).await;
    let caller = std::sync::Arc::clone(&provider);
    let call = tokio::spawn(async move { caller.latest(&aapl(), DAILY).await });
    held_from(&script, t0 + 10 * SECOND - ms(50)).await;
    tokio::time::advance(ms(50)).await;
    settle().await;
    tokio::time::advance(ms(20)).await;
    assert_eq!(served(&mut script).await.asked, t0 + 10 * SECOND - ms(50));
    let err = call.await.unwrap().unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    tokio::time::advance(ms(30)).await;
    settle().await;
    assert_eq!(provider.client.throttle().interval(), 20 * SECOND);

    // The next round is one doubled interval after the last.
    quiet_until(&mut script, t0 + 30 * SECOND + ms(20) - ms(1)).await;
    request_at(&mut script, t0 + 30 * SECOND + ms(20)).await;
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn a_huge_poll_interval_does_not_panic_a_rate_limited_call() {
    let script = serve_script(vec![(429, b"Too Many Requests".into())]).await;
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
    let mut script = serve_script(vec![
        (200, AAPL.into()),
        (429, b"Too Many Requests".into()),
        (200, AAPL.into()),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, _rx) = live(&provider, 64).await;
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn requests_are_spaced_by_the_minimum_gap_whoever_makes_them() {
    let mut script = serve_script(vec![(200, AAPL.into()), (200, SPY.into())]).await;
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
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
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
    let mut script = serve_script(vec![(200, AAPL.into())]).await;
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
        (200, AAPL.into()),
        (200, SPY.into()),
        (429, b"Too Many Requests".into()),
        (200, AAPL.into()),
        (200, SPY.into()),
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
    assert_eq!(provider.client.throttle().interval(), 20 * SECOND);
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
    assert_eq!(a.close().await, CloseOutcome::Released);
    assert_eq!(b.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn rounds_yahoo_answers_only_with_rate_limits_tell_the_pair_once_and_never_disconnect() {
    let limited: &[u8] = b"Too Many Requests";
    let mut script = serve_script(vec![
        (200, closed(AAPL)),
        (429, limited.into()),
        (429, limited.into()),
        (429, limited.into()),
        (200, at_market_time(closed(AAPL), AAPL_TIME + SECS_PER_DAY)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    drain(&mut rx);
    let t0 = Instant::now();

    // Each 429 doubles the interval: 20 s, 40 s, 80 s.
    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 30 * SECOND).await;
    request_at(&mut script, t0 + 70 * SECOND).await;
    let events = drain(&mut rx);
    assert!(
        disconnects(&events).is_empty(),
        "a rate limit is an answer: {events:?}"
    );
    assert_eq!(
        subscribe_failures(&events),
        ["yahoo rate limit reached; requests are held for 20s more"]
    );
    assert_eq!(states(&events), [MarketDataState::Unknown]);

    request_at(&mut script, t0 + 150 * SECOND).await;
    let events = drain(&mut rx);
    assert_eq!(connects(&events), 0, "it never went down");
    assert_eq!(bars(&events).len(), 1);
    assert_eq!(states(&events), [MarketDataState::DelayedFrozen]);
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

#[tokio::test(start_paused = true)]
async fn a_round_the_gate_refused_without_asking_is_not_a_failed_round() {
    let ms = Duration::from_millis;
    let mut script = serve_slow_script(vec![
        (Duration::ZERO, 200, AAPL.into()),
        (Duration::ZERO, 500, b"".into()),
        (Duration::ZERO, 500, b"".into()),
        (ms(70), 429, b"Too Many Requests".into()),
        (Duration::ZERO, 500, b"".into()),
    ])
    .await;
    let provider = std::sync::Arc::new(provider_at(&script.base, 10));
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    request_at(&mut script, t0 + 10 * SECOND).await;
    request_at(&mut script, t0 + 20 * SECOND).await;
    drain(&mut rx);

    // A direct call asks at 29.95 s and is answered 429 at 30.02 s; the poll
    // fetch due at 30 s waits at the gate until 30.05 s and is refused there.
    tokio::time::advance(t0 + 30 * SECOND - ms(50) - Instant::now()).await;
    let caller = std::sync::Arc::clone(&provider);
    let call = tokio::spawn(async move { caller.latest(&aapl(), DAILY).await });
    held_from(&script, t0 + 30 * SECOND - ms(50)).await;
    tokio::time::advance(ms(50)).await;
    settle().await;
    tokio::time::advance(ms(20)).await;
    served(&mut script).await;
    assert!(is_rate_limited(&call.await.unwrap().unwrap_err()));
    tokio::time::advance(ms(30)).await;
    settle().await;
    let events = drain(&mut rx);
    assert!(
        disconnects(&events).is_empty(),
        "Yahoo was not asked this round: {events:?}"
    );
    assert!(subscribe_failures(&events).is_empty(), "{events:?}");

    // It did not clear the count either: the next unanswered round is the third.
    request_at(&mut script, t0 + 50 * SECOND + ms(20)).await;
    assert_eq!(disconnects(&drain(&mut rx)), [DisconnectCause::Error]);
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// A server that answers every connection concurrently: `SLOW` after one
/// second of the runtime's clock, `LIMIT` with a 429, anything else at once.
async fn concurrent_server() -> (String, std::sync::mpsc::Sender<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let hold = hold_the_clock();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let head = read_head(&mut stream).await;
                let (status, body) = if head.contains("/LIMIT?") {
                    (429, b"Too Many Requests".to_vec())
                } else {
                    (200, answered_for(AAPL, asked(&head)))
                };
                if head.contains("/SLOW?") {
                    tokio::time::sleep(SECOND).await;
                }
                answer(&mut stream, status, &body).await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}"), hold)
}

/// Give the local server and the provider real time to finish what is due.
async fn real_settle() {
    let until = std::time::Instant::now() + Duration::from_millis(150);
    while std::time::Instant::now() < until {
        tokio::task::yield_now().await;
    }
}

/// A direct call is rate limited while the round's one fetch is in flight.
/// That round is not one after the limit, so it does not ease the interval.
#[tokio::test(start_paused = true)]
async fn a_direct_calls_rate_limit_during_a_round_is_not_eased_by_that_round() {
    let (base, _hold) = concurrent_server().await;
    let provider = provider_at(&base, 10);
    let (handle, _rx) = live(&provider, 64).await;
    let slow = yahoo_instrument("SLOW");
    let limit = yahoo_instrument("LIMIT");
    let t0 = Instant::now();
    // The subscribe's own fetch is slow too: answered at t0 + 1 s.
    let subscribe = handle.subscribe(slow, DAILY);
    tokio::pin!(subscribe);
    tokio::select! {
        biased;
        _ = &mut subscribe => panic!("answered before its second passed"),
        () = real_settle() => {}
    }
    tokio::time::advance(SECOND).await;
    subscribe.await.unwrap();
    let anchor = Instant::now();
    assert_eq!(anchor - t0, SECOND);

    // The round's fetch goes out at anchor + 10 s and is answered a second on.
    tokio::time::advance(10 * SECOND).await;
    real_settle().await;
    // Half a second into it, a direct call is answered 429.
    tokio::time::advance(Duration::from_millis(500)).await;
    let err = provider.latest(&limit, DAILY).await.unwrap_err();
    assert!(err.to_string().contains("rate limit"), "{err}");
    assert_eq!(provider.client.throttle().interval(), 20 * SECOND);
    // The round's fetch is answered and the round ends.
    tokio::time::advance(Duration::from_millis(500)).await;
    real_settle().await;
    assert_eq!(
        provider.client.throttle().interval(),
        20 * SECOND,
        "half a second after a rate limit, with no round run since"
    );
}

/// A symbol refused without asking is refused at once whatever the hold:
/// `latest` and `capabilities` do not answer it with the rate-limit error,
/// and history does not wait the hold out first.
#[tokio::test(start_paused = true)]
async fn a_dot_symbol_is_refused_at_once_during_a_hold() {
    let mut script = serve_script(vec![(429, b"Too Many Requests".into())]).await;
    let provider = provider_at(&script.base, 10);
    let err = provider.latest(&aapl(), DAILY).await.unwrap_err();
    assert!(is_rate_limited(&err), "{err:?}");
    served(&mut script).await;
    let t0 = Instant::now();
    let dot = yahoo_instrument(".");
    let err = provider.latest(&dot, DAILY).await.unwrap_err();
    assert!(err.to_string().contains("`.`"), "latest: {err:?}");
    assert!(provider.capabilities(&dot).await.unwrap().is_none());
    let provider = std::sync::Arc::new(provider);
    let call = tokio::spawn({
        let provider = std::sync::Arc::clone(&provider);
        let (tx, _rx) = mpsc::channel(64);
        async move {
            provider
                .fetch_history(history(dot, DAILY, Adjustment::Split), tx)
                .await
        }
    });
    settle().await;
    assert!(call.is_finished(), "history waited out the hold");
    let err = call.await.unwrap().unwrap_err();
    assert!(err.to_string().contains("`.`"), "history: {err:?}");
    assert_eq!(Instant::now(), t0, "nothing waited");
    quiet_until(&mut script, t0 + 30 * SECOND).await;
}
