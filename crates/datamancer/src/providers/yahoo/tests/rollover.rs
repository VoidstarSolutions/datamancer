//! The day rollover: a new day's row held back until Yahoo has split it
//! from the day before.

use super::*;

/// The starts, in seconds, of the rollover answer's last two rows: the
/// finished day's and the new day's.
pub(super) fn rollover_days() -> (i64, i64) {
    let stamps = row_starts(ROLLOVER);
    (stamps[stamps.len() - 2], stamps[stamps.len() - 1])
}

/// Yahoo's answer before the rollover, at market time `secs`: the day in
/// progress is the last row, with the values the rollover answer later shows
/// under the new day.
fn before_the_rollover(secs: i64) -> Vec<u8> {
    edited(ROLLOVER, |result| {
        result["meta"]["regularMarketTime"] = secs.into();
        result["timestamp"].as_array_mut().unwrap().pop();
        for (_, column) in columns(result) {
            let moved = column.pop().unwrap();
            *column.last_mut().unwrap() = moved;
        }
    })
}

/// Yahoo's answer an hour into the new day, the days split: the finished day
/// at its own last close, 52750.5, and the new day starting at 52800.5.
pub(super) fn after_the_split() -> Vec<u8> {
    let (_, new_day) = rollover_days();
    edited(ROLLOVER, |result| {
        result["meta"]["regularMarketTime"] = (new_day + 3600).into();
        for (name, column) in columns(result) {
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
    })
}

/// A day's row that changed after the bar last sent for it is still
/// delivered when the answer that carries the change also carries the next
/// day's row: `LiveHandle::subscribe` returns once "every event the venue
/// produces for the pair from now on reaches the sink".
#[tokio::test(start_paused = true)]
async fn a_days_last_change_is_not_lost_when_the_next_days_row_appears() {
    // The fixture's last row is the day in progress. The next answer has
    // that day finished at another close, and a first row for the day after.
    let last_start = *row_starts(BTC).last().unwrap();
    let rolled = edited(BTC, |result| {
        result["meta"]["regularMarketTime"] = (last_start + SECS_PER_DAY + 5).into();
        result["timestamp"]
            .as_array_mut()
            .unwrap()
            .push((last_start + SECS_PER_DAY).into());
        for (name, column) in columns(result) {
            if name == "close" {
                *column.last_mut().unwrap() = 53000.5.into();
            }
            column.push(if name == "volume" {
                1.into()
            } else {
                53001.5.into()
            });
        }
    });
    let mut script = serve_script(vec![(200, BTC.into()), (200, rolled.clone())]).await;
    let provider = provider_at(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    handle.subscribe(btc(), DAILY).await.unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    let partial: ProviderBar = bars(&events)[0].clone();

    request_at(&mut script, t0 + 10 * SECOND).await;
    let events = drain(&mut rx);
    let sent = bars(&events);
    let rolled = decoded(&rolled);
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// What Yahoo really answers across 00:00 UTC (fixture `btc_usd_rollover`):
/// for a while the finished day's row is null and the new day's row holds the
/// finished day's values. Nothing is sent from such an answer; once Yahoo has
/// split the days, the finished day's last values go out and then the new
/// day, so no bar carries another day's values and the finished day is not
/// lost.
#[tokio::test(start_paused = true)]
async fn a_new_day_is_not_sent_until_yahoo_has_split_it_from_the_day_before() {
    let (finished_day, new_day) = rollover_days();
    let mut script = serve_script(vec![
        (200, before_the_rollover(new_day - 5)),
        (200, ROLLOVER.into()),
        (200, after_the_split()),
    ])
    .await;
    let provider = provider_at_the_rollover(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    handle.subscribe(btc(), DAILY).await.unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    let first = bars(&events);
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(
        first[0].source_ts,
        Timestamp(finished_day * NANOS_PER_SECOND)
    );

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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// The limit of the half-hour hold: Yahoo has still not split the days 31
/// minutes into the new one, so the unsplit row goes out as the new day's
/// bar. When Yahoo splits them later, the new day's bar is sent again with
/// its own values, and the finished day's final row, older than the bar last
/// sent, is not sent: no bar goes out of order.
#[tokio::test(start_paused = true)]
async fn a_day_split_after_the_half_hour_sends_nothing_older_than_the_bar_last_sent() {
    use std::sync::atomic::{AtomicI64, Ordering};
    static NOW: AtomicI64 = AtomicI64::new(0);

    let (finished_day, new_day) = rollover_days();
    let day = |secs: i64| Timestamp(secs * NANOS_PER_SECOND);
    let unsplit = with_market_time(ROLLOVER, new_day + 31 * 60);
    let unsplit_close = decoded(&before_the_rollover(new_day - 5))
        .bars
        .pop()
        .unwrap()
        .close;
    let mut script = serve_script(vec![
        (200, before_the_rollover(new_day - 5)),
        (200, unsplit),
        (200, after_the_split()),
    ])
    .await;
    let settings = SettingsSource::Static(YahooSettings::new(Duration::from_secs(10)));
    let provider = YahooProvider::clocked(
        YahooProviderConfig { settings },
        Url::parse(&script.base).unwrap(),
        || Timestamp(NOW.load(Ordering::Relaxed) * NANOS_PER_SECOND),
    );
    NOW.store(new_day - 5, Ordering::Relaxed);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    handle.subscribe(btc(), DAILY).await.unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    let first = bars(&events);
    assert_eq!(first.len(), 1, "{first:?}");
    assert_eq!(first[0].source_ts, day(finished_day));

    // 31 minutes in, the hold is over and the days are still not split.
    NOW.store(new_day + 31 * 60, Ordering::Relaxed);
    request_at(&mut script, t0 + 10 * SECOND).await;
    let events = drain(&mut rx);
    let late = bars(&events);
    assert_eq!(late.len(), 1, "{late:?}");
    assert_eq!(late[0].source_ts, day(new_day));
    assert_eq!(
        late[0].close, unsplit_close,
        "the new day's bar carries the finished day's values"
    );

    // An hour in, Yahoo has split them: the finished day closed at 52750.5.
    NOW.store(new_day + 3600, Ordering::Relaxed);
    request_at(&mut script, t0 + 20 * SECOND).await;
    let events = drain(&mut rx);
    let split = bars(&events);
    let days: Vec<Timestamp> = split.iter().map(|bar| bar.source_ts).collect();
    assert_eq!(
        days,
        [day(new_day)],
        "the finished day's final row is older than the bar last sent: {split:?}"
    );
    assert_eq!(
        split[0].open,
        datamancer_core::Price::from_f64_round(52800.5),
        "the new day's bar, now with its own values"
    );
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// A last row is left out after an empty row only within the first half
/// hour of its day. Here the day before today has no values for good and
/// today's row is half an hour old and moves with Yahoo's time: today's bar
/// is sent, live and by `latest`.
#[tokio::test(start_paused = true)]
async fn todays_bar_is_sent_when_the_day_before_has_no_values_for_good() {
    /// AAPL at market time `secs`, today's row moved on with it, the day
    /// before all null.
    fn day_before_null(secs: i64) -> Vec<u8> {
        with_day_before_null(at_market_time(AAPL, secs))
    }
    let today = decoded(AAPL).bars.pop().unwrap().start;
    let mut script = serve_script(vec![
        (200, day_before_null(AAPL_TIME)),
        (200, day_before_null(AAPL_TIME + 60)),
        (200, day_before_null(AAPL_TIME + 120)),
        (200, day_before_null(AAPL_TIME + 180)),
        (200, day_before_null(AAPL_TIME + 240)),
    ])
    .await;
    let provider = provider_at(&script.base, 10);
    let Some(ProviderData::Bar(latest)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    served(&mut script).await;
    next_turn().await;

    let (handle, mut rx) = live(&provider, 64).await;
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// A past range whose last day follows a day Yahoo has no values for:
/// Yahoo's market time is far past that last day, so it is the day's own bar
/// and history serves it.
#[tokio::test]
async fn history_serves_the_last_day_of_a_past_range_after_a_day_without_values() {
    let past = with_day_before_null(with_market_time(AAPL, AAPL_TIME + 30 * SECS_PER_DAY));
    let whole = decoded(AAPL).bars;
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
    let (finished_day, new_day) = rollover_days();
    // The rollover rows, served while Yahoo's market time has not yet
    // reached the new day.
    let early = edited(ROLLOVER, |result| {
        result["meta"]["regularMarketTime"] = (new_day - 20).into();
    });
    let mut script = serve_script(vec![
        (200, before_the_rollover(new_day - 60)),
        (200, early),
        (200, ROLLOVER.into()),
        (200, after_the_split()),
    ])
    .await;
    let provider = provider_at_the_rollover(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    let t0 = Instant::now();
    handle.subscribe(btc(), DAILY).await.unwrap();
    served(&mut script).await;
    let events = drain(&mut rx);
    assert_eq!(bars(&events).len(), 1);

    let mut sent: Vec<ProviderBar> = Vec::new();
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
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// `chart::hold_back`: "Later than that, or in an answer for a past range, a
/// null row is a day Yahoo has no values for", and the module doc: "so a new
/// day's bar can start up to half an hour late". Yahoo's market time is
/// the time of its last price, not the clock: a symbol whose last trade came
/// ten minutes into a day that follows a day without values keeps that market
/// time for good. Asked a month later, history must serve that last day.
#[tokio::test]
async fn history_serves_a_last_day_whose_only_trades_came_in_its_first_half_hour() {
    let last_start = *row_starts(AAPL).last().unwrap();
    // The last trade, ten minutes after the open; nothing has traded since.
    let stuck = with_day_before_null(with_market_time(AAPL, last_start + 600));
    let last_day = decoded(AAPL).bars.pop().unwrap().start;

    let script = serve_script(vec![(200, stuck.clone()), (200, stuck)]).await;
    let provider = provider_at(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    provider
        .fetch_history(history(aapl(), DAILY, Adjustment::Split), tx)
        .await
        .unwrap();
    let events = drain(&mut rx);
    let days: Vec<Timestamp> = bars(&events).iter().map(|bar| bar.source_ts).collect();
    let Some(ProviderData::Bar(latest)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    assert!(
        days.contains(&last_day) && latest.source_ts == last_day,
        "the last day, {last_day:?}, is final and has values of its own; history served \
         {days:?} and `latest` answered the bar of {:?}",
        latest.source_ts
    );
}

/// The module doc: "so a new day's bar can start up to half an hour late".
/// A subscribe that arrives while the last row is held back sends the
/// last bar the answer still holds, an older day's, and remembers that
/// answer's market time. Yahoo's market time stands still while nothing
/// trades, so once the clock ends the hold the same answer holds today's bar,
/// which must then be sent.
#[tokio::test(start_paused = true)]
async fn a_bar_held_back_at_subscribe_is_sent_once_the_hold_ends_though_nothing_trades() {
    use std::sync::atomic::{AtomicI64, Ordering};
    static NOW: AtomicI64 = AtomicI64::new(0);

    let last_start = *row_starts(AAPL).last().unwrap();
    // The day's only trade, ten minutes after the open; the day before has
    // no values.
    let stuck = with_day_before_null(with_market_time(AAPL, last_start + 600));
    let whole = decoded(AAPL).bars;
    let (older_day, today) = (whole[2].start, whole[4].start);

    let mut script = serve_script(vec![(200, stuck)]).await;
    let settings = SettingsSource::Static(YahooSettings::new(Duration::from_secs(10)));
    let provider = YahooProvider::clocked(
        YahooProviderConfig { settings },
        Url::parse(&script.base).unwrap(),
        || Timestamp(NOW.load(Ordering::Relaxed) * NANOS_PER_SECOND),
    );
    // Asked twelve minutes into the day: today's row is held back.
    NOW.store(last_start + 720, Ordering::Relaxed);
    let (handle, mut rx) = live(&provider, 64).await;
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
    let Some(ProviderData::Bar(latest)) = provider.latest(&aapl(), DAILY).await.unwrap() else {
        panic!("a bar");
    };
    assert_eq!(latest.source_ts, today, "`latest` answers today's bar");
    assert!(
        sent.contains(&today),
        "today is {today:?} and the hold is over, yet three polls sent the sink bars for \
         {sent:?}; its last bar is still that of {older_day:?}"
    );
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// The pair's state is judged at the provider's clock, the one the hold-back
/// reads, not at the wall clock: by the wall clock this session is long over.
#[tokio::test(start_paused = true)]
async fn a_pairs_state_is_judged_by_the_providers_clock() {
    let now = 1_796_342_400 + 300;
    let body = with_session(at_market_time(AAPL, now), now - 100, now + 100);
    let mut script = serve_script(vec![(200, body)]).await;
    let provider = provider_at_the_rollover(&script.base, 10);
    let (handle, mut rx) = live(&provider, 64).await;
    handle.subscribe(aapl(), DAILY).await.unwrap();
    served(&mut script).await;
    assert_eq!(states(&drain(&mut rx)), [MarketDataState::Delayed]);
    assert_eq!(handle.close().await, CloseOutcome::Released);
}

/// What a history call says when its range reaches an unsettled day. The
/// clock of [`provider_at_the_rollover`] stands 300 seconds into the new
/// day, so 1500 of the half hour's 1800 seconds are left. Yahoo's market
/// time, 327 seconds in, does not count: the clock alone decides.
pub(super) const NOT_SETTLED: &str =
    "BTC-USD: the last day is not yet settled at Yahoo; ask again in about 1500s";

/// BTC-USD's history over `[from, to)`, in seconds, asked of a provider
/// whose clock stands inside the hold and which is answered with the
/// rollover answer: the days of the bars sent, in seconds and in the order
/// sent, and how the call returned.
async fn history_inside_the_hold(from: i64, to: i64) -> (Vec<i64>, Result<()>) {
    let script = serve_script(vec![(200, ROLLOVER.to_vec())]).await;
    let provider = provider_at_the_rollover(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let request = HistoryRequest {
        instrument: btc(),
        kind: DAILY,
        from: Timestamp(from * NANOS_PER_SECOND),
        to: Timestamp(to * NANOS_PER_SECOND),
        adjustment: Adjustment::All,
    };
    let returned = provider.fetch_history(request, tx).await;
    let events = drain(&mut rx);
    let days = bars(&events)
        .iter()
        .map(|bar| bar.source_ts.0 / NANOS_PER_SECOND)
        .collect();
    (days, returned)
}

/// A history call inside the hold whose range reaches the held row sends
/// the days before the two unsettled ones, in order, and then fails: the
/// answer is not the whole range, and the error says so and when to ask
/// again. Neither the finished day nor the new day is sent.
#[tokio::test]
async fn history_reaching_a_held_day_sends_the_settled_days_and_then_fails() {
    let stamps = row_starts(ROLLOVER);
    let (_, new_day) = rollover_days();

    let (days, returned) = history_inside_the_hold(stamps[0], new_day + SECS_PER_DAY).await;

    assert_eq!(days, stamps[..3], "the settled days, in order");
    assert_eq!(provider_message(returned.unwrap_err()), NOT_SETTLED);
}

/// A consumer that has gone does not turn the failure into a success: the
/// call still says the range was not whole when its sink closes as the
/// settled days are sent.
#[tokio::test]
async fn history_reaching_a_held_day_fails_though_its_sink_has_closed() {
    let script = serve_script(vec![(200, ROLLOVER.to_vec())]).await;
    let provider = provider_at_the_rollover(&script.base, 10);
    let (tx, rx) = mpsc::channel(64);
    drop(rx);

    let returned = provider
        .fetch_history(history(btc(), DAILY, Adjustment::All), tx)
        .await;

    assert_eq!(provider_message(returned.unwrap_err()), NOT_SETTLED);
}

/// The finished day is unsettled too: inside the hold it is an empty row.
/// A range that ends where the held row starts still takes in the finished
/// day, so it gets the settled days and then the same error.
#[tokio::test]
async fn history_ending_at_a_held_day_reaches_the_finished_day_and_fails() {
    let stamps = row_starts(ROLLOVER);
    let (_, new_day) = rollover_days();

    let (days, returned) = history_inside_the_hold(stamps[0], new_day).await;

    assert_eq!(days, stamps[..3], "the settled days, in order");
    assert_eq!(provider_message(returned.unwrap_err()), NOT_SETTLED);
}

/// A history call inside the hold whose range ends where the finished day
/// starts reaches neither unsettled day, and succeeds with its bars.
#[tokio::test]
async fn history_ending_before_both_unsettled_days_is_served_inside_the_hold() {
    let stamps = row_starts(ROLLOVER);
    let (finished_day, _) = rollover_days();

    let (days, returned) = history_inside_the_hold(stamps[0], finished_day).await;

    returned.unwrap();
    assert_eq!(days, stamps[..3]);
}

/// A history call inside the hold whose range begins after the held row's
/// start holds neither unsettled day, and is not failed for them.
#[tokio::test]
async fn history_beginning_after_a_held_days_start_is_not_failed_inside_the_hold() {
    let (_, new_day) = rollover_days();

    let (days, returned) = history_inside_the_hold(new_day + 1, new_day + SECS_PER_DAY).await;

    returned.unwrap();
    assert!(days.is_empty(), "{days:?}");
}

/// The last day of `body` decoded as asked five minutes into the rollover
/// answer's new day, in seconds.
fn last_day_inside_the_hold(body: &[u8]) -> i64 {
    let (_, new_day) = rollover_days();
    let asked_at = Timestamp((new_day + 300) * NANOS_PER_SECOND);
    let chart = chart::parse_chart(body).unwrap();
    chart.live_bars(asked_at).last().unwrap().start.0 / NANOS_PER_SECOND
}

/// Rows with one timestamp are one day, so an unsplit last row is told by
/// the day before it, not the row before it: the rollover answer with its
/// last row sent twice still has the new day held back.
#[test]
fn an_unsplit_last_row_sent_twice_is_held_back_as_one_day() {
    let (_, new_day) = rollover_days();
    let doubled = edited(ROLLOVER, |result| {
        let stamps = result["timestamp"].as_array_mut().unwrap();
        let last = stamps.last().unwrap().clone();
        stamps.push(last);
        for (_, column) in columns(result) {
            let last = column.last().unwrap().clone();
            column.push(last);
        }
    });
    assert_ne!(
        last_day_inside_the_hold(ROLLOVER),
        new_day,
        "the fixture's unsplit row is held back"
    );
    assert_ne!(
        last_day_inside_the_hold(&doubled),
        new_day,
        "the unsplit row, sent twice, was served inside the hold"
    );
}

/// The mirror: a last day sent as an empty row and then a row with values
/// is not held back when the day before it has values. The empty row is the
/// last day's own, not a day Yahoo has yet to split from it.
#[test]
fn a_last_day_sent_as_an_empty_row_and_a_full_one_is_not_held_back() {
    let (_, new_day) = rollover_days();
    // The rollover answer's empty row restamped as the new day's first row.
    let twice = edited(ROLLOVER, |result| {
        let stamps = result["timestamp"].as_array_mut().unwrap();
        let rows = stamps.len();
        stamps[rows - 2] = stamps[rows - 1].clone();
    });
    assert_eq!(
        last_day_inside_the_hold(&twice),
        new_day,
        "the last day follows a day with values, yet was held back"
    );
}

/// BTC-USD's history over `[from, to)`, in seconds, asked inside the hold
/// of a provider answered with `body`.
async fn history_inside_the_hold_answered(
    body: Vec<u8>,
    from: i64,
    to: i64,
) -> (Vec<i64>, Result<()>) {
    let script = serve_script(vec![(200, body)]).await;
    let provider = provider_at_the_rollover(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let request = HistoryRequest {
        instrument: btc(),
        kind: DAILY,
        from: Timestamp(from * NANOS_PER_SECOND),
        to: Timestamp(to * NANOS_PER_SECOND),
        adjustment: Adjustment::All,
    };
    let returned = provider.fetch_history(request, tx).await;
    let events = drain(&mut rx);
    let days = bars(&events)
        .iter()
        .map(|bar| bar.source_ts.0 / NANOS_PER_SECOND)
        .collect();
    (days, returned)
}

/// The rollover answer as a server that honours `period2` gives it for a
/// range ending before the new day's start: without the new day's row, the
/// finished day's empty row last.
fn rollover_up_to_the_finished_day() -> Vec<u8> {
    edited(ROLLOVER, |result| {
        result["timestamp"].as_array_mut().unwrap().pop();
        for (_, column) in columns(result) {
            column.pop();
        }
    })
}

/// Module docs, History: "A history request whose range reaches either
/// unsettled day is not answered as if it were whole." A range that ends
/// twelve hours into the finished day reaches it. Yahoo's answer for that
/// range has no row for the new day, so nothing is held, and the call
/// passes for whole without the finished day.
#[tokio::test]
async fn history_ending_inside_the_finished_day_is_not_answered_as_whole() {
    let stamps = row_starts(ROLLOVER);
    let (finished_day, _) = rollover_days();

    let (days, returned) = history_inside_the_hold_answered(
        rollover_up_to_the_finished_day(),
        stamps[0],
        finished_day + 43_200,
    )
    .await;

    assert_eq!(days, stamps[..3], "the settled days, in order");
    assert!(
        returned.is_err(),
        "the range reaches the finished day, which is an empty row inside the hold, \
         and the call returned Ok without it"
    );
}

/// The same promise when the unsplit row is itself not a bar: its close is
/// null. The finished day is the same empty row and the clock is the same
/// five minutes into the new day, yet the call passes for whole.
#[tokio::test]
async fn history_reaching_the_finished_day_fails_though_the_unsplit_row_is_half_built() {
    let stamps = row_starts(ROLLOVER);
    let (_, new_day) = rollover_days();
    let half_built = edited(ROLLOVER, |result| {
        let close = result["indicators"]["quote"][0]["close"]
            .as_array_mut()
            .unwrap();
        *close.last_mut().unwrap() = serde_json::Value::Null;
    });

    let (days, returned) =
        history_inside_the_hold_answered(half_built, stamps[0], new_day + SECS_PER_DAY).await;

    assert_eq!(days, stamps[..3], "the settled days, in order");
    assert!(
        returned.is_err(),
        "the finished day is an empty row inside the hold and the new day has no bar, \
         and the call returned Ok without either"
    );
}

/// A range the wrong way round holds no day, yet inside the hold it is
/// failed as reaching an unsettled one.
#[tokio::test]
async fn history_over_an_inverted_range_is_not_failed_for_an_unsettled_day() {
    let (finished_day, new_day) = rollover_days();

    let (days, returned) =
        history_inside_the_hold_answered(ROLLOVER.to_vec(), new_day, finished_day + 1).await;

    assert!(days.is_empty(), "{days:?}");
    returned.unwrap();
}

/// The clock alone decides, not the answer's shape: inside the first half
/// hour of the new day, an answer in which Yahoo has already split the two
/// days still leaves them unsettled, and the call fails after the settled
/// days.
#[tokio::test]
async fn history_inside_the_hold_fails_though_the_answer_is_already_split() {
    let stamps = row_starts(ROLLOVER);
    let (_, new_day) = rollover_days();

    let (days, returned) =
        history_inside_the_hold_answered(after_the_split(), stamps[0], new_day + SECS_PER_DAY)
            .await;

    assert_eq!(days, stamps[..3], "the settled days, in order");
    assert_eq!(provider_message(returned.unwrap_err()), NOT_SETTLED);
}

/// The unsettled days are crypto's: a stock's history asked in the first
/// half hour of a UTC day is served whole.
#[tokio::test]
async fn a_stocks_history_is_not_failed_in_the_first_half_hour_of_a_utc_day() {
    let script = serve_script(vec![(200, AAPL.to_vec())]).await;
    let provider = provider_at_the_rollover(&script.base, 10);
    let (tx, mut rx) = mpsc::channel(64);
    let request = HistoryRequest {
        from: Timestamp(0),
        to: Timestamp(i64::MAX),
        ..history(aapl(), DAILY, Adjustment::Split)
    };

    provider.fetch_history(request, tx).await.unwrap();

    assert_eq!(bars(&drain(&mut rx)).len(), row_starts(AAPL).len());
}

/// The clock decides only when history fails; which rows are bars is live
/// polling's rule. With the provider's clock ten seconds before the new
/// day, outside any day's first half hour, the call succeeds, and the
/// rollover answer's last row, not yet split from the day before, is left
/// out as live polling leaves it out.
#[tokio::test]
async fn crypto_history_outside_the_clocks_half_hour_leaves_out_the_row_live_polling_holds() {
    let stamps = row_starts(ROLLOVER);
    let (_, new_day) = rollover_days();
    let script = serve_script(vec![(200, ROLLOVER.to_vec())]).await;
    let settings = SettingsSource::Static(YahooSettings::new(Duration::from_secs(10)));
    let provider = YahooProvider::clocked(
        YahooProviderConfig { settings },
        Url::parse(&script.base).unwrap(),
        || Timestamp((1_796_342_400 - 10) * NANOS_PER_SECOND),
    );
    let (tx, mut rx) = mpsc::channel(64);
    let request = HistoryRequest {
        from: Timestamp(stamps[0] * NANOS_PER_SECOND),
        to: Timestamp((new_day + SECS_PER_DAY) * NANOS_PER_SECOND),
        ..history(btc(), DAILY, Adjustment::All)
    };

    provider.fetch_history(request, tx).await.unwrap();

    let days: Vec<i64> = bars(&drain(&mut rx))
        .iter()
        .map(|bar| bar.source_ts.0 / NANOS_PER_SECOND)
        .collect();
    assert_eq!(days, stamps[..3]);
}

/// Module docs, History: a range "holds the start of either unsettled day"
/// or is served as usual. One wholly inside the finished day, after its
/// start, holds neither start: no bars, and no failure.
#[tokio::test]
async fn history_wholly_inside_the_finished_day_holds_no_unsettled_start() {
    let (finished_day, _) = rollover_days();

    let (days, returned) =
        history_inside_the_hold(finished_day + 3_600, finished_day + 7_200).await;

    assert!(days.is_empty(), "{days:?}");
    returned.expect("the range holds the start of neither unsettled day");
}

/// The same from just past the finished day's start to the new day's
/// start, which a range ending there does not hold.
#[tokio::test]
async fn history_from_past_the_finished_start_to_the_new_day_start_holds_neither() {
    let (finished_day, new_day) = rollover_days();

    let (days, returned) = history_inside_the_hold(finished_day + 1, new_day).await;

    assert!(days.is_empty(), "{days:?}");
    returned.expect("the range holds the start of neither unsettled day");
}
