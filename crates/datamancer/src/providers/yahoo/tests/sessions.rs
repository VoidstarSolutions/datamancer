//! The provider behind a real [`Datamancer`]: what a session's consumer
//! receives. The provider reads the clock each test names; the session
//! layer around it reads the real one.

use datamancer_core::{Bar, Control, ControlKind, MarketEvent, Seq};
use futures::StreamExt;

use super::super::test_support::{answer, read_head};
use super::*;
use crate::session::Unnumbered;
use crate::{Datamancer, DatamancerBuilder, EventStream, PersistenceOptions, Scope};

fn control(ev: &MarketEvent) -> Option<&ControlKind> {
    match ev {
        MarketEvent::Control(Control { kind, .. }) => Some(kind),
        _ => None,
    }
}

/// The bars a consumer received.
fn bars(events: &[MarketEvent]) -> Vec<&Bar> {
    events
        .iter()
        .filter_map(|ev| match ev {
            MarketEvent::Bar(bar) => Some(bar),
            _ => None,
        })
        .collect()
}

/// The provider's notices, as their texts, and its last error: a fetch's
/// error is the provider's, never in a consumer's stream.
async fn provider_errors(datamancer: &Datamancer) -> (Vec<String>, Option<String>) {
    let snapshot = datamancer.snapshot().await.unwrap();
    let provider = snapshot
        .providers
        .into_iter()
        .find(|p| p.provider == PROVIDER_ID)
        .unwrap();
    let texts = provider.notices.into_iter().map(|n| n.text).collect();
    (texts, provider.last_error)
}

/// Whether `events` carries a control other than a `Gap` or a state.
fn only_gaps_and_states(events: &[MarketEvent]) -> bool {
    events.iter().all(|ev| {
        matches!(
            control(ev),
            None | Some(ControlKind::Gap { .. } | ControlKind::Stream { .. })
        )
    })
}

/// A [`Datamancer`] whose one provider asks `base`, otherwise as `build`
/// leaves the builder.
fn instance(base: &str, build: impl FnOnce(DatamancerBuilder) -> DatamancerBuilder) -> Datamancer {
    build(Datamancer::builder().provider(Box::new(provider_at(base, 10))))
        .build()
        .unwrap()
}

/// What a historical session's `stream` gives its consumer, up to the
/// control that ends it.
async fn until_closing(stream: &mut EventStream) -> Vec<MarketEvent> {
    let mut events = Vec::new();
    loop {
        let event = tokio::time::timeout(REAL_WAIT, stream.next())
            .await
            .expect("a historical session ends its stream with a closing control")
            .expect("the stream stays open until the closing control");
        if matches!(control(&event), Some(ControlKind::SessionClosing)) {
            return events;
        }
        events.push(event);
    }
}

/// What a historical session of `datamancer` for AAPL's daily bars over the
/// fixtures' days gives its consumer, up to the control that ends it.
async fn aapl_history(datamancer: &Datamancer) -> Vec<MarketEvent> {
    let HistoryRequest { from, to, .. } = history(aapl(), DAILY, Adjustment::All);
    let session = datamancer
        .session(
            aapl(),
            DAILY,
            Scope::Historical { from, to },
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    until_closing(&mut session.take_events().await.unwrap()).await
}

/// The adjustment is the instance's, set by its builder, and a session's
/// history request carries it: at the default the consumer of a stock's
/// history gets a `Gap` over the range and no bar, and the provider's
/// refusal is its notice.
#[tokio::test]
async fn a_stocks_history_at_the_instances_default_adjustment_is_one_error_and_no_bar() {
    let mut script = serve_script(vec![(200, AAPL.to_vec())]).await;
    let datamancer = instance(&script.base, |builder| builder);

    let events = aapl_history(&datamancer).await;

    assert!(bars(&events).is_empty(), "{events:?}");
    let refusal = "AAPL: daily bars are split-adjusted only; ask with Adjustment::Split";
    assert_eq!(
        provider_errors(&datamancer).await,
        (vec![refusal.to_string()], Some(refusal.to_string()))
    );
    assert!(
        matches!(
            control(&events[0]),
            Some(ControlKind::Gap { span: Some(_), .. })
        ),
        "{events:?}"
    );
    assert_eq!(events.len(), 1, "{events:?}");
    // The starter list knows AAPL is a stock, so Yahoo is not asked.
    assert!(script.served.try_recv().is_err());
}

/// The same session on an instance built with [`Adjustment::Split`] gets the
/// bars.
#[tokio::test]
async fn a_stocks_history_on_an_instance_built_at_split_is_its_daily_bars() {
    let mut script = serve_script(vec![(200, AAPL.to_vec())]).await;
    let datamancer = instance(&script.base, |builder| {
        builder.adjustment(Adjustment::Split)
    });

    let events = aapl_history(&datamancer).await;

    let starts: Vec<i64> = bars(&events)
        .iter()
        .map(|bar| bar.source_ts.0 / NANOS_PER_SECOND)
        .collect();
    assert_eq!(starts, row_starts(AAPL));
    assert_eq!(events.len(), starts.len(), "bars only: {events:?}");
    let seqs: Vec<u64> = bars(&events).iter().map(|bar| bar.seq.0).collect();
    assert_eq!(seqs, [0, 1, 2, 3, 4]);
    assert_eq!(asked(&served(&mut script).await.head), "AAPL");
}

/// A server answering every connection with AAPL's chart, concurrently, the
/// first after `first_delay` and the rest at once. Returns its base URL and
/// the symbols asked for, in the order the requests arrived.
async fn first_answer_delayed(first_delay: Duration) -> (String, mpsc::UnboundedReceiver<String>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (asked_tx, asked_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        for n in 0.. {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let asked_tx = asked_tx.clone();
            tokio::spawn(async move {
                let head = read_head(&mut stream).await;
                let _ = asked_tx.send(asked(&head).to_string());
                if n == 0 {
                    tokio::time::sleep(first_delay).await;
                }
                answer(&mut stream, 200, AAPL).await;
            });
        }
    });
    (format!("http://127.0.0.1:{port}"), asked_rx)
}

/// How long a live session's stream is read past its last event before the
/// opening is taken to be over. The poll interval is ten seconds, so nothing
/// but the opening arrives in it.
const QUIET: Duration = Duration::from_millis(250);

/// The daily bars AAPL's live session with `scope` gives its consumer as it
/// opens, on a fresh instance whose provider's first request is answered
/// after `first_delay`, and how many requests the opening made.
async fn opening_bars(scope: Scope, first_delay: Duration) -> (Vec<Bar>, usize) {
    let (base, mut asked) = first_answer_delayed(first_delay).await;
    let datamancer = instance(&base, |builder| builder);
    let session = datamancer
        .session(aapl(), DAILY, scope, PersistenceOptions::none())
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    let mut events = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(QUIET, stream.next()).await {
        events.push(event);
    }
    session.close().await.unwrap();
    let mut requests = 0;
    while let Ok(symbol) = asked.try_recv() {
        assert_eq!(symbol, "AAPL");
        requests += 1;
    }
    (bars(&events).into_iter().cloned().collect(), requests)
}

/// `bar` without the two fields a second delivery of the same bar changes.
fn unstamped(bar: &Bar) -> Bar {
    Bar {
        seq: Seq(0),
        rx_ts: Timestamp(0),
        ..bar.clone()
    }
}

/// The fixture's last daily bar, as [`unstamped`] leaves it.
fn last_daily_bar() -> Bar {
    let chart = decoded(AAPL);
    let MarketEvent::Bar(bar) =
        Unnumbered::Data(bar_data(&aapl(), chart.bars.last().unwrap(), Timestamp(0)))
            .numbered(Seq(0))
    else {
        unreachable!("bar_data makes a bar");
    };
    bar
}

/// How many seeded opens the test below makes before it gives up on seeing
/// the bar twice. Each open has better than an even chance of it.
const SEEDED_OPENS: usize = 64;

/// A seeded open asks Yahoo twice: the session's `latest`, for the seed,
/// and the subscribe, which sends the last daily bar at once. The session
/// drops the seed only if a live bar reached its consumer first, and which
/// comes first is a race. Here the subscribe's answer is the slower one, so
/// the seed is waiting when the session starts reading, and the consumer
/// then mostly gets the seed and after it the subscribe's bar: the same
/// daily bar twice, under two `seq`.
#[tokio::test]
async fn a_seeded_live_open_can_give_the_last_daily_bar_twice() {
    for _ in 0..SEEDED_OPENS {
        // The subscribe's request is the first to the gate; the seed's
        // follows a request gap later and is answered first.
        let (bars, requests) = opening_bars(Scope::live(), 2 * MIN_REQUEST_GAP).await;
        assert_eq!(requests, 2, "the seed's latest and the subscribe");
        assert!(matches!(bars.len(), 1 | 2), "{bars:?}");
        for bar in &bars {
            assert_eq!(unstamped(bar), last_daily_bar());
        }
        if let [seed, live] = &bars[..] {
            assert!(seed.seq < live.seq, "{seed:?} then {live:?}");
            return;
        }
    }
    panic!("{SEEDED_OPENS} seeded opens each gave the last daily bar once");
}

/// An unseeded open asks Yahoo once, for the subscribe, and its consumer
/// gets the last daily bar once.
#[tokio::test]
async fn an_unseeded_live_open_gives_the_last_daily_bar_once() {
    let (bars, requests) = opening_bars(Scope::live_unseeded(), Duration::ZERO).await;
    assert_eq!(requests, 1, "the subscribe alone");
    assert_eq!(bars.len(), 1, "{bars:?}");
    assert_eq!(unstamped(&bars[0]), last_daily_bar());
}

/// A live open with a backfill asks Yahoo for the history and for the
/// subscribe, and both answers hold the day in progress: the consumer gets
/// that day twice, the history's last bar and then the subscribe's bar, the
/// same `source_ts` under two `seq`, and no bar older than one before it.
#[tokio::test]
async fn a_backfilled_live_open_gives_the_day_in_progress_twice_in_order() {
    let script = serve_script(vec![(200, BTC.to_vec())]).await;
    let datamancer = instance(&script.base, |builder| builder);
    let whole = decoded(BTC).bars;
    let today = whole.last().unwrap().start;
    let from = Timestamp(today.0 - 4 * SECS_PER_DAY * NANOS_PER_SECOND);
    let session = datamancer
        .session(
            btc(),
            DAILY,
            Scope::live_backfill(from),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    let mut received: Vec<Bar> = Vec::new();
    // Until the day in progress has come twice, then until nothing follows.
    let twice = |bars: &[Bar]| bars.iter().filter(|bar| bar.source_ts == today).count() >= 2;
    loop {
        let wait = if twice(&received) { QUIET } else { REAL_WAIT };
        match tokio::time::timeout(wait, stream.next()).await {
            Ok(Some(MarketEvent::Bar(bar))) => received.push(bar),
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => break,
        }
    }
    session.close().await.unwrap();

    let days: Vec<Timestamp> = received.iter().map(|bar| bar.source_ts).collect();
    assert!(
        days.windows(2).all(|pair| pair[0] <= pair[1]),
        "a bar older than the one before it: {days:?}"
    );
    let in_progress: Vec<&Bar> = received
        .iter()
        .filter(|bar| bar.source_ts == today)
        .collect();
    let [backfilled, live] = in_progress[..] else {
        panic!(
            "the day in progress came {} times: {days:?}",
            in_progress.len()
        );
    };
    assert_eq!(unstamped(backfilled), unstamped(live));
    assert!(backfilled.seq < live.seq, "{backfilled:?} then {live:?}");
    assert_eq!(
        received.last().unwrap().seq,
        live.seq,
        "the live bar is last"
    );
}

/// A live open with a backfill made inside the half-hour hold keeps its
/// settled days: the history sends them and then fails, so the consumer
/// gets those days, then one gap from the last of them (the failure may
/// have cut that instant short) to the live edge, and the live stream
/// carries on with the subscribe's bar, the last settled day again. The
/// provider's error is its notice.
#[tokio::test]
async fn a_backfilled_live_open_inside_the_hold_keeps_its_settled_days() {
    use super::rollover::NOT_SETTLED;

    let stamps = row_starts(ROLLOVER);
    let script = serve_script(vec![(200, ROLLOVER.to_vec())]).await;
    let datamancer = Datamancer::builder()
        .provider(Box::new(provider_at_the_rollover(&script.base, 10)))
        .build()
        .unwrap();
    let opened = wall_clock_ts();
    let session = datamancer
        .session(
            btc(),
            DAILY,
            Scope::live_backfill(Timestamp(stamps[0] * NANOS_PER_SECOND)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    let mut events = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(QUIET, stream.next()).await {
        events.push(event);
    }
    session.close().await.unwrap();

    // What the consumer got, in order, but for the pair's state controls.
    let told: Vec<String> = events
        .iter()
        .filter_map(|event| match event {
            MarketEvent::Bar(bar) => Some(format!("bar {}", bar.source_ts.0 / NANOS_PER_SECOND)),
            MarketEvent::Control(Control {
                kind: ControlKind::Gap {
                    span: Some(span), ..
                },
                ..
            }) => {
                assert!(opened <= span.to_source_ts, "the gap ends at the live edge");
                Some(format!("gap from {}", span.from_source_ts.0))
            }
            _ => None,
        })
        .collect();
    let last_settled = stamps[2];
    assert_eq!(
        told,
        [
            format!("bar {}", stamps[0]),
            format!("bar {}", stamps[1]),
            format!("bar {last_settled}"),
            format!("gap from {}", last_settled * NANOS_PER_SECOND),
            format!("bar {last_settled}"),
        ],
        "{events:?}"
    );
    assert!(only_gaps_and_states(&events), "{events:?}");
    assert_eq!(
        provider_errors(&datamancer).await.0,
        [NOT_SETTLED.to_string()]
    );
    let seqs: Vec<u64> = bars(&events).iter().map(|bar| bar.seq.0).collect();
    assert!(seqs.windows(2).all(|pair| pair[0] < pair[1]), "{seqs:?}");
}

/// Module doc: "A live session opened with a backfill
/// (`Scope::live_backfill`) always receives the day in progress twice: as
/// the last bar of the history, then as the subscribe's bar, with the same
/// `source_ts`, in that order." A stock whose day before is an empty row,
/// opened in the first half hour of its day: its history leaves the last
/// row out as live polling does, so no older day follows a newer one.
#[tokio::test]
async fn a_backfilled_stock_open_after_an_empty_day_gets_its_bars_in_order() {
    const AAPL_LAST_ROW: i64 = 1_796_308_200;
    let body = with_market_time(with_day_before_null(AAPL), AAPL_LAST_ROW + 600);
    let script = serve_script(vec![(200, body)]).await;
    let provider = YahooProvider::clocked(
        YahooProviderConfig::default(),
        Url::parse(&script.base).unwrap(),
        || Timestamp((AAPL_LAST_ROW + 600) * NANOS_PER_SECOND),
    );
    let datamancer = Datamancer::builder()
        .provider(Box::new(provider))
        .adjustment(Adjustment::Split)
        .build()
        .unwrap();
    let session = datamancer
        .session(
            aapl(),
            DAILY,
            Scope::live_backfill(Timestamp(row_starts(AAPL)[1] * NANOS_PER_SECOND)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    let mut events = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(QUIET, stream.next()).await {
        events.push(event);
    }
    session.close().await.unwrap();

    let days: Vec<Timestamp> = bars(&events).iter().map(|bar| bar.source_ts).collect();
    assert!(
        days.windows(2).all(|pair| pair[0] <= pair[1]),
        "a bar older than the one before it: {days:?}"
    );
}

/// The same promise for crypto just before 00:00 UTC: Yahoo already shows
/// the new day's row, ahead of its market time. History leaves that row out
/// as live polling does, so no older day follows a newer one.
#[tokio::test]
async fn a_backfilled_crypto_open_just_before_midnight_gets_its_bars_in_order() {
    let (_, new_day) = super::rollover::rollover_days();
    let early = edited(ROLLOVER, |result| {
        result["meta"]["regularMarketTime"] = (new_day - 20).into();
    });
    let script = serve_script(vec![(200, early)]).await;
    let provider = YahooProvider::clocked(
        YahooProviderConfig::default(),
        Url::parse(&script.base).unwrap(),
        // Ten seconds before the fixture's new day.
        || Timestamp((1_796_342_400 - 10) * NANOS_PER_SECOND),
    );
    let datamancer = Datamancer::builder()
        .provider(Box::new(provider))
        .build()
        .unwrap();
    let session = datamancer
        .session(
            btc(),
            DAILY,
            Scope::live_backfill(Timestamp(row_starts(ROLLOVER)[0] * NANOS_PER_SECOND)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    let mut events = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(QUIET, stream.next()).await {
        events.push(event);
    }
    session.close().await.unwrap();

    let days: Vec<Timestamp> = bars(&events).iter().map(|bar| bar.source_ts).collect();
    assert!(
        days.windows(2).all(|pair| pair[0] <= pair[1]),
        "a bar older than the one before it: {days:?}"
    );
}

/// History behind an instance that caches it: a range once answered whole
/// is served from the cache as it was first answered.
#[cfg(feature = "storage-turso")]
mod cached {
    use std::sync::atomic::{AtomicI64, Ordering};

    use super::super::rollover::{NOT_SETTLED, after_the_split, rollover_days};
    use super::*;
    use crate::storage::{TursoCache, TursoCacheConfig};

    /// A [`Datamancer`] with an in-memory historical cache whose one
    /// provider asks `base` and reads `clock`.
    async fn cached_instance(base: &str, clock: fn() -> Timestamp) -> Datamancer {
        let provider = YahooProvider::clocked(
            YahooProviderConfig::default(),
            Url::parse(base).unwrap(),
            clock,
        );
        let cache = TursoCache::open(TursoCacheConfig::Memory).await.unwrap();
        Datamancer::builder()
            .provider(Box::new(provider))
            .historical_cache(Box::new(cache))
            .build()
            .unwrap()
    }

    /// What a cached historical session of `datamancer` for BTC-USD over
    /// `[from, to)`, in seconds, gives its consumer, up to the control that
    /// ends it.
    async fn cached_events(datamancer: &Datamancer, from: i64, to: i64) -> Vec<MarketEvent> {
        let session = datamancer
            .session(
                btc(),
                DAILY,
                Scope::Historical {
                    from: Timestamp(from * NANOS_PER_SECOND),
                    to: Timestamp(to * NANOS_PER_SECOND),
                },
                PersistenceOptions::cached(),
            )
            .await
            .unwrap();
        until_closing(&mut session.take_events().await.unwrap()).await
    }

    /// The daily bars among [`cached_events`].
    async fn cached_history(datamancer: &Datamancer, from: i64, to: i64) -> Vec<Bar> {
        let events = cached_events(datamancer, from, to).await;
        bars(&events).into_iter().cloned().collect()
    }

    /// The days, in seconds, `bars` are of.
    fn days(bars: &[Bar]) -> Vec<i64> {
        bars.iter()
            .map(|bar| bar.source_ts.0 / NANOS_PER_SECOND)
            .collect()
    }

    /// The time, in seconds, the provider of the test below takes as now.
    static ROLLOVER_CLOCK: AtomicI64 = AtomicI64::new(0);

    /// A range first asked inside the half-hour hold gets its settled days
    /// and then the provider's error, and the cache keeps the settled days
    /// only. The same range asked two hours later, after Yahoo has split
    /// the days, asks Yahoo for the rest and holds every day, the finished
    /// day among them. Asked a third time it is served from the cache.
    #[tokio::test]
    async fn a_cached_range_first_asked_inside_the_hold_is_completed_when_asked_after_it() {
        let stamps = row_starts(ROLLOVER);
        let (finished_day, new_day) = rollover_days();
        let mut script =
            serve_script(vec![(200, ROLLOVER.to_vec()), (200, after_the_split())]).await;
        let datamancer = cached_instance(&script.base, || {
            Timestamp(ROLLOVER_CLOCK.load(Ordering::SeqCst) * NANOS_PER_SECOND)
        })
        .await;
        let (from, to) = (stamps[0], new_day + SECS_PER_DAY);

        // Five minutes into the new day: the rollover answer, inside the hold.
        ROLLOVER_CLOCK.store(new_day + 300, Ordering::SeqCst);
        let during = cached_events(&datamancer, from, to).await;
        served(&mut script).await;
        let settled: Vec<Bar> = bars(&during).into_iter().cloned().collect();
        assert_eq!(days(&settled), stamps[..3], "the settled days");
        assert!(only_gaps_and_states(&during), "{during:?}");
        assert_eq!(
            provider_errors(&datamancer).await,
            (vec![NOT_SETTLED.to_string()], Some(NOT_SETTLED.to_string()))
        );

        // Two hours into the new day Yahoo answers with the days split.
        ROLLOVER_CLOCK.store(new_day + 7200, Ordering::SeqCst);
        let after = cached_events(&datamancer, from, to).await;
        let head = served(&mut script).await.head;
        assert!(
            head.contains(&format!("period1={}", stamps[2])),
            "Yahoo is asked for the days after the last settled one: {head}"
        );
        assert_eq!(
            provider_errors(&datamancer).await,
            (vec![NOT_SETTLED.to_string()], None),
            "the fetch that succeeded clears the detail; the notice stays"
        );
        let complete: Vec<Bar> = bars(&after).into_iter().cloned().collect();
        assert_eq!(days(&complete), stamps, "every day, each once");
        assert!(days(&complete).contains(&finished_day));

        let again = cached_history(&datamancer, from, to).await;
        assert!(
            script.served.try_recv().is_err(),
            "the completed range is served without asking Yahoo again"
        );
        let unstamped_all = |bars: &[Bar]| bars.iter().map(unstamped).collect::<Vec<_>>();
        assert_eq!(unstamped_all(&again), unstamped_all(&complete));
    }

    /// The same for any day in progress: a cached range keeps the day's bar
    /// as it was when the range was first asked. Asked again once the day
    /// has finished at another close, the range is served from the cache,
    /// with the bar as it was, and Yahoo is not asked again.
    #[tokio::test]
    async fn a_cached_range_keeps_the_day_in_progress_as_it_was_when_first_asked() {
        let last_start = *row_starts(BTC).last().unwrap();
        let finished = edited(BTC, |result| {
            result["meta"]["regularMarketTime"] = (last_start + SECS_PER_DAY - 1).into();
            let close = result["indicators"]["quote"][0]["close"]
                .as_array_mut()
                .unwrap();
            *close.last_mut().unwrap() = 61234.5.into();
        });
        assert_ne!(
            decoded(&finished).bars.last(),
            decoded(BTC).bars.last(),
            "Yahoo's second answer has the day at another close"
        );
        let mut script = serve_script(vec![(200, BTC.to_vec()), (200, finished)]).await;
        let datamancer = cached_instance(&script.base, pinned_clock).await;
        let (from, to) = (last_start - 4 * SECS_PER_DAY, last_start + SECS_PER_DAY);

        let forming = cached_history(&datamancer, from, to).await;
        served(&mut script).await;
        assert_eq!(days(&forming).last(), Some(&last_start));

        let later = cached_history(&datamancer, from, to).await;
        assert!(
            script.served.try_recv().is_err(),
            "the cached range is served without asking Yahoo again"
        );
        let unstamped_all = |bars: &[Bar]| bars.iter().map(unstamped).collect::<Vec<_>>();
        assert_eq!(unstamped_all(&later), unstamped_all(&forming));
    }

    static MIDNIGHT_CLOCK: AtomicI64 = AtomicI64::new(0);

    /// Module docs: "A history request made after the split has the finished
    /// day's final values, unless the instance caches history and the same
    /// range was first asked before Yahoo had split the two days". Here the
    /// range, every day up to the new day's start, is first asked five
    /// minutes after the day finished, and again two hours later, after the
    /// split.
    #[tokio::test]
    async fn a_cached_range_ending_at_the_new_day_first_asked_inside_the_hold_has_the_finished_day_after_the_split()
     {
        let stamps = row_starts(ROLLOVER);
        let (finished_day, new_day) = rollover_days();
        let script = serve_script(vec![(200, ROLLOVER.to_vec()), (200, after_the_split())]).await;
        let datamancer = cached_instance(&script.base, || {
            Timestamp(MIDNIGHT_CLOCK.load(Ordering::SeqCst) * NANOS_PER_SECOND)
        })
        .await;
        let (from, to) = (stamps[0], new_day);

        MIDNIGHT_CLOCK.store(new_day + 300, Ordering::SeqCst);
        let during = cached_events(&datamancer, from, to).await;
        assert!(
            !days(&bars(&during).into_iter().cloned().collect::<Vec<_>>()).contains(&finished_day),
            "the finished day is an empty row inside the hold"
        );

        MIDNIGHT_CLOCK.store(new_day + 7200, Ordering::SeqCst);
        let after = cached_history(&datamancer, from, to).await;
        assert!(
            days(&after).contains(&finished_day),
            "asked after the split, the range still lacks the finished day: {:?} (first answer: {during:?})",
            days(&after)
        );
    }

    static MIDDAY_CLOCK: AtomicI64 = AtomicI64::new(0);

    /// Module docs, History: "An instance that caches history keeps the
    /// settled days only, and asks Yahoo for the rest when the range is next
    /// asked." Here the range ends twelve hours into the finished day and is
    /// first asked five minutes into the new day; Yahoo's answer for it ends
    /// with the finished day's empty row and has no row for the new day.
    /// Asked again after the split, the range still lacks the finished day.
    #[tokio::test]
    async fn a_cached_range_ending_inside_the_finished_day_first_asked_inside_the_hold_has_it_after_the_split()
     {
        let stamps = row_starts(ROLLOVER);
        let (finished_day, new_day) = rollover_days();
        let up_to_the_finished_day = edited(ROLLOVER, |result| {
            result["timestamp"].as_array_mut().unwrap().pop();
            for (_, column) in columns(result) {
                column.pop();
            }
        });
        let script = serve_script(vec![
            (200, up_to_the_finished_day),
            (200, after_the_split()),
        ])
        .await;
        let datamancer = cached_instance(&script.base, || {
            Timestamp(MIDDAY_CLOCK.load(Ordering::SeqCst) * NANOS_PER_SECOND)
        })
        .await;
        let (from, to) = (stamps[0], finished_day + SECS_PER_DAY / 2);

        MIDDAY_CLOCK.store(new_day + 300, Ordering::SeqCst);
        let during = cached_events(&datamancer, from, to).await;
        assert!(
            !days(&bars(&during).into_iter().cloned().collect::<Vec<_>>()).contains(&finished_day),
            "the finished day is an empty row inside the hold"
        );

        MIDDAY_CLOCK.store(new_day + 7200, Ordering::SeqCst);
        let after = cached_history(&datamancer, from, to).await;
        assert!(
            days(&after).contains(&finished_day),
            "asked after the split, the range still lacks the finished day: {:?} (first answer: {during:?})",
            days(&after)
        );
    }

    /// The clock the stamping test runs at: its own, so no other test's clock
    /// moves under it.
    static STAMP_CLOCK: AtomicI64 = AtomicI64::new(0);

    /// A historical session's `Gap` is raised on the same clock its bars
    /// were received on, the wall clock, and carries its source time in its
    /// span alone.
    #[tokio::test]
    async fn a_historical_gap_is_stamped_on_its_bars_clock() {
        let stamps = row_starts(ROLLOVER);
        let (_finished_day, new_day) = rollover_days();
        let mut script = serve_script(vec![(200, ROLLOVER.to_vec())]).await;
        let datamancer = cached_instance(&script.base, || {
            Timestamp(STAMP_CLOCK.load(Ordering::SeqCst) * NANOS_PER_SECOND)
        })
        .await;
        STAMP_CLOCK.store(new_day + 300, Ordering::SeqCst);
        let before = crate::providers::runtime::wall_clock_ts();
        let events = cached_events(&datamancer, stamps[0], new_day + SECS_PER_DAY).await;
        served(&mut script).await;
        let bar_wall: Vec<bool> = bars(&events).iter().map(|b| b.rx_ts >= before).collect();
        let gap_wall: Vec<(bool, Timestamp)> = events
            .iter()
            .filter_map(|ev| match ev {
                MarketEvent::Control(Control {
                    at,
                    kind: ControlKind::Gap { .. },
                }) => Some((*at >= before, *at)),
                _ => None,
            })
            .collect();
        assert!(!bar_wall.is_empty() && !gap_wall.is_empty(), "{events:?}");
        assert!(
            bar_wall.iter().all(|w| *w) && gap_wall.iter().all(|g| g.0),
            "bars on the wall clock: {bar_wall:?}; gaps on the wall clock: {gap_wall:?} (before = {before:?})"
        );
    }
}
