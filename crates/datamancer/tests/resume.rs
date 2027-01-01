//! Integration tests for the resume primitive: detached buffering with honest
//! overflow gaps, recording through silence, and the historical→live backfill
//! seam.

#![cfg(feature = "storage-turso")]

use std::pin::Pin;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::storage::{TursoCache, TursoCacheConfig, TursoTapLog, TursoTapLogConfig};
use datamancer::{
    Adjustment, CacheCoverage, CacheKey, CloseOutcome, ControlKind, Datamancer, EventKind, GapSpan,
    HistoricalCache, Instrument, LiveHandle, LiveScope, LiveSubscription, MarketEvent,
    PersistenceOptions, Price, Provider, ProviderData, ProviderEvent, ProviderId, ProviderTrade,
    Query, QueryRequest, ReplayRequest, ReplaySource, Result, Seq, StartError, SubscribeError,
    TapLog, Timestamp, Trade,
};
use datamancer_core::HistoryRequest;
use futures::{Stream, StreamExt};
use tokio::sync::{Mutex, Notify, mpsc};

// --- synthetic provider ------------------------------------------------------

#[derive(Default)]
struct FakeState {
    sink: Option<mpsc::Sender<ProviderEvent>>,
    history: Vec<ProviderData>,
}

/// Live + historical fake. Records the `[from, to)` ranges `fetch_history`
/// is asked for; an optional gate holds the fetch open until released (so
/// tests can push live events mid-backfill); `fail_at` aborts the fetch upon
/// reaching the first event with `source_ts >= fail_at`.
struct FakeProvider {
    id: ProviderId,
    state: Arc<Mutex<FakeState>>,
    fetched: Arc<StdMutex<Vec<(i64, i64)>>>,
    gate: Option<Arc<Notify>>,
    fail_at: Option<i64>,
    /// How far past each side of a request's range the fetch sends.
    margin: i64,
    /// Whether each fetch ends with a trade at the request's own `to`.
    sends_its_end: bool,
    /// Whether each fetch fails once it has sent everything.
    fails_at_its_end: bool,
    /// How long `LiveHandle::subscribe` takes to return: a cold socket's
    /// connect, auth and acknowledgement.
    connect_delay: Duration,
    /// Wall clock (epoch ns) at which `subscribe` returned, if it has.
    acked_at: Arc<StdMutex<Option<i64>>>,
}

struct FakeHandles {
    state: Arc<Mutex<FakeState>>,
    fetched: Arc<StdMutex<Vec<(i64, i64)>>>,
    acked_at: Arc<StdMutex<Option<i64>>>,
}

impl FakeProvider {
    fn new(id: &'static str) -> (Self, FakeHandles) {
        let state = Arc::new(Mutex::new(FakeState::default()));
        let fetched = Arc::new(StdMutex::new(Vec::new()));
        let acked_at = Arc::new(StdMutex::new(None));
        (
            Self {
                id: ProviderId::from_static(id),
                state: state.clone(),
                fetched: fetched.clone(),
                gate: None,
                fail_at: None,
                margin: 0,
                sends_its_end: false,
                fails_at_its_end: false,
                connect_delay: Duration::ZERO,
                acked_at: acked_at.clone(),
            },
            FakeHandles {
                state,
                fetched,
                acked_at,
            },
        )
    }

    /// Model a provider that connects lazily on the first subscribe: the
    /// subscribe returns only after `delay`, like a hub waiting for its
    /// socket to connect, authenticate and have the pair acknowledged.
    fn with_connect_delay(mut self, delay: Duration) -> Self {
        self.connect_delay = delay;
        self
    }

    /// Hold the fetch open until the gate fires. Releases exactly one fetch
    /// (single `Notify` permit), so do not build multi-fetch barriers on it.
    fn gated(mut self, gate: Arc<Notify>) -> Self {
        self.gate = Some(gate);
        self
    }

    fn with_margin(mut self, margin: i64) -> Self {
        self.margin = margin;
        self
    }

    fn sending_its_end(mut self) -> Self {
        self.sends_its_end = true;
        self
    }

    fn failing_at_its_end(mut self) -> Self {
        self.fails_at_its_end = true;
        self
    }

    fn with_fail_at(mut self, ts: i64) -> Self {
        self.fail_at = Some(ts);
        self
    }
}

impl FakeHandles {
    async fn push_live(&self, data: ProviderData) {
        let guard = self.state.lock().await;
        if let Some(sink) = guard.sink.as_ref() {
            let _ = sink.send(ProviderEvent::Data(data)).await;
        }
    }

    /// Send `ev` on the live sink as the provider's own event.
    async fn push_event(&self, ev: ProviderEvent) {
        let guard = self.state.lock().await;
        if let Some(sink) = guard.sink.as_ref() {
            let _ = sink.send(ev).await;
        }
    }

    async fn set_history(&self, events: Vec<ProviderData>) {
        self.state.lock().await.history = events;
    }

    fn fetched(&self) -> Vec<(i64, i64)> {
        self.fetched.lock().unwrap().clone()
    }

    /// The wall clock at which the provider acknowledged the subscription.
    fn acked_at(&self) -> Option<i64> {
        *self.acked_at.lock().unwrap()
    }
}

#[async_trait]
impl Provider for FakeProvider {
    fn id(&self) -> ProviderId {
        self.id.clone()
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        self.state.lock().await.sink = Some(sink);
        Ok(Box::new(FakeLiveHandle {
            state: self.state.clone(),
            connect_delay: self.connect_delay,
            acked_at: self.acked_at.clone(),
        }))
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        self.fetched
            .lock()
            .unwrap()
            .push((request.from.0, request.to.0));
        if let Some(gate) = &self.gate {
            gate.notified().await;
        }
        let history = self.state.lock().await.history.clone();
        for ev in history {
            let ts = ev.source_ts().0;
            if ts < request.from.0 - self.margin || ts >= request.to.0 + self.margin {
                continue;
            }
            if let Some(fail) = self.fail_at
                && ts >= fail
            {
                return Err(datamancer::Error::Provider {
                    provider: self.id.clone(),
                    message: "synthetic mid-fetch failure".to_string(),
                });
            }
            if sink.send(ev).await.is_err() {
                return Ok(());
            }
        }
        if self.sends_its_end {
            let _ = sink.send(trade(request.to.0)).await;
        }
        if self.fails_at_its_end {
            return Err(datamancer::Error::Provider {
                provider: self.id.clone(),
                message: "synthetic failure at the end".to_string(),
            });
        }
        Ok(())
    }
}

struct FakeLiveHandle {
    state: Arc<Mutex<FakeState>>,
    connect_delay: Duration,
    acked_at: Arc<StdMutex<Option<i64>>>,
}

#[async_trait]
impl LiveHandle for FakeLiveHandle {
    async fn subscribe(
        self: Box<Self>,
        _i: Instrument,
        _k: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        tokio::time::sleep(self.connect_delay).await;
        *self.acked_at.lock().unwrap() = Some(wall_now());
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for FakeLiveHandle {
    async fn close(self: Box<Self>) -> CloseOutcome {
        self.state.lock().await.sink = None;
        CloseOutcome::Released
    }
}

// --- helpers ------------------------------------------------------------------

fn inst(symbol: &str) -> Instrument {
    Instrument::new(ProviderId::from_static("fake"), symbol).unwrap()
}

/// The wall clock as epoch nanoseconds, the way the session samples its
/// live edge.
fn wall_now() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos(),
    )
    .expect("fits")
}

/// A trade the provider sends.
fn trade(ts: i64) -> ProviderData {
    ProviderData::Trade(ProviderTrade {
        instrument: inst("AAPL"),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        price: Price::from_f64_round(1.0),
        size: datamancer::Quantity::from_units(1),
    })
}

/// A trade as the cache stores it.
fn cached_trade(ts: i64) -> MarketEvent {
    MarketEvent::Trade(Trade {
        instrument: inst("AAPL"),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        seq: Seq(0),
        price: Price::from_f64_round(1.0),
        size: datamancer::Quantity::from_units(1),
    })
}

/// Every trade `source` holds, as `(source_ts, seq)` pairs in replay order.
async fn replayed(source: &dyn ReplaySource) -> Vec<(i64, u64)> {
    source
        .open(ReplayRequest {
            instruments: vec![inst("AAPL")],
            kinds: vec![EventKind::Trade],
            from: Timestamp(i64::MIN),
            to: Timestamp(i64::MAX),
        })
        .await
        .unwrap()
        .map(|ev| match ev.unwrap() {
            MarketEvent::Trade(t) => (t.source_ts.0, t.seq.0),
            other => panic!("expected a trade, got {other:?}"),
        })
        .collect()
        .await
}

/// Replay the tap log and return the captured trade `source_ts` in seq order.
async fn tapped(log: &TursoTapLog) -> Vec<i64> {
    let trades = tapped_with_seq(log).await;
    trades.into_iter().map(|(ts, _)| ts).collect()
}

/// Poll the tap log until it has captured `n` trades (bounded wait). This
/// doubles as a barrier proving the controller processed those events.
async fn wait_for_tapped(log: &TursoTapLog, n: usize) -> Vec<i64> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let tss = tapped(log).await;
        if tss.len() >= n {
            return tss;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {n} tapped events, have {}",
            tss.len()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

// --- tests --------------------------------------------------------------------

#[tokio::test]
async fn overflow_reports_one_gap_and_tap_log_captures_everything() {
    let (provider, handles) = FakeProvider::new("fake");
    let log = Arc::new(TursoTapLog::open(TursoTapLogConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .tap_log_arc(log.clone())
        .resume_buffer_events(4)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::live(),
            PersistenceOptions::none().with_tap_log(true),
        )
        .await
        .unwrap();

    // Never take the stream: the session is recording-only. Push 10 events
    // through a ring bounded at 4 — six (ts 100..600) must be evicted.
    for ts in (1..=10).map(|i| i * 100) {
        handles.push_live(trade(ts)).await;
    }

    // Spec test 3 (recording through silence): the tap log captures ALL ten
    // events — overflow affects delivery, never the tee. Also our barrier:
    // once the log holds ev10, the controller has ring-buffered everything.
    let captured = wait_for_tapped(&log, 10).await;
    assert_eq!(
        captured,
        vec![100, 200, 300, 400, 500, 600, 700, 800, 900, 1000]
    );

    // Spec test 2 (overflow honesty): attach now. Under source-stamping the
    // ten events take seq 0..9 at push (the states take none); the states
    // and seq 0..5 (source 100..600) are evicted, leaving a real seq hole.
    // The stream was told nothing, so on re-attach the subscription's state
    // the ring kept comes first, then the eviction Gap, covering exactly the
    // evicted span [100, 601), then the four survivors keep their push-time seq 6..9 (the hole seq
    // 0..5 is never re-delivered).
    let mut stream = session.take_events().await.unwrap();
    let mut seen = Vec::new();
    let mut survivors = Vec::new();
    while survivors.len() < 4 {
        let ev = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap();
        match ev {
            MarketEvent::Trade(t) => survivors.push((t.source_ts.0, t.seq.0)),
            MarketEvent::Control(c) => seen.push(c),
            other => panic!("expected a Trade or a Control, got {other:?}"),
        }
    }
    let told: Vec<_> = seen.iter().map(|c| c.kind.clone()).collect();
    let aapl = datamancer::SubscriptionRef {
        instrument: inst("AAPL"),
        kind: EventKind::Trade,
    };
    assert_eq!(
        told,
        vec![
            ControlKind::Stream {
                subscription: aapl.clone(),
                state: datamancer::SubscriptionState::Up {
                    data: datamancer::MarketDataState::Unknown
                },
            },
            ControlKind::Gap {
                subscription: aapl,
                span: Some(GapSpan::new(Timestamp(100), Timestamp(601))),
            },
        ]
    );
    assert_eq!(survivors, vec![(700, 6), (800, 7), (900, 8), (1000, 9)]);
    let _ = session.close().await;
}

fn key(from: i64, to: i64) -> CacheKey {
    CacheKey {
        instrument: inst("AAPL"),
        kind: EventKind::Trade,
        from: Timestamp(from),
        to: Timestamp(to),
        adjustment: Adjustment::default(),
    }
}

/// Drain `n` data events (collecting any Gap spans seen on the way) from a
/// stream, returning (`source_ts`, seq) pairs in arrival order.
async fn drain_data(
    stream: &mut datamancer::EventStream,
    n: usize,
) -> (Vec<(i64, u64)>, Vec<(i64, i64)>) {
    let mut data = Vec::new();
    let mut gaps = Vec::new();
    while data.len() < n {
        let ev = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("timed out draining stream")
            .expect("stream ended early");
        match ev {
            MarketEvent::Trade(t) => data.push((t.source_ts.0, t.seq.0)),
            MarketEvent::Control(c) => {
                if let ControlKind::Gap {
                    span: Some(span), ..
                } = c.kind
                {
                    gaps.push((span.from_source_ts.0, span.to_source_ts.0));
                }
            }
            _ => {}
        }
    }
    (data, gaps)
}

#[tokio::test]
async fn stitched_session_splices_cache_provider_and_live_in_order() {
    // Cache holds [0, 500) with trades at 100, 300. The provider serves the
    // rest of the backfill (600, 900). Live trades are pushed while the
    // gated fetch is held open, proving the pending-live buffering.
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    cache
        .store(&key(0, 500), &[cached_trade(100), cached_trade(300)])
        .await
        .unwrap();

    let gate = Arc::new(Notify::new());
    let (provider, handles) = FakeProvider::new("fake");
    let provider = provider.gated(gate.clone());
    handles.set_history(vec![trade(600), trade(900)]).await;

    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();

    // The fetch is gated open: these arrive live, mid-backfill, and must be
    // buffered to splice in AFTER the backfill output.
    handles.push_live(trade(5_000)).await;
    handles.push_live(trade(6_000)).await;
    gate.notify_one();

    let (data, gaps) = drain_data(&mut stream, 6).await;
    // The backfill in source_ts order (cache then provider gap), then the
    // live tail in arrival order; the states take no seq, so seq is
    // contiguous across both seams; no Gap.
    assert_eq!(
        data,
        vec![
            (100, 0),
            (300, 1),
            (600, 2),
            (900, 3),
            (5_000, 4),
            (6_000, 5)
        ]
    );
    assert!(gaps.is_empty(), "healthy seam emits no synthetic control");

    // Provider was asked only for the uncovered [500, B) — B is the
    // wall-clock live edge, far above the test timestamps.
    let fetched = handles.fetched();
    assert_eq!(fetched.len(), 1);
    assert_eq!(fetched[0].0, 500);
    assert!(fetched[0].1 > 900, "fetch bound is the live edge B");

    // Edge-conservative claim: coverage stops before the last instant
    // received (900), so [900, 1000) is still reported as a gap.
    let remaining = cache.gaps(&key(0, 1000)).await.unwrap();
    assert_eq!(
        remaining,
        vec![GapSpan::new(Timestamp(900), Timestamp(1000))]
    );
    let _ = session.close().await;
}

/// The seam on a cold provider socket: the provider's `subscribe` returns
/// only after a connect delay (nothing flows before it), and the backfill's
/// history window ends at or after that return, so the history reaches the
/// point from which the live side is known to deliver; the first live print
/// then follows the history with contiguous `seq` and no `Gap`.
#[tokio::test]
async fn backfill_edge_follows_the_providers_subscription_ack() {
    const CONNECT_DELAY: Duration = Duration::from_millis(300);
    let (provider, handles) = FakeProvider::new("fake");
    let provider = provider.with_connect_delay(CONNECT_DELAY);
    handles.set_history(vec![trade(100)]).await;

    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .build()
        .unwrap();
    let requested_at = wall_now();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    // The first print the venue sends once the pair is active.
    let first_live = wall_now();
    handles.push_live(trade(first_live)).await;

    let (data, gaps) = drain_data(&mut stream, 2).await;
    // The history print takes seq 0 and the first live one seq 1: the
    // states take none.
    assert_eq!(data, vec![(100, 0), (first_live, 1)]);
    assert!(gaps.is_empty(), "a cold socket is not loss: {gaps:?}");

    // The provider acknowledged only after the delay, and the one history
    // fetch's upper edge is at or after that acknowledgement, never before:
    // the history runs up to where the live side's coverage begins.
    let acked_at = handles.acked_at().expect("subscribe returned");
    assert!(
        acked_at - requested_at >= i64::try_from(CONNECT_DELAY.as_nanos()).unwrap(),
        "the ack must wait for the connect: {requested_at} -> {acked_at}"
    );
    let fetched = handles.fetched();
    assert_eq!(fetched.len(), 1, "{fetched:?}");
    assert_eq!(fetched[0].0, 0);
    assert!(
        fetched[0].1 >= acked_at,
        "history edge {} precedes the ack {acked_at}",
        fetched[0].1
    );
    let _ = session.close().await;
}

#[tokio::test]
async fn failed_backfill_gaps_to_the_live_edge_and_live_continues() {
    let (provider, handles) = FakeProvider::new("fake");
    let provider = provider.with_fail_at(900);
    handles.set_history(vec![trade(600), trade(900)]).await;

    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    handles.push_live(trade(7_000)).await;

    // 600 arrives, the fetch fails at 900, the remainder gaps through to the
    // live edge B, and the live tail still flows.
    let (data, gaps) = drain_data(&mut stream, 2).await;
    assert_eq!(
        data.iter().map(|d| d.0).collect::<Vec<_>>(),
        vec![600, 7_000]
    );
    assert_eq!(gaps.len(), 1, "exactly one gap for the failed remainder");
    assert_eq!(gaps[0].0, 600, "gap starts at the last instant received");
    assert!(gaps[0].1 > 900, "gap runs through to the live edge B");

    // Coverage claims only the confirmed prefix [0, 600).
    let remaining = cache.gaps(&key(0, 1000)).await.unwrap();
    assert_eq!(
        remaining,
        vec![GapSpan::new(Timestamp(600), Timestamp(1000))]
    );
    let _ = session.close().await;
}

/// The next spanned `Gap` on `stream`, as `(at, span)`.
async fn next_spanned_gap(stream: &mut datamancer::EventStream) -> (i64, GapSpan) {
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("timed out waiting for a Gap")
            .expect("stream ended early");
        if let MarketEvent::Control(c) = ev
            && let ControlKind::Gap {
                span: Some(span), ..
            } = c.kind
        {
            return (c.at.0, span);
        }
    }
}

/// A cache that covers every range asked of it, and opens none of them.
struct Unopenable;

#[async_trait]
impl HistoricalCache for Unopenable {
    async fn lookup(&self, _key: &CacheKey) -> Result<Option<CacheCoverage>> {
        Ok(None)
    }
    async fn gaps(&self, _key: &CacheKey) -> Result<Vec<GapSpan>> {
        Ok(Vec::new())
    }
    async fn store(&self, _key: &CacheKey, _events: &[MarketEvent]) -> Result<()> {
        Ok(())
    }
    fn as_replay_source(&self, _key: CacheKey) -> Box<dyn ReplaySource> {
        Box::new(Unopenable)
    }
}

#[async_trait]
impl ReplaySource for Unopenable {
    async fn open(
        &self,
        _request: ReplayRequest,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<MarketEvent>> + Send>>> {
        Err(datamancer::Error::Storage(
            "the file is damaged".to_string(),
        ))
    }
}

/// A backfill carries on past a cached span it cannot read: the span is a
/// `Gap`, and the live tail follows.
#[tokio::test(start_paused = true)]
async fn a_backfills_unreadable_cached_span_is_a_gap() {
    let (provider, handles) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache(Box::new(Unopenable))
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(1_000)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();

    let (_, span) = next_spanned_gap(&mut stream).await;
    assert_eq!(span.from_source_ts, Timestamp(1_000));

    handles.push_live(trade(5_000)).await;
    let (data, _) = drain_data(&mut stream, 1).await;
    assert_eq!(data, vec![(5_000, 0)]);
    assert!(handles.fetched().is_empty());
    let _ = session.close().await;
}

/// Covers what is asked of it up to 2000. A read of it yields the trades at
/// `yields`, then fails.
#[derive(Clone)]
struct CutShort {
    yields: Vec<i64>,
}

#[async_trait]
impl HistoricalCache for CutShort {
    async fn lookup(&self, _key: &CacheKey) -> Result<Option<CacheCoverage>> {
        Ok(None)
    }
    async fn gaps(&self, key: &CacheKey) -> Result<Vec<GapSpan>> {
        Ok(vec![GapSpan::new(Timestamp(2_000), key.to)])
    }
    async fn store(&self, _key: &CacheKey, _events: &[MarketEvent]) -> Result<()> {
        Ok(())
    }
    fn as_replay_source(&self, _key: CacheKey) -> Box<dyn ReplaySource> {
        Box::new(self.clone())
    }
}

#[async_trait]
impl ReplaySource for CutShort {
    async fn open(
        &self,
        _request: ReplayRequest,
    ) -> Result<Pin<Box<dyn Stream<Item = Result<MarketEvent>> + Send>>> {
        let failure = datamancer::Error::Storage("the file is damaged".to_string());
        let trades: Vec<_> = self.yields.iter().map(|ts| Ok(cached_trade(*ts))).collect();
        Ok(Box::pin(futures::stream::iter(
            trades.into_iter().chain([Err(failure)]),
        )))
    }
}

/// A cached span whose read fails part-way is delivered as far as it was read,
/// and the rest of it is a `Gap`. The backfill goes on: the history after the
/// span is fetched, and the live tail follows.
#[tokio::test(start_paused = true)]
async fn a_backfills_cached_span_that_fails_part_way_gaps_the_rest_of_it() {
    for (yields, unread_from) in [(vec![1_100, 1_200], 1_200), (vec![], 1_000)] {
        let (provider, handles) = FakeProvider::new("fake");
        handles.set_history(vec![trade(1_500), trade(3_000)]).await;
        let dm = Datamancer::builder()
            .provider_arc(Arc::new(provider))
            .historical_cache(Box::new(CutShort {
                yields: yields.clone(),
            }))
            .build()
            .unwrap();
        let session = dm
            .session(
                inst("AAPL"),
                EventKind::Trade,
                LiveScope::backfill(Timestamp(1_000)),
                PersistenceOptions::cached(),
            )
            .await
            .unwrap();
        let mut stream = session.take_events().await.unwrap();

        let (data, gaps) = drain_data(&mut stream, yields.len()).await;
        let read: Vec<_> = data.iter().map(|(ts, _)| *ts).collect();
        assert_eq!(read, yields);
        assert!(gaps.is_empty(), "{gaps:?}");

        handles.push_live(trade(5_000)).await;
        let (data, gaps) = drain_data(&mut stream, 2).await;
        let next = u64::try_from(yields.len()).unwrap();
        assert_eq!(data, [(3_000, next), (5_000, next + 1)]);
        assert_eq!(gaps, [(unread_from, 2_000)]);
        let fetched = handles.fetched();
        assert!(
            matches!(fetched[..], [(2_000, _)]),
            "the unread rest is not fetched: {fetched:?}"
        );
        let snap = dm.snapshot_live();
        assert!(snap.providers[0].notices.is_empty());
        let _ = session.close().await;
    }
}

/// What a cache yields from outside a cached span is not delivered, and does
/// not count as read when the read then fails: the `Gap` runs from the last
/// instant read inside the span to the span's end.
#[tokio::test(start_paused = true)]
async fn a_failed_read_past_its_cached_span_gaps_from_its_last_instant_inside_the_span() {
    let (provider, handles) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache(Box::new(CutShort {
            yields: vec![999, 1_100, 2_000, 2_500],
        }))
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(1_000)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    handles.push_live(trade(5_000)).await;

    let (data, gaps) = drain_data(&mut stream, 2).await;
    assert_eq!(data, [(1_100, 0), (5_000, 1)]);
    assert_eq!(gaps, [(1_100, 2_000)]);
    let _ = session.close().await;
}

/// In a live session a spanned `Gap` is raised at the wall clock, like a data
/// event's `rx_ts`: its span alone carries source time. Both a failed
/// backfill fetch's `Gap` and a provider's own `Gap` are stamped so.
#[tokio::test]
async fn a_live_sessions_spanned_gap_is_raised_at_the_clock_not_its_span_start() {
    let (provider, handles) = FakeProvider::new("fake");
    let provider = provider.with_fail_at(900);
    handles.set_history(vec![trade(600), trade(900)]).await;
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .build()
        .unwrap();
    let before = wall_now();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();

    let (at, span) = next_spanned_gap(&mut stream).await;
    assert_eq!(span.from_source_ts, Timestamp(600), "the failed remainder");
    assert!(
        at >= before && at <= wall_now(),
        "a failed fetch's Gap is raised at the clock, not at {}: {at}",
        span.from_source_ts.0
    );

    let provider_gap = GapSpan::new(Timestamp(5_000), Timestamp(6_000));
    let sent = wall_now();
    handles
        .push_event(ProviderEvent::Gap {
            span: provider_gap.clone(),
        })
        .await;
    let (at, span) = next_spanned_gap(&mut stream).await;
    assert_eq!(span, provider_gap);
    assert!(
        at >= sent && at <= wall_now(),
        "a provider's Gap is raised at receipt: {at}"
    );
    let _ = session.close().await;
}

#[tokio::test]
async fn tap_log_captures_only_the_live_tail_of_a_stitched_session() {
    let gate = Arc::new(Notify::new());
    let (provider, handles) = FakeProvider::new("fake");
    let provider = provider.gated(gate.clone());
    handles.set_history(vec![trade(600), trade(900)]).await;

    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let log = Arc::new(TursoTapLog::open(TursoTapLogConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache)
        .tap_log_arc(log.clone())
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached().with_tap_log(true),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    handles.push_live(trade(5_000)).await; // live, mid-backfill: tapped
    gate.notify_one();

    let (data, _gaps) = drain_data(&mut stream, 3).await;
    assert_eq!(
        data.iter().map(|d| d.0).collect::<Vec<_>>(),
        vec![600, 900, 5_000]
    );

    // Only the live tail is tapped — backfill events land in the cache, not
    // the tap log (live-tail-only decision; no seq rebase ever needed).
    assert_eq!(wait_for_tapped(&log, 1).await, vec![5_000]);
    let _ = session.close().await;
}

/// Replay the tap log and return captured trades as `(source_ts, seq)` pairs in
/// seq order.
async fn tapped_with_seq(log: &TursoTapLog) -> Vec<(i64, u64)> {
    log.flush().await.unwrap();
    replayed(&*log.as_replay_source()).await
}

#[tokio::test]
async fn tap_log_replay_reproduces_the_source_seq() {
    // Convergence guard: seq is stamped at the source before the tap-log tee,
    // so the persisted (and replayed) seq is byte-identical to the delivered
    // stream's seq — the tap log no longer mints its own.
    let (provider, handles) = FakeProvider::new("fake");
    let log = Arc::new(TursoTapLog::open(TursoTapLogConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .tap_log_arc(log.clone())
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::live(),
            PersistenceOptions::none().with_tap_log(true),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();

    for ts in [100, 200, 300] {
        handles.push_live(trade(ts)).await;
    }

    let mut delivered = Vec::new();
    while delivered.len() < 3 {
        let ev = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap();
        match ev {
            MarketEvent::Trade(t) => delivered.push((t.source_ts.0, t.seq.0)),
            MarketEvent::Control(c) if matches!(c.kind, ControlKind::Stream { .. }) => {}
            other => panic!("expected a Trade or a state, got {other:?}"),
        }
    }
    // Source-stamped in delivery order from seq 0: the opening state and
    // the state the first print brought up take none.
    assert_eq!(delivered, vec![(100, 0), (200, 1), (300, 2)]);

    // Tap-log replay reproduces the same (source_ts, seq) verbatim.
    let replayed = tapped_with_seq(&log).await;
    assert_eq!(replayed, delivered);
    let _ = session.close().await;
}

/// Drain a query that must not fail, returning its data as `(seq, source_ts)`
/// pairs in delivery order.
async fn drain_query(query: Query) -> Vec<(u64, i64)> {
    let items: Vec<_> = tokio::time::timeout(Duration::from_secs(5), query.collect())
        .await
        .expect("timed out draining a query");
    items
        .into_iter()
        .map(|item| match item {
            Ok(MarketEvent::Trade(t)) => (t.seq.0, t.source_ts.0),
            other => panic!("expected a trade, got {other:?}"),
        })
        .collect()
}

/// AAPL's trades over `[0, 1000)`.
fn aapl_query(persistence: PersistenceOptions) -> QueryRequest {
    QueryRequest::new(
        inst("AAPL"),
        EventKind::Trade,
        Timestamp(0),
        Timestamp(1_000),
    )
    .with_persistence(persistence)
}

#[tokio::test]
async fn a_querys_seq_is_the_same_across_independent_queries() {
    // Two independent queries over the same instrument+range, backed by
    // identical input, produce identical (seq, source_ts) sequences. Both run
    // concurrently: seq is a function of source order, not of per-consumer
    // poll timing.
    let (provider, handles) = FakeProvider::new("fake");
    handles
        .set_history(vec![trade(100), trade(200), trade(300), trade(400)])
        .await;
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .build()
        .unwrap();

    let query_a = dm
        .query(aapl_query(PersistenceOptions::none()))
        .await
        .unwrap();
    let query_b = dm
        .query(aapl_query(PersistenceOptions::none()))
        .await
        .unwrap();

    let a = drain_query(query_a).await;
    let b = drain_query(query_b).await;

    assert_eq!(a, vec![(0, 100), (1, 200), (2, 300), (3, 400)]);
    assert_eq!(a, b, "seq is a deterministic function of source order");
}

/// A history endpoint lagging the live feed can return the first of two
/// prints sharing the last instant and not yet the second. The successful
/// edge fetch claims only up to that instant, so a later request fetches it
/// again and gets both prints, rather than replaying one from the cache.
#[tokio::test]
async fn an_edge_claim_does_not_mask_the_rest_of_its_last_instant() {
    let (provider, handles) = FakeProvider::new("fake");
    // The lagging endpoint has materialized only the first print at 600.
    handles.set_history(vec![trade(600)]).await;
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    handles.push_live(trade(7_000)).await;
    let (data, gaps) = drain_data(&mut stream, 2).await;
    assert_eq!(
        data.iter().map(|d| d.0).collect::<Vec<_>>(),
        vec![600, 7_000]
    );
    assert!(gaps.is_empty(), "{gaps:?}");
    drop(stream);
    let _ = session.close().await;

    // The endpoint has caught up: two prints share 600.
    handles.set_history(vec![trade(600), trade(600)]).await;
    let query = dm
        .query(aapl_query(PersistenceOptions::cached()))
        .await
        .unwrap();
    let got: Vec<i64> = drain_query(query)
        .await
        .into_iter()
        .map(|(_, ts)| ts)
        .collect();
    assert_eq!(
        got,
        vec![600, 600],
        "fetched since: {:?}, cache gaps: {:?}",
        handles.fetched(),
        cache.gaps(&key(0, 1_000)).await.unwrap()
    );
}

/// A print can reach the history endpoint after a later one has. The edge
/// fetch claims nothing of the last minute, so a later request gets both.
#[tokio::test]
async fn an_edge_claim_does_not_mask_a_recent_hole_before_its_last_instant() {
    let now = wall_now();
    let [first, late, last] = [20, 10, 5].map(|secs| now - secs * 1_000_000_000);
    let live = now + 60_000_000_000;
    let (provider, handles) = FakeProvider::new("fake");
    handles.set_history(vec![trade(first), trade(last)]).await;
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(Arc::new(
            TursoCache::open(TursoCacheConfig::Memory).await.unwrap(),
        ))
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    handles.push_live(trade(live)).await;
    let (data, _) = drain_data(&mut stream, 3).await;
    assert_eq!(
        data.iter().map(|d| d.0).collect::<Vec<_>>(),
        [first, last, live]
    );
    drop(stream);
    let _ = session.close().await;

    let all = [first, late, last];
    handles.set_history(all.map(trade).to_vec()).await;
    let request = QueryRequest::new(inst("AAPL"), EventKind::Trade, Timestamp(0), Timestamp(now))
        .with_persistence(PersistenceOptions::cached());
    let got = drain_query(dm.query(request).await.unwrap()).await;
    assert_eq!(got.into_iter().map(|(_, ts)| ts).collect::<Vec<_>>(), all);
}

/// The instant where a fetched stretch meets a cached one is the cached
/// one's, whatever the provider sends for it.
#[tokio::test]
async fn a_backfill_delivers_the_first_cached_instant_once() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    cache
        .store(&key(500, 1_000), &[cached_trade(500)])
        .await
        .unwrap();
    let (provider, handles) = FakeProvider::new("fake");
    handles.set_history(vec![trade(100), trade(500)]).await;
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.with_margin(1)))
        .historical_cache_arc(cache)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    handles.push_live(trade(5_000)).await;

    let (data, gaps) = drain_data(&mut stream, 3).await;
    assert_eq!(data, [(100, 0), (500, 1), (5_000, 2)]);
    assert!(gaps.is_empty(), "{gaps:?}");
    let _ = session.close().await;
}

/// What a provider sends from before a fetch's start is neither delivered nor
/// cached.
#[tokio::test]
async fn a_backfill_excludes_what_its_provider_sends_before_the_start() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let (provider, handles) = FakeProvider::new("fake");
    handles
        .set_history(vec![trade(499), trade(500), trade(600)])
        .await;
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.with_margin(1)))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(500)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    handles.push_live(trade(5_000)).await;

    let (data, gaps) = drain_data(&mut stream, 3).await;
    assert_eq!(data, [(500, 0), (600, 1), (5_000, 2)]);
    assert!(gaps.is_empty(), "{gaps:?}");
    assert_eq!(
        cache.gaps(&key(0, 600)).await.unwrap(),
        [GapSpan::new(Timestamp(0), Timestamp(500))]
    );
    let trades = replayed(&*cache.as_replay_source(key(0, 600))).await;
    let stored: Vec<_> = trades.into_iter().map(|(ts, _)| ts).collect();
    assert_eq!(stored, [500]);
    let _ = session.close().await;
}

/// An event at the live edge is the live side's: a history fetch that sends it
/// too adds no second copy.
#[tokio::test]
async fn an_event_at_the_live_edge_is_delivered_once() {
    let gate = Arc::new(Notify::new());
    let (provider, handles) = FakeProvider::new("fake");
    let provider = provider.gated(gate.clone()).sending_its_end();
    handles.set_history(vec![trade(600)]).await;
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    let edge = fetch_end(&handles).await;
    handles.push_live(trade(edge)).await;
    handles.push_live(trade(edge + 1)).await;
    gate.notify_one();

    let (data, gaps) = drain_data(&mut stream, 3).await;
    assert_eq!(data, [(600, 0), (edge, 1), (edge + 1, 2)]);
    assert!(gaps.is_empty(), "{gaps:?}");
    let _ = session.close().await;
}

/// The end of the first range a history fetch is asked for, once it is.
async fn fetch_end(handles: &FakeHandles) -> i64 {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some((_, to)) = handles.fetched().first() {
                return *to;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for a fetch")
}

/// A failed fetch that sent an event at the live edge confirms no more than
/// its last instant inside the range: the `Gap` runs from there to the edge,
/// and the cache claims nothing past it.
#[tokio::test]
async fn a_failed_backfill_that_reached_the_edge_gaps_from_its_last_instant_inside_the_range() {
    let (provider, handles) = FakeProvider::new("fake");
    let provider = provider.sending_its_end().failing_at_its_end();
    handles.set_history(vec![trade(600)]).await;
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();

    let edge = fetch_end(&handles).await;
    let (_, span) = next_spanned_gap(&mut stream).await;
    assert_eq!(span, GapSpan::new(Timestamp(600), Timestamp(edge)));
    assert_eq!(cache.gaps(&key(0, edge)).await.unwrap(), [span]);

    handles.push_live(trade(edge + 1)).await;
    let (data, gaps) = drain_data(&mut stream, 1).await;
    assert_eq!(data, [(edge + 1, 1)]);
    assert!(gaps.is_empty(), "{gaps:?}");
    let _ = session.close().await;
}
