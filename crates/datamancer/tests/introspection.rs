//! Phase 3 introspection: provider accounting, the cache catalog in the
//! snapshot, and per-pair live state through `Datamancer::snapshot()`.

#![cfg(feature = "storage-turso")]

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::storage::{TursoCache, TursoCacheConfig};
use datamancer::{
    BarInterval, CloseOutcome, Control, ControlKind, Datamancer, DisconnectCause, EventKind,
    GapSpan, HealthView, Instrument, LiveHandle, LiveScope, LiveSubscription, Liveness,
    MarketEvent, PersistenceOptions, Price, Provider, ProviderBar, ProviderData, ProviderEvent,
    ProviderId, ProviderSnapshot, ProviderState, ProviderTrade, Result, Scope, StartError,
    StreamConnection, SubscribeError, SubscriptionRef, SubscriptionState, SurfaceOutcome,
    Timestamp,
};
use datamancer_core::{AuthoritativeSessionSnapshot, CredentialStanding, HistoryRequest};
use futures::StreamExt;
use tokio::sync::{Mutex, mpsc, watch};

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn inst(symbol: &str) -> Instrument {
    Instrument::new(ProviderId::from_static("fake"), symbol).unwrap()
}

fn bar(symbol: &str, ts: i64, close: f64) -> ProviderData {
    ProviderData::Bar(ProviderBar {
        instrument: inst(symbol),
        interval: BarInterval::OneMinute,
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        open: Price::from_f64_round(close),
        high: Price::from_f64_round(close),
        low: Price::from_f64_round(close),
        close: Price::from_f64_round(close),
        volume: datamancer::Quantity::from_units(1),
    })
}

fn trade(symbol: &str, source_ts: i64, rx_ts: i64) -> ProviderData {
    ProviderData::Trade(ProviderTrade {
        instrument: inst(symbol),
        source_ts: Timestamp(source_ts),
        rx_ts: Timestamp(rx_ts),
        price: Price::from_f64_round(1.0),
        size: datamancer::Quantity::from_units(1),
    })
}

fn live() -> Scope {
    Scope::live()
}

fn provider_snap(snap: &datamancer_core::SystemSnapshot, id: &str) -> ProviderSnapshot {
    snap.providers
        .iter()
        .find(|p| p.provider.as_str() == id)
        .cloned()
        .unwrap_or_else(|| panic!("no provider snapshot for {id}"))
}

fn auth_snap(snap: &datamancer_core::SystemSnapshot, symbol: &str) -> AuthoritativeSessionSnapshot {
    snap.authoritative_sessions
        .iter()
        .find(|a| a.instrument.symbol() == symbol)
        .cloned()
        .unwrap_or_else(|| panic!("no authoritative snapshot for {symbol}"))
}

// ---------------------------------------------------------------------------
// A serving provider for the historical-fetch accounting tests.
// ---------------------------------------------------------------------------

struct ServingProvider {
    id: ProviderId,
    data: Vec<ProviderData>,
}

#[async_trait]
impl Provider for ServingProvider {
    fn id(&self) -> ProviderId {
        self.id.clone()
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        _sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(NoopLive))
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        for ev in &self.data {
            let ts = ev.source_ts().0;
            if ts < request.from.0 || ts >= request.to.0 {
                continue;
            }
            if sink.send(ev.clone()).await.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

/// Drain a historical session's stream until `SessionClosing` (the controller
/// waits for the consumer to finish, so reading to `None` would deadlock).
async fn drain_historical(session: &datamancer::Session) {
    let mut stream = session.take_events().await.unwrap();
    while let Some(ev) = stream.next().await {
        if matches!(
            ev,
            MarketEvent::Control(Control {
                kind: ControlKind::SessionClosing,
                ..
            })
        ) {
            break;
        }
    }
}

struct NoopLive;
#[async_trait]
impl LiveHandle for NoopLive {
    async fn subscribe(
        self: Box<Self>,
        _i: Instrument,
        _k: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for NoopLive {
    async fn close(self: Box<Self>) -> CloseOutcome {
        CloseOutcome::Released
    }
}

#[tokio::test]
async fn provider_accounting_counts_fetches() {
    let provider = ServingProvider {
        id: ProviderId::from_static("fake"),
        data: vec![bar("AAPL", 100, 1.0)],
    };
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .build()
        .unwrap();

    // Three sequential uncached historical sessions = three upstream fetches.
    for _ in 0..3 {
        let session = dm
            .session(
                inst("AAPL"),
                EventKind::Bar(BarInterval::OneMinute),
                Scope::Historical {
                    from: Timestamp(0),
                    to: Timestamp(1000),
                },
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
        drain_historical(&session).await;
    }

    let snap = dm.snapshot().await.unwrap();
    assert_eq!(provider_snap(&snap, "fake").history_fetches, 3);
}

// ---------------------------------------------------------------------------
// Coalesced (single-flight) fetch accounting.
// ---------------------------------------------------------------------------

struct GatedProvider {
    id: ProviderId,
    data: Vec<ProviderData>,
    started: Arc<tokio::sync::Notify>,
    release: watch::Receiver<bool>,
}

#[async_trait]
impl Provider for GatedProvider {
    fn id(&self) -> ProviderId {
        self.id.clone()
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        _sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(NoopLive))
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        self.started.notify_one();
        let mut rx = self.release.clone();
        while !*rx.borrow() {
            rx.changed().await.ok();
        }
        for ev in &self.data {
            let ts = ev.source_ts().0;
            if ts < request.from.0 || ts >= request.to.0 {
                continue;
            }
            if sink.send(ev.clone()).await.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn provider_accounting_counts_coalesced_fetches() {
    const N: usize = 6;
    let started = Arc::new(tokio::sync::Notify::new());
    let (release_tx, release_rx) = watch::channel(false);
    let provider = GatedProvider {
        id: ProviderId::from_static("fake"),
        data: vec![bar("AAPL", 100, 1.0), bar("AAPL", 200, 2.0)],
        started: started.clone(),
        release: release_rx,
    };
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let dm = Arc::new(
        Datamancer::builder()
            .provider_arc(Arc::new(provider))
            .historical_cache_arc(cache)
            .build()
            .unwrap(),
    );

    let mut handles = Vec::new();
    for _ in 0..N {
        let dm = dm.clone();
        handles.push(tokio::spawn(async move {
            let session = dm
                .session(
                    inst("AAPL"),
                    EventKind::Bar(BarInterval::OneMinute),
                    Scope::Historical {
                        from: Timestamp(0),
                        to: Timestamp(1000),
                    },
                    PersistenceOptions::cached(),
                )
                .await
                .unwrap();
            drain_historical(&session).await;
        }));
    }

    // One fetch is now contending in the slot; the others queue on it. Release.
    started.notified().await;
    release_tx.send(true).unwrap();
    for h in handles {
        h.await.unwrap();
    }

    let snap = dm.snapshot().await.unwrap();
    let p = provider_snap(&snap, "fake");
    // The hard single-flight guarantee, independent of scheduling: the shared
    // uncovered range is fetched from the provider exactly once, so the other
    // N-1 sessions never hit the provider.
    assert_eq!(p.history_fetches, 1, "exactly one upstream fetch");
    // How each non-winner avoided the fetch is scheduler-dependent: one parked
    // on the single-flight slot coalesces at the re-tile; one that only reaches
    // the cache after the winner stored serves the now-covered range directly.
    // Both are valid single-flight outcomes, so assert the bound rather than an
    // exact count (the exact count was the source of flakiness): at most N-1
    // can coalesce, and `history_fetches + non-winner-avoidance` accounts for
    // all N sessions.
    assert!(
        p.history_fetch_coalesced <= (N - 1) as u64,
        "coalesced ({}) cannot exceed the N-1 non-winner sessions",
        p.history_fetch_coalesced
    );
}

// ---------------------------------------------------------------------------
// A controllable live provider for live-state + control-derived accounting.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Shared {
    sinks: HashMap<String, mpsc::Sender<ProviderEvent>>,
}

struct LiveProvider {
    id: ProviderId,
    shared: Arc<Mutex<Shared>>,
    live_starts: Arc<AtomicUsize>,
    /// When set, `fetch_history` parks until released, so a creation-time
    /// backfill can be held open while the test observes the snapshot.
    fetch_gate: Option<watch::Receiver<bool>>,
    fetch_started: Arc<tokio::sync::Notify>,
}

struct LiveCtrl {
    shared: Arc<Mutex<Shared>>,
}

/// Test-side handle on a gated provider's backfill fetch.
struct FetchGate {
    started: Arc<tokio::sync::Notify>,
    release: watch::Sender<bool>,
}

impl LiveCtrl {
    async fn push(&self, symbol: &str, ev: ProviderEvent) {
        let sink = self.shared.lock().await.sinks.get(symbol).cloned();
        if let Some(sink) = sink {
            sink.send(ev).await.expect("live sink closed");
        }
    }

    async fn push_data(&self, symbol: &str, data: ProviderData) {
        self.push(symbol, ProviderEvent::Data(data)).await;
    }

    /// Whether `symbol` is still subscribed upstream (removed by `unsubscribe`
    /// during the authoritative controller's teardown).
    async fn has_sink(&self, symbol: &str) -> bool {
        self.shared.lock().await.sinks.contains_key(symbol)
    }
}

impl LiveProvider {
    fn new(id: &'static str) -> (Arc<Self>, LiveCtrl) {
        let shared = Arc::new(Mutex::new(Shared::default()));
        (
            Arc::new(Self {
                id: ProviderId::from_static(id),
                shared: shared.clone(),
                live_starts: Arc::new(AtomicUsize::new(0)),
                fetch_gate: None,
                fetch_started: Arc::new(tokio::sync::Notify::new()),
            }),
            LiveCtrl { shared },
        )
    }

    /// A provider whose backfill fetch parks until `FetchGate::release` sends
    /// `true`; `FetchGate::started` fires once the fetch is parked.
    fn gated(id: &'static str) -> (Arc<Self>, LiveCtrl, FetchGate) {
        let shared = Arc::new(Mutex::new(Shared::default()));
        let started = Arc::new(tokio::sync::Notify::new());
        let (release, gate) = watch::channel(false);
        (
            Arc::new(Self {
                id: ProviderId::from_static(id),
                shared: shared.clone(),
                live_starts: Arc::new(AtomicUsize::new(0)),
                fetch_gate: Some(gate),
                fetch_started: started.clone(),
            }),
            LiveCtrl { shared },
            FetchGate { started, release },
        )
    }
}

#[async_trait]
impl Provider for LiveProvider {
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
        self.live_starts.fetch_add(1, Ordering::SeqCst);
        let _ = sink.send(ProviderEvent::Connected).await;
        Ok(Box::new(LiveHandleImpl {
            shared: self.shared.clone(),
            sink,
        }))
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        if let Some(gate) = &self.fetch_gate {
            self.fetch_started.notify_one();
            let mut rx = gate.clone();
            while !*rx.borrow() {
                rx.changed().await.ok();
            }
        }
        Ok(())
    }
}

struct LiveHandleImpl {
    shared: Arc<Mutex<Shared>>,
    sink: mpsc::Sender<ProviderEvent>,
}

#[async_trait]
impl LiveHandle for LiveHandleImpl {
    async fn subscribe(
        self: Box<Self>,
        instrument: Instrument,
        _kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        let symbol = instrument.symbol().to_string();
        self.shared
            .lock()
            .await
            .sinks
            .insert(symbol.clone(), self.sink.clone());
        Ok(Box::new(LiveSubscriptionImpl {
            shared: self.shared,
            symbol,
        }))
    }
}

/// The pair a [`LiveHandleImpl`] subscribed.
struct LiveSubscriptionImpl {
    shared: Arc<Mutex<Shared>>,
    symbol: String,
}

#[async_trait]
impl LiveSubscription for LiveSubscriptionImpl {
    async fn close(self: Box<Self>) -> CloseOutcome {
        self.shared.lock().await.sinks.remove(&self.symbol);
        CloseOutcome::Released
    }
}

fn connected() -> ProviderEvent {
    ProviderEvent::Connected
}

fn disconnected() -> ProviderEvent {
    disconnected_with(DisconnectCause::Error, "drop")
}

/// The provider's failure of the subscription it arrives on.
fn provider_error(message: &str) -> ProviderEvent {
    ProviderEvent::SubscribeFailed {
        message: message.to_string(),
    }
}

fn gap() -> ProviderEvent {
    ProviderEvent::Gap {
        span: GapSpan::new(Timestamp(1), Timestamp(4)),
    }
}

async fn next_ev(stream: &mut datamancer::EventStream) -> MarketEvent {
    tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("timed out")
        .expect("stream ended")
}

/// Drain the stream until a `Trade` with `source_ts == marker` arrives. Any
/// events pushed before it have, by FIFO through the authoritative controller,
/// already been recorded into the stats/accounting.
/// Drain the stream until its subscription is told a state `is` accepts. A
/// marker trade would not do here: data brings a subscription `Up`.
async fn drain_until_state(
    stream: &mut datamancer::EventStream,
    is: impl Fn(SubscriptionState) -> bool,
) {
    loop {
        if let MarketEvent::Control(Control {
            kind: ControlKind::Stream { state, .. },
            ..
        }) = next_ev(stream).await
            && is(state)
        {
            return;
        }
    }
}

async fn drain_until_marker(stream: &mut datamancer::EventStream, marker: i64) {
    loop {
        if let MarketEvent::Trade(t) = next_ev(stream).await
            && t.source_ts.0 == marker
        {
            return;
        }
    }
}

#[tokio::test]
async fn snapshot_live_stats_reflects_events() {
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();

    ctrl.push_data("AAPL", trade("AAPL", 100, 105)).await;
    let before_gap = wall_now();
    ctrl.push("AAPL", gap()).await;
    ctrl.push_data("AAPL", trade("AAPL", 200, 207)).await;
    drain_until_marker(&mut stream, 200).await;

    let snap = dm.snapshot().await.unwrap();
    let a = auth_snap(&snap, "AAPL");
    assert_eq!(a.kind, EventKind::Trade);
    assert_eq!(a.last_source_ts, Some(Timestamp(200)));
    assert_eq!(a.last_rx_ts, Some(Timestamp(207)));
    assert_eq!(a.latency_ns, Some(7));
    assert_eq!(a.gap_count, 1);
    assert!(a.seq_position.is_some());
    assert_eq!(a.recent_gaps.len(), 1);
    assert_eq!(a.recent_gaps[0].from_source_ts, Timestamp(1));
    assert_eq!(a.recent_gaps[0].to_source_ts, Timestamp(4));
    // The gap's receipt is the session's clock when it took the gap.
    assert!(
        a.last_gap_rx_ts
            .is_some_and(|at| at >= before_gap && at <= wall_now())
    );
    assert!(!a.backfilling);

    // Provider accounting saw two live data messages and one gap.
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.messages, 2);
    assert_eq!(p.gaps_emitted, 1);
    assert_eq!(p.connection_state, datamancer::ConnectionState::Connected);
    // bytes / rate-limit not reported by this provider.
    assert_eq!(p.bytes, None);
    assert_eq!(p.rate_limit_hits, None);
}

#[tokio::test]
async fn provider_accounting_reconnects_and_last_error_from_control() {
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();

    // start_live already sent one `ProviderEvent::Connected` (the initial
    // connect).
    ctrl.push("AAPL", disconnected()).await;
    ctrl.push("AAPL", connected()).await; // the reconnect
    ctrl.push("AAPL", provider_error("boom")).await;
    ctrl.push_data("AAPL", trade("AAPL", 1, 1)).await;
    drain_until_marker(&mut stream, 1).await;

    let snap = dm.snapshot().await.unwrap();
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.connection_state, datamancer::ConnectionState::Connected);
    assert_eq!(p.reconnects, 1);
    assert_eq!(p.last_error.as_deref(), Some("boom"));
}

/// A session's snapshot, and the health view reduced from it, carry the
/// subscription's state as the session holds it.
#[tokio::test]
async fn a_sessions_subscription_state_is_in_its_snapshot_and_health() {
    use datamancer::{DownCause, MarketDataState, SubscriptionState};

    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();

    ctrl.push("AAPL", disconnected()).await;
    let down = SubscriptionState::Down {
        cause: DownCause::Provider(DisconnectCause::Error),
    };
    let snap = snapshot_until(&dm, "AAPL down", |s| auth_snap(s, "AAPL").state == down).await;
    assert_eq!(auth_snap(&snap, "AAPL").state, down);

    ctrl.push("AAPL", connected()).await;
    ctrl.push_data("AAPL", trade("AAPL", 1, 1)).await;
    drain_until_marker(&mut stream, 1).await;
    let up = SubscriptionState::Up {
        data: MarketDataState::Unknown,
    };
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(auth_snap(&snap, "AAPL").state, up);
    let health = dm.health();
    assert_eq!(health.streams.len(), 1);
    assert_eq!(health.streams[0].state, up);
}

#[tokio::test]
async fn tearing_down_a_connected_session_releases_its_connection() {
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    // AAPL connects (start_live sends `ProviderEvent::Connected`), then closes while
    // still connected: its teardown must release its share of the provider's
    // connection count.
    let aapl = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut aapl_stream = aapl.take_events().await.unwrap();
    ctrl.push_data("AAPL", trade("AAPL", 1, 1)).await;
    drain_until_marker(&mut aapl_stream, 1).await;
    drop(aapl_stream);
    aapl.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while ctrl.has_sink("AAPL").await {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("AAPL teardown never unsubscribed upstream");

    // MSFT connects, then its connection drops. It is the provider's only live
    // substream, so the provider must read Disconnected — a count leaked by the
    // AAPL teardown would keep it Connected.
    let msft = dm
        .session(
            inst("MSFT"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut msft_stream = msft.take_events().await.unwrap();
    ctrl.push("MSFT", disconnected()).await;
    ctrl.push_data("MSFT", trade("MSFT", 2, 2)).await;
    drain_until_marker(&mut msft_stream, 2).await;

    let snap = dm.snapshot().await.unwrap();
    let p = provider_snap(&snap, "fake");
    assert_eq!(
        p.connection_state,
        datamancer::ConnectionState::Disconnected
    );
}

/// Poll `dm.snapshot()` until `pred` holds, bounded at two seconds.
async fn snapshot_until(
    dm: &Datamancer,
    what: &str,
    pred: impl Fn(&datamancer_core::SystemSnapshot) -> bool,
) -> datamancer_core::SystemSnapshot {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snap = dm.snapshot().await.unwrap();
            if pred(&snap) {
                return snap;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("snapshot never showed: {what}"))
}

fn backfilled() -> Scope {
    Scope::live_backfill(Timestamp(0))
}

#[tokio::test]
async fn connection_phase_is_visible_while_a_backfill_holds_the_control() {
    // The `ProviderEvent::Connected` from start_live arrives while the
    // creation-time backfill is parked, so nothing of it reaches the stream
    // before the seam. The phase must still be recorded at receipt: the
    // socket IS up.
    let (provider, _ctrl, gate) = LiveProvider::gated("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let opened = wall_now();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            backfilled(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let _stream = session.take_events().await.unwrap();
    gate.started.notified().await;

    let snap = snapshot_until(&dm, "AAPL Up mid-backfill", |s| {
        matches!(auth_snap(s, "AAPL").connection, StreamConnection::Up { .. })
    })
    .await;
    let a = auth_snap(&snap, "AAPL");
    assert!(a.backfilling, "the observation must be mid-backfill");
    assert!(up_since(a.connection) >= opened, "up since its receipt");
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.active_subscriptions, 1);
    assert_eq!(p.connection_state, datamancer::ConnectionState::Connected);
    let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
    assert_eq!(view.providers[0].state, ProviderState::Connected);
    assert_eq!(view.streams[0].liveness, Liveness::Backfilling);
    gate.release.send(true).unwrap();
}

#[tokio::test]
async fn connection_phase_survives_backfill_ring_eviction() {
    // Ring capacity 2, four live arrivals during the parked backfill (the
    // connect + three trades): the connect changes no subscription state, so
    // it never reaches the ring, and the ring evicts the oldest trade, which
    // the seam reports as a Gap. The phase was recorded at receipt, so the
    // stream still reads Up afterwards.
    let (provider, ctrl, gate) = LiveProvider::gated("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(2)
        .build()
        .unwrap();
    let opened = wall_now();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            backfilled(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    gate.started.notified().await;
    for n in 1..=3 {
        ctrl.push_data("AAPL", trade("AAPL", n, n)).await;
    }
    gate.release.send(true).unwrap();

    // Drain to the last trade, confirming the seam reported the eviction.
    let mut evicted = false;
    loop {
        match next_ev(&mut stream).await {
            MarketEvent::Control(Control {
                kind: ControlKind::Gap { .. },
                ..
            }) => evicted = true,
            MarketEvent::Trade(t) if t.source_ts.0 == 3 => break,
            _ => {}
        }
    }
    assert!(evicted, "the ring must have evicted (a Gap at the seam)");

    let snap = dm.snapshot().await.unwrap();
    assert!(up_since(auth_snap(&snap, "AAPL").connection) >= opened);
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.connection_state, datamancer::ConnectionState::Connected);
    assert_eq!(p.reconnects, 0);
    let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
    assert_eq!(view.providers[0].state, ProviderState::Connected);
}

#[tokio::test]
async fn duplicate_connect_is_not_a_transition() {
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    ctrl.push_data("AAPL", trade("AAPL", 0, 0)).await;
    drain_until_marker(&mut stream, 0).await;
    let first = up_since(auth_snap(&dm.snapshot().await.unwrap(), "AAPL").connection);

    // A second `ProviderEvent::Connected` while already Up (after start_live's):
    // no phase change, `since` keeps the original connect, no reconnect.
    ctrl.push("AAPL", connected()).await;
    ctrl.push_data("AAPL", trade("AAPL", 1, 1)).await;
    drain_until_marker(&mut stream, 1).await;
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(
        auth_snap(&snap, "AAPL").connection,
        StreamConnection::Up { since: first }
    );
    assert_eq!(provider_snap(&snap, "fake").reconnects, 0);

    // A real drop and reconnect is one transition each.
    ctrl.push("AAPL", disconnected()).await;
    let before_reconnect = wall_now();
    ctrl.push("AAPL", connected()).await;
    ctrl.push_data("AAPL", trade("AAPL", 2, 2)).await;
    drain_until_marker(&mut stream, 2).await;
    let snap = dm.snapshot().await.unwrap();
    assert!(up_since(auth_snap(&snap, "AAPL").connection) >= before_reconnect);
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.reconnects, 1);
    assert_eq!(p.connection_state, datamancer::ConnectionState::Connected);
}

fn disconnected_with(cause: DisconnectCause, reason: &str) -> ProviderEvent {
    ProviderEvent::Disconnected {
        reason: reason.to_string(),
        cause,
    }
}

#[tokio::test]
async fn rejected_credentials_outlive_the_last_subscription() {
    // Rejected credentials, then unsubscribe: the provider must keep reading
    // Unauthenticated (the next request would fail the same way), not Idle.
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    ctrl.push(
        "AAPL",
        disconnected_with(DisconnectCause::Unauthenticated, "auth rejected"),
    )
    .await;
    ctrl.push_data("AAPL", trade("AAPL", 1, 1)).await;
    drain_until_marker(&mut stream, 1).await;
    let snap = dm.snapshot().await.unwrap();
    let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
    assert_eq!(view.providers[0].state, ProviderState::Unauthenticated);

    drop(stream);
    session.close().await.unwrap();
    let snap = snapshot_until(&dm, "AAPL left the registry", |s| {
        s.authoritative_sessions.is_empty()
    })
    .await;
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.active_subscriptions, 0);
    assert_eq!(
        p.connection_state,
        datamancer::ConnectionState::Unauthenticated
    );
    assert_eq!(p.last_error.as_deref(), Some("auth rejected"));
    let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
    assert_eq!(view.providers[0].state, ProviderState::Unauthenticated);
    assert_eq!(view.providers[0].detail.as_deref(), Some("auth rejected"));
}

#[tokio::test]
async fn disabled_drop_leaves_the_stream_quiet_not_stale() {
    // The provider is disabled under an open stream: the drop arrives with
    // cause Disabled. Not a fault — the stream is judged on its data (Quiet
    // here: its last receipt is far older than the threshold), never Stale.
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    ctrl.push_data("AAPL", trade("AAPL", 1, 1)).await;
    let before_drop = wall_now();
    ctrl.push(
        "AAPL",
        disconnected_with(DisconnectCause::Disabled, "provider disabled"),
    )
    .await;
    ctrl.push_data("AAPL", trade("AAPL", 2, 2)).await;
    drain_until_marker(&mut stream, 2).await;

    let snap = dm.snapshot().await.unwrap();
    let dropped = down_since(
        auth_snap(&snap, "AAPL").connection,
        DisconnectCause::Disabled,
    );
    assert!(dropped >= before_drop);
    let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
    assert_eq!(
        view.streams[0].liveness,
        Liveness::Quiet {
            since: Timestamp(2)
        }
    );
    // The same drop with cause Error is the fault it looks like.
    ctrl.push("AAPL", connected()).await;
    ctrl.push("AAPL", disconnected()).await;
    drain_until_state(&mut stream, |s| s == down_on(DisconnectCause::Error)).await;
    let snap = dm.snapshot().await.unwrap();
    let faulted = down_since(auth_snap(&snap, "AAPL").connection, DisconnectCause::Error);
    assert_eq!(auth_snap(&snap, "AAPL").state_since, faulted);
    let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
    assert_eq!(view.streams[0].liveness, Liveness::Stale { since: faulted });
}

fn down_on(cause: DisconnectCause) -> SubscriptionState {
    SubscriptionState::Down {
        cause: datamancer::DownCause::Provider(cause),
    }
}

#[tokio::test]
async fn a_refused_subscription_on_a_live_connection_reads_stale_since_it_went_down() {
    // The provider fails the subscription while its connection stays up and
    // its data is fresh: the state is Down, so the stream reads Stale, never
    // Live beside it, since the failure's receipt.
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let before_open = wall_now();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    // A fresh stream is Pending since it opened.
    let snap = dm.snapshot().await.unwrap();
    let opened_at = auth_snap(&snap, "AAPL").state_since;
    assert_eq!(auth_snap(&snap, "AAPL").state, SubscriptionState::Pending);
    assert!(opened_at >= before_open);

    let mut stream = session.take_events().await.unwrap();
    ctrl.push("AAPL", connected()).await;
    ctrl.push_data("AAPL", trade("AAPL", 1, wall_now().0)).await;
    drain_until_marker(&mut stream, 1).await;
    let snap = dm.snapshot().await.unwrap();
    let up_at = auth_snap(&snap, "AAPL").state_since;
    assert!(up_at >= opened_at);
    assert!(matches!(
        auth_snap(&snap, "AAPL").state,
        SubscriptionState::Up { .. }
    ));
    assert_eq!(health_of(&snap).streams[0].liveness, Liveness::Live);

    let before = wall_now();
    ctrl.push("AAPL", provider_error("refused")).await;
    drain_until_state(&mut stream, |s| s == down_on(DisconnectCause::Error)).await;
    let snap = dm.snapshot().await.unwrap();
    let a = auth_snap(&snap, "AAPL");
    assert!(matches!(a.connection, StreamConnection::Up { .. }));
    let went_down = a.state_since;
    assert!(went_down >= before && went_down > up_at);
    assert_eq!(
        health_of(&snap).streams[0].liveness,
        Liveness::Stale { since: went_down }
    );

    // A later failure while still down keeps when the outage began.
    ctrl.push(
        "AAPL",
        disconnected_with(DisconnectCause::Unauthenticated, "auth"),
    )
    .await;
    drain_until_state(&mut stream, |s| {
        s == down_on(DisconnectCause::Unauthenticated)
    })
    .await;
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(auth_snap(&snap, "AAPL").state_since, went_down);
    assert_eq!(
        health_of(&snap).streams[0].liveness,
        Liveness::Stale { since: went_down }
    );
}

/// One pair refused while its connection holds, then another pair
/// acknowledged: the provider's live surface reads the refusal, beside the
/// refused stream, and its detail keeps it.
#[tokio::test]
async fn a_refused_pair_keeps_the_live_surface_failing_after_another_pairs_ack() {
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let mut streams = Vec::new();
    for symbol in ["AAPL", "MSFT"] {
        let session = dm
            .session(
                inst(symbol),
                EventKind::Trade,
                live(),
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
        let mut stream = session.take_events().await.unwrap();
        ctrl.push(symbol, connected()).await;
        ctrl.push_data(symbol, trade(symbol, 1, 1)).await;
        drain_until_marker(&mut stream, 1).await;
        streams.push((session, stream));
    }

    ctrl.push("AAPL", provider_error("AAPL refused")).await;
    drain_until_state(&mut streams[0].1, |s| s == down_on(DisconnectCause::Error)).await;
    ctrl.push("MSFT", ProviderEvent::Subscription { active: true })
        .await;
    ctrl.push_data("MSFT", trade("MSFT", 2, 2)).await;
    drain_until_marker(&mut streams[1].1, 2).await;

    let snap = dm.snapshot().await.unwrap();
    assert!(matches!(
        auth_snap(&snap, "AAPL").connection,
        StreamConnection::Up { .. }
    ));
    let live = surfaces_of(&snap).live;
    assert!(
        matches!(&live, SurfaceOutcome::Failing { error, .. } if error == "AAPL refused"),
        "{live:?}"
    );
    assert_eq!(
        provider_snap(&snap, "fake").last_error.as_deref(),
        Some("AAPL refused")
    );
    assert_eq!(
        health_of(&snap).providers[0].detail.as_deref(),
        Some("AAPL refused")
    );
}

fn health_of(snap: &datamancer::SystemSnapshot) -> HealthView {
    HealthView::from_snapshot(snap, HealthView::DEFAULT_QUIET_AFTER_NS)
}

/// A provider whose live handle refuses every subscribe with `error()`, the
/// shape of a streaming task parked for want of credentials (or disabled):
/// the open fails before any controller exists.
struct RefusingProvider {
    error: fn() -> SubscribeError,
}

struct RefusingLive {
    error: fn() -> SubscribeError,
}

#[async_trait]
impl Provider for RefusingProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("fake")
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        _sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(RefusingLive { error: self.error }))
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl LiveHandle for RefusingLive {
    async fn subscribe(
        self: Box<Self>,
        _i: Instrument,
        _k: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        Err((self.error)())
    }
}

#[async_trait]
impl LiveSubscription for RefusingLive {
    async fn close(self: Box<Self>) -> CloseOutcome {
        CloseOutcome::Released
    }
}

async fn open_fails(error: fn() -> SubscribeError) -> datamancer_core::SystemSnapshot {
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(RefusingProvider { error }))
        .build()
        .unwrap();
    let opened = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await;
    match opened {
        Ok(_) => panic!("the open must fail"),
        Err(err) => assert_eq!(
            err.to_string(),
            error()
                .into_error(&SubscriptionRef {
                    instrument: inst("AAPL"),
                    kind: EventKind::Trade,
                })
                .to_string()
        ),
    }
    dm.snapshot().await.unwrap()
}

#[tokio::test]
async fn open_refused_for_want_of_credentials_reads_unauthenticated() {
    // No controller, no substream: the failed open itself is the evidence.
    let snap = open_fails(|| SubscribeError::Unauthenticated {
        message: "waiting for credentials".to_string(),
    })
    .await;
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.active_subscriptions, 0);
    assert_eq!(
        p.connection_state,
        datamancer::ConnectionState::Unauthenticated
    );
    assert_eq!(
        p.last_error.as_deref(),
        Some("provider fake: unauthenticated: waiting for credentials")
    );
    let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
    assert_eq!(view.providers[0].state, ProviderState::Unauthenticated);
    // The failed open is live-surface evidence; history was never tried.
    let surfaces = &view.providers[0].surfaces;
    assert!(
        matches!(
            &surfaces.live,
            SurfaceOutcome::Failing { error, .. }
                if error == "provider fake: unauthenticated: waiting for credentials"
        ),
        "{surfaces:?}"
    );
    assert_eq!(surfaces.history, SurfaceOutcome::Unknown);
}

#[tokio::test]
async fn open_refused_for_another_reason_reads_idle_with_detail() {
    // A non-credential refusal (a disabled park, a transport fault) is kept
    // as detail; with nothing requested the provider reads Idle.
    let snap = open_fails(|| SubscribeError::Provider {
        message: "provider disabled".to_string(),
    })
    .await;
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.connection_state, datamancer::ConnectionState::Unknown);
    assert_eq!(
        p.last_error.as_deref(),
        Some("provider fake: provider disabled")
    );
    let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
    assert_eq!(view.providers[0].state, ProviderState::Idle);
    assert_eq!(
        view.providers[0].detail.as_deref(),
        Some("provider fake: provider disabled")
    );
}

/// A provider refused for want of credentials, as [`RefusingProvider`],
/// that reports its key's standing as the test sets it.
struct ProvisionedProvider {
    refusing: RefusingProvider,
    standing: Standing,
}

/// A key's standing a test sets and a fake provider reports.
type Standing = Arc<std::sync::Mutex<CredentialStanding>>;

/// A standing that starts as `standing`.
fn standing(standing: CredentialStanding) -> Standing {
    Arc::new(std::sync::Mutex::new(standing))
}

/// Set `standing` to `to`.
fn set(standing: &Standing, to: CredentialStanding) {
    *standing.lock().unwrap() = to;
}

#[async_trait]
impl Provider for ProvisionedProvider {
    fn id(&self) -> ProviderId {
        self.refusing.id()
    }
    fn supports(&self, instrument: &Instrument, kind: EventKind, surface: Surface) -> bool {
        self.refusing.supports(instrument, kind, surface)
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        self.refusing.start_live(sink).await
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        self.refusing.fetch_history(request, sink).await
    }
    fn credential_standing(&self) -> CredentialStanding {
        *self.standing.lock().unwrap()
    }
}

const WAITING: &str = "provider fake: unauthenticated: waiting for credentials";

/// A Datamancer over a [`ProvisionedProvider`] whose opens are refused for
/// want of credentials, and its key's standing, to set: rejected, as a
/// provider with no key reports it.
fn provisioned_provider() -> (Datamancer, Standing) {
    let key_standing = standing(CredentialStanding::Rejected);
    let provider = ProvisionedProvider {
        refusing: RefusingProvider {
            error: || SubscribeError::Unauthenticated {
                message: "waiting for credentials".to_string(),
            },
        },
        standing: key_standing.clone(),
    };
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .build()
        .unwrap();
    (dm, key_standing)
}

async fn open_refused(dm: &Datamancer) {
    let opened = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await;
    assert!(opened.is_err(), "the open must be refused");
}

/// Credentials provisioned while nothing is requested clear the rejection
/// before any open: the provider reads idle and ready, and keeps the
/// rejection as its detail.
#[tokio::test]
async fn provisioned_credentials_clear_a_rejection_with_nothing_requested() {
    let (dm, key_standing) = provisioned_provider();
    open_refused(&dm).await;
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(
        provider_snap(&snap, "fake").connection_state,
        datamancer::ConnectionState::Unauthenticated
    );

    set(&key_standing, CredentialStanding::Accepted);
    let snap = dm.snapshot().await.unwrap();
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.connection_state, datamancer::ConnectionState::Unknown);
    assert_eq!(p.last_error.as_deref(), Some(WAITING));
    let view = health_of(&snap);
    assert_eq!(view.providers[0].state, ProviderState::Idle);
    assert_eq!(view.providers[0].detail.as_deref(), Some(WAITING));
}

/// A key the next open refuses, after the provisioning, reads
/// unauthenticated again: the provider reports it rejected.
#[tokio::test]
async fn a_key_refused_after_provisioning_reads_unauthenticated_again() {
    let (dm, key_standing) = provisioned_provider();
    open_refused(&dm).await;
    set(&key_standing, CredentialStanding::Accepted);
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(
        provider_snap(&snap, "fake").connection_state,
        datamancer::ConnectionState::Unknown,
        "the provisioning cleared the rejection"
    );

    set(&key_standing, CredentialStanding::Rejected);
    open_refused(&dm).await;
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(
        provider_snap(&snap, "fake").connection_state,
        datamancer::ConnectionState::Unauthenticated
    );
    assert_eq!(
        health_of(&snap).providers[0].state,
        ProviderState::Unauthenticated
    );
}

/// A provider whose live handle accepts every subscribe and answers every
/// close as already closed; `closed` is notified as the subscription is
/// closed, before the answer.
#[derive(Clone)]
struct AlreadyClosed {
    closed: Arc<tokio::sync::Notify>,
}

#[async_trait]
impl Provider for AlreadyClosed {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("fake")
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        _sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(self.clone()))
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        Ok(())
    }
}

#[async_trait]
impl LiveHandle for AlreadyClosed {
    async fn subscribe(
        self: Box<Self>,
        _i: Instrument,
        _k: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for AlreadyClosed {
    async fn close(self: Box<Self>) -> CloseOutcome {
        self.closed.notify_one();
        CloseOutcome::AlreadyClosed
    }
}

/// A live AAPL trade session on a provider whose close finds the
/// subscription already closed records nothing against the provider when
/// its teardown closes it.
#[tokio::test]
async fn a_teardown_close_found_already_closed_records_nothing() {
    let closed = Arc::new(tokio::sync::Notify::new());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(AlreadyClosed {
            closed: closed.clone(),
        }))
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    session.close().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), closed.notified())
        .await
        .expect("teardown never closed the live handle");
    let snap = dm.snapshot().await.unwrap();
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.unsubscribes, 1);
    assert_eq!(p.last_error, None);
}

/// Stamp a control with a wall-clock receipt time.
/// The wall clock, which the session stamps a provider's event with at
/// receipt.
fn wall_now() -> Timestamp {
    Timestamp(
        i64::try_from(
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )
        .unwrap(),
    )
}

/// The `since` of a stream that is `Up`.
fn up_since(connection: StreamConnection) -> Timestamp {
    match connection {
        StreamConnection::Up { since } => since,
        other => panic!("expected Up, got {other:?}"),
    }
}

/// The `since` of a stream that is `Down` for `cause`.
fn down_since(connection: StreamConnection, cause: DisconnectCause) -> Timestamp {
    match connection {
        StreamConnection::Down { since, cause: c } if c == cause => since,
        other => panic!("expected Down for {cause:?}, got {other:?}"),
    }
}

#[tokio::test]
async fn snapshot_carries_stream_connection_evidence_and_active_subscriptions() {
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let health = |snap: &datamancer::SystemSnapshot| {
        HealthView::from_snapshot(snap, HealthView::DEFAULT_QUIET_AFTER_NS)
    };

    // Nothing requested: Idle, whatever the (never-connected) aggregate says.
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(provider_snap(&snap, "fake").active_subscriptions, 0);
    assert_eq!(health(&snap).providers[0].state, ProviderState::Idle);

    // One live substream, connected by start_live.
    let opened = wall_now();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    ctrl.push_data("AAPL", trade("AAPL", 1, 1)).await;
    drain_until_marker(&mut stream, 1).await;
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(provider_snap(&snap, "fake").active_subscriptions, 1);
    let a = auth_snap(&snap, "AAPL");
    let connected_at = up_since(a.connection);
    assert!(connected_at >= opened);

    // A provider error is connection-scoped (a shared connection fans it out
    // to every stream): it lands on the provider as detail and leaves the
    // stream's own evidence alone, so the stream is judged on its data.
    ctrl.push("AAPL", provider_error("boom")).await;
    ctrl.push_data("AAPL", trade("AAPL", 2, 2)).await;
    drain_until_marker(&mut stream, 2).await;
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(
        auth_snap(&snap, "AAPL").connection,
        StreamConnection::Up {
            since: connected_at
        }
    );
    let view = health(&snap);
    assert_eq!(view.providers[0].state, ProviderState::Connected);
    assert_eq!(view.providers[0].detail.as_deref(), Some("boom"));
    assert_eq!(
        view.streams[0].liveness,
        Liveness::Quiet {
            since: Timestamp(2)
        }
    );

    // The substream's own connection drops: Stale since the drop.
    let before_drop = wall_now();
    ctrl.push("AAPL", disconnected()).await;
    drain_until_state(&mut stream, |s| s == down_on(DisconnectCause::Error)).await;
    let snap = dm.snapshot().await.unwrap();
    let dropped = down_since(auth_snap(&snap, "AAPL").connection, DisconnectCause::Error);
    assert!(dropped >= before_drop);
    let view = health(&snap);
    assert_eq!(view.providers[0].state, ProviderState::Disconnected);
    assert_eq!(view.streams[0].liveness, Liveness::Stale { since: dropped });

    // Last subscriber leaves: nothing requested again, so Idle (not the
    // Disconnected the aggregate still reports).
    drop(stream);
    session.close().await.unwrap();
    let snap = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let snap = dm.snapshot().await.unwrap();
            if snap.authoritative_sessions.is_empty() {
                return snap;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("authoritative session never left the registry");
    assert_eq!(provider_snap(&snap, "fake").active_subscriptions, 0);
    assert_eq!(health(&snap).providers[0].state, ProviderState::Idle);
}

#[tokio::test]
async fn snapshot_reflects_authoritative_and_client_sessions() {
    let (provider, _ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    // Two client sessions referencing the same authoritative (instrument, kind).
    let c1 = dm.client_session();
    let c2 = dm.client_session();
    c1.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        LiveScope::default(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    c2.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        LiveScope::default(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();

    // Let the second subscribe's add_subscriber settle.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let snap = dm.snapshot().await.unwrap();
    let a = auth_snap(&snap, "AAPL");
    assert_eq!(a.subscriber_refcount, 2);

    // Both client sessions are enumerated, each with the one subscription.
    let ids: Vec<_> = snap.client_sessions.iter().map(|c| c.id).collect();
    assert!(ids.contains(&c1.id()));
    assert!(ids.contains(&c2.id()));
    let c1_snap = snap
        .client_sessions
        .iter()
        .find(|c| c.id == c1.id())
        .unwrap();
    assert_eq!(c1_snap.subscriptions.len(), 1);
    assert_eq!(c1_snap.subscriptions[0].instrument.symbol(), "AAPL");
    assert_eq!(c1_snap.subscriptions[0].kind, EventKind::Trade);
    assert_eq!(c1_snap.resume_buffer.dropped_events, 0);
}

#[tokio::test]
async fn snapshot_does_not_block_under_load() {
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let _stream = session.take_events().await.unwrap();

    // Push events continuously in the background.
    let pump = tokio::spawn(async move {
        for ts in 0..500 {
            ctrl.push_data("AAPL", trade("AAPL", ts, ts)).await;
        }
    });

    // Snapshot repeatedly while events flow; each call must return promptly.
    for _ in 0..20 {
        tokio::time::timeout(Duration::from_secs(2), dm.snapshot())
            .await
            .expect("snapshot blocked under load")
            .unwrap();
    }
    pump.await.unwrap();
}

// ---------------------------------------------------------------------------
// `Provider::enabled()` threaded into `ProviderSnapshot.enabled`.
// ---------------------------------------------------------------------------

struct DisabledProvider {
    id: ProviderId,
}

#[async_trait]
impl Provider for DisabledProvider {
    fn id(&self) -> ProviderId {
        self.id.clone()
    }
    fn enabled(&self) -> bool {
        false
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        _sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(NoopLive))
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn snapshot_reflects_provider_enabled_false() {
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(DisabledProvider {
            id: ProviderId::from_static("fake"),
        }))
        .build()
        .unwrap();

    let snap = dm.snapshot().await.unwrap();
    let p = provider_snap(&snap, "fake");
    assert!(!p.enabled);
}

#[tokio::test]
async fn snapshot_reflects_provider_enabled_true_by_default() {
    let (provider, _ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let snap = dm.snapshot().await.unwrap();
    let p = provider_snap(&snap, "fake");
    assert!(p.enabled);
}

// ---------------------------------------------------------------------------
// `run_backfill` flips `AuthoritativeSessionSnapshot.backfilling` while a
// stitched-live backfill fetch is in flight, and clears it once flushed.
// ---------------------------------------------------------------------------

struct GatedBackfillProvider {
    id: ProviderId,
    started: Arc<tokio::sync::Notify>,
    release: watch::Receiver<bool>,
    /// The live sink, held open: a dropped one ends the subscription.
    live: Mutex<Option<mpsc::Sender<ProviderEvent>>>,
}

#[async_trait]
impl Provider for GatedBackfillProvider {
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
        *self.live.lock().await = Some(sink);
        Ok(Box::new(NoopLive))
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        self.started.notify_one();
        let mut rx = self.release.clone();
        while !*rx.borrow() {
            rx.changed().await.ok();
        }
        Ok(())
    }
}

#[tokio::test]
async fn snapshot_reflects_backfilling_flag_while_seam_pending() {
    let started = Arc::new(tokio::sync::Notify::new());
    let (release_tx, release_rx) = watch::channel(false);
    let provider = GatedBackfillProvider {
        id: ProviderId::from_static("fake"),
        started: started.clone(),
        release: release_rx,
        live: Mutex::new(None),
    };
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live_backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let _stream = session.take_events().await.unwrap();

    // The backfill's history fetch is now blocked in-flight.
    started.notified().await;
    let snap = dm.snapshot().await.unwrap();
    let a = auth_snap(&snap, "AAPL");
    assert!(a.backfilling, "backfill in flight should report true");

    // Release the fetch and poll until the seam flush completes, rather than
    // a fixed sleep (flaky under load) — generous deadline, short poll tick.
    release_tx.send(true).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snap = dm.snapshot().await.unwrap();
        let a = auth_snap(&snap, "AAPL");
        if !a.backfilling {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "backfilling flag never cleared after the seam flush was released"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let snap = dm.snapshot().await.unwrap();
    let a = auth_snap(&snap, "AAPL");
    assert!(!a.backfilling, "cleared once the backfill seam flushes");
}

#[tokio::test]
async fn health_reduces_live_snapshot_with_library_version() {
    let dm = Datamancer::builder().build().unwrap();

    let health = dm.health();

    assert_eq!(
        health.schema_version,
        datamancer_core::HealthView::SCHEMA_VERSION
    );
    assert_eq!(
        health.daemon.version.as_deref(),
        Some(env!("CARGO_PKG_VERSION"))
    );
}

// ---------------------------------------------------------------------------
// Per-surface health: history outcomes are recorded where every provider
// history call is joined; live outcomes follow the connect evidence.
// ---------------------------------------------------------------------------

/// Serves one bar, or fails every fetch while `fail` is set.
struct FlakyHistoryProvider {
    fail: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl Provider for FlakyHistoryProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("fake")
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        _sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(NoopLive))
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(datamancer::Error::Provider {
                provider: ProviderId::from_static("fake"),
                message: "HTTP 401 from the history endpoint".to_string(),
            });
        }
        let _ = sink.send(bar("AAPL", request.from.0 + 100, 1.0)).await;
        Ok(())
    }
}

async fn run_history(dm: &Datamancer, persistence: PersistenceOptions, from: i64) {
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(from),
                to: Timestamp(from + 1000),
            },
            persistence,
        )
        .await
        .unwrap();
    drain_historical(&session).await;
}

fn surfaces_of(snap: &datamancer::SystemSnapshot) -> datamancer::ProviderSurfaces {
    HealthView::from_snapshot(snap, HealthView::DEFAULT_QUIET_AFTER_NS)
        .providers
        .into_iter()
        .find(|p| p.provider.as_str() == "fake")
        .expect("fake provider in the view")
        .surfaces
}

/// The failure-then-success story on the history surface, on the given
/// persistence path (uncached single fetch, or the cached per-gap fetch).
async fn history_surface_story(
    dm: &Datamancer,
    fail: &std::sync::atomic::AtomicBool,
    p: PersistenceOptions,
) {
    // Before any fetch: nothing is known about either surface.
    let s = surfaces_of(&dm.snapshot().await.unwrap());
    assert_eq!(s.history, SurfaceOutcome::Unknown);
    assert_eq!(s.live, SurfaceOutcome::Unknown);

    // A failing fetch: Failing with the error, stamped; live untouched.
    fail.store(true, Ordering::SeqCst);
    run_history(dm, p, 0).await;
    let snap = dm.snapshot().await.unwrap();
    let s = surfaces_of(&snap);
    let SurfaceOutcome::Failing {
        at: failed_at,
        error,
        ..
    } = &s.history
    else {
        panic!("{s:?}");
    };
    assert_eq!(error, "HTTP 401 from the history endpoint");
    assert!(
        *failed_at <= snap.captured_at,
        "stamped before the snapshot"
    );
    assert_eq!(s.live, SurfaceOutcome::Unknown, "live has no evidence");
    // The provider-wide detail and its notice carry it too (message only, no
    // provider prefix).
    assert_eq!(
        provider_snap(&snap, "fake").last_error.as_deref(),
        Some("HTTP 401 from the history endpoint")
    );
    let notices = &provider_snap(&snap, "fake").notices;
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert_eq!(notices[0].text, "HTTP 401 from the history endpoint");
    assert!(notices[0].at >= *failed_at && notices[0].at <= snap.captured_at);
    assert_eq!(provider_snap(&snap, "fake").surfaces, s);
    let failed_at = *failed_at;

    // The next success clears the error; a fresh range so the cached path
    // fetches again rather than replaying.
    fail.store(false, Ordering::SeqCst);
    run_history(dm, p, 10_000).await;
    let snap = dm.snapshot().await.unwrap();
    let s = surfaces_of(&snap);
    assert!(
        matches!(s.history, SurfaceOutcome::Ok { at, .. } if at >= failed_at),
        "{s:?}"
    );
    assert_eq!(s.live, SurfaceOutcome::Unknown);
    // The detail clears with the success; the notice keeps the past error.
    assert_eq!(provider_snap(&snap, "fake").last_error, None);
    assert_eq!(provider_snap(&snap, "fake").notices.len(), 1);
}

#[tokio::test]
async fn history_surface_records_each_fetch_outcome_uncached() {
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(FlakyHistoryProvider { fail: fail.clone() }))
        .build()
        .unwrap();
    history_surface_story(&dm, &fail, PersistenceOptions::none()).await;
}

#[tokio::test]
async fn history_surface_records_each_fetch_outcome_through_the_cache() {
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(FlakyHistoryProvider { fail: fail.clone() }))
        .historical_cache_arc(cache)
        .build()
        .unwrap();
    history_surface_story(&dm, &fail, PersistenceOptions::cached()).await;
}

#[tokio::test]
async fn live_surface_follows_the_connect_evidence() {
    let (provider, ctrl) = LiveProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();

    // The accepted subscribe: live Ok, history Unknown.
    ctrl.push_data("AAPL", trade("AAPL", 1, 1)).await;
    drain_until_marker(&mut stream, 1).await;
    let s = surfaces_of(&dm.snapshot().await.unwrap());
    assert!(
        matches!(s.live, SurfaceOutcome::Ok { at, .. } if at.0 > 0),
        "{s:?}"
    );
    assert_eq!(s.history, SurfaceOutcome::Unknown);
    // Controls received from here on are newer than the subscribe.
    let base = wall_now();

    // A fault disconnect: Failing with the reason, stamped at receipt.
    ctrl.push("AAPL", disconnected()).await;
    ctrl.push_data("AAPL", trade("AAPL", 2, 2)).await;
    drain_until_marker(&mut stream, 2).await;
    let dropped = surfaces_of(&dm.snapshot().await.unwrap()).live;
    assert!(
        matches!(&dropped, SurfaceOutcome::Failing { at, error, .. } if *at >= base && error == "drop"),
        "{dropped:?}"
    );

    // A venue error is detail, not live-surface evidence.
    ctrl.push(
        "AAPL",
        ProviderEvent::Error {
            message: "boom".to_string(),
        },
    )
    .await;
    ctrl.push_data("AAPL", trade("AAPL", 3, 3)).await;
    drain_until_marker(&mut stream, 3).await;
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(surfaces_of(&snap).live, dropped);
    assert_eq!(
        provider_snap(&snap, "fake").last_error.as_deref(),
        Some("boom")
    );

    // The reconnect clears it.
    let before_reconnect = wall_now();
    ctrl.push("AAPL", connected()).await;
    ctrl.push_data("AAPL", trade("AAPL", 4, 4)).await;
    drain_until_marker(&mut stream, 4).await;
    let s = surfaces_of(&dm.snapshot().await.unwrap());
    assert!(
        matches!(s.live, SurfaceOutcome::Ok { at, .. } if at >= before_reconnect),
        "{s:?}"
    );
    assert_eq!(s.history, SurfaceOutcome::Unknown);
}

/// Sends no connect controls and refuses a subscribe to `BAD`.
struct PickyLiveProvider;

struct PickyLive;

#[async_trait]
impl LiveHandle for PickyLive {
    async fn subscribe(
        self: Box<Self>,
        instrument: Instrument,
        _kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        if instrument.symbol() == "BAD" {
            return Err(SubscribeError::Provider {
                message: "symbol rejected".to_string(),
            });
        }
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for PickyLive {
    async fn close(self: Box<Self>) -> CloseOutcome {
        CloseOutcome::Released
    }
}

#[async_trait]
impl Provider for PickyLiveProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("fake")
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        _sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(PickyLive))
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn a_rejected_subscribe_fails_the_live_surface_until_a_good_one_clears_it() {
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(PickyLiveProvider))
        .build()
        .unwrap();
    let open = |symbol| {
        dm.session(
            inst(symbol),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
    };

    assert!(open("BAD").await.is_err());
    let s = surfaces_of(&dm.snapshot().await.unwrap());
    assert!(
        matches!(&s.live, SurfaceOutcome::Failing { error, .. } if error.contains("symbol rejected")),
        "{s:?}"
    );

    let _good = open("AAPL").await.unwrap();
    let s = surfaces_of(&dm.snapshot().await.unwrap());
    assert!(matches!(s.live, SurfaceOutcome::Ok { .. }), "{s:?}");
}

// --- a queued rejection read after a newer provisioning ---

/// [`LiveProvider`], reporting its key's standing as the test sets it.
struct ProvisionedLive {
    live: Arc<LiveProvider>,
    standing: Standing,
}

#[async_trait]
impl Provider for ProvisionedLive {
    fn id(&self) -> ProviderId {
        self.live.id()
    }
    fn supports(&self, instrument: &Instrument, kind: EventKind, surface: Surface) -> bool {
        self.live.supports(instrument, kind, surface)
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        self.live.start_live(sink).await
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        self.live.fetch_history(request, sink).await
    }
    fn credential_standing(&self) -> CredentialStanding {
        *self.standing.lock().unwrap()
    }
}

/// The hub sends key A's rejection to a session whose queue it waits in;
/// key B is then provisioned (the hub reports it accepted as it reads
/// the rotated key, before its connect). The session reads the rejection
/// only after that and its consumer then leaves.
/// The provider reports key B accepted, so it must not read
/// Unauthenticated, whenever the session read key A's rejection.
#[tokio::test]
async fn a_queued_rejection_read_after_a_provisioning_does_not_stand() {
    let (inner, ctrl) = LiveProvider::new("fake");
    let key_standing = standing(CredentialStanding::Accepted);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(ProvisionedLive {
            live: inner,
            standing: key_standing.clone(),
        }))
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    ctrl.push_data("AAPL", trade("AAPL", 1, 1)).await;
    drain_until_marker(&mut stream, 1).await;

    let sink = ctrl.shared.lock().await.sinks.get("AAPL").cloned().unwrap();
    // No await between: the session cannot read before the provisioning.
    // The hub rejects key A before its routes hear the rejection.
    set(&key_standing, CredentialStanding::Rejected);
    sink.try_send(disconnected_with(
        DisconnectCause::Unauthenticated,
        "key A rejected",
    ))
    .unwrap();
    // Key B provisioned.
    set(&key_standing, CredentialStanding::Accepted);
    sink.try_send(ProviderEvent::Data(trade("AAPL", 2, 2)))
        .unwrap();
    drop(sink);
    drain_until_marker(&mut stream, 2).await;

    drop(stream);
    session.close().await.unwrap();
    let snap = snapshot_until(&dm, "AAPL left the registry", |s| {
        s.authoritative_sessions.is_empty()
    })
    .await;
    let p = provider_snap(&snap, "fake");
    assert_eq!(p.active_subscriptions, 0);
    let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
    assert_ne!(
        view.providers[0].state,
        ProviderState::Unauthenticated,
        "key A's rejection, sent before key B was provisioned, stands again: {p:?}"
    );
}
