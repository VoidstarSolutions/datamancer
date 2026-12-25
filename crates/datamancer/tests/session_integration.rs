//! End-to-end Session tests using a fake provider. Exercises historical and
//! live scopes against the new per-(instrument, kind) Session surface.

#![cfg(feature = "storage-turso")]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::storage::{TursoTapLog, TursoTapLogConfig};
use datamancer::{
    BarInterval, CloseOutcome, Control, ControlKind, Datamancer, DisconnectCause, DownCause,
    EventKind, Instrument, LiveHandle, LiveScope, LiveSubscription, MarketDataState, MarketEvent,
    PersistenceOptions, Price, Provider, ProviderBar, ProviderData, ProviderEvent, ProviderId,
    ProviderQuote, ProviderTrade, ReplayRequest, Result, Scope, Seq, StartError, SubscribeError,
    Subscribed, SubscriptionRef, SubscriptionState, TapLog, Timestamp,
};
use datamancer_core::HistoryRequest;
use futures::StreamExt;
use tokio::sync::{Mutex, mpsc};

// ---------------------------------------------------------------------------
// Fake provider
// ---------------------------------------------------------------------------

#[derive(Default)]
struct FakeProviderState {
    sink: Option<mpsc::Sender<ProviderEvent>>,
    history: Vec<ProviderData>,
    /// When set, `fetch_history` returns this as a `Provider` error after
    /// sending whatever `history` is queued — models a provider that fails the
    /// fetch (missing credentials, auth rejection, mid-stream transport fault).
    history_error: Option<String>,
    /// Value returned by `latest`; `None` models a provider with no snapshot.
    latest: Option<ProviderData>,
    /// Count of `latest` calls, so tests can assert it is never called under backfill.
    latest_calls: usize,
    /// When set, `latest` awaits this before returning — lets a test force a
    /// live data event to win the race.
    latest_gate: Option<Arc<tokio::sync::Notify>>,
}

struct FakeProvider {
    id: ProviderId,
    state: Arc<Mutex<FakeProviderState>>,
    closed: Arc<AtomicBool>,
}

impl FakeProvider {
    fn new(id: &'static str) -> (Arc<Self>, FakeController) {
        let state = Arc::new(Mutex::new(FakeProviderState::default()));
        let closed = Arc::new(AtomicBool::new(false));
        let provider = Arc::new(Self {
            id: ProviderId::from_static(id),
            state: state.clone(),
            closed: closed.clone(),
        });
        let controller = FakeController {
            state: state.clone(),
            closed,
        };
        (provider, controller)
    }
}

struct FakeController {
    state: Arc<Mutex<FakeProviderState>>,
    #[allow(dead_code)]
    closed: Arc<AtomicBool>,
}

impl FakeController {
    async fn push_live(&self, ev: ProviderEvent) {
        let guard = self.state.lock().await;
        if let Some(sink) = guard.sink.as_ref() {
            let _ = sink.send(ev).await;
        }
    }

    async fn push_data(&self, data: ProviderData) {
        self.push_live(ProviderEvent::Data(data)).await;
    }

    async fn set_history(&self, events: Vec<ProviderData>) {
        self.state.lock().await.history = events;
    }

    async fn set_history_error(&self, message: &str) {
        self.state.lock().await.history_error = Some(message.to_string());
    }

    async fn set_latest(&self, ev: ProviderData) {
        self.state.lock().await.latest = Some(ev);
    }

    async fn set_latest_gate(&self, gate: Arc<tokio::sync::Notify>) {
        self.state.lock().await.latest_gate = Some(gate);
    }

    async fn latest_calls(&self) -> usize {
        self.state.lock().await.latest_calls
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
        let mut guard = self.state.lock().await;
        guard.sink = Some(sink);
        Ok(Box::new(FakeLiveHandle {
            state: self.state.clone(),
            closed: self.closed.clone(),
        }))
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        let (history, history_error) = {
            let guard = self.state.lock().await;
            (guard.history.clone(), guard.history_error.clone())
        };
        for ev in history {
            if sink.send(ev).await.is_err() {
                break;
            }
        }
        if let Some(message) = history_error {
            return Err(datamancer::Error::Provider {
                provider: self.id.clone(),
                message,
            });
        }
        Ok(())
    }
    async fn latest(
        &self,
        _instrument: &Instrument,
        _kind: EventKind,
    ) -> Result<Option<ProviderData>> {
        let (ev, gate) = {
            let mut guard = self.state.lock().await;
            guard.latest_calls += 1;
            (guard.latest.clone(), guard.latest_gate.clone())
        };
        if let Some(gate) = gate {
            gate.notified().await;
        }
        Ok(ev)
    }
}

struct FakeLiveHandle {
    state: Arc<Mutex<FakeProviderState>>,
    closed: Arc<AtomicBool>,
}

#[async_trait]
impl LiveHandle for FakeLiveHandle {
    async fn subscribe(
        self: Box<Self>,
        _instrument: Instrument,
        _kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for FakeLiveHandle {
    async fn close(self: Box<Self>) -> CloseOutcome {
        self.closed.store(true, Ordering::SeqCst);
        let mut guard = self.state.lock().await;
        guard.sink = None;
        CloseOutcome::Released
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Construct an `Instrument` matching the `FakeProvider("fake")` used
/// throughout this suite. Tests can name a symbol without re-spelling the
/// full qualifying tuple at every callsite.
fn inst(symbol: &str) -> Instrument {
    Instrument::new(ProviderId::from_static("fake"), symbol).unwrap()
}

fn trade(symbol: &str, ts: i64, price: f64) -> ProviderData {
    trade_rx(symbol, ts, ts, price)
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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[test]
fn the_builder_refuses_two_providers_with_one_id() {
    let (first, _first_ctrl) = FakeProvider::new("fake");
    let (second, _second_ctrl) = FakeProvider::new("fake");
    let Err(err) = Datamancer::builder()
        .provider_arc(first)
        .provider_arc(second)
        .build()
    else {
        panic!("two providers sharing an id must be refused");
    };
    assert!(
        matches!(&err, datamancer::Error::Config(why) if why.contains("duplicate provider id: fake")),
        "{err}"
    );
}

#[tokio::test]
async fn live_session_assigns_monotonic_seq_and_passes_events_through() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut events = session.take_events().await.unwrap();

    ctrl.push_data(trade("AAPL", 100, 1.0)).await;
    ctrl.push_data(trade("AAPL", 200, 2.0)).await;
    ctrl.push_data(trade("AAPL", 300, 3.0)).await;

    let mut got = Vec::new();
    for _ in 0..5 {
        let ev = tokio::time::timeout(Duration::from_secs(2), events.next())
            .await
            .unwrap()
            .unwrap();
        got.push(ev);
    }
    // The opening state, the state the first print brought up, then the
    // prints, numbered from 0: the states take no seq.
    let seqs: Vec<(Option<u64>, &str)> = got
        .iter()
        .map(|e| match e {
            MarketEvent::Trade(t) => (Some(t.seq.0), "trade"),
            MarketEvent::Control(Control {
                kind:
                    ControlKind::Stream {
                        state: SubscriptionState::Pending,
                        ..
                    },
                ..
            }) => (None, "pending"),
            MarketEvent::Control(Control {
                kind:
                    ControlKind::Stream {
                        state: SubscriptionState::Up { .. },
                        ..
                    },
                ..
            }) => (None, "up"),
            other => panic!("unexpected event {other:?}"),
        })
        .collect();
    assert_eq!(
        seqs,
        vec![
            (None, "pending"),
            (None, "up"),
            (Some(0), "trade"),
            (Some(1), "trade"),
            (Some(2), "trade")
        ]
    );
    let _ = session.close().await;
}

/// Data a provider sends on a live sink that is not the subscription's own,
/// another instrument's trade or the instrument's quote on a trade
/// subscription, is dropped at intake: it neither reaches the stream nor
/// takes a `seq` slot, and the subscription's own data still flows.
#[tokio::test]
async fn a_live_session_drops_data_that_is_not_its_subscriptions() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut events = session.take_events().await.unwrap();

    ctrl.push_data(trade("AAPL", 100, 1.0)).await;
    ctrl.push_data(trade("MSFT", 150, 9.0)).await;
    ctrl.push_data(ProviderData::Quote(ProviderQuote {
        instrument: inst("AAPL"),
        source_ts: Timestamp(175),
        rx_ts: Timestamp(175),
        bid: Price::from_f64_round(1.0),
        bid_size: datamancer::Quantity::from_units(1),
        ask: Price::from_f64_round(1.1),
        ask_size: datamancer::Quantity::from_units(1),
    }))
    .await;
    ctrl.push_data(trade("AAPL", 200, 2.0)).await;

    let mut got = Vec::new();
    while got.len() < 2 {
        let ev = tokio::time::timeout(Duration::from_secs(2), events.next())
            .await
            .unwrap()
            .unwrap();
        if !matches!(
            ev,
            MarketEvent::Control(Control {
                kind: ControlKind::Stream { .. },
                ..
            })
        ) {
            got.push(ev);
        }
    }
    let trades: Vec<(String, i64, u64)> = got
        .iter()
        .map(|e| match e {
            MarketEvent::Trade(t) => (t.instrument.symbol().to_string(), t.source_ts.0, t.seq.0),
            other => panic!("expected only the subscription's trades, got {other:?}"),
        })
        .collect();
    // The subscription's states take no slot: its data starts at 0.
    assert_eq!(
        trades,
        vec![("AAPL".to_string(), 100, 0), ("AAPL".to_string(), 200, 1)]
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(100), events.next())
            .await
            .is_err(),
        "nothing else reaches the stream"
    );
    let _ = session.close().await;
}

#[tokio::test]
async fn historical_session_streams_provider_fetch_in_order() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_history(vec![
        bar("AAPL", 100, 10.0),
        bar("AAPL", 200, 11.0),
        bar("AAPL", 300, 12.0),
    ])
    .await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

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

    let mut stream = session.take_events().await.unwrap();
    let mut bars = Vec::new();
    for _ in 0..3 {
        let ev = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .unwrap()
            .unwrap();
        match ev {
            MarketEvent::Bar(b) => bars.push(b),
            other => panic!("expected Bar, got {other:?}"),
        }
    }
    assert_eq!(bars[0].source_ts.0, 100);
    assert_eq!(bars[1].source_ts.0, 200);
    assert_eq!(bars[2].source_ts.0, 300);
    // seq is monotonic per (instrument, kind) pair.
    assert_eq!(bars[0].seq.0, 0);
    assert_eq!(bars[1].seq.0, 1);
    assert_eq!(bars[2].seq.0, 2);
}

#[tokio::test]
async fn a_failed_history_fetch_is_a_gap_in_band_and_a_notice_of_its_provider() {
    // A provider whose `fetch_history` returns `Err` (e.g. missing
    // credentials) must not end the stream silently: the stream carries a
    // `Gap` over what the fetch did not confirm, and the error is the
    // provider's notice and history surface, never a control. The non-cached
    // historical path spawns the fetch detached, so this is the seam that
    // would otherwise drop the error.
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_history_error("REST client not initialized (credentials missing?)")
        .await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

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

    let mut stream = session.take_events().await.unwrap();
    let mut controls = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(2), stream.next()).await {
        if let MarketEvent::Control(c) = ev {
            controls.push(c.kind);
        }
    }

    let message = "REST client not initialized (credentials missing?)";
    assert!(
        controls
            .iter()
            .any(|kind| matches!(kind, ControlKind::Gap { span: Some(_), .. })),
        "expected a Gap over the range; got {controls:?}"
    );
    assert!(
        controls.iter().all(|kind| matches!(
            kind,
            ControlKind::Gap { .. } | ControlKind::Stream { .. } | ControlKind::SessionClosing
        )),
        "{controls:?}"
    );
    let snap = dm.snapshot().await.unwrap();
    let p = snap
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "fake")
        .unwrap();
    assert_eq!(
        p.notices
            .iter()
            .map(|n| n.text.as_str())
            .collect::<Vec<_>>(),
        [message]
    );
    assert_eq!(p.last_error.as_deref(), Some(message));
    assert!(
        matches!(&p.surfaces.history, datamancer::SurfaceOutcome::Failing { error, .. } if error == message),
        "{:?}",
        p.surfaces
    );
}

/// A history session's bars, and its controls in order as marks: `G(from,
/// to)` for a `Gap` of known span, `G(?)` for one of unknown span.
async fn history_marks(
    dm: &Datamancer,
    persistence: PersistenceOptions,
) -> (Vec<i64>, Vec<String>) {
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            persistence,
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    let mut bars = Vec::new();
    let mut marks = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(2), stream.next()).await {
        match ev {
            MarketEvent::Bar(b) => bars.push(b.source_ts.0),
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Gap {
                    span: Some(span), ..
                } => marks.push(format!(
                    "G({}, {})",
                    span.from_source_ts.0, span.to_source_ts.0
                )),
                ControlKind::Gap { span: None, .. } => marks.push("G(?)".to_string()),
                ControlKind::SessionClosing => break,
                ControlKind::Stream { .. } => {}
            },
            _ => {}
        }
    }
    (bars, marks)
}

/// A failed fetch with no cache is a `Gap` over what it did not confirm; its
/// error is the provider's notice, not in the stream.
#[tokio::test]
async fn a_failed_uncached_fetch_sends_a_gap_over_what_it_did_not_confirm() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_history(vec![bar("AAPL", 100, 1.0), bar("AAPL", 200, 2.0)])
        .await;
    ctrl.set_history_error("HTTP 500").await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let (bars, marks) = history_marks(&dm, PersistenceOptions::none()).await;

    assert_eq!(bars, [100, 200]);
    assert_eq!(marks, ["G(200, 1000)"]);
}

/// A failed fetch whose data reached the end of its range sends a `Gap` of
/// no span: it may have cut the last instant short, and no stretch is known
/// to be missing.
#[tokio::test]
async fn a_failed_fetch_that_reached_its_end_sends_a_gap_with_no_span() {
    for persistence in [PersistenceOptions::none(), PersistenceOptions::cached()] {
        let (provider, ctrl) = FakeProvider::new("fake");
        ctrl.set_history(vec![bar("AAPL", 100, 1.0), bar("AAPL", 1000, 2.0)])
            .await;
        ctrl.set_history_error("HTTP 500").await;
        let cache = Arc::new(
            datamancer::storage::TursoCache::open(datamancer::storage::TursoCacheConfig::Memory)
                .await
                .unwrap(),
        );
        let dm = Datamancer::builder()
            .provider_arc(provider)
            .historical_cache_arc(cache)
            .build()
            .unwrap();

        let (bars, marks) = history_marks(&dm, persistence).await;

        assert_eq!(bars, [100, 1000], "{persistence:?}");
        assert_eq!(marks, ["G(?)"], "{persistence:?}");
    }
}

#[tokio::test]
async fn persist_true_without_persistence_layer_errors() {
    let (provider, _ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    match dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::cached(),
        )
        .await
    {
        Err(datamancer::Error::PersistenceRequired) => {}
        Err(other) => panic!("expected PersistenceRequired, got {other:?}"),
        Ok(_) => panic!("expected PersistenceRequired, got Ok"),
    }
}

#[tokio::test]
async fn second_live_open_shares_authoritative_session() {
    // Phase 2: a second live open for the same pair no longer conflicts — it
    // shares the one authoritative session. Both referrers observe the same
    // events with identical (seq, source_ts), carrying the Phase-1 source-stamp
    // guarantee through the share.
    let (provider, ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let first = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let second = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();

    let mut sa = first.take_events().await.unwrap();
    let mut sb = second.take_events().await.unwrap();

    ctrl.push_data(trade("AAPL", 100, 1.0)).await;
    ctrl.push_data(trade("AAPL", 200, 2.0)).await;

    for stream in [&mut sa, &mut sb] {
        let mut got = Vec::new();
        while got.len() < 2 {
            let ev = tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await
                .unwrap()
                .unwrap();
            if let MarketEvent::Trade(t) = ev {
                got.push((t.source_ts.0, t.seq.0));
            }
        }
        // Identical (seq, source_ts) across both shared referrers; the
        // states take no seq.
        assert_eq!(got, vec![(100, 0), (200, 1)]);
    }
    let _ = first.close().await;
    let _ = second.close().await;
}

#[tokio::test]
async fn a_live_pair_reopens_after_the_first_session_is_dropped() {
    let (provider, _ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let first = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    drop(first);

    // After drop the registry slot is free and a new Live session opens.
    let _second = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn a_live_pair_reopens_after_the_first_session_is_closed() {
    let (provider, _ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let first = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    first.close().await.unwrap();

    let _second = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn historical_sessions_for_same_pair_are_concurrent() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_history(vec![bar("AAPL", 100, 10.0), bar("AAPL", 200, 11.0)])
        .await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    // Two concurrent Historical sessions for the same pair both succeed and
    // each independently receive the full fake history.
    let a = dm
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
    let b = dm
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

    let mut sa = a.take_events().await.unwrap();
    let mut sb = b.take_events().await.unwrap();
    for stream in [&mut sa, &mut sb] {
        let mut tss = Vec::new();
        for _ in 0..2 {
            let ev = tokio::time::timeout(Duration::from_secs(2), stream.next())
                .await
                .unwrap()
                .unwrap();
            match ev {
                MarketEvent::Bar(b) => tss.push(b.source_ts.0),
                other => panic!("expected Bar, got {other:?}"),
            }
        }
        assert_eq!(tss, vec![100, 200]);
    }
}

#[tokio::test]
async fn historical_and_live_sessions_for_same_pair_coexist() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_history(vec![bar("AAPL", 100, 10.0)]).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    // Historical and Live for the same pair share no registry slot — different
    // EventKind for one (Bar vs Trade) and even same-kind would be allowed
    // since Historical doesn't participate in the registry.
    let _hist = dm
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
    let _live = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    drop(ctrl);
}

#[tokio::test]
async fn live_stream_retake_resumes_with_contiguous_seq() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();

    // First take: receive two events (guarantees the controller processed them).
    let mut first = session.take_events().await.unwrap();
    ctrl.push_data(trade("AAPL", 100, 1.0)).await;
    ctrl.push_data(trade("AAPL", 200, 2.0)).await;
    let mut seqs = Vec::new();
    while seqs.len() < 2 {
        let ev = tokio::time::timeout(Duration::from_secs(2), first.next())
            .await
            .unwrap()
            .unwrap();
        if let MarketEvent::Trade(t) = ev {
            seqs.push((t.source_ts.0, t.seq.0));
        }
    }
    drop(first);

    // Events arriving while detached are buffered (or delivered on re-attach
    // if the take command wins the race — either way order and seq hold).
    ctrl.push_data(trade("AAPL", 300, 3.0)).await;
    ctrl.push_data(trade("AAPL", 400, 4.0)).await;

    // The first stream may have left something unread, how much is not
    // known: the second opens with a `Gap` of unknown span, then the state
    // the first was sent last.
    let mut second = session.take_events().await.unwrap();
    let opened = tokio::time::timeout(Duration::from_secs(2), second.next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            &opened,
            MarketEvent::Control(Control {
                kind: ControlKind::Gap { span: None, .. },
                ..
            })
        ),
        "{opened:?}"
    );
    let state = tokio::time::timeout(Duration::from_secs(2), second.next())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(
            &state,
            MarketEvent::Control(Control {
                kind: ControlKind::Stream { .. },
                ..
            })
        ),
        "{state:?}"
    );
    for _ in 0..2 {
        let ev = tokio::time::timeout(Duration::from_secs(2), second.next())
            .await
            .unwrap()
            .unwrap();
        match ev {
            MarketEvent::Trade(t) => seqs.push((t.source_ts.0, t.seq.0)),
            other => panic!("expected Trade (no loss of its own), got {other:?}"),
        }
    }
    // Arrival order preserved, seq contiguous across the re-take (the states
    // take none).
    assert_eq!(seqs, vec![(100, 0), (200, 1), (300, 2), (400, 3)]);
    let _ = session.close().await;
}

#[tokio::test]
async fn historical_session_with_no_consumer_terminates() {
    // Regression for the run_historical hang: if the consumer never calls
    // take_events, the controller used to wait on events_tx.closed() forever
    // because the receiver is still parked in events_holder. After the fix,
    // close() returns promptly even though the stream was never taken.
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_history(vec![bar("AAPL", 100, 10.0), bar("AAPL", 200, 11.0)])
        .await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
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
    // Don't call take_events. Closing should return promptly.
    tokio::time::timeout(Duration::from_secs(2), session.close())
        .await
        .expect("close should return promptly when stream was never taken")
        .unwrap();
}

#[tokio::test]
async fn take_events_twice_concurrently_errors() {
    let (provider, _ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let _stream = session.take_events().await.unwrap();
    match session.take_events().await {
        Err(datamancer::Error::EventsAlreadyTaken) => {}
        Err(other) => panic!("expected EventsAlreadyTaken, got {other:?}"),
        Ok(_) => panic!("expected EventsAlreadyTaken, got Ok"),
    }
}

// ---------------------------------------------------------------------------
// Tap-log helpers
// ---------------------------------------------------------------------------

async fn drain_n(stream: &mut datamancer::EventStream, n: usize) -> usize {
    let mut data = 0usize;
    while data < n {
        // Bound each poll like the rest of the suite, so a missing tee/forward
        // surfaces as a clean failure rather than hanging CI.
        let next = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("drain_n timed out waiting for events");
        match next {
            Some(MarketEvent::Trade(_) | MarketEvent::Quote(_) | MarketEvent::Bar(_)) => {
                data += 1;
            }
            Some(_) => {}
            None => break,
        }
    }
    data
}

fn live_trade(symbol: &str, source_ts: i64) -> ProviderData {
    trade(symbol, source_ts, 10.0)
}

// ---------------------------------------------------------------------------
// Tap-log tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn live_session_tees_data_events_to_tap_log() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let log = std::sync::Arc::new(TursoTapLog::open(TursoTapLogConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .tap_log_arc(log.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none().with_tap_log(true),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");

    ctrl.push_data(live_trade("AAPL", 100)).await;
    ctrl.push_data(live_trade("AAPL", 200)).await;
    // Consuming from the stream implies forward() ran; forward() appends to the
    // tap log before sending downstream, so a flush now captures both.
    assert_eq!(drain_n(&mut stream, 2).await, 2);
    log.flush().await.unwrap();

    let source = log.as_replay_source();
    let mut replay = source
        .open(ReplayRequest {
            instruments: vec![inst("AAPL")],
            kinds: vec![EventKind::Trade],
            from: Timestamp(i64::MIN),
            to: Timestamp(i64::MAX),
        })
        .await
        .unwrap();
    let mut tss = Vec::new();
    while let Some(ev) = replay.next().await {
        if let MarketEvent::Trade(t) = ev {
            tss.push(t.source_ts.0);
        }
    }
    assert_eq!(tss, vec![100, 200]);
}

#[tokio::test]
async fn tap_log_disabled_captures_nothing() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let log = std::sync::Arc::new(TursoTapLog::open(TursoTapLogConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .tap_log_arc(log.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(), // write_tap_log off
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");
    ctrl.push_data(live_trade("AAPL", 100)).await;
    assert_eq!(drain_n(&mut stream, 1).await, 1);
    log.flush().await.unwrap();

    let source = log.as_replay_source();
    let mut replay = source
        .open(ReplayRequest {
            instruments: vec![inst("AAPL")],
            kinds: vec![EventKind::Trade],
            from: Timestamp(i64::MIN),
            to: Timestamp(i64::MAX),
        })
        .await
        .unwrap();
    assert!(replay.next().await.is_none(), "nothing should be captured");
}

#[tokio::test]
async fn historical_take_events_stays_single_shot() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_history(vec![bar("AAPL", 100, 10.0)]).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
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
    let stream = session.take_events().await.unwrap();
    drop(stream);
    match session.take_events().await {
        Err(datamancer::Error::EventsAlreadyTaken) => {}
        Err(other) => panic!("expected EventsAlreadyTaken, got {other:?}"),
        Ok(_) => panic!("expected EventsAlreadyTaken, got Ok"),
    }
}

#[tokio::test]
async fn dropping_the_session_ends_a_held_stream() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.unwrap();
    ctrl.push_data(trade("AAPL", 100, 1.0)).await;
    let ev = tokio::time::timeout(Duration::from_secs(2), next_data(&mut stream))
        .await
        .unwrap();
    assert!(matches!(ev, MarketEvent::Trade(_)));

    // The Session handle is the lifecycle anchor: dropping it tears the
    // session down even though the stream is still held.
    drop(session);
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("controller should close the stream after Session drop");
        match ev {
            Some(MarketEvent::Control(c)) if c.kind == ControlKind::SessionClosing => {}
            Some(_) => {}
            None => break,
        }
    }
}

#[tokio::test]
async fn write_tap_log_without_a_log_is_rejected() {
    let (provider, _ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    match dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none().with_tap_log(true),
        )
        .await
    {
        Err(datamancer::Error::PersistenceRequired) => {}
        Err(other) => panic!("expected PersistenceRequired, got {other:?}"),
        Ok(_) => panic!("expected PersistenceRequired, got Ok"),
    }
}

// ---------------------------------------------------------------------------
// Live latest-value seed tests
// ---------------------------------------------------------------------------

fn trade_price(ev: &MarketEvent) -> f64 {
    match ev {
        MarketEvent::Trade(t) => t.price.to_f64(),
        other => panic!("expected Trade, got {other:?}"),
    }
}

#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn seed_wins_when_no_live_data_yet() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");

    // No live data pushed yet: the seed is the first data event, stamped
    // seq 0; it does not bring the subscription up.
    let first = next_data(&mut stream).await;
    assert_eq!(trade_price(&first), 999.0);
    assert_eq!(first.seq(), Some(Seq(0)));

    // Live ticks follow, stamped after the seed.
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let second = next_data(&mut stream).await;
    assert_eq!(trade_price(&second), 10.0);
    assert_eq!(second.seq(), Some(Seq(1)));
}

/// Decision 4: a connectivity `Control` does **not** cancel the seed — only a
/// delivered data event does. Gate the seed so the connect control is forwarded
/// first, then release it and assert it still lands (after the control, with
/// monotonic `seq`).
#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn connect_control_does_not_cancel_seed() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await;
    ctrl.set_latest_gate(gate.clone()).await; // hold the seed until the control is through
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");

    // The opening state, then the acknowledgement's, are forwarded, with no
    // seq. They are not data events, so they must not trip the seed's
    // discard gate.
    let first = stream.next().await.expect("opening state");
    assert!(
        is_pending(&first),
        "expected the pending state first, got {first:?}"
    );
    assert_eq!(first.seq(), None);
    ctrl.push_live(ProviderEvent::Subscription { active: true })
        .await;
    let up = stream.next().await.expect("acknowledged state");
    assert!(
        matches!(
            up,
            MarketEvent::Control(Control {
                kind: ControlKind::Stream {
                    state: SubscriptionState::Up { .. },
                    ..
                },
                ..
            })
        ),
        "expected the up state, got {up:?}"
    );
    assert_eq!(up.seq(), None);

    // Release the seed: it must still be delivered, the first data at seq 0.
    gate.notify_one();
    let second = stream.next().await.expect("seed event");
    assert_eq!(trade_price(&second), 999.0);
    assert_eq!(second.seq(), Some(Seq(0)));

    // A following live tick lands after the seed.
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let third = stream.next().await.expect("live event");
    assert_eq!(trade_price(&third), 10.0);
    assert_eq!(third.seq(), Some(Seq(1)));
}

#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn seed_discarded_when_live_data_wins() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await; // distinctive price
    ctrl.set_latest_gate(gate.clone()).await; // latest() blocks until released
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");

    // A live trade arrives and is delivered while latest() is still gated,
    // the first data at seq 0.
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let first = next_data(&mut stream).await;
    assert_eq!(trade_price(&first), 10.0);
    assert_eq!(first.seq(), Some(Seq(0)));

    // Release the seed: data was already delivered, so it must be discarded
    // (consuming no seq). A following live trade proves the seed never appears.
    gate.notify_one();
    ctrl.push_data(trade("AAPL", 200, 11.0)).await;
    let second = stream.next().await.expect("live event");
    assert_eq!(trade_price(&second), 11.0);
    assert_eq!(second.seq(), Some(Seq(1)));
}

#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn no_seed_when_latest_returns_none() {
    let (provider, ctrl) = FakeProvider::new("fake");
    // latest not set -> returns None.
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");

    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let first = next_data(&mut stream).await;
    assert_eq!(trade_price(&first), 10.0);
    // No seed consumed a slot.
    assert_eq!(first.seq(), Some(Seq(0)));
}

const UNSEEDED: LiveScope = LiveScope::unseeded();

/// The next data event, skipping controls.
async fn next_data(stream: &mut datamancer::EventStream) -> MarketEvent {
    loop {
        match stream.next().await.expect("event") {
            MarketEvent::Control(_) => {}
            data => break data,
        }
    }
}

#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn unseeded_session_delivers_nothing_before_the_first_live_print() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::Live(UNSEEDED),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(session.scope(), Scope::Live(UNSEEDED));
    let mut stream = session.take_events().await.expect("take events");

    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let first = next_data(&mut stream).await;
    assert_eq!(trade_price(&first), 10.0);
    assert_eq!(first.seq(), Some(Seq(0)));
    assert_eq!(ctrl.latest_calls().await, 0);
}

#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn a_seeding_joiner_takes_an_unseeded_session_as_it_is() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let opener = dm.client_session();
    let created = opener
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            UNSEEDED,
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(created, Subscribed::created(UNSEEDED));
    let joiner = dm.client_session();
    let outcome = joiner
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::default(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(outcome, Subscribed::joined(UNSEEDED));

    let mut stream = joiner.take_events().await.expect("take events");
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let first = next_data(&mut stream).await;
    assert_eq!(trade_price(&first), 10.0, "no seed precedes the live print");
    assert_eq!(first.seq(), Some(Seq(0)));
    assert_eq!(ctrl.latest_calls().await, 0);
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn a_late_unseeded_joiner_on_a_seeding_session_starts_at_the_next_print() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let opener = dm.client_session();
    opener
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::default(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut opener_stream = opener.take_events().await.expect("take events");
    let seed = next_data(&mut opener_stream).await;
    assert_eq!(trade_price(&seed), 999.0);

    let joiner = dm.client_session();
    let outcome = joiner
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            UNSEEDED,
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(outcome, Subscribed::joined(LiveScope::default()));

    let mut stream = joiner.take_events().await.expect("take events");
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let first = next_data(&mut stream).await;
    assert_eq!(trade_price(&first), 10.0);
    // After the seed (0).
    assert_eq!(first.seq(), Some(Seq(1)));
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

/// A seeding session whose `latest` is held by `gate`, opened by a seeded
/// client, and a joiner with `joiner_scope` that joins while the seed is
/// pending. Returns the opener's and joiner's sessions and streams.
async fn join_while_the_seed_is_pending(
    ctrl: &FakeController,
    dm: &Datamancer,
    joiner_scope: LiveScope,
) -> (
    datamancer::ClientSession,
    datamancer::EventStream,
    datamancer::ClientSession,
    datamancer::EventStream,
) {
    let opener = dm.client_session();
    let created = opener
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::default(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(created, Subscribed::created(LiveScope::default()));
    let opener_stream = opener.take_events().await.expect("take events");
    let joiner = dm.client_session();
    let outcome = joiner
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            joiner_scope,
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(
        outcome,
        Subscribed::joined(LiveScope::default()).with_seed_pending()
    );
    let joiner_stream = joiner.take_events().await.expect("take events");
    let _ = ctrl;
    (opener, opener_stream, joiner, joiner_stream)
}

async fn seeding_fake() -> (Datamancer, FakeController, Arc<tokio::sync::Notify>) {
    let (provider, ctrl) = FakeProvider::new("fake");
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await;
    ctrl.set_latest_gate(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    (dm, ctrl, gate)
}

/// A `seed: false` joiner on a seeding session starts after the seed slot:
/// nothing before it, not the seed, and its `seq` contiguous from there.
#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn a_seed_false_joiner_gets_no_seed_and_no_hole() {
    let (dm, ctrl, gate) = seeding_fake().await;
    let (opener, mut opener_stream, joiner, mut stream) =
        join_while_the_seed_is_pending(&ctrl, &dm, UNSEEDED).await;
    assert_eq!(opener_stream.next().await.unwrap().seq(), None);
    gate.notify_one();
    let seed = opener_stream.next().await.expect("seed");
    assert_eq!((trade_price(&seed), seed.seq()), (999.0, Some(Seq(0))));

    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    ctrl.push_data(trade("AAPL", 101, 11.0)).await;
    // The state it joined at, then, after the seed's slot, the state the
    // first print brought up and the prints.
    let control = stream.next().await.expect("control");
    assert!(is_pending(&control), "{control:?}");
    assert_eq!(control.seq(), None);
    let up = stream.next().await.expect("state up");
    assert_eq!(up.seq(), None, "{up:?}");
    let first = stream.next().await.expect("first print");
    assert_eq!((trade_price(&first), first.seq()), (10.0, Some(Seq(1))));
    let second = stream.next().await.expect("second print");
    assert_eq!((trade_price(&second), second.seq()), (11.0, Some(Seq(2))));
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

/// A `seed: false` joiner that joins while the seed is pending is sent the
/// subscription's state, with its original `seq`, without waiting on the
/// seed.
#[tokio::test]
async fn a_seed_false_joiner_is_sent_the_state_it_joined_at() {
    let (dm, ctrl, gate) = seeding_fake().await;
    let (opener, mut opener_stream, joiner, mut stream) =
        join_while_the_seed_is_pending(&ctrl, &dm, UNSEEDED).await;
    assert_eq!(opener_stream.next().await.unwrap().seq(), None);
    let control = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the joiner is sent the state")
        .expect("control");
    assert!(is_pending(&control), "{control:?}");
    assert_eq!(control.seq(), None);
    gate.notify_one();
    assert_eq!(opener_stream.next().await.unwrap().seq(), Some(Seq(0)));
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

fn is_pending(ev: &MarketEvent) -> bool {
    matches!(
        ev,
        MarketEvent::Control(Control {
            kind: ControlKind::Stream {
                state: SubscriptionState::Pending,
                ..
            },
            ..
        })
    )
}

/// A seed that resolves empty settles too: a `seed: false` joiner is passed
/// the next event.
#[tokio::test]
async fn a_seed_false_joiner_gets_the_next_control_when_the_seed_resolves_empty() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_latest_gate(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (opener, mut opener_stream, joiner, mut stream) =
        join_while_the_seed_is_pending(&ctrl, &dm, UNSEEDED).await;
    assert_eq!(opener_stream.next().await.unwrap().seq(), None);
    let joined_at = stream.next().await.expect("the state it joined at");
    assert!(is_pending(&joined_at), "{joined_at:?}");
    gate.notify_one();
    // The empty seed leaves no trace on the stream, so push until one lands.
    let mut received = None;
    for ts in 100..140 {
        ctrl.push_data(trade("AAPL", ts, 10.0)).await;
        if let Ok(ev) = tokio::time::timeout(Duration::from_millis(50), stream.next()).await {
            received = ev;
            break;
        }
    }
    let event = received.expect("an event reaches the joiner once the seed resolves empty");
    assert!(
        matches!(
            event,
            MarketEvent::Trade(_)
                | MarketEvent::Control(Control {
                    kind: ControlKind::Stream { .. },
                    ..
                })
        ),
        "{event:?}"
    );
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

fn subscription_ack() -> ProviderEvent {
    ProviderEvent::Subscription { active: true }
}

/// A `seed: false` joiner that was sent the acknowledged state when it joined
/// is not passed it again when the seed settles.
#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn a_seed_false_joiner_after_the_ack_gets_it_once() {
    let (dm, ctrl, gate) = seeding_fake().await;
    let opener = dm.client_session();
    opener
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::default(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut opener_stream = opener.take_events().await.expect("take events");
    ctrl.push_live(subscription_ack()).await;
    assert_eq!(opener_stream.next().await.unwrap().seq(), None);
    assert_eq!(opener_stream.next().await.unwrap().seq(), None);

    let joiner = dm.client_session();
    joiner
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            UNSEEDED,
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = joiner.take_events().await.expect("take events");
    gate.notify_one();
    assert_eq!(opener_stream.next().await.unwrap().seq(), Some(Seq(0)));
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;

    // A subscription's first event on a stream is its state: the joiner's
    // own `Pending`, then the acknowledged state it joined at.
    let opening = stream.next().await.expect("opening state");
    assert!(is_pending(&opening), "{opening:?}");
    let ack = stream.next().await.expect("acknowledged state");
    assert_eq!(ack.seq(), None, "{ack:?}");
    let print = stream.next().await.expect("print");
    assert_eq!(
        (trade_price(&print), print.seq()),
        (10.0, Some(Seq(1))),
        "{print:?}"
    );
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

/// A `seed: false` joiner that joins before the subscribe ack still sees it,
/// once the seed settles.
#[tokio::test]
async fn a_seed_false_joiner_before_the_ack_sees_it_once_the_seed_settles() {
    let (dm, ctrl, gate) = seeding_fake().await;
    let (opener, mut opener_stream, joiner, mut stream) =
        join_while_the_seed_is_pending(&ctrl, &dm, UNSEEDED).await;
    ctrl.push_live(subscription_ack()).await;
    assert_eq!(opener_stream.next().await.unwrap().seq(), None);
    assert_eq!(opener_stream.next().await.unwrap().seq(), None);
    gate.notify_one();
    let seed = opener_stream.next().await.expect("seed");
    assert_eq!(seed.seq(), Some(Seq(0)));
    let control = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the joiner is sent the state it joined at")
        .expect("control");
    assert!(is_pending(&control), "{control:?}");
    assert_eq!(control.seq(), None);
    let ack = stream.next().await.expect("ack");
    assert!(
        matches!(
            ack,
            MarketEvent::Control(Control {
                kind: ControlKind::Stream {
                    state: SubscriptionState::Up { .. },
                    ..
                },
                ..
            })
        ),
        "{ack:?}"
    );
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn a_seed_true_joiner_still_gets_the_seed() {
    let (dm, ctrl, gate) = seeding_fake().await;
    let (opener, _opener_stream, joiner, mut stream) =
        join_while_the_seed_is_pending(&ctrl, &dm, LiveScope::default()).await;
    assert_eq!(stream.next().await.unwrap().seq(), None);
    gate.notify_one();
    let seed = stream.next().await.expect("seed");
    assert_eq!((trade_price(&seed), seed.seq()), (999.0, Some(Seq(0))));
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let print = next_data(&mut stream).await;
    assert_eq!((trade_price(&print), print.seq()), (10.0, Some(Seq(1))));
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

/// With a `latest` that never answers, the first live print settles the seed:
/// a `seed: false` joiner starts there.
#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn a_seed_false_joiner_starts_at_the_first_print_when_latest_never_resolves() {
    let (dm, ctrl, _gate) = seeding_fake().await;
    let (opener, mut opener_stream, joiner, mut stream) =
        join_while_the_seed_is_pending(&ctrl, &dm, UNSEEDED).await;
    assert_eq!(opener_stream.next().await.unwrap().seq(), None);
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    ctrl.push_data(trade("AAPL", 101, 11.0)).await;
    let control = stream.next().await.expect("the state it joined at");
    assert!(is_pending(&control), "{control:?}");
    assert_eq!(control.seq(), None);
    // The first print settles the seed for a joiner awaiting one that never
    // comes: the state it brought up, then the prints.
    let up = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the first print settles the seed for a joiner awaiting one that never comes")
        .expect("state up");
    assert_eq!(up.seq(), None, "{up:?}");
    let first = stream.next().await.expect("first print");
    assert_eq!((trade_price(&first), first.seq()), (10.0, Some(Seq(0))));
    let second = stream.next().await.expect("second print");
    assert_eq!((trade_price(&second), second.seq()), (11.0, Some(Seq(1))));
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

fn is_gap(ev: &MarketEvent, span: &datamancer::GapSpan) -> bool {
    matches!(
        ev,
        MarketEvent::Control(Control {
            kind: ControlKind::Gap { span: Some(got), .. },
            ..
        }) if got == span
    )
}

/// A `seed: false` joiner that waits on the seed while the provider loses
/// data is told the `Gap` when the seed settles, after the state it joined
/// at.
#[tokio::test]
async fn a_joiner_waiting_on_the_seed_is_told_a_gap_raised_meanwhile() {
    let (dm, ctrl, gate) = seeding_fake().await;
    let (opener, mut opener_stream, joiner, mut stream) =
        join_while_the_seed_is_pending(&ctrl, &dm, UNSEEDED).await;
    assert!(is_pending(&opener_stream.next().await.unwrap()));
    let joined_at = stream.next().await.expect("the state it joined at");
    assert!(is_pending(&joined_at), "{joined_at:?}");

    let span = datamancer::GapSpan::new(Timestamp(10), Timestamp(20));
    ctrl.push_live(ProviderEvent::Gap { span: span.clone() })
        .await;
    let gap = opener_stream.next().await.expect("the opener's gap");
    assert!(is_gap(&gap, &span), "{gap:?}");
    assert!(
        tokio::time::timeout(Duration::from_millis(50), stream.next())
            .await
            .is_err(),
        "the joiner waits on the seed"
    );

    gate.notify_one();
    assert_eq!(opener_stream.next().await.unwrap().seq(), Some(Seq(0)));
    let gap = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the joiner is told the gap at the seed's settle")
        .expect("gap");
    assert!(is_gap(&gap, &span), "{gap:?}");
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

/// A seed whose `latest` never answers settles after the live turn limit, as
/// a failed seed does: a `seed: false` joiner is then passed what follows,
/// controls and live data alike.
#[tokio::test(start_paused = true)]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn a_seed_that_never_answers_settles_after_the_turn_limit() {
    let (dm, ctrl, _gate) = seeding_fake().await;
    let (opener, mut opener_stream, joiner, mut stream) =
        join_while_the_seed_is_pending(&ctrl, &dm, UNSEEDED).await;
    assert!(is_pending(&opener_stream.next().await.unwrap()));
    let joined_at = stream.next().await.expect("the state it joined at");
    assert!(is_pending(&joined_at), "{joined_at:?}");
    ctrl.push_live(subscription_ack()).await;
    let ack = opener_stream.next().await.expect("the opener's ack");
    assert_eq!(ack.seq(), None, "{ack:?}");

    let early = datamancer::LIVE_TURN_LIMIT.saturating_sub(Duration::from_secs(1));
    assert!(
        tokio::time::timeout(early, stream.next()).await.is_err(),
        "the joiner waits on the seed within the limit"
    );
    let ack = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("the seed settles at the limit")
        .expect("ack");
    assert!(
        matches!(
            ack,
            MarketEvent::Control(Control {
                kind: ControlKind::Stream {
                    state: SubscriptionState::Up { .. },
                    ..
                },
                ..
            })
        ),
        "{ack:?}"
    );
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let print = stream.next().await.expect("print");
    assert_eq!(
        (trade_price(&print), print.seq()),
        (10.0, Some(Seq(0))),
        "{print:?}"
    );
    let _ = opener.close().await;
    let _ = joiner.close().await;
}

#[tokio::test]
async fn no_seed_under_backfill() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await;
    ctrl.set_history(vec![trade("AAPL", 1, 1.0)]).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live_backfill(Timestamp(1)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");
    // Drain the backfilled event so the session is fully wired before asserting.
    let _ = next_data(&mut stream).await;

    assert_eq!(
        ctrl.latest_calls().await,
        0,
        "latest must not be called under backfill"
    );
}

#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn seed_is_teed_to_tap_log() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await;
    let log = std::sync::Arc::new(TursoTapLog::open(TursoTapLogConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .tap_log_arc(log.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none().with_tap_log(true),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");

    let first = next_data(&mut stream).await;
    assert_eq!(trade_price(&first), 999.0);
    log.flush().await.unwrap();

    let source = log.as_replay_source();
    let mut replay = source
        .open(ReplayRequest {
            instruments: vec![inst("AAPL")],
            kinds: vec![EventKind::Trade],
            from: Timestamp(i64::MIN),
            to: Timestamp(i64::MAX),
        })
        .await
        .unwrap();
    let mut tss = Vec::new();
    while let Some(ev) = replay.next().await {
        if let MarketEvent::Trade(t) = ev {
            tss.push(t.source_ts.0);
        }
    }
    assert_eq!(tss, vec![5], "seed must be persisted to the tap log");
}

/// A trade whose `rx_ts` differs from its `source_ts`, so latency is visible.
fn trade_rx(symbol: &str, source_ts: i64, rx_ts: i64, price: f64) -> ProviderData {
    ProviderData::Trade(ProviderTrade {
        instrument: inst(symbol),
        source_ts: Timestamp(source_ts),
        rx_ts: Timestamp(rx_ts),
        price: Price::from_f64_round(price),
        size: datamancer::Quantity::from_units(1),
    })
}

fn auth_snap(
    snap: &datamancer_core::SystemSnapshot,
    symbol: &str,
) -> datamancer_core::AuthoritativeSessionSnapshot {
    snap.authoritative_sessions
        .iter()
        .find(|a| a.instrument.symbol() == symbol)
        .cloned()
        .unwrap_or_else(|| panic!("no authoritative snapshot for {symbol}"))
}

fn provider_messages(snap: &datamancer_core::SystemSnapshot, id: &str) -> u64 {
    snap.providers
        .iter()
        .find(|p| p.provider.as_str() == id)
        .unwrap_or_else(|| panic!("no provider snapshot for {id}"))
        .messages
}

/// The seed is delivered and takes a `seq`, but it is a `Provider::latest`
/// snapshot, not a live arrival: no timestamps, no latency, no live
/// `messages`, and the stream's health reads `Idle`. The seed below is a
/// trade from source time 5 fetched at 1,000,000, which as a live arrival
/// would read as a latency of 999,995.
#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn seed_is_not_recorded_as_a_live_arrival() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_latest(trade_rx("AAPL", 5, 1_000_000, 999.0)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");

    // Stats are recorded before fan-out, so once the seed is read they are set.
    let first = next_data(&mut stream).await;
    assert_eq!(trade_price(&first), 999.0);
    assert_eq!(first.seq(), Some(Seq(0)));

    let snap = dm.snapshot().await.unwrap();
    let a = auth_snap(&snap, "AAPL");
    assert_eq!(a.seq_position, Some(Seq(0)), "the seed takes a seq");
    assert_eq!(a.last_source_ts, None);
    assert_eq!(a.last_rx_ts, None);
    assert_eq!(a.latency_ns, None);
    assert_eq!(provider_messages(&snap, "fake"), 0);

    let health = datamancer::HealthView::from_snapshot(
        &snap,
        datamancer::HealthView::DEFAULT_QUIET_AFTER_NS,
    );
    let stream_health = health
        .streams
        .iter()
        .find(|s| s.instrument.symbol() == "AAPL")
        .expect("AAPL stream health");
    assert!(
        matches!(stream_health.liveness, datamancer::Liveness::AwaitingData),
        "a seed-only stream is idle, got {:?}",
        stream_health.liveness
    );
    assert_eq!(stream_health.latency, None);
    assert_eq!(stream_health.last_event_source_ts, None);
}

/// After the seed, the first live event sets the stats from itself alone.
#[tokio::test]
#[allow(
    clippy::float_cmp,
    reason = "trade_price compares exact literal-constructed Price values round-tripped through from_f64_round; no accumulated float error"
)]
async fn first_live_event_after_seed_sets_live_stats() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_latest(trade_rx("AAPL", 5, 1_000_000, 999.0)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");

    let seed = next_data(&mut stream).await;
    assert_eq!(trade_price(&seed), 999.0);

    ctrl.push_data(trade_rx("AAPL", 2_000_000, 2_000_007, 10.0))
        .await;
    let live = next_data(&mut stream).await;
    assert_eq!(trade_price(&live), 10.0);
    // After the seed.
    assert_eq!(live.seq(), Some(Seq(1)));

    let snap = dm.snapshot().await.unwrap();
    let a = auth_snap(&snap, "AAPL");
    assert_eq!(a.seq_position, Some(Seq(1)));
    assert_eq!(a.last_source_ts, Some(Timestamp(2_000_000)));
    assert_eq!(a.last_rx_ts, Some(Timestamp(2_000_007)));
    assert_eq!(a.latency_ns, Some(7));
    assert_eq!(provider_messages(&snap, "fake"), 1, "only the live trade");
}

// ---------------------------------------------------------------------------
// A provider error: one notice, on no stream
// ---------------------------------------------------------------------------

/// A provider whose every live handle sends one `ProviderEvent::Error` on its
/// own sink when it subscribes.
struct ErrorOnSubscribe;

struct ErrorOnSubscribeHandle {
    sink: mpsc::Sender<ProviderEvent>,
}

#[async_trait]
impl Provider for ErrorOnSubscribe {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("fake")
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(ErrorOnSubscribeHandle { sink }))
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
impl LiveHandle for ErrorOnSubscribeHandle {
    async fn subscribe(
        self: Box<Self>,
        _instrument: Instrument,
        _kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        let _ = self
            .sink
            .send(ProviderEvent::Error {
                message: "venue down".to_string(),
            })
            .await;
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for ErrorOnSubscribeHandle {
    async fn close(self: Box<Self>) -> CloseOutcome {
        CloseOutcome::Released
    }
}

/// The provider's notices, as their texts, once `count` are held.
async fn notices_once(dm: &Datamancer, count: usize) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let snap = dm.snapshot().await.unwrap();
        let texts: Vec<String> = snap
            .providers
            .iter()
            .filter(|p| p.provider.as_str() == "fake")
            .flat_map(|p| p.notices.iter().map(|n| n.text.clone()))
            .collect();
        if texts.len() >= count || tokio::time::Instant::now() >= deadline {
            return texts;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A venue error the provider sends on each subscription's sink is one
/// notice of the provider, at the newest copy's time, and rides on neither
/// subscription's stream.
#[tokio::test]
async fn a_provider_error_on_each_subscription_is_one_notice_and_on_no_stream() {
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(ErrorOnSubscribe))
        .build()
        .unwrap();
    let mut sessions = Vec::new();
    for symbol in ["AAPL", "MSFT"] {
        let session = dm
            .session(
                inst(symbol),
                EventKind::Trade,
                Scope::live(),
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
        let events = session.take_events().await.unwrap();
        sessions.push((session, events));
    }
    assert_eq!(notices_once(&dm, 1).await, ["venue down"]);
    for (_, events) in &mut sessions {
        while let Ok(Some(ev)) =
            tokio::time::timeout(Duration::from_millis(200), events.next()).await
        {
            if let MarketEvent::Control(Control { kind, .. }) = ev {
                assert!(matches!(kind, ControlKind::Stream { .. }), "{kind:?}");
            }
        }
    }
    // Each session has taken its copy in by now: still one notice.
    assert_eq!(notices_once(&dm, 1).await, ["venue down"]);
    for (session, _) in sessions {
        let _ = session.close().await;
    }
}

/// A seed the provider answers for another pair is not the session's data:
/// it is dropped like live data of another pair, so nothing of another
/// pair is numbered into this pair's `seq`.
#[tokio::test]
async fn a_seed_of_another_pair_is_not_numbered_into_the_pair() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_latest(trade("MSFT", 5, 999.0)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");
    tokio::time::sleep(Duration::from_millis(100)).await;
    ctrl.push_data(trade("AAPL", 100, 10.0)).await;
    let first = tokio::time::timeout(Duration::from_secs(2), next_data(&mut stream))
        .await
        .expect("an event");
    let MarketEvent::Trade(t) = &first else {
        panic!("expected a trade, got {first:?}");
    };
    assert_eq!(
        t.instrument,
        inst("AAPL"),
        "another pair's seed was delivered as this pair's {:?}",
        first.seq()
    );
    // The first print takes seq 0: no seed slot.
    assert_eq!(first.seq(), Some(Seq(0)));
}

/// History the provider answers with a trade of another pair is not the
/// session's data: it is dropped like live data of another pair, so the
/// session's own trades are numbered from the start of its `seq`.
#[tokio::test]
async fn a_history_trade_of_another_pair_is_not_numbered_into_the_pair() {
    let (provider, ctrl) = FakeProvider::new("fake");
    ctrl.set_history(vec![trade("MSFT", 50, 999.0), trade("AAPL", 100, 10.0)])
        .await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");
    let first = tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("an event")
        .expect("the stream is open");
    let MarketEvent::Trade(t) = &first else {
        panic!("expected a trade, got {first:?}");
    };
    assert_eq!(
        (t.instrument.clone(), t.seq),
        (inst("AAPL"), Seq(0)),
        "another pair's history trade was numbered into this pair"
    );
}

/// Every state a live session's events were sent, in order, read until
/// `last`, with every other control read on the way.
async fn states_until(
    stream: &mut datamancer::EventStream,
    last: SubscriptionState,
) -> (Vec<SubscriptionState>, Vec<ControlKind>) {
    let (mut states, mut others) = (Vec::new(), Vec::new());
    loop {
        let ev = tokio::time::timeout(Duration::from_secs(2), stream.next())
            .await
            .expect("timed out waiting for an event")
            .expect("stream ended unexpectedly");
        let MarketEvent::Control(Control { kind, .. }) = ev else {
            continue;
        };
        match kind {
            ControlKind::Stream {
                subscription,
                state,
            } => {
                assert_eq!(
                    subscription,
                    SubscriptionRef {
                        instrument: inst("AAPL"),
                        kind: EventKind::Trade,
                    }
                );
                states.push(state);
                if state == last {
                    return (states, others);
                }
            }
            other => others.push(other),
        }
    }
}

/// Each input moves the subscription's state as its table says, and the
/// state is sent only when it changes: a repeated input that leaves it as
/// it is sends nothing.
#[tokio::test]
async fn the_controller_keeps_one_state_per_subscription_sent_on_change() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut events = session.take_events().await.unwrap();
    let up = |data| SubscriptionState::Up { data };
    let down = |cause| SubscriptionState::Down {
        cause: DownCause::Provider(cause),
    };

    // Pending until acknowledged; a connect while pending changes nothing.
    ctrl.push_live(ProviderEvent::Connected).await;
    ctrl.push_live(ProviderEvent::DataState {
        state: MarketDataState::Realtime,
    })
    .await;
    // An acknowledgement brings it up with the last data state; a repeated
    // one, a live arrival while up, and a repeated data state send nothing.
    ctrl.push_live(ProviderEvent::Subscription { active: true })
        .await;
    ctrl.push_live(ProviderEvent::Subscription { active: true })
        .await;
    ctrl.push_data(trade("AAPL", 100, 1.0)).await;
    ctrl.push_live(ProviderEvent::DataState {
        state: MarketDataState::Realtime,
    })
    .await;
    ctrl.push_live(ProviderEvent::DataState {
        state: MarketDataState::Delayed,
    })
    .await;
    // A disconnect takes it down with the provider's cause, a connect back
    // to pending, and a live arrival up again.
    let lost = ProviderEvent::Disconnected {
        reason: "lost".into(),
        cause: DisconnectCause::Unauthenticated,
    };
    ctrl.push_live(lost.clone()).await;
    ctrl.push_live(lost).await;
    ctrl.push_live(ProviderEvent::Connected).await;
    ctrl.push_data(trade("AAPL", 200, 2.0)).await;
    // A failed subscribe takes it down, its message the provider's notice;
    // the venue's end ends it.
    ctrl.push_live(ProviderEvent::SubscribeFailed {
        message: "refused".into(),
    })
    .await;
    ctrl.push_live(ProviderEvent::Subscription { active: false })
        .await;

    let (states, others) = states_until(&mut events, SubscriptionState::Ended).await;
    assert_eq!(
        states,
        vec![
            SubscriptionState::Pending,
            up(MarketDataState::Realtime),
            up(MarketDataState::Delayed),
            down(DisconnectCause::Unauthenticated),
            SubscriptionState::Pending,
            up(MarketDataState::Delayed),
            down(DisconnectCause::Error),
            SubscriptionState::Ended,
        ]
    );
    assert!(others.is_empty(), "no control but states: {others:?}");
    let snap = dm.snapshot().await.unwrap();
    let notices: Vec<&str> = snap
        .providers
        .iter()
        .filter(|p| p.provider.as_str() == "fake")
        .flat_map(|p| p.notices.iter().map(|n| n.text.as_str()))
        .collect();
    assert_eq!(notices, ["lost", "refused"]);
    let _ = session.close().await;
}

/// A live arrival before any acknowledgement or data state brings the
/// subscription up with an unknown data state.
#[tokio::test]
async fn a_live_arrival_brings_a_subscription_up_with_an_unknown_data_state() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut events = session.take_events().await.unwrap();
    ctrl.push_data(trade("AAPL", 100, 1.0)).await;
    let unknown = SubscriptionState::Up {
        data: MarketDataState::Unknown,
    };
    let (states, _) = states_until(&mut events, unknown).await;
    assert_eq!(states, vec![SubscriptionState::Pending, unknown]);
    let _ = session.close().await;
}

/// `Ended` is over for good: nothing of the subscription is delivered after
/// it. A seed whose `latest` fetch answers only after the provider ended the
/// subscription is not delivered after the `Ended`.
#[tokio::test]
async fn a_seed_that_answers_after_the_provider_end_is_not_delivered() {
    let (provider, ctrl) = FakeProvider::new("fake");
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_latest(trade("AAPL", 5, 999.0)).await;
    ctrl.set_latest_gate(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = session.take_events().await.expect("take events");
    ctrl.push_live(ProviderEvent::Subscription { active: false })
        .await;
    let _ = states_until(&mut stream, SubscriptionState::Ended).await;

    gate.notify_one();
    let mut after_end = Vec::new();
    while let Ok(Some(ev)) =
        tokio::time::timeout(std::time::Duration::from_millis(300), stream.next()).await
    {
        after_end.push(ev);
    }
    assert!(
        !after_end
            .iter()
            .any(|ev| matches!(ev, MarketEvent::Trade(_))),
        "a print after the subscription's Ended: {after_end:?}"
    );
}
