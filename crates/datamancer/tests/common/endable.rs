//! A provider whose live streams a test can end, and readers of the snapshot
//! for its AAPL trades.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use datamancer::{
    AuthoritativeSessionSnapshot, CloseOutcome, Datamancer, EventKind, Instrument, LiveHandle,
    LiveSubscription, Price, Provider, ProviderData, ProviderEvent, ProviderId, ProviderState,
    ProviderTrade, Result, StartError, SubscribeError, Surface, SystemSnapshot, Timestamp,
};
use datamancer_core::HistoryRequest;
use tokio::sync::{Mutex, Notify, mpsc};

/// A provider whose one live stream the test can end: its last live start's
/// sender waits in `sink` for the test to take.
pub struct EndableProvider {
    pub sink: Arc<Mutex<Option<mpsc::Sender<ProviderEvent>>>>,
    /// How many times the provider was asked to release (close).
    pub releases: Arc<AtomicUsize>,
    /// How many of those releases have finished.
    pub closes: Arc<AtomicUsize>,
    /// When set, the subscription's close waits for this before it finishes.
    pub gate: Option<Arc<Notify>>,
    /// When set, each live subscribe waits for this before it is answered.
    pub subscribe_gate: Option<Arc<Notify>>,
    /// While true, a live start fails.
    pub fail_start: Arc<AtomicBool>,
}

impl EndableProvider {
    /// A provider that hands its live senders to `sink` and releases at once.
    pub fn new(sink: Arc<Mutex<Option<mpsc::Sender<ProviderEvent>>>>) -> Self {
        Self {
            sink,
            releases: Arc::default(),
            closes: Arc::default(),
            gate: None,
            subscribe_gate: None,
            fail_start: Arc::default(),
        }
    }
}

pub struct EndableHandle {
    releases: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
    gate: Option<Arc<Notify>>,
    subscribe_gate: Option<Arc<Notify>>,
}

#[async_trait]
impl Provider for EndableProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("fake")
    }
    fn supports(&self, _i: &Instrument, _k: EventKind, _s: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        if self.fail_start.load(Ordering::SeqCst) {
            return Err(StartError::Provider {
                message: "the fake does not start".to_string(),
            });
        }
        *self.sink.lock().await = Some(sink);
        Ok(Box::new(EndableHandle {
            releases: self.releases.clone(),
            closes: self.closes.clone(),
            gate: self.gate.clone(),
            subscribe_gate: self.subscribe_gate.clone(),
        }))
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
impl LiveHandle for EndableHandle {
    async fn subscribe(
        self: Box<Self>,
        _instrument: Instrument,
        _kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        if let Some(gate) = &self.subscribe_gate {
            gate.notified().await;
        }
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for EndableHandle {
    async fn close(self: Box<Self>) -> CloseOutcome {
        self.releases.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.gate {
            gate.notified().await;
        }
        self.closes.fetch_add(1, Ordering::SeqCst);
        CloseOutcome::Released
    }
}

pub fn aapl() -> Instrument {
    Instrument::new(ProviderId::from_static("fake"), "AAPL").unwrap()
}

pub fn msft() -> Instrument {
    Instrument::new(ProviderId::from_static("fake"), "MSFT").unwrap()
}

/// An AAPL print at `ts`.
pub fn trade(ts: i64) -> ProviderEvent {
    trade_of(aapl(), ts)
}

/// A print of `instrument` at `ts`.
pub fn trade_of(instrument: Instrument, ts: i64) -> ProviderEvent {
    ProviderEvent::Data(ProviderData::Trade(ProviderTrade {
        instrument,
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        price: Price::from_f64_round(1.0),
        size: datamancer::Quantity::from_units(1),
    }))
}

/// `snapshot`'s entries for AAPL trades, in snapshot order.
pub fn aapl_entries(snapshot: &SystemSnapshot) -> Vec<AuthoritativeSessionSnapshot> {
    snapshot
        .authoritative_sessions
        .iter()
        .filter(|s| s.instrument == aapl() && s.kind == EventKind::Trade)
        .cloned()
        .collect()
}

/// How many subscriptions `snapshot` counts as requested from the fake
/// provider.
pub fn fake_requested(snapshot: &SystemSnapshot) -> u32 {
    snapshot
        .providers
        .iter()
        .find(|p| p.provider == ProviderId::from_static("fake"))
        .unwrap()
        .active_subscriptions
}

/// A live snapshot's entries for AAPL trades, in snapshot order.
pub fn aapl_sessions(dm: &Datamancer) -> Vec<AuthoritativeSessionSnapshot> {
    aapl_entries(&dm.snapshot_live())
}

/// The fake provider's requested subscriptions, and its state in health.
pub fn fake_provider_reading(dm: &Datamancer) -> (u32, ProviderState) {
    let active = fake_requested(&dm.snapshot_live());
    let state = dm
        .health()
        .providers
        .into_iter()
        .find(|p| p.provider == ProviderId::from_static("fake"))
        .unwrap()
        .state;
    (active, state)
}
