//! A history provider that records what it is asked, and the bars and cache
//! keys the tests of bounded reads share.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datamancer::{
    Adjustment, Bar, BarInterval, CacheKey, CloseOutcome, Error, EventKind, HistoryRequest,
    Instrument, LiveHandle, LiveSubscription, MarketEvent, PersistenceOptions, Price, Provider,
    ProviderBar, ProviderData, ProviderEvent, ProviderId, QueryRequest, Result, Seq, StartError,
    SubscribeError, Surface, Timestamp,
};
use tokio::sync::{mpsc, watch};

/// Each `[from, to)` a provider was asked for, in order.
pub type FetchLog = Arc<Mutex<Vec<(i64, i64)>>>;

/// Builds the error a provider's fetch fails with.
pub type ErrorOf = fn(ProviderId) -> Error;

/// The message of the failure [`RecordingProvider::with_fail_at`] scripts.
pub const FETCH_FAILURE: &str = "synthetic mid-fetch failure";

/// Serves a fixed, source_ts-sorted dataset for whatever sub-range is
/// requested, recording each requested `[from, to)`. With `failure =
/// Some((ts, _))` it returns that error upon reaching the first event whose
/// `source_ts >= ts` (that event and everything after it is NOT sent).
pub struct RecordingProvider {
    id: ProviderId,
    data: Vec<ProviderData>,
    fetched: FetchLog,
    failure: Option<(i64, ErrorOf)>,
    disabled: Arc<AtomicBool>,
    live_only: bool,
    /// How far either side of the asked range its data is sent too.
    margin: i64,
    /// When set, each fetch waits for `true` before it sends anything.
    gate: Option<watch::Receiver<bool>>,
    /// Fetches stopped from outside: dropped before they returned.
    stopped: Arc<AtomicUsize>,
}

impl RecordingProvider {
    pub fn new(id: &'static str, data: Vec<ProviderData>) -> (Self, FetchLog) {
        let fetched = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                id: ProviderId::from_static(id),
                data,
                fetched: fetched.clone(),
                failure: None,
                disabled: Arc::default(),
                live_only: false,
                margin: 0,
                gate: None,
                stopped: Arc::default(),
            },
            fetched,
        )
    }

    /// Fail with [`Error::Provider`] and [`FETCH_FAILURE`] at `ts`.
    pub fn with_fail_at(self, ts: i64) -> Self {
        self.failing_with(ts, |provider| Error::Provider {
            provider,
            message: FETCH_FAILURE.to_string(),
        })
    }

    /// Fail with what `error` makes of the provider's id at `ts`.
    pub fn failing_with(mut self, ts: i64, error: fn(ProviderId) -> Error) -> Self {
        self.failure = Some((ts, error));
        self
    }

    /// Parked: `enabled` reads false and a fetch is refused.
    pub fn disabled(self) -> Self {
        self.disabled.store(true, Ordering::SeqCst);
        self
    }

    /// The switch [`Self::disabled`] sets, for a test to park the provider
    /// once the orchestrator holds it.
    pub fn disabled_switch(&self) -> Arc<AtomicBool> {
        self.disabled.clone()
    }

    /// Serves the live surface alone.
    pub fn live_only(mut self) -> Self {
        self.live_only = true;
        self
    }

    /// Send the data up to `margin` before and after the asked range too, as a
    /// provider that takes the end of a range as included does with 1.
    pub fn with_margin(mut self, margin: i64) -> Self {
        self.margin = margin;
        self
    }

    /// Hold each fetch until the returned sender is sent `true`; the counter
    /// is how many fetches were stopped before they returned.
    pub fn gated(mut self) -> (Self, watch::Sender<bool>, Arc<AtomicUsize>) {
        let (release, gate) = watch::channel(false);
        self.gate = Some(gate);
        let stopped = self.stopped.clone();
        (self, release, stopped)
    }
}

/// Counts a fetch dropped before it returned.
struct Running {
    stopped: Arc<AtomicUsize>,
    returned: bool,
}

impl Drop for Running {
    fn drop(&mut self) {
        if !self.returned {
            self.stopped.fetch_add(1, Ordering::SeqCst);
        }
    }
}

#[async_trait]
impl Provider for RecordingProvider {
    fn id(&self) -> ProviderId {
        self.id.clone()
    }
    fn enabled(&self) -> bool {
        !self.disabled.load(Ordering::SeqCst)
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, surface: Surface) -> bool {
        !self.live_only || surface == Surface::Live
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
        self.fetched
            .lock()
            .unwrap()
            .push((request.from.0, request.to.0));
        let mut running = Running {
            stopped: self.stopped.clone(),
            returned: false,
        };
        let served = self.serve(&request, &sink).await;
        running.returned = true;
        served
    }
}

impl RecordingProvider {
    async fn serve(
        &self,
        request: &HistoryRequest,
        sink: &mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        if self.disabled.load(Ordering::SeqCst) {
            return Err(Error::ProviderDisabled {
                provider: self.id.clone(),
            });
        }
        if let Some(mut gate) = self.gate.clone() {
            gate.wait_for(|open| *open)
                .await
                .expect("the test holds the gate's sender");
        }
        for ev in &self.data {
            let ts = ev.source_ts().0;
            if ts < request.from.0 - self.margin || ts >= request.to.0 + self.margin {
                continue;
            }
            if let Some((at, error)) = self.failure
                && ts >= at
            {
                return Err(error(self.id.clone()));
            }
            if sink.send(ev.clone()).await.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

pub struct NoopLive;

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

pub fn inst() -> Instrument {
    Instrument::from_static(ProviderId::from_static("rec"), "AAPL")
}

/// A query for [`inst`]'s one-minute bars over `[from, to)`.
pub fn bars_query(from: i64, to: i64, persistence: PersistenceOptions) -> QueryRequest {
    QueryRequest::new(
        inst(),
        EventKind::Bar(BarInterval::OneMinute),
        Timestamp(from),
        Timestamp(to),
    )
    .with_persistence(persistence)
}

/// A bar the provider sends.
pub fn bar(ts: i64, close: f64) -> ProviderData {
    ProviderData::Bar(ProviderBar {
        instrument: inst(),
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

/// A bar as the cache stores it.
pub fn cached_bar(ts: i64, close: f64) -> MarketEvent {
    MarketEvent::Bar(Bar {
        instrument: inst(),
        interval: BarInterval::OneMinute,
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        seq: Seq(0),
        open: Price::from_f64_round(close),
        high: Price::from_f64_round(close),
        low: Price::from_f64_round(close),
        close: Price::from_f64_round(close),
        volume: datamancer::Quantity::from_units(1),
    })
}

pub fn key(from: i64, to: i64) -> CacheKey {
    CacheKey {
        instrument: inst(),
        kind: EventKind::Bar(BarInterval::OneMinute),
        from: Timestamp(from),
        to: Timestamp(to),
        // Match the instance's default mode so these direct cache probes line
        // up with what a query stores.
        adjustment: Adjustment::default(),
    }
}
