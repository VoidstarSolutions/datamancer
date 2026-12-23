//! Integration tests for the read-through historical cache path.
//!
//! Uses an in-memory [`TursoCache`] and a synthetic provider that records the
//! ranges it was asked to fetch (and can be told to fail mid-fetch), so the
//! tests assert exactly which gaps hit the provider.

#![cfg(feature = "storage-turso")]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::storage::{TursoCache, TursoCacheConfig};
use datamancer::{
    Adjustment, Bar, BarInterval, CacheKey, CloseOutcome, ControlKind, Datamancer, EventKind,
    HistoricalCache, Instrument, LiveHandle, LiveSubscription, MarketEvent, PersistenceOptions,
    Price, Provider, ProviderBar, ProviderData, ProviderEvent, ProviderId, Result, Scope, Seq,
    StartError, SubscribeError, Timestamp,
};
use datamancer_core::HistoryRequest;
use futures::StreamExt;
use tokio::sync::{mpsc, watch};

// --- synthetic provider -----------------------------------------------------

type FetchLog = Arc<Mutex<Vec<(i64, i64)>>>;

/// Serves a fixed, source_ts-sorted dataset for whatever sub-range is
/// requested, recording each requested `[from, to)`. With `fail_at = Some(ts)`
/// it returns an error upon reaching the first event whose `source_ts >= ts`
/// (that event and everything after it is NOT sent).
struct RecordingProvider {
    id: ProviderId,
    data: Vec<ProviderData>,
    fetched: FetchLog,
    fail_at: Option<i64>,
    disabled: bool,
}

impl RecordingProvider {
    fn new(id: &'static str, data: Vec<ProviderData>) -> (Self, FetchLog) {
        let fetched = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                id: ProviderId::from_static(id),
                data,
                fetched: fetched.clone(),
                fail_at: None,
                disabled: false,
            },
            fetched,
        )
    }

    fn with_fail_at(mut self, ts: i64) -> Self {
        self.fail_at = Some(ts);
        self
    }

    /// Parked: `enabled` reads false and a fetch is refused.
    fn disabled(mut self) -> Self {
        self.disabled = true;
        self
    }
}

#[async_trait]
impl Provider for RecordingProvider {
    fn id(&self) -> ProviderId {
        self.id.clone()
    }
    fn enabled(&self) -> bool {
        !self.disabled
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
        self.fetched
            .lock()
            .unwrap()
            .push((request.from.0, request.to.0));
        if self.disabled {
            return Err(datamancer::Error::ProviderDisabled {
                provider: self.id.clone(),
            });
        }
        for ev in &self.data {
            let ts = ev.source_ts().0;
            if ts < request.from.0 || ts >= request.to.0 {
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
            if sink.send(ev.clone()).await.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

/// Records every fetch. Parked while `enabled` is false, and then answers a
/// fetch with an empty `Ok`; enabled, a fetch never returns.
struct ParkableProvider {
    enabled: Arc<AtomicBool>,
    fetched: FetchLog,
    /// When set, the next `enabled` read answers as usual and then flips it.
    flip_after_read: Arc<AtomicBool>,
}

#[async_trait]
impl Provider for ParkableProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("rec")
    }
    fn enabled(&self) -> bool {
        let enabled = self.enabled.load(Ordering::SeqCst);
        if self.flip_after_read.swap(false, Ordering::SeqCst) {
            self.enabled.store(!enabled, Ordering::SeqCst);
        }
        enabled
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
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        let enabled = self.enabled();
        self.fetched
            .lock()
            .unwrap()
            .push((request.from.0, request.to.0));
        if !enabled {
            return Ok(());
        }
        std::future::pending().await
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

// --- helpers ----------------------------------------------------------------

fn inst() -> Instrument {
    Instrument::from_static(ProviderId::from_static("rec"), "AAPL")
}

/// A bar the provider sends.
fn bar(ts: i64, close: f64) -> ProviderData {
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
fn cached_bar(ts: i64, close: f64) -> MarketEvent {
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

fn key(from: i64, to: i64) -> CacheKey {
    CacheKey {
        instrument: inst(),
        kind: EventKind::Bar(BarInterval::OneMinute),
        from: Timestamp(from),
        to: Timestamp(to),
        // Match the session's default mode so these direct cache probes line up
        // with what the session stores.
        adjustment: Adjustment::default(),
    }
}

/// Drain a historical session to completion, returning bar `source_ts`/`seq` pairs
/// (in arrival order) and any Gap control spans seen.
async fn drain(session: &datamancer::Session) -> (Vec<(i64, u64)>, Vec<(i64, i64)>) {
    let mut stream = session.take_events().await.unwrap();
    let mut bars = Vec::new();
    let mut gaps = Vec::new();
    while let Some(ev) = stream.next().await {
        match ev {
            MarketEvent::Bar(b) => bars.push((b.source_ts.0, b.seq.0)),
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Gap {
                    span: Some(span), ..
                } => {
                    gaps.push((span.from_source_ts.0, span.to_source_ts.0));
                }
                ControlKind::SessionClosing => break,
                _ => {}
            },
            _ => {}
        }
    }
    (bars, gaps)
}

// --- tests ------------------------------------------------------------------

#[tokio::test]
async fn cold_fetch_populates_cache_and_streams_in_order() {
    let data = vec![bar(100, 1.0), bar(200, 2.0), bar(300, 3.0)];
    let (provider, fetched) = RecordingProvider::new("rec", data);
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();

    let (bars, gaps) = drain(&session).await;
    assert_eq!(
        bars,
        vec![(100, 0), (200, 1), (300, 2)],
        "ordered, monotonic seq"
    );
    assert!(gaps.is_empty());
    // Whole range was one gap -> provider asked exactly once for [0,1000).
    assert_eq!(*fetched.lock().unwrap(), vec![(0, 1000)]);
    // Coverage now recorded.
    assert!(cache.lookup(&key(0, 1000)).await.unwrap().is_some());
}

#[tokio::test]
async fn fully_cached_serves_without_touching_provider() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    // Pre-populate the whole range.
    cache
        .store(&key(0, 1000), &[cached_bar(100, 1.0), cached_bar(900, 2.0)])
        .await
        .unwrap();

    // Provider has no data and should never be asked.
    let (provider, fetched) = RecordingProvider::new("rec", vec![]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();

    let (bars, gaps) = drain(&session).await;
    assert_eq!(bars.iter().map(|b| b.0).collect::<Vec<_>>(), vec![100, 900]);
    // seq is reassigned on the pure cache-replay branch (stored bars carry
    // Seq(0)); pin it so a stored-seq passthrough regression is caught here too.
    assert_eq!(bars.iter().map(|b| b.1).collect::<Vec<_>>(), vec![0, 1]);
    assert!(gaps.is_empty());
    assert!(
        fetched.lock().unwrap().is_empty(),
        "provider must not be asked"
    );
}

#[tokio::test]
async fn partial_overlap_fetches_only_the_gaps_and_merges_in_order() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    // Pre-cache the middle [300, 600).
    cache
        .store(
            &key(300, 600),
            &[cached_bar(350, 5.0), cached_bar(550, 6.0)],
        )
        .await
        .unwrap();

    // Provider serves the two flanking gaps.
    let data = vec![bar(100, 1.0), bar(250, 2.0), bar(700, 7.0), bar(900, 9.0)];
    let (provider, fetched) = RecordingProvider::new("rec", data);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();

    let (bars, gaps) = drain(&session).await;
    // Cached (350,550) spliced with fetched (100,250,700,900), ordered.
    assert_eq!(
        bars.iter().map(|b| b.0).collect::<Vec<_>>(),
        vec![100, 250, 350, 550, 700, 900]
    );
    // seq is contiguous across the covered+gap boundaries.
    assert_eq!(
        bars.iter().map(|b| b.1).collect::<Vec<_>>(),
        vec![0, 1, 2, 3, 4, 5]
    );
    assert!(gaps.is_empty());
    // Provider asked ONLY for the two gaps.
    assert_eq!(*fetched.lock().unwrap(), vec![(0, 300), (600, 1000)]);
    // The whole range is now covered.
    assert!(cache.gaps(&key(0, 1000)).await.unwrap().is_empty());
}

#[tokio::test]
async fn failed_gap_fetch_claims_only_prefix_emits_gap_and_re_request_resumes() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());

    // First provider: has 100,200,300,400 but fails on reaching ts >= 300.
    let data = vec![bar(100, 1.0), bar(200, 2.0), bar(300, 3.0), bar(400, 4.0)];
    let (provider, fetched1) = RecordingProvider::new("rec", data.clone());
    let provider = provider.with_fail_at(300);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();

    let (bars, gaps) = drain(&session).await;
    // Only 100 and 200 were forwarded before the failure at 300.
    assert_eq!(bars.iter().map(|b| b.0).collect::<Vec<_>>(), vec![100, 200]);
    // A Gap was emitted for the unconfirmed remainder [200, 1000): the
    // failure may have cut the last instant received short.
    assert_eq!(gaps, vec![(200, 1000)]);
    assert_eq!(*fetched1.lock().unwrap(), vec![(0, 1000)]);
    // Coverage claims only the confirmed prefix [0, 200).
    let remaining = cache.gaps(&key(0, 1000)).await.unwrap();
    assert_eq!(
        remaining
            .iter()
            .map(|g| (g.from_source_ts.0, g.to_source_ts.0))
            .collect::<Vec<_>>(),
        vec![(200, 1000)]
    );
    drop(session);

    // Second run with a healthy provider: only the remaining gap is fetched,
    // and the merged stream is complete and ordered.
    let (provider2, fetched2) = RecordingProvider::new("rec", data);
    let dm2 = Datamancer::builder()
        .provider_arc(Arc::new(provider2))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let session2 = dm2
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let (bars2, gaps2) = drain(&session2).await;
    assert_eq!(
        bars2.iter().map(|b| b.0).collect::<Vec<_>>(),
        vec![100, 200, 300, 400]
    );
    assert!(gaps2.is_empty());
    // Provider only asked for the previously-missing span.
    assert_eq!(*fetched2.lock().unwrap(), vec![(200, 1000)]);
}

/// The fake provider `id`'s notices, as their texts.
async fn notices(dm: &Datamancer, id: &str) -> Vec<String> {
    dm.snapshot()
        .await
        .unwrap()
        .providers
        .into_iter()
        .filter(|p| p.provider.as_str() == id)
        .flat_map(|p| p.notices.into_iter().map(|n| n.text))
        .collect()
}

#[tokio::test]
async fn failed_gap_fetch_is_a_notice_of_its_provider() {
    // The Gap control records *coverage*; a failed fetch's *cause* is the
    // provider's notice, so its health tells a failed fetch from a
    // legitimately empty range, and the stream carries no error. (The
    // Gap-only assertions live in
    // `failed_gap_fetch_claims_only_prefix_emits_gap_and_re_request_resumes`.)
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let data = vec![bar(100, 1.0), bar(200, 2.0), bar(300, 3.0)];
    let (provider, _fetched) = RecordingProvider::new("rec", data);
    let provider = provider.with_fail_at(200);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();

    let mut stream = session.take_events().await.unwrap();
    while let Some(ev) = stream.next().await {
        if let MarketEvent::Control(c) = ev
            && matches!(c.kind, ControlKind::SessionClosing)
        {
            break;
        }
    }
    assert_eq!(
        notices(&dm, "rec").await,
        ["synthetic mid-fetch failure"],
        "a failed gap fetch is exactly one notice"
    );
}

#[tokio::test]
async fn disabled_provider_still_serves_a_fully_cached_range() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    cache
        .store(&key(0, 1000), &[cached_bar(100, 1.0), cached_bar(900, 2.0)])
        .await
        .unwrap();
    let (provider, fetched) = RecordingProvider::new("rec", vec![]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.disabled()))
        .historical_cache_arc(cache)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .expect("a cached range needs no provider");

    let (bars, gaps) = drain(&session).await;
    assert_eq!(bars.iter().map(|b| b.0).collect::<Vec<_>>(), vec![100, 900]);
    assert!(gaps.is_empty());
    assert!(fetched.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_fetch_skipped_for_a_disabled_provider_records_no_error() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let (provider, fetched) = RecordingProvider::new("rec", vec![]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.disabled()))
        .historical_cache_arc(cache)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .expect("the open is not refused");

    let (bars, gaps) = drain(&session).await;
    assert!(bars.is_empty());
    assert_eq!(gaps, vec![(0, 1000)], "the loss is still told");
    assert!(notices(&dm, "rec").await.is_empty());
    let snap = dm.snapshot().await.unwrap();
    let provider = snap
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "rec")
        .unwrap();
    assert_eq!(provider.last_error, None);
    assert!(fetched.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_fetch_that_got_nothing_stores_no_coverage() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let (provider, _fetched) = RecordingProvider::new("rec", vec![bar(100, 1.0)]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.with_fail_at(50)))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let (bars, gaps) = drain(&session).await;

    assert!(bars.is_empty());
    assert_eq!(gaps, vec![(0, 1000)]);
    assert!(cache.catalog().await.unwrap().is_empty());
}

#[tokio::test]
async fn a_failed_fetch_takes_one_time_for_its_notice_and_failing() {
    let (provider, _fetched) = RecordingProvider::new("rec", vec![bar(100, 1.0)]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.with_fail_at(50)))
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    drain(&session).await;

    let snap = dm.snapshot().await.unwrap();
    let provider = snap
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "rec")
        .unwrap();
    let datamancer::SurfaceOutcome::Failing { at, .. } = provider.surfaces.history else {
        panic!("{:?}", provider.surfaces);
    };
    assert_eq!(provider.notices.len(), 1);
    assert_eq!(provider.notices[0].at, at);
}

#[tokio::test]
async fn disabled_provider_serves_the_cached_part_and_gaps_the_rest() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    cache
        .store(&key(0, 500), &[cached_bar(100, 1.0), cached_bar(400, 2.0)])
        .await
        .unwrap();
    let (provider, fetched) = RecordingProvider::new("rec", vec![]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.disabled()))
        .historical_cache_arc(cache)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .expect("part of the range is cached");

    let (bars, gaps) = drain(&session).await;
    assert_eq!(bars.iter().map(|b| b.0).collect::<Vec<_>>(), vec![100, 400]);
    assert_eq!(gaps, vec![(500, 1000)]);
    assert!(fetched.lock().unwrap().is_empty());
}

#[tokio::test]
async fn a_failed_fetch_over_a_leading_hole_still_serves_the_cached_rest() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    cache
        .store(
            &key(200, 1000),
            &[cached_bar(300, 1.0), cached_bar(900, 2.0)],
        )
        .await
        .unwrap();
    let (provider, fetched) = RecordingProvider::new("rec", vec![bar(100, 1.0)]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.with_fail_at(50)))
        .historical_cache_arc(cache)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .expect("part of the range is cached");

    let (bars, gaps) = drain(&session).await;
    assert_eq!(bars.iter().map(|b| b.0).collect::<Vec<_>>(), vec![300, 900]);
    assert_eq!(gaps, vec![(0, 200)]);
    assert_eq!(*fetched.lock().unwrap(), vec![(0, 200)]);
}

#[tokio::test]
async fn a_failed_fetch_accounts_for_a_cached_island_and_fetches_once() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    cache
        .store(&key(200, 400), &[cached_bar(300, 1.0)])
        .await
        .unwrap();
    let (provider, fetched) = RecordingProvider::new("rec", vec![bar(100, 1.0)]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.with_fail_at(50)))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .expect("part of the range is cached");

    let mut stream = session.take_events().await.unwrap();
    let mut seen = Vec::new();
    while let Some(ev) = stream.next().await {
        match ev {
            MarketEvent::Bar(b) => seen.push(format!("bar {}", b.source_ts.0)),
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Gap {
                    span: Some(span), ..
                } => seen.push(format!(
                    "gap {}..{}",
                    span.from_source_ts.0, span.to_source_ts.0
                )),
                ControlKind::SessionClosing => break,
                _ => {}
            },
            _ => {}
        }
    }
    assert_eq!(seen, vec!["gap 0..200", "bar 300", "gap 400..1000"]);
    assert_eq!(notices(&dm, "rec").await.len(), 1, "the failure's notice");
    assert_eq!(*fetched.lock().unwrap(), vec![(0, 200)]);
    let unclaimed = cache.gaps(&key(0, 1000)).await.unwrap();
    assert_eq!(
        unclaimed
            .iter()
            .map(|g| (g.from_source_ts.0, g.to_source_ts.0))
            .collect::<Vec<_>>(),
        vec![(0, 200), (400, 1000)],
        "only what was stored is claimed"
    );
}

#[tokio::test]
async fn disabled_provider_refuses_a_refresh_it_cannot_serve() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let (provider, fetched) = RecordingProvider::new("rec", vec![]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider.disabled()))
        .historical_cache_arc(cache)
        .build()
        .unwrap();

    let opened = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::refresh(),
        )
        .await;
    assert!(matches!(
        opened,
        Err(datamancer::Error::ProviderDisabled { .. })
    ));
    assert!(fetched.lock().unwrap().is_empty());
}

/// The parked provider here would answer with an empty `Ok`; the fetch is not
/// asked for. Session `holder` keeps the range's fetch slot, so a parked
/// session that took the slot would never finish.
#[tokio::test]
async fn a_parked_provider_is_not_fetched_and_covers_nothing() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let enabled = Arc::new(AtomicBool::new(true));
    let fetched: FetchLog = Arc::new(Mutex::new(Vec::new()));
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(ParkableProvider {
            enabled: enabled.clone(),
            fetched: fetched.clone(),
            flip_after_read: Arc::new(AtomicBool::new(false)),
        }))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let open = || {
        dm.session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
    };

    let holder = open().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while fetched.lock().unwrap().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the holder's fetch starts");
    enabled.store(false, Ordering::SeqCst);

    let parked = open().await.expect("a cached open is not refused");
    let mut stream = parked.take_events().await.unwrap();
    let mut gaps = Vec::new();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while let Some(ev) = stream.next().await {
            if let MarketEvent::Control(c) = ev {
                match c.kind {
                    ControlKind::Gap {
                        span: Some(span), ..
                    } => {
                        gaps.push((span.from_source_ts.0, span.to_source_ts.0));
                    }
                    ControlKind::SessionClosing => break,
                    _ => {}
                }
            }
        }
    })
    .await
    .expect("the parked session takes no fetch slot");

    assert_eq!(gaps, vec![(0, 1000)]);
    assert!(
        !notices(&dm, "rec")
            .await
            .contains(&"provider disabled".to_string())
    );
    assert_eq!(
        *fetched.lock().unwrap(),
        vec![(0, 1000)],
        "only the holder fetched"
    );
    let snap = dm.snapshot().await.unwrap();
    let rec = snap
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "rec")
        .expect("a snapshot for the provider");
    assert_eq!(rec.history_fetches, 1, "only the holder's fetch is counted");
    let unclaimed = cache.gaps(&key(0, 1000)).await.unwrap();
    assert_eq!(
        unclaimed
            .iter()
            .map(|g| (g.from_source_ts.0, g.to_source_ts.0))
            .collect::<Vec<_>>(),
        vec![(0, 1000)],
        "nothing is claimed"
    );
    drop(holder);
}

/// The provider is enabled the moment after the replay reads it parked: the
/// read that skipped the fetch slot also decides the fetch, so the gap is not
/// fetched without the slot.
#[tokio::test]
async fn one_read_decides_both_the_fetch_slot_and_the_fetch() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let fetched: FetchLog = Arc::new(Mutex::new(Vec::new()));
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(ParkableProvider {
            enabled: Arc::new(AtomicBool::new(false)),
            fetched: fetched.clone(),
            flip_after_read: Arc::new(AtomicBool::new(true)),
        }))
        .historical_cache_arc(cache)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .expect("a cached open is not refused");
    let (bars, gaps) = tokio::time::timeout(std::time::Duration::from_secs(5), drain(&session))
        .await
        .expect("the parked replay finishes without fetching");

    assert!(bars.is_empty());
    assert_eq!(gaps, vec![(0, 1000)]);
    assert!(fetched.lock().unwrap().is_empty());
}

/// The provider is enabled while a cached prefix replays: the gap after it
/// reads the provider again and is fetched, not reported as disabled.
#[tokio::test]
async fn a_provider_enabled_during_a_cached_prefix_is_fetched_from() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    cache
        .store(&key(0, 500), &[cached_bar(100, 1.0)])
        .await
        .unwrap();
    let fetched: FetchLog = Arc::new(Mutex::new(Vec::new()));
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(ParkableProvider {
            enabled: Arc::new(AtomicBool::new(false)),
            fetched: fetched.clone(),
            flip_after_read: Arc::new(AtomicBool::new(true)),
        }))
        .historical_cache_arc(cache)
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .expect("a cached open is not refused");
    let _stream = session.take_events().await.unwrap();

    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while fetched.lock().unwrap().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the gap after the cached prefix was not fetched");
    assert_eq!(*fetched.lock().unwrap(), vec![(500, 1000)]);
}

/// A replay that waited for the fetch slot reads the provider again once it
/// holds it: parked during the wait, the provider is not fetched from.
#[tokio::test]
async fn a_provider_parked_during_the_slot_wait_is_not_fetched() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let flip_after_read = Arc::new(AtomicBool::new(false));
    let fetched: FetchLog = Arc::new(Mutex::new(Vec::new()));
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(ParkableProvider {
            enabled: Arc::new(AtomicBool::new(true)),
            fetched: fetched.clone(),
            flip_after_read: flip_after_read.clone(),
        }))
        .historical_cache_arc(cache)
        .build()
        .unwrap();
    let open = || {
        dm.session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
    };

    let holder = open().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while fetched.lock().unwrap().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the holder's fetch starts");
    // The waiter's read before the slot finds the provider enabled and parks
    // it.
    flip_after_read.store(true, Ordering::SeqCst);
    let waiter = open().await.unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while flip_after_read.load(Ordering::SeqCst) {
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the waiter reads the provider");
    holder.close().await.unwrap();

    let (bars, gaps) = tokio::time::timeout(std::time::Duration::from_secs(5), drain(&waiter))
        .await
        .expect("the waiter finishes");
    assert!(bars.is_empty());
    assert_eq!(gaps, vec![(0, 1000)]);
    assert_eq!(
        *fetched.lock().unwrap(),
        vec![(0, 1000)],
        "only the holder fetched"
    );
}

#[tokio::test]
async fn read_only_fetches_gaps_but_does_not_persist() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let data = vec![bar(100, 1.0), bar(200, 2.0)];
    let (provider, fetched) = RecordingProvider::new("rec", data);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::read_only(),
        )
        .await
        .unwrap();

    let (bars, _gaps) = drain(&session).await;
    assert_eq!(bars.iter().map(|b| b.0).collect::<Vec<_>>(), vec![100, 200]);
    // The gap was fetched...
    assert_eq!(*fetched.lock().unwrap(), vec![(0, 1000)]);
    // ...but nothing was persisted: the whole range is still a gap.
    assert!(cache.lookup(&key(0, 1000)).await.unwrap().is_none());
}

#[tokio::test]
async fn refresh_refetches_whole_range_despite_coverage() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    // Pre-cache the whole range with STALE data.
    cache
        .store(&key(0, 1000), &[cached_bar(500, 99.0)])
        .await
        .unwrap();

    // Provider serves FRESH data across the whole range.
    let data = vec![bar(100, 1.0), bar(900, 9.0)];
    let (provider, fetched) = RecordingProvider::new("rec", data);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();

    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::refresh(),
        )
        .await
        .unwrap();

    let (bars, gaps) = drain(&session).await;
    // Served from the provider (fresh), not the stale cached 500/99.0.
    assert_eq!(bars.iter().map(|b| b.0).collect::<Vec<_>>(), vec![100, 900]);
    // Whole range was re-fetched despite existing coverage.
    assert_eq!(*fetched.lock().unwrap(), vec![(0, 1000)]);
    // Provider succeeded, so no gap is surfaced.
    assert!(gaps.is_empty());
    // write_cache=true: the refreshed data is persisted (full refresh cycle).
    assert!(cache.lookup(&key(0, 1000)).await.unwrap().is_some());
}

// --- gated provider (forces genuine fetch overlap) --------------------------

/// Counts `fetch_history` calls and blocks inside each fetch until released,
/// so a test can guarantee multiple sessions are contending before the winner
/// finishes. Serves the same dataset filtered to the requested range.
struct GatedProvider {
    id: ProviderId,
    data: Vec<ProviderData>,
    calls: Arc<AtomicUsize>,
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
        self.calls.fetch_add(1, Ordering::SeqCst);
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
async fn concurrent_identical_requests_fetch_once() {
    const N: usize = 8;
    let data = vec![bar(100, 1.0), bar(200, 2.0), bar(300, 3.0)];
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let (release_tx, release_rx) = watch::channel(false);

    let provider = GatedProvider {
        id: ProviderId::from_static("rec"),
        data,
        calls: calls.clone(),
        started: started.clone(),
        release: release_rx,
    };
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let dm = Arc::new(dm);

    let mut handles = Vec::new();
    for _ in 0..N {
        let dm = dm.clone();
        handles.push(tokio::spawn(async move {
            let session = dm
                .session(
                    inst(),
                    EventKind::Bar(BarInterval::OneMinute),
                    Scope::Historical {
                        from: Timestamp(0),
                        to: Timestamp(1000),
                    },
                    PersistenceOptions::cached(),
                )
                .await
                .unwrap();
            drain(&session).await.0
        }));
    }

    started.notified().await;
    release_tx.send(true).unwrap();

    let mut results = Vec::new();
    for h in handles {
        results.push(h.await.unwrap());
    }

    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "exactly one provider fetch"
    );
    for bars in &results {
        assert_eq!(
            bars,
            &vec![(100, 0), (200, 1), (300, 2)],
            "every consumer gets the full range"
        );
    }
}

#[tokio::test]
async fn failed_fetch_releases_slot_for_next_session() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());

    // Session A: provider fails at ts >= 200, so only [.., 200) of the data
    // is delivered/stored; the remainder is reported as a Gap.
    let data = vec![bar(100, 1.0), bar(200, 2.0), bar(300, 3.0)];
    let (failing, _f1) = RecordingProvider::new("rec", data.clone());
    let failing = failing.with_fail_at(200);
    let dm_a = Datamancer::builder()
        .provider_arc(Arc::new(failing))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let session_a = dm_a
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let (bars_a, gaps_a) = drain(&session_a).await;
    assert_eq!(bars_a.iter().map(|b| b.0).collect::<Vec<_>>(), vec![100]);
    assert!(
        !gaps_a.is_empty(),
        "A reports the unfetched remainder as a gap"
    );

    // Session B: a healthy provider on the SAME cache. The slot must have
    // been released by A's failure, and B must fetch the still-uncovered
    // remainder and deliver the full range.
    let (healthy, f2) = RecordingProvider::new("rec", data);
    let dm_b = Datamancer::builder()
        .provider_arc(Arc::new(healthy))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let session_b = dm_b
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let (bars_b, _gaps_b) = drain(&session_b).await;
    assert_eq!(
        bars_b.iter().map(|b| b.0).collect::<Vec<_>>(),
        vec![100, 200, 300],
        "B sees the full range after re-tiling the remainder"
    );
    assert!(
        !f2.lock().unwrap().is_empty(),
        "B fetched the remainder rather than serving a permanently-masked gap"
    );
}

#[tokio::test]
async fn distinct_ranges_each_fetch() {
    let data = vec![bar(100, 1.0), bar(1100, 2.0)];
    let (provider, fetched) = RecordingProvider::new("rec", data);
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();

    for (from, to) in [(0_i64, 1000_i64), (1000, 2000)] {
        let session = dm
            .session(
                inst(),
                EventKind::Bar(BarInterval::OneMinute),
                Scope::Historical {
                    from: Timestamp(from),
                    to: Timestamp(to),
                },
                PersistenceOptions::cached(),
            )
            .await
            .unwrap();
        let _ = drain(&session).await;
    }

    let fetched = fetched.lock().unwrap().clone();
    assert!(
        fetched.contains(&(0, 1000)) && fetched.contains(&(1000, 2000)),
        "distinct cache keys each fetch their own range: {fetched:?}"
    );
}

// --- gated + failing provider (same-registry release after failure) ---------

/// The first fetch is gated (blocks until released) and then fails on reaching
/// `source_ts >= fail_at`, delivering only the prefix; every later fetch serves
/// normally. Records each requested `[from, to)` and counts calls.
///
/// This forces a deterministic interleaving within ONE `FetchLocks` registry:
/// the winner holds the slot (gated, nothing stored yet) while the second
/// session is necessarily blocked in `acquire()`. Releasing the gate makes the
/// winner store its prefix and FAIL, dropping the guard — so the test proves
/// the slot is released on the failure path of a *same-process* fetch.
struct GatedFailingProvider {
    id: ProviderId,
    data: Vec<ProviderData>,
    fetched: FetchLog,
    calls: Arc<AtomicUsize>,
    started: Arc<tokio::sync::Notify>,
    release: watch::Receiver<bool>,
    fail_at: i64,
}

#[async_trait]
impl Provider for GatedFailingProvider {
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
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        self.fetched
            .lock()
            .unwrap()
            .push((request.from.0, request.to.0));
        if n == 0 {
            // Winner: announce we hold the slot, then block until released so
            // the second session is provably waiting in `acquire()`.
            self.started.notify_one();
            let mut rx = self.release.clone();
            while !*rx.borrow() {
                rx.changed().await.ok();
            }
        }
        for ev in &self.data {
            let ts = ev.source_ts().0;
            if ts < request.from.0 || ts >= request.to.0 {
                continue;
            }
            // Only the gated winner fails; later fetches serve the remainder.
            if n == 0 && ts >= self.fail_at {
                return Err(datamancer::Error::Provider {
                    provider: self.id.clone(),
                    message: "synthetic gated mid-fetch failure".to_string(),
                });
            }
            if sink.send(ev.clone()).await.is_err() {
                return Ok(());
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn same_registry_failed_fetch_releases_slot_for_waiter() {
    let data = vec![bar(100, 1.0), bar(200, 2.0), bar(300, 3.0)];
    let fetched: FetchLog = Arc::new(Mutex::new(Vec::new()));
    let calls = Arc::new(AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let (release_tx, release_rx) = watch::channel(false);

    let provider = GatedFailingProvider {
        id: ProviderId::from_static("rec"),
        data,
        fetched: fetched.clone(),
        calls: calls.clone(),
        started: started.clone(),
        release: release_rx,
        fail_at: 200,
    };
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    // ONE Datamancer — both sessions share a single `FetchLocks` registry.
    let dm = Arc::new(
        Datamancer::builder()
            .provider_arc(Arc::new(provider))
            .historical_cache_arc(cache.clone())
            .build()
            .unwrap(),
    );

    let spawn_session = || {
        let dm = dm.clone();
        tokio::spawn(async move {
            let session = dm
                .session(
                    inst(),
                    EventKind::Bar(BarInterval::OneMinute),
                    Scope::Historical {
                        from: Timestamp(0),
                        to: Timestamp(1000),
                    },
                    PersistenceOptions::cached(),
                )
                .await
                .unwrap();
            drain(&session).await
        })
    };
    let h1 = spawn_session();
    let h2 = spawn_session();

    // The winner is inside fetch_history holding the slot (nothing stored yet),
    // so the other session is blocked in acquire(). Release the gate: the
    // winner delivers the prefix [100], then FAILS at 200 and drops its guard.
    started.notified().await;
    release_tx.send(true).unwrap();

    let mut outcomes = [h1.await.unwrap(), h2.await.unwrap()];
    // Fewer bars = the failed winner; the full delivery = the waiter.
    outcomes.sort_by_key(|(bars, _)| bars.len());
    let (winner_bars, winner_gaps) = &outcomes[0];
    let (waiter_bars, waiter_gaps) = &outcomes[1];

    // The winner delivered only the prefix and reported the remainder as a gap.
    assert_eq!(
        winner_bars.iter().map(|b| b.0).collect::<Vec<_>>(),
        vec![100],
        "the failed winner delivers only the prefix"
    );
    assert_eq!(*winner_gaps, vec![(100, 1000)]);

    // The waiter saw the full range with no gap: it woke after the failed
    // winner RELEASED the slot, re-tiled against the stored prefix, and fetched
    // only the remainder.
    assert_eq!(
        waiter_bars.iter().map(|b| b.0).collect::<Vec<_>>(),
        vec![100, 200, 300],
        "the waiter sees the full range after re-tiling"
    );
    assert!(waiter_gaps.is_empty());

    // Exactly two provider fetches, and the SECOND is the remainder, not
    // another whole-range fetch. Without single-flight, the waiter's unlocked
    // pre-check would see an empty cache while the winner is gated and fetch
    // the whole (0, 1000) too — so this ordering is the load-bearing proof that
    // the waiter blocked on the per-key slot until the winner stored and
    // released on its failure path.
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "exactly two provider fetches"
    );
    assert_eq!(
        *fetched.lock().unwrap(),
        vec![(0, 1000), (100, 1000)],
        "winner fetched the whole range (failed); waiter fetched only the remainder"
    );
}

/// A fetch that answers a bar of another pair among the session's own is
/// neither streamed nor cached: the cache, which stores what it is given
/// under the session's key, holds only the session's own bars.
#[tokio::test]
async fn a_fetched_bar_of_another_pair_is_neither_streamed_nor_cached() {
    let ProviderData::Bar(mut other) = bar(150, 9.0) else {
        unreachable!("bar() builds a bar");
    };
    other.instrument = Instrument::from_static(ProviderId::from_static("rec"), "MSFT");
    let data = vec![bar(100, 1.0), ProviderData::Bar(other), bar(200, 2.0)];
    let (provider, _fetched) = RecordingProvider::new("rec", data);
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache.clone())
        .build()
        .unwrap();
    let session = dm
        .session(
            inst(),
            EventKind::Bar(BarInterval::OneMinute),
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1000),
            },
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();

    let (bars, _gaps) = drain(&session).await;
    assert_eq!(bars, vec![(100, 0), (200, 1)], "only the pair's own bars");
    let mut stored = cache
        .as_replay_source(key(0, 1000))
        .open(datamancer::ReplayRequest {
            instruments: vec![inst()],
            kinds: vec![EventKind::Bar(BarInterval::OneMinute)],
            from: Timestamp(0),
            to: Timestamp(1000),
        })
        .await
        .unwrap();
    let mut cached = Vec::new();
    while let Some(ev) = stored.next().await {
        if let MarketEvent::Bar(b) = ev {
            cached.push(b.source_ts.0);
        }
    }
    assert_eq!(cached, vec![100, 200], "another pair's bar was cached");
}

/// Sends the first `sent` in-range events of `data`, then fails; with
/// `sent = None` it sends them all.
struct CutProvider {
    data: Vec<ProviderData>,
    sent: Option<usize>,
}

#[async_trait]
impl Provider for CutProvider {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("rec")
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        _sink: mpsc::Sender<ProviderEvent>,
    ) -> std::result::Result<Box<dyn LiveHandle>, StartError> {
        unimplemented!("history only")
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        let in_range = self.data.iter().filter(|ev| {
            let ts = ev.source_ts();
            request.from <= ts && ts < request.to
        });
        for (n, ev) in in_range.enumerate() {
            if self.sent == Some(n) {
                return Err(datamancer::Error::Provider {
                    provider: self.id(),
                    message: "cut".into(),
                });
            }
            let _ = sink.send(ev.clone()).await;
        }
        Ok(())
    }
}

/// Two bars share one instant and the fetch fails between them: the instant
/// stays unconfirmed, so the first run tells its loss with a `Gap` and the
/// next run fetches it again rather than serving half of it from the cache.
#[tokio::test]
async fn a_fetch_cut_inside_one_instant_leaves_that_instant_unconfirmed() {
    let cache = Arc::new(TursoCache::open(TursoCacheConfig::Memory).await.unwrap());
    let data = vec![bar(100, 1.0), bar(200, 2.0), bar(200, 2.5), bar(300, 3.0)];
    let run = |sent: Option<usize>| {
        let cache = cache.clone();
        let data = data.clone();
        async move {
            let dm = Datamancer::builder()
                .provider_arc(Arc::new(CutProvider { data, sent }))
                .historical_cache_arc(cache)
                .build()
                .unwrap();
            let session = dm
                .session(
                    inst(),
                    EventKind::Bar(BarInterval::OneMinute),
                    Scope::Historical {
                        from: Timestamp(0),
                        to: Timestamp(1000),
                    },
                    PersistenceOptions::cached(),
                )
                .await
                .unwrap();
            drain(&session).await
        }
    };

    // The fetch fails after the first bar at 200.
    let (bars, gaps) = run(Some(2)).await;
    let delivered: Vec<i64> = bars.iter().map(|b| b.0).collect();
    assert_eq!(delivered, vec![100, 200], "first run delivered");
    assert!(
        gaps.iter().any(|&(from, to)| from <= 200 && 200 < to),
        "the second bar at 200 is neither delivered nor inside a Gap: gaps {gaps:?}"
    );

    // A healthy provider on the same cache: every bar once.
    let (bars, gaps) = run(None).await;
    let delivered: Vec<i64> = bars.iter().map(|b| b.0).collect();
    assert_eq!(
        delivered,
        vec![100, 200, 200, 300],
        "second run delivered (gaps {gaps:?})"
    );
    assert!(gaps.is_empty(), "second run gaps {gaps:?}");

    // A provider that fails every fetch: the whole range is served from the
    // cache, which kept both bars of the shared instant.
    let (bars, gaps) = run(Some(0)).await;
    let delivered: Vec<i64> = bars.iter().map(|b| b.0).collect();
    assert_eq!(
        delivered,
        vec![100, 200, 200, 300],
        "third run, from the cache (gaps {gaps:?})"
    );
    assert!(gaps.is_empty(), "third run gaps {gaps:?}");
}
