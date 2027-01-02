//! [`Datamancer::query`]: what a bounded read's stream yields, how it ends,
//! and what dropping it stops.

#![cfg(feature = "storage-turso")]

mod common;

use std::ops::Range;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc as sync_mpsc};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use async_trait::async_trait;
use common::history::{
    FETCH_FAILURE, FetchLog, NoopLive, RecordingProvider, bar, bars_query, cached_bar, inst, key,
};
use datamancer::storage::{TursoCache, TursoCacheConfig};
use datamancer::{
    BarInterval, CacheCoverage, CacheKey, Control, ControlKind, Datamancer, Error, EventKind,
    GapSpan, HistoricalCache, HistoryRequest, Instrument, Interruption, LiveHandle, MarketEvent,
    PersistenceOptions, Provider, ProviderData, ProviderEvent, ProviderId, Query, QueryRequest,
    ReplayRequest, ReplaySource, STALL_LIMIT, StartError, SubscriptionRef, Surface, SurfaceOutcome,
    Timestamp,
};
use futures::{Stream, StreamExt};
use tokio::sync::{mpsc, oneshot};

/// What a [`ScriptedCache`] does.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Script {
    /// Replays two bars with a `Gap` between them.
    Replays,
    /// Fails to open its replay.
    OpenFails,
    /// Panics when asked for its gaps.
    GapsPanic,
    /// Replays as [`Script::Replays`], then panics.
    ReplayPanics,
    /// Replays as [`Script::Replays`], then fails.
    ReplayFails,
    /// Replays the bars at 4, 5, 9 and 10, whatever range is asked for.
    Oversteps,
}

/// What a [`ScriptedCache`] fails with.
const UNREADABLE: &str = "the file is damaged";

/// A cache that covers what is asked of it, except its `gaps`.
struct ScriptedCache {
    script: Script,
    gaps: Vec<GapSpan>,
}

#[async_trait]
impl HistoricalCache for ScriptedCache {
    async fn lookup(&self, _key: &CacheKey) -> datamancer::Result<Option<CacheCoverage>> {
        unreachable!("a query plans from `gaps`")
    }
    async fn gaps(&self, _key: &CacheKey) -> datamancer::Result<Vec<GapSpan>> {
        assert!(self.script != Script::GapsPanic, "the plan broke");
        Ok(self.gaps.clone())
    }
    async fn store(&self, _key: &CacheKey, _events: &[MarketEvent]) -> datamancer::Result<()> {
        unreachable!("nothing is fetched")
    }
    fn as_replay_source(&self, _key: CacheKey) -> Box<dyn ReplaySource> {
        Box::new(ScriptedReplay(self.script))
    }
}

struct ScriptedReplay(Script);

#[async_trait]
impl ReplaySource for ScriptedReplay {
    async fn open(
        &self,
        _request: ReplayRequest,
    ) -> datamancer::Result<Pin<Box<dyn Stream<Item = datamancer::Result<MarketEvent>> + Send>>>
    {
        if self.0 == Script::OpenFails {
            return Err(Error::Storage(UNREADABLE.to_string()));
        }
        let gap = MarketEvent::Control(Control {
            at: Timestamp(0),
            kind: ControlKind::Gap {
                subscription: SubscriptionRef {
                    instrument: inst(),
                    kind: EventKind::Bar(BarInterval::OneMinute),
                },
                span: None,
            },
        });
        let panics = self.0 == Script::ReplayPanics;
        let mut items = vec![Ok(cached_bar(1, 1.0)), Ok(gap), Ok(cached_bar(2, 2.0))];
        match self.0 {
            Script::ReplayFails => items.push(Err(Error::Storage(UNREADABLE.to_string()))),
            Script::Oversteps => {
                items = [4, 5, 9, 10].map(|ts| Ok(cached_bar(ts, 1.0))).into();
            }
            _ => {}
        }
        let end = futures::stream::poll_fn(move |_| {
            assert!(!panics, "the replay broke");
            Poll::Ready(None)
        });
        Ok(Box::pin(futures::stream::iter(items).chain(end)))
    }
}

/// One item of a query's stream.
type Item = Result<MarketEvent, Error>;

/// Every item of `query`, to the end of its stream.
async fn collect(query: Query) -> Vec<Item> {
    tokio::time::timeout(Duration::from_mins(1), query.collect())
        .await
        .expect("the stream ends")
}

/// The `(source_ts, seq)` of each leading bar of `items`, and the items after
/// them.
fn split(items: &[Item]) -> (Vec<(i64, u64)>, &[Item]) {
    let bars: Vec<_> = items
        .iter()
        .map_while(|item| match item {
            Ok(MarketEvent::Bar(b)) => Some((b.source_ts.0, b.seq.0)),
            _ => None,
        })
        .collect();
    let rest = &items[bars.len()..];
    (bars, rest)
}

/// Whether `items` is the scripted fetch failure and nothing else.
fn is_fetch_failure(items: &[Item]) -> bool {
    matches!(
        items,
        [Err(Error::Provider { provider, message })]
            if provider.as_str() == "rec" && message == FETCH_FAILURE
    )
}

fn uncached(provider: RecordingProvider) -> Datamancer {
    Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .build()
        .unwrap()
}

fn over(provider: RecordingProvider, cache: Arc<TursoCache>) -> Datamancer {
    Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache_arc(cache)
        .build()
        .unwrap()
}

/// A cache in a directory of its own, which must outlive it.
async fn cache() -> (tempfile::TempDir, Arc<TursoCache>) {
    let dir = tempfile::tempdir().unwrap();
    let config = TursoCacheConfig::embedded(dir.path().join("cache.db"));
    (dir, Arc::new(TursoCache::open(config).await.unwrap()))
}

fn asked(fetched: &FetchLog) -> Vec<(i64, i64)> {
    fetched.lock().unwrap().clone()
}

/// Wait, at most a second, until `done`.
async fn within_a_second(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(1), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("not within a second: {what}"));
}

fn five_bars() -> Vec<ProviderData> {
    vec![
        bar(1, 1.0),
        bar(2, 2.0),
        bar(3, 3.0),
        bar(4, 4.0),
        bar(5, 5.0),
    ]
}

#[tokio::test]
async fn a_query_yields_its_range_in_order_then_ends() {
    let (provider, fetched) =
        RecordingProvider::new("rec", vec![bar(1, 1.0), bar(2, 2.0), bar(3, 3.0)]);
    let dm = uncached(provider);
    let query = dm
        .query(bars_query(0, 10, PersistenceOptions::none()))
        .await
        .unwrap();

    let items = collect(query).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1), (3, 2)]);
    assert!(rest.is_empty(), "bars alone: {rest:?}");
    assert_eq!(asked(&fetched), [(0, 10)]);
}

/// A provider may take the end of a range as included, or start early.
#[tokio::test]
async fn a_query_excludes_what_its_provider_sends_outside_the_range() {
    let data = vec![bar(4, 4.0), bar(5, 5.0), bar(9, 9.0), bar(10, 10.0)];
    let (provider, _) = RecordingProvider::new("rec", data);
    let (_dir, cache) = cache().await;
    let dm = over(provider.with_margin(1), cache);
    for persistence in [PersistenceOptions::none(), PersistenceOptions::cached()] {
        let query = dm.query(bars_query(5, 10, persistence)).await.unwrap();
        let items = collect(query).await;
        let (bars, rest) = split(&items);
        assert_eq!(bars, [(5, 0), (9, 1)], "{persistence:?}");
        assert!(rest.is_empty(), "{persistence:?}: {rest:?}");
    }
}

/// The instant where a fetched stretch meets a cached one is the cached
/// one's, whatever the provider sends for it.
#[tokio::test]
async fn a_query_yields_the_first_cached_instant_once() {
    let (_dir, cache) = cache().await;
    cache
        .store(&key(10, 20), &[cached_bar(10, 10.0)])
        .await
        .unwrap();
    let (provider, fetched) = RecordingProvider::new("rec", vec![bar(5, 5.0), bar(10, 10.0)]);
    let dm = over(provider.with_margin(1), cache);
    let query = dm
        .query(bars_query(0, 20, PersistenceOptions::cached()))
        .await
        .unwrap();

    let items = collect(query).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(5, 0), (10, 1)]);
    assert!(rest.is_empty(), "{rest:?}");
    assert_eq!(asked(&fetched), [(0, 10)]);
}

/// A provider with nothing in the range is asked, and a range that holds no
/// instant is not; both end cleanly with no item.
#[tokio::test]
async fn an_empty_range_ends_cleanly_with_no_item() {
    let (provider, fetched) = RecordingProvider::new("rec", Vec::new());
    let dm = uncached(provider);
    let query = dm
        .query(bars_query(0, 10, PersistenceOptions::none()))
        .await
        .unwrap();
    assert!(collect(query).await.is_empty());
    assert_eq!(asked(&fetched), [(0, 10)]);

    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let (_dir, cache) = cache().await;
    let dm = over(provider, cache);
    for persistence in [PersistenceOptions::none(), PersistenceOptions::cached()] {
        let query = dm.query(bars_query(3, 3, persistence)).await.unwrap();
        let items = collect(query).await;
        assert!(items.is_empty(), "{persistence:?}: {items:?}");
        assert!(asked(&fetched).is_empty(), "{persistence:?}");
    }
}

#[tokio::test]
async fn a_fetch_that_fails_at_once_yields_only_its_error() {
    let (provider, _) = RecordingProvider::new("rec", five_bars());
    let dm = uncached(provider.with_fail_at(1));
    let query = dm
        .query(bars_query(0, 10, PersistenceOptions::none()))
        .await
        .unwrap();
    let items = collect(query).await;
    assert!(is_fetch_failure(&items), "{items:?}");

    let (provider, _) = RecordingProvider::new("rec", five_bars());
    let dm = uncached(provider.failing_with(1, |provider| Error::Unauthenticated {
        provider,
        message: "no key".to_string(),
    }));
    let query = dm
        .query(bars_query(0, 10, PersistenceOptions::none()))
        .await
        .unwrap();
    let items = collect(query).await;
    assert!(
        matches!(
            &items[..],
            [Err(Error::Unauthenticated { provider, message })]
                if provider.as_str() == "rec" && message == "no key"
        ),
        "{items:?}"
    );
}

#[tokio::test]
async fn a_fetch_that_fails_part_way_yields_a_prefix_then_its_error() {
    let (provider, _) = RecordingProvider::new("rec", five_bars());
    let dm = uncached(provider.with_fail_at(3));
    let mut query = dm
        .query(bars_query(0, 10, PersistenceOptions::none()))
        .await
        .unwrap();

    let mut items = Vec::new();
    while let Some(item) = query.next().await {
        items.push(item);
    }

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1)]);
    assert!(is_fetch_failure(rest), "{rest:?}");
    assert!(query.next().await.is_none(), "an ended stream stays ended");
}

/// A fetch task that panics answers no error of its own.
#[tokio::test]
async fn a_fetch_that_panics_yields_its_providers_error() {
    let (provider, _) = RecordingProvider::new("rec", five_bars());
    let dm = uncached(provider.failing_with(2, |_| panic!("the fetch panics")));
    let query = dm
        .query(bars_query(0, 10, PersistenceOptions::none()))
        .await
        .unwrap();

    let items = collect(query).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0)]);
    assert!(
        matches!(
            rest,
            [Err(Error::Provider { provider, message })]
                if provider.as_str() == "rec" && message.starts_with("fetch task panicked: ")
        ),
        "{rest:?}"
    );
}

#[tokio::test]
async fn a_failed_fetch_ends_the_query_before_the_cached_rest() {
    let (_dir, cache) = cache().await;
    cache
        .store(&key(0, 10), &[cached_bar(1, 1.0), cached_bar(9, 9.0)])
        .await
        .unwrap();
    cache
        .store(&key(20, 30), &[cached_bar(25, 25.0)])
        .await
        .unwrap();
    let request = || bars_query(0, 30, PersistenceOptions::cached());

    let (provider, fetched) = RecordingProvider::new("rec", vec![bar(15, 15.0)]);
    let dm = over(provider.with_fail_at(10), cache.clone());
    let items = collect(dm.query(request()).await.unwrap()).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (9, 1)]);
    assert!(is_fetch_failure(rest), "{rest:?}");
    assert_eq!(asked(&fetched), [(10, 20)]);

    let (provider, fetched) = RecordingProvider::new("rec", vec![bar(15, 15.0)]);
    let dm = over(provider, cache);
    let items = collect(dm.query(request()).await.unwrap()).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (9, 1), (15, 2), (25, 3)]);
    assert!(rest.is_empty(), "{rest:?}");
    assert_eq!(asked(&fetched), [(10, 20)]);
}

/// The query's task goes with the runtime that ran
/// [`Datamancer::query`], and a consumer outside that runtime is told the
/// range was cut short.
#[test]
fn a_query_whose_runtime_shuts_down_yields_a_prefix_then_an_error() {
    let owner = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (provider, _) = RecordingProvider::new("rec", vec![bar(15, 15.0)]);
    let (provider, _release, _) = provider.gated();
    let (_dir, mut query, delivered) = owner.block_on(async {
        let (dir, cache) = cache().await;
        cache
            .store(&key(0, 10), &[cached_bar(1, 1.0), cached_bar(9, 9.0)])
            .await
            .unwrap();
        let mut query = over(provider, cache)
            .query(bars_query(0, 20, PersistenceOptions::cached()))
            .await
            .unwrap();
        // The cached stretch arrives; the gate holds the rest.
        let delivered = [query.next().await.unwrap(), query.next().await.unwrap()];
        (dir, query, delivered)
    });
    drop(owner);

    let (bars, rest) = split(&delivered);
    assert_eq!(bars, [(1, 0), (9, 1)]);
    assert!(rest.is_empty(), "{rest:?}");
    futures::executor::block_on(async {
        let last = query.next().await;
        assert!(
            is_interrupted(last.as_slice(), Interruption::Cancelled),
            "{last:?}"
        );
        assert!(query.next().await.is_none());
        assert!(query.next().await.is_none(), "an ended stream stays ended");
    });
}

/// Sends one bar once released, then holds its fetch open for ever.
struct OneBarThenHolds {
    release: Mutex<Option<oneshot::Receiver<()>>>,
    /// Told once a fetch is dropped, its sink first.
    stopped: sync_mpsc::Sender<()>,
}

/// A fetch's sink, which tells `stopped` after it has closed.
struct HeldSink {
    sink: Option<mpsc::Sender<ProviderData>>,
    stopped: sync_mpsc::Sender<()>,
}

impl Drop for HeldSink {
    fn drop(&mut self) {
        drop(self.sink.take());
        let _ = self.stopped.send(());
    }
}

#[async_trait]
impl Provider for OneBarThenHolds {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("rec")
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
        sink: mpsc::Sender<ProviderData>,
    ) -> datamancer::Result<()> {
        let held = HeldSink {
            sink: Some(sink),
            stopped: self.stopped.clone(),
        };
        let release = self.release.lock().unwrap().take().expect("one fetch");
        release.await.expect("the test releases the fetch");
        let sink = held.sink.as_ref().expect("open until dropped");
        sink.send(bar(1, 1.0)).await.expect("the query reads");
        std::future::pending().await
    }
}

/// A consumer's waker that stops the thread waking it: it tells `woken`, then
/// waits until `resume` closes. The query's task wakes its consumer as it
/// sends an event, so this holds that task in the middle of a poll.
struct BlockingWaker {
    woken: sync_mpsc::Sender<()>,
    resume: Mutex<sync_mpsc::Receiver<()>>,
}

impl Wake for BlockingWaker {
    fn wake(self: Arc<Self>) {
        let _ = self.woken.send(());
        let _ = self.resume.lock().unwrap().recv();
    }
}

/// Shut a query's two-thread runtime down while the query's task is in the
/// middle of delivering a bar, so that the runtime cancels the fetch first
/// and the task, still in the same poll, finds it cancelled.
fn shut_down_mid_delivery(persistence: PersistenceOptions) {
    let owner = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let (release, released) = oneshot::channel();
    let (stopped, fetch_stopped) = sync_mpsc::channel();
    let provider = OneBarThenHolds {
        release: Mutex::new(Some(released)),
        stopped,
    };
    let (_dir, dm, mut query) = owner.block_on(async {
        let (dir, cache) = cache().await;
        let dm = Datamancer::builder()
            .provider(Box::new(provider))
            .historical_cache_arc(cache)
            .build()
            .unwrap();
        let query = dm.query(bars_query(0, 10, persistence)).await.unwrap();
        (dir, dm, query)
    });

    let (woken, delivering) = sync_mpsc::channel();
    let (resume, resumed) = sync_mpsc::channel();
    let waker = Waker::from(Arc::new(BlockingWaker {
        woken,
        resume: Mutex::new(resumed),
    }));
    let first = Pin::new(&mut query).poll_next(&mut Context::from_waker(&waker));
    assert!(first.is_pending(), "the fetch is held: {first:?}");
    release.send(()).unwrap();
    delivering.recv().unwrap();
    owner.shutdown_background();
    fetch_stopped.recv().unwrap();
    drop(resume);

    let items: Vec<_> = futures::executor::block_on(query.collect());
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0)]);
    assert!(is_interrupted(rest, Interruption::Cancelled), "{rest:?}");
    let snap = dm.snapshot_live();
    assert_eq!(snap.providers[0].surfaces.history, SurfaceOutcome::Unknown);
    assert!(snap.providers[0].notices.is_empty());
}

/// The provider failed at nothing, so the query does not yield an error of
/// its and nothing is held against it.
#[test]
fn a_query_whose_runtime_shuts_down_as_it_delivers_is_interrupted() {
    shut_down_mid_delivery(PersistenceOptions::none());
}

#[test]
fn a_cached_query_whose_runtime_shuts_down_as_it_delivers_is_interrupted() {
    shut_down_mid_delivery(PersistenceOptions::cached());
}

/// Every item of a query of `[0, 10)` over a [`ScriptedCache`] that covers it.
async fn read_scripted(script: Script) -> Vec<Item> {
    read_scripted_over(10, script, Vec::new()).await
}

/// Every item of a query of `[0, to)` over a [`ScriptedCache`] with `gaps`,
/// which asks the provider nothing and holds nothing against it.
async fn read_scripted_over(to: i64, script: Script, gaps: Vec<GapSpan>) -> Vec<Item> {
    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache(Box::new(ScriptedCache { script, gaps }))
        .build()
        .unwrap();
    let query = dm
        .query(bars_query(0, to, PersistenceOptions::cached()))
        .await
        .unwrap();
    let items = collect(query).await;
    assert!(asked(&fetched).is_empty());
    let provider = &dm.snapshot_live().providers[0];
    assert_eq!(provider.surfaces.history, SurfaceOutcome::Unknown);
    assert!(provider.notices.is_empty());
    items
}

/// A cache may take the end of a range as included, or start early.
#[tokio::test]
async fn a_query_excludes_what_its_cache_yields_outside_the_range() {
    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache(Box::new(ScriptedCache {
            script: Script::Oversteps,
            gaps: Vec::new(),
        }))
        .build()
        .unwrap();
    let query = dm
        .query(bars_query(5, 10, PersistenceOptions::cached()))
        .await
        .unwrap();

    let items = collect(query).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(5, 0), (9, 1)]);
    assert!(rest.is_empty(), "{rest:?}");
    assert!(asked(&fetched).is_empty());
}

/// The instant where a cached stretch meets a fetched one is the fetched
/// one's, whatever the cache yields for it.
#[tokio::test]
async fn a_query_yields_the_first_fetched_instant_once() {
    let (provider, fetched) = RecordingProvider::new("rec", vec![bar(10, 10.0), bar(15, 15.0)]);
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache(Box::new(ScriptedCache {
            script: Script::Oversteps,
            gaps: vec![GapSpan::new(Timestamp(10), Timestamp(20))],
        }))
        .build()
        .unwrap();
    let query = dm
        .query(bars_query(0, 20, PersistenceOptions::read_only()))
        .await
        .unwrap();

    let items = collect(query).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(4, 0), (5, 1), (9, 2), (10, 3), (15, 4)]);
    assert!(rest.is_empty(), "{rest:?}");
    assert_eq!(asked(&fetched), [(10, 20)]);
}

/// Whether `items` is the error of a [`ScriptedCache`], and nothing else.
fn is_unreadable(items: &[Item]) -> bool {
    matches!(items, [Err(Error::Storage(message))] if message == UNREADABLE)
}

/// Whether `items` is the error of a query whose own task ended it, and
/// nothing else, and gives `expected` as its cause.
fn is_interrupted(items: &[Item], expected: Interruption) -> bool {
    matches!(items, [Err(Error::QueryInterrupted { cause, .. })] if *cause == expected)
}

/// A stream that just ends says the whole range was delivered, so a query
/// whose own task panics says otherwise.
#[tokio::test]
async fn a_query_whose_cache_panics_as_it_plans_yields_only_an_error() {
    let items = read_scripted(Script::GapsPanic).await;
    assert!(is_interrupted(&items, Interruption::Panicked), "{items:?}");
}

#[tokio::test]
async fn a_query_whose_replay_panics_yields_a_prefix_then_an_error() {
    let items = read_scripted(Script::ReplayPanics).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1)]);
    assert!(is_interrupted(rest, Interruption::Panicked), "{rest:?}");
}

/// A cached stretch that cannot be read is the cache's own error, and the
/// provider is not asked in its place; a control the cache holds is not
/// passed on.
#[tokio::test]
async fn a_query_yields_the_caches_error_and_none_of_its_controls() {
    let items = read_scripted(Script::OpenFails).await;
    assert!(is_unreadable(&items), "{items:?}");

    let items = read_scripted(Script::Replays).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1)]);
    assert!(rest.is_empty(), "{rest:?}");
}

/// A read of the cache that fails part-way is the cache's own error after what
/// it yielded, and the provider is not asked for the rest of the stretch.
#[tokio::test]
async fn a_cached_stretch_that_fails_part_way_yields_a_prefix_then_its_error() {
    let items = read_scripted(Script::ReplayFails).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1)]);
    assert!(is_unreadable(rest), "{rest:?}");
}

/// The provider could serve the hole after the cached stretch, and the cache
/// the stretch after that.
#[tokio::test]
async fn a_cached_stretch_that_fails_part_way_ends_the_query_before_the_rest() {
    let hole = GapSpan::new(Timestamp(10), Timestamp(20));

    let items = read_scripted_over(30, Script::ReplayFails, vec![hole]).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1)]);
    assert!(is_unreadable(rest), "{rest:?}");
}

#[tokio::test]
async fn a_disabled_provider_serves_the_cached_prefix_then_refuses() {
    let (_dir, cache) = cache().await;
    cache
        .store(&key(0, 10), &[cached_bar(1, 1.0), cached_bar(9, 9.0)])
        .await
        .unwrap();
    let (provider, fetched) = RecordingProvider::new("rec", vec![bar(15, 15.0)]);
    let dm = over(provider.disabled(), cache);

    let query = dm
        .query(bars_query(0, 20, PersistenceOptions::cached()))
        .await
        .expect("part of the range is cached");
    let items = collect(query).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (9, 1)]);
    assert!(
        matches!(rest, [Err(Error::ProviderDisabled { provider })] if provider.as_str() == "rec"),
        "{rest:?}"
    );
    assert!(asked(&fetched).is_empty());
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(snap.providers[0].surfaces.history, SurfaceOutcome::Unknown);
    assert!(snap.providers[0].notices.is_empty());
}

/// Assert that a query's last item is its provider's `ProviderDisabled`, and
/// that the provider was asked nothing and records nothing.
fn assert_not_asked(dm: &Datamancer, fetched: &FetchLog, last: Option<&Item>) {
    let fetched = asked(fetched);
    let provider = &dm.snapshot_live().providers[0];
    assert!(
        matches!(last, Some(Err(Error::ProviderDisabled { provider })) if provider.as_str() == "rec")
            && fetched.is_empty()
            && provider.surfaces.history == SurfaceOutcome::Unknown
            && provider.notices.is_empty(),
        "last: {last:?}, asked: {fetched:?}, provider: {provider:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_provider_disabled_during_the_cached_prefix_is_not_asked() {
    /// Twice the stream's buffer, so an unread query waits inside its cached
    /// stretch.
    const CACHED: i64 = 2 * 1024;
    let (_dir, cache) = cache().await;
    let bars: Vec<_> = (0..CACHED).map(|ts| cached_bar(ts, 1.0)).collect();
    cache.store(&key(0, CACHED), &bars).await.unwrap();
    let (provider, fetched) = RecordingProvider::new("rec", Vec::new());
    let disabled = provider.disabled_switch();
    let dm = over(provider, cache);
    let query = dm
        .query(bars_query(0, CACHED + 10, PersistenceOptions::cached()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_mins(1)).await;
    disabled.store(true, Ordering::SeqCst);

    let items = collect(query).await;

    assert_eq!(items.len(), usize::try_from(CACHED).unwrap() + 1);
    assert_not_asked(&dm, &fetched, items.last());
}

#[tokio::test]
async fn a_provider_disabled_before_an_uncached_query_starts_is_not_asked() {
    let (provider, fetched) = RecordingProvider::new("rec", Vec::new());
    let disabled = provider.disabled_switch();
    let dm = uncached(provider);
    // The query's task does not run before this test next waits.
    let query = dm
        .query(bars_query(0, 10, PersistenceOptions::none()))
        .await
        .unwrap();
    disabled.store(true, Ordering::SeqCst);

    let items = collect(query).await;

    assert_eq!(items.len(), 1, "{items:?}");
    assert_not_asked(&dm, &fetched, items.last());
}

#[tokio::test]
async fn a_fetch_refused_as_disabled_ends_a_query_as_a_disabled_provider_does() {
    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let dm = uncached(provider.failing_with(2, |_| Error::ProviderDisabled {
        provider: ProviderId::from_static("inner"),
    }));
    let query = dm
        .query(bars_query(0, 10, PersistenceOptions::none()))
        .await
        .unwrap();

    let items = collect(query).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0)]);
    assert!(
        matches!(rest, [Err(Error::ProviderDisabled { provider })] if provider.as_str() == "rec"),
        "{rest:?}"
    );
    assert_eq!(asked(&fetched), [(0, 10)]);
    let provider = &dm.snapshot_live().providers[0];
    assert_eq!(provider.surfaces.history, SurfaceOutcome::Unknown);
    assert!(provider.notices.is_empty(), "{:?}", provider.notices);
}

#[tokio::test]
async fn a_failed_query_is_a_notice_and_a_failing_history_surface() {
    let (provider, _) = RecordingProvider::new("rec", five_bars());
    let dm = uncached(provider.with_fail_at(3));
    let query = dm
        .query(bars_query(0, 10, PersistenceOptions::none()))
        .await
        .unwrap();
    let items = collect(query).await;
    assert!(is_fetch_failure(split(&items).1), "{items:?}");

    let snap = dm.snapshot().await.unwrap();
    let provider = &snap.providers[0];
    assert!(
        matches!(
            &provider.surfaces.history,
            SurfaceOutcome::Failing { error, .. } if error == FETCH_FAILURE
        ),
        "{:?}",
        provider.surfaces
    );
    let notices: Vec<_> = provider.notices.iter().map(|n| n.text.as_str()).collect();
    assert_eq!(notices, [FETCH_FAILURE]);
}

#[tokio::test]
async fn a_failed_fetch_claims_its_confirmed_prefix() {
    let (_dir, cache) = cache().await;
    let request = || bars_query(0, 10, PersistenceOptions::cached());

    let (provider, _) = RecordingProvider::new("rec", five_bars());
    let dm = over(provider.with_fail_at(3), cache.clone());
    let items = collect(dm.query(request()).await.unwrap()).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1)]);
    assert!(is_fetch_failure(rest), "{rest:?}");

    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let dm = over(provider, cache);
    let items = collect(dm.query(request()).await.unwrap()).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1), (3, 2), (4, 3), (5, 4)]);
    assert!(rest.is_empty(), "{rest:?}");
    // The last instant received may have been cut short, so it is asked for
    // again.
    assert_eq!(asked(&fetched), [(2, 10)]);
}

/// The wall clock, moved by `offset` seconds.
fn seconds_from_now(offset: i64) -> i64 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    i64::try_from(now.as_nanos()).unwrap() + offset * 1_000_000_000
}

/// The `(source_ts, close)` of each bar a cached query of `[from, to)` yields
/// when the provider holds `data`, and what the provider was asked for.
async fn cached_bars(
    cache: &Arc<TursoCache>,
    data: Vec<ProviderData>,
    (from, to): (i64, i64),
) -> (Vec<(i64, f64)>, Vec<(i64, i64)>) {
    let (provider, fetched) = RecordingProvider::new("rec", data);
    let request = bars_query(from, to, PersistenceOptions::cached());
    let query = over(provider, cache.clone()).query(request).await.unwrap();
    let bars = collect(query)
        .await
        .into_iter()
        .map(|item| match item {
            Ok(MarketEvent::Bar(b)) => (b.source_ts.0, b.close.to_f64()),
            other => panic!("not a bar: {other:?}"),
        })
        .collect();
    (bars, asked(&fetched))
}

#[tokio::test]
async fn a_query_ending_now_asks_again_for_what_history_lacked() {
    let (_dir, cache) = cache().await;
    let [from, old, late, now] = [-3600, -600, -5, 0].map(seconds_from_now);
    let range = (from, now);

    let (bars, _) = cached_bars(&cache, vec![bar(old, 1.0)], range).await;
    assert_eq!(bars, [(old, 1.0)]);

    let (bars, fetched) = cached_bars(&cache, vec![bar(old, 1.0), bar(late, 2.0)], range).await;
    assert_eq!(bars, [(old, 1.0), (late, 2.0)]);
    let [(asked_from, asked_to)] = fetched[..] else {
        panic!("one fetch: {fetched:?}");
    };
    assert!((old + 1..late).contains(&asked_from), "{asked_from}");
    assert_eq!(asked_to, now);
}

/// The range is over, but the last bar that opened in it is not.
#[tokio::test]
async fn a_bar_still_forming_is_not_kept() {
    let (_dir, cache) = cache().await;
    let [from, forming, to] = [-3600, -5, -2].map(seconds_from_now);
    let range = (from, to);

    let (bars, _) = cached_bars(&cache, vec![bar(forming, 1.0)], range).await;
    assert_eq!(bars, [(forming, 1.0)]);
    let (bars, _) = cached_bars(&cache, vec![bar(forming, 2.0)], range).await;
    assert_eq!(bars, [(forming, 2.0)]);
}

#[tokio::test]
async fn a_settled_range_is_fetched_once() {
    let (_dir, cache) = cache().await;
    let old = seconds_from_now(-1800);
    let range = (seconds_from_now(-3600), seconds_from_now(-600));

    for fetches in [vec![range], vec![]] {
        let (bars, fetched) = cached_bars(&cache, vec![bar(old, 1.0)], range).await;
        assert_eq!(bars, [(old, 1.0)]);
        assert_eq!(fetched, fetches);
    }
}

/// A refresh that reaches now replaces all that was settled in its range: the
/// last bar it got is restated, and one the provider withdrew after it is gone.
#[tokio::test]
async fn a_refresh_ending_now_replaces_the_settled_bars_it_passes() {
    let (_dir, cache) = cache().await;
    let [from, a, b, c, settled, now] = [-3600, -1800, -1500, -1200, -600, 0].map(seconds_from_now);
    let before = vec![bar(a, 100.0), bar(b, 100.0), bar(c, 100.0)];
    cached_bars(&cache, before, (from, settled)).await;

    let after = vec![bar(a, 50.0), bar(b, 50.0)];
    let (provider, _) = RecordingProvider::new("rec", after.clone());
    let refresh = bars_query(from, now, PersistenceOptions::refresh());
    collect(over(provider, cache.clone()).query(refresh).await.unwrap()).await;

    let (bars, fetched) = cached_bars(&cache, after, (from, settled)).await;
    assert_eq!(bars, [(a, 50.0), (b, 50.0)]);
    assert_eq!(fetched, []);
}

/// The confirmed prefix ends at the last instant delivered, not at one
/// dropped for lying past the range.
#[tokio::test]
async fn a_failed_fetch_claims_nothing_for_what_it_sent_outside_the_range() {
    let (_dir, cache) = cache().await;
    let request = || bars_query(0, 10, PersistenceOptions::cached());
    let data = || vec![bar(5, 5.0), bar(10, 10.0), bar(11, 11.0)];

    let (provider, _) = RecordingProvider::new("rec", data());
    let dm = over(provider.with_margin(2).with_fail_at(11), cache.clone());
    let items = collect(dm.query(request()).await.unwrap()).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(5, 0)]);
    assert!(is_fetch_failure(rest), "{rest:?}");

    let (provider, fetched) = RecordingProvider::new("rec", data());
    let dm = over(provider, cache);
    let items = collect(dm.query(request()).await.unwrap()).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(5, 0)]);
    assert!(rest.is_empty(), "{rest:?}");
    assert_eq!(asked(&fetched), [(5, 10)]);
}

#[tokio::test]
async fn query_refuses_what_admission_refuses() {
    let none = PersistenceOptions::none();
    let nobody = |from, to| {
        QueryRequest::new(
            Instrument::from_static(ProviderId::from_static("nobody"), "AAPL"),
            EventKind::Bar(BarInterval::OneMinute),
            Timestamp(from),
            Timestamp(to),
        )
    };
    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let dm = uncached(provider);

    // The range is judged before the provider is looked for.
    let refused = dm.query(nobody(10, 0)).await;
    assert!(
        matches!(
            refused,
            Err(Error::InvertedRange {
                from: Timestamp(10),
                to: Timestamp(0)
            })
        ),
        "{refused:?}"
    );
    let refused = dm.query(nobody(0, 10)).await;
    assert!(
        matches!(&refused, Err(Error::UnknownProvider(id)) if id.as_str() == "nobody"),
        "{refused:?}"
    );
    let refused = dm
        .query(bars_query(0, 10, PersistenceOptions::cached()))
        .await;
    assert!(
        matches!(refused, Err(Error::PersistenceRequired)),
        "{refused:?}"
    );
    assert!(asked(&fetched).is_empty());

    let (provider, _) = RecordingProvider::new("rec", five_bars());
    let refused = uncached(provider.live_only())
        .query(bars_query(0, 10, none))
        .await;
    assert!(
        matches!(
            &refused,
            Err(Error::UnsupportedEventKind { surface: Surface::History, instrument, .. })
                if *instrument == inst()
        ),
        "{refused:?}"
    );

    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let refused = uncached(provider.disabled())
        .query(bars_query(0, 10, none))
        .await;
    assert!(
        matches!(refused, Err(Error::ProviderDisabled { .. })),
        "{refused:?}"
    );
    assert!(asked(&fetched).is_empty());
}

#[tokio::test(start_paused = true)]
async fn dropping_a_query_stops_its_fetch() {
    let (_dir, cache) = cache().await;
    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let (provider, release, stopped) = provider.gated();
    let dm = over(provider, cache);
    let request = |persistence| bars_query(0, 10, persistence);

    let uncached = dm.query(request(PersistenceOptions::none())).await.unwrap();
    within_a_second("the uncached fetch starts", || asked(&fetched).len() == 1).await;
    drop(uncached);
    within_a_second("the uncached fetch stops", || {
        stopped.load(Ordering::SeqCst) == 1
    })
    .await;

    let cached = dm
        .query(request(PersistenceOptions::cached()))
        .await
        .unwrap();
    within_a_second("the cached fetch starts", || asked(&fetched).len() == 2).await;
    drop(cached);
    within_a_second("the cached fetch stops", || {
        stopped.load(Ordering::SeqCst) == 2
    })
    .await;

    // The dropped query's fetch slot is free: the next one fetches.
    let next = dm
        .query(request(PersistenceOptions::cached()))
        .await
        .unwrap();
    within_a_second("the next fetch starts", || asked(&fetched).len() == 3).await;
    release.send(true).unwrap();
    let items = collect(next).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars.len(), 5);
    assert!(rest.is_empty(), "{rest:?}");
}

#[tokio::test(start_paused = true)]
async fn a_query_dropped_while_queued_for_the_fetch_slot_leaves_the_queue() {
    let (_dir, cache) = cache().await;
    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let (provider, release, stopped) = provider.gated();
    let dm = over(provider, cache);
    let request = || bars_query(0, 10, PersistenceOptions::cached());

    let holder = dm.query(request()).await.unwrap();
    within_a_second("the holder's fetch starts", || asked(&fetched).len() == 1).await;
    let queued = dm.query(request()).await.unwrap();
    let kept = dm.query(request()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(queued);
    tokio::time::sleep(Duration::from_millis(100)).await;
    release.send(true).unwrap();

    for query in [holder, kept] {
        let items = collect(query).await;
        let (bars, rest) = split(&items);
        assert_eq!(bars, [(1, 0), (2, 1), (3, 2), (4, 3), (5, 4)]);
        assert!(rest.is_empty(), "{rest:?}");
    }
    assert_eq!(asked(&fetched), [(0, 10)], "one fetch served both");
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(
        snap.providers[0].history_fetch_coalesced, 1,
        "the kept query alone took its turn at the slot"
    );
    assert_eq!(
        stopped.load(Ordering::SeqCst),
        0,
        "the holder's fetch ran on"
    );
}

/// Dropped with its buffer full, a query is waiting to send, not to receive.
#[tokio::test(start_paused = true)]
async fn dropping_a_query_with_a_full_buffer_stops_its_fetch() {
    // More than the stream's buffer and the fetch's own hold together.
    const BARS: i64 = 3 * 1024;
    let (_dir, cache) = cache().await;
    let data = (0..BARS).map(|ts| bar(ts, 1.0)).collect();
    let (provider, fetched) = RecordingProvider::new("rec", data);
    let (provider, release, stopped) = provider.gated();
    release.send(true).unwrap();
    let dm = over(provider, cache);
    let request = || bars_query(0, BARS, PersistenceOptions::cached());

    let unread = dm.query(request()).await.unwrap();
    // Long enough to fill the buffer, and short of the stall limit, so the
    // query still holds its fetch slot.
    tokio::time::sleep(STALL_LIMIT / 2).await;
    assert_eq!(asked(&fetched).len(), 1);
    assert_eq!(stopped.load(Ordering::SeqCst), 0);
    let before = dm.snapshot().await.unwrap();
    assert_eq!(
        before.providers[0].surfaces.history,
        SurfaceOutcome::Unknown,
        "the fetch is held, not finished"
    );
    drop(unread);
    within_a_second("the fetch stops", || stopped.load(Ordering::SeqCst) == 1).await;

    // The dropped query's fetch slot is free: the next one fetches.
    let items = collect(dm.query(request()).await.unwrap()).await;
    let (bars, rest) = split(&items);
    assert_eq!(bars.len(), usize::try_from(BARS).unwrap());
    assert!(rest.is_empty(), "{rest:?}");
    assert_eq!(asked(&fetched).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_slow_consumer_holds_the_fetch_and_loses_nothing() {
    // Three times the stream's buffer, and more than it and the fetch's own
    // buffer hold together.
    const BARS: i64 = 3 * 1024;
    let data = (0..BARS).map(|ts| bar(ts, 1.0)).collect();
    let (provider, _) = RecordingProvider::new("rec", data);
    let dm = uncached(provider);
    let query = dm
        .query(bars_query(0, BARS, PersistenceOptions::none()))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_mins(1)).await;
    let before = dm.snapshot().await.unwrap();
    assert_eq!(
        before.providers[0].surfaces.history,
        SurfaceOutcome::Unknown,
        "the fetch is held, not finished"
    );

    let items = collect(query).await;

    let (bars, rest) = split(&items);
    assert!(rest.is_empty(), "{rest:?}");
    let expected: Vec<_> = (0..BARS).map(|ts| (ts, ts.unsigned_abs())).collect();
    assert_eq!(bars, expected);
}

/// Three times a query's buffer, and more than it and the fetch's own buffer
/// hold together: a query of this many bars, left unread, waits for room.
const MORE_THAN_BUFFERED: i64 = 3 * 1024;

/// A cached query of [`MORE_THAN_BUFFERED`] bars.
fn long_request() -> QueryRequest {
    bars_query(0, MORE_THAN_BUFFERED, PersistenceOptions::cached())
}

/// A provider of every bar [`long_request`] asks for, over `cache`.
fn over_long_range(cache: Arc<TursoCache>) -> (Datamancer, FetchLog) {
    let data = (0..MORE_THAN_BUFFERED).map(|ts| bar(ts, 1.0)).collect();
    let (provider, fetched) = RecordingProvider::new("rec", data);
    (over(provider, cache), fetched)
}

/// Two queries of [`long_request`], the first with the fetch slot and the
/// second waiting for it.
async fn holder_and_waiter(dm: &Datamancer, fetched: &FetchLog) -> (Query, Query) {
    let holder = dm.query(long_request()).await.unwrap();
    within_a_second("the holder's fetch starts", || asked(fetched).len() == 1).await;
    let waiter = dm.query(long_request()).await.unwrap();
    (holder, waiter)
}

/// Assert that `items` is the whole range of [`long_request`], in order.
fn assert_whole_long_range(items: &[Item]) {
    let (bars, rest) = split(items);
    assert!(rest.is_empty(), "{rest:?}");
    let expected: Vec<_> = (0..MORE_THAN_BUFFERED)
        .map(|ts| (ts, ts.unsigned_abs()))
        .collect();
    assert_eq!(bars, expected);
}

/// One task reads the query that waits before the one it waits for.
#[tokio::test(start_paused = true)]
async fn identical_queries_read_in_the_reverse_order_both_finish() {
    let (_dir, cache) = cache().await;
    let (dm, fetched) = over_long_range(cache);
    let (first, second) = holder_and_waiter(&dm, &fetched).await;

    assert_whole_long_range(&collect(second).await);
    assert_whole_long_range(&collect(first).await);
}

#[tokio::test(start_paused = true)]
async fn a_cached_query_unread_past_the_stall_limit_loses_nothing() {
    let (_dir, cache) = cache().await;
    let (dm, fetched) = over_long_range(cache);
    let query = dm.query(long_request()).await.unwrap();
    tokio::time::sleep(STALL_LIMIT * 3).await;

    assert_whole_long_range(&collect(query).await);
    assert_eq!(asked(&fetched).len(), 1);
}

/// Each query fetches and stores the range, the unread one last.
#[tokio::test(start_paused = true)]
async fn queries_that_overlap_after_a_stall_store_the_range_once() {
    let (_dir, cache) = cache().await;
    let (dm, fetched) = over_long_range(cache.clone());
    let (unread, reader) = holder_and_waiter(&dm, &fetched).await;
    let whole = key(0, MORE_THAN_BUFFERED);

    for query in [reader, unread] {
        assert_whole_long_range(&collect(query).await);
        assert_eq!(asked(&fetched).len(), 2, "each query fetched");
        assert!(cache.gaps(&whole).await.unwrap().is_empty());
        let catalog = cache.catalog().await.unwrap();
        assert_eq!(catalog.len(), 1);
        assert_eq!(
            catalog[0].segments,
            [GapSpan::new(Timestamp(0), Timestamp(MORE_THAN_BUFFERED))]
        );
        assert_eq!(catalog[0].event_count, MORE_THAN_BUFFERED.unsigned_abs());
    }

    let replayed = dm.query(long_request()).await.unwrap();
    assert_whole_long_range(&collect(replayed).await);
    assert_eq!(asked(&fetched).len(), 2, "the replay is the cache's");
}

/// The stall limit bounds one wait for room, not the whole of a slow read.
#[tokio::test(start_paused = true)]
async fn a_query_read_within_the_stall_limit_shares_its_fetch() {
    let (_dir, cache) = cache().await;
    let (dm, fetched) = over_long_range(cache);
    let (mut slow, waiter) = holder_and_waiter(&dm, &fetched).await;

    let mut items = Vec::new();
    for _ in 0..3 {
        tokio::time::sleep(STALL_LIMIT * 9 / 10).await;
        items.push(slow.next().await.unwrap());
    }
    items.extend(collect(slow).await);

    assert_whole_long_range(&items);
    assert_whole_long_range(&collect(waiter).await);
    assert_eq!(asked(&fetched).len(), 1, "one fetch served both");
}

/// A runtime built without `enable_time`, on which a timer panics.
fn runtime_without_time() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

/// Read five fetched bars on a [`runtime_without_time`].
fn assert_reads_without_time(persistence: PersistenceOptions) {
    let items: Vec<Item> = runtime_without_time().block_on(async {
        let (_dir, cache) = cache().await;
        let (provider, _) = RecordingProvider::new("rec", five_bars());
        let query = over(provider, cache)
            .query(bars_query(0, 10, persistence))
            .await
            .unwrap();
        query.collect().await
    });
    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1), (3, 2), (4, 3), (5, 4)]);
    assert!(rest.is_empty(), "{rest:?}");
}

#[test]
fn a_cached_query_whose_reader_keeps_up_needs_no_timer() {
    assert_reads_without_time(PersistenceOptions::cached());
}

#[test]
fn a_refresh_query_needs_no_timer() {
    assert_reads_without_time(PersistenceOptions::refresh());
}

/// The wait for room that the stall limit bounds is the one that takes a
/// timer.
#[test]
fn a_cached_query_that_waits_for_room_without_a_timer_is_interrupted() {
    let items: Vec<Item> = runtime_without_time().block_on(async {
        let (_dir, cache) = cache().await;
        let (dm, _) = over_long_range(cache);
        let tasks = || {
            tokio::runtime::Handle::current()
                .metrics()
                .num_alive_tasks()
        };
        let idle = tasks();
        let query = dm.query(long_request()).await.unwrap();
        assert!(tasks() > idle, "the query runs as a task");
        let give_up = std::time::Instant::now() + Duration::from_secs(10);
        while tasks() > idle {
            assert!(std::time::Instant::now() < give_up, "the query ends unread");
            tokio::task::yield_now().await;
        }
        query.collect().await
    });

    let (bars, rest) = split(&items);
    assert!(!bars.is_empty(), "the buffered events come first");
    let prefix: Vec<_> = (0..).zip(0..).take(bars.len()).collect();
    assert_eq!(bars, prefix);
    assert!(is_interrupted(rest, Interruption::Panicked), "{rest:?}");
}

#[tokio::test]
async fn two_queries_of_one_pair_run_independently() {
    let (provider, _) = RecordingProvider::new("rec", vec![bar(1, 1.0), bar(2, 2.0)]);
    let dm = uncached(provider);
    let request = || bars_query(0, 10, PersistenceOptions::none());
    let first = dm.query(request()).await.unwrap();
    let second = dm.query(request()).await.unwrap();

    for query in [second, first] {
        let items = collect(query).await;
        let (bars, rest) = split(&items);
        assert_eq!(bars, [(1, 0), (2, 1)]);
        assert!(rest.is_empty(), "{rest:?}");
    }
}

/// What the reads of a [`CoverageUnreadable`] cache fail with.
const DAMAGED: &str = "the coverage is damaged";

/// Holds what `inner` holds, but fails the coverage reads in `unreadable`,
/// counted from 0.
struct CoverageUnreadable {
    inner: Arc<TursoCache>,
    reads: AtomicUsize,
    unreadable: Range<usize>,
    /// A provider's switch, and the coverage read which sets it.
    parks: Option<(usize, Arc<AtomicBool>)>,
}

#[async_trait]
impl HistoricalCache for CoverageUnreadable {
    async fn lookup(&self, key: &CacheKey) -> datamancer::Result<Option<CacheCoverage>> {
        self.inner.lookup(key).await
    }
    async fn gaps(&self, key: &CacheKey) -> datamancer::Result<Vec<GapSpan>> {
        let read = self.reads.fetch_add(1, Ordering::SeqCst);
        if let Some((at, parks)) = &self.parks
            && read == *at
        {
            parks.store(true, Ordering::SeqCst);
        }
        if self.unreadable.contains(&read) {
            return Err(Error::Storage(DAMAGED.to_string()));
        }
        self.inner.gaps(key).await
    }
    async fn store(&self, key: &CacheKey, events: &[MarketEvent]) -> datamancer::Result<()> {
        self.inner.store(key, events).await
    }
    fn as_replay_source(&self, key: CacheKey) -> Box<dyn ReplaySource> {
        self.inner.as_replay_source(key)
    }
}

/// The items of a cached query of `[0, 10)` over a [`CoverageUnreadable`] cache
/// which holds `[0, 5)`.
async fn read_unreadable(
    provider: RecordingProvider,
    unreadable: Range<usize>,
    parks: Option<(usize, Arc<AtomicBool>)>,
) -> Vec<Item> {
    let (_dir, inner) = cache().await;
    inner
        .store(&key(0, 5), &[cached_bar(1, 1.0)])
        .await
        .unwrap();
    let cache = CoverageUnreadable {
        inner,
        reads: AtomicUsize::new(0),
        unreadable,
        parks,
    };
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(provider))
        .historical_cache(Box::new(cache))
        .build()
        .unwrap();
    let query = dm
        .query(bars_query(0, 10, PersistenceOptions::cached()))
        .await
        .unwrap();
    collect(query).await
}

/// [`read_unreadable`] with a provider which is disabled from the start, or as
/// a read fails, and is not asked.
async fn read_unreadable_parked(readable: usize, from_the_start: bool) -> Vec<Item> {
    let (mut provider, fetched) = RecordingProvider::new("rec", five_bars());
    if from_the_start {
        provider = provider.disabled();
    }
    let parks = Some((readable, provider.disabled_switch()));
    let items = read_unreadable(provider, readable..usize::MAX, parks).await;
    assert!(asked(&fetched).is_empty());
    items
}

#[tokio::test(start_paused = true)]
async fn an_unreadable_coverage_with_a_disabled_provider_is_the_caches_error() {
    // The coverage is unreadable as the query plans, then only once it holds
    // the fetch slot.
    for (readable, from_the_start) in [(0, true), (1, false)] {
        let items = read_unreadable_parked(readable, from_the_start).await;

        assert!(
            matches!(&items[..], [Err(Error::Storage(message))] if message == DAMAGED),
            "readable {readable}: {items:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn an_unreadable_coverage_with_an_enabled_provider_is_fetched_whole() {
    let (provider, fetched) = RecordingProvider::new("rec", five_bars());

    let items = read_unreadable(provider, 0..usize::MAX, None).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0), (2, 1), (3, 2), (4, 3), (5, 4)]);
    assert!(rest.is_empty(), "{rest:?}");
    assert_eq!(asked(&fetched), [(0, 10)]);
}

#[tokio::test(start_paused = true)]
async fn an_unreadable_coverage_with_a_refused_fetch_is_provider_disabled() {
    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let provider = provider.failing_with(1, |_| Error::ProviderDisabled {
        provider: ProviderId::from_static("inner"),
    });

    let items = read_unreadable(provider, 0..usize::MAX, None).await;

    assert!(
        matches!(&items[..], [Err(Error::ProviderDisabled { provider })] if provider.as_str() == "rec"),
        "{items:?}"
    );
    assert_eq!(asked(&fetched), [(0, 10)]);
}

/// The first coverage read fails. The one under the fetch slot succeeds, so the
/// cached stretch is served and the parked provider is what ends the query.
#[tokio::test(start_paused = true)]
async fn a_coverage_read_under_the_slot_replaces_an_earlier_failure() {
    let (provider, fetched) = RecordingProvider::new("rec", five_bars());
    let parks = Some((1, provider.disabled_switch()));

    let items = read_unreadable(provider, 0..1, parks).await;

    let (bars, rest) = split(&items);
    assert_eq!(bars, [(1, 0)]);
    assert!(
        matches!(rest, [Err(Error::ProviderDisabled { provider })] if provider.as_str() == "rec"),
        "{rest:?}"
    );
    assert!(asked(&fetched).is_empty());
}
