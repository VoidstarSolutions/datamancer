//! A snapshot taken while a provider ends a subscription a client holds.

use std::sync::{Arc, Barrier};
use std::time::Duration;

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::{
    CloseError, Datamancer, EventKind, Instrument, LiveHandle, LiveScope, LiveSubscription,
    PersistenceOptions, Provider, ProviderData, ProviderEvent, ProviderId, Result, StartError,
    SubscribeError, SubscriptionState,
};
use datamancer_core::HistoryRequest;
use tokio::sync::{Mutex, mpsc};

struct EndableProvider {
    sink: Arc<Mutex<Option<mpsc::Sender<ProviderEvent>>>>,
}

struct EndableHandle;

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
        *self.sink.lock().await = Some(sink);
        Ok(Box::new(EndableHandle))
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
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for EndableHandle {
    async fn close(self: Box<Self>) -> Result<(), CloseError> {
        Ok(())
    }
}

fn aapl() -> Instrument {
    Instrument::new(ProviderId::from_static("fake"), "AAPL").unwrap()
}

/// What the watchers saw across their snapshots.
#[derive(Default)]
struct Seen {
    /// Snapshots that did not list the held session.
    missing: usize,
    /// Snapshots whose only listed session read `Ended` while the provider
    /// still counted it as requested.
    ended_but_requested: usize,
}

/// Threads taking snapshots at once while the provider ends the pair.
const WATCHERS: usize = 3;

/// The longest a round waits for a snapshot it expects.
const ROUND_LIMIT: Duration = Duration::from_secs(10);

/// One snapshot's reading of the held pair: its listed entries' states and
/// the provider's count of requested subscriptions.
fn read(dm: &Datamancer) -> (Vec<SubscriptionState>, u32) {
    let snap = dm.snapshot_live();
    let states = snap
        .authoritative_sessions
        .iter()
        .filter(|s| s.instrument == aapl() && s.kind == EventKind::Trade)
        .map(|s| s.state)
        .collect();
    let requested = snap
        .providers
        .iter()
        .find(|p| p.provider == ProviderId::from_static("fake"))
        .unwrap()
        .active_subscriptions;
    (states, requested)
}

/// Snapshot `dm` until one reads the end settled (the held session listed,
/// `Ended`, and nothing requested), tallying what each snapshot before it
/// got wrong.
fn watch(dm: &Datamancer) -> Seen {
    let mut seen = Seen::default();
    let deadline = std::time::Instant::now() + ROUND_LIMIT;
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "the end never settled"
        );
        let (states, requested) = read(dm);
        if states.is_empty() {
            seen.missing += 1;
        } else if states.iter().all(|s| *s == SubscriptionState::Ended) {
            if requested == 0 {
                return seen;
            }
            seen.ended_but_requested += 1;
        }
    }
}

/// Open `rounds` times a pair a client holds, end it from the provider, and
/// take snapshots on other threads throughout, each until the end settles.
async fn snapshots_around_ends(rounds: usize) -> Seen {
    let mut seen = Seen::default();
    for _ in 0..rounds {
        let sink = Arc::new(Mutex::new(None));
        let dm = Arc::new(
            Datamancer::builder()
                .provider(Box::new(EndableProvider { sink: sink.clone() }))
                .build()
                .unwrap(),
        );
        let client = dm.client_session();
        let _events = client.take_events().await.unwrap();
        client
            .subscribe(
                aapl(),
                EventKind::Trade,
                LiveScope::unseeded(),
                PersistenceOptions::default(),
            )
            .await
            .unwrap();
        let provider_sink = sink.lock().await.take().expect("live started");
        provider_sink.send(ProviderEvent::Connected).await.unwrap();
        provider_sink
            .send(ProviderEvent::Subscription { active: true })
            .await
            .unwrap();
        tokio::time::timeout(ROUND_LIMIT, async {
            while !read(&dm)
                .0
                .iter()
                .any(|s| matches!(s, SubscriptionState::Up { .. }))
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the subscription never came up");

        let ready = Arc::new(Barrier::new(WATCHERS + 1));
        let watchers: Vec<_> = (0..WATCHERS)
            .map(|_| {
                let dm = Arc::clone(&dm);
                let ready = Arc::clone(&ready);
                std::thread::spawn(move || {
                    ready.wait();
                    watch(&dm)
                })
            })
            .collect();
        ready.wait();
        provider_sink
            .send(ProviderEvent::Subscription { active: false })
            .await
            .unwrap();
        for watcher in watchers {
            let round = watcher.join().unwrap();
            seen.missing += round.missing;
            seen.ended_but_requested += round.ended_but_requested;
        }
        drop(client);
    }
    seen
}

/// `ProviderSnapshot::active_subscriptions`: "Live `(instrument, kind)`
/// substreams currently requested from this provider: its pairs' current
/// authoritative sessions at assembly, not one whose subscription the
/// provider ended, even while clients hold it."
///
/// A snapshot whose one session of the provider reads `Ended` counts it
/// requested all the same, so health reads the provider connected, not
/// `Idle`, beside its one stream that has ended.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_snapshot_counts_a_session_it_reads_ended_as_requested() {
    let seen = snapshots_around_ends(200).await;
    assert_eq!(
        seen.ended_but_requested, 0,
        "snapshots reading the provider's only session ended yet requested"
    );
}

/// `SystemSnapshot::authoritative_sessions`: "any session whose provider
/// ended its subscription (reading `Ended`) for as long as clients still
/// hold it".
///
/// A client holds the pair throughout; a snapshot taken as its provider
/// ends it must still list it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_snapshot_lists_a_held_session_as_its_provider_ends_it() {
    let seen = snapshots_around_ends(200).await;
    assert_eq!(seen.missing, 0, "snapshots missing the held session");
}
