//! A pair the client held whose shared session has ended, with the end not
//! yet read from the client's stream: after the session is gone, and in the
//! window while it still waits on the provider's release.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::{
    CloseError, ControlKind, Datamancer, Error, EventKind, Instrument, LiveHandle, LiveScope,
    LiveSubscription, MarketEvent, PersistenceOptions, Price, Provider, ProviderData,
    ProviderEvent, ProviderId, ProviderTrade, Result, StartError, SubscribeError, Subscribed,
    Timestamp,
};
use datamancer_core::HistoryRequest;
use futures::{Stream, StreamExt};
use tokio::sync::{Mutex, Notify, mpsc};

/// A provider whose one live stream the test can end.
struct EndableProvider {
    sink: Arc<Mutex<Option<mpsc::Sender<ProviderEvent>>>>,
    /// How many times the provider was asked to release (close).
    releases: Arc<AtomicUsize>,
    /// How many of those releases have finished.
    closes: Arc<AtomicUsize>,
    /// When set, the subscription's close waits for this before it finishes.
    gate: Option<Arc<Notify>>,
}

struct EndableHandle {
    releases: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
    gate: Option<Arc<Notify>>,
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
        *self.sink.lock().await = Some(sink);
        Ok(Box::new(EndableHandle {
            releases: self.releases.clone(),
            closes: self.closes.clone(),
            gate: self.gate.clone(),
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
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for EndableHandle {
    async fn close(self: Box<Self>) -> Result<(), CloseError> {
        self.releases.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.gate {
            gate.notified().await;
        }
        self.closes.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

fn aapl() -> Instrument {
    Instrument::new(ProviderId::from_static("fake"), "AAPL").unwrap()
}

fn trade(ts: i64) -> ProviderEvent {
    ProviderEvent::Data(ProviderData::Trade(ProviderTrade {
        instrument: aapl(),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        price: Price::from_f64_round(1.0),
        size: datamancer::Quantity::from_units(1),
    }))
}

async fn wait_for(counter: &AtomicUsize, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while counter.load(Ordering::SeqCst) == 0 {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Read the stream until it is quiet for `quiet_ms`; how many times it said
/// a subscription ended.
async fn ends_read(events: &mut (impl Stream<Item = MarketEvent> + Unpin), quiet_ms: u64) -> usize {
    let mut ends = 0;
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(quiet_ms), events.next()).await
    {
        if let MarketEvent::Control(c) = event
            && let ControlKind::Stream {
                state: datamancer::SubscriptionState::Ended,
                ..
            } = c.kind
        {
            ends += 1;
        }
    }
    ends
}

/// `Error::DuplicateSubscription`'s contract: "A client session already holds
/// this subscription, asked for as it is asked for now: the state the request
/// wants already holds." The daemon states it on the wire as verdict
/// `already_so` ("a caller may treat it as success").
#[tokio::test]
async fn a_subscribe_of_a_pair_whose_session_ended_unread_is_not_already_so() {
    let sink = Arc::new(Mutex::new(None));
    let closes = Arc::new(AtomicUsize::new(0));
    let dm = Datamancer::builder()
        .provider(Box::new(EndableProvider {
            sink: sink.clone(),
            releases: Arc::default(),
            closes: closes.clone(),
            gate: None,
        }))
        .build()
        .unwrap();
    let client = dm.client_session();
    // The consumer holds its stream and is slow to read it.
    let mut events = client.take_events().await.unwrap();
    let scope = LiveScope::unseeded();
    let subscribe = || {
        client.subscribe(
            aapl(),
            EventKind::Trade,
            scope,
            PersistenceOptions::default(),
        )
    };
    let first = subscribe().await.unwrap();
    assert_eq!(first, Subscribed::created(scope));

    // More prints than the client's stream buffers.
    let provider_sink = sink.lock().await.take().expect("live started");
    for ts in 0..1500 {
        provider_sink.send(trade(ts)).await.unwrap();
    }
    // The provider ends the pair's stream; its shared session tears down.
    drop(provider_sink);
    wait_for(&closes, "session never tore down").await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The pair's session is gone, and the consumer has not yet read that it
    // ended. The same subscribe, asked again, is not "already so":
    let again = subscribe().await;
    assert!(
        matches!(again, Err(Error::PairClosed { .. })),
        "expected PairClosed, got {again:?}"
    );

    // The consumer catches up and reads that the subscription ended.
    let ended = ends_read(&mut events, 500).await > 0;
    assert!(ended, "the stream says the subscription ended");
    assert!(client.subscriptions().await.is_empty());

    // The same subscribe now opens the pair again.
    let reopened = subscribe().await;
    assert_eq!(reopened.ok(), Some(Subscribed::created(scope)));
}

/// `Error::DuplicateSubscription`: "A client session already holds this
/// subscription ...: the state the request wants already holds."
/// `Error::PairClosed`: "... or the session behind a subscription the client
/// held has ended and the client's stream has not yet delivered its end."
///
/// The provider's stream for the pair has ended and the shared session is
/// releasing the provider (a release the provider is slow to answer). The
/// subscription will deliver nothing more, so the same subscribe is answered
/// `PairClosed`, not "already so".
#[tokio::test]
async fn a_subscribe_while_the_ended_session_releases_its_provider_is_not_already_so() {
    let sink = Arc::new(Mutex::new(None));
    let releases = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Notify::new());
    let dm = Datamancer::builder()
        .provider(Box::new(EndableProvider {
            sink: sink.clone(),
            releases: releases.clone(),
            closes: closes.clone(),
            gate: Some(gate.clone()),
        }))
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    let scope = LiveScope::unseeded();
    let subscribe = || {
        client.subscribe(
            aapl(),
            EventKind::Trade,
            scope,
            PersistenceOptions::default(),
        )
    };
    assert_eq!(subscribe().await.unwrap(), Subscribed::created(scope));

    // The provider ends the pair's stream. The session leaves its loop and
    // asks the provider to release, which the provider has not answered yet.
    let provider_sink = sink.lock().await.take().expect("live started");
    provider_sink.send(trade(1)).await.unwrap();
    drop(provider_sink);
    wait_for(&releases, "session never began its teardown").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(closes.load(Ordering::SeqCst), 0, "still releasing");

    // The consumer has read everything there is; nothing says the pair ended.
    let mut ends = ends_read(&mut events, 200).await;

    let again = subscribe().await;

    // Let the teardown finish and see what the stream then says.
    gate.notify_one();
    wait_for(&closes, "session never tore down").await;
    ends += ends_read(&mut events, 500).await;
    assert!(ends > 0, "the stream says the subscription ended");
    assert!(client.subscriptions().await.is_empty());

    assert!(
        matches!(again, Err(Error::PairClosed { .. })),
        "expected PairClosed, got {again:?}"
    );
}

/// An unsubscribe of a pair whose session ended unread: answered once, and
/// the stream says the subscription ended exactly once; the pair then opens
/// again.
#[tokio::test]
async fn an_unsubscribe_in_the_ended_unread_window_ends_the_pair_once() {
    let sink = Arc::new(Mutex::new(None));
    let releases = Arc::new(AtomicUsize::new(0));
    let closes = Arc::new(AtomicUsize::new(0));
    let dm = Datamancer::builder()
        .provider(Box::new(EndableProvider {
            sink: sink.clone(),
            releases,
            closes: closes.clone(),
            gate: None,
        }))
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    let scope = LiveScope::unseeded();
    let subscribe = |scope: LiveScope| {
        client.subscribe(
            aapl(),
            EventKind::Trade,
            scope,
            PersistenceOptions::default(),
        )
    };
    subscribe(scope).await.unwrap();
    let provider_sink = sink.lock().await.take().expect("live started");
    for ts in 0..1500 {
        provider_sink.send(trade(ts)).await.unwrap();
    }
    drop(provider_sink);
    wait_for(&closes, "session never tore down").await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // In the window: listed as held, a differing subscribe is PairClosed.
    assert_eq!(client.subscriptions().await.len(), 1);
    let differing = subscribe(LiveScope::live()).await;
    assert!(
        matches!(differing, Err(Error::PairClosed { .. })),
        "{differing:?}"
    );

    client.unsubscribe(aapl(), EventKind::Trade).await.unwrap();
    let second = client.unsubscribe(aapl(), EventKind::Trade).await;
    assert!(
        matches!(second, Err(Error::NotSubscribed { .. })),
        "{second:?}"
    );
    assert!(client.subscriptions().await.is_empty());

    // The pair opens again at once.
    let reopened = subscribe(scope).await;
    assert_eq!(reopened.ok(), Some(Subscribed::created(scope)));

    let ends = ends_read(&mut events, 500).await;
    assert_eq!(ends, 1, "the stream says the pair ended exactly once");
    assert_eq!(client.subscriptions().await.len(), 1);
}
