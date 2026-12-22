//! A pair the client held whose shared session has ended, with the end not
//! yet read, or not yet routed into the client's stream: after the session
//! is gone, in the window while it still waits on the provider's release,
//! and subscribed again.

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use common::endable::{EndableProvider, aapl, aapl_sessions, fake_provider_reading, trade};
use datamancer::Surface;
use datamancer::{
    ControlKind, Datamancer, Error, EventKind, Instrument, LIVE_TURN_LIMIT, LiveHandle, LiveScope,
    MarketEvent, PersistenceOptions, Price, Provider, ProviderData, ProviderEvent, ProviderId,
    ProviderTrade, Result, Scope, StartError, Subscribed, Timestamp,
};
use datamancer_core::HistoryRequest;
use futures::{Stream, StreamExt};
use tokio::sync::{Mutex, Notify, mpsc};

async fn wait_for(counter: &AtomicUsize, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while counter.load(Ordering::SeqCst) == 0 {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Wait up to 5 s until `holds`, checking every 10 ms.
async fn wait_until(what: &str, mut holds: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !holds() {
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
    wait_for_end(&dm).await;

    // The pair's session is gone, and the consumer has not yet read that it
    // ended. The same subscribe, asked again, is not "already so": it opens
    // the pair afresh.
    let again = subscribe().await;
    assert_eq!(
        again.as_ref().ok(),
        Some(&Subscribed::created(scope)),
        "expected a fresh open, got {again:?}"
    );

    // The consumer catches up and reads that the old subscription ended,
    // once; the new one is held.
    assert_eq!(ends_read(&mut events, 500).await, 1);
    assert_eq!(client.subscriptions().await.len(), 1);
}

/// `Error::DuplicateSubscription`: "A client session already holds this
/// subscription ...: the state the request wants already holds."
///
/// The provider's stream for the pair has ended and the shared session is
/// releasing the provider (a release the provider is slow to answer). The
/// subscription will deliver nothing more, so the same subscribe is not
/// "already so": it opens the pair afresh once the release is done.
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

    // The subscribe waits for the release; let the teardown finish under
    // it and see what the stream then says.
    let again = subscribe();
    tokio::pin!(again);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut again)
            .await
            .is_err(),
        "the subscribe waits for the release"
    );
    gate.notify_one();
    let again = again.await;
    wait_for(&closes, "session never tore down").await;
    ends += ends_read(&mut events, 500).await;
    assert_eq!(ends, 1, "the stream says the subscription ended, once");
    assert_eq!(client.subscriptions().await.len(), 1);

    assert_eq!(
        again.as_ref().ok(),
        Some(&Subscribed::created(scope)),
        "expected a fresh open, got {again:?}"
    );
}

/// An unsubscribe of a pair whose session ended unread: answered once, and
/// the stream says the subscription ended exactly once; the pair then opens
/// again.
#[tokio::test]
async fn an_unsubscribe_in_the_ended_unread_window_ends_the_pair_once() {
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
    wait_for_end(&dm).await;

    // In the window: listed as held.
    assert_eq!(client.subscriptions().await.len(), 1);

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

/// A provider like [`EndableProvider`] whose history fetch takes `history`
/// to answer.
struct SlowHistoryProvider {
    inner: EndableProvider,
    history: Duration,
}

#[async_trait]
impl Provider for SlowHistoryProvider {
    fn id(&self) -> ProviderId {
        self.inner.id()
    }
    fn supports(&self, i: &Instrument, k: EventKind, s: Surface) -> bool {
        self.inner.supports(i, k, s)
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        self.inner.start_live(sink).await
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        tokio::time::sleep(self.history).await;
        Ok(())
    }
}

/// `LIVE_TURN_LIMIT`: an open that creates a pair's session waits "for the
/// pair's previous session to finish tearing down (its provider unsubscribe,
/// then its tap-log flush)". `join_live`: a session whose provider ended its
/// subscription is taken out of the slot "so the pair's next opener opens
/// the pair afresh".
///
/// A provider ends a backfill session's subscription while its history is
/// still being fetched. The session has nothing to tear down but its
/// provider unsubscribe, yet the next opener waits on the whole backfill and
/// fails with `TeardownPending`.
#[tokio::test(start_paused = true)]
async fn a_pair_ended_during_its_backfill_opens_afresh() {
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(SlowHistoryProvider {
            inner: EndableProvider {
                sink: sink.clone(),
                releases: Arc::default(),
                closes: Arc::default(),
                gate: None,
            },
            history: Duration::from_mins(2),
        }))
        .build()
        .unwrap();
    let first = dm.client_session();
    let _first_events = first.take_events().await.unwrap();
    first
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();

    // The provider ends the subscription while the history is in flight.
    let provider_sink = sink.lock().await.take().expect("live started");
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The pair's next opener opens it afresh.
    let second = dm.client_session();
    let opened = second
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await;
    assert_eq!(
        opened.as_ref().ok(),
        Some(&Subscribed::created(LiveScope::unseeded())),
        "expected a fresh open, got {opened:?}"
    );
}

/// `ProviderState::Idle`: "Enabled, with no live substream requested ... a
/// provider whose last subscription ended reads `Idle`". `active_subscriptions`:
/// "Live `(instrument, kind)` substreams currently requested from this
/// provider".
///
/// The provider ends its one subscription and the session releases it
/// there; the client that held it has not unsubscribed.
#[tokio::test]
async fn a_provider_whose_last_subscription_it_ended_reads_idle() {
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
    let mut events = client.take_events().await.unwrap();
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
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for(&closes, "the ended subscription was never released").await;
    assert!(
        ends_read(&mut events, 200).await > 0,
        "the stream says it ended"
    );

    let snapshot = dm.snapshot_live();
    let provider = snapshot
        .providers
        .iter()
        .find(|p| p.provider == ProviderId::from_static("fake"))
        .unwrap();
    let active = provider.active_subscriptions;
    let health = dm.health();
    let state = health
        .providers
        .iter()
        .find(|p| p.provider == ProviderId::from_static("fake"))
        .unwrap()
        .state;
    assert_eq!(
        (active, state),
        (0, datamancer::ProviderState::Idle),
        "nothing is requested from the provider"
    );
}

/// Wait until the snapshot lists `n` AAPL trade sessions.
async fn wait_for_sessions(dm: &Datamancer, n: usize, what: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while aapl_sessions(dm).len() != n {
        assert!(tokio::time::Instant::now() < deadline, "{what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// `Liveness`: "`Down` on `Provider(Disabled)` ... and `Ended`: no
/// `last_rx_ts` is `AwaitingData`, otherwise `Quiet`". `Quiet`: "not served
/// for a reason that is not a fault (a deliberate disable, `Ended`)".
/// `ProviderState::Idle`: "a provider whose last subscription ended reads
/// `Idle`".
///
/// The provider ends the subscription a client still holds: the stream reads
/// `Ended` in the snapshot and in health until the client lets it go, while
/// nothing counts it as requested from the provider.
#[tokio::test]
async fn an_ended_subscription_a_client_holds_reads_ended_until_it_is_let_go() {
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
    // The consumer holds its stream and has not read the end.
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
    provider_sink.send(trade(1)).await.unwrap();
    wait_until("the trade was never received", || {
        aapl_sessions(&dm)
            .first()
            .is_some_and(|s| s.last_rx_ts.is_some())
    })
    .await;
    let up_since = aapl_sessions(&dm)[0].state_since;
    tokio::time::sleep(Duration::from_millis(5)).await;
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for(&closes, "the ended subscription was never released").await;

    let sessions = aapl_sessions(&dm);
    assert_eq!(sessions.len(), 1, "the held stream is listed: {sessions:?}");
    let ended = &sessions[0];
    assert_eq!(ended.state, datamancer::SubscriptionState::Ended);
    assert!(ended.state_since > up_since, "since it ended");
    let last_rx = ended.last_rx_ts.expect("a trade was received");
    let health = dm.health();
    let streams: Vec<_> = health
        .streams
        .iter()
        .filter(|s| s.instrument == aapl() && s.kind == EventKind::Trade)
        .collect();
    assert_eq!(streams.len(), 1, "{streams:?}");
    assert_eq!(streams[0].state, datamancer::SubscriptionState::Ended);
    assert_eq!(
        streams[0].liveness,
        datamancer::Liveness::Quiet { since: last_rx }
    );
    assert_eq!(
        fake_provider_reading(&dm),
        (0, datamancer::ProviderState::Idle),
        "nothing is requested from the provider"
    );

    client.unsubscribe(aapl(), EventKind::Trade).await.unwrap();
    wait_for_sessions(&dm, 0, "the let-go stream is still listed").await;
    assert!(
        !dm.health()
            .streams
            .iter()
            .any(|s| s.instrument == aapl() && s.kind == EventKind::Trade)
    );
}

/// `SystemSnapshot::authoritative_sessions` lists an ended session clients
/// still hold beside the pair's fresh one, while `HealthView::streams` keeps
/// one entry for the pair, the fresh one's; only the fresh one is requested
/// from the provider.
#[tokio::test]
async fn an_ended_held_session_is_listed_beside_the_fresh_one_health_shows_the_fresh() {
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
    let first = dm.client_session();
    let _first_events = first.take_events().await.unwrap();
    first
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
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for(&closes, "the ended subscription was never released").await;

    // A second client opens the pair afresh while the first still holds the
    // ended session.
    let second = dm.client_session();
    let _second_events = second.take_events().await.unwrap();
    let opened = second
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await;
    assert_eq!(
        opened.as_ref().ok(),
        Some(&Subscribed::created(LiveScope::unseeded())),
        "expected a fresh open, got {opened:?}"
    );
    let fresh_sink = sink.lock().await.take().expect("live started again");
    fresh_sink.send(ProviderEvent::Connected).await.unwrap();
    fresh_sink
        .send(ProviderEvent::Subscription { active: true })
        .await
        .unwrap();
    wait_until("the fresh subscription never came up", || {
        aapl_sessions(&dm)
            .iter()
            .any(|s| matches!(s.state, datamancer::SubscriptionState::Up { .. }))
    })
    .await;

    let mut states: Vec<_> = aapl_sessions(&dm)
        .into_iter()
        .map(|s| s.state == datamancer::SubscriptionState::Ended)
        .collect();
    states.sort_unstable();
    assert_eq!(states, [false, true], "the fresh session and the ended one");
    let health: Vec<_> = dm
        .health()
        .streams
        .into_iter()
        .filter(|s| s.instrument == aapl() && s.kind == EventKind::Trade)
        .map(|s| s.state == datamancer::SubscriptionState::Ended)
        .collect();
    assert_eq!(health, [false], "one entry for the pair, the fresh one's");
    assert_eq!(
        fake_provider_reading(&dm),
        (1, datamancer::ProviderState::Connected),
        "only the fresh session is requested"
    );

    // The first client lets the ended session go; the fresh one stays.
    first.unsubscribe(aapl(), EventKind::Trade).await.unwrap();
    wait_for_sessions(&dm, 1, "the let-go ended session is still listed").await;
    assert_ne!(
        aapl_sessions(&dm)[0].state,
        datamancer::SubscriptionState::Ended
    );
    drop(fresh_sink);
}

/// A tap log that records each appended trade's `(source_ts, seq)`.
#[derive(Default)]
struct RecordingTap {
    trades: std::sync::Mutex<Vec<(i64, u64)>>,
}

#[async_trait]
impl datamancer::TapLog for RecordingTap {
    async fn append(&self, ev: &MarketEvent) -> Result<()> {
        if let MarketEvent::Trade(t) = ev {
            self.trades.lock().unwrap().push((t.source_ts.0, t.seq.0));
        }
        Ok(())
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    fn as_replay_source(&self) -> Box<dyn datamancer::ReplaySource> {
        unreachable!("the test replays nothing")
    }
}

/// `LIVE_TURN_LIMIT`: the pair's next session waits for the previous one
/// "to finish tearing down (its provider unsubscribe, then its tap-log
/// flush)"; the tap log persists the source `seq` verbatim "so tap-log
/// replay reproduces the delivered stream's `seq`", and within a
/// subscription a delivered `seq` never goes below an earlier one's.
///
/// A provider ends a backfill session's subscription while its history is
/// in flight, with live prints buffered for the seam. The pair opens afresh
/// and the fresh session tees its prints. No print of the ended lifetime
/// follows the fresh one's in the pair's tap log, and the ended stream
/// still delivers them before its `Ended`.
#[tokio::test(start_paused = true)]
async fn an_ended_backfill_tees_nothing_after_the_pairs_next_session() {
    let sink = Arc::new(Mutex::new(None));
    let tap = Arc::new(RecordingTap::default());
    let dm = Datamancer::builder()
        .provider(Box::new(SlowHistoryProvider {
            inner: EndableProvider {
                sink: sink.clone(),
                releases: Arc::default(),
                closes: Arc::default(),
                gate: None,
            },
            history: Duration::from_mins(2),
        }))
        .tap_log_arc(tap.clone())
        .build()
        .unwrap();
    let tapped = PersistenceOptions::default().with_tap_log(true);
    let first = dm.client_session();
    let mut first_events = first.take_events().await.unwrap();
    first
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            tapped,
        )
        .await
        .unwrap();

    // Two prints arrive during the backfill, then the provider ends it.
    let provider_sink = sink.lock().await.take().expect("live started");
    provider_sink.send(trade(1)).await.unwrap();
    provider_sink.send(trade(2)).await.unwrap();
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The pair opens afresh and its fresh session tees two prints.
    let second = dm.client_session();
    let _second_events = second.take_events().await.unwrap();
    second
        .subscribe(aapl(), EventKind::Trade, LiveScope::unseeded(), tapped)
        .await
        .unwrap();
    let fresh_sink = sink.lock().await.take().expect("live started again");
    fresh_sink.send(trade(100)).await.unwrap();
    fresh_sink.send(trade(101)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The ended session's history fetch finishes; its referrer reads on.
    let mut first_seen = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_mins(5), first_events.next()).await
    {
        if let MarketEvent::Trade(t) = &ev {
            first_seen.push(t.source_ts.0);
        }
        if matches!(
            &ev,
            MarketEvent::Control(c) if matches!(c.kind, ControlKind::Stream {
                state: datamancer::SubscriptionState::Ended, .. })
        ) {
            break;
        }
    }
    tokio::time::sleep(Duration::from_millis(50)).await;

    // The ended session's holders still get its buffered prints, before
    // its `Ended`.
    assert_eq!(first_seen, [1, 2], "the ended stream delivers its seam");
    let log = tap.trades.lock().unwrap().clone();
    let first_fresh = log.iter().position(|&(ts, _)| ts >= 100);
    let last_ended = log.iter().rposition(|&(ts, _)| ts < 100);
    assert!(
        match (first_fresh, last_ended) {
            (Some(fresh), Some(ended)) => ended < fresh,
            _ => true,
        },
        "the ended lifetime's prints are teed after the fresh session's: \
         tap log (source_ts, seq) = {log:?}; the ended stream delivered {first_seen:?}"
    );
}

/// Wait until the snapshot reads AAPL trades `Ended`: the session has taken
/// in its provider's end.
async fn wait_for_end(dm: &Datamancer) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !aapl_sessions(dm)
        .iter()
        .any(|s| s.state == datamancer::SubscriptionState::Ended)
    {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the session never took in its end"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// What a stream says until it is quiet: each print's `source_ts` and each
/// state, in order.
async fn read_quiet(events: &mut (impl Stream<Item = MarketEvent> + Unpin)) -> Vec<String> {
    let mut seen = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(300), events.next()).await
    {
        match event {
            MarketEvent::Trade(t) => seen.push(format!("trade {}", t.source_ts.0)),
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Stream { state, .. } => seen.push(format!("state {state:?}")),
                ControlKind::Gap { .. } => seen.push("gap".to_owned()),
                ControlKind::SessionClosing => seen.push("closing".to_owned()),
            },
            other => seen.push(format!("{other:?}")),
        }
    }
    seen
}

/// A subscribe right after the provider ends the pair opens it afresh,
/// whether or not the end has reached the client's stream: here the
/// consumer holds its stream unread and full, so it has not. The stream
/// then tells the old subscription's prints and its `Ended`, each once,
/// before the new subscription's state.
#[tokio::test]
async fn a_subscribe_right_after_a_provider_end_opens_the_pair_afresh() {
    const PRINTS: i64 = 1500;
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(EndableProvider {
            sink: sink.clone(),
            releases: Arc::default(),
            closes: Arc::default(),
            gate: None,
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
    let provider_sink = sink.lock().await.take().expect("live started");
    provider_sink.send(ProviderEvent::Connected).await.unwrap();
    provider_sink
        .send(ProviderEvent::Subscription { active: true })
        .await
        .unwrap();
    // More prints than the client's stream buffers, so its end waits
    // behind them.
    for ts in 0..PRINTS {
        provider_sink.send(trade(ts)).await.unwrap();
    }
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for_end(&dm).await;

    let again = subscribe().await;
    assert_eq!(
        again.as_ref().ok(),
        Some(&Subscribed::created(scope)),
        "opened afresh, got {again:?}"
    );
    assert_eq!(client.subscriptions().await.len(), 1);

    let seen = read_quiet(&mut events).await;
    let prints: Vec<String> = (0..PRINTS).map(|ts| format!("trade {ts}")).collect();
    let told_prints: Vec<&String> = seen.iter().filter(|s| s.starts_with("trade")).collect();
    assert_eq!(
        told_prints,
        prints.iter().collect::<Vec<_>>(),
        "every old print, once, in order"
    );
    let states: Vec<&String> = seen.iter().filter(|s| s.starts_with("state")).collect();
    assert_eq!(
        states,
        [
            "state Pending",
            "state Up { data: Unknown }",
            "state Ended",
            "state Pending"
        ],
        "the old lifetime, its end once, then the new state: {seen:?}"
    );
    let ended = seen.iter().position(|s| s == "state Ended").unwrap();
    let last_print = seen.iter().rposition(|s| s.starts_with("trade")).unwrap();
    assert!(last_print < ended, "the prints come before the end");
    assert!(
        !seen.iter().any(|s| s == "gap"),
        "nothing was lost: {seen:?}"
    );
}

/// A client that has not taken its stream opens the pair afresh once its
/// provider ends it. The stream, taken afterwards, still delivers the old
/// subscription's `Ended` before the new one's state.
#[tokio::test]
async fn a_subscribe_after_an_end_with_no_stream_taken_opens_the_pair_afresh() {
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(EndableProvider {
            sink: sink.clone(),
            releases: Arc::default(),
            closes: Arc::default(),
            gate: None,
        }))
        .build()
        .unwrap();
    let client = dm.client_session();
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
    let provider_sink = sink.lock().await.take().expect("live started");
    provider_sink.send(ProviderEvent::Connected).await.unwrap();
    provider_sink
        .send(ProviderEvent::Subscription { active: true })
        .await
        .unwrap();
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for_end(&dm).await;

    let again = subscribe().await;
    assert_eq!(
        again.ok(),
        Some(Subscribed::created(scope)),
        "opened afresh"
    );
    assert_eq!(client.subscriptions().await.len(), 1);

    let mut events = client.take_events().await.unwrap();
    let seen = read_quiet(&mut events).await;
    assert_eq!(
        seen,
        [
            "state Pending",
            "state Up { data: Unknown }",
            "state Ended",
            "state Pending"
        ],
        "the old lifetime and its end, then the new state"
    );
}

fn msft() -> Instrument {
    Instrument::new(ProviderId::from_static("fake"), "MSFT").unwrap()
}

/// A print of `instrument` at `ts`.
fn trade_of(instrument: Instrument, ts: i64) -> ProviderEvent {
    ProviderEvent::Data(ProviderData::Trade(ProviderTrade {
        instrument,
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        price: Price::from_f64_round(1.0),
        size: datamancer::Quantity::from_units(1),
    }))
}

/// What a stream says of each pair until it is quiet for 300 ms, as
/// [`read_quiet`] spells it, each with its instrument's symbol.
async fn read_quiet_by_pair(
    events: &mut (impl Stream<Item = MarketEvent> + Unpin),
) -> Vec<(String, String)> {
    let mut seen = Vec::new();
    while let Ok(Some(event)) =
        tokio::time::timeout(Duration::from_millis(300), events.next()).await
    {
        let (symbol, said) = match event {
            MarketEvent::Trade(t) => (
                t.instrument.symbol().to_owned(),
                format!("trade {}", t.source_ts.0),
            ),
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Stream {
                    subscription,
                    state,
                } => (
                    subscription.instrument.symbol().to_owned(),
                    format!("state {state:?}"),
                ),
                ControlKind::Gap { subscription, .. } => (
                    subscription.instrument.symbol().to_owned(),
                    "gap".to_owned(),
                ),
                ControlKind::SessionClosing => (String::new(), "closing".to_owned()),
            },
            other => (String::new(), format!("{other:?}")),
        };
        seen.push((symbol, said));
    }
    seen
}

/// `ClientSession::subscribe`: a subscription its provider ended "is opened
/// afresh" and `subscribe` never waits on the old one's end.
///
/// AAPL's provider ends it during a backfill, whose history fetch then
/// stops. A subscribe of AAPL again is in flight while
/// MSFT prints and `subscriptions` is asked: neither waits on AAPL.
#[tokio::test]
async fn a_subscribe_after_an_end_holds_up_no_other_pair() {
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(SlowHistoryProvider {
            inner: EndableProvider {
                sink: sink.clone(),
                releases: Arc::default(),
                closes: Arc::default(),
                gate: None,
            },
            history: Duration::from_mins(1),
        }))
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let aapl_sink = sink.lock().await.take().expect("AAPL live started");
    client
        .subscribe(
            msft(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let msft_sink = sink.lock().await.take().expect("MSFT live started");
    msft_sink.send(ProviderEvent::Connected).await.unwrap();
    msft_sink
        .send(ProviderEvent::Subscription { active: true })
        .await
        .unwrap();
    aapl_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for_end(&dm).await;

    let again = client.subscribe(
        aapl(),
        EventKind::Trade,
        LiveScope::unseeded(),
        PersistenceOptions::default(),
    );
    let others = async {
        tokio::time::sleep(Duration::from_millis(20)).await;
        let listed = tokio::time::timeout(Duration::from_millis(100), client.subscriptions()).await;
        msft_sink.send(trade_of(msft(), 7)).await.unwrap();
        let print = tokio::time::timeout(Duration::from_millis(100), async {
            loop {
                match events.next().await {
                    Some(MarketEvent::Trade(t)) if t.instrument == msft() => break t.source_ts.0,
                    Some(_) => {}
                    None => panic!("the stream ended"),
                }
            }
        })
        .await;
        (listed, print)
    };
    let (again, (listed, print)) = tokio::join!(again, others);
    assert_eq!(
        again.ok(),
        Some(Subscribed::created(LiveScope::unseeded())),
        "opened afresh"
    );
    assert!(listed.is_ok(), "subscriptions answered within 100 ms");
    assert_eq!(print.ok(), Some(7), "MSFT's print came within 100 ms");
}

/// `ClientSession::subscribe`: an ended subscription "is opened afresh at
/// once"; "the old subscription's rest and its `Ended` reach the stream
/// before the new one's events".
///
/// The provider ends AAPL during a backfill after two live prints, so the
/// session stops its history fetch, tells the unfetched span as a `Gap`,
/// then the two prints and its end.
#[tokio::test]
async fn a_subscribe_after_an_end_answers_at_once_and_tells_the_old_rest_first() {
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(SlowHistoryProvider {
            inner: EndableProvider {
                sink: sink.clone(),
                releases: Arc::default(),
                closes: Arc::default(),
                gate: None,
            },
            history: Duration::from_millis(400),
        }))
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let provider_sink = sink.lock().await.take().expect("live started");
    provider_sink.send(trade(1)).await.unwrap();
    provider_sink.send(trade(2)).await.unwrap();
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for_end(&dm).await;

    let started = tokio::time::Instant::now();
    let again = client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await;
    let took = started.elapsed();
    assert_eq!(
        again.ok(),
        Some(Subscribed::created(LiveScope::unseeded())),
        "opened afresh"
    );
    assert!(took < Duration::from_millis(100), "answered in {took:?}");

    let mut seen = Vec::new();
    while let Ok(Some(event)) = tokio::time::timeout(Duration::from_secs(2), events.next()).await {
        seen.push(match event {
            MarketEvent::Trade(t) => format!("trade {}", t.source_ts.0),
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Stream { state, .. } => format!("state {state:?}"),
                ControlKind::Gap { .. } => "gap".to_owned(),
                ControlKind::SessionClosing => "closing".to_owned(),
            },
            other => format!("{other:?}"),
        });
        let ended = seen.iter().position(|s| s == "state Ended");
        if ended.is_some_and(|ended| seen[ended + 1..].iter().any(|s| s.starts_with("state"))) {
            break;
        }
    }
    let ended = seen.iter().position(|s| s == "state Ended");
    let ended = ended.unwrap_or_else(|| panic!("the old Ended: {seen:?}"));
    let trades: Vec<&String> = seen[..ended]
        .iter()
        .filter(|s| s.starts_with("trade"))
        .collect();
    assert_eq!(trades, ["trade 1", "trade 2"], "the old prints: {seen:?}");
    assert_eq!(
        seen.iter().filter(|s| *s == "state Ended").count(),
        1,
        "its end once: {seen:?}"
    );
    assert_eq!(
        seen.last().map(String::as_str),
        Some("state Pending"),
        "then the new state: {seen:?}"
    );
    assert_eq!(
        seen.iter().filter(|s| *s == "gap").count(),
        1,
        "the unfetched history, once: {seen:?}"
    );
    let gap = seen.iter().position(|s| s == "gap").unwrap();
    assert!(
        gap < ended,
        "the unfetched history before the end: {seen:?}"
    );
}

/// A provider like [`EndableProvider`] whose second live start fails.
struct FailsSecondStart {
    inner: EndableProvider,
    starts: AtomicUsize,
}

#[async_trait]
impl Provider for FailsSecondStart {
    fn id(&self) -> ProviderId {
        self.inner.id()
    }
    fn supports(&self, i: &Instrument, k: EventKind, s: Surface) -> bool {
        self.inner.supports(i, k, s)
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        if self.starts.fetch_add(1, Ordering::SeqCst) == 1 {
            return Err(StartError::Provider {
                message: "down".to_owned(),
            });
        }
        self.inner.start_live(sink).await
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        self.inner.fetch_history(request, sink).await
    }
}

/// `ClientSession::subscribe`: "If the fresh open fails, the ended
/// subscription stays as it was".
#[tokio::test]
async fn a_failed_subscribe_after_an_end_leaves_the_ended_subscription() {
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(FailsSecondStart {
            inner: EndableProvider {
                sink: sink.clone(),
                releases: Arc::default(),
                closes: Arc::default(),
                gate: None,
            },
            starts: AtomicUsize::new(0),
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
    subscribe().await.unwrap();
    let provider_sink = sink.lock().await.take().expect("live started");
    provider_sink.send(ProviderEvent::Connected).await.unwrap();
    provider_sink
        .send(ProviderEvent::Subscription { active: true })
        .await
        .unwrap();
    provider_sink.send(trade(1)).await.unwrap();
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for_end(&dm).await;

    let failed = subscribe().await;
    assert!(
        matches!(failed, Err(Error::Provider { .. })),
        "the fresh open failed: {failed:?}"
    );
    assert_eq!(
        client.subscriptions().await,
        [(aapl(), EventKind::Trade)],
        "the ended subscription is still listed"
    );
    let seen = read_quiet(&mut events).await;
    assert_eq!(
        seen,
        [
            "state Pending",
            "state Up { data: Unknown }",
            "trade 1",
            "state Ended"
        ],
        "the old lifetime and its end, once"
    );

    assert_eq!(
        subscribe().await.ok(),
        Some(Subscribed::created(scope)),
        "a retry opens afresh"
    );
    assert_eq!(read_quiet(&mut events).await, ["state Pending"]);
}

/// A provider like [`EndableProvider`] whose first history fetch sends
/// `prints` trades at once and then hangs for a minute; later fetches
/// answer empty.
struct FloodThenHangHistory {
    inner: EndableProvider,
    prints: i64,
    fetches: AtomicUsize,
}

#[async_trait]
impl Provider for FloodThenHangHistory {
    fn id(&self) -> ProviderId {
        self.inner.id()
    }
    fn supports(&self, i: &Instrument, k: EventKind, s: Surface) -> bool {
        self.inner.supports(i, k, s)
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        self.inner.start_live(sink).await
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        if self.fetches.fetch_add(1, Ordering::SeqCst) > 0 {
            return Ok(());
        }
        for ts in 1..=self.prints {
            let ProviderEvent::Data(data) = trade(ts) else {
                unreachable!()
            };
            if sink.send(data).await.is_err() {
                return Ok(());
            }
        }
        tokio::time::sleep(Duration::from_mins(1)).await;
        Ok(())
    }
}

/// `ClientSession::subscribe`: the old subscription's rest and its `Ended`
/// reach the stream before the new one's events. README: "Every loss is a
/// `Gap`".
///
/// The provider ends AAPL while its backfill replays a long history that
/// then hangs. A subscribe of AAPL again answers at once; the stream never
/// passes from the old lifetime to the new one's state without the old
/// `Ended` between, and tells every hole in the old prints as a `Gap`. A
/// later unsubscribe of MSFT is still told its `Ended`.
#[tokio::test]
async fn a_subscribe_after_an_end_in_a_long_backfill_keeps_the_lifetimes_apart() {
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(FloodThenHangHistory {
            inner: EndableProvider {
                sink: sink.clone(),
                releases: Arc::default(),
                closes: Arc::default(),
                gate: None,
            },
            prints: 5000,
            fetches: AtomicUsize::new(0),
        }))
        .resume_buffer_events(16)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let provider_sink = sink.lock().await.take().expect("live started");
    client
        .subscribe(
            msft(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    provider_sink.send(ProviderEvent::Connected).await.unwrap();
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for_end(&dm).await;
    // Let the replay fill the client's stream and substream.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = tokio::time::Instant::now();
    let again = client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await;
    let took = started.elapsed();
    assert_eq!(
        again.as_ref().ok(),
        Some(&Subscribed::created(LiveScope::unseeded())),
        "opened afresh, got {again:?}"
    );
    assert!(took < Duration::from_millis(100), "answered in {took:?}");
    client.unsubscribe(msft(), EventKind::Trade).await.unwrap();

    let seen = read_quiet_by_pair(&mut events).await;
    let aapl_seen: Vec<&str> = seen
        .iter()
        .filter(|(symbol, _)| symbol == "AAPL")
        .map(|(_, said)| said.as_str())
        .collect();
    let summary: Vec<&&str> = aapl_seen
        .iter()
        .filter(|s| !s.starts_with("trade"))
        .collect();
    let mut last_print: Option<i64> = None;
    let mut gap_since = false;
    for said in &aapl_seen {
        if let Some(ts) = said.strip_prefix("trade ") {
            let ts: i64 = ts.parse().unwrap();
            if let Some(last) = last_print {
                assert!(
                    ts == last + 1 || gap_since,
                    "the hole after print {last} is told as a Gap: {summary:?}"
                );
            }
            last_print = Some(ts);
            gap_since = false;
        } else if *said == "gap" {
            gap_since = true;
        } else if *said == "state Ended" {
            last_print = None;
        } else if said.starts_with("state") {
            assert!(
                last_print.is_none(),
                "no state after the old prints without the old Ended: {summary:?}"
            );
        }
    }
    assert!(
        seen.iter()
            .any(|(symbol, said)| symbol == "MSFT" && said == "state Ended"),
        "MSFT's unsubscribe is told its Ended: {seen:?}"
    );
}

/// [`ProviderEvent::Subscription`]: a provider whose live sink is dropped
/// has ended its subscriptions there. The session reads `Ended`, nothing
/// counts it as requested, and the pair's next opener opens it afresh while
/// a single-pair `Session` still holds the old one.
#[tokio::test]
async fn a_provider_task_that_exits_ends_the_subscription() {
    let sink = Arc::new(Mutex::new(None));
    let closes = Arc::new(AtomicUsize::new(0));
    let dm = Datamancer::builder()
        .provider(Box::new(EndableProvider {
            closes: closes.clone(),
            ..EndableProvider::new(sink.clone())
        }))
        .build()
        .unwrap();
    let held = dm
        .session(
            aapl(),
            EventKind::Trade,
            Scope::Live(LiveScope::unseeded()),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let mut held_events = held.take_events().await.unwrap();
    let provider_sink = sink.lock().await.take().expect("live started");
    provider_sink.send(ProviderEvent::Connected).await.unwrap();
    provider_sink
        .send(ProviderEvent::Subscription { active: true })
        .await
        .unwrap();
    wait_until("the subscription never came up", || {
        aapl_sessions(&dm)
            .iter()
            .any(|s| matches!(s.state, datamancer::SubscriptionState::Up { .. }))
    })
    .await;

    // The provider's live task exits without a word.
    drop(provider_sink);
    wait_for(&closes, "the exited stream was never released").await;
    wait_until("the held session never read Ended", || {
        aapl_sessions(&dm)
            .iter()
            .map(|s| s.state)
            .eq([datamancer::SubscriptionState::Ended])
    })
    .await;
    assert_eq!(
        fake_provider_reading(&dm),
        (0, datamancer::ProviderState::Idle),
        "nothing is requested from the provider"
    );
    assert_eq!(
        read_quiet(&mut held_events).await,
        ["state Pending", "state Up { data: Unknown }", "state Ended"],
        "the holder reads the end"
    );

    let client = dm.client_session();
    let opened = client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await;
    assert_eq!(
        opened.as_ref().ok(),
        Some(&Subscribed::created(LiveScope::unseeded())),
        "expected a fresh open, got {opened:?}"
    );
    assert!(
        sink.lock().await.is_some(),
        "the fresh open started the provider's live stream again"
    );
}

/// `LIVE_TURN_LIMIT` bounds how long the pair's next session waits on the
/// previous one; README: "every failed fetch sends a `Gap`".
///
/// The provider ends a backfill session's subscription while its history
/// hangs. The session stops the fetch there: its stream is told the
/// unfetched span as a `Gap`, then `Ended`, and a subscribe of the pair
/// again reaches the stream within the live turn limit.
#[tokio::test(start_paused = true)]
async fn an_ended_backfill_stops_its_fetch_and_tells_the_gap() {
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(SlowHistoryProvider {
            inner: EndableProvider::new(sink.clone()),
            history: Duration::from_hours(1),
        }))
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let provider_sink = sink.lock().await.take().expect("live started");
    provider_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for_end(&dm).await;

    let again = client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await;
    assert_eq!(
        again.ok(),
        Some(Subscribed::created(LiveScope::unseeded())),
        "opened afresh"
    );
    let fresh_sink = sink.lock().await.take().expect("live started again");
    fresh_sink.send(trade(100)).await.unwrap();

    let mut seen = Vec::new();
    let read = tokio::time::timeout(LIVE_TURN_LIMIT, async {
        while let Some(event) = events.next().await {
            seen.push(match event {
                MarketEvent::Trade(t) => format!("trade {}", t.source_ts.0),
                MarketEvent::Control(c) => match c.kind {
                    ControlKind::Stream { state, .. } => format!("state {state:?}"),
                    ControlKind::Gap {
                        span: Some(span), ..
                    } if span.to_source_ts > span.from_source_ts => {
                        format!("gap from {}", span.from_source_ts.0)
                    }
                    ControlKind::Gap { span, .. } => format!("gap {span:?}"),
                    ControlKind::SessionClosing => "closing".to_owned(),
                },
                other => format!("{other:?}"),
            });
            if seen.last().is_some_and(|s| s == "trade 100") {
                break;
            }
        }
    })
    .await;
    assert!(
        read.is_ok(),
        "the new print did not come within the live turn limit: {seen:?}"
    );
    assert_eq!(
        seen,
        [
            "state Pending",
            "gap from 0",
            "state Ended",
            "state Pending",
            "state Up { data: Unknown }",
            "trade 100"
        ],
        "the unfetched span, the old end, then the new subscription"
    );
}

/// The subscription's first event is its state, for its creator too: a
/// client that subscribes and unsubscribes at once is told the state its
/// session opened with, then `Ended`.
#[tokio::test]
async fn a_creator_dropped_at_once_was_told_the_opening_state() {
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(EndableProvider::new(sink.clone())))
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let answered = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    client.unsubscribe(aapl(), EventKind::Trade).await.unwrap();

    let mut told = Vec::new();
    while let Ok(Some(MarketEvent::Control(c))) =
        tokio::time::timeout(Duration::from_millis(300), events.next()).await
    {
        if let ControlKind::Stream { state, .. } = c.kind {
            told.push((state, c.at));
        }
    }
    let states: Vec<_> = told.iter().map(|(state, _)| *state).collect();
    assert_eq!(
        states,
        [
            datamancer::SubscriptionState::Pending,
            datamancer::SubscriptionState::Ended
        ],
        "the state the session opened with, then its end"
    );
    assert!(
        u128::try_from(told[0].1.0).unwrap() <= answered,
        "the opening state was raised before the subscribe answered"
    );
}

/// [`datamancer::DatamancerBuilder::max_concurrent_client_backfills`]: a
/// queued backfill waits for a permit. One whose provider ends it while it
/// waits gives the wait up: it tells the whole unfetched span as a `Gap`,
/// then `Ended`, and a subscribe of the pair again reaches the stream within
/// the live turn limit, while another pair's hung history holds the permit.
#[tokio::test(start_paused = true)]
async fn an_ended_backfill_gives_up_its_wait_for_a_permit() {
    let sink = Arc::new(Mutex::new(None));
    let dm = Datamancer::builder()
        .provider(Box::new(SlowHistoryProvider {
            inner: EndableProvider::new(sink.clone()),
            history: Duration::from_hours(1),
        }))
        .max_concurrent_client_backfills(std::num::NonZeroUsize::MIN)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut events = client.take_events().await.unwrap();
    let backfill = LiveScope::backfill(Timestamp(0));
    client
        .subscribe(
            msft(),
            EventKind::Trade,
            backfill,
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let _msft_sink = sink.lock().await.take().expect("MSFT live started");
    client
        .subscribe(
            aapl(),
            EventKind::Trade,
            backfill,
            PersistenceOptions::default(),
        )
        .await
        .unwrap();
    let aapl_sink = sink.lock().await.take().expect("AAPL live started");
    aapl_sink
        .send(ProviderEvent::Subscription { active: false })
        .await
        .unwrap();
    wait_for_end(&dm).await;

    let again = client
        .subscribe(
            aapl(),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::default(),
        )
        .await;
    assert_eq!(
        again.ok(),
        Some(Subscribed::created(LiveScope::unseeded())),
        "opened afresh"
    );
    let fresh_sink = sink.lock().await.take().expect("live started again");
    fresh_sink.send(trade(100)).await.unwrap();

    let mut seen = Vec::new();
    let read = tokio::time::timeout(LIVE_TURN_LIMIT, async {
        while let Some(event) = events.next().await {
            let said = match event {
                MarketEvent::Trade(t) if t.instrument == aapl() => {
                    format!("trade {}", t.source_ts.0)
                }
                MarketEvent::Control(c) => match c.kind {
                    ControlKind::Stream {
                        subscription,
                        state,
                    } if subscription.instrument == aapl() => format!("state {state:?}"),
                    ControlKind::Gap {
                        subscription,
                        span: Some(span),
                    } if subscription.instrument == aapl() => {
                        format!("gap from {}", span.from_source_ts.0)
                    }
                    _ => continue,
                },
                _ => continue,
            };
            seen.push(said);
            if seen.last().is_some_and(|s| s == "trade 100") {
                break;
            }
        }
    })
    .await;
    assert!(
        read.is_ok(),
        "the new print did not come within the live turn limit: {seen:?}"
    );
    assert_eq!(
        seen,
        [
            "state Pending",
            "gap from 0",
            "state Ended",
            "state Pending",
            "state Up { data: Unknown }",
            "trade 100"
        ],
        "the unfetched span, the old end, then the new subscription"
    );
}

/// The old lifetime's `Ended` fills the consumer's channel or not, a new
/// lifetime is subscribed (parked behind the old substream when it does),
/// then unsubscribed: the stream was told none of the new lifetime and is
/// owed no end before it, so its state arrives just ahead of its `Ended`.
#[tokio::test]
async fn an_unsubscribe_of_a_lifetime_parked_behind_a_routed_end_tells_its_state_and_end() {
    for fill in [1020_i64, 1021] {
        let sink = Arc::new(Mutex::new(None));
        let dm = Datamancer::builder()
            .provider(Box::new(EndableProvider::new(sink.clone())))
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
        subscribe().await.unwrap();
        let provider_sink = sink.lock().await.take().expect("live started");
        for ts in 0..fill {
            provider_sink.send(trade(ts)).await.unwrap();
        }
        provider_sink
            .send(ProviderEvent::Subscription { active: false })
            .await
            .unwrap();
        wait_for_end(&dm).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        subscribe().await.unwrap();
        tokio::time::sleep(Duration::from_millis(200)).await;
        client.unsubscribe(aapl(), EventKind::Trade).await.unwrap();
        let seen = read_quiet(&mut events).await;
        let states: Vec<&String> = seen.iter().filter(|s| s.starts_with("state")).collect();
        assert_eq!(
            states,
            [
                "state Pending",
                "state Up { data: Unknown }",
                "state Ended",
                "state Pending",
                "state Ended"
            ],
            "fill {fill}: the old end, then the new lifetime's state and its end"
        );
    }
}
