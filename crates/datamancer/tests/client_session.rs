//! End-to-end tests for the client session: multiplex interleave, runtime
//! subscribe/unsubscribe, refcounted sharing + teardown, per-client resume
//! buffering, one state per subscription, the loss rule, and a provider's
//! errors as its notices.

mod common;

use common::joined_as;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datamancer::Surface;
use datamancer::{
    CloseOutcome, ControlKind, Datamancer, EventKind, Instrument, LiveHandle, LiveScope,
    LiveSubscription, MarketDataState, MarketEvent, PersistenceOptions, Price, Provider,
    ProviderData, ProviderEvent, ProviderId, ProviderTrade, Result, Scope, Seq, StartError,
    SubscribeError, Subscribed, SubscriptionState, Timestamp,
};
use datamancer_core::{
    CacheCoverage, CacheKey, HistoricalCache, HistoryRequest, ReplaySource, TapLog,
};
use futures::StreamExt;
use tokio::sync::{Mutex, mpsc};

// ---------------------------------------------------------------------------
// Multi-symbol fake provider
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Shared {
    /// One sink per subscribed symbol. Each `start_live` is its own connection;
    /// `subscribe` registers that connection's sink for the pair's symbol.
    sinks: HashMap<String, mpsc::Sender<ProviderEvent>>,
    /// What `fetch_history` serves, filtered to the requested symbol.
    history: Vec<ProviderData>,
    /// When set, `fetch_history` waits for one notification before serving,
    /// so a test can push live prints while the backfill is in flight.
    history_gate: Option<Arc<tokio::sync::Notify>>,
    /// When set, `fetch_history` serves this many events, then waits for one
    /// notification before serving the rest.
    history_pause: Option<(usize, Arc<tokio::sync::Notify>)>,
    /// When set, the next `LiveHandle::subscribe` waits for one notification.
    subscribe_gate: Option<Arc<tokio::sync::Notify>>,
    /// When set, the next `LiveSubscription::close` waits for one notification.
    close_gate: Option<Arc<tokio::sync::Notify>>,
    /// How many `fetch_history` calls have started.
    fetches: usize,
    /// When set, `fetch_history` fails with this message.
    history_error: Option<String>,
    /// A symbol whose every `LiveHandle::subscribe` fails, with the error
    /// each failure returns.
    failing: Option<(String, SubscribeError)>,
    /// When set, the next `Provider::start_live` waits for one notification.
    start_gate: Option<Arc<tokio::sync::Notify>>,
    /// When set, every `Provider::start_live` fails with this error.
    start_failure: Option<StartError>,
}

/// How many `Provider::enabled` calls pass before one is held, and the
/// release of that one, which blocks its thread until it is sent to (or its
/// sender is dropped), so a test can hold a caller at that point.
type EnabledHold = Arc<std::sync::Mutex<Option<(usize, std::sync::mpsc::Receiver<()>)>>>;

struct FakeProvider {
    id: ProviderId,
    shared: Arc<Mutex<Shared>>,
    /// When false, send no connect or acknowledgement, so a test can reason
    /// about a stream whose only state change is the one its first print
    /// brings.
    chatty: bool,
    live_starts: Arc<AtomicUsize>,
    unsubscribes: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
    enabled_hold: EnabledHold,
    /// Whether a held `enabled` call is blocked on its release.
    holding: Arc<AtomicBool>,
}

struct Ctrl {
    shared: Arc<Mutex<Shared>>,
    live_starts: Arc<AtomicUsize>,
    unsubscribes: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
    enabled_hold: EnabledHold,
    holding: Arc<AtomicBool>,
}

impl FakeProvider {
    fn new(id: &'static str, chatty: bool) -> (Arc<Self>, Ctrl) {
        let shared = Arc::new(Mutex::new(Shared::default()));
        let live_starts = Arc::new(AtomicUsize::new(0));
        let unsubscribes = Arc::new(AtomicUsize::new(0));
        let closes = Arc::new(AtomicUsize::new(0));
        let enabled_hold = EnabledHold::default();
        let holding = Arc::new(AtomicBool::new(false));
        let provider = Arc::new(Self {
            id: ProviderId::from_static(id),
            shared: shared.clone(),
            chatty,
            live_starts: live_starts.clone(),
            unsubscribes: unsubscribes.clone(),
            closes: closes.clone(),
            enabled_hold: enabled_hold.clone(),
            holding: holding.clone(),
        });
        let ctrl = Ctrl {
            shared,
            live_starts,
            unsubscribes,
            closes,
            enabled_hold,
            holding,
        };
        (provider, ctrl)
    }
}

impl Ctrl {
    /// Send `ev` on `symbol`'s sink, if it is subscribed.
    async fn send(&self, symbol: &str, ev: ProviderEvent) {
        let sink = self.shared.lock().await.sinks.get(symbol).cloned();
        if let Some(sink) = sink {
            let _ = sink.send(ev).await;
        }
    }

    async fn push(&self, symbol: &str, data: ProviderData) {
        self.send(symbol, ProviderEvent::Data(data)).await;
    }

    fn live_starts(&self) -> usize {
        self.live_starts.load(Ordering::SeqCst)
    }

    async fn set_history(&self, events: Vec<ProviderData>) {
        self.shared.lock().await.history = events;
    }

    async fn gate_history(&self, gate: Arc<tokio::sync::Notify>) {
        self.shared.lock().await.history_gate = Some(gate);
    }

    async fn gate_next_start(&self, gate: Arc<tokio::sync::Notify>) {
        self.shared.lock().await.start_gate = Some(gate);
    }

    /// Fail every live start with `error`.
    async fn fail_start(&self, error: StartError) {
        self.shared.lock().await.start_failure = Some(error);
    }

    async fn gate_next_subscribe(&self, gate: Arc<tokio::sync::Notify>) {
        self.shared.lock().await.subscribe_gate = Some(gate);
    }

    /// Refuse every live subscribe of `symbol` for good, with `message`.
    async fn refuse_subscribe(&self, symbol: &str, message: &str) {
        let message = message.to_string();
        self.fail_subscribe(symbol, SubscribeError::ProviderRefused { message })
            .await;
    }

    /// Stop failing live subscribes.
    async fn accept_subscribes(&self) {
        self.shared.lock().await.failing = None;
    }

    /// Hold the next client subscribe's open in its admission until the
    /// returned sender is sent to or dropped. A client asks
    /// `Provider::enabled` once to check the subscribe, which passes, and
    /// its open asks again, which is held.
    fn hold_next_open(&self) -> std::sync::mpsc::Sender<()> {
        let (release, held) = std::sync::mpsc::channel();
        *self.enabled_hold.lock().expect("hold mutex") = Some((1, held));
        release
    }

    /// Whether a held `Provider::enabled` call is waiting for its release.
    fn holding(&self) -> bool {
        self.holding.load(Ordering::SeqCst)
    }

    /// Fail every live subscribe of `symbol` with `error`.
    async fn fail_subscribe(&self, symbol: &str, error: SubscribeError) {
        self.shared.lock().await.failing = Some((symbol.to_string(), error));
    }

    async fn gate_next_close(&self, gate: Arc<tokio::sync::Notify>) {
        self.shared.lock().await.close_gate = Some(gate);
    }

    async fn pause_history_after(&self, served: usize, gate: Arc<tokio::sync::Notify>) {
        self.shared.lock().await.history_pause = Some((served, gate));
    }

    fn unsubscribes(&self) -> usize {
        self.unsubscribes.load(Ordering::SeqCst)
    }

    async fn fetches(&self) -> usize {
        self.shared.lock().await.fetches
    }

    #[allow(dead_code)]
    fn closes(&self) -> usize {
        self.closes.load(Ordering::SeqCst)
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
    fn enabled(&self) -> bool {
        let held = {
            let mut hold = self.enabled_hold.lock().expect("hold mutex");
            match hold.as_mut() {
                Some((passes @ 1.., _)) => {
                    *passes -= 1;
                    None
                }
                _ => hold.take(),
            }
        };
        if let Some((_, held)) = held {
            self.holding.store(true, Ordering::SeqCst);
            let _ = held.recv();
            self.holding.store(false, Ordering::SeqCst);
        }
        true
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        self.live_starts.fetch_add(1, Ordering::SeqCst);
        let (gate, failure) = {
            let mut shared = self.shared.lock().await;
            (shared.start_gate.take(), shared.start_failure.clone())
        };
        if let Some(gate) = gate {
            gate.notified().await;
        }
        if let Some(error) = failure {
            return Err(error);
        }
        if self.chatty {
            let _ = sink.send(ProviderEvent::Connected).await;
        }
        Ok(Box::new(FakeLiveHandle {
            shared: self.shared.clone(),
            sink,
            chatty: self.chatty,
            unsubscribes: self.unsubscribes.clone(),
            closes: self.closes.clone(),
            symbol: None,
        }))
    }
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        let (history, gate, pause) = {
            let mut shared = self.shared.lock().await;
            shared.fetches += 1;
            if let Some(message) = shared.history_error.clone() {
                return Err(datamancer::Error::Provider {
                    provider: self.id.clone(),
                    message,
                });
            }
            (
                shared.history.clone(),
                shared.history_gate.clone(),
                shared.history_pause.clone(),
            )
        };
        if let Some(gate) = gate {
            gate.notified().await;
        }
        for (served, ev) in history.into_iter().enumerate() {
            if let Some((at, gate)) = &pause
                && *at == served
            {
                gate.notified().await;
            }
            if ev.instrument().symbol() == request.instrument.symbol()
                && sink.send(ev).await.is_err()
            {
                break;
            }
        }
        Ok(())
    }
}

struct FakeLiveHandle {
    shared: Arc<Mutex<Shared>>,
    sink: mpsc::Sender<ProviderEvent>,
    chatty: bool,
    unsubscribes: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
    /// The symbol subscribed, once it is.
    symbol: Option<String>,
}

#[async_trait]
impl LiveHandle for FakeLiveHandle {
    async fn subscribe(
        mut self: Box<Self>,
        instrument: Instrument,
        _kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        let gate = self.shared.lock().await.subscribe_gate.take();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        let symbol = instrument.symbol().to_string();
        let mut shared = self.shared.lock().await;
        if let Some((failing, error)) = &shared.failing
            && *failing == symbol
        {
            return Err(error.clone());
        }
        shared.sinks.insert(symbol.clone(), self.sink.clone());
        drop(shared);
        self.symbol = Some(symbol);
        if self.chatty {
            let _ = self
                .sink
                .send(ProviderEvent::Subscription { active: true })
                .await;
        }
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for FakeLiveHandle {
    async fn close(self: Box<Self>) -> CloseOutcome {
        self.unsubscribes.fetch_add(1, Ordering::SeqCst);
        let gate = self.shared.lock().await.close_gate.take();
        if let Some(gate) = gate {
            gate.notified().await;
        }
        self.closes.fetch_add(1, Ordering::SeqCst);
        if let Some(symbol) = &self.symbol {
            self.shared.lock().await.sinks.remove(symbol);
        }
        CloseOutcome::Released
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn fake() -> ProviderId {
    ProviderId::from_static("fake")
}

fn inst(symbol: &str) -> Instrument {
    Instrument::new(fake(), symbol).unwrap()
}

fn aapl_trades() -> datamancer::SubscriptionRef {
    datamancer::SubscriptionRef {
        instrument: inst("AAPL"),
        kind: EventKind::Trade,
    }
}

fn trade(symbol: &str, ts: i64) -> ProviderData {
    ProviderData::Trade(ProviderTrade {
        instrument: inst(symbol),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        price: Price::from_f64_round(1.0),
        size: datamancer::Quantity::from_units(1),
    })
}

/// The provider's report that AAPL trades' data is `state`.
fn aapl_trade_state(state: MarketDataState) -> ProviderEvent {
    ProviderEvent::DataState { state }
}

fn live() -> LiveScope {
    LiveScope::default()
}

async fn next_ev(stream: &mut datamancer::EventStream) -> MarketEvent {
    tokio::time::timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("timed out waiting for an event")
        .expect("stream ended unexpectedly")
}

/// Drain until `n` data events are seen, returning data as `(symbol, ts, seq)`
/// and any control kinds observed along the way.
async fn drain_data(
    stream: &mut datamancer::EventStream,
    n: usize,
) -> (Vec<(String, i64, u64)>, Vec<ControlKind>) {
    let mut data = Vec::new();
    let mut controls = Vec::new();
    while data.len() < n {
        match next_ev(stream).await {
            MarketEvent::Trade(t) => {
                data.push((t.instrument.symbol().to_string(), t.source_ts.0, t.seq.0));
            }
            MarketEvent::Control(c) => controls.push(c.kind),
            other => panic!("unexpected event {other:?}"),
        }
    }
    (data, controls)
}

async fn wait_until(mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "condition timed out"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Queued commands take effect in the order they were queued, whichever
/// answer is awaited first.
#[tokio::test]
async fn queued_commands_apply_in_the_order_they_were_queued() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();

    let subscribed = client
        .queue_subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .expect("queue the subscribe");
    let unsubscribed = client
        .queue_unsubscribe(inst("AAPL"), EventKind::Trade)
        .expect("queue the unsubscribe");

    unsubscribed
        .await
        .expect("the unsubscribe follows the subscribe");
    subscribed.await.expect("the subscribe was applied first");
    assert!(client.subscriptions().await.is_empty());
    let _ = client.close().await;
}

/// Adversarial review probe: a `Queued` the session refused can be polled
/// again after it resolved (it answers `SessionClosed`); one the session
/// answered cannot.
#[tokio::test]
async fn a_queued_answer_polled_again_reports_a_closed_session() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut unsubscribed = client
        .queue_unsubscribe(inst("AAPL"), EventKind::Trade)
        .expect("queue the unsubscribe");
    let first = (&mut unsubscribed).await;
    assert!(
        matches!(first, Err(datamancer::Error::NotSubscribed { .. })),
        "{first:?}"
    );
    let again = (&mut unsubscribed).await;
    assert!(again.is_err(), "{again:?}");
    let _ = client.close().await;
}

/// A session takes as many queued commands as its queue holds and refuses
/// the next at the call; the ones it took are unaffected.
#[tokio::test]
async fn a_full_command_queue_refuses_the_next_queued_command() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_next_subscribe(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let queue = |symbol: String| {
        client.queue_subscribe(
            inst(&symbol),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
    };

    // The first waits on the provider. Filling the queue never yields, so
    // the session takes none of the rest meanwhile.
    let first = queue("FIRST".to_string()).expect("queue the first");
    wait_until(|| ctrl.live_starts() == 1).await;
    let mut taken = Vec::new();
    let refusal = loop {
        match queue(format!("S{}", taken.len())) {
            Ok(next) => taken.push(next),
            Err(refusal) => break refusal,
        }
        assert!(taken.len() < 100_000, "the queue never filled");
    };

    assert!(
        matches!(refusal, datamancer::Error::SessionBusy),
        "{refusal:?}"
    );
    gate.notify_one();
    first.await.expect("the first subscribe");
    for subscribe in taken {
        subscribe.await.expect("a queued subscribe");
    }
    let _ = client.close().await;
}

/// A subscribe does not wait for ever on the pair's old session: past the
/// limit it fails with the provider's name and can be retried, and the old
/// session's unsubscribe is still not overtaken.
#[tokio::test(start_paused = true)]
async fn a_resubscribe_gives_up_on_an_old_session_that_never_finishes() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let first = dm.client_session();
    first
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_next_close(gate.clone()).await;
    first
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    wait_until(|| ctrl.unsubscribes() == 1).await;

    let second = dm.client_session();
    let started = tokio::time::Instant::now();
    let stalled = second
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await;

    assert!(
        matches!(
            &stalled,
            Err(datamancer::Error::TeardownPending { instrument, kind: EventKind::Trade, waited })
                if instrument.symbol() == "AAPL" && *waited == datamancer::LIVE_TURN_LIMIT
        ),
        "{stalled:?}"
    );
    assert_eq!(started.elapsed(), Duration::from_secs(30));
    assert_eq!(ctrl.live_starts(), 1, "the provider was not asked");

    gate.notify_one();
    second
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .expect("the retry, once the old session has finished");
    let _ = second.close().await;
    let _ = first.close().await;
}

/// A pair's old session has finished unsubscribing at the provider before the
/// pair's next session subscribes there, so a provider that keeps one route
/// per pair cannot have the old teardown remove the new subscription.
#[tokio::test]
async fn a_resubscribed_pair_waits_for_its_old_sessions_unsubscribe() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let first = dm.client_session();
    first
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_next_close(gate.clone()).await;
    first
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    wait_until(|| ctrl.unsubscribes() == 1).await;

    let second = dm.client_session();
    let mut stream = second.take_events().await.unwrap();
    let mut subscribing = second
        .queue_subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .expect("queue the subscribe");
    let early = tokio::time::timeout(Duration::from_millis(200), &mut subscribing).await;
    assert!(
        early.is_err(),
        "the subscribe must wait for the old session's unsubscribe"
    );
    assert_eq!(ctrl.live_starts(), 1, "the provider was not asked yet");

    gate.notify_one();
    subscribing.await.expect("subscribe after the unsubscribe");
    ctrl.push("AAPL", trade("AAPL", 1)).await;
    let (data, _) = drain_data(&mut stream, 1).await;
    assert_eq!(data.len(), 1, "the new subscription's route survived");
    let _ = second.close().await;
    let _ = first.close().await;
}

/// Two clients' subscribes to a pair a third client is still creating are
/// not failed by that third client giving up: each looks again and joins
/// or creates a live session.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_joins_survive_the_creator_giving_up() {
    let mut failures = Vec::new();
    for round in 0..200 {
        let (provider, ctrl) = FakeProvider::new("fake", false);
        let gate = Arc::new(tokio::sync::Notify::new());
        ctrl.gate_next_subscribe(gate.clone()).await;
        let dm = Datamancer::builder()
            .provider_arc(provider)
            .build()
            .unwrap();
        let creator = dm.client_session();
        let joiners = [dm.client_session(), dm.client_session()];
        let subscribe = |client: &datamancer::ClientSession| {
            client
                .queue_subscribe(
                    inst("AAPL"),
                    EventKind::Trade,
                    live(),
                    PersistenceOptions::none(),
                )
                .expect("queue the subscribe")
        };
        let creating = subscribe(&creator);
        wait_until(|| ctrl.live_starts() == 1).await;
        let joining = joiners.each_ref().map(subscribe);
        tokio::time::sleep(Duration::from_millis(20)).await;

        // The creator's caller gives up; its provider subscribe then returns.
        drop(creating);
        gate.notify_one();

        for (i, join) in joining.into_iter().enumerate() {
            let joined = tokio::time::timeout(Duration::from_secs(5), join)
                .await
                .expect("the join was never answered");
            if let Err(e) = joined {
                failures.push(format!("round {round} joiner {i}: {e:?}"));
            }
        }
        for client in joiners {
            let _ = client.close().await;
        }
        let _ = creator.close().await;
    }
    assert!(
        failures.is_empty(),
        "{} joins failed in 200 rounds: {:?}",
        failures.len(),
        &failures[..failures.len().min(4)]
    );
}

/// How a test makes a pair's open fail: its live start or its subscribe.
enum OpenFails {
    Start(StartError),
    Subscribe(SubscribeError),
}

/// Every way a pair's open fails: each [`StartError`] a live start returns
/// and each [`SubscribeError`] a live subscribe returns.
fn open_failures() -> [(&'static str, OpenFails); 9] {
    [
        (
            "start refused",
            OpenFails::Start(StartError::ProviderRefused {
                message: "not permitted".to_string(),
            }),
        ),
        (
            "start provider",
            OpenFails::Start(StartError::Provider {
                message: "reconnecting".to_string(),
            }),
        ),
        (
            "start unauthenticated",
            OpenFails::Start(StartError::Unauthenticated {
                message: "key refused".to_string(),
            }),
        ),
        (
            "start disabled",
            OpenFails::Start(StartError::ProviderDisabled),
        ),
        (
            "subscribe refused",
            OpenFails::Subscribe(SubscribeError::ProviderRefused {
                message: "symbol not permitted".to_string(),
            }),
        ),
        (
            "subscribe provider",
            OpenFails::Subscribe(SubscribeError::Provider {
                message: "reconnecting".to_string(),
            }),
        ),
        (
            "subscribe unauthenticated",
            OpenFails::Subscribe(SubscribeError::Unauthenticated {
                message: "key refused".to_string(),
            }),
        ),
        (
            "subscribe disabled",
            OpenFails::Subscribe(SubscribeError::ProviderDisabled),
        ),
        (
            "subscribe unsupported",
            OpenFails::Subscribe(SubscribeError::UnsupportedEventKind),
        ),
    ]
}

/// Every client queued to join a pair whose open fails is told the error
/// its creator is told, the same variant with the same fields, for every
/// [`StartError`] a live start returns and every [`SubscribeError`] a live
/// subscribe returns, and none retries the open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_queued_joiner_gets_the_same_error_as_its_creator() {
    const JOINERS: usize = 16;
    for (name, failure) in open_failures() {
        let (provider, ctrl) = FakeProvider::new("fake", false);
        let gate = Arc::new(tokio::sync::Notify::new());
        let expected = match failure {
            OpenFails::Start(error) => {
                let expected = format!(
                    "{:?}",
                    SubscribeError::from(error.clone()).into_error(&aapl_trades())
                );
                ctrl.fail_start(error).await;
                ctrl.gate_next_start(gate.clone()).await;
                expected
            }
            OpenFails::Subscribe(error) => {
                let expected = format!("{:?}", error.clone().into_error(&aapl_trades()));
                ctrl.fail_subscribe("AAPL", error).await;
                ctrl.gate_next_subscribe(gate.clone()).await;
                expected
            }
        };
        let dm = Datamancer::builder()
            .provider_arc(provider)
            .build()
            .unwrap();
        let subscribe = |client: &datamancer::ClientSession| {
            client
                .queue_subscribe(
                    inst("AAPL"),
                    EventKind::Trade,
                    live(),
                    PersistenceOptions::none(),
                )
                .expect("queue the subscribe")
        };
        let creator = dm.client_session();
        let creating = subscribe(&creator);
        wait_until(|| ctrl.live_starts() == 1).await;
        let joiners: Vec<_> = (0..JOINERS).map(|_| dm.client_session()).collect();
        let joining: Vec<_> = joiners.iter().map(subscribe).collect();
        tokio::time::sleep(Duration::from_millis(20)).await;

        gate.notify_one();
        let creators = creating.await.expect_err("the open fails");
        assert_eq!(format!("{creators:?}"), expected, "{name}: the creator");
        let mut wrong = Vec::new();
        for (i, join) in joining.into_iter().enumerate() {
            let answer = tokio::time::timeout(Duration::from_secs(5), join)
                .await
                .expect("the join was never answered");
            if !answer.as_ref().is_err_and(|e| format!("{e:?}") == expected) {
                wrong.push(format!("joiner {i}: {answer:?}"));
            }
        }
        assert!(
            wrong.is_empty(),
            "{name}: {} of {JOINERS} joiners were not told the creator's error:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
        assert_eq!(ctrl.live_starts(), 1, "{name}: no joiner retried the open");
        for client in joiners {
            let _ = client.close().await;
        }
        let _ = creator.close().await;
    }
}

/// A provider's refusal names no provider; the session widens it into an
/// error naming its own, for the creator of the pair's session and for a
/// client queued to join it alike.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_widened_refusal_names_the_sessions_provider() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.refuse_subscribe("AAPL", "symbol not permitted").await;
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_next_subscribe(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let subscribe = |client: &datamancer::ClientSession| {
        client
            .queue_subscribe(
                inst("AAPL"),
                EventKind::Trade,
                live(),
                PersistenceOptions::none(),
            )
            .expect("queue the subscribe")
    };
    let creator = dm.client_session();
    let creating = subscribe(&creator);
    wait_until(|| ctrl.live_starts() == 1).await;
    let joiner = dm.client_session();
    let joining = subscribe(&joiner);
    tokio::time::sleep(Duration::from_millis(20)).await;
    gate.notify_one();
    let creators = creating.await.expect_err("the open fails");
    let joiners = tokio::time::timeout(Duration::from_secs(5), joining)
        .await
        .expect("the join was never answered")
        .expect_err("the join fails");
    for (who, error) in [("creator", creators), ("joiner", joiners)] {
        assert!(
            matches!(
                &error,
                datamancer::Error::ProviderRefused { provider, message }
                    if *provider == fake() && message == "symbol not permitted"
            ),
            "the {who}: {error:?}"
        );
    }
    let _ = joiner.close().await;
    let _ = creator.close().await;
}

/// A client that subscribes to a pair after its open failed opens it afresh,
/// though a client queued before the failure has not been answered yet: the
/// failure was told to the clients waiting on it, and the provider may have
/// recovered since.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_subscribe_after_a_failed_open_opens_afresh() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.refuse_subscribe("AAPL", "symbol not permitted").await;
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_next_subscribe(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let subscribe = |client: &datamancer::ClientSession| {
        client
            .queue_subscribe(
                inst("AAPL"),
                EventKind::Trade,
                live(),
                PersistenceOptions::none(),
            )
            .expect("queue the subscribe")
    };
    let creator = dm.client_session();
    let creating = subscribe(&creator);
    wait_until(|| ctrl.live_starts() == 1).await;
    // A joiner finds the session being created and is held in its admission,
    // the session in hand.
    let release = ctrl.hold_next_open();
    let queued = dm.client_session();
    let queuing = subscribe(&queued);
    wait_until(|| ctrl.holding()).await;

    gate.notify_one();
    creating.await.expect_err("the open is refused");
    ctrl.accept_subscribes().await;
    let late = dm.client_session();
    let lates = tokio::time::timeout(Duration::from_secs(5), subscribe(&late))
        .await
        .expect("the late subscribe was never answered");

    release.send(()).expect("the held joiner waits");
    let queueds = tokio::time::timeout(Duration::from_secs(5), queuing)
        .await
        .expect("the queued join was never answered");
    assert!(
        lates.is_ok(),
        "a subscribe after the failure opens afresh: {lates:?}"
    );
    assert_eq!(
        ctrl.live_starts(),
        2,
        "the late subscribe started its own open"
    );
    assert!(
        matches!(
            &queueds,
            Err(datamancer::Error::ProviderRefused { message, .. })
                if message == "symbol not permitted"
        ),
        "the joiner queued before the failure is told it: {queueds:?}"
    );
    for client in [late, queued, creator] {
        let _ = client.close().await;
    }
}

/// Every client subscribing to a pair whose old session never finishes gives
/// up at the limit: each waits on the old session for itself, and none waits
/// on another's wait.
#[tokio::test(start_paused = true)]
async fn every_subscriber_of_a_stuck_pair_gives_up_at_the_limit() {
    const CLIENTS: usize = 12;
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let first = dm.client_session();
    first
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_next_close(gate.clone()).await;
    first
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    wait_until(|| ctrl.unsubscribes() == 1).await;

    let started = tokio::time::Instant::now();
    let mut waiting = tokio::task::JoinSet::new();
    for n in 0..CLIENTS {
        let client = dm.client_session();
        waiting.spawn(async move {
            let answer = client
                .subscribe(
                    inst("AAPL"),
                    EventKind::Trade,
                    live(),
                    PersistenceOptions::none(),
                )
                .await;
            (n, started.elapsed(), answer.map(|_| ()), client)
        });
    }
    let mut outcomes = Vec::new();
    while let Some(done) = waiting.join_next().await {
        let (n, waited, answer, client) = done.unwrap();
        outcomes.push((n, waited, answer));
        drop(client);
    }
    outcomes.sort_by_key(|(_, waited, _)| *waited);
    let report: Vec<String> = outcomes
        .iter()
        .map(|(n, waited, answer)| format!("client {n}: {}s {answer:?}", waited.as_secs()))
        .collect();
    assert_eq!(ctrl.live_starts(), 1, "the provider was not asked");
    assert!(
        outcomes.iter().all(|(_, waited, answer)| {
            *waited <= Duration::from_secs(30)
                && matches!(
                    answer,
                    Err(datamancer::Error::TeardownPending { instrument, kind: EventKind::Trade, waited })
                        if instrument.symbol() == "AAPL" && *waited == datamancer::LIVE_TURN_LIMIT
                )
        }),
        "not every subscribe failed with Error::TeardownPending at 30 s:\n{}",
        report.join("\n")
    );
    gate.notify_one();
    let _ = first.close().await;
}

/// Two clients waiting on a pair's old session both end subscribed once it
/// finishes: one creates the pair's new session and the other joins it.
#[tokio::test]
async fn two_waiters_on_an_old_session_share_the_new_one() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let first = dm.client_session();
    first
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_next_close(gate.clone()).await;
    first
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    wait_until(|| ctrl.unsubscribes() == 1).await;

    let waiters = [dm.client_session(), dm.client_session()];
    let waiting = waiters.each_ref().map(|client| {
        client
            .queue_subscribe(
                inst("AAPL"),
                EventKind::Trade,
                live(),
                PersistenceOptions::none(),
            )
            .expect("queue the subscribe")
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(ctrl.live_starts(), 1, "the provider was not asked yet");

    gate.notify_one();
    for subscribe in waiting {
        subscribe
            .await
            .expect("subscribed once the old session finished");
    }
    assert_eq!(ctrl.live_starts(), 2, "one new session serves both");
    for client in waiters {
        let _ = client.close().await;
    }
    let _ = first.close().await;
}

#[tokio::test]
async fn multiplex_interleaves_two_instruments_in_arrival_order() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    client
        .subscribe(
            inst("MSFT"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();

    ctrl.push("AAPL", trade("AAPL", 100)).await;
    ctrl.push("MSFT", trade("MSFT", 200)).await;
    ctrl.push("AAPL", trade("AAPL", 300)).await;

    let (data, _) = drain_data(&mut stream, 3).await;
    // Every event appears.
    assert_eq!(data.len(), 3);
    // Each (instrument, kind) substream is internally seq-monotonic (source-stamped).
    let aapl: Vec<u64> = data.iter().filter(|d| d.0 == "AAPL").map(|d| d.2).collect();
    let msft: Vec<u64> = data.iter().filter(|d| d.0 == "MSFT").map(|d| d.2).collect();
    // The states take no slot: each subscription's data starts at 0.
    assert_eq!(aapl, vec![0, 1]);
    assert_eq!(msft, vec![0]);
    // No cross-pair order is asserted (arrival order only).
    let _ = client.close().await;
}

#[tokio::test]
async fn client_output_stream_does_not_restamp_seq() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    for ts in [100, 200, 300] {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    let (data, _) = drain_data(&mut stream, 3).await;
    // The seq a client observes equals the source-stamped seq, 0..2: the
    // opening state and the state up take none.
    assert_eq!(data.iter().map(|d| d.2).collect::<Vec<_>>(), vec![0, 1, 2]);
    let _ = client.close().await;
}

#[tokio::test]
async fn runtime_subscribe_adds_instrument_midstream() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 100)).await;

    // Subscribe a second symbol mid-drain.
    client
        .subscribe(
            inst("MSFT"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    ctrl.push("MSFT", trade("MSFT", 200)).await;

    let mut saw_msft_data = false;
    let mut saw_msft_sub = false;
    while !(saw_msft_data && saw_msft_sub) {
        match next_ev(&mut stream).await {
            MarketEvent::Trade(t) if t.instrument.symbol() == "MSFT" => saw_msft_data = true,
            ev => {
                if let Some((subscription, SubscriptionState::Up { .. })) = stream_state(&ev)
                    && subscription.instrument.symbol() == "MSFT"
                {
                    saw_msft_sub = true;
                }
            }
        }
    }
    let _ = client.close().await;
}

#[tokio::test]
async fn runtime_unsubscribe_removes_instrument_midstream() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    client
        .subscribe(
            inst("MSFT"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let _ = drain_data(&mut stream, 1).await;

    // Unsubscribe MSFT: expect the client-local end of the subscription.
    client
        .unsubscribe(inst("MSFT"), EventKind::Trade)
        .await
        .unwrap();
    let mut saw_ended = false;
    while !saw_ended {
        let ev = next_ev(&mut stream).await;
        if let Some((subscription, state)) = stream_state(&ev)
            && subscription.instrument.symbol() == "MSFT"
            && state == SubscriptionState::Ended
        {
            assert_eq!(ev.seq(), None, "a control takes no seq");
            saw_ended = true;
        }
    }
    assert_eq!(
        client.subscriptions().await,
        vec![(inst("AAPL"), EventKind::Trade)]
    );
    let _ = client.close().await;
}

/// Controls take no `seq`: two prints of one subscription with only
/// controls between them are numbered one after the other, and no control
/// carries a `seq`. A provider error between them is no control at all.
#[tokio::test]
async fn controls_between_two_prints_leave_their_seqs_consecutive() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    subscribe_live(&client, "AAPL").await;
    let mut stream = client.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    ctrl.send("AAPL", aapl_trade_state(MarketDataState::Delayed))
        .await;
    ctrl.send("AAPL", fanout_error("venue hiccup")).await;
    ctrl.push("AAPL", trade("AAPL", 101)).await;

    let mut seqs = Vec::new();
    let mut controls = 0;
    while seqs.len() < 2 {
        let ev = next_ev(&mut stream).await;
        match &ev {
            MarketEvent::Trade(t) => seqs.push(t.seq.0),
            MarketEvent::Control(_) => {
                assert_eq!(ev.seq(), None, "a control carries no seq: {ev:?}");
                controls += 1;
            }
            other => panic!("unexpected event {other:?}"),
        }
    }
    assert!(controls >= 1, "the state change came between");
    assert_eq!(seqs[1], seqs[0] + 1, "{seqs:?}");
    let _ = client.close().await;
}

#[tokio::test]
async fn two_clients_sharing_one_authoritative_see_identical_seq_source_ts() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let a = dm.client_session();
    let b = dm.client_session();
    a.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        live(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    b.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        live(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    // Sharing: only one provider connection.
    assert_eq!(ctrl.live_starts(), 1);
    let mut sa = a.take_events().await.unwrap();
    let mut sb = b.take_events().await.unwrap();

    ctrl.push("AAPL", trade("AAPL", 100)).await;
    ctrl.push("AAPL", trade("AAPL", 200)).await;

    for stream in [&mut sa, &mut sb] {
        let (data, _) = drain_data(stream, 2).await;
        assert_eq!(
            data.iter().map(|d| (d.1, d.2)).collect::<Vec<_>>(),
            vec![(100, 0), (200, 1)]
        );
    }
    let _ = a.close().await;
    let _ = b.close().await;
}

#[tokio::test]
async fn slow_client_does_not_stall_co_subscriber() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let slow = dm.client_session();
    let fast = dm.client_session();
    slow.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        live(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    fast.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        live(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    // `slow` never takes its stream (its events buffer in its own ring); `fast`
    // must keep receiving promptly regardless.
    let mut fast_stream = fast.take_events().await.unwrap();
    for ts in [100, 200, 300] {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    let (data, _) = drain_data(&mut fast_stream, 3).await;
    assert_eq!(
        data.iter().map(|d| d.1).collect::<Vec<_>>(),
        vec![100, 200, 300]
    );
    let _ = slow.close().await;
    let _ = fast.close().await;
}

/// A consumer that stops reading backs its channels up into the fan-out,
/// whose full channel drops the prints that follow: the pair's snapshot
/// counts each one the consumer never reads.
#[tokio::test]
async fn loss_in_the_fan_out_is_counted() {
    const PUSHED: i64 = 4000;
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    for ts in 1..=PUSHED {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut read = 0_u64;
    let mut gaps = 0;
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(200), stream.next()).await {
        match ev {
            MarketEvent::Trade(_) => read += 1,
            MarketEvent::Control(c) if matches!(c.kind, ControlKind::Gap { .. }) => gaps += 1,
            _ => {}
        }
    }
    let snap = dm.snapshot().await.unwrap();
    let lost = snap.authoritative_sessions[0].fanout_lost;
    assert!(lost > 0, "the fan-out lost nothing; read {read}");
    assert!(gaps > 0, "a loss is told by a Gap");
    assert_eq!(snap.client_sessions[0].resume_buffer.dropped_events, 0);
    assert_eq!(lost + read, u64::try_from(PUSHED).unwrap());
    let _ = client.close().await;
}

#[tokio::test]
async fn last_referrer_drop_tears_down_authoritative_session() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let a = dm.client_session();
    let b = dm.client_session();
    a.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        live(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    b.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        live(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    assert_eq!(ctrl.live_starts(), 1);

    // Drop both referrers: the authoritative session tears down.
    drop(a);
    drop(b);
    wait_until(|| ctrl.unsubscribes() == 1).await;

    // The registry slot cleared: a fresh open creates a NEW authoritative
    // session (a second provider connection).
    let c = dm.client_session();
    c.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        live(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    wait_until(|| ctrl.live_starts() == 2).await;
    let _ = c.close().await;
}

/// A subscribe whose caller gave up leaves no subscription behind, so the
/// caller's retry is a subscribe of its own.
#[tokio::test(start_paused = true)]
async fn a_subscribe_whose_caller_gave_up_leaves_no_subscription() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_next_subscribe(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let abandoned = tokio::time::timeout(
        Duration::from_secs(1),
        client.subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        ),
    )
    .await;
    assert!(abandoned.is_err(), "the subscribe must still be waiting");

    gate.notify_one();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .expect("the retry is a new subscribe");
    let _ = client.close().await;
}

/// A join cancelled once its subscriber is queued, before or after the
/// session takes it, leaves no referrer behind: once a real referrer leaves,
/// the session counts only the one left, with no further event to reap the
/// cancelled one.
#[tokio::test]
async fn a_cancelled_join_leaves_no_referrer() {
    for taken_first in [false, true] {
        let (provider, _ctrl) = FakeProvider::new("fake", false);
        let dm = Datamancer::builder()
            .provider_arc(provider)
            .build()
            .unwrap();
        let stays = dm.client_session();
        let leaves = dm.client_session();
        for client in [&stays, &leaves] {
            client
                .subscribe(
                    inst("AAPL"),
                    EventKind::Trade,
                    live(),
                    PersistenceOptions::none(),
                )
                .await
                .unwrap();
        }

        let mut join = Box::pin(dm.session(
            inst("AAPL"),
            EventKind::Trade,
            datamancer::Scope::live(),
            PersistenceOptions::none(),
        ));
        assert!(
            futures::poll!(join.as_mut()).is_pending(),
            "the join waits on the session's answer"
        );
        if taken_first {
            // Let the session add the subscriber and answer before the cancel.
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        drop(join);

        leaves.close().await.unwrap();
        let referrers = || {
            dm.snapshot_live()
                .authoritative_sessions
                .first()
                .map(|s| s.subscriber_refcount)
        };
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while referrers() != Some(1) {
            assert!(
                tokio::time::Instant::now() < deadline,
                "taken first: {taken_first}; referrers: {:?}",
                referrers()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let _ = stays.close().await;
    }
}

#[tokio::test]
async fn authoritative_survives_while_one_referrer_remains() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let a = dm.client_session();
    let b = dm.client_session();
    a.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        live(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    b.subscribe(
        inst("AAPL"),
        EventKind::Trade,
        live(),
        PersistenceOptions::none(),
    )
    .await
    .unwrap();
    let mut sb = b.take_events().await.unwrap();

    // Drop one referrer; the symbol keeps flowing to the survivor and the
    // upstream stays subscribed (no unsubscribe yet).
    drop(a);
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let (data, _) = drain_data(&mut sb, 1).await;
    assert_eq!(data[0].1, 100);
    assert_eq!(ctrl.unsubscribes(), 0, "upstream stays subscribed");
    assert_eq!(ctrl.live_starts(), 1, "no new connection");
    let _ = b.close().await;
}

#[tokio::test]
async fn per_client_overflow_reports_one_gap_per_affected_instrument() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(4)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    client
        .subscribe(
            inst("MSFT"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();

    // Never take the stream: events buffer into the per-client ring (cap 4).
    // Push 5 of each so each instrument overflows. Interleave so both lose their
    // earliest events.
    for ts in [100, 200, 300, 400, 500] {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
        ctrl.push("MSFT", trade("MSFT", ts + 1000)).await;
    }

    // Barrier: let the controller drain the substreams into its ring.
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut stream = client.take_events().await.unwrap();
    // Collect gaps until both instruments are accounted for, then survivors.
    let mut gaps: HashMap<String, (i64, i64)> = HashMap::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while gaps.len() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "missing gaps: {gaps:?}"
        );
        if let MarketEvent::Control(c) = next_ev(&mut stream).await
            && let ControlKind::Gap {
                subscription,
                span: Some(span),
            } = c.kind
        {
            gaps.insert(
                subscription.instrument.symbol().to_string(),
                (span.from_source_ts.0, span.to_source_ts.0),
            );
        }
    }
    // Exactly one Gap per affected instrument, spans within each symbol's range.
    let aapl = gaps.get("AAPL").expect("AAPL gap");
    let msft = gaps.get("MSFT").expect("MSFT gap");
    assert!(aapl.0 >= 100 && aapl.1 <= 501, "AAPL span {aapl:?}");
    assert!(msft.0 >= 1100 && msft.1 <= 1501, "MSFT span {msft:?}");
    let _ = client.close().await;
}

/// Each subscription's state rides through the multiplex as its own: a
/// provider's connect and acknowledgement on two subscriptions are each
/// subscription's state, told once per change.
#[tokio::test]
async fn each_subscriptions_state_rides_through_the_multiplex() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    // Two substreams on the same provider; each is connected and acknowledged.
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    client
        .subscribe(
            inst("MSFT"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    // Drive a couple of data events to flush the controls through.
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    ctrl.push("MSFT", trade("MSFT", 200)).await;

    let mut states: HashMap<String, Vec<SubscriptionState>> = HashMap::new();
    let mut data = 0;
    while data < 2 {
        let ev = next_ev(&mut stream).await;
        if matches!(ev, MarketEvent::Trade(_)) {
            data += 1;
        } else if let Some((subscription, state)) = stream_state(&ev) {
            states
                .entry(subscription.instrument.symbol().to_string())
                .or_default()
                .push(state);
        }
    }
    let told = vec![
        SubscriptionState::Pending,
        SubscriptionState::Up {
            data: MarketDataState::Unknown,
        },
    ];
    assert_eq!(states.get("AAPL"), Some(&told));
    assert_eq!(states.get("MSFT"), Some(&told));
    let _ = client.close().await;
}

/// A venue error from the fake provider, naming no subscription.
fn fanout_error(message: &str) -> ProviderEvent {
    ProviderEvent::Error {
        message: message.to_string(),
    }
}

/// A refused subscribe of the one subscription it arrives on.
fn subscription_error(message: &str) -> ProviderEvent {
    ProviderEvent::SubscribeFailed {
        message: message.to_string(),
    }
}

/// The provider's `Disconnected` after a connection reset.
fn disconnected() -> ProviderEvent {
    ProviderEvent::Disconnected {
        reason: "reset".to_string(),
        cause: datamancer::DisconnectCause::Error,
    }
}

/// Read until `last` trade's `source_ts`, counting the `Gap`s; a control
/// other than a `Gap` or a state fails the test.
async fn gaps_until(stream: &mut datamancer::EventStream, last: i64) -> usize {
    let mut gaps = 0;
    loop {
        match next_ev(stream).await {
            MarketEvent::Trade(t) if t.source_ts.0 == last => return gaps,
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Gap { .. } => gaps += 1,
                ControlKind::Stream { .. } => {}
                ControlKind::SessionClosing => panic!("the session closed"),
            },
            _ => {}
        }
    }
}

/// The fake provider's notices, as their texts.
async fn notices(dm: &Datamancer) -> Vec<String> {
    dm.snapshot()
        .await
        .unwrap()
        .providers
        .into_iter()
        .filter(|p| p.provider == fake())
        .flat_map(|p| p.notices.into_iter().map(|n| n.text))
        .collect()
}

/// Subscribe `client` to `symbol`'s live trades.
async fn subscribe_live(client: &datamancer::ClientSession, symbol: &str) {
    client
        .subscribe(
            inst(symbol),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
}

async fn two_symbol_client(
    dm: &Datamancer,
) -> (datamancer::ClientSession, datamancer::EventStream) {
    let client = dm.client_session();
    for symbol in ["AAPL", "MSFT"] {
        subscribe_live(&client, symbol).await;
    }
    let stream = client.take_events().await.unwrap();
    (client, stream)
}

/// A provider's error is a notice of its provider, stamped when it arrived:
/// it rides on no subscription's stream, and the copies the provider sends
/// on each subscription's sink are one notice.
#[tokio::test]
async fn a_provider_error_is_a_notice_and_on_no_stream() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    let error = fanout_error("HTTP 403");
    ctrl.send("AAPL", error.clone()).await;
    ctrl.send("MSFT", error).await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    ctrl.push("MSFT", trade("MSFT", 200)).await;
    let (_, mut controls) = drain_data(&mut stream, 2).await;
    // Both copies are in before the next error: each session takes its
    // sink in order.
    ctrl.send("AAPL", subscription_error("subscribe refused"))
        .await;
    ctrl.push("AAPL", trade("AAPL", 300)).await;
    controls.extend(drain_data(&mut stream, 1).await.1);
    for control in &controls {
        assert!(
            matches!(control, ControlKind::Stream { .. }),
            "only states ride the stream here: {controls:?}"
        );
    }
    let snap = dm.snapshot().await.unwrap();
    let notices: Vec<_> = snap
        .providers
        .iter()
        .find(|p| p.provider == fake())
        .unwrap()
        .notices
        .iter()
        .map(|n| (n.text.clone(), n.at.0 > 0 && n.at <= snap.captured_at))
        .collect();
    assert_eq!(
        notices,
        vec![
            ("HTTP 403".to_string(), true),
            ("subscribe refused".to_string(), true),
        ]
    );
    let _ = client.close().await;
}

/// A retaken stream opens with a `Gap` of unknown span for each
/// subscription the dropped stream may have left unread, one that has gone
/// since (unsubscribed, or ended by its session) included: the dropped
/// stream was sent its prints before its `Ended`, and may have left them
/// unread.
#[tokio::test]
async fn a_retake_owes_a_gap_to_a_subscription_that_has_gone() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    for symbol in ["AAPL", "MSFT", "TSLA"] {
        subscribe_live(&client, symbol).await;
    }
    let mut stream = client.take_events().await.unwrap();
    for (symbol, ts) in [("AAPL", 100), ("MSFT", 200), ("TSLA", 300)] {
        ctrl.push(symbol, trade(symbol, ts)).await;
    }
    let _ = drain_data(&mut stream, 3).await;
    client
        .unsubscribe(inst("MSFT"), EventKind::Trade)
        .await
        .unwrap();
    ctrl.send("TSLA", ProviderEvent::Subscription { active: false })
        .await;
    let mut ended = Vec::new();
    while ended.len() < 2 {
        let ev = next_ev(&mut stream).await;
        if let Some((subscription, SubscriptionState::Ended)) = stream_state(&ev) {
            ended.push(subscription.instrument.symbol().to_string());
        }
    }
    ended.sort();
    assert_eq!(ended, ["MSFT", "TSLA"]);
    drop(stream);

    let mut stream = client.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 400)).await;
    let mut gaps = Vec::new();
    loop {
        match next_ev(&mut stream).await {
            MarketEvent::Trade(t) if t.source_ts.0 == 400 => break,
            MarketEvent::Control(c) => {
                if let ControlKind::Gap { subscription, .. } = c.kind {
                    gaps.push(subscription.instrument.symbol().to_string());
                }
            }
            _ => {}
        }
    }
    assert_eq!(gaps, ["AAPL", "MSFT", "TSLA"]);
    let _ = client.close().await;
}

#[tokio::test]
async fn session_closing_emitted_once_on_client_close() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let _ = drain_data(&mut stream, 1).await;

    client.close().await.unwrap();
    // Exactly one SessionClosing, then the stream ends. Substream closings are
    // suppressed.
    let mut closings = 0;
    loop {
        match tokio::time::timeout(Duration::from_secs(2), stream.next()).await {
            Ok(Some(MarketEvent::Control(c))) if matches!(c.kind, ControlKind::SessionClosing) => {
                closings += 1;
            }
            Ok(Some(_)) => {}
            Ok(None) => break,
            Err(elapsed) => panic!("stream did not end after close: {elapsed}"),
        }
    }
    assert_eq!(closings, 1, "exactly one SessionClosing on close");
}

#[tokio::test]
async fn unsubscribe_then_resubscribe_sends_the_current_state() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    // Hold a second referrer so the AAPL authoritative survives the unsubscribe.
    let keeper = dm.client_session();
    keeper
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();

    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(ctrl.live_starts(), 1, "shared authoritative");
    let mut stream = client.take_events().await.unwrap();

    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    // Re-subscribe: the authoritative still exists (keeper holds it), so its
    // current state, up, is sent to the rejoiner, after the end of its first
    // subscription.
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(ctrl.live_starts(), 1, "still shared, no new connection");

    read_to_state(&mut stream, SubscriptionState::Ended).await;
    read_to_state(
        &mut stream,
        SubscriptionState::Up {
            data: MarketDataState::Unknown,
        },
    )
    .await;
    let _ = client.close().await;
    let _ = keeper.close().await;
}

/// Replayed history moves a stream's `seq` position, but the live timestamps
/// come only from the live tail.
#[tokio::test]
async fn a_backfill_leaves_the_live_timestamps_alone() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(vec![trade("AAPL", 1), trade("AAPL", 3)])
        .await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();

    let (replayed, _) = drain_data(&mut stream, 2).await;
    assert_eq!(replayed.len(), 2);
    let snap = dm.snapshot().await.unwrap();
    let session = &snap.authoritative_sessions[0];
    assert_eq!(session.last_source_ts, None, "a replayed print is not live");
    assert_eq!(session.last_rx_ts, None, "a replayed print is not live");
    assert_eq!(session.latency_ns, None);
    assert_eq!(session.seq_position, Some(Seq(1)));

    ctrl.push("AAPL", trade("AAPL", 300)).await;
    drain_data(&mut stream, 1).await;
    let snap = dm.snapshot().await.unwrap();
    assert_eq!(
        snap.authoritative_sessions[0].last_source_ts,
        Some(Timestamp(300))
    );
}

/// A client subscription with `backfill_from` gets the library's seam: the
/// history first, then the live prints that arrived during the backfill in
/// arrival order, then the live tail — one monotonic `seq`, no `Gap` while
/// nothing was lost.
#[tokio::test]
async fn client_subscribe_with_backfill_serves_history_then_buffered_then_live() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1), trade("AAPL", 2)])
        .await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();

    let actual = client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(
        actual,
        Subscribed::created(LiveScope::backfill(Timestamp(0))),
        "the first subscriber creates the session"
    );
    assert_eq!(actual.history_from(), Some(Timestamp(0)));
    let mut stream = client.take_events().await.unwrap();

    // The provider is subscribed before the backfill runs, so a print that
    // lands while history is still being fetched is buffered, not lost.
    ctrl.push("AAPL", trade("AAPL", 200)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.notify_one();
    let (data, controls) = drain_data(&mut stream, 3).await;
    assert_eq!(
        data,
        vec![
            ("AAPL".to_string(), 1, 0),
            ("AAPL".to_string(), 2, 1),
            ("AAPL".to_string(), 200, 2),
        ]
    );
    assert_eq!(
        dm.snapshot().await.unwrap().authoritative_sessions[0].last_source_ts,
        Some(Timestamp(200)),
        "a print flushed at the seam is a live arrival"
    );

    // The live tail continues after the seam.
    ctrl.push("AAPL", trade("AAPL", 300)).await;
    let (tail, more_controls) = drain_data(&mut stream, 1).await;
    assert_eq!(tail, vec![("AAPL".to_string(), 300, 3)]);
    for control in controls.into_iter().chain(more_controls) {
        assert!(
            !matches!(control, ControlKind::Gap { .. }),
            "no Gap at a healthy seam, got {control:?}"
        );
    }
    let _ = client.close().await;
}

/// A backfill whose seam ring overflows reports the loss the way a resume
/// buffer does: one `Gap` right after the history, spanning the evicted
/// prints, and the evicted prints' `seq` slots left empty ahead of the
/// survivors, which follow in arrival order. The seam is the library's, so
/// its overflow is proved here rather than through a spawned daemon.
#[tokio::test]
async fn client_subscribe_with_backfill_leaves_a_real_hole_when_the_seam_ring_overflows() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1), trade("AAPL", 2)])
        .await;
    ctrl.gate_history(gate.clone()).await;
    // The seam ring is bounded like the resume buffer.
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(4)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();

    // Six prints land while the history is still gated; a ring of four
    // evicts the oldest two (100 and 200).
    for ts in [100, 200, 300, 400, 500, 600] {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.notify_one();

    // History, the Gap, the four survivors: seven events in delivery order,
    // with the subscription's states beside them.
    let mut seen = Vec::new();
    let mut states = Vec::new();
    while seen.len() < 7 {
        let ev = next_ev(&mut stream).await;
        match stream_state(&ev) {
            Some((_, state)) => states.push((seen.len(), state)),
            None => seen.push(ev),
        }
    }
    let describe = |ev: &MarketEvent| match ev {
        MarketEvent::Trade(t) => format!("trade ts={} seq={}", t.source_ts.0, t.seq.0),
        MarketEvent::Control(c) => format!("control {:?}", c.kind),
        other => format!("{other:?}"),
    };
    let listing: Vec<String> = seen.iter().map(describe).collect();
    let trade_at = |i: usize| match &seen[i] {
        MarketEvent::Trade(t) => (t.source_ts.0, t.seq.0),
        other => panic!("expected a trade at {i}, got {other:?}: {listing:?}"),
    };
    assert_eq!(trade_at(0), (1, 0), "{listing:?}");
    assert_eq!(trade_at(1), (2, 1), "{listing:?}");
    match &seen[2] {
        MarketEvent::Control(c) => match &c.kind {
            ControlKind::Gap {
                span: Some(span), ..
            } => {
                assert_eq!(span.from_source_ts.0, 100, "{listing:?}");
                assert_eq!(span.to_source_ts.0, 201, "{listing:?}");
            }
            other => panic!("expected a Gap, got {other:?}: {listing:?}"),
        },
        other => panic!("expected the Gap after the history, got {other:?}: {listing:?}"),
    }
    // Slots 2 and 3 belonged to the evicted prints and stay empty: the hole
    // is real, as after a resume-buffer overflow. The state the first live
    // print brought up is owed when that print is evicted, and goes out
    // ahead of the Gap, since every evicted print arrived under it; it
    // takes no slot.
    assert_eq!(
        (3..7).map(trade_at).collect::<Vec<_>>(),
        vec![(300, 4), (400, 5), (500, 6), (600, 7)],
        "the survivors follow the hole in arrival order: {listing:?}"
    );
    assert_eq!(
        states,
        [
            (0, SubscriptionState::Pending),
            (
                2,
                SubscriptionState::Up {
                    data: MarketDataState::Unknown
                }
            )
        ],
        "{listing:?}"
    );
    let _ = client.close().await;
}

/// A hole's size is the data lost. The provider's controls stay in the ring
/// and keep their slots after the hole.
#[tokio::test]
async fn a_seam_overflow_of_prints_leaves_a_hole_for_the_prints_only() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1), trade("AAPL", 2)])
        .await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(4)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();

    // Prints 100 and 200 are evicted; the state the acknowledgement brought
    // up stays.
    for ts in [100, 200, 300, 400, 500, 600] {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.notify_one();

    let mut trades = Vec::new();
    let mut gap_after = None;
    while trades.len() < 6 {
        match next_ev(&mut stream).await {
            MarketEvent::Trade(t) => trades.push((t.source_ts.0, t.seq.0)),
            MarketEvent::Control(c) if matches!(c.kind, ControlKind::Gap { .. }) => {
                gap_after = Some(trades.len());
            }
            MarketEvent::Control(_) => {}
            other => panic!("unexpected event: {other:?}"),
        }
    }
    assert_eq!(
        gap_after,
        Some(2),
        "the Gap follows the history: {trades:?}"
    );
    assert_eq!(
        trades,
        vec![(1, 0), (2, 1), (300, 4), (400, 5), (500, 6), (600, 7)],
        "slots 2 and 3, the evicted prints', stay empty; no control takes one"
    );
    let _ = client.close().await;
}

fn trades_from(first: i64, count: i64) -> Vec<ProviderData> {
    (first..first + count).map(|ts| trade("AAPL", ts)).collect()
}

/// Reads until `count` prints arrive and answers them and how many `Gap`s came
/// with them. Its wait outlasts the backfill stall limit.
async fn read_prints(stream: &mut datamancer::EventStream, count: usize) -> (Vec<i64>, usize) {
    let mut prints = Vec::new();
    let mut gaps = 0;
    while prints.len() < count {
        let next = tokio::time::timeout(Duration::from_secs(40), stream.next());
        match next.await.expect("prints stopped").expect("stream ended") {
            MarketEvent::Trade(t) => prints.push(t.source_ts.0),
            MarketEvent::Control(c) if matches!(c.kind, ControlKind::Gap { .. }) => gaps += 1,
            _ => {}
        }
    }
    (prints, gaps)
}

/// A history far longer than every channel on the way reaches a consumer that
/// reads late, whole: the replay runs at the speed the consumer reads.
#[tokio::test]
async fn a_backfill_reaches_a_slow_consumer_whole() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 5000)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (prints, gaps) = read_prints(&mut stream, 5000).await;
    assert_eq!(gaps, 0);
    assert_eq!(prints, (1..=5000).collect::<Vec<_>>());
    let _ = client.close().await;
}

/// The live arrivals buffered during a backfill are replayed at the same pace.
#[tokio::test]
async fn a_seam_flush_reaches_a_slow_consumer_whole() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 1)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    for ts in 100..5100 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.notify_one();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (prints, gaps) = read_prints(&mut stream, 5001).await;
    assert_eq!(gaps, 0);
    assert_eq!(prints.len(), 5001);
    let _ = client.close().await;
}

/// Reads until the print stamped `last` arrives and answers every `(ts, seq)`
/// on the way and how many `Gap`s came with them.
async fn read_through(stream: &mut datamancer::EventStream, last: i64) -> (Vec<(i64, u64)>, usize) {
    let mut prints = Vec::new();
    let mut gaps = 0;
    while prints.last().is_none_or(|p: &(i64, u64)| p.0 != last) {
        let next = tokio::time::timeout(Duration::from_secs(40), stream.next());
        match next.await.expect("prints stopped").expect("stream ended") {
            MarketEvent::Trade(t) => prints.push((t.source_ts.0, t.seq.0)),
            MarketEvent::Control(c) if matches!(c.kind, ControlKind::Gap { .. }) => gaps += 1,
            _ => {}
        }
    }
    (prints, gaps)
}

/// Reads until a `Gap` arrives, failing on the print stamped `tail`: the loss
/// comes ahead of it.
async fn read_to_gap(stream: &mut datamancer::EventStream, tail: i64) {
    loop {
        let next = tokio::time::timeout(Duration::from_secs(40), stream.next());
        match next.await.expect("prints stopped").expect("stream ended") {
            MarketEvent::Control(c) if matches!(c.kind, ControlKind::Gap { .. }) => return,
            MarketEvent::Trade(t) => assert!(t.source_ts.0 != tail, "no Gap before the live tail"),
            _ => {}
        }
    }
}

/// Subscribes a client to the backfill and takes its stream.
async fn backfilling_client(
    dm: &Datamancer,
) -> (datamancer::ClientSession, datamancer::EventStream) {
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let stream = client.take_events().await.unwrap();
    (client, stream)
}

/// Waits until `ctrl` has seen `count` history fetches start.
async fn wait_for_fetches(ctrl: &Ctrl, count: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while ctrl.fetches().await != count {
        assert!(tokio::time::Instant::now() < deadline, "fetches stuck");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Subscribes `symbol` with a backfill from 0 on a new client session.
async fn backfill_symbol(dm: &Datamancer, symbol: &str) -> datamancer::ClientSession {
    let client = dm.client_session();
    client
        .subscribe(
            inst(symbol),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    client
}

/// With room for one client backfill, a second waits until the first's
/// history ends and then fetches; a subscribe that joins takes no room.
#[tokio::test]
async fn a_client_backfill_past_the_limit_waits_for_the_history_before_it() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1), trade("MSFT", 1)])
        .await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .max_concurrent_client_backfills(std::num::NonZeroUsize::MIN)
        .build()
        .unwrap();
    let first = backfill_symbol(&dm, "AAPL").await;
    let mut first_stream = first.take_events().await.unwrap();
    wait_for_fetches(&ctrl, 1).await;
    let second = backfill_symbol(&dm, "MSFT").await;
    let mut second_stream = second.take_events().await.unwrap();
    let joiner = backfill_symbol(&dm, "AAPL").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(
        ctrl.fetches().await,
        1,
        "the second backfill fetched at once"
    );

    gate.notify_one();
    assert_eq!(read_prints(&mut first_stream, 1).await, (vec![1], 0));
    wait_for_fetches(&ctrl, 2).await;
    gate.notify_one();
    assert_eq!(read_prints(&mut second_stream, 1).await, (vec![1], 0));
    let _ = joiner.close().await;
    let _ = first.close().await;
    let _ = second.close().await;
}

/// A consumer that unsubscribes every pair before it reads is still told of
/// every end.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_end_reaches_the_stream_past_the_control_backlog() {
    const PAIRS: usize = 2100;
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(1)
        .build()
        .unwrap();
    let client = dm.client_session();
    let symbol = |i: usize| format!("S{i:04}");
    for i in 0..PAIRS {
        client
            .subscribe(
                inst(&symbol(i)),
                EventKind::Trade,
                live(),
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
    }
    let mut stream = client.take_events().await.unwrap();
    for i in 0..PAIRS {
        client
            .unsubscribe(inst(&symbol(i)), EventKind::Trade)
            .await
            .unwrap();
    }
    let mut ends = 0usize;
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(2), stream.next()).await {
        if let MarketEvent::Control(c) = ev
            && let ControlKind::Stream {
                state: SubscriptionState::Ended,
                ..
            } = c.kind
        {
            ends += 1;
        }
    }
    assert_eq!(ends, PAIRS, "every unsubscribe's end reaches the consumer");
    let _ = client.close().await;
}

/// A backfill queued behind the limit is not `Backfilling` until it holds
/// its place.
#[tokio::test]
async fn a_backfill_waiting_for_its_permit_does_not_read_backfilling() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1), trade("MSFT", 1)])
        .await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .max_concurrent_client_backfills(std::num::NonZeroUsize::MIN)
        .build()
        .unwrap();
    let first = backfill_symbol(&dm, "AAPL").await;
    let _first_stream = first.take_events().await.unwrap();
    wait_for_fetches(&ctrl, 1).await;
    let second = backfill_symbol(&dm, "MSFT").await;
    let _second_stream = second.take_events().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let backfilling = |symbol: &str| {
        let snapshot = futures::executor::block_on(dm.snapshot()).unwrap();
        snapshot
            .authoritative_sessions
            .iter()
            .find(|a| a.instrument.symbol() == symbol)
            .map(|a| a.backfilling)
    };
    assert_eq!(backfilling("AAPL"), Some(true), "the running backfill");
    assert_eq!(backfilling("MSFT"), Some(false), "the queued backfill");

    gate.notify_one();
    wait_for_fetches(&ctrl, 2).await;
    assert_eq!(backfilling("MSFT"), Some(true), "once it runs");
    gate.notify_one();
    let _ = first.close().await;
    let _ = second.close().await;
}

/// A session reports what its open reported; a historical one opened no
/// subscription.
#[tokio::test]
async fn a_session_reports_what_it_opened() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let scope = LiveScope::default();
    let created = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::Live(scope),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(created.subscribed(), Some(Subscribed::created(scope)));
    let joined = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::Live(scope),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert!(
        joined
            .subscribed()
            .is_some_and(|outcome| common::joined_as(outcome, scope, false)),
        "{:?}",
        joined.subscribed()
    );
    let historical = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::Historical {
                from: Timestamp(0),
                to: Timestamp(1),
            },
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(historical.subscribed(), None);
}

/// A `Session`'s backfill takes no room: it fetches while a client's backfill
/// holds the only slot.
#[tokio::test]
async fn a_sessions_backfill_is_outside_the_client_limit() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1), trade("MSFT", 1)])
        .await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .max_concurrent_client_backfills(std::num::NonZeroUsize::MIN)
        .build()
        .unwrap();
    let client = backfill_symbol(&dm, "AAPL").await;
    wait_for_fetches(&ctrl, 1).await;

    let session = dm
        .session(
            inst("MSFT"),
            EventKind::Trade,
            datamancer::Scope::live_backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    wait_for_fetches(&ctrl, 2).await;
    let _ = session.close().await;
    let _ = client.close().await;
}

/// A reader stopped during its seam flush holds no fetch slot: the next
/// client backfill fetches once the history has ended.
#[tokio::test(start_paused = true)]
async fn a_reader_stopped_in_the_seam_flush_holds_no_fetch_slot() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1), trade("MSFT", 1)])
        .await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .max_concurrent_client_backfills(std::num::NonZeroUsize::MIN)
        .build()
        .unwrap();
    let first = backfill_symbol(&dm, "AAPL").await;
    let _unread = first.take_events().await.unwrap();
    wait_for_fetches(&ctrl, 1).await;
    for ts in 2..=3000 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    let _second = backfill_symbol(&dm, "MSFT").await;

    gate.notify_one();
    wait_for_fetches(&ctrl, 2).await;
}

/// A waiting client backfill starts once the one fetching closes.
#[tokio::test]
async fn a_closed_backfill_lets_a_waiting_one_fetch() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("MSFT", 1)]).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .max_concurrent_client_backfills(std::num::NonZeroUsize::MIN)
        .build()
        .unwrap();
    let first = backfill_symbol(&dm, "AAPL").await;
    wait_for_fetches(&ctrl, 1).await;
    let second = backfill_symbol(&dm, "MSFT").await;
    let mut second_stream = second.take_events().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(ctrl.fetches().await, 1);

    first.close().await.unwrap();
    wait_for_fetches(&ctrl, 2).await;
    gate.notify_one();
    assert_eq!(read_prints(&mut second_stream, 1).await, (vec![1], 0));
    let _ = second.close().await;
}

/// A disconnect that meets a full stream reaches the reader once it has read
/// its way to room, with no event after it to carry it.
#[tokio::test(start_paused = true)]
async fn a_refused_disconnect_arrives_when_the_reader_drains() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    for ts in 1..=10_000 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    ctrl.send("AAPL", disconnected()).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut gaps = 0;
    loop {
        let next = tokio::time::timeout(Duration::from_secs(40), stream.next());
        let ev = next
            .await
            .expect("the disconnect never came")
            .expect("stream ended");
        if let MarketEvent::Control(c) = ev {
            match c.kind {
                ControlKind::Stream {
                    state: SubscriptionState::Down { .. },
                    ..
                } => break,
                ControlKind::Gap { .. } => gaps += 1,
                _ => {}
            }
        }
    }
    assert!(gaps > 0, "the stream was never full");
    let _ = client.close().await;
}

/// A reader that stops is waited on for 30 s in all, then stops pacing: the
/// other gets the whole history and the stopped one's loss is a `Gap`.
#[tokio::test(start_paused = true)]
async fn a_reader_that_held_another_30s_stops_pacing() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 5000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (stopped, mut stopped_stream) = backfilling_client(&dm).await;
    let (reader, mut stream) = backfilling_client(&dm).await;
    gate.notify_one();

    let started = tokio::time::Instant::now();
    let (prints, gaps) = read_prints(&mut stream, 5000).await;
    assert_eq!(gaps, 0);
    assert_eq!(prints, (1..=5000).collect::<Vec<_>>());
    let waited = started.elapsed();
    assert!(waited >= Duration::from_secs(30), "waited {waited:?}");
    assert!(waited < Duration::from_secs(31), "waited {waited:?}");

    let (_, stopped_gaps) = read_prints(&mut stopped_stream, 1000).await;
    assert_eq!(stopped_gaps, 0, "the first prints were delivered");
    ctrl.push("AAPL", trade("AAPL", 9000)).await;
    read_to_gap(&mut stopped_stream, 9000).await;
    let _ = stopped.close().await;
    let _ = reader.close().await;
}

/// A sole reader that keeps taking events is waited on for as long as the
/// replay lasts, past 30 s in all, and loses nothing.
#[tokio::test(start_paused = true)]
async fn a_lone_steady_reader_is_waited_on_past_30s() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 6000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = backfilling_client(&dm).await;
    gate.notify_one();

    let mut prints = Vec::new();
    while prints.len() < 6000 {
        let ev = next_ev(&mut stream).await;
        assert!(
            !matches!(&ev, MarketEvent::Control(c) if matches!(c.kind, ControlKind::Gap { .. })),
            "a steady reader lost events: {ev:?}"
        );
        if let MarketEvent::Trade(t) = ev {
            prints.push(t.source_ts.0);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(prints, (1..=6000).collect::<Vec<_>>());
    let _ = client.close().await;
}

/// A sole reader that takes events and then stops has 30 s from its last
/// event, however long the replay waited on it before.
#[tokio::test(start_paused = true)]
async fn a_lone_reader_that_stops_is_released_after_30s() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 5000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = backfilling_client(&dm).await;
    gate.notify_one();
    tokio::time::sleep(Duration::from_secs(29)).await;
    for _ in 0..200 {
        next_ev(&mut stream).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    tokio::time::sleep(Duration::from_secs(29)).await;
    assert!(
        dm.snapshot().await.unwrap().authoritative_sessions[0].backfilling,
        "released before 30 s without an event"
    );
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_replay_over(&dm).await;
    drop(client);
    drop(stream);
}

/// Two stopped readers are both waited on from the start, so the replay goes
/// on after 30 s with nobody reading.
#[tokio::test(start_paused = true)]
async fn a_stopped_pair_stops_pacing_after_30s() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 5000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (first, _first_stream) = backfilling_client(&dm).await;
    let (second, _second_stream) = backfilling_client(&dm).await;
    gate.notify_one();
    tokio::time::sleep(Duration::from_secs(31)).await;
    assert_replay_over(&dm).await;
    drop(first);
    drop(second);
}

/// Each stopped reader has its own 30 s: one that resumes after 10 s is
/// charged no further and gets the whole history, which goes on once the
/// other's 30 s are spent.
#[tokio::test(start_paused = true)]
async fn each_stopped_reader_has_its_own_30s() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 5000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (stopped, mut stopped_stream) = backfilling_client(&dm).await;
    let (resumed, mut stream) = backfilling_client(&dm).await;
    gate.notify_one();
    tokio::time::sleep(Duration::from_secs(10)).await;

    let started = tokio::time::Instant::now();
    let (prints, gaps) = read_prints(&mut stream, 5000).await;
    assert_eq!((prints.len(), gaps), (5000, 0));
    let waited = started.elapsed();
    assert!(waited >= Duration::from_secs(20), "waited {waited:?}");
    assert!(waited < Duration::from_secs(21), "waited {waited:?}");

    read_prints(&mut stopped_stream, 1000).await;
    ctrl.push("AAPL", trade("AAPL", 9000)).await;
    read_to_gap(&mut stopped_stream, 9000).await;
    let _ = stopped.close().await;
    let _ = resumed.close().await;
}

/// Charges the first reader out while the second reads, leaving the second
/// stopped as the replay's only pacer.
async fn charge_out_first_of(
    dm: &Datamancer,
    gate: &tokio::sync::Notify,
) -> (
    (datamancer::ClientSession, datamancer::EventStream),
    (datamancer::ClientSession, datamancer::EventStream),
) {
    let first = backfilling_client(dm).await;
    let mut second = backfilling_client(dm).await;
    gate.notify_one();
    let (prints, gaps) = read_prints(&mut second.1, 5000).await;
    assert_eq!((prints.len(), gaps), (5000, 0));
    (first, second)
}

/// Reads to the print stamped `tail`, checking that every history print up to
/// `last` was delivered in order or reported in a `Gap`.
async fn read_all_accounted(mut stream: datamancer::EventStream, last: i64, tail: i64) {
    let mut seen = 0;
    let mut gaps: Vec<(i64, i64)> = Vec::new();
    loop {
        let next = tokio::time::timeout(Duration::from_secs(40), stream.next());
        match next.await.expect("prints stopped").expect("stream ended") {
            MarketEvent::Trade(t) if t.source_ts.0 == tail => break,
            MarketEvent::Trade(t) => {
                let ts = t.source_ts.0;
                let missed = seen + 1..ts;
                assert!(ts > seen, "{ts} came after {seen}");
                for lost in missed {
                    assert!(
                        gaps.iter().any(|g| (g.0..g.1).contains(&lost)),
                        "{lost} neither delivered nor reported"
                    );
                }
                seen = ts;
            }
            MarketEvent::Control(c) => {
                if let ControlKind::Gap {
                    span: Some(span), ..
                } = c.kind
                {
                    gaps.push((span.from_source_ts.0, span.to_source_ts.0));
                }
            }
            other => panic!("unexpected event {other:?}"),
        }
    }
    assert!(
        seen == last || gaps.iter().any(|g| (g.0..g.1).contains(&last)),
        "the history ended at {seen}, gaps {gaps:?}"
    );
}

/// The replay has ended: a joiner hears no backfill is in flight.
async fn assert_replay_over(dm: &Datamancer) {
    let joined = dm
        .client_session()
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::default(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(
        joined,
        Subscribed::joined(LiveScope::backfill(Timestamp(0)))
    );
}

/// The replay waits on the last pacer while a reader that has stopped pacing
/// has room: it is charged like any other, so that reader gets the rest of the
/// history, what it missed as a `Gap`, and the live tail.
#[tokio::test(start_paused = true)]
async fn an_unpaced_reader_is_not_starved_by_the_last_pacer() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 20000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let ((charged, stream), (last_pacer, _unread)) = charge_out_first_of(&dm, &gate).await;

    let reader = tokio::spawn(read_all_accounted(stream, 20000, 90000));
    tokio::time::sleep(Duration::from_secs(31)).await;
    assert_replay_over(&dm).await;
    ctrl.push("AAPL", trade("AAPL", 90000)).await;
    reader.await.unwrap();
    drop(charged);
    drop(last_pacer);
}

/// A stopped reader whose only co-subscriber leaves is still waited on, and
/// stops pacing once that wait reaches 30 s in all.
#[tokio::test(start_paused = true)]
async fn a_reader_left_alone_goes_on_being_charged() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 5000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (stopped, mut stream) = backfilling_client(&dm).await;
    let (leaver, mut leaver_stream) = backfilling_client(&dm).await;
    gate.notify_one();
    read_prints(&mut leaver_stream, 2000).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    drop(leaver_stream);
    leaver.close().await.unwrap();
    tokio::time::sleep(Duration::from_secs(26)).await;
    assert_replay_over(&dm).await;

    read_prints(&mut stream, 1000).await;
    ctrl.push("AAPL", trade("AAPL", 9000)).await;
    read_to_gap(&mut stream, 9000).await;
    let _ = stopped.close().await;
}

/// A reader leaving while the replay waits on it ends the wait at once: the
/// co-subscriber gets everything and the session reaches its live loop.
#[tokio::test(start_paused = true)]
async fn a_replay_goes_on_when_the_reader_it_waits_on_leaves() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 5000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (stopped, stopped_stream) = backfilling_client(&dm).await;
    let (reader, mut stream) = backfilling_client(&dm).await;
    gate.notify_one();
    let (mut prints, gaps) = read_prints(&mut stream, 2000).await;
    assert_eq!(gaps, 0);
    tokio::time::sleep(Duration::from_secs(5)).await;

    let started = tokio::time::Instant::now();
    drop(stopped_stream);
    stopped.close().await.unwrap();
    let (rest, gaps) = read_prints(&mut stream, 3000).await;
    assert_eq!(gaps, 0);
    prints.extend(rest);
    assert_eq!(prints, (1..=5000).collect::<Vec<_>>());
    assert!(started.elapsed() < Duration::from_secs(1));

    tokio::time::sleep(Duration::from_millis(10)).await;
    ctrl.push("AAPL", trade("AAPL", 9000)).await;
    assert_eq!(read_prints(&mut stream, 1).await, (vec![9000], 0));
    let joined = dm
        .client_session()
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::default(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(
        joined,
        Subscribed::joined(LiveScope::backfill(Timestamp(0)))
    );
    let _ = reader.close().await;
}

/// A subscriber joining while the seam flush waits gets what is left of it and
/// then the live tail, gapless and in `seq` order.
#[tokio::test]
async fn a_join_during_the_flush_gets_the_rest_in_order() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 1)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (creator, mut stream) = backfilling_client(&dm).await;
    for ts in 100..5100 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;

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
    assert_eq!(
        outcome,
        Subscribed::joined(LiveScope::backfill(Timestamp(0))).with_backfill_in_flight()
    );
    let mut joined_stream = joiner.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 9000)).await;
    let tail = tokio::spawn(async move { read_through(&mut joined_stream, 9000).await });

    let (prints, gaps) = read_through(&mut stream, 9000).await;
    assert_eq!((prints.len(), gaps), (5002, 0));
    let (joined_prints, gaps) = tail.await.unwrap();
    assert_eq!(gaps, 0);
    assert!(
        joined_prints.len() > 1,
        "the join came before the flush ended"
    );
    assert!(joined_prints.windows(2).all(|p| p[1].1 == p[0].1 + 1));
    assert_eq!(
        joined_prints[..],
        prints[prints.len() - joined_prints.len()..]
    );
    assert_replay_over(&dm).await;
    let _ = creator.close().await;
    let _ = joiner.close().await;
}

/// The replay waits on a stopped creator for 30 s, then it stops pacing: the
/// joiner gets the rest in order and the session reaches live.
#[tokio::test(start_paused = true)]
async fn a_join_during_the_flush_of_a_stopped_creator_reaches_live() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 1)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (creator, _unread) = backfilling_client(&dm).await;
    for ts in 100..5100 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;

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
    assert_eq!(
        outcome,
        Subscribed::joined(LiveScope::backfill(Timestamp(0))).with_backfill_in_flight()
    );
    let mut stream = joiner.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 9000)).await;

    let started = tokio::time::Instant::now();
    let (prints, gaps) = read_through(&mut stream, 9000).await;
    assert_eq!(gaps, 0);
    assert!(prints.windows(2).all(|p| p[1].1 == p[0].1 + 1));
    let waited = started.elapsed();
    assert!(waited >= Duration::from_secs(29), "waited {waited:?}");
    assert!(waited < Duration::from_secs(31), "waited {waited:?}");

    assert_replay_over(&dm).await;
    ctrl.push("AAPL", trade("AAPL", 9001)).await;
    assert_eq!(read_prints(&mut stream, 1).await, (vec![9001], 0));
    drop(creator);
    drop(joiner);
}

/// Once the backfill has finished, a joiner hears none is running.
#[tokio::test]
async fn a_joiner_after_the_backfill_hears_none_is_in_flight() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 2)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let backfill = LiveScope::backfill(Timestamp(0));
    let none = PersistenceOptions::none();
    let creator = dm.client_session();
    creator
        .subscribe(inst("AAPL"), EventKind::Trade, backfill, none)
        .await
        .unwrap();
    let mut stream = creator.take_events().await.unwrap();
    read_prints(&mut stream, 2).await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    read_prints(&mut stream, 1).await;

    let joined = dm
        .client_session()
        .subscribe(inst("AAPL"), EventKind::Trade, LiveScope::default(), none)
        .await
        .unwrap();
    assert_eq!(joined, Subscribed::joined(backfill));
    let _ = creator.close().await;
}

/// A client's backfill older than the limit is refused whether it would create
/// the session or join it, and a `Session` is not limited.
#[tokio::test]
async fn a_client_backfill_past_the_limit_is_refused() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 1)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .max_client_backfill(Duration::from_hours(1))
        .build()
        .unwrap();
    let none = PersistenceOptions::none();
    let too_old = LiveScope::backfill(Timestamp(0));
    let refused = |outcome: Result<Subscribed>| {
        assert!(
            matches!(outcome, Err(datamancer::Error::BackfillTooOld { .. })),
            "{outcome:?}"
        );
    };
    let client = dm.client_session();
    refused(
        client
            .subscribe(inst("AAPL"), EventKind::Trade, too_old, none)
            .await,
    );

    let now = i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos(),
    )
    .unwrap();
    let recent = LiveScope::backfill(Timestamp(now - 1_000_000_000));
    client
        .subscribe(inst("AAPL"), EventKind::Trade, recent, none)
        .await
        .expect("inside the limit");
    refused(
        dm.client_session()
            .subscribe(inst("AAPL"), EventKind::Trade, too_old, none)
            .await,
    );
    let _ = client.close().await;

    dm.session(
        inst("MSFT"),
        EventKind::Trade,
        datamancer::Scope::live_backfill(Timestamp(0)),
        none,
    )
    .await
    .expect("a session is not limited");
}

/// Live arrivals keep landing while a paced seam flush waits, so the provider
/// never parks on a full channel, and they reach the consumer after the flush.
#[tokio::test]
async fn a_paced_seam_flush_keeps_taking_live_arrivals() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 1)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    for ts in 100..4100 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The flush now waits on an unread stream; more than a channel's worth
    // lands behind it.
    tokio::time::timeout(Duration::from_secs(2), async {
        for ts in 5000..8000 {
            ctrl.push("AAPL", trade("AAPL", ts)).await;
        }
    })
    .await
    .expect("the provider must not park");

    let joined = tokio::time::timeout(
        Duration::from_secs(1),
        dm.client_session().subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::default(),
            PersistenceOptions::none(),
        ),
    )
    .await
    .expect("a join must not wait on the flush")
    .unwrap();
    assert!(matches!(joined, Subscribed::Joined { .. }));

    let (prints, gaps) = read_prints(&mut stream, 7001).await;
    assert_eq!(gaps, 0);
    assert!(prints.is_sorted());
    let _ = client.close().await;
}

/// A seam overflow's `Gap` costs a slow consumer nothing after it: every
/// survivor arrives.
#[tokio::test]
async fn a_slow_consumer_gets_every_survivor_of_a_seam_overflow() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 3000)).await;
    let attached = Arc::new(tokio::sync::Notify::new());
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_history(attached.clone()).await;
    ctrl.pause_history_after(2900, gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(64)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    attached.notify_one();
    for ts in 5000..5200 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.notify_one();

    let (prints, gaps) = read_prints(&mut stream, 3064).await;
    assert_eq!(gaps, 1);
    assert_eq!(prints.last(), Some(&5199));
    let _ = client.close().await;
}

/// Two readers that keep reading, one a beat behind the other, are held back
/// by that beat alone: neither stops pacing, however long the replay lasts,
/// and neither loses anything.
#[tokio::test(start_paused = true)]
async fn two_steady_readers_a_beat_apart_both_stay_paced() {
    async fn read_steadily(mut stream: datamancer::EventStream, beat: Duration) -> Vec<i64> {
        tokio::time::sleep(beat).await;
        let mut prints = Vec::new();
        while prints.len() < 6000 {
            let ev = next_ev(&mut stream).await;
            assert!(
                !matches!(&ev, MarketEvent::Control(c) if matches!(c.kind, ControlKind::Gap { .. })),
                "a steady reader lost events: {ev:?}"
            );
            if let MarketEvent::Trade(t) = ev {
                prints.push(t.source_ts.0);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        prints
    }

    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 6000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (first, first_stream) = backfilling_client(&dm).await;
    let (second, second_stream) = backfilling_client(&dm).await;
    gate.notify_one();

    let first_reader = tokio::spawn(read_steadily(first_stream, Duration::ZERO));
    let second_reader = tokio::spawn(read_steadily(second_stream, Duration::from_millis(1)));
    let whole = (1..=6000).collect::<Vec<_>>();
    assert_eq!(first_reader.await.unwrap(), whole);
    assert_eq!(second_reader.await.unwrap(), whole);
    let _ = first.close().await;
    let _ = second.close().await;
}

/// A consumer that keeps reading, too slowly, can hold a shared replay back for
/// a bounded time in all, however often it frees a slot.
#[tokio::test(start_paused = true)]
async fn a_slow_reader_cannot_hold_a_co_subscriber_back_for_long() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 5000)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let backfill = LiveScope::backfill(Timestamp(0));
    let none = PersistenceOptions::none();
    let slow = dm.client_session();
    slow.subscribe(inst("AAPL"), EventKind::Trade, backfill, none)
        .await
        .unwrap();
    let mut slow_stream = slow.take_events().await.unwrap();
    let reader = dm.client_session();
    reader
        .subscribe(inst("AAPL"), EventKind::Trade, backfill, none)
        .await
        .unwrap();
    let mut stream = reader.take_events().await.unwrap();
    gate.notify_one();
    let slow_reader = tokio::spawn(async move {
        while slow_stream.next().await.is_some() {
            tokio::time::sleep(Duration::from_secs(29)).await;
        }
    });

    let started = tokio::time::Instant::now();
    let (prints, gaps) = read_prints(&mut stream, 5000).await;
    assert_eq!((prints.len(), gaps), (5000, 0));
    assert!(started.elapsed() < Duration::from_secs(40));
    slow_reader.abort();
    let _ = reader.close().await;
}

/// Taking a stream late hands over the buffered events without blocking the
/// client: a subscribe answers before the consumer reads, and everything still
/// arrives, in order.
#[tokio::test]
async fn a_late_take_keeps_the_client_answering() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 5000)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let none = PersistenceOptions::none();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            none,
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let mut stream = client.take_events().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    tokio::time::timeout(
        Duration::from_secs(1),
        client.subscribe(inst("MSFT"), EventKind::Trade, LiveScope::default(), none),
    )
    .await
    .expect("subscribe must not wait on the consumer")
    .unwrap();

    let (prints, gaps) = read_prints(&mut stream, 5000).await;
    assert_eq!(gaps, 0);
    assert_eq!(prints, (1..=5000).collect::<Vec<_>>());
    let _ = client.close().await;
}

/// The resume buffer's occupancy counts what a late take left undelivered, and
/// falls as the consumer reads it.
#[tokio::test(start_paused = true)]
async fn a_late_take_reports_its_backlog_in_occupancy() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 3000)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(3000)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let occupancy = |dm: &Datamancer| {
        dm.snapshot_live().client_sessions[0]
            .resume_buffer
            .occupancy
    };
    assert_eq!(occupancy(&dm), 3000, "detached ring holds the history");

    let mut stream = client.take_events().await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        occupancy(&dm) > 0,
        "a backlog the consumer has not read is in the resume buffer"
    );

    let (prints, _) = read_prints(&mut stream, 3000).await;
    assert_eq!(prints.len(), 3000);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(occupancy(&dm), 0, "nothing left once read");
    let _ = client.close().await;
}

/// A client's own controls reach a reading consumer whatever the buffer's size.
#[tokio::test]
async fn an_unsubscribe_control_arrives_with_a_zero_resume_buffer() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(0)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::default(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    let _ = client.close().await;
}

/// A client whose stream is full and unread still answers: its next subscribe
/// waits on nothing, and its close on the consumer for a bounded time.
#[tokio::test]
async fn a_client_with_an_unread_stream_still_answers() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 5000)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let none = PersistenceOptions::none();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            none,
        )
        .await
        .unwrap();
    let _unread = client.take_events().await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    tokio::time::timeout(
        Duration::from_secs(1),
        client.subscribe(inst("MSFT"), EventKind::Trade, LiveScope::default(), none),
    )
    .await
    .expect("subscribe must not wait on the stream")
    .unwrap();
    tokio::time::timeout(Duration::from_secs(4), client.close())
        .await
        .expect("close must stop waiting on the stream")
        .unwrap();
}

/// A sole consumer slower than the feed cannot keep a seam flush going: once
/// the flush has lost a whole ring, the session reaches its live loop.
#[tokio::test(start_paused = true)]
async fn a_flush_ends_when_the_feed_outruns_the_consumer() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 1)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(3000)
        .build()
        .unwrap();
    let backfill = LiveScope::backfill(Timestamp(0));
    let none = PersistenceOptions::none();
    let client = dm.client_session();
    client
        .subscribe(inst("AAPL"), EventKind::Trade, backfill, none)
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    for ts in 100..3100 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.notify_one();
    tokio::time::sleep(Duration::from_millis(50)).await;
    for ts in 5000..12000 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    read_prints(&mut stream, 1).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let joined = dm
        .client_session()
        .subscribe(inst("AAPL"), EventKind::Trade, LiveScope::default(), none)
        .await
        .unwrap();
    assert_eq!(joined, Subscribed::joined(backfill));
}

/// A flush that has lost a whole ring ends with no help from the consumer: the
/// loss itself cuts a reader that never reads again loose.
#[tokio::test(start_paused = true)]
async fn a_flush_that_lost_a_ring_ends_for_a_stopped_reader() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 1)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(3000)
        .build()
        .unwrap();
    let (client, _unread) = backfilling_client(&dm).await;
    for ts in 100..3100 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.notify_one();
    tokio::time::sleep(Duration::from_millis(50)).await;
    for ts in 5000..12000 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_replay_over(&dm).await;
    drop(client);
}

/// Past the whole-ring threshold, an arrival that evicts nothing costs a full
/// reader nothing: it stays paced and every survivor reaches it.
#[tokio::test(start_paused = true)]
async fn an_arrival_past_the_threshold_that_evicts_nothing_unpaces_nobody() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let attached = Arc::new(tokio::sync::Notify::new());
    let last_print = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 2000)).await;
    ctrl.gate_history(attached.clone()).await;
    ctrl.pause_history_after(1999, last_print.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(100)
        .build()
        .unwrap();
    let (stopped, _unread) = backfilling_client(&dm).await;
    let (reader, mut stream) = backfilling_client(&dm).await;
    attached.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;
    read_prints(&mut stream, 50).await;
    for ts in 5000..5100 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    last_print.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The flush waits on the stopped reader. These lose a whole ring, which
    // stops it pacing; the flush then fills the reader and waits on it.
    for ts in 5100..5258 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    ctrl.push("AAPL", trade("AAPL", 9000)).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (prints, _) = read_through(&mut stream, 9000).await;
    let survivors = &prints[prints.len() - 31..prints.len() - 1];
    assert!(survivors.windows(2).all(|p| p[1].0 == p[0].0 + 1));
    assert_eq!(survivors.last().map(|p| p.0), Some(5257));
    drop(stopped);
    drop(reader);
}

/// A tap log that fills the provider's channel at the first append and looks
/// at it `READ_AFTER` appends later.
#[derive(Default)]
struct ProbeTap {
    sink: std::sync::OnceLock<mpsc::Sender<ProviderEvent>>,
    appended: AtomicUsize,
    read_meanwhile: AtomicBool,
    looked: AtomicBool,
}

impl ProbeTap {
    const READ_AFTER: usize = 500;
}

#[async_trait]
impl TapLog for ProbeTap {
    async fn append(&self, _ev: &MarketEvent) -> Result<()> {
        let sink = self.sink.get().expect("the sink is set");
        let appended = self.appended.fetch_add(1, Ordering::SeqCst);
        if appended == 0 {
            while sink
                .try_send(ProviderEvent::Data(trade("AAPL", 9000)))
                .is_ok()
            {}
        } else if appended == Self::READ_AFTER {
            self.read_meanwhile
                .store(sink.capacity() > 0, Ordering::SeqCst);
            self.looked.store(true, Ordering::SeqCst);
        }
        Ok(())
    }
    async fn flush(&self) -> Result<()> {
        Ok(())
    }
    fn as_replay_source(&self) -> Box<dyn ReplaySource> {
        unreachable!("the test replays nothing")
    }
}

/// A flush with room for everything still reads the provider as it goes.
#[tokio::test]
async fn a_flush_with_room_still_reads_arrivals() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 1)).await;
    ctrl.gate_history(gate.clone()).await;
    let tap = Arc::new(ProbeTap::default());
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .tap_log_arc(tap.clone())
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none().with_tap_log(true),
        )
        .await
        .unwrap();
    let _unread = client.take_events().await.unwrap();
    for ts in 100..1600 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    let sink = ctrl.shared.lock().await.sinks.get("AAPL").cloned();
    tap.sink.set(sink.expect("subscribed")).unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.notify_one();

    wait_until(|| tap.looked.load(Ordering::SeqCst)).await;
    assert!(tap.read_meanwhile.load(Ordering::SeqCst));
    drop(client);
}

/// A little overflow in a flush costs a reader that keeps up only what was
/// evicted: pacing holds, every survivor arrives, and the hole is the loss.
#[tokio::test]
async fn a_small_flush_overflow_keeps_a_reader_paced() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 2300)).await;
    let attached = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_history(attached.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(100)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    attached.notify_one();
    for ts in 5000..5100 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    // Reading this much lets the history finish, and the flush begins full.
    tokio::time::sleep(Duration::from_millis(100)).await;
    read_prints(&mut stream, 270).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    for ts in 5100..5140 {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut trades = Vec::new();
    let mut gaps = 0;
    while trades.len() < 2130 {
        let next = tokio::time::timeout(Duration::from_secs(5), stream.next());
        match next.await.expect("prints stopped").expect("stream ended") {
            MarketEvent::Trade(t) => trades.push((t.source_ts.0, t.seq.0)),
            MarketEvent::Control(c) if matches!(c.kind, ControlKind::Gap { .. }) => gaps += 1,
            _ => {}
        }
    }
    assert_eq!(gaps, 1);
    let last_history = trades.iter().find(|t| t.0 == 2300).expect("history").1;
    // Live print 5000 takes the slot after the history; the state the
    // first live print brought up takes none.
    for (ts, seq) in trades.iter().filter(|t| t.0 >= 5000) {
        let slot = u64::try_from(ts - 5000).unwrap() + 1;
        assert_eq!(
            *seq,
            last_history + slot,
            "a lost print leaves its slot empty"
        );
    }
    let _ = client.close().await;
}

/// A sole reader that never reads again stops pacing once the replay has
/// waited on it for 30 s: the backfill ends, and the reader gets what it
/// missed as a `Gap` ahead of the live tail.
#[tokio::test(start_paused = true)]
async fn a_stopped_sole_reader_stops_pacing_after_30s() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 5000)).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = backfilling_client(&dm).await;
    tokio::time::sleep(Duration::from_secs(31)).await;
    assert_replay_over(&dm).await;

    let (_, gaps) = read_prints(&mut stream, 1000).await;
    assert_eq!(gaps, 0, "the first prints were delivered");
    ctrl.push("AAPL", trade("AAPL", 9000)).await;
    read_to_gap(&mut stream, 9000).await;
    let _ = client.close().await;
}

/// A cache that answers `lookup` or `store` only when told to.
struct GatedCache {
    gate: Arc<tokio::sync::Notify>,
    gate_store: bool,
    stored: Arc<AtomicUsize>,
}

#[async_trait]
impl HistoricalCache for GatedCache {
    async fn lookup(&self, _key: &CacheKey) -> Result<Option<CacheCoverage>> {
        if !self.gate_store {
            self.gate.notified().await;
        }
        Ok(None)
    }
    async fn store(&self, _key: &CacheKey, _events: &[MarketEvent]) -> Result<()> {
        if self.gate_store {
            self.gate.notified().await;
        }
        self.stored.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
    fn as_replay_source(&self, _key: CacheKey) -> Box<dyn ReplaySource> {
        unreachable!("the gate holds the backfill before any replay")
    }
}

/// A backfill waiting on its cache still answers a joiner.
#[tokio::test]
async fn a_join_is_answered_while_the_backfill_waits_on_its_cache() {
    join_during_cache_wait(false).await;
    join_during_cache_wait(true).await;
}

async fn join_during_cache_wait(gate_store: bool) {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .historical_cache(Box::new(GatedCache {
            gate: gate.clone(),
            gate_store,
            stored: Arc::default(),
        }))
        .build()
        .unwrap();
    let creator = dm.client_session();
    creator
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    let joiner = dm.client_session();
    let outcome = tokio::time::timeout(
        Duration::from_secs(1),
        joiner.subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::default(),
            PersistenceOptions::none(),
        ),
    )
    .await
    .expect("the join must not wait on the cache")
    .unwrap();
    assert!(matches!(outcome, Subscribed::Joined { .. }));
    gate.notify_one();
    let _ = joiner.close().await;
    let _ = creator.close().await;
}

/// A backfill waiting on its cache keeps reading the provider, so the shared
/// hub never parks, and the arrivals reach the seam ring.
#[tokio::test]
async fn live_arrivals_are_read_while_the_cache_answers() {
    arrivals_during_cache_wait(false).await;
    arrivals_during_cache_wait(true).await;
}

async fn arrivals_during_cache_wait(gate_store: bool) {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 1)).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .historical_cache(Box::new(GatedCache {
            gate: gate.clone(),
            gate_store,
            stored: Arc::default(),
        }))
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;

    tokio::time::timeout(Duration::from_secs(2), async {
        for ts in 100..2148 {
            ctrl.push("AAPL", trade("AAPL", ts)).await;
        }
    })
    .await
    .expect("the provider must not park");
    gate.notify_one();

    let (prints, gaps) = read_prints(&mut stream, 2049).await;
    assert_eq!(gaps, 0);
    let expected: Vec<i64> = std::iter::once(1).chain(100..2148).collect();
    assert_eq!(prints, expected);
    let _ = client.close().await;
}

/// A close during a held store releases the provider at once, with nothing
/// waiting on the cache, and the store still reaches its end.
#[tokio::test]
async fn a_close_during_a_held_store_leaves_the_provider_free() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(trades_from(1, 1)).await;
    let gate = Arc::new(tokio::sync::Notify::new());
    let stored = Arc::new(AtomicUsize::new(0));
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .historical_cache(Box::new(GatedCache {
            gate: gate.clone(),
            gate_store: true,
            stored: stored.clone(),
        }))
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    client.close().await.unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        for ts in 100..2148 {
            ctrl.push("AAPL", trade("AAPL", ts)).await;
        }
    })
    .await
    .expect("the provider must not park");
    wait_until(|| ctrl.unsubscribes() == 1).await;
    assert_eq!(stored.load(Ordering::SeqCst), 0);

    gate.notify_one();
    wait_until(|| stored.load(Ordering::SeqCst) == 1).await;
}

fn historical() -> Scope {
    Scope::Historical {
        from: Timestamp(0),
        to: Timestamp(10),
    }
}

/// A historical session answers a close while its cache plans the range.
#[tokio::test]
async fn a_historical_close_is_answered_while_the_cache_plans() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .historical_cache(Box::new(GatedCache {
            gate: Arc::default(),
            gate_store: false,
            stored: Arc::default(),
        }))
        .build()
        .unwrap();
    let session = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            historical(),
            PersistenceOptions::cached(),
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::timeout(Duration::from_secs(1), session.close())
        .await
        .expect("the close must not wait on the cache")
        .unwrap();
}

/// A historical session queued behind another's fetch answers a close.
#[tokio::test]
async fn a_close_queued_behind_the_fetch_slot_is_answered() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .historical_cache(Box::new(GatedCache {
            gate: Arc::default(),
            gate_store: true,
            stored: Arc::default(),
        }))
        .build()
        .unwrap();
    let cached = PersistenceOptions::cached();
    let holder = dm
        .session(inst("AAPL"), EventKind::Trade, historical(), cached)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let queued = dm
        .session(inst("AAPL"), EventKind::Trade, historical(), cached)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    tokio::time::timeout(Duration::from_secs(1), queued.close())
        .await
        .expect("the close must not wait on the slot")
        .unwrap();
    drop(holder);
}

/// The seam ring keeps the subscription's state when its prints overflow it:
/// the stream still carries the session's `Stream` state, a joiner after the
/// backfill is sent it once its own subscribe has opened `Pending` (a
/// subscription's first event on a stream is its state), and the state costs
/// no print its place.
#[tokio::test]
async fn a_seam_overflow_keeps_the_subscription_state_for_every_subscriber() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1), trade("AAPL", 2)])
        .await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(4)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();

    // The subscription's state leads the ring; four prints fill it and a
    // fifth evicts print 100, not the state.
    for ts in [100, 200, 300, 400, 500] {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.notify_one();

    let mut trades = Vec::new();
    let mut up_after = None;
    while trades.len() < 6 {
        match next_ev(&mut stream).await {
            MarketEvent::Trade(t) => trades.push((t.source_ts.0, t.seq.0)),
            MarketEvent::Control(c) => {
                if matches!(
                    c.kind,
                    ControlKind::Stream {
                        state: SubscriptionState::Up { .. },
                        ..
                    }
                ) {
                    up_after = Some(trades.len());
                }
            }
            other => panic!("unexpected event: {other:?}"),
        }
    }
    assert_eq!(
        up_after,
        Some(2),
        "the kept state follows the history: {trades:?}"
    );
    assert_eq!(
        trades,
        vec![(1, 0), (2, 1), (200, 3), (300, 4), (400, 5), (500, 6)],
        "slot 2, the evicted print's, stays empty; no control takes one"
    );

    let joiner = dm.client_session();
    joiner
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut replayed = joiner.take_events().await.unwrap();
    let opening = next_ev(&mut replayed).await;
    assert_eq!(
        stream_state(&opening),
        Some((aapl_trades(), SubscriptionState::Pending)),
        "{opening:?}"
    );
    match next_ev(&mut replayed).await {
        MarketEvent::Control(c) => assert!(
            matches!(
                c.kind,
                ControlKind::Stream {
                    state: SubscriptionState::Up { .. },
                    ..
                }
            ),
            "{c:?}"
        ),
        other => panic!("expected the subscription's current state, got {other:?}"),
    }
    let _ = joiner.close().await;
    let _ = client.close().await;
}

/// Options no backend can serve are refused whether the subscribe creates the
/// session or joins it, so the answer never depends on who arrived first.
#[tokio::test]
async fn client_subscribe_refuses_options_no_backend_serves() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let live = LiveScope::default();
    for options in [
        PersistenceOptions::cached(),
        PersistenceOptions::none().with_tap_log(true),
    ] {
        let refused = client
            .subscribe(inst("AAPL"), EventKind::Trade, live, options)
            .await;
        assert!(
            matches!(refused, Err(datamancer::Error::PersistenceRequired)),
            "creator: {refused:?}"
        );
    }

    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live,
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let joiner = dm.client_session();
    let refused = joiner
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live,
            PersistenceOptions::cached(),
        )
        .await;
    assert!(
        matches!(refused, Err(datamancer::Error::PersistenceRequired)),
        "joiner: {refused:?}"
    );
    let _ = client.close().await;
    let _ = joiner.close().await;
}

/// The pair's authoritative session is created with the first subscriber's
/// scope; a later subscriber joins it as is and is told the session's scope.
#[tokio::test]
async fn client_subscribe_reports_the_shared_sessions_actual_scope() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1)]).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let backfill = LiveScope::backfill(Timestamp(0));

    // AAPL: opened with a backfill; a pure-live joiner is told so while the
    // backfill is still in flight.
    let first = dm.client_session();
    assert_eq!(
        first
            .subscribe(
                inst("AAPL"),
                EventKind::Trade,
                backfill,
                PersistenceOptions::none()
            )
            .await
            .unwrap(),
        Subscribed::created(backfill)
    );
    let second = dm.client_session();
    assert_eq!(
        second
            .subscribe(
                inst("AAPL"),
                EventKind::Trade,
                live(),
                PersistenceOptions::none()
            )
            .await
            .unwrap(),
        Subscribed::joined(backfill).with_backfill_in_flight(),
        "a joiner is told the session's scope, not its own request"
    );
    assert_eq!(ctrl.live_starts(), 1, "the pair is shared, not reopened");

    // MSFT: opened pure-live; a backfill request joins it and is told so.
    assert_eq!(
        first
            .subscribe(
                inst("MSFT"),
                EventKind::Trade,
                live(),
                PersistenceOptions::none()
            )
            .await
            .unwrap(),
        Subscribed::created(live())
    );
    let outcome = second
        .subscribe(
            inst("MSFT"),
            EventKind::Trade,
            backfill,
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert!(
        joined_as(outcome, live(), false),
        "a backfill request on a pure-live pair comes back pure-live: {outcome:?}"
    );

    gate.notify_waiters();
    let _ = first.close().await;
    let _ = second.close().await;
}

/// A subscriber joining while the backfill runs is told it joined, and its
/// stream carries what is left of the history, then the live tail, with no
/// `Gap` for what it missed.
#[tokio::test]
async fn a_subscriber_joining_mid_backfill_receives_the_remaining_history_then_live() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1), trade("AAPL", 2), trade("AAPL", 3)])
        .await;
    ctrl.pause_history_after(1, gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let backfill = LiveScope::backfill(Timestamp(0));

    let creator = dm.client_session();
    creator
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            backfill,
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut creator_stream = creator.take_events().await.unwrap();
    let (head, _) = drain_data(&mut creator_stream, 1).await;
    assert_eq!(head, vec![("AAPL".to_string(), 1, 0)]);

    let joiner = dm.client_session();
    let outcome = joiner
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(
        outcome,
        Subscribed::joined(backfill).with_backfill_in_flight()
    );
    assert_eq!(outcome.history_from(), None);
    let mut joiner_stream = joiner.take_events().await.unwrap();

    ctrl.push("AAPL", trade("AAPL", 200)).await;
    gate.notify_one();
    let (remainder, mut controls) = drain_data(&mut joiner_stream, 3).await;
    assert_eq!(
        remainder,
        vec![
            ("AAPL".to_string(), 2, 1),
            ("AAPL".to_string(), 3, 2),
            ("AAPL".to_string(), 200, 3),
        ]
    );

    ctrl.push("AAPL", trade("AAPL", 300)).await;
    let (tail, more_controls) = drain_data(&mut joiner_stream, 1).await;
    assert_eq!(tail, vec![("AAPL".to_string(), 300, 4)]);
    controls.extend(more_controls);
    assert!(
        !controls
            .iter()
            .any(|control| matches!(control, ControlKind::Gap { .. })),
        "no Gap for what the joiner missed: {controls:?}"
    );

    let (creator_rest, _) = drain_data(&mut creator_stream, 4).await;
    assert_eq!(
        creator_rest.last(),
        Some(&("AAPL".to_string(), 300, 4)),
        "both consumers observe one stream"
    );
    let _ = joiner.close().await;
    let _ = creator.close().await;
}

/// A subscriber learns whether it created the pair's session or joined one
/// already open.
#[tokio::test]
async fn client_subscribe_reports_whether_it_joined() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let first = dm.client_session();
    let created = first
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(created, Subscribed::created(live()));
    let second = dm.client_session();
    let joined = second
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert!(
        joined_as(joined, live(), false),
        "the second subscriber joins the open session: {joined:?}"
    );
    let _ = first.close().await;
    let _ = second.close().await;
}

#[tokio::test]
async fn client_subscribe_rejects_duplicate_pair() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    match client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
    {
        Err(datamancer::Error::DuplicateSubscription {
            instrument,
            kind,
            held,
        }) => {
            assert_eq!(instrument.symbol(), "AAPL");
            assert_eq!(kind, EventKind::Trade);
            assert_eq!(held, Subscribed::created(live()));
        }
        other => panic!("expected DuplicateSubscription, got {other:?}"),
    }
    let _ = client.close().await;
}

/// A pair held with one scope or persistence, asked for with another, is not
/// "already so": the answer says the held subscription differs, and it stays
/// as it was.
#[tokio::test]
async fn a_subscribe_of_a_held_pair_with_another_spec_says_it_differs() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    for (scope, options) in [
        (LiveScope::unseeded(), PersistenceOptions::none()),
        (live(), PersistenceOptions::none().with_tap_log(true)),
    ] {
        let answer = client
            .subscribe(inst("AAPL"), EventKind::Trade, scope, options)
            .await;
        assert!(
            matches!(
                answer,
                Err(datamancer::Error::SubscriptionDiffers { ref instrument, kind: EventKind::Trade })
                    if instrument.symbol() == "AAPL"
            ),
            "{scope:?} {options:?}: {answer:?}"
        );
    }
    assert_eq!(client.subscriptions().await.len(), 1);
    let _ = client.close().await;
}

/// The wall clock in epoch nanoseconds, for a `backfill_from` that is
/// certainly not in the past.
fn now_nanos() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos(),
    )
    .expect("fits")
}

/// [`datamancer::Error::BackfillFromNotInPast`] applies on both consumer
/// handles. A joiner is not checked: it takes the scope the pair already has.
#[tokio::test]
async fn client_subscribe_refuses_a_backfill_from_at_or_past_the_live_edge() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let future = Timestamp(now_nanos() + 3_600_000_000_000);
    let backfill = LiveScope::backfill(future);

    let client = dm.client_session();
    let err = client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            backfill,
            PersistenceOptions::none(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, datamancer::Error::BackfillFromNotInPast { from, .. } if from == future),
        "{err:?}"
    );
    match dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::Live(backfill),
            PersistenceOptions::none(),
        )
        .await
    {
        Err(datamancer::Error::BackfillFromNotInPast { from, .. }) => assert_eq!(from, future),
        Err(other) => panic!("the single-pair handle follows the same rule: {other:?}"),
        Ok(_) => panic!("the single-pair handle must refuse the empty window"),
    }

    // A pair another subscriber holds pure-live is joined as is; the start
    // this subscriber asked for never applies, so it is not checked.
    client
        .subscribe(
            inst("MSFT"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let other = dm.client_session();
    let outcome = other
        .subscribe(
            inst("MSFT"),
            EventKind::Trade,
            backfill,
            PersistenceOptions::none(),
        )
        .await
        .expect("joins the pure-live session");
    assert!(joined_as(outcome, live(), false), "{outcome:?}");
    let _ = other.close().await;
    let _ = client.close().await;
}

/// A retried backfill over the same range that fails the way the first did
/// is a second fetch failing, and its `Gap` must reach the client: without
/// it the failure is indistinguishable from an empty range. The error is the
/// provider's notice, never in the stream.
#[tokio::test]
async fn a_retried_backfill_failing_the_same_way_sends_its_gap_again() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.shared.lock().await.history_error = Some("HTTP 403".to_string());
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    for (attempt, sentinel) in [(1usize, 100i64), (2, 200)] {
        client
            .subscribe(
                inst("AAPL"),
                EventKind::Trade,
                LiveScope::backfill(Timestamp(0)),
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
        wait_for_fetches(&ctrl, attempt).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        ctrl.push("AAPL", trade("AAPL", sentinel)).await;
        assert!(
            gaps_until(&mut stream, sentinel).await >= 1,
            "attempt {attempt}: the failed fetch's Gap reached the client"
        );
        client
            .unsubscribe(inst("AAPL"), EventKind::Trade)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(notices(&dm).await, ["HTTP 403"]);
    let _ = client.close().await;
}

/// One client whose two subscriptions' backfills both fail gets a `Gap` for
/// each subscription, and the provider one notice: the same error, reported
/// by both fetches, folds into it.
#[tokio::test]
async fn two_subscriptions_whose_backfills_fail_each_get_a_gap_and_one_notice() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.shared.lock().await.history_error = Some("HTTP 403".to_string());
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    for symbol in ["AAPL", "MSFT"] {
        client
            .subscribe(
                inst(symbol),
                EventKind::Trade,
                LiveScope::backfill(Timestamp(0)),
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
    }
    wait_for_fetches(&ctrl, 2).await;
    let mut gapped = Vec::new();
    while gapped.len() < 2 {
        if let MarketEvent::Control(c) = next_ev(&mut stream).await
            && let ControlKind::Gap { subscription, .. } = c.kind
        {
            gapped.push(subscription.instrument.symbol().to_string());
        }
    }
    gapped.sort();
    assert_eq!(gapped, ["AAPL", "MSFT"], "one Gap per subscription");
    assert_eq!(notices(&dm).await, ["HTTP 403"]);
    let _ = client.close().await;
}

/// A state the ring evicts, keeps and hands over at re-attach was not
/// missed: neither `dropped_events` nor `forgotten_states` counts it.
#[tokio::test]
async fn a_kept_state_is_not_counted_as_dropped() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(2)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    // Pending, then up and the trade, evict the pending state, which the
    // ring keeps.
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut stream = client.take_events().await.unwrap();
    let mut got_state = false;
    let mut got_trade = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while !(got_state && got_trade) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "state {got_state} trade {got_trade}"
        );
        match next_ev(&mut stream).await {
            MarketEvent::Control(datamancer::Control {
                kind:
                    ControlKind::Stream {
                        state: SubscriptionState::Pending,
                        ..
                    },
                ..
            }) => got_state = true,
            MarketEvent::Trade(_) => got_trade = true,
            _ => {}
        }
    }
    let snap = dm.snapshot_live();
    let ring = &snap.client_sessions[0].resume_buffer;
    assert_eq!(
        (ring.dropped_events, ring.forgotten_states),
        (0, 0),
        "nothing was missed"
    );
    let _ = client.close().await;
}

/// A kept state a newer one replaces while the client is detached is
/// never sent: it counts in `forgotten_states`, and `dropped_events`, which
/// counts data only, stays at zero.
#[tokio::test]
async fn a_replaced_kept_state_counts_as_forgotten_not_dropped() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(1)
        .build()
        .unwrap();
    let client = dm.client_session();
    let counts = || {
        let snap = dm.snapshot_live();
        let ring = &snap.client_sessions[0].resume_buffer;
        (ring.dropped_events, ring.forgotten_states)
    };
    subscribe_live(&client, "AAPL").await;
    // The ring of one evicts the opening state, which it keeps; the end
    // then evicts the acknowledged state, which replaces the kept one.
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: false })
        .await;
    wait_until(|| counts() == (0, 1)).await;
    let _ = client.close().await;
}

/// A detached client that unsubscribes a pair it held alone and subscribes it
/// again gets a new authoritative session, whose `seq` starts over. When its
/// resume buffer evicts the first subscription's events, its own `Ended`
/// included, the state kept from that subscription is forgotten with them:
/// the re-attached stream tells the end, then only the second
/// subscription's states and data.
#[tokio::test]
async fn a_resubscribed_pairs_stream_does_not_open_with_the_old_kept_state() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(3)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    // First subscription: two states, and no data, so nothing is lost and no
    // `Gap` is due.
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    assert_eq!(ctrl.live_starts(), 2, "a new authoritative session");
    // Second subscription: pending, up, trades 0 and 1.
    ctrl.send("AAPL", aapl_trade_state(MarketDataState::Delayed))
        .await;
    ctrl.push("AAPL", trade("AAPL", 200)).await;
    ctrl.push("AAPL", trade("AAPL", 201)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut stream = client.take_events().await.unwrap();
    let mut told = Vec::new();
    while told.last().map(String::as_str) != Some("data 1") {
        let ev = next_ev(&mut stream).await;
        told.push(match &ev {
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Stream { state, .. } => format!("{state:?}"),
                ControlKind::Gap { .. } => "gap".to_string(),
                ControlKind::SessionClosing => "other".to_string(),
            },
            _ => format!("data {}", ev.seq().unwrap().0),
        });
    }
    assert_eq!(
        told,
        [
            "Ended",
            "Pending",
            "Up { data: Delayed }",
            "data 0",
            "data 1"
        ],
        "the first subscription's kept state opened the second"
    );
    let _ = client.close().await;
}

/// A pair whose subscription ended while a never-taken client was detached
/// is told its kept state once, as the first event of the subscription,
/// then nothing but its loss and its `Ended`, however the re-attach is
/// scheduled: the unsubscribe's `Ended` waits in the backlog, which
/// reaches the ring before the ring drains. Repeated, since the order of two
/// ready branches decided it before.
#[tokio::test]
async fn an_unsubscribed_pairs_kept_state_opens_it_once_at_reattach() {
    let mut wrong = 0;
    let tries = 40;
    for _ in 0..tries {
        let (provider, ctrl) = FakeProvider::new("fake", false);
        let dm = Datamancer::builder()
            .provider_arc(provider)
            .resume_buffer_events(1)
            .build()
            .unwrap();
        let client = dm.client_session();
        client
            .subscribe(
                inst("AAPL"),
                EventKind::Trade,
                live(),
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
        // Detached: the states are evicted by the trade and the last kept.
        ctrl.push("AAPL", trade("AAPL", 100)).await;
        tokio::time::sleep(Duration::from_millis(30)).await;
        let (unsub, stream) = tokio::join!(
            client.unsubscribe(inst("AAPL"), EventKind::Trade),
            client.take_events()
        );
        unsub.unwrap();
        let mut stream = stream.unwrap();
        let mut first = true;
        let mut states = 0;
        loop {
            match stream_state(&next_ev(&mut stream).await) {
                Some((_, SubscriptionState::Ended)) => break,
                Some(_) if first => states += 1,
                Some(_) => states += 2,
                None => {}
            }
            first = false;
        }
        wrong += u32::from(states != 1);
        let _ = client.close().await;
    }
    assert_eq!(
        wrong, 0,
        "an ended subscription's kept state did not open it, once, in {wrong} of {tries} re-attaches"
    );
}

/// A subscription's state held by a backfill seam is delivered however many
/// provider gaps the seam also holds: past its cap the seam drops older
/// events, never the state.
#[tokio::test]
async fn a_state_survives_a_backfill_seam_full_of_gaps() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(vec![trade("AAPL", 1)]).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    for i in 0..65 {
        let span = datamancer::GapSpan::new(Timestamp(10 + i), Timestamp(11 + i));
        ctrl.send("AAPL", ProviderEvent::Gap { span }).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.notify_one();
    ctrl.push("AAPL", trade("AAPL", 500)).await;
    let mut got_state = false;
    loop {
        match next_ev(&mut stream).await {
            MarketEvent::Control(datamancer::Control {
                kind:
                    ControlKind::Stream {
                        state: SubscriptionState::Up { .. },
                        ..
                    },
                ..
            }) => got_state = true,
            MarketEvent::Trade(t) if t.source_ts == Timestamp(500) => break,
            _ => {}
        }
    }
    assert!(got_state, "the subscription's state was never delivered");
    let _ = client.close().await;
}

/// Kept states can make a drained ring far longer than the ring itself; the
/// `Ended` an unsubscribe emits still reaches a consumer that is attached and
/// reading.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unsubscribe_after_a_state_heavy_flush_still_emits_its_end() {
    const PAIRS: usize = 2100;
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(1)
        .build()
        .unwrap();
    let client = dm.client_session();
    let symbol = |i: usize| format!("S{i:04}");
    for i in 0..PAIRS {
        client
            .subscribe(
                inst(&symbol(i)),
                EventKind::Trade,
                live(),
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
    }
    // Each subscription's opening state reaches the ring, which keeps all
    // but the last as it evicts them.
    let _ = &ctrl;
    tokio::time::sleep(Duration::from_secs(1)).await;

    let mut stream = client.take_events().await.unwrap();
    let reader = tokio::spawn(async move {
        let mut ends = Vec::new();
        let mut states = 0usize;
        while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_secs(2), stream.next()).await {
            match stream_state(&ev) {
                Some((subscription, SubscriptionState::Ended)) => {
                    ends.push(subscription.instrument.symbol().to_string());
                }
                Some(_) => states += 1,
                None => {}
            }
        }
        (ends, states)
    });
    client
        .unsubscribe(inst(&symbol(0)), EventKind::Trade)
        .await
        .unwrap();
    let (ends, states) = reader.await.unwrap();
    assert_eq!(states, PAIRS, "every pair's kept state is delivered");
    assert_eq!(
        ends,
        [symbol(0)],
        "the unsubscribe's end reaches the reader"
    );
    let _ = client.close().await;
}

#[tokio::test]
async fn a_repeat_is_judged_by_what_the_client_asked_not_by_the_pairs_shared_persistence() {
    struct NullTap;
    #[async_trait]
    impl TapLog for NullTap {
        async fn append(&self, _: &MarketEvent) -> Result<()> {
            Ok(())
        }
        async fn flush(&self) -> Result<()> {
            Ok(())
        }
        fn as_replay_source(&self) -> Box<dyn ReplaySource> {
            unimplemented!("not read in this test")
        }
    }
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .tap_log(Box::new(NullTap))
        .build()
        .unwrap();
    let creator = dm
        .session(
            inst("AAPL"),
            EventKind::Trade,
            Scope::Live(live()),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let tapped = PersistenceOptions::none().with_tap_log(true);
    let client = dm.client_session();
    let joined = client
        .subscribe(inst("AAPL"), EventKind::Trade, live(), tapped)
        .await
        .unwrap();
    // A joiner's options are not applied to the session it joins.
    assert_eq!(creator.persistence(), PersistenceOptions::none());

    let again = client
        .subscribe(inst("AAPL"), EventKind::Trade, live(), tapped)
        .await;
    let other = client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await;

    assert!(
        matches!(&again, Err(datamancer::Error::DuplicateSubscription { held, .. }) if *held == joined),
        "{again:?}"
    );
    assert!(
        matches!(other, Err(datamancer::Error::SubscriptionDiffers { .. })),
        "{other:?}"
    );
}

/// A client that joins a shared pair after the provider failed its
/// subscription on a reconnect is replayed the failure, not the
/// acknowledgement of an earlier connect: a late joiner sees the
/// subscription's latest state without a fresh provider answer.
#[tokio::test]
async fn a_late_joiner_after_a_failed_resubscribe_is_not_told_the_pair_is_active() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let first = dm.client_session();
    subscribe_live(&first, "AAPL").await;
    let mut first_stream = first.take_events().await.unwrap();
    ctrl.send("AAPL", ProviderEvent::Connected).await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    ctrl.send("AAPL", disconnected()).await;
    ctrl.send("AAPL", ProviderEvent::Connected).await;
    ctrl.send("AAPL", subscription_error("re-subscribe refused"))
        .await;
    // The refusal is the second fault: the reset took the pair down first.
    let mut downs = 0;
    while downs < 2 {
        if let Some((_, SubscriptionState::Down { .. })) =
            stream_state(&next_ev(&mut first_stream).await)
        {
            downs += 1;
        }
    }

    let joiner = dm.client_session();
    subscribe_live(&joiner, "AAPL").await;
    let mut replayed = joiner.take_events().await.unwrap();
    let mut seen = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(300), replayed.next()).await
    {
        seen.push(ev);
    }
    let last_said = seen.iter().rev().find_map(|ev| {
        stream_state(ev).map(|(_, state)| matches!(state, SubscriptionState::Up { .. }))
    });
    assert_ne!(
        last_said,
        Some(true),
        "the joiner was told AAPL is active after its subscribe failed: {seen:?}"
    );
    let _ = joiner.close().await;
    let _ = first.close().await;
}

/// A client that joins after a backfill whose seam held the pair's
/// acknowledgement and then its failed re-subscribe is sent the failure:
/// the seam keeps the subscription's latest state, and a late joiner is
/// sent it.
#[tokio::test]
async fn a_late_joiner_after_a_failure_held_at_the_seam_is_replayed_it() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(trades_from(1, 1)).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let first = dm.client_session();
    first
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut first_stream = first.take_events().await.unwrap();
    ctrl.send("AAPL", ProviderEvent::Connected).await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    ctrl.send("AAPL", disconnected()).await;
    ctrl.send("AAPL", ProviderEvent::Connected).await;
    ctrl.send("AAPL", subscription_error("re-subscribe refused"))
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    gate.notify_one();
    // The seam flushes the history, then the state it held: the refusal.
    let mut history_read = false;
    loop {
        let ev = next_ev(&mut first_stream).await;
        if matches!(&ev, MarketEvent::Trade(t) if t.source_ts == Timestamp(1)) {
            history_read = true;
        } else if history_read
            && matches!(stream_state(&ev), Some((_, SubscriptionState::Down { .. })))
        {
            break;
        }
    }

    let joiner = dm.client_session();
    subscribe_live(&joiner, "AAPL").await;
    let mut replayed = joiner.take_events().await.unwrap();
    let mut seen = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(300), replayed.next()).await
    {
        seen.push(ev);
    }
    let last_said = seen.iter().rev().find_map(|ev| {
        stream_state(ev).map(|(_, state)| matches!(state, SubscriptionState::Up { .. }))
    });
    assert_eq!(
        last_said,
        Some(false),
        "the joiner was not replayed AAPL's failed subscription: {seen:?}"
    );
    let _ = joiner.close().await;
    let _ = first.close().await;
}

/// A client that joins after a backfill whose history fetch failed is not
/// replayed the fetch's `Gap`: it is the fetch's loss, not the state of the
/// live subscription, which the provider never failed.
#[tokio::test]
async fn a_late_joiner_after_a_failed_backfill_fetch_is_not_replayed_its_gap() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.shared.lock().await.history_error = Some("HTTP 403".to_string());
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let first = dm.client_session();
    first
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut first_stream = first.take_events().await.unwrap();
    loop {
        if let MarketEvent::Control(c) = next_ev(&mut first_stream).await
            && matches!(c.kind, ControlKind::Gap { .. })
        {
            break;
        }
    }

    let joiner = dm.client_session();
    subscribe_live(&joiner, "AAPL").await;
    let mut replayed = joiner.take_events().await.unwrap();
    let mut seen = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(300), replayed.next()).await
    {
        seen.push(ev);
    }
    assert!(
        !seen.iter().any(|ev| matches!(
            ev,
            MarketEvent::Control(c) if matches!(c.kind, ControlKind::Gap { .. })
        )),
        "the joiner was replayed the failed fetch's Gap: {seen:?}"
    );
    let _ = joiner.close().await;
    let _ = first.close().await;
}

// ---------------------------------------------------------------------------
// One state per subscription
// ---------------------------------------------------------------------------

/// The subscription and state of `ev`, if it is a `Stream` control.
fn stream_state(ev: &MarketEvent) -> Option<(datamancer::SubscriptionRef, SubscriptionState)> {
    match ev {
        MarketEvent::Control(datamancer::Control {
            kind:
                ControlKind::Stream {
                    subscription,
                    state,
                },
            ..
        }) => Some((subscription.clone(), *state)),
        _ => None,
    }
}

/// Read until a `Stream` control of AAPL trades says `state`.
async fn read_to_state(stream: &mut datamancer::EventStream, state: SubscriptionState) {
    loop {
        let ev = next_ev(stream).await;
        if stream_state(&ev) == Some((aapl_trades(), state)) {
            return;
        }
    }
}

/// A creator's first event on a subscription is its state, and so is a
/// joiner's: `Pending`, as its subscribe is accepted. One that joins a
/// session connected and acknowledged long ago is told the current state,
/// with the data state it holds, next.
#[tokio::test]
async fn the_first_event_on_a_subscription_is_its_state_for_a_creator_and_a_joiner() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let creator = dm.client_session();
    subscribe_live(&creator, "AAPL").await;
    let mut created = creator.take_events().await.unwrap();
    let first = next_ev(&mut created).await;
    assert_eq!(
        stream_state(&first),
        Some((aapl_trades(), SubscriptionState::Pending)),
        "{first:?}"
    );

    ctrl.send("AAPL", ProviderEvent::Connected).await;
    ctrl.send("AAPL", aapl_trade_state(MarketDataState::Delayed))
        .await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let up = SubscriptionState::Up {
        data: MarketDataState::Delayed,
    };
    read_to_state(&mut created, up).await;

    let late = dm.client_session();
    subscribe_live(&late, "AAPL").await;
    let mut joined = late.take_events().await.unwrap();
    for state in [SubscriptionState::Pending, up] {
        let told = next_ev(&mut joined).await;
        assert_eq!(
            stream_state(&told),
            Some((aapl_trades(), state)),
            "{told:?}"
        );
    }
    let _ = late.close().await;
    let _ = creator.close().await;
}

/// A provider's `Disconnected`, sent to every subscription on the
/// connection, moves each of them down, with the provider's cause.
#[tokio::test]
async fn a_disconnect_moves_every_subscription_of_the_provider_down() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    subscribe_live(&client, "AAPL").await;
    subscribe_live(&client, "MSFT").await;
    let mut stream = client.take_events().await.unwrap();
    let disconnected = ProviderEvent::Disconnected {
        reason: "gone".into(),
        cause: datamancer::DisconnectCause::Unauthenticated,
    };
    ctrl.send("AAPL", disconnected.clone()).await;
    ctrl.send("MSFT", disconnected).await;
    let down = SubscriptionState::Down {
        cause: datamancer::DownCause::Provider(datamancer::DisconnectCause::Unauthenticated),
    };
    let mut downs = std::collections::BTreeSet::new();
    while downs.len() < 2 {
        if let Some((subscription, state)) = stream_state(&next_ev(&mut stream).await)
            && state == down
        {
            downs.insert(subscription.instrument.symbol().to_string());
        }
    }
    assert_eq!(
        downs.into_iter().collect::<Vec<_>>(),
        vec!["AAPL".to_string(), "MSFT".to_string()]
    );
    let _ = client.close().await;
}

/// A client's unsubscribe ends the subscription on its own stream, while
/// the shared session another client holds goes on.
#[tokio::test]
async fn an_unsubscribe_ends_the_subscription_on_the_clients_stream() {
    let (provider, _ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let keeper = dm.client_session();
    subscribe_live(&keeper, "AAPL").await;
    let client = dm.client_session();
    subscribe_live(&client, "AAPL").await;
    let mut stream = client.take_events().await.unwrap();
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    let _ = client.close().await;
    let _ = keeper.close().await;
}

/// Backfill data is not live data: it does not bring a subscription up.
#[tokio::test]
async fn backfill_data_does_not_bring_a_subscription_up() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    ctrl.set_history(vec![trade("AAPL", 1), trade("AAPL", 2)])
        .await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut stream = client.take_events().await.unwrap();
    let mut states = Vec::new();
    let mut history = 0;
    while history < 2 {
        let ev = next_ev(&mut stream).await;
        if let Some((_, state)) = stream_state(&ev) {
            states.push(state);
        } else if matches!(ev, MarketEvent::Trade(_)) {
            history += 1;
        }
    }
    assert_eq!(states, vec![SubscriptionState::Pending]);
    ctrl.push("AAPL", trade("AAPL", 300)).await;
    read_to_state(
        &mut stream,
        SubscriptionState::Up {
            data: MarketDataState::Unknown,
        },
    )
    .await;
    let _ = client.close().await;
}

/// A subscription its session ends while the client is detached, with the
/// end evicted from the client's resume buffer by later events: on
/// re-attach the consumer is still told `Ended`, whether or not it has
/// unsubscribed in between, and is told nothing after it for the pair.
#[tokio::test]
async fn an_evicted_end_reaches_a_reattaching_client() {
    for unsubscribe in [false, true] {
        let (provider, ctrl) = FakeProvider::new("fake", false);
        let dm = Datamancer::builder()
            .provider_arc(provider)
            .resume_buffer_events(1)
            .build()
            .unwrap();
        let client = dm.client_session();
        let missed = || {
            let snap = dm.snapshot_live();
            let ring = &snap.client_sessions[0].resume_buffer;
            (ring.occupancy, ring.dropped_events, ring.forgotten_states)
        };
        subscribe_live(&client, "AAPL").await;
        ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
            .await;
        ctrl.send("AAPL", ProviderEvent::Subscription { active: false })
            .await;
        // The ring of one holds AAPL's end: it evicted the opening state,
        // which it keeps, then the acknowledged one, which replaced it, so
        // the client has forgotten one state and missed no data.
        wait_until(|| missed() == (1, 0, 1)).await;
        // Later events of another subscription evict AAPL's end.
        subscribe_live(&client, "MSFT").await;
        for ts in [100, 200, 300, 400] {
            ctrl.push("MSFT", trade("MSFT", ts)).await;
        }
        // Every event has reached the ring: the last print stays, it has
        // missed three prints (100 to 300) and forgotten three states
        // (AAPL's opening state, the acknowledged one its end made the ring
        // forget, and MSFT's opening state, which the state its first print
        // brought up replaced); what it keeps is AAPL's end and MSFT's last
        // state.
        wait_until(|| missed() == (1, 3, 3)).await;
        if unsubscribe {
            let _ = client.unsubscribe(inst("AAPL"), EventKind::Trade).await;
        }

        let mut stream = client.take_events().await.unwrap();
        let mut last = None;
        while let Ok(Some(ev)) =
            tokio::time::timeout(Duration::from_millis(300), stream.next()).await
        {
            if let Some((subscription, state)) = stream_state(&ev)
                && subscription == aapl_trades()
            {
                last = Some(state);
            }
        }
        assert_eq!(
            last,
            Some(SubscriptionState::Ended),
            "unsubscribe {unsubscribe}: the consumer was not told the subscription ended"
        );
        let _ = client.close().await;
    }
}

/// Wait until AAPL trades' session holds a connection phase `reached`
/// matches: the session has taken in the event that moved it there, and
/// every one sent before it.
async fn connection_reaches(
    dm: &Datamancer,
    reached: impl Fn(&datamancer::StreamConnection) -> bool,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snap = dm.snapshot().await.unwrap();
        if snap
            .authoritative_sessions
            .iter()
            .any(|a| a.instrument == inst("AAPL") && reached(&a.connection))
        {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the connection never reached the phase"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// A backfilling subscriber whose history is held at `gate`, with the
/// history fetch gated so live arrivals wait at the seam.
async fn gated_backfill(
    history: Vec<ProviderData>,
) -> (
    Datamancer,
    Ctrl,
    Arc<tokio::sync::Notify>,
    datamancer::ClientSession,
    datamancer::EventStream,
) {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let gate = Arc::new(tokio::sync::Notify::new());
    ctrl.set_history(history).await;
    ctrl.gate_history(gate.clone()).await;
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            LiveScope::backfill(Timestamp(0)),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let stream = client.take_events().await.unwrap();
    (dm, ctrl, gate, client, stream)
}

/// A reconnect while the backfill holds live arrivals at the seam leaves the
/// subscription in the state its consumer was already told: the seam sends
/// no state equal to the one delivered, so each state is still sent on
/// change only.
#[tokio::test]
async fn a_reconnect_during_a_backfill_repeats_no_delivered_state() {
    let (dm, ctrl, gate, client, mut stream) = gated_backfill(vec![trade("AAPL", 1)]).await;
    ctrl.send("AAPL", disconnected()).await;
    ctrl.send("AAPL", ProviderEvent::Connected).await;
    connection_reaches(&dm, |connection| {
        matches!(connection, datamancer::StreamConnection::Up { .. })
    })
    .await;
    gate.notify_one();
    // A provider's gap changes no state, and is held at the seam behind
    // whatever the reconnect left there: once it is read, every state the
    // reconnect could send has been.
    let span = datamancer::GapSpan::new(Timestamp(900), Timestamp(901));
    ctrl.send("AAPL", ProviderEvent::Gap { span: span.clone() })
        .await;
    let mut states = Vec::new();
    let mut history = false;
    loop {
        let ev = next_ev(&mut stream).await;
        if let Some((_, state)) = stream_state(&ev) {
            states.push(state);
        }
        history |= matches!(&ev, MarketEvent::Trade(t) if t.source_ts.0 == 1);
        if let MarketEvent::Control(datamancer::Control {
            kind: ControlKind::Gap {
                span: Some(got), ..
            },
            ..
        }) = &ev
            && *got == span
        {
            break;
        }
    }
    assert!(history, "the history never arrived");
    assert_eq!(
        states,
        vec![SubscriptionState::Pending],
        "a state equal to the delivered one was sent again"
    );
    let _ = client.close().await;
}

/// Live data held at the seam is delivered under the state it arrived
/// under: the `Up` its arrival brought comes before it, and a later state
/// after it.
#[tokio::test]
async fn seam_data_comes_after_the_up_its_arrival_brought() {
    let (dm, ctrl, gate, client, mut stream) = gated_backfill(vec![trade("AAPL", 1)]).await;
    ctrl.push("AAPL", trade("AAPL", 500)).await;
    ctrl.send(
        "AAPL",
        ProviderEvent::DataState {
            state: MarketDataState::Delayed,
        },
    )
    .await;
    ctrl.send("AAPL", disconnected()).await;
    // The disconnect is the last event sent: once the session holds the
    // connection down, it has taken every one of them in.
    connection_reaches(&dm, |connection| {
        matches!(connection, datamancer::StreamConnection::Down { .. })
    })
    .await;
    gate.notify_one();
    // A provider's gap changes no state and follows every event sent before
    // it: once it is read, every state the seam could send has been.
    let span = datamancer::GapSpan::new(Timestamp(900), Timestamp(901));
    ctrl.send("AAPL", ProviderEvent::Gap { span: span.clone() })
        .await;
    assert_eq!(
        seam_states_around(&mut stream, 500, &span).await,
        (
            vec![
                SubscriptionState::Pending,
                SubscriptionState::Up {
                    data: MarketDataState::Unknown
                }
            ],
            vec![SubscriptionState::Down {
                cause: datamancer::DownCause::Provider(datamancer::DisconnectCause::Error)
            }]
        ),
        "seam data was not delivered under the state it arrived under"
    );
    let _ = client.close().await;
}

/// The states told before the print at `ts`, and those told after it until
/// the `Gap` over `until`.
async fn seam_states_around(
    stream: &mut datamancer::EventStream,
    ts: i64,
    until: &datamancer::GapSpan,
) -> (Vec<SubscriptionState>, Vec<SubscriptionState>) {
    let mut before = Vec::new();
    loop {
        let ev = next_ev(stream).await;
        if let Some((_, state)) = stream_state(&ev) {
            before.push(state);
        } else if matches!(&ev, MarketEvent::Trade(t) if t.source_ts.0 == ts) {
            break;
        }
    }
    let mut after = Vec::new();
    loop {
        let ev = next_ev(stream).await;
        if let Some((_, state)) = stream_state(&ev) {
            after.push(state);
        } else if let MarketEvent::Control(datamancer::Control {
            kind: ControlKind::Gap {
                span: Some(span), ..
            },
            ..
        }) = &ev
            && span == until
        {
            return (before, after);
        }
    }
}

/// A stream taken again after the one before it was dropped opens with a
/// `Gap` of unknown span for each subscription the dropped stream had been
/// sent anything for: what it left unread is lost, and how much is not
/// known. A subscription made while no stream was taken had nothing sent to
/// the dropped one, and gets no `Gap`.
#[tokio::test]
async fn a_stream_taken_again_opens_with_a_gap_per_subscription_the_dropped_one_was_sent() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut first = client.take_events().await.unwrap();
    for symbol in ["AAPL", "MSFT"] {
        client
            .subscribe(
                inst(symbol),
                EventKind::Trade,
                LiveScope::unseeded(),
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
    }
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    ctrl.push("MSFT", trade("MSFT", 200)).await;
    drain_data(&mut first, 2).await;
    drop(first);
    client
        .subscribe(
            inst("GOOG"),
            EventKind::Trade,
            LiveScope::unseeded(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    ctrl.push("GOOG", trade("GOOG", 300)).await;

    let mut second = client.take_events().await.unwrap();
    let mut gaps = Vec::new();
    loop {
        match next_ev(&mut second).await {
            MarketEvent::Control(datamancer::Control {
                kind: ControlKind::Gap { subscription, span },
                ..
            }) => gaps.push((subscription.instrument.symbol().to_string(), span)),
            MarketEvent::Trade(t) => {
                assert_eq!(t.instrument.symbol(), "GOOG");
                break;
            }
            _ => {}
        }
    }
    gaps.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(
        gaps,
        [("AAPL".to_string(), None), ("MSFT".to_string(), None)]
    );
    let _ = client.close().await;
}

/// AAPL trades' events on `stream` until MSFT's print at `ts`, which ends
/// the read.
async fn aapl_events_until_msft(stream: &mut datamancer::EventStream, ts: i64) -> Vec<ControlKind> {
    let mut events = Vec::new();
    loop {
        match next_ev(stream).await {
            MarketEvent::Trade(t) if t.instrument.symbol() == "MSFT" && t.source_ts.0 == ts => {
                return events;
            }
            MarketEvent::Control(c) if c.kind.subscription() == Some(&aapl_trades()) => {
                events.push(c.kind);
            }
            MarketEvent::Trade(t) if t.instrument.symbol() == "AAPL" => {
                panic!("an AAPL print after the retake: {t:?}");
            }
            _ => {}
        }
    }
}

/// A stream taken again opens, for each live subscription the dropped one
/// was sent anything for, with a `Gap` of unknown span and then the state
/// the subscription is in: a consumer that left the state unread is not
/// left believing the one before it.
#[tokio::test]
async fn a_stream_taken_again_tells_each_live_subscription_its_state_after_its_gap() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let _ = drain_data(&mut stream, 1).await;
    ctrl.send("AAPL", disconnected()).await;
    let down = SubscriptionState::Down {
        cause: datamancer::DownCause::Provider(datamancer::DisconnectCause::Error),
    };
    read_to_state(&mut stream, down).await;
    drop(stream);

    let mut stream = client.take_events().await.unwrap();
    ctrl.push("MSFT", trade("MSFT", 200)).await;
    assert_eq!(
        aapl_events_until_msft(&mut stream, 200).await,
        vec![
            ControlKind::Gap {
                subscription: aapl_trades(),
                span: None,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: down,
            },
        ]
    );
    let _ = client.close().await;
}

/// A subscription that ended and was subscribed again before the stream was
/// dropped is live. The dropped stream was sent the old subscription's
/// `Ended` and something of the new one, so the stream taken next tells a
/// `Gap` and the end, then, as for any live subscription the dropped stream was sent
/// anything for, a `Gap` of unknown span and the new state.
#[tokio::test]
async fn a_stream_taken_again_tells_the_old_end_before_a_subscription_held_again() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let _ = drain_data(&mut stream, 1).await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: false })
        .await;
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    subscribe_live(&client, "AAPL").await;
    loop {
        if let Some((subscription, state)) = stream_state(&next_ev(&mut stream).await)
            && subscription == aapl_trades()
            && state != SubscriptionState::Ended
        {
            break;
        }
    }
    drop(stream);

    let mut stream = client.take_events().await.unwrap();
    ctrl.push("MSFT", trade("MSFT", 200)).await;
    let events = aapl_events_until_msft(&mut stream, 200).await;
    assert_eq!(
        events,
        [
            ControlKind::Gap {
                subscription: aapl_trades(),
                span: None,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Ended,
            },
            ControlKind::Gap {
                subscription: aapl_trades(),
                span: None,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Pending,
            },
        ],
        "the old end, then the held subscription's gap and state"
    );
    let _ = client.close().await;
}

/// A subscription whose `Ended` the dropped stream was sent after a print
/// is told a `Gap` of unknown span on the stream taken next, for the print
/// it may have left unread, then its end again.
#[tokio::test]
async fn a_stream_taken_again_tells_an_end_the_dropped_one_was_sent() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let _ = drain_data(&mut stream, 1).await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: false })
        .await;
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    drop(stream);

    let mut stream = client.take_events().await.unwrap();
    ctrl.push("MSFT", trade("MSFT", 200)).await;
    assert_eq!(
        aapl_events_until_msft(&mut stream, 200).await,
        [
            ControlKind::Gap {
                subscription: aapl_trades(),
                span: None,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Ended,
            },
        ]
    );
    let _ = client.close().await;
}

/// A stream taken again after the pair was subscribed again, with a ring
/// roomy enough to evict nothing, counts no dropped event: the old state it
/// forgets was sent to the dropped stream.
#[tokio::test]
async fn a_retake_after_a_resubscribe_counts_no_drop() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(64)
        .build()
        .unwrap();
    let client = dm.client_session();
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let mut first = client.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    // Read up to the trade, so the stream has been sent a state and data.
    loop {
        if matches!(next_ev(&mut first).await, MarketEvent::Trade(_)) {
            break;
        }
    }
    drop(first);
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    ctrl.push("AAPL", trade("AAPL", 200)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mut second = client.take_events().await.unwrap();
    let mut told = Vec::new();
    while !matches!(told.last().map(String::as_str), Some("data")) {
        let ev = next_ev(&mut second).await;
        told.push(match &ev {
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Stream { state, .. } => format!("{state:?}"),
                ControlKind::Gap { .. } => "gap".to_string(),
                ControlKind::SessionClosing => "other".to_string(),
            },
            _ => "data".to_string(),
        });
    }
    let dropped = dm.snapshot_live().client_sessions[0]
        .resume_buffer
        .dropped_events;
    assert_eq!(dropped, 0, "the ring evicted nothing; told {told:?}");
    let _ = client.close().await;
}

/// A stream dropped after it was sent a pair's first
/// subscription's `Ended` and then its second subscription's state, which
/// ends while detached. The retaken stream tells the first `Ended`, then the
/// second subscription's `Gap` and state ahead of its data: data never goes
/// out under `Ended`, and the same state is not sent twice in a row.
#[tokio::test]
async fn a_retake_tells_an_earlier_subscriptions_end_before_the_next_ones_data() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let keeper = dm.client_session();
    subscribe_live(&keeper, "AAPL").await;
    let client = dm.client_session();
    subscribe_live(&client, "AAPL").await;
    let mut stream = client.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let _ = drain_data(&mut stream, 1).await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    subscribe_live(&client, "AAPL").await;
    read_to_state(
        &mut stream,
        SubscriptionState::Up {
            data: MarketDataState::Unknown,
        },
    )
    .await;
    drop(stream);
    ctrl.push("AAPL", trade("AAPL", 300)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut stream = client.take_events().await.unwrap();
    let mut seen = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(300), stream.next()).await {
        seen.push(ev);
    }
    assert_eq!(
        told(&seen),
        [
            "Gap",
            "Ended",
            "Gap",
            "Up { data: Unknown }",
            "Trade 300",
            "Ended"
        ],
        "{seen:#?}"
    );
    // No data while the last state the stream told is `Ended`, and no state
    // told twice in a row.
    let mut held: Option<SubscriptionState> = None;
    for ev in &seen {
        if let Some((_, state)) = stream_state(ev) {
            assert_ne!(held, Some(state), "the same state twice: {seen:?}");
            held = Some(state);
        } else if matches!(ev, MarketEvent::Trade(_)) {
            assert_ne!(
                held,
                Some(SubscriptionState::Ended),
                "data under Ended: {seen:?}"
            );
        }
    }
    let _ = client.close().await;
    let _ = keeper.close().await;
}

/// What a stream told of a pair, one line per event: a state, a `Gap` with
/// its span, or data with its source time.
fn told(seen: &[MarketEvent]) -> Vec<String> {
    seen.iter()
        .map(|ev| match ev {
            MarketEvent::Control(datamancer::Control {
                kind: ControlKind::Stream { state, .. },
                ..
            }) => format!("{state:?}"),
            MarketEvent::Control(datamancer::Control {
                kind: ControlKind::Gap { span, .. },
                ..
            }) => match span {
                Some(span) => format!("Gap {}..{}", span.from_source_ts.0, span.to_source_ts.0),
                None => "Gap".to_string(),
            },
            MarketEvent::Trade(t) => format!("Trade {}", t.source_ts.0),
            other => format!("{other:?}"),
        })
        .collect()
}

/// Assert that `seen` never tells the same state twice in a row.
fn assert_no_state_twice(seen: &[MarketEvent]) {
    let mut held: Option<SubscriptionState> = None;
    for ev in seen {
        if let Some((_, state)) = stream_state(ev) {
            assert_ne!(held, Some(state), "the same state twice: {seen:?}");
            held = Some(state);
        }
    }
}

/// Everything `stream` delivers until it goes quiet.
async fn read_quiet(stream: &mut datamancer::EventStream) -> Vec<MarketEvent> {
    let mut seen = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(300), stream.next()).await {
        seen.push(ev);
    }
    seen
}

/// While detached, through a one-event resume ring: subscribe AAPL trades,
/// unsubscribe, subscribe again, take one print at 300, unsubscribe again.
async fn end_resubscribe_print_end(client: &datamancer::ClientSession, ctrl: &Ctrl) {
    subscribe_live(client, "AAPL").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    subscribe_live(client, "AAPL").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    ctrl.push("AAPL", trade("AAPL", 300)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
}

/// A keeper holding AAPL trades up, so a client's subscriptions share its
/// session, on a datamancer with a one-event resume ring.
async fn tiny_ring_with_keeper() -> (Datamancer, Ctrl, datamancer::ClientSession) {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(1)
        .build()
        .unwrap();
    let keeper = dm.client_session();
    subscribe_live(&keeper, "AAPL").await;
    let mut keep = keeper.take_events().await.unwrap();
    read_to_state(
        &mut keep,
        SubscriptionState::Up {
            data: MarketDataState::Unknown,
        },
    )
    .await;
    // The keeper's stream stays open in the background.
    tokio::spawn(async move { while keep.next().await.is_some() {} });
    (dm, ctrl, keeper)
}

/// A pair subscribed, ended, subscribed again, sent a
/// print and ended again, all while detached, through a one-event resume
/// ring. The second subscription's state and print are evicted, its `Ended`
/// survives. The stream is told the first subscription's end, then the
/// second's state, the `Gap` of its lost print and its end: never the same
/// state twice in a row, and a loss is told after the end before it.
#[tokio::test]
async fn a_detached_resubscribe_through_a_tiny_ring_does_not_tell_ended_twice() {
    let (dm, ctrl, keeper) = tiny_ring_with_keeper().await;
    let client = dm.client_session();
    end_resubscribe_print_end(&client, &ctrl).await;

    let mut stream = client.take_events().await.unwrap();
    let seen = read_quiet(&mut stream).await;
    assert_no_state_twice(&seen);
    assert_eq!(
        told(&seen),
        ["Ended", "Up { data: Unknown }", "Gap 300..301", "Ended"],
        "{seen:#?}"
    );
    let _ = client.close().await;
    let _ = keeper.close().await;
}

/// As above, but a first stream was sent a first
/// subscription's `Ended` and dropped before the detached sequence. The
/// retaken stream is told that end again, and what follows it is told after
/// it, the same way: the end the ring evicted folds into it.
#[tokio::test]
async fn a_retake_after_an_end_owes_what_follows_the_end_after_it() {
    let (dm, ctrl, keeper) = tiny_ring_with_keeper().await;
    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    subscribe_live(&client, "AAPL").await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    drop(stream);
    end_resubscribe_print_end(&client, &ctrl).await;

    let mut stream = client.take_events().await.unwrap();
    let seen = read_quiet(&mut stream).await;
    assert_no_state_twice(&seen);
    assert_eq!(
        told(&seen),
        [
            "Gap",
            "Ended",
            "Up { data: Unknown }",
            "Gap 300..301",
            "Ended"
        ],
        "{seen:#?}"
    );
    let _ = client.close().await;
    let _ = keeper.close().await;
}

/// Retake the stream after the one-event resume ring evicted the current
/// subscription's first state and then a print: the stream must open with
/// the state (`ControlKind::Stream`'s rustdoc, "First"), then the `Gap`.
async fn assert_opens_with_state_then_gap(
    client: datamancer::ClientSession,
    ctrl: &Ctrl,
    keeper: datamancer::ClientSession,
) {
    ctrl.push("AAPL", trade("AAPL", 300)).await;
    ctrl.push("AAPL", trade("AAPL", 301)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut stream = client.take_events().await.unwrap();
    let seen = read_quiet(&mut stream).await;
    assert_eq!(
        told(&seen),
        ["Up { data: Unknown }", "Gap 300..301", "Trade 301"],
        "{seen:#?}"
    );
    let _ = client.close().await;
    let _ = keeper.close().await;
}

/// A stream never taken is told a subscription's state first, not its `Gap`.
#[tokio::test]
async fn a_never_taken_stream_opens_with_the_state_not_a_gap() {
    let (dm, ctrl, keeper) = tiny_ring_with_keeper().await;
    let client = dm.client_session();
    subscribe_live(&client, "AAPL").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_opens_with_state_then_gap(client, &ctrl, keeper).await;
}

/// A stream reads a subscription's `Ended` and is dropped; the pair is
/// subscribed again. The retaken stream is told the end again (it cannot
/// know the dropped one read it), and knows nothing of the new
/// subscription, so it is owed its state first, then its `Gap` (the told
/// lifetime's order, on the private `Lifetime`).
#[tokio::test]
async fn a_retake_after_a_read_end_tells_it_again_then_the_new_state_before_its_gap() {
    let (dm, ctrl, keeper) = tiny_ring_with_keeper().await;
    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    subscribe_live(&client, "AAPL").await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    drop(stream);
    tokio::time::sleep(Duration::from_millis(100)).await;
    subscribe_live(&client, "AAPL").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    ctrl.push("AAPL", trade("AAPL", 300)).await;
    ctrl.push("AAPL", trade("AAPL", 301)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut stream = client.take_events().await.unwrap();
    let seen = read_quiet(&mut stream).await;
    assert_eq!(
        told(&seen),
        [
            "Gap",
            "Ended",
            "Up { data: Unknown }",
            "Gap 300..301",
            "Trade 301"
        ],
        "{seen:#?}"
    );
    let _ = client.close().await;
    let _ = keeper.close().await;
}

/// A stream reads a subscription's prints, then is sent its `Ended` and a
/// new subscription's state, and is dropped before it reads them. The new
/// subscription numbers its data from 0 again. The retaken stream must tell
/// the first subscription's end before the second's data: within a
/// subscription a delivered data event's `seq` never goes below an earlier
/// one's, and only an `Ended` tells the consumer a subscription is over.
/// The new subscription was sent its state, so a `Gap` of unknown span
/// comes before the state is told again.
#[tokio::test]
async fn a_retake_tells_the_end_the_dropped_stream_was_sent_before_a_new_subscriptions_data() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    subscribe_live(&client, "AAPL").await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    ctrl.push("AAPL", trade("AAPL", 101)).await;
    let (read, _) = drain_data(&mut stream, 2).await;
    let last_read = read.last().expect("two prints").2;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    subscribe_live(&client, "AAPL").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Sent the `Ended` and the new state, unread.
    drop(stream);
    ctrl.push("AAPL", trade("AAPL", 300)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut stream = client.take_events().await.unwrap();
    let seen = read_quiet(&mut stream).await;
    let first_trade = seen
        .iter()
        .position(|ev| matches!(ev, MarketEvent::Trade(_)))
        .expect("the new subscription's print");
    let MarketEvent::Trade(t) = &seen[first_trade] else {
        unreachable!()
    };
    let ended_before = seen[..first_trade]
        .iter()
        .any(|ev| matches!(stream_state(ev), Some((_, SubscriptionState::Ended))));
    assert!(
        ended_before || t.seq.0 > last_read,
        "print seq {} follows seq {last_read} under the same subscription with no Ended between: {:?}",
        t.seq.0,
        told(&seen)
    );
    assert_eq!(
        told(&seen),
        ["Gap", "Ended", "Gap", "Up { data: Unknown }", "Trade 300"],
        "{seen:#?}"
    );
    let _ = client.close().await;
}

/// The last a stream is sent of a subscription is its `Ended`, which it
/// never reads, and it is dropped. The pair is subscribed again while no
/// stream is taken, so the new subscription's state is only in the resume
/// ring, and it numbers its data from 0 again. The retaken stream is told
/// the end first, then the new subscription as a plain join: its state,
/// then its data, with no `Gap` (the dropped stream was sent nothing of
/// it), and `seq` never falls back without an `Ended` between.
#[tokio::test]
async fn a_retake_tells_an_unread_last_end_before_a_subscription_made_while_detached() {
    let (provider, ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    subscribe_live(&client, "AAPL").await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    ctrl.push("AAPL", trade("AAPL", 101)).await;
    let (read, _) = drain_data(&mut stream, 2).await;
    let last_read = read.last().expect("two prints").2;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    // Sent the `Ended`, unread.
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(stream);
    subscribe_live(&client, "AAPL").await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    ctrl.push("AAPL", trade("AAPL", 300)).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut stream = client.take_events().await.unwrap();
    let seen = read_quiet(&mut stream).await;
    let first_trade = seen
        .iter()
        .position(|ev| matches!(ev, MarketEvent::Trade(_)))
        .expect("the new subscription's print");
    let MarketEvent::Trade(t) = &seen[first_trade] else {
        unreachable!()
    };
    let ended_before = seen[..first_trade]
        .iter()
        .any(|ev| matches!(stream_state(ev), Some((_, SubscriptionState::Ended))));
    assert!(
        ended_before || t.seq.0 > last_read,
        "print seq {} follows seq {last_read} under the same subscription with no Ended between: {:?}",
        t.seq.0,
        told(&seen)
    );
    assert_eq!(
        told(&seen),
        [
            "Gap",
            "Ended",
            "Pending",
            "Up { data: Unknown }",
            "Trade 300"
        ],
        "{seen:#?}"
    );
    let _ = client.close().await;
}

/// A stream reads a subscription's `Ended` and is dropped. While it is
/// detached the pair is subscribed, unsubscribed and subscribed again, and
/// the three-event resume ring evicts only the middle subscription's states.
/// The retaken stream is told an end again, as it cannot know the dropped
/// one read it, but only one: the middle subscription lost nothing, so its
/// `Ended` stands for both, and an `Ended` is never told twice in a row
/// (README "Resume"). The last subscription's states follow it: its opening
/// `Pending`, then the one its session is in.
#[tokio::test]
async fn a_retake_after_a_read_end_tells_one_end_before_the_next_state() {
    let (provider, _ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .resume_buffer_events(3)
        .build()
        .unwrap();
    let keeper = dm.client_session();
    subscribe_live(&keeper, "AAPL").await;
    let mut keep = keeper.take_events().await.unwrap();
    read_to_state(
        &mut keep,
        SubscriptionState::Up {
            data: MarketDataState::Unknown,
        },
    )
    .await;
    tokio::spawn(async move { while keep.next().await.is_some() {} });

    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    subscribe_live(&client, "AAPL").await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    drop(stream);
    tokio::time::sleep(Duration::from_millis(100)).await;
    subscribe_live(&client, "AAPL").await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    subscribe_live(&client, "AAPL").await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut stream = client.take_events().await.unwrap();
    let seen = read_quiet(&mut stream).await;
    assert_eq!(
        told(&seen),
        ["Gap", "Ended", "Pending", "Up { data: Unknown }"],
        "the retaken stream tells one end, then the states: {seen:#?}"
    );
    let _ = client.close().await;
    let _ = keeper.close().await;
}

/// A stream reads a subscription's `Ended` and is dropped. The retaken
/// stream is told that same `Ended` again, the control the dropped stream
/// was sent with its `at`, not one made at the retake.
#[tokio::test]
async fn a_retake_repeats_the_end_the_dropped_stream_was_sent() {
    let (provider, _ctrl) = FakeProvider::new("fake", true);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    subscribe_live(&client, "AAPL").await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    let sent_end = loop {
        let ev = next_ev(&mut stream).await;
        if stream_state(&ev) == Some((aapl_trades(), SubscriptionState::Ended)) {
            break ev;
        }
    };
    drop(stream);
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut stream = client.take_events().await.unwrap();
    let seen = read_quiet(&mut stream).await;
    let retold = seen
        .iter()
        .find(|ev| stream_state(ev) == Some((aapl_trades(), SubscriptionState::Ended)))
        .expect("the retaken stream is told the end again");
    assert_eq!(retold, &sent_end, "{seen:#?}");
    let _ = client.close().await;
}

/// A pair ended and subscribed again before the stream is dropped, so the
/// dropped stream was sent the old `Ended` and the new subscription's state;
/// the new one is unsubscribed while detached. The stream taken next is told
/// the old end, then, for the lifetime still open at the drop, a `Gap` of
/// unknown span and its state (README, loss rule), and only then that
/// lifetime's end: its `Gap` does not go out after the old `Ended` with no
/// state of its own before it.
#[tokio::test]
async fn a_retake_tells_the_state_of_a_lifetime_ended_while_detached_before_its_end() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let _ = drain_data(&mut stream, 1).await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    subscribe_live(&client, "AAPL").await;
    read_to_state(&mut stream, SubscriptionState::Pending).await;
    drop(stream);
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut stream = client.take_events().await.unwrap();
    ctrl.push("MSFT", trade("MSFT", 200)).await;
    assert_eq!(
        aapl_events_until_msft(&mut stream, 200).await,
        [
            ControlKind::Gap {
                subscription: aapl_trades(),
                span: None,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Ended,
            },
            ControlKind::Gap {
                subscription: aapl_trades(),
                span: None,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Pending,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Ended,
            },
        ]
    );
    let _ = client.close().await;
}

/// A pair subscribed and unsubscribed again while the client routes nothing
/// (its stream's channel is full) is told its state before its `Ended`: a
/// state is sent only when it changes, so the stream never tells `Ended`
/// twice in a row.
#[tokio::test]
async fn a_subscription_ended_before_its_state_is_routed_does_not_tell_ended_twice() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    resubscribe_and_end_unrouted(&client, &ctrl, &mut stream).await;

    let mut aapl = vec![SubscriptionState::Ended];
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(500), stream.next()).await {
        if let Some((subscription, state)) = stream_state(&ev)
            && subscription == aapl_trades()
        {
            aapl.push(state);
        }
    }
    assert!(
        aapl.windows(2).all(|w| w[0] != w[1]),
        "AAPL states: {aapl:?}"
    );
    assert_eq!(aapl.last(), Some(&SubscriptionState::Ended), "{aapl:?}");
    assert_eq!(
        aapl,
        [
            SubscriptionState::Ended,
            SubscriptionState::Pending,
            SubscriptionState::Ended,
        ],
        "the second subscription's first event is its state"
    );
    let _ = client.close().await;
}

/// The same at a retake: the stream was sent a pair's `Ended`, and the pair
/// is subscribed and unsubscribed again while the client routes nothing (the
/// stream's channel is full), and the stream is then dropped with the old
/// end still owed to the next one. The stream taken next is told the old
/// end again, then the new subscription's state, then its end: never
/// `Ended` twice in a row.
#[tokio::test]
async fn a_retake_after_a_subscription_ended_unrouted_does_not_tell_ended_twice() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    resubscribe_and_end_unrouted(&client, &ctrl, &mut stream).await;
    drop(stream);

    let mut stream = client.take_events().await.unwrap();
    ctrl.push("MSFT", trade("MSFT", 1_000_000)).await;
    assert_eq!(
        aapl_events_until_msft(&mut stream, 1_000_000).await,
        [
            ControlKind::Gap {
                subscription: aapl_trades(),
                span: None,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Ended,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Pending,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Ended,
            },
        ]
    );
    let _ = client.close().await;
}

/// Unsubscribe AAPL trades and read its `Ended`, then subscribe and
/// unsubscribe it again while the client routes nothing: the stream's
/// channel is filled, so no substream event reaches it.
async fn resubscribe_and_end_unrouted(
    client: &datamancer::ClientSession,
    ctrl: &Ctrl,
    stream: &mut datamancer::EventStream,
) {
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    read_to_state(stream, SubscriptionState::Ended).await;
    for ts in 0..3000 {
        ctrl.push("MSFT", trade("MSFT", ts)).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    subscribe_live(client, "AAPL").await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
}

/// The symbol and time of each `Ended` the stream tells before the MSFT
/// print at `ts`.
async fn ends_until_msft(stream: &mut datamancer::EventStream, ts: i64) -> Vec<(String, i64)> {
    let mut ends = Vec::new();
    loop {
        let ev = next_ev(stream).await;
        if let MarketEvent::Trade(t) = &ev
            && t.instrument.symbol() == "MSFT"
            && t.source_ts.0 == ts
        {
            return ends;
        }
        if let Some(end) = end_of(&ev) {
            ends.push(end);
        }
    }
}

/// The symbol and time of `ev` when it is an `Ended`.
fn end_of(ev: &MarketEvent) -> Option<(String, i64)> {
    let MarketEvent::Control(control) = ev else {
        return None;
    };
    match stream_state(ev) {
        Some((subscription, SubscriptionState::Ended)) => {
            Some((subscription.instrument.symbol().to_string(), control.at.0))
        }
        _ => None,
    }
}

/// The symbols of `ends`, sorted.
fn symbols(ends: &[(String, i64)]) -> Vec<String> {
    let mut symbols: Vec<String> = ends.iter().map(|(symbol, _)| symbol.clone()).collect();
    symbols.sort();
    symbols
}

/// Pairs subscribed and ended on one stream after another, each stream
/// then dropped and taken again: each retake tells, once, the newest
/// `Ended` of every pair its dropped stream was sent one of, whether that
/// stream was sent it first or again for the stream before it.
#[tokio::test]
async fn a_retake_repeats_the_newest_end_of_each_pair() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    let mut marker = 1_000_000;
    let mut newest: HashMap<String, i64> = HashMap::new();
    for symbol in ["AAPL", "GOOG", "AMZN", "AAPL", "TSLA"] {
        if symbol != "AAPL" || marker > 1_000_000 {
            subscribe_live(&client, symbol).await;
        }
        client
            .unsubscribe(inst(symbol), EventKind::Trade)
            .await
            .unwrap();
        loop {
            let ev = next_ev(&mut stream).await;
            if let Some((ended, at)) = end_of(&ev)
                && ended == symbol
            {
                newest.insert(ended, at);
                break;
            }
        }
        drop(stream);
        stream = client.take_events().await.unwrap();
        marker += 1;
        ctrl.push("MSFT", trade("MSFT", marker)).await;
        let ends = ends_until_msft(&mut stream, marker).await;
        let mut expected: Vec<String> = newest.keys().cloned().collect();
        expected.sort();
        assert_eq!(symbols(&ends), expected, "each pair's end, once");
        for (symbol, at) in &ends {
            assert_eq!(Some(at), newest.get(symbol), "{symbol}'s newest end");
        }
    }
    for _ in 0..2 {
        drop(stream);
        stream = client.take_events().await.unwrap();
        marker += 1;
        ctrl.push("MSFT", trade("MSFT", marker)).await;
        assert_eq!(
            symbols(&ends_until_msft(&mut stream, marker).await),
            ["AAPL", "AMZN", "GOOG", "TSLA"],
            "an end told again at one retake is told again at the next"
        );
    }
    let _ = client.close().await;
}

/// One pair subscribed and ended many times, the stream dropped and taken
/// again now and then: the session keeps one end for the pair, the newest,
/// so each retake tells that one `Ended`, once, however many the pair had.
#[tokio::test]
async fn a_retake_after_heavy_churn_tells_only_the_newest_end() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    let mut marker = 1_000_000;
    let mut newest = 0;
    for round in 0..30 {
        if round > 0 {
            subscribe_live(&client, "AAPL").await;
        }
        client
            .unsubscribe(inst("AAPL"), EventKind::Trade)
            .await
            .unwrap();
        loop {
            let ev = next_ev(&mut stream).await;
            if let Some((_, at)) = end_of(&ev) {
                newest = at;
                break;
            }
        }
        if round % 7 == 6 {
            drop(stream);
            stream = client.take_events().await.unwrap();
            marker += 1;
            ctrl.push("MSFT", trade("MSFT", marker)).await;
            assert_eq!(
                ends_until_msft(&mut stream, marker).await,
                [("AAPL".to_string(), newest)],
                "round {round}: the newest end, once"
            );
        }
    }
    for _ in 0..2 {
        drop(stream);
        stream = client.take_events().await.unwrap();
        marker += 1;
        ctrl.push("MSFT", trade("MSFT", marker)).await;
        assert_eq!(
            ends_until_msft(&mut stream, marker).await,
            [("AAPL".to_string(), newest)],
            "the newest end, once, at every retake"
        );
    }
    let _ = client.close().await;
}

/// `Ended` is over for good: a print or a `Gap` the provider sends after it
/// ended the subscription reaches no stream after the `Ended`.
#[tokio::test]
async fn nothing_of_a_subscription_follows_its_end() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let _ = drain_data(&mut stream, 1).await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: false })
        .await;
    ctrl.push("AAPL", trade("AAPL", 150)).await;
    ctrl.send(
        "AAPL",
        ProviderEvent::Gap {
            span: datamancer::GapSpan::new(Timestamp(150), Timestamp(160)),
        },
    )
    .await;
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    let mut after_end = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(300), stream.next()).await {
        let aapl = match &ev {
            MarketEvent::Trade(t) => t.instrument.symbol() == "AAPL",
            MarketEvent::Control(c) => c.kind.subscription() == Some(&aapl_trades()),
            _ => false,
        };
        if aapl {
            after_end.push(ev);
        }
    }
    assert!(
        after_end.is_empty(),
        "AAPL events after its Ended: {after_end:?}"
    );
    let _ = client.close().await;
}

/// A subscription's first event on a stream is its state, even when it is
/// unsubscribed as soon as its subscribe returns: its `Ended` never comes
/// first.
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_subscription_dropped_at_once_opens_with_its_state() {
    // On the runtime's one worker, as a client's own task would run.
    tokio::spawn(subscribe_and_drop_at_once())
        .await
        .expect("the check ran");
}

async fn subscribe_and_drop_at_once() {
    let (provider, _ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    subscribe_live(&client, "AAPL").await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    let first = loop {
        if let Some((subscription, state)) = stream_state(&next_ev(&mut stream).await)
            && subscription == aapl_trades()
        {
            break state;
        }
    };
    assert_ne!(
        first,
        SubscriptionState::Ended,
        "the subscription's first event is its Ended"
    );
    let _ = client.close().await;
}

/// A subscription whose `Ended` its provider sent and the consumer read,
/// then unsubscribed: `Ended` is over for good and is never told twice, so
/// the unsubscribe tells the stream nothing more of it. In particular no
/// `Pending` after its `Ended`, which would leave a consumer that holds the
/// last state per subscription believing the pair is waiting to come up.
#[tokio::test]
async fn an_unsubscribe_after_a_read_provider_end_tells_nothing_more() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let (client, mut stream) = two_symbol_client(&dm).await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: false })
        .await;
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();
    ctrl.push("MSFT", trade("MSFT", 200)).await;
    assert_eq!(
        aapl_events_until_msft(&mut stream, 200).await,
        [],
        "nothing of AAPL after its Ended"
    );
    let _ = client.close().await;
}

/// A subscription its provider ended is over for good. While another client
/// still holds the pair's ended session, a client that subscribes to the
/// pair afresh gets a live subscription: its stream opens with a state that
/// is not `Ended`, and carries the pair's next print.
#[tokio::test]
async fn a_subscribe_after_a_provider_end_another_client_holds_opens_afresh() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let holder = dm.client_session();
    subscribe_live(&holder, "AAPL").await;
    let mut held = holder.take_events().await.unwrap();
    ctrl.send("AAPL", ProviderEvent::Subscription { active: false })
        .await;
    read_to_state(&mut held, SubscriptionState::Ended).await;

    let client = dm.client_session();
    let mut stream = client.take_events().await.unwrap();
    let subscribed = client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await
        .unwrap();
    let first = loop {
        if let Some((subscription, state)) = stream_state(&next_ev(&mut stream).await)
            && subscription == aapl_trades()
        {
            break state;
        }
    };
    assert_ne!(
        first,
        SubscriptionState::Ended,
        "a new subscription opened onto the ended one ({subscribed:?})"
    );
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let (data, _) = drain_data(&mut stream, 1).await;
    assert_eq!(data[0].1, 100);
    let _ = client.close().await;
    let _ = holder.close().await;
}

/// `Error::DuplicateSubscription` says the state the request wants already
/// holds. A subscription its provider ended, its `Ended` read by the
/// consumer, holds nothing the request wants: the same subscribe is not
/// "already so".
#[tokio::test]
async fn a_subscribe_of_a_pair_its_provider_ended_is_not_already_so() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    subscribe_live(&client, "AAPL").await;
    let mut stream = client.take_events().await.unwrap();
    ctrl.send("AAPL", ProviderEvent::Subscription { active: false })
        .await;
    read_to_state(&mut stream, SubscriptionState::Ended).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let again = client
        .subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .await;
    assert!(
        !matches!(again, Err(datamancer::Error::DuplicateSubscription { .. })),
        "an ended subscription is not already so: {again:?}"
    );
    let _ = client.close().await;
}

/// A joiner that found the pair's session before its provider ended the
/// subscription, and is added after the end, is not left on the ended
/// session: an ended session serves only the referrers it has, so the
/// joiner's subscription opens with a live state and carries the pair's next
/// print.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_join_that_lands_after_a_provider_end_opens_afresh() {
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let holder = dm.client_session();
    subscribe_live(&holder, "AAPL").await;
    let mut held = holder.take_events().await.unwrap();
    ctrl.push("AAPL", trade("AAPL", 1)).await;
    let _ = drain_data(&mut held, 1).await;

    // The joiner finds the live session and is held in its admission.
    let release = ctrl.hold_next_open();
    let joiner = dm.client_session();
    let mut stream = joiner.take_events().await.unwrap();
    let joining = joiner
        .queue_subscribe(
            inst("AAPL"),
            EventKind::Trade,
            live(),
            PersistenceOptions::none(),
        )
        .expect("queue the subscribe");
    wait_until(|| ctrl.holding()).await;

    // Meanwhile the provider ends the subscription.
    ctrl.send("AAPL", ProviderEvent::Subscription { active: false })
        .await;
    read_to_state(&mut held, SubscriptionState::Ended).await;

    release.send(()).expect("the held joiner waits");
    let answer = tokio::time::timeout(Duration::from_secs(5), joining)
        .await
        .expect("the join was never answered");
    let subscribed = answer.expect("the join is refused, not answered");
    ctrl.push("AAPL", trade("AAPL", 100)).await;
    let (data, controls) = drain_data(&mut stream, 1).await;
    assert_eq!(data[0].1, 100);
    assert!(
        !controls.iter().any(|kind| matches!(
            kind,
            ControlKind::Stream {
                state: SubscriptionState::Ended,
                ..
            }
        )),
        "the joiner was added to the ended session ({subscribed:?}): {controls:?}"
    );
    let _ = joiner.close().await;
    let _ = holder.close().await;
}

/// Adversarial: a consumer that stops reading backs its channels up into the
/// fan-out. States the fan-out owes it there and replaces before it reads
/// are states "this client was owed and will never be sent: a later state
/// replaced them ... while the client was behind" (`forgotten_states`).
#[tokio::test]
async fn states_the_fan_out_forgets_count_in_forgotten_states() {
    const PUSHED: i64 = 4000;
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    subscribe_live(&client, "AAPL").await;
    let mut stream = client.take_events().await.unwrap();
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    loop {
        if let MarketEvent::Control(datamancer::Control {
            kind:
                ControlKind::Stream {
                    state: SubscriptionState::Up { .. },
                    ..
                },
            ..
        }) = next_ev(&mut stream).await
        {
            break;
        }
    }
    // Stop reading: every channel between the session and the consumer fills.
    for ts in 1..=PUSHED {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    // Down, then back up: the consumer is owed `Down`, which `Up` replaces.
    ctrl.send(
        "AAPL",
        ProviderEvent::Disconnected {
            reason: "x".into(),
            cause: datamancer::DisconnectCause::Error,
        },
    )
    .await;
    ctrl.send("AAPL", ProviderEvent::Connected).await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut states = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(200), stream.next()).await {
        if let MarketEvent::Control(datamancer::Control {
            kind: ControlKind::Stream { state, .. },
            ..
        }) = ev
        {
            states.push(state);
        }
    }
    let never_sent = u64::from(
        !states
            .iter()
            .any(|s| matches!(s, SubscriptionState::Down { .. })),
    ) + u64::from(!states.contains(&SubscriptionState::Pending));
    let snap = dm.snapshot().await.unwrap();
    let ring = &snap.client_sessions[0].resume_buffer;
    assert_eq!(
        ring.forgotten_states, never_sent,
        "states read after the fill: {states:?}"
    );
    let _ = client.close().await;
}

/// Adversarial: as `states_the_fan_out_forgets_count_in_forgotten_states`,
/// but the consumer unsubscribes the pair before its client reads the
/// substream again. The states the fan-out replaced while the client was
/// behind were still "owed and will never be sent", so they count.
#[tokio::test]
async fn states_the_fan_out_forgets_count_even_when_the_pair_is_unsubscribed_unread() {
    const PUSHED: i64 = 4000;
    let (provider, ctrl) = FakeProvider::new("fake", false);
    let dm = Datamancer::builder()
        .provider_arc(provider)
        .build()
        .unwrap();
    let client = dm.client_session();
    subscribe_live(&client, "AAPL").await;
    let mut stream = client.take_events().await.unwrap();
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    loop {
        if let MarketEvent::Control(datamancer::Control {
            kind:
                ControlKind::Stream {
                    state: SubscriptionState::Up { .. },
                    ..
                },
            ..
        }) = next_ev(&mut stream).await
        {
            break;
        }
    }
    for ts in 1..=PUSHED {
        ctrl.push("AAPL", trade("AAPL", ts)).await;
    }
    ctrl.send(
        "AAPL",
        ProviderEvent::Disconnected {
            reason: "x".into(),
            cause: datamancer::DisconnectCause::Error,
        },
    )
    .await;
    ctrl.send("AAPL", ProviderEvent::Connected).await;
    ctrl.send("AAPL", ProviderEvent::Subscription { active: true })
        .await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    // The consumer, still behind, asks to stop the pair.
    client
        .unsubscribe(inst("AAPL"), EventKind::Trade)
        .await
        .unwrap();

    let mut states = Vec::new();
    while let Ok(Some(ev)) = tokio::time::timeout(Duration::from_millis(200), stream.next()).await {
        if let MarketEvent::Control(datamancer::Control {
            kind: ControlKind::Stream { state, .. },
            ..
        }) = ev
        {
            states.push(state);
        }
    }
    let never_sent = u64::from(
        !states
            .iter()
            .any(|s| matches!(s, SubscriptionState::Down { .. })),
    ) + u64::from(!states.contains(&SubscriptionState::Pending));
    assert!(never_sent > 0, "states read: {states:?}");
    let snap = dm.snapshot().await.unwrap();
    let ring = &snap.client_sessions[0].resume_buffer;
    assert_eq!(
        ring.forgotten_states, never_sent,
        "states read after the fill: {states:?}"
    );
    let _ = client.close().await;
}
