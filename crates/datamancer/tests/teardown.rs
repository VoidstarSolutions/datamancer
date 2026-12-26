//! A session's teardown against a provider hub that serves every route from
//! one loop, as the Alpaca hubs do: while the hub is blocked sending into a
//! session's full channel it reads no command, so the session must stop
//! holding that channel before it waits on the hub's unsubscribe.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datamancer::{
    CloseOutcome, Datamancer, EventKind, Instrument, LiveHandle, LiveScope, LiveSubscription,
    MarketEvent, PersistenceOptions, Price, Provider, ProviderData, ProviderEvent, ProviderId,
    ProviderTrade, ReplaySource, Result, StartError, SubscribeError, Surface, TapLog, Timestamp,
};
use datamancer_core::HistoryRequest;
use tokio::sync::{Notify, mpsc, oneshot};

fn inst() -> Instrument {
    Instrument::from_static(ProviderId::from_static("hub"), "AAPL")
}

fn trade(ts: i64) -> ProviderEvent {
    ProviderEvent::Data(ProviderData::Trade(ProviderTrade {
        instrument: inst(),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        price: Price::from_f64_round(1.0),
        size: datamancer::Quantity::from_units(1),
    }))
}

/// A provider whose hub floods the one route with trades and reads its
/// commands only between sends.
struct FloodingHub {
    closed: Arc<Notify>,
}

#[async_trait]
impl Provider for FloodingHub {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("hub")
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<oneshot::Sender<()>>(8);
        tokio::spawn(async move {
            let mut ts = 0;
            loop {
                if let Ok(ack) = cmd_rx.try_recv() {
                    let _ = ack.send(());
                    continue;
                }
                if cmd_rx.is_closed() {
                    return;
                }
                ts += 1;
                if sink.send(trade(ts)).await.is_err() {
                    // The route is gone: wait for the next command.
                    match cmd_rx.recv().await {
                        Some(ack) => {
                            let _ = ack.send(());
                        }
                        None => return,
                    }
                }
            }
        });
        Ok(Box::new(HubHandle {
            cmd_tx,
            closed: Arc::clone(&self.closed),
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

struct HubHandle {
    cmd_tx: mpsc::Sender<oneshot::Sender<()>>,
    closed: Arc<Notify>,
}

#[async_trait]
impl LiveHandle for HubHandle {
    async fn subscribe(
        self: Box<Self>,
        _i: Instrument,
        _k: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for HubHandle {
    async fn close(self: Box<Self>) -> CloseOutcome {
        let (ack, acked) = oneshot::channel();
        if self.cmd_tx.send(ack).await.is_ok() {
            let _ = acked.await;
        }
        self.closed.notify_one();
        CloseOutcome::Released
    }
}

/// A tap log whose first append waits for `release`: the session stops
/// draining its provider channel meanwhile, as a slow step would.
struct HeldTap {
    held: AtomicBool,
    release: Notify,
}

#[async_trait]
impl TapLog for HeldTap {
    async fn append(&self, _ev: &MarketEvent) -> Result<()> {
        if self.held.swap(false, Ordering::SeqCst) {
            self.release.notified().await;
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

#[tokio::test]
async fn a_session_tears_down_while_its_hub_is_blocked_on_its_full_channel() {
    let closed = Arc::new(Notify::new());
    let tap = Arc::new(HeldTap {
        held: AtomicBool::new(true),
        release: Notify::new(),
    });
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(FloodingHub {
            closed: Arc::clone(&closed),
        }))
        .tap_log_arc(tap.clone())
        .build()
        .expect("build");
    let session = dm
        .session(
            inst(),
            EventKind::Trade,
            LiveScope::live(),
            PersistenceOptions::none().with_tap_log(true),
        )
        .await
        .expect("live session opens");

    // The held append stops the session draining while the hub fills its
    // channel and blocks; then the session's last referrer leaves.
    tokio::time::sleep(Duration::from_millis(200)).await;
    drop(session);
    tap.release.notify_one();

    tokio::time::timeout(Duration::from_secs(5), closed.notified())
        .await
        .expect("the teardown never got past the hub's unsubscribe");
}

/// What a provider saw, in order: each subscribe as it arrives, each close,
/// and each release of a granted subscription dropped without close.
type CallLog = Arc<std::sync::Mutex<Vec<&'static str>>>;

/// A provider that grants each subscribe on its own task, apart from any
/// other, so nothing at the provider orders one pair's release against its
/// next subscribe. Its first subscribe is answered only once `gate` opens.
struct GatedGrants {
    calls: CallLog,
    asked: Arc<Notify>,
    gate: Arc<Notify>,
    gated: Arc<AtomicBool>,
}

#[async_trait]
impl Provider for GatedGrants {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("hub")
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(GatedHandle {
            sink,
            calls: Arc::clone(&self.calls),
            asked: Arc::clone(&self.asked),
            gate: Arc::clone(&self.gate),
            gated: Arc::clone(&self.gated),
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

struct GatedHandle {
    sink: mpsc::Sender<ProviderEvent>,
    calls: CallLog,
    asked: Arc<Notify>,
    gate: Arc<Notify>,
    gated: Arc<AtomicBool>,
}

#[async_trait]
impl LiveHandle for GatedHandle {
    async fn subscribe(
        self: Box<Self>,
        _i: Instrument,
        _k: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        let (reply, granted) = oneshot::channel::<Box<dyn LiveSubscription>>();
        let calls = Arc::clone(&self.calls);
        tokio::spawn(async move {
            calls.lock().unwrap().push("subscribe");
            self.asked.notify_one();
            if self.gated.swap(false, Ordering::SeqCst) {
                self.gate.notified().await;
            }
            // A grant nobody takes is dropped, which releases it.
            let _ = reply.send(Box::new(GrantedPair {
                _sink: self.sink,
                calls,
                closed: false,
            }));
        });
        granted.await.map_err(|_| SubscribeError::ProviderDisabled)
    }
}

struct GrantedPair {
    _sink: mpsc::Sender<ProviderEvent>,
    calls: CallLog,
    closed: bool,
}

#[async_trait]
impl LiveSubscription for GrantedPair {
    async fn close(mut self: Box<Self>) -> CloseOutcome {
        self.closed = true;
        self.calls.lock().unwrap().push("close");
        CloseOutcome::Released
    }
}

impl Drop for GrantedPair {
    fn drop(&mut self) {
        if !self.closed {
            self.calls.lock().unwrap().push("release");
        }
    }
}

#[tokio::test]
async fn a_cancelled_open_is_released_before_its_pair_subscribes_again() {
    let calls = CallLog::default();
    let asked = Arc::new(Notify::new());
    let gate = Arc::new(Notify::new());
    let dm = Datamancer::builder()
        .provider_arc(Arc::new(GatedGrants {
            calls: Arc::clone(&calls),
            asked: Arc::clone(&asked),
            gate: Arc::clone(&gate),
            gated: Arc::new(AtomicBool::new(true)),
        }))
        .build()
        .expect("build");
    let open = |dm: Datamancer| async move {
        dm.session(
            inst(),
            EventKind::Trade,
            LiveScope::live(),
            PersistenceOptions::none(),
        )
        .await
    };

    // The first open is cancelled once the provider has its subscribe and
    // before it answers.
    let first = tokio::spawn(open(dm.clone()));
    tokio::time::timeout(Duration::from_secs(5), asked.notified())
        .await
        .expect("the first subscribe never reached the provider");
    first.abort();
    let _ = first.await;

    let second = tokio::spawn(open(dm.clone()));
    tokio::time::sleep(Duration::from_millis(200)).await;
    gate.notify_one();
    let _session = tokio::time::timeout(Duration::from_secs(5), second)
        .await
        .expect("the second open never finished")
        .expect("the second open's task")
        .expect("the second open");
    // The release is a drop on the provider's side; give it a moment.
    tokio::time::sleep(Duration::from_millis(100)).await;

    let seen = calls.lock().unwrap().clone();
    let second_subscribe = seen
        .iter()
        .rposition(|c| *c == "subscribe")
        .expect("a second subscribe");
    let released = seen
        .iter()
        .position(|c| *c == "close" || *c == "release")
        .expect("the first subscription released");
    assert!(
        released < second_subscribe,
        "the pair subscribed again before its cancelled open was released: {seen:?}"
    );
}

/// A provider whose history fetch never answers, logging the close of its
/// live subscription.
struct EndlessHistory {
    calls: CallLog,
    fetching: Arc<Notify>,
    closed: Arc<Notify>,
}

#[async_trait]
impl Provider for EndlessHistory {
    fn id(&self) -> ProviderId {
        ProviderId::from_static("hub")
    }
    fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
        true
    }
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(EndlessHistoryLive {
            calls: Arc::clone(&self.calls),
            closed: Arc::clone(&self.closed),
            _sink: sink,
        }))
    }
    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        self.fetching.notify_one();
        std::future::pending().await
    }
}

struct EndlessHistoryLive {
    calls: CallLog,
    closed: Arc<Notify>,
    /// Held so the live stream stays open.
    _sink: mpsc::Sender<ProviderEvent>,
}

#[async_trait]
impl LiveHandle for EndlessHistoryLive {
    async fn subscribe(
        self: Box<Self>,
        _i: Instrument,
        _k: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        Ok(self)
    }
}

#[async_trait]
impl LiveSubscription for EndlessHistoryLive {
    async fn close(self: Box<Self>) -> CloseOutcome {
        self.calls.lock().unwrap().push("close");
        self.closed.notify_one();
        CloseOutcome::Released
    }
}

/// A tap log that logs each flush.
struct LoggedFlush(CallLog);

#[async_trait]
impl TapLog for LoggedFlush {
    async fn append(&self, _ev: &MarketEvent) -> Result<()> {
        Ok(())
    }
    async fn flush(&self) -> Result<()> {
        self.0.lock().unwrap().push("flush");
        Ok(())
    }
    fn as_replay_source(&self) -> Box<dyn ReplaySource> {
        unreachable!("the test replays nothing")
    }
}

/// A live session whose last referrer leaves during its backfill flushes the
/// tap log before it waits on the provider's close, which may be slow. The
/// session's wait picks among what is ready at random, so one round proves
/// little.
#[tokio::test]
async fn a_backfill_its_last_referrer_leaves_flushes_the_tap_log_before_the_close() {
    for round in 0..64 {
        let calls = CallLog::default();
        let fetching = Arc::new(Notify::new());
        let closed = Arc::new(Notify::new());
        let dm = Datamancer::builder()
            .provider_arc(Arc::new(EndlessHistory {
                calls: Arc::clone(&calls),
                fetching: Arc::clone(&fetching),
                closed: Arc::clone(&closed),
            }))
            .tap_log(Box::new(LoggedFlush(Arc::clone(&calls))))
            .build()
            .expect("build");
        let session = dm
            .session(
                inst(),
                EventKind::Trade,
                LiveScope::backfill(Timestamp(0)),
                PersistenceOptions::none().with_tap_log(true),
            )
            .await
            .expect("live session opens");
        fetching.notified().await;

        drop(session);

        tokio::time::timeout(Duration::from_secs(5), closed.notified())
            .await
            .expect("the session closes its subscription");
        let calls = calls.lock().unwrap();
        assert_eq!(calls[..2], ["flush", "close"], "round {round}");
    }
}
