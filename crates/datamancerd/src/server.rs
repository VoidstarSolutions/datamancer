//! The daemon supervisor: process lifecycle, the session registry, the
//! control listener, the diagnostics ticker, and graceful shutdown.
//!
//! A single async **actor task** (`run`) owns the session registry and (on
//! unix/macOS) the iceoryx2 `Node`; the control listener and per-connection
//! readers send it [`ServerCommand`]s over an `mpsc`, so no lock is ever held
//! across an `.await`. One iceoryx2 node per process; per-client sinks own
//! their service on it. **On Windows there is no node** — iceoryx2 shm cannot
//! create one at runtime (native-Windows spec §2.5), so the daemon boots
//! WS-only and the whole iceoryx2 node stack is `#[cfg(not(windows))]`.
//! Startup-session anchors hold authoritative sessions alive across client
//! presence (`always_on=true` for the whole process lifetime).

use std::collections::HashMap;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use async_trait::async_trait;
// The iceoryx2 node + its sink/publishers are the unix/macOS data-plane
// transport. On Windows the data plane is WS-loopback (iceoryx2 shm cannot
// create a node at runtime — native-Windows spec §2.5), so the whole iceoryx2
// node stack is `#[cfg(not(windows))]` and the daemon boots WS-only there.
#[cfg(not(windows))]
use datamancer::transport::{
    BootScopedPrefix, DataServiceName, Iceoryx2DataSink, Iceoryx2DiagnosticsPublisher,
    ServicePrefix,
};
use datamancer::{
    ClientSession, Datamancer, HealthView, Instrument, ProviderId, Session, TapLog,
    traits::{EventSink, SinkFailure},
};
// `Timestamp` only appears in `validate_query_open`'s signature and its
// tests, both unix/macOS only — importing it unconditionally would be
// `unused_imports` on Windows.
#[cfg(not(windows))]
use datamancer::Timestamp;
// These only name the query, its pump and the terminal control the pump
// publishes, which are unix/macOS only (the iceoryx2 data plane has no
// Windows node).
#[cfg(not(windows))]
use crate::control::refusal_from_library_error;
#[cfg(not(windows))]
use datamancer::providers::runtime::wall_clock_ts;
#[cfg(not(windows))]
use datamancer::{Control, ControlKind, MarketEvent, QueryRequest};
#[cfg(unix)]
use datamancer_client::paths::{ControlSocketStaging, control_socket_staging};
use datamancer_client::protocol::control::{
    ANSWER_WITHIN, HEARTBEAT, MAX_REQUEST_LINE, check_remote_client_name, control_line,
};
// The specs and the query id are what [`SessionOp`] carries, on every platform.
use datamancer_client::spec::{QueryId, QuerySpec, UnsubscribeSpec};
// These drive a query's pump (`pump_query`), which is unix/macOS only.
#[cfg(not(windows))]
use datamancer::traits::PublishOutcome;
#[cfg(not(windows))]
use futures::FutureExt as _;

use futures::StreamExt as _;
#[cfg(not(windows))]
use iceoryx2::prelude::{NodeBuilder, ipc_threadsafe};
use tokio::io::{AsyncBufRead, AsyncBufReadExt as _, AsyncWriteExt as _};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
#[cfg(not(windows))]
use tokio::sync::Notify;
use tokio::sync::Semaphore;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use zeroize::{Zeroize as _, Zeroizing};

use crate::config::Config;
#[cfg(not(windows))]
use crate::control::Refusal;
#[cfg(any(not(windows), test))]
use crate::control::Verdict;
use crate::control::{
    Code, Push, Reply, Request, RequestFrame, RequestId, SubscriptionSpec, is_outcome_unknown,
    outcome_unknown, refuse, reply_from_library_error, subscribe_refused, unsubscribe_refusal,
};
use crate::credentials::{CredentialHub, Peer};
use crate::error::{DaemonError, Result};
use crate::health_push::HealthWatch;
use crate::mode_file::{ModeSource, SwitchState};
use crate::shutdown::{ConnectionHold, DrainClient, DrainRecorder, drain};

#[cfg(not(windows))]
type Node = iceoryx2::prelude::Node<ipc_threadsafe::Service>;

/// Create the one process-wide iceoryx2 node. Unix/macOS only — on Windows
/// `create()` fails at runtime (native-Windows spec §2.5), so the daemon
/// runs WS-only there with no node.
#[cfg(not(windows))]
fn create_node() -> Result<Node> {
    NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .map_err(|e| DaemonError::Transport(format!("node create: {e:?}")))
}

/// Reduce a [`datamancer::SystemSnapshot`] into the app-facing
/// [`HealthView`] and stamp the two daemon-only fields the core reduction
/// leaves `None` (`version`, `credential_backend`) — the one place this
/// ritual happens, shared by a session's `health` and `watch-health` replies
/// and `health` pushes, and (when `web-ui` is enabled) the `/api/health` HTTP
/// handler. Byte-identical behavior
/// everywhere: same [`HealthView::DEFAULT_QUIET_AFTER_NS`], same
/// `CARGO_PKG_VERSION` (all call sites live in this crate, so the version
/// constant is identical).
pub(crate) fn stamped_health_view(
    snapshot: &datamancer::SystemSnapshot,
    stamp: &Stamp,
) -> HealthView {
    let mut view = HealthView::from_snapshot(snapshot, HealthView::DEFAULT_QUIET_AFTER_NS);
    view.daemon.version = Some(env!("CARGO_PKG_VERSION").to_string());
    view.daemon.credential_backend = Some(stamp.credential_backend().to_string());
    view.daemon.switch = Some(stamp.switch());
    view
}

/// The daemon's switch as `ping`, health and the `set-mode` reply give it.
pub(crate) fn wire_switch(state: SwitchState) -> datamancer_core::Switch {
    use crate::mode_file::ModeState;
    use datamancer_core::{ModeFrom, Switch};
    let state = match state {
        SwitchState::Standalone(state) => state,
        SwitchState::HostedWaiting => return Switch::HostedWaiting,
        SwitchState::Hosted(mode) => return Switch::hosted(mode.as_str()),
    };
    Switch::standalone(
        state.mode().as_str(),
        match state {
            ModeState::Chosen(_) => ModeFrom::Chosen,
            ModeState::Default => ModeFrom::Default,
            ModeState::Unreadable => ModeFrom::Unreadable,
        },
    )
}

/// What the daemon stamps on `ping` and on every health view, beside its
/// version: the credential backend chosen at boot and the live/paper switch
/// as it stands when stamped.
#[derive(Debug, Clone)]
pub(crate) struct Stamp {
    credential_backend: &'static str,
    switch: tokio::sync::watch::Receiver<SwitchState>,
}

impl Stamp {
    pub(crate) fn new(
        credential_backend: &'static str,
        switch: tokio::sync::watch::Receiver<SwitchState>,
    ) -> Self {
        Self {
            credential_backend,
            switch,
        }
    }

    /// The active credential-store backend's name.
    pub(crate) fn credential_backend(&self) -> &'static str {
        self.credential_backend
    }

    /// The switch as it stands now, as the wire reports it.
    pub(crate) fn switch(&self) -> datamancer_core::Switch {
        wire_switch(*self.switch.borrow())
    }

    /// A stamp naming `credential_backend` whose switch stays paper by
    /// default (the web module's tests only).
    #[cfg(all(test, feature = "web-ui"))]
    pub(crate) fn fixed(credential_backend: &'static str) -> Self {
        let (_gone, switch) = tokio::sync::watch::channel(SwitchState::Standalone(
            crate::mode_file::ModeState::Default,
        ));
        Self::new(credential_backend, switch)
    }
}

/// Keeps a control connection open until it is dropped. The connection waits
/// on the other half, a [`HoldEnd`].
struct Hold {
    /// Never sent on, so only the drop ends the wait.
    _open: oneshot::Sender<()>,
}

impl Hold {
    fn pair() -> (Self, HoldEnd) {
        let (open, end) = oneshot::channel();
        (Self { _open: open }, HoldEnd(end))
    }
}

/// The connection's side of a [`Hold`].
struct HoldEnd(oneshot::Receiver<()>);

impl HoldEnd {
    /// Resolves once the [`Hold`] is dropped, however often that is asked.
    async fn reached(&mut self) {
        if !self.0.is_terminated() {
            let _ = (&mut self.0).await;
        }
    }
}

/// One control connection's session: its client's name and multiplexing
/// session, its data-plane sink, the pump task feeding the sink, and its
/// service name if its data plane is one. Dropping the entry aborts the pump.
struct SessionEntry {
    name: String,
    session: Option<ClientSession>,
    sink: Arc<dyn EventSink>,
    pump: JoinHandle<()>,
    service: Option<String>,
    /// Set once the session is torn down; each [`InFlight`] command watches
    /// it, and so does a pump still waiting for its consumer.
    closing: watch::Sender<bool>,
    /// The commands still waiting for their answer: each [`InFlight`]
    /// command holds one count.
    commands: CommandCount,
    /// Whether the shutdown drain took this session back from a teardown,
    /// which may have been waiting for a consumer that stopped reading.
    reclaimed: bool,
    /// Where the session is told what it did not ask for.
    pushes: PushQueue,
    /// The session's watch on the daemon's health, once it has asked for one.
    health: Option<Watching>,
    /// Keeps the session's connection open. Whoever ends the session takes it
    /// and drops it after the entry, so the connection closes only once the
    /// sink is flushed and dropped.
    connection: Option<Hold>,
}

/// A session's watch on the daemon's health, from the `watch-health` that asked
/// for it.
struct Watching {
    last_given: HealthWatch,
    /// Holds the session's health pushes until the `watch-health` reply is
    /// written, so none precedes it. A reply given up on holds them for good:
    /// only a connection that is ending drops the reply of an ask it was
    /// answered, so the session ends with it. Nothing waits on this: a tick
    /// looks at it, and it goes with the session's entry.
    replied: AwaitReplyWritten,
}

impl Watching {
    /// Whether the connection has yet to begin writing the `watch-health`
    /// reply. A peer that has read that reply never finds it so, where it may
    /// find the reply not yet reported written.
    fn is_unanswered(&self) -> bool {
        !self.replied.is_begun()
    }

    /// Whether the session is to be given `view`: its `watch-health` reply is
    /// written, and the view [is due](HealthWatch::due).
    fn due(&mut self, view: &HealthView) -> bool {
        self.replied.is_reported() && self.last_given.due(view)
    }
}

impl SessionEntry {
    /// How many commands of this session are still waiting for their answer.
    fn commands_in_flight(&self) -> usize {
        self.commands.get()
    }

    /// The client session, or the refusal if it is closing.
    fn open_session(&self) -> Refused<&ClientSession> {
        self.session
            .as_ref()
            .ok_or_else(|| Box::new(session_closing()))
    }

    /// Queue a subscribe to `spec` on `session`, in the order this is called.
    fn queue_subscribe(
        &self,
        session: &ClientSession,
        spec: &SubscriptionSpec,
    ) -> Refused<InFlight<datamancer::Subscribed>> {
        self.in_flight(session.queue_subscribe(
            spec.instrument.clone(),
            spec.kind,
            spec.scope,
            crate::config::persistence_options(spec.persistence),
        ))
    }

    /// Hand `command`, the subscribe to `spec` queued on `session`, to its asker
    /// on `reply`. With the asker gone, a subscribe already answered is undone
    /// here, on the actor, so before any later command of its connection.
    fn hand_over_subscribe(
        &self,
        session: &ClientSession,
        spec: &SubscriptionSpec,
        command: InFlight<datamancer::Subscribed>,
        reply: oneshot::Sender<Answer>,
    ) {
        if let Err(Answer::Subscribe(command)) = reply.send(Answer::Subscribe(command))
            && let Some(Ok(_)) = command.answer.withdraw()
            // Dropping its answer does not withdraw an unsubscribe.
            && let Err(refusal) = self.queue_unsubscribe(session, spec.clone().into())
        {
            tracing::warn!(
                client = ?self.name,
                pair = %spec.instrument.key(),
                code = ?refusal.code(),
                "a subscribe its asker gave up on is still held: its unsubscribe was refused"
            );
        }
    }

    /// Queue an unsubscribe from `spec` on `session`, in the order this is
    /// called.
    fn queue_unsubscribe(
        &self,
        session: &ClientSession,
        spec: datamancer_client::spec::UnsubscribeSpec,
    ) -> Refused<InFlight<()>> {
        self.in_flight(session.queue_unsubscribe(spec.instrument, spec.kind))
    }

    /// The command the session took, or the refusal if it took none.
    fn in_flight<T>(
        &self,
        queued: datamancer::Result<datamancer::Queued<T>>,
    ) -> Refused<InFlight<T>> {
        match queued {
            Ok(answer) => Ok(InFlight {
                answer,
                closed: self.closing.subscribe(),
                _counted: self.commands.count(),
            }),
            Err(e) => Err(Box::new(reply_from_library_error(&e))),
        }
    }
}

/// A value, or the reply that refuses the request asking for it.
type Refused<T> = std::result::Result<T, Box<Reply>>;

/// A command a client's session has queued and not yet answered. The command
/// already holds its place in its pair's order; this only waits for the
/// answer, and gives it up once the client is torn down or the command's time
/// is up (see [`Self::reply_by`]). Dropped, it gives the answer up at once.
#[derive(Debug)]
struct InFlight<T> {
    answer: datamancer::Queued<T>,
    closed: watch::Receiver<bool>,
    /// Counts this command among its client's commands in flight.
    _counted: Counted,
}

/// How many of a client's commands are in flight: a [`Counted`] adds one
/// for as long as it lives.
#[derive(Default)]
struct CommandCount(Arc<AtomicUsize>);

impl CommandCount {
    /// The number of [`Counted`]s alive.
    fn get(&self) -> usize {
        self.0.load(Ordering::Acquire)
    }

    /// One more command in flight, until the returned guard drops.
    fn count(&self) -> Counted {
        self.0.fetch_add(1, Ordering::AcqRel);
        Counted(Arc::clone(&self.0))
    }
}

/// One command counted in its client's [`CommandCount`].
#[derive(Debug)]
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<T> InFlight<T> {
    /// The command's reply: `session_closed` if its session is torn down
    /// first, and `timed_out` if neither comes by `deadline`. A subscribe that
    /// timed out holds nothing, and an unsubscribe that did still takes
    /// effect; one answered as the time ran out counts as answered.
    async fn reply_by(
        mut self,
        deadline: Instant,
        answered: impl FnOnce(T) -> Reply,
        refused: impl FnOnce(&datamancer::Error) -> Reply,
    ) -> Reply {
        let answer = tokio::select! {
            biased;
            _ = self.closed.wait_for(|closed| *closed) => return session_closing(),
            answer = &mut self.answer => answer,
            () = tokio::time::sleep_until(deadline) => match self.answer.withdraw() {
                Some(answer) => answer,
                None => return timed_out(),
            },
        };
        match answer {
            Ok(answer) => answered(answer),
            Err(e) => refusal_of(&e, &self.closed, refused),
        }
    }
}

/// The refusal of a command that failed with `e`: `session_closed` if its
/// session is torn down by now. The teardown may be what failed it, by
/// dropping the subscribe it was queued behind, and that failure can come
/// after the command's asker last looked at `closed`.
fn refusal_of(
    e: &datamancer::Error,
    closed: &watch::Receiver<bool>,
    refused: impl FnOnce(&datamancer::Error) -> Reply,
) -> Reply {
    if *closed.borrow() {
        session_closing()
    } else {
        refused(e)
    }
}

/// What a request's asker queues: the reply, and who is told once it is out.
#[derive(Debug)]
struct Answered {
    reply: Reply,
    written: Option<ReplyWritten>,
}

impl From<Reply> for Answered {
    fn from(reply: Reply) -> Self {
        Self {
            reply,
            written: None,
        }
    }
}

/// What the actor gives for a request: its reply, a reply whose writing
/// someone waits on, or a session command the asker settles itself, since it
/// waits on a provider.
#[derive(Debug)]
enum Answer {
    Now(Box<Reply>),
    /// What the actor started waits on `written`: an opened query's pump, or
    /// the health pushes of a session that asked to watch it.
    Awaited {
        reply: Box<Reply>,
        written: ReplyWritten,
    },
    Subscribe(InFlight<datamancer::Subscribed>),
    Unsubscribe(InFlight<()>),
}

impl From<Reply> for Answer {
    fn from(reply: Reply) -> Self {
        Self::Now(Box::new(reply))
    }
}

impl Answer {
    /// The reply, `timed_out` if a command has not settled by `deadline`, and
    /// who waits for it to be written.
    async fn reply_by(self, deadline: Instant) -> Answered {
        match self {
            Self::Now(reply) => Answered::from(*reply),
            Self::Awaited { reply, written } => Answered {
                reply: *reply,
                written: Some(written),
            },
            Self::Subscribe(command) => command
                .reply_by(deadline, Reply::from_subscribed, subscribe_refused)
                .await
                .into(),
            Self::Unsubscribe(command) => {
                let refused = |e: &datamancer::Error| Reply::refused(unsubscribe_refusal(e));
                let reply = command.reply_by(deadline, |()| Reply::ok(), refused);
                reply.await.into()
            }
        }
    }
}

impl Drop for SessionEntry {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

#[async_trait]
impl DrainClient for SessionEntry {
    fn name(&self) -> &str {
        &self.name
    }

    async fn flush_sink(&self) {
        if let Err(e) = self.sink.flush().await {
            tracing::warn!(client = ?self.name, error = %e, "sink flush failed during drain");
        }
    }

    async fn close(&mut self) {
        // Each command in flight answers `session_closed`.
        self.closing.send_replace(true);
        if let Some(session) = self.session.take() {
            // Closing cancels the opens in flight, telling the stream the end
            // of each, then emits a terminal `SessionClosing` into it. It
            // waits for the consumer, up to a bound, and for no provider.
            let _ = session.close().await;
        }
        // Let the pump deliver the remaining stream (incl. `SessionClosing`) into
        // the sink before the later flush, rather than severing it immediately.
        // The session close ends the stream, so the pump finishes on its own;
        // bound the wait so a reader that has stopped cannot hang teardown. A
        // pump waiting on that reader's full queue ends when aborted.
        if tokio::time::timeout(Duration::from_secs(2), &mut self.pump)
            .await
            .is_err()
        {
            self.pump.abort();
            // The pump holds the sink; wait until it has let go.
            let _ = (&mut self.pump).await;
        }
    }

    fn closes_beside_flush(&self) -> bool {
        self.reclaimed || self.commands_in_flight() > 0
    }

    async fn abort(&mut self) {
        // A pump that finished has let go of the sink already, and `close`
        // may have awaited it to its end.
        if !self.pump.is_finished() {
            self.pump.abort();
            let _ = (&mut self.pump).await;
        }
    }

    fn take_connection(&mut self) -> Option<ConnectionHold> {
        let connection = self.connection.take()?;
        Some(Box::new(connection))
    }
}

/// A torn-down session whose flush and close run on a task of their own. It
/// counts toward `max_clients` until that task ends.
struct ClosingClient {
    task: JoinHandle<()>,
    /// The entry, until the task has finished with it and dropped it.
    entry: Arc<tokio::sync::Mutex<Option<SessionEntry>>>,
}

impl ClosingClient {
    /// Flush and close `entry` on a task of its own, then drop it, which lets
    /// its connection go. A flush or close that panics is given up on, and the
    /// entry dropped all the same, once its pump has let go of the sink.
    fn start(entry: SessionEntry) -> Self {
        use futures::FutureExt as _;

        let entry = Arc::new(tokio::sync::Mutex::new(Some(entry)));
        let held = Arc::clone(&entry);
        let task = tokio::spawn(async move {
            let mut held = held.lock().await;
            if let Some(entry) = held.as_mut() {
                let teardown = async {
                    entry.flush_sink().await;
                    entry.close().await;
                };
                // After a panic the entry is only stopped and dropped.
                let ended = std::panic::AssertUnwindSafe(teardown).catch_unwind().await;
                if ended.is_err() {
                    tracing::warn!(client = ?entry.name, "a session's teardown panicked; dropping it");
                    entry.abort().await;
                }
            }
            if let Some(mut entry) = held.take() {
                let connection = entry.take_connection();
                drop(entry);
                drop(connection);
            }
        });
        Self { task, entry }
    }

    /// Stop the teardown where it is and take the entry back, so the
    /// shutdown drain flushes its sink and drops its service in the drain's
    /// own order. `None` if the teardown had already finished.
    async fn reclaim(self) -> Option<SessionEntry> {
        self.task.abort();
        let _ = self.task.await;
        let mut entry = self.entry.lock().await.take()?;
        entry.reclaimed = true;
        Some(entry)
    }
}

/// One in-flight historical query. Dropping it cancels the query: the pump
/// ends at once, even mid-publish to a subscriber that has stopped reading,
/// dropping the [`Query`](datamancer::Query) it reads, which stops the fetch,
/// and the sink goes, releasing the service.
#[cfg(not(windows))]
struct QueryEntry {
    /// The session it was opened on, which it ends with.
    session: SessionId,
    #[allow(dead_code)] // held to keep the service alive for the pump's lifetime
    sink: Arc<dyn EventSink>,
    pump: QueryPump,
    service: String,
}

/// A query its session cancelled, whose pump has yet to report its end.
/// Dropping it stops that task, and nothing is then told of the query.
#[cfg(not(windows))]
struct CancelledQuery {
    /// The session to tell of the query's end.
    session: SessionId,
    /// Held so that dropping this stops the task.
    _pump: QueryPump,
}

/// A query's pump task (see [`spawn_once_replied`]). Dropping it aborts the
/// task, which then reports nothing.
#[cfg(not(windows))]
struct QueryPump {
    task: JoinHandle<()>,
    /// Told to have the pump end as [`QueryOutcome::Cancelled`].
    cancel: Arc<Notify>,
}

#[cfg(not(windows))]
impl QueryPump {
    /// Have the pump stop, and report its end once the query's `open-query`
    /// reply is written.
    fn cancel(&self) {
        self.cancel.notify_one();
    }
}

#[cfg(not(windows))]
impl Drop for QueryPump {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// How long a query waits for its client to attach, from its `open-query`
/// reply being written, before it is reaped.
#[cfg(not(windows))]
const QUERY_ATTACH_GRACE: Duration = Duration::from_secs(5);

/// How a query's pump ended.
#[cfg(not(windows))]
#[derive(Debug, Clone, PartialEq, Eq)]
enum QueryOutcome {
    /// Its `open-query` reply was not written; nothing was published.
    Unanswered,
    /// The whole range was published, then a `SessionClosing`.
    Completed,
    /// The query yielded an error, held here as the refusal its session is
    /// told. What came before it was published, and no `SessionClosing`.
    FetchFailed(Refusal),
    /// No client attached within [`QUERY_ATTACH_GRACE`]; nothing was published.
    Expired,
    /// The sink refused an event part-way through.
    Rejected,
    /// The sink's transport failed part-way through.
    Failed,
    /// The pump panicked.
    Panicked,
    /// A publish was not taken within [`STALL_LIMIT`](datamancer_core::STALL_LIMIT).
    Stalled,
    /// Its session cancelled it.
    Cancelled,
}

#[cfg(not(windows))]
impl QueryOutcome {
    /// What the query's session is told of its fetch: the refusal if the pump
    /// ended on its failure, and `Ok` for any other end, a fetch whose failure
    /// the pump had not reached included. `None` for a query whose id the
    /// session never learned.
    fn told(&self) -> Option<std::result::Result<(), Refusal>> {
        match self {
            Self::Unanswered => None,
            Self::FetchFailed(refusal) => Some(Err(refusal.clone())),
            Self::Completed
            | Self::Expired
            | Self::Rejected
            | Self::Failed
            | Self::Panicked
            | Self::Stalled
            | Self::Cancelled => Some(Ok(())),
        }
    }
}

/// Names one session for as long as the daemon runs. Minted by the actor
/// when the session is created and never reused, so it names one opening of
/// a client name and no later one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct SessionId(u64);

/// What a client's pump needs to have its client torn down.
struct TearDown {
    session: SessionId,
    cmd_tx: mpsc::Sender<ServerCommand>,
    /// Whether the client's events go to its connection's own writer, which
    /// tells how it ended with the peer (see [`DataPlane::Socket`]).
    on_connection: bool,
}

impl TearDown {
    /// Ask the actor to tear the client down, unless it is `closing` already.
    async fn ask_unless(&self, closing: &watch::Receiver<bool>) {
        if !*closing.borrow() {
            // The actor gone, there is no client left to tear down.
            let _ = self
                .cmd_tx
                .send(ServerCommand::EndSession(self.session))
                .await;
        }
    }
}

/// Where a session's events go, as its connection asks for it in `hello`.
#[derive(Clone)]
pub(crate) enum DataPlane {
    /// A shared-memory service of the session's own, which the actor makes and
    /// the reply to `hello` names. Refused `unsupported_on_windows` on Windows,
    /// which has no iceoryx2 node.
    Service,
    /// The connection itself, through this sink. The reply to `hello` names no
    /// service.
    #[cfg_attr(
        not(any(test, feature = "ws")),
        expect(
            dead_code,
            reason = "without the `ws` surface every connection asks for a service"
        )
    )]
    Socket(Arc<dyn EventSink>),
}

/// A session just created, and the reply that welcomes its connection.
type Opened = (SessionId, Reply);

/// A command handed to the server actor by a connection.
#[expect(
    private_interfaces,
    reason = "a sender of these is handed on outside this module, where none is made or read"
)]
pub(crate) enum ServerCommand {
    /// A request the actor answers, plus the channel to reply on.
    Request {
        request: ActorRequest,
        reply: oneshot::Sender<Answer>,
    },
    /// Create a session for the connection that said `hello`.
    Hello {
        client: String,
        /// Kept by the session's entry; see [`SessionEntry::connection`].
        hold: Hold,
        /// Kept by the session's entry.
        pushes: PushQueue,
        plane: DataPlane,
        reply: oneshot::Sender<Refused<Opened>>,
    },
    /// A same-uid shutdown asked on a control connection.
    Shutdown {
        reply: oneshot::Sender<Reply>,
        /// What `run` waits on to learn the reply is out (see
        /// [`ExitDeadlines::after_shutdown_reply`]).
        written: AwaitReplyWritten,
        /// Keeps the asking connection open: `run` drops it after the drain
        /// (see [`Connection::shutdown_hold`]).
        asker: Hold,
    },
    /// A query's pump ended, on its own or cancelled: reap the query, and tell
    /// its session how the fetch ended. Nothing is told of a query that is
    /// gone already, with its session or in the shutdown.
    #[cfg(not(windows))]
    QueryFinished {
        query: QueryId,
        outcome: QueryOutcome,
    },
    /// Tear this session down, if it is still open, and cancel its queries:
    /// its pump failed to publish, its event stream ended without a close, or
    /// its connection ended, which sends this behind every command it handed
    /// over.
    EndSession(SessionId),
    /// Compare the daemon's health with what each session watching it was last
    /// given, then tell `compared` (see [`health_ticks`]).
    HealthDue { compared: oneshot::Sender<()> },
}

impl ServerCommand {
    /// Whether this is a request whose asker has stopped waiting: it has told
    /// its peer `timed_out`, or is gone.
    fn is_given_up_on(&self) -> bool {
        match self {
            Self::Request { reply, .. } => reply.is_closed(),
            Self::Hello { reply, .. } => reply.is_closed(),
            Self::Shutdown { reply, .. } => reply.is_closed(),
            #[cfg(not(windows))]
            Self::QueryFinished { .. } => false,
            Self::EndSession(_) => false,
            Self::HealthDue { .. } => false,
        }
    }
}

use reply_written::{AwaitReplyWritten, ReplyWrite, ReplyWritten};

/// A control request sorted, once, by what its connection does with it:
/// answers it itself, gates it on whether the peer is the daemon's owner (see
/// [`Peer`]) and then handles it, or forwards it to the actor. Answering on
/// the connection keeps a provider's REST call, the credential store's
/// blocking I/O and the config hub from stalling the actor.
#[derive(Debug)]
enum Route {
    Instruments {
        provider: Option<ProviderId>,
    },
    Capabilities {
        instruments: Vec<Instrument>,
    },
    /// Ungated: credentials never live in the config, and
    /// [`ConfigHub::get_config`](crate::config_hub::ConfigHub::get_config)
    /// answers with a [`RedactedConfig`](crate::config::RedactedConfig).
    GetConfig,
    /// Its op leaves the [`Gated`] only through [`Gated::authorize`].
    Owner(Gated),
    /// Makes the connection a session.
    Hello {
        client: String,
    },
    /// Answered by the actor, on the connection's session.
    Session(SessionOp),
    /// Answered by the actor, with or without a session (see
    /// [`ActorRequest`]).
    Actor(ActorRequest),
}

/// An op only the daemon's owner may ask for (see [`Route::Owner`]).
#[derive(Debug)]
enum OwnerOp {
    Settings(SettingsOp),
    /// Put to the actor as [`ServerCommand::Shutdown`] once authorized: the
    /// actor answers it, since ending the run loop is its decision.
    Shutdown,
}

/// An op that reads or changes the daemon's credentials, config or switch.
#[derive(Debug)]
enum SettingsOp {
    Credential(CredentialOp),
    Config(ConfigOp),
    /// Put to the config hub, which keeps the switch but moves no revision.
    SetMode {
        mode: datamancer_provider::Mode,
    },
    /// Takes keys, so it is the owner's even though it changes nothing.
    CheckCredentials {
        brokerage: ProviderId,
        mode: datamancer_provider::Mode,
        credentials: Option<datamancer_provider::ProviderCredentials>,
    },
    /// Names key ids.
    ProviderStatus,
    /// Gives a hosted daemon its mode and keys.
    Provision {
        mode: datamancer_provider::Mode,
        brokerages: crate::provision::Brokerages,
    },
}

/// The owner gate, in a module of its own so that nothing else can take an
/// [`OwnerOp`] out of a [`Gated`].
mod owner_gate {
    use super::{Code, OwnerOp, Peer, Refused, Route, SettingsOp, refuse};

    /// An owner-only op not yet checked against its connection's [`Peer`].
    #[derive(Debug)]
    pub(super) struct Gated(OwnerOp);

    impl From<OwnerOp> for Route {
        fn from(op: OwnerOp) -> Self {
            Self::Owner(Gated(op))
        }
    }

    impl From<SettingsOp> for Route {
        fn from(op: SettingsOp) -> Self {
            Self::from(OwnerOp::Settings(op))
        }
    }

    impl Gated {
        /// The op, if the peer is the daemon's owner; otherwise the
        /// `permission_denied` reply that refuses it.
        pub(super) fn authorize(self, peer: Peer) -> Refused<OwnerOp> {
            if peer.is_owner() {
                return Ok(self.0);
            }
            let message = match self.0 {
                OwnerOp::Settings(op) => match op {
                    SettingsOp::Credential(_) => {
                        "credential ops are answered only to the daemon's owner"
                    }
                    SettingsOp::Config(_) => {
                        "config mutation ops are answered only to the daemon's owner"
                    }
                    SettingsOp::SetMode { .. } => "set-mode is answered only to the daemon's owner",
                    SettingsOp::CheckCredentials { .. } => {
                        "check-credentials is answered only to the daemon's owner"
                    }
                    SettingsOp::ProviderStatus => {
                        "provider-status is answered only to the daemon's owner"
                    }
                    SettingsOp::Provision { .. } => {
                        "provision is answered only to the daemon's owner"
                    }
                },
                OwnerOp::Shutdown => "shutdown is answered only to the daemon's owner",
            };
            Err(Box::new(refuse(Code::PermissionDenied, message)))
        }
    }
}

use owner_gate::Gated;

impl Route {
    /// Itself, if a remote peer may ask for it, with `has_session` or before
    /// its `hello`, which gives a name [fit](check_remote_client_name) to be
    /// told. An owner op passes here too: [`Gated::authorize`] refuses it, since
    /// no remote peer is the owner.
    ///
    /// The config, the clients' names and the queries are told to anyone on the
    /// control socket, which admits its owner alone, so here they are refused.
    fn for_remote(self, has_session: bool) -> Refused<Self> {
        let refusal = match &self {
            Self::Hello { client } => check_remote_client_name(client).err().map(Reply::refused),
            _ if !has_session => Some(refuse(
                Code::BadRequest,
                "this connection has no session: send hello first",
            )),
            Self::Instruments { .. } | Self::Capabilities { .. } | Self::Owner(_) => None,
            Self::GetConfig => Some(not_for_remote("get-config")),
            Self::Session(op) => op.refusal_for_remote(),
            Self::Actor(request) => request.refusal_for_remote(),
        };
        refusal.map_or(Ok(self), |refusal| Err(Box::new(refusal)))
    }
}

/// The refusal of `op`, which only a peer on the daemon's host may ask for.
fn not_for_remote(op: &str) -> Reply {
    refuse(
        Code::PermissionDenied,
        format!("{op} is not answered to a remote peer"),
    )
}

/// A request the actor answers (see [`Route`]).
#[derive(Debug)]
enum ActorRequest {
    /// An op on the session of the connection that sent it.
    Session {
        session: SessionId,
        op: SessionOp,
    },
    ListQueries,
    ListClients,
    Snapshot,
    Ping,
    Health,
}

impl ActorRequest {
    /// Why a remote peer is refused this, or `None` if it may ask.
    fn refusal_for_remote(&self) -> Option<Reply> {
        match self {
            Self::Session { op, .. } => op.refusal_for_remote(),
            Self::ListQueries => Some(not_for_remote("list-queries")),
            Self::ListClients => Some(not_for_remote("list-clients")),
            Self::Snapshot | Self::Ping | Self::Health => None,
        }
    }
}

/// An op that acts on its connection's session.
#[derive(Debug)]
enum SessionOp {
    Subscribe { spec: SubscriptionSpec },
    Unsubscribe { spec: UnsubscribeSpec },
    OpenQuery { spec: QuerySpec },
    CancelQuery { query: QueryId },
    Close,
    WatchHealth,
}

impl SessionOp {
    /// The op's name on the wire, for a refusal that names it.
    fn name(&self) -> &'static str {
        match self {
            Self::Subscribe { .. } => "subscribe",
            Self::Unsubscribe { .. } => "unsubscribe",
            Self::OpenQuery { .. } => "open-query",
            Self::CancelQuery { .. } => "cancel-query",
            Self::Close => "close",
            Self::WatchHealth => "watch-health",
        }
    }

    /// Why a remote peer is refused this, or `None` if it may ask. A query's
    /// results go to a shared-memory service, out of a remote peer's reach.
    fn refusal_for_remote(&self) -> Option<Reply> {
        match self {
            Self::Subscribe { .. } | Self::Unsubscribe { .. } | Self::Close | Self::WatchHealth => {
                None
            }
            Self::OpenQuery { .. } | Self::CancelQuery { .. } => Some(refuse(
                Code::UnsupportedTransport,
                format!("{} is not served over the network", self.name()),
            )),
        }
    }
}

/// A credential broker op (see [`SettingsOp::Credential`]).
#[derive(Debug)]
enum CredentialOp {
    Set {
        provider: ProviderId,
        credentials: datamancer_provider::ProviderCredentials,
    },
    Get {
        provider: ProviderId,
    },
    Clear {
        provider: ProviderId,
    },
}

/// A config-hub mutation (see [`SettingsOp::Config`]).
#[derive(Debug)]
enum ConfigOp {
    Configure {
        provider: ProviderId,
        settings: serde_json::Value,
    },
    Remove {
        provider: ProviderId,
    },
}

impl From<Request> for Route {
    fn from(request: Request) -> Self {
        match request {
            Request::Hello { client } => Self::Hello { client },
            Request::Subscribe { spec } => Self::Session(SessionOp::Subscribe { spec }),
            Request::Unsubscribe { spec } => Self::Session(SessionOp::Unsubscribe { spec }),
            Request::OpenQuery { spec } => Self::Session(SessionOp::OpenQuery { spec }),
            Request::CancelQuery { query } => Self::Session(SessionOp::CancelQuery { query }),
            Request::Close => Self::Session(SessionOp::Close),
            Request::WatchHealth => Self::Session(SessionOp::WatchHealth),
            Request::Instruments { provider } => Self::Instruments { provider },
            Request::Capabilities { instruments } => Self::Capabilities { instruments },
            Request::GetConfig => Self::GetConfig,
            Request::SetCredentials {
                provider,
                credentials,
            } => Self::from(SettingsOp::Credential(CredentialOp::Set {
                provider,
                credentials,
            })),
            Request::GetCredentials { provider } => {
                Self::from(SettingsOp::Credential(CredentialOp::Get { provider }))
            }
            Request::ClearCredentials { provider } => {
                Self::from(SettingsOp::Credential(CredentialOp::Clear { provider }))
            }
            Request::ConfigureProvider { provider, settings } => {
                Self::from(SettingsOp::Config(ConfigOp::Configure {
                    provider,
                    settings,
                }))
            }
            Request::RemoveProvider { provider } => {
                Self::from(SettingsOp::Config(ConfigOp::Remove { provider }))
            }
            Request::Shutdown => Self::from(OwnerOp::Shutdown),
            Request::ListQueries => Self::Actor(ActorRequest::ListQueries),
            Request::ListClients => Self::Actor(ActorRequest::ListClients),
            Request::Snapshot => Self::Actor(ActorRequest::Snapshot),
            Request::Ping => Self::Actor(ActorRequest::Ping),
            Request::Health => Self::Actor(ActorRequest::Health),
            Request::SetMode { mode } => Self::from(SettingsOp::SetMode { mode }),
            Request::CheckCredentials {
                brokerage,
                mode,
                credentials,
            } => Self::from(SettingsOp::CheckCredentials {
                brokerage,
                mode,
                credentials,
            }),
            Request::ProviderStatus => Self::from(SettingsOp::ProviderStatus),
            Request::Provision { mode, brokerages } => {
                Self::from(SettingsOp::Provision { mode, brokerages })
            }
        }
    }
}

/// The handshake that tells whoever waits on a reply that it is out: `run`
/// before the drain, a query's pump before it starts. It tells too when the
/// writing of the reply begins, from which point its peer may have it.
mod reply_written {
    use tokio::sync::watch;

    /// How far the writing of a reply has come.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Stage {
        Waiting,
        /// The peer may have any part of the line, the whole of it included.
        Begun,
        Written,
    }

    /// The report that a reply is written: a writer's to its connection, to a
    /// query's pump or to a session's `Watching`, or a connection's to `run`
    /// for its shutdown. Dropping it reports that the reply was given up on,
    /// which ends [`AwaitReplyWritten`]'s wait just the same.
    #[derive(Debug)]
    pub(super) struct ReplyWritten(watch::Sender<Stage>);

    impl ReplyWritten {
        /// Say that the reply line is about to be written, before the peer can
        /// have any of it.
        pub(super) fn begin(&self) {
            self.0.send_replace(Stage::Begun);
        }

        /// Report that the whole reply line is out.
        pub(super) fn report(self) {
            self.0.send_replace(Stage::Written);
        }
    }

    /// The waiting side of a [`ReplyWritten`].
    pub(super) struct AwaitReplyWritten(watch::Receiver<Stage>);

    impl AwaitReplyWritten {
        pub(super) fn pair() -> (ReplyWritten, Self) {
            let (tx, rx) = watch::channel(Stage::Waiting);
            (ReplyWritten(tx), Self(rx))
        }

        /// Whether the writing of the reply has [begun](ReplyWritten::begin),
        /// without waiting.
        pub(super) fn is_begun(&self) -> bool {
            *self.0.borrow() != Stage::Waiting
        }

        /// Whether the report has been made, without waiting.
        pub(super) fn is_reported(&self) -> bool {
            *self.0.borrow() == Stage::Written
        }

        /// Whether the report was made, once it is made or given up on.
        pub(super) async fn reported(mut self) -> bool {
            self.0
                .wait_for(|stage| *stage == Stage::Written)
                .await
                .is_ok()
        }

        /// Wait until the report is made or given up on, or `deadline` passes.
        pub(super) async fn until(self, deadline: tokio::time::Instant) -> ReplyWrite {
            match tokio::time::timeout_at(deadline, self.reported()).await {
                Ok(true) => ReplyWrite::Written,
                Ok(false) => ReplyWrite::GivenUp,
                Err(_) => ReplyWrite::TimedOut,
            }
        }
    }

    /// How the wait in [`AwaitReplyWritten::until`] ended.
    #[derive(Debug, PartialEq, Eq)]
    pub(super) enum ReplyWrite {
        Written,
        /// The connection could not write the reply.
        GivenUp,
        /// The deadline passed first.
        TimedOut,
    }
}

/// Live handles to the embedded web server: its `serve` task, a one-shot
/// shutdown trigger, and the two snapshot-refresh tasks.
#[cfg(feature = "web-ui")]
struct WebHandles {
    serve: JoinHandle<std::io::Result<()>>,
    shutdown: oneshot::Sender<()>,
    refreshers: crate::web::refresh::Refreshers,
}

#[cfg(feature = "web-ui")]
impl WebHandles {
    /// Trigger graceful shutdown: signal the serve task to drain, await it for
    /// at most 5 s and never past `deadline`, then abort the refresh tasks.
    async fn shutdown(self, deadline: tokio::time::Instant) {
        let _ = self.shutdown.send(());
        if tokio::time::timeout_at(step_deadline(deadline), self.serve)
            .await
            .is_err()
        {
            tracing::warn!("web server did not drain within timeout");
        }
        self.refreshers.abort();
    }
}

/// The running WS client surface.
#[cfg(feature = "ws")]
struct WsHandles {
    serve: JoinHandle<std::io::Result<()>>,
    stop: crate::ws::Stop,
}

#[cfg(feature = "ws")]
impl WsHandles {
    /// Have the connections still open end, and wait for them until
    /// `deadline`, so the peers that read are sent all they were owed and a
    /// Close frame.
    async fn shutdown(mut self, deadline: tokio::time::Instant) {
        self.stop.serving.cancel();
        if tokio::time::timeout_at(deadline, &mut self.serve)
            .await
            .is_err()
        {
            tracing::warn!("ws connections did not end within the exit deadline; aborting them");
            self.serve.abort();
            let _ = self.serve.await;
        }
    }
}

/// The daemon supervisor.
pub struct Server {
    dm: Datamancer,
    /// The process-wide iceoryx2 node backing the unix data and diagnostics
    /// planes. Absent on Windows (WS-loopback carries the data plane there).
    #[cfg(not(windows))]
    node: Node,
    tap_log: Option<Arc<dyn TapLog>>,
    /// Startup-session anchors, held for the process lifetime.
    anchors: Vec<Session>,
    /// The live sessions.
    sessions: HashMap<SessionId, SessionEntry>,
    /// Each live session's client name, one row per entry of `sessions`.
    names: HashMap<String, SessionId>,
    /// The id of the next session.
    next_session_id: u64,
    /// Sessions torn down whose close is still running.
    closing: Vec<ClosingClient>,
    /// The snapshots waiting on the cache catalog read in flight, if one is.
    snapshot_waiters: SnapshotWaiters,
    /// In-flight historical queries, keyed by id. Ids share `next_client_id`
    /// with sessions' data services, so a query's data-service name can never
    /// collide with a session's.
    #[cfg(not(windows))]
    queries: HashMap<QueryId, QueryEntry>,
    /// Cancelled queries whose pumps have yet to report their end. They hold
    /// no `max_queries` slot.
    #[cfg(not(windows))]
    cancelled: HashMap<QueryId, CancelledQuery>,
    /// Bounds concurrent queries (see `[iceoryx2] max_queries`). Unix/macOS
    /// only — read by `open_query`, which has no Windows arm to read it.
    #[cfg(not(windows))]
    max_queries: usize,
    /// Daemon-wide cache policy for queries, resolved once at boot. Unix/macOS
    /// only, for the same reason as `max_queries`.
    #[cfg(not(windows))]
    query_persistence: datamancer::PersistenceOptions,
    /// Monotonic id for the next iceoryx2 data service (a session's or a query's);
    /// unix-only since Windows has no iceoryx2 data service.
    #[cfg(not(windows))]
    next_client_id: u64,
    /// Names the iceoryx2 data services.
    #[cfg(not(windows))]
    service_prefix: BootScopedPrefix,
    /// Bounds the sessions, live and closing (see `[server] max_clients`).
    max_clients: usize,
    admin_socket: PathBuf,
    shutdown_timeout: Duration,
    /// Diagnostics and health cadence: of the health tick and the unix
    /// diagnostics ticker.
    diag_interval: Duration,
    /// Optional web-UI settings (Phase 6); `None` (or `enabled=false`) disables
    /// the embedded HTTP introspection surface.
    #[cfg(feature = "web-ui")]
    web: Option<crate::config::WebUiConfig>,
    /// Optional WS client-surface settings; `None` (or `enabled=false`) disables
    /// the remote WebSocket listener.
    #[cfg(feature = "ws")]
    ws: Option<crate::config::WsConfig>,
    /// The credential broker. Held here so `run` can hand a clone to the
    /// accept loop, whose connections answer its ops (see [`Route`]).
    hub: Arc<CredentialHub>,
    /// The config service: settings watches, persist-then-apply, hot
    /// provider ops. Handed to the accept loop like `hub` (see [`Route`]).
    config_hub: Arc<crate::config_hub::ConfigHub>,
    /// What `ping` and health stamp: the credential backend's name, threaded
    /// in at bootstrap so the actor never touches the hub, and the switch.
    stamp: Stamp,
    /// Windows: accept a daemon/client at any integrity level (operator
    /// override for the Medium-integrity requirement). Read in `spawn_control`
    /// and `win_accept_loop`.
    #[cfg(windows)]
    allow_any_integrity: bool,
    /// `true` once a shutdown signal has been observed; rejects new requests.
    draining: bool,
}

/// The prefix every per-client iceoryx2 service name of this daemon process
/// starts with: the configured `[server].service_prefix` plus a boot id
/// (`{service_prefix}/{unix_nanos}-{pid}`), so names read
/// `{service_prefix}/{boot_id}/v{WIRE_VERSION}/data/{id}`. Why the boot id
/// exists, and what it buys after a crash, is on [`BootScopedPrefix`].
#[cfg(not(windows))]
fn effective_service_prefix(configured: &str) -> Result<BootScopedPrefix> {
    scoped_at(configured, std::time::SystemTime::now(), std::process::id())
}

/// Check that `configured` is a prefix every boot of the daemon can scope:
/// one whose names fit with the widest boot id, whatever the boot's clock
/// and pid.
///
/// # Errors
///
/// [`DaemonError::ConfigInvalid`]
/// when it is not a valid prefix or does not fit.
#[cfg(not(windows))]
pub(crate) fn check_service_prefix(configured: &str) -> Result<()> {
    let latest = std::time::UNIX_EPOCH + Duration::from_nanos(u64::MAX);
    scoped_at(configured, latest, u32::MAX).map(drop)
}

/// Check that `path` is not empty and that [`bind_owner_only`] can bind a
/// socket for it, by the rule clients use ([`control_socket_staging`]), so
/// boot binds a socket a client can find by its path.
///
/// # Errors
///
/// [`DaemonError::ConfigInvalid`] when it does not.
#[cfg(unix)]
pub(crate) fn check_admin_socket(path: &Path) -> Result<()> {
    if path.as_os_str().is_empty() {
        return Err(DaemonError::ConfigInvalid(
            "[server].admin_socket is empty".to_owned(),
        ));
    }
    control_socket_staging(path).map(drop).map_err(|e| {
        DaemonError::ConfigInvalid(format!("[server].admin_socket {}: {e}", path.display()))
    })
}

/// The prefix of a daemon process `pid` that booted at `booted_at`.
#[cfg(not(windows))]
fn scoped_at(
    configured: &str,
    booted_at: std::time::SystemTime,
    pid: u32,
) -> Result<BootScopedPrefix> {
    ServicePrefix::new(configured)
        .and_then(|prefix| prefix.boot_scoped(booted_at, pid))
        .map_err(|e| DaemonError::ConfigInvalid(format!("[server].service_prefix: {e}")))
}

/// Map a failure to open one of the host-global iceoryx2 services at boot to
/// a daemon error an operator can act on. A service marked for destruction is
/// named and the operator is pointed at the README section that owns the
/// recovery procedure; every other failure keeps the transport's text.
#[cfg(not(windows))]
fn host_global_open_error(what: &str, e: &datamancer::transport::TransportError) -> DaemonError {
    match e {
        datamancer::transport::TransportError::StaleService(name) => {
            DaemonError::Transport(format!(
                "{what}: iceoryx2 service {name} is marked for destruction: a predecessor \
                 is removing it or crashed while doing so; see \"Recovering from a crashed \
                 predecessor\" in the datamancerd README"
            ))
        }
        other => DaemonError::Transport(format!("{what}: {other:?}")),
    }
}

/// Open an `always_on` anchor, or `None` when its provider is disabled.
async fn open_anchor(
    dm: &Datamancer,
    startup: &crate::config::StartupSession,
) -> Result<Option<Session>> {
    let opened = dm
        .session(
            startup.instrument.clone(),
            startup.kind,
            startup.resolve_scope()?,
            crate::config::persistence_options(startup.persistence),
        )
        .await;
    match opened {
        Ok(session) => Ok(Some(session)),
        Err(datamancer::Error::ProviderDisabled { provider }) => {
            tracing::warn!(
                %provider,
                symbol = %startup.instrument.symbol(),
                kind = ?startup.kind,
                "skipping always_on startup session: its provider is disabled at start; only a start with it enabled opens it"
            );
            Ok(None)
        }
        Err(error @ datamancer::Error::BackfillFromNotInPast { .. }) => Err(
            DaemonError::ConfigInvalid(format!("startup_session {}: {error}", startup.instrument)),
        ),
        Err(error) => Err(error.into()),
    }
}

impl Server {
    /// Build the daemon from a validated [`Config`]: assemble the
    /// [`Datamancer`], create the one process-wide iceoryx2 node, and open the
    /// `[[startup_session]]` anchors.
    ///
    /// # Errors
    ///
    /// Propagates config/library/transport errors.
    pub async fn bootstrap(
        config: Config,
        config_path: std::path::PathBuf,
        mode: ModeSource,
    ) -> Result<Self> {
        let admin_socket = config.server.admin_socket.clone();
        #[cfg(not(windows))]
        let service_prefix = effective_service_prefix(&config.server.service_prefix)?;
        let max_clients = config.max_clients();
        let max_queries = config.iceoryx2.max_queries;
        let query_persistence = crate::config::resolve_query_persistence(&config);
        // Resolved on every platform (so a config mistake surfaces even where
        // queries don't run yet), but only stored on unix/macOS: `open-query`
        // rides the iceoryx2 data plane, which has no Windows node.
        tracing::debug!(
            max_queries,
            ?query_persistence,
            "resolved historical-query cap and persistence policy"
        );
        let shutdown_timeout = Duration::from_secs(config.server.shutdown_timeout_secs);
        let diag_interval = Duration::from_millis(config.diagnostics.publish_interval_ms);
        let startup_sessions = config.startup_session.clone();

        #[cfg(feature = "web-ui")]
        let web = config.web_ui.clone();
        #[cfg(feature = "ws")]
        let ws = config.ws.clone();
        // Read while `config` is still owned here — `build_runtime` below
        // consumes it by value. `bool` is `Copy`; Windows-only (integrity gate).
        #[cfg(windows)]
        let allow_any_integrity = config.server.allow_any_integrity;
        tracing::debug!(
            live_state_ms = config.diagnostics.publish_interval_ms,
            cache_catalog_ms = config.diagnostics.cache_catalog_interval_ms,
            "diagnostics cadence (cache-catalog split deferred; single cadence in use)"
        );

        // Open the credential store (a hosted daemon opens none) and seed watch
        // channels for every compiled-in provider (so set-credentials works
        // before a provider is enabled).
        let configured = config.keyed_providers();
        let (hub, sourced) = CredentialHub::bootstrap(
            matches!(mode, ModeSource::Launcher),
            datamancer_credentials::CredentialStore::open_default,
            &configured,
        )?;
        let hub_backend = hub.backend_name();

        let (config_hub, seeds) =
            crate::config_hub::ConfigHub::bootstrap(config.clone(), config_path, mode, sourced);

        let built = config.build_runtime(seeds).await?;
        let dm = built.datamancer;
        let tap_log = built.tap_log;

        #[cfg(not(windows))]
        let node = create_node()?;

        // `always_on=true` anchors are held for the process lifetime regardless
        // of client presence. `always_on=false` startup sessions are
        // refcount-driven warmth: with the shared authoritative registry they
        // are created on first client subscribe, so there is nothing to hold at
        // boot (a held-but-clientless session would defeat the refcount model).
        let mut anchors = Vec::new();
        for s in &startup_sessions {
            if !s.always_on {
                tracing::debug!(
                    symbol = %s.instrument.symbol(),
                    "startup_session is refcount-driven (always_on=false); deferring to first client"
                );
                continue;
            }
            if let Some(session) = open_anchor(&dm, s).await? {
                tracing::info!(symbol = %s.instrument.symbol(), "anchored always_on startup session");
                anchors.push(session);
            }
        }

        Ok(Self {
            dm,
            #[cfg(not(windows))]
            node,
            tap_log,
            anchors,
            sessions: HashMap::new(),
            names: HashMap::new(),
            next_session_id: 0,
            closing: Vec::new(),
            snapshot_waiters: SnapshotWaiters::default(),
            #[cfg(not(windows))]
            queries: HashMap::new(),
            #[cfg(not(windows))]
            cancelled: HashMap::new(),
            #[cfg(not(windows))]
            max_queries,
            #[cfg(not(windows))]
            query_persistence,
            #[cfg(not(windows))]
            next_client_id: 0,
            #[cfg(not(windows))]
            service_prefix,
            max_clients,
            admin_socket,
            shutdown_timeout,
            diag_interval,
            #[cfg(feature = "web-ui")]
            web,
            #[cfg(feature = "ws")]
            ws,
            hub,
            stamp: Stamp::new(hub_backend, config_hub.switch()),
            config_hub,
            #[cfg(windows)]
            allow_any_integrity,
            draining: false,
        })
    }

    /// Windows only: warn at boot when no WS data plane is serving (built
    /// without `ws`, or `[ws].enabled=false`) — the daemon then has no data
    /// plane at all (iceoryx2 is unavailable on Windows), only the admin
    /// control plane. A warning, not an error: the control-transport CI build
    /// is intentionally ws-less.
    #[cfg(windows)]
    // Without `ws` there is no `self.ws` to read, so `self` is genuinely unused
    // in that build — the answer is unconditionally "no data plane".
    #[cfg_attr(not(feature = "ws"), allow(clippy::unused_self))]
    fn warn_if_no_data_plane(&self) {
        #[cfg(feature = "ws")]
        let ws_serving = self.ws.as_ref().is_some_and(|w| w.enabled);
        #[cfg(not(feature = "ws"))]
        let ws_serving = false;
        if !ws_serving {
            tracing::warn!(
                "no data plane on Windows (built without `ws` or `[ws]` disabled); \
                 only the admin control plane is served"
            );
        }
    }

    /// Run the daemon until a shutdown signal, then drain gracefully.
    ///
    /// `shutdown_timeout_secs` bounds the whole exit, counted from the signal.
    /// Returns the instant it runs out, which also bounds the runtime's own
    /// shutdown.
    ///
    /// # Errors
    ///
    /// Propagates a failure to start: the control socket, the diagnostics
    /// publisher, the web UI or the WS surface cannot bind or open.
    #[allow(
        clippy::too_many_lines,
        reason = "one sequential boot-then-select-loop-then-drain shutdown ordering; \
                  splitting the drain steps across functions would scatter load-bearing order"
    )]
    pub async fn run(mut self) -> Result<std::time::Instant> {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<ServerCommand>(256);
        let accept = self.spawn_control(cmd_tx.clone())?;

        // The iceoryx2 diagnostics plane (unix/macOS). On Windows there is no
        // node, and diagnostics are pulled via the WS `snapshot` op.
        #[cfg(not(windows))]
        let diagnostics = {
            let publisher = Iceoryx2DiagnosticsPublisher::new(&self.node)
                .map_err(|e| host_global_open_error("diagnostics publisher", &e))?;
            spawn_diagnostics(self.dm.clone(), publisher, self.diag_interval)
        };
        // The tick for the sessions watching health.
        let health_ticker = tokio::spawn(health_ticks(cmd_tx.clone(), self.diag_interval));

        // Windows has no iceoryx2 data plane; warn if there is also no WS data
        // plane serving (admin-only). Not a hard error — the control-transport
        // CI build is intentionally ws-less.
        #[cfg(windows)]
        self.warn_if_no_data_plane();

        #[cfg(feature = "web-ui")]
        let mut web_handles = self.start_web().await?;

        #[cfg(feature = "ws")]
        let ws = self.start_ws(cmd_tx.clone()).await?;

        #[cfg(unix)]
        tracing::info!(socket = %self.admin_socket.display(), "datamancerd listening");
        #[cfg(windows)]
        tracing::info!(pipe = %self.admin_socket.display(), "datamancerd listening");

        // Platform terminate signal, selected on alongside Ctrl-C. Unix:
        // SIGTERM. Windows: console CTRL_SHUTDOWN. Both expose `recv()`.
        #[cfg(unix)]
        let mut terminate = unix_terminate()?;
        #[cfg(windows)]
        let mut terminate = tokio::signal::windows::ctrl_shutdown()?;
        let shutdown = loop {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {
                    tracing::info!("SIGINT received; shutting down");
                    break None;
                }
                _ = terminate.recv() => {
                    #[cfg(unix)]
                    tracing::info!("SIGTERM received; shutting down");
                    #[cfg(windows)]
                    tracing::info!("CTRL_SHUTDOWN received; shutting down");
                    break None;
                }
                maybe = cmd_rx.recv() => {
                    match maybe {
                        Some(cmd) => {
                            if let std::ops::ControlFlow::Break(shutdown) =
                                self.handle(cmd, &cmd_tx).await
                            {
                                break Some(shutdown);
                            }
                        }
                        None => break None,
                    }
                }
            }
        };

        let (shutdown_reply_written, asker) = shutdown.unzip();

        self.draining = true;
        // Nothing reads the actor's queue until the drain, so a tick would
        // only take a place from a request.
        health_ticker.abort();
        self.tell_sessions_closing();
        let deadlines =
            ExitDeadlines::after_shutdown_reply(self.shutdown_timeout, shutdown_reply_written)
                .await;
        let exit_deadline = deadlines.exit;

        // Drain the embedded web server first: stop serving introspection HTTP
        // before tearing down the data plane it reports on.
        #[cfg(feature = "web-ui")]
        if let Some(handles) = web_handles.take() {
            handles.shutdown(deadlines.steps).await;
        }

        // Abort in-flight queries up front; this also unblocks `cmd_rx` closing below.
        self.abort_all_queries();

        let recorder = DrainRecorder::default();
        let mut clients: Vec<Box<dyn DrainClient>> = self
            .sessions
            .drain()
            .map(|(_, entry)| Box::new(entry) as Box<dyn DrainClient>)
            .collect();
        self.names.clear();
        for closing in self.closing.drain(..) {
            if let Some(entry) = closing.reclaim().await {
                clients.push(Box::new(entry));
            }
        }
        // Half of what is left for the client closes, so the tap-log and
        // sink flushes keep the other half.
        let close_limit = exit_deadline.saturating_duration_since(tokio::time::Instant::now()) / 2;
        #[cfg(feature = "ws")]
        let ws_accepting = ws.as_ref().map(|ws| ws.stop.accepting.clone());
        let drain_fut = drain(
            &recorder,
            move || {
                accept.abort();
                #[cfg(feature = "ws")]
                if let Some(ws_accepting) = ws_accepting {
                    ws_accepting.cancel();
                }
            },
            // No diagnostics ticker on Windows (no iceoryx2 planes) — no-op slot.
            #[cfg(not(windows))]
            move || diagnostics.abort(),
            #[cfg(windows)]
            || {},
            clients,
            close_limit,
            std::mem::take(&mut self.anchors),
            self.tap_log.clone(),
        );
        // The connection that asked for the shutdown closes after every
        // session's stream has ended.
        let drain_fut = async move {
            drain_fut.await;
            drop(asker);
        };

        // Drop the supervisor's own `cmd_tx` clone so `cmd_rx` closes once the
        // accept loop and connection tasks release theirs.
        drop(cmd_tx);

        if !drain_servicing_late_requests(drain_fut, &mut cmd_rx, exit_deadline).await {
            tracing::error!("shutdown drain exceeded timeout; forcing exit");
        }
        tracing::debug!(phases = ?recorder.entries(), "drain phases");
        // Behind the drain, which ends each session and so its connection.
        #[cfg(feature = "ws")]
        if let Some(ws) = ws {
            ws.shutdown(exit_deadline).await;
        }
        // Unix: unlink the socket file. Windows named pipes are not filesystem
        // objects — the instances close when their handles drop (accept abort +
        // task exit), so there is nothing to unlink.
        #[cfg(unix)]
        let _ = std::fs::remove_file(&self.admin_socket);
        tracing::info!("datamancerd shutdown complete");
        Ok(exit_deadline.into_std())
    }

    /// Start the embedded web UI if it is configured and enabled: warm both
    /// snapshot swaps, spawn the two refresh tasks, install the optional metrics
    /// recorder, and spawn the loopback `serve` task. Returns `None` when the UI
    /// is disabled.
    ///
    /// # Errors
    ///
    /// Propagates a snapshot-warm failure or a bad bind address.
    #[cfg(feature = "web-ui")]
    async fn start_web(&self) -> Result<Option<WebHandles>> {
        let Some(web) = self.web.as_ref().filter(|w| w.enabled) else {
            return Ok(None);
        };

        let addr = web.address()?;

        // Bind synchronously here (loopback enforced inside `bind`), so a bind
        // failure surfaces to the caller instead of being swallowed in the
        // detached serve task.
        let listener = crate::web::bind(addr).await?;

        #[cfg(feature = "metrics")]
        if let Err(e) = crate::web::metrics::install() {
            tracing::warn!(error = %e, "metrics recorder install failed; /metrics will 503");
        }

        // Warm both swaps before serving so a handler never serves an empty
        // snapshot.
        let mut refreshers =
            crate::web::refresh::Refreshers::warm(&self.dm, self.stamp.clone()).await?;
        refreshers.spawn(
            self.dm.clone(),
            web.live_state_cadence_ms,
            web.cache_catalog_cadence_ms,
        );

        let state = crate::web::AppState {
            snapshots: refreshers.state.clone(),
            config: self.config_hub.clone(),
        };
        let assets_dir = web.assets_dir.clone();
        let (shutdown, shutdown_rx) = oneshot::channel::<()>();
        let serve = tokio::spawn(async move {
            crate::web::serve(state, listener, assets_dir, async move {
                let _ = shutdown_rx.await;
            })
            .await
        });

        Ok(Some(WebHandles {
            serve,
            shutdown,
            refreshers,
        }))
    }

    /// Start the WS client surface if it is configured and enabled, its
    /// connections putting their commands on `cmd_tx`. Returns `None` when it is
    /// disabled.
    ///
    /// # Errors
    ///
    /// Propagates the WS listener's bind error.
    #[cfg(feature = "ws")]
    async fn start_ws(&self, cmd_tx: mpsc::Sender<ServerCommand>) -> Result<Option<WsHandles>> {
        let Some(cfg) = self.ws.as_ref().filter(|w| w.enabled).cloned() else {
            return Ok(None);
        };
        // Bound before the task spawns, as the web UI's is, so a port already
        // taken refuses boot.
        let listener = crate::ws::bind(&cfg).await?;
        let stop = crate::ws::Stop::default();
        let serve = tokio::spawn(crate::ws::serve(
            listener,
            cfg,
            stop.clone(),
            cmd_tx,
            self.backends(),
        ));
        Ok(Some(WsHandles { serve, stop }))
    }

    /// Spawn the control-surface accept task. Unix: bind the UDS control socket
    /// and accept connections (the peer-cred gate admits exactly the daemon's
    /// own uid). Returns a `JoinHandle<()>`, as the Windows named-pipe twin
    /// does, so the drain's `accept.abort()` is shared.
    ///
    /// # Errors
    ///
    /// Propagates the control-socket bind error (Unix).
    #[cfg(unix)]
    fn spawn_control(&self, cmd_tx: mpsc::Sender<ServerCommand>) -> Result<JoinHandle<()>> {
        let listener = self.bind_socket()?;
        // The daemon's own effective uid: the privileged-op peer-cred gate
        // (credential ops, config mutation, shutdown) admits exactly this uid.
        let own_euid = rustix::process::geteuid().as_raw();
        Ok(tokio::spawn(accept_loop(
            listener,
            cmd_tx,
            self.backends(),
            own_euid,
        )))
    }

    /// Windows: bind the owner-only-DACL named pipe and spawn its accept loop.
    ///
    /// Fail-closed (review B2/S5): resolving the daemon's token SID, building
    /// the owner-only security descriptor, and minting the first pipe instance
    /// (with `FILE_FLAG_FIRST_PIPE_INSTANCE`, which fails if the control name
    /// was squatted) all happen here — any failure aborts startup rather than
    /// serving an unsecured control surface. See [`crate::win_control`].
    #[cfg(windows)]
    fn spawn_control(&self, cmd_tx: mpsc::Sender<ServerCommand>) -> Result<JoinHandle<()>> {
        let rid = datamancer_winsec::current_process_integrity()?;
        if !datamancer_winsec::integrity_ok(rid, self.allow_any_integrity) {
            return Err(DaemonError::from(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!(
                    "datamancerd is running at {} integrity; the control pipe \
                     requires Medium integrity so same-user clients can connect. \
                     Re-launch the daemon at Medium integrity (neither elevated \
                     nor below-Medium sandboxed), or set \
                     [server].allow_any_integrity = true to override.",
                    datamancer_winsec::classify(rid).describe()
                ),
            )));
        }
        let pipe_name = self.admin_socket.to_str().ok_or_else(|| {
            DaemonError::from(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "control pipe name is not valid Unicode: {}",
                    self.admin_socket.display()
                ),
            ))
        })?;
        // A non-pipe name here is almost always the Unix-shaped default that
        // `default_admin_socket` yields when USERNAME is unset (review #1);
        // surface it clearly instead of letting CreateNamedPipeW fail opaquely
        // on a `/run/...`-style path.
        if !(pipe_name.starts_with(r"\\.\pipe\") || pipe_name.starts_with(r"\\?\pipe\")) {
            return Err(DaemonError::from(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "control pipe name must be a Windows named pipe \
                     (\\\\.\\pipe\\...), got {pipe_name:?}; set \
                     [server].admin_socket, or ensure USERNAME is set so the \
                     default (\\\\.\\pipe\\datamancer\\<user>\\control) resolves",
                ),
            )));
        }
        let pipe = crate::win_control::ControlPipe::bind(pipe_name)?;
        let first = pipe.create_instance(true)?;
        Ok(tokio::spawn(win_accept_loop(
            pipe,
            first,
            self.allow_any_integrity,
            cmd_tx,
            self.backends(),
        )))
    }

    fn backends(&self) -> Backends {
        Backends {
            dm: self.dm.clone(),
            hub: Arc::clone(&self.hub),
            config_hub: Arc::clone(&self.config_hub),
        }
    }

    #[cfg(unix)]
    fn bind_socket(&self) -> Result<UnixListener> {
        if let Some(parent) = self.admin_socket.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)?;
        }
        self.clear_stale_socket()?;
        bind_owner_only(&self.admin_socket).map_err(|e| {
            DaemonError::from(std::io::Error::new(
                e.kind(),
                format!(
                    "binding control socket {}: {e}",
                    self.admin_socket.display()
                ),
            ))
        })
    }

    /// Remove a *stale* admin socket left by an unclean prior exit.
    ///
    /// The global single-instance lock (acquired before `run`) rules out another
    /// live `datamancerd`, so a socket at this path with no listener is
    /// necessarily stale and safe to remove. Refuses to delete a path that
    /// exists and is *not* a socket, so a misconfiguration cannot clobber an
    /// arbitrary file. Also refuses to steal a socket with a *live* listener:
    /// the lock excludes another daemon but not an unrelated program, so a live
    /// listener here means `admin_socket` is misconfigured onto a foreign
    /// service rather than left stale.
    #[cfg(unix)]
    fn clear_stale_socket(&self) -> Result<()> {
        use std::os::unix::fs::FileTypeExt;
        let meta = match std::fs::symlink_metadata(&self.admin_socket) {
            Ok(meta) => meta,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        if !meta.file_type().is_socket() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                format!(
                    "admin_socket path {} exists and is not a socket; refusing to remove it",
                    self.admin_socket.display()
                ),
            )
            .into());
        }
        // The lock rules out another datamancerd, but not an unrelated program.
        // A live listener here is therefore a foreign service, not a stale
        // socket — do not steal it.
        if std::os::unix::net::UnixStream::connect(&self.admin_socket).is_ok() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AddrInUse,
                format!(
                    "admin_socket {} is already in use by another process",
                    self.admin_socket.display()
                ),
            )
            .into());
        }
        // A socket with no listener is stale (unclean prior exit); safe to remove.
        std::fs::remove_file(&self.admin_socket)?;
        Ok(())
    }

    /// Tell every open session that the daemon is closing, before its stream
    /// is drained, so a client that sees its connection end knows why. A
    /// session whose connection has no room for the line is not waited for:
    /// it reads the connection's end alone. A health view its writer has yet
    /// to take is taken back, so none follows the line.
    fn tell_sessions_closing(&self) {
        for entry in self.sessions.values() {
            entry.pushes.take_back_health();
            if entry.pushes.push(&Push::closing()) != Pushed::Queued {
                tracing::debug!(
                    client = ?entry.name,
                    "session not told closing: its peer is gone or not reading"
                );
            }
        }
    }

    /// Act on one command, unless it is a request given up on. Breaks on a
    /// shutdown, with its `written` and `asker`.
    async fn handle(
        &mut self,
        cmd: ServerCommand,
        cmd_tx: &mpsc::Sender<ServerCommand>,
    ) -> std::ops::ControlFlow<(AwaitReplyWritten, Hold)> {
        if cmd.is_given_up_on() {
            tracing::debug!("a request given up on is not carried out");
            return std::ops::ControlFlow::Continue(());
        }
        match cmd {
            ServerCommand::Request { request, reply } => {
                self.dispatch(request, reply, cmd_tx).await;
            }
            ServerCommand::Hello {
                client,
                hold,
                pushes,
                plane,
                reply,
            } => {
                let opened = self.hello(client, hold, pushes, plane, cmd_tx).await;
                // With the connection gone, or having given up on this, nobody
                // holds the session and its end would never be asked for.
                if let Err(Ok((session, _))) = reply.send(opened) {
                    self.teardown_session(session);
                }
            }
            ServerCommand::Shutdown {
                reply,
                written,
                asker,
            } => {
                // One whose asker gave up just now, and hears `timed_out`, does
                // not stop the daemon.
                if reply.send(Reply::ok()).is_err() {
                    return std::ops::ControlFlow::Continue(());
                }
                tracing::info!("shutdown requested via control op");
                return std::ops::ControlFlow::Break((written, asker));
            }
            #[cfg(not(windows))]
            ServerCommand::QueryFinished { query, outcome } => self.reap_query(query, &outcome),
            ServerCommand::EndSession(session) => self.teardown_session(session),
            ServerCommand::HealthDue { compared } => {
                self.health_due();
                let _ = compared.send(());
            }
        }
        std::ops::ControlFlow::Continue(())
    }

    /// Answer `request` on `reply`: most at once, a snapshot from a task of its
    /// own, and one that waits on a provider with the command its asker settles
    /// (see [`Answer`]).
    async fn dispatch(
        &mut self,
        request: ActorRequest,
        reply: oneshot::Sender<Answer>,
        cmd_tx: &mpsc::Sender<ServerCommand>,
    ) {
        if self.draining {
            let _ = reply.send(stopping().into());
            return;
        }
        let response = match request {
            ActorRequest::Session { session, op } => {
                return self.session_op(session, op, reply, cmd_tx).await;
            }
            // A snapshot waits on the cache catalog's disk read.
            ActorRequest::Snapshot => return self.snapshot(reply),
            ActorRequest::ListClients => {
                let mut names: Vec<String> = self.names.keys().cloned().collect();
                names.sort_unstable();
                Reply::from_clients(names)
            }
            ActorRequest::Ping => Reply::pong(
                env!("CARGO_PKG_VERSION"),
                self.stamp.credential_backend(),
                self.stamp.switch(),
            ),
            ActorRequest::ListQueries => self.list_queries(),
            ActorRequest::Health => Reply::from_health(self.health_view()),
        };
        let _ = reply.send(response.into());
    }

    /// Answer an op on `session`, on `reply`: at once, or for the ones that
    /// wait on a provider with the command their asker settles.
    async fn session_op(
        &mut self,
        session: SessionId,
        op: SessionOp,
        reply: oneshot::Sender<Answer>,
        cmd_tx: &mpsc::Sender<ServerCommand>,
    ) {
        let response = match op {
            // A subscribe waits on its provider, a cold one's connect
            // included, and the session's other commands for that pair wait
            // behind it, so the actor waits for neither.
            SessionOp::Subscribe { spec } => return self.subscribe(session, &spec, reply),
            SessionOp::Unsubscribe { spec } => return self.unsubscribe(session, spec, reply),
            SessionOp::OpenQuery { spec } => {
                let (answer, written) = self.open_query(spec, session, cmd_tx).await;
                return self.answer_open_query(reply, answer, written);
            }
            SessionOp::CancelQuery { query } => self.cancel_query(query, session),
            SessionOp::Close => {
                self.teardown_session(session);
                Reply::ok()
            }
            SessionOp::WatchHealth => return self.watch_health(session, reply),
        };
        let _ = reply.send(response.into());
    }

    /// The daemon's health view, stamped.
    fn health_view(&self) -> HealthView {
        stamped_health_view(&self.dm.snapshot_live(), &self.stamp)
    }

    /// Answer `session` the health view on `reply`, or its refusal once it is
    /// closing or while the reply to its last `watch-health` has yet to begin
    /// being written. From when the reply is written, the session is given each
    /// change from its view (see [`Watching`]). A refusal, or an asker that has
    /// given up, changes nothing: a watch the session had goes on.
    fn watch_health(&mut self, session: SessionId, reply: oneshot::Sender<Answer>) {
        if let Err(refusal) = self.session_entry(session) {
            let _ = reply.send(Answer::Now(refusal));
            return;
        }
        let view = self.health_view();
        let Some(entry) = self.sessions.get_mut(&session) else {
            return;
        };
        if entry.health.as_ref().is_some_and(Watching::is_unanswered) {
            let refusal = refuse(
                Code::SessionBusy,
                "a watch-health is already being answered on this session",
            );
            let _ = reply.send(refusal.into());
            return;
        }
        let last_given = HealthWatch::given(&view);
        // One the writer has yet to take is older than this answer, and is
        // taken back before the answer can be written.
        let unwritten = entry.pushes.take_back_health();
        let (written, replied) = AwaitReplyWritten::pair();
        let answer = Answer::Awaited {
            reply: Box::new(Reply::from_health(view)),
            written,
        };
        if reply.send(answer).is_ok() {
            entry.health = Some(Watching {
                last_given,
                replied,
            });
        } else if let Some(unwritten) = unwritten {
            let _ = entry.pushes.health(unwritten);
        }
    }

    /// Give each session watching health the daemon's view, if a provider or
    /// the switch [has changed](HealthWatch) from what that session was last
    /// given and its `watch-health` reply is written. Nothing is given once the
    /// daemon is shutting down.
    fn health_due(&mut self) {
        if self.draining || self.sessions.values().all(|entry| entry.health.is_none()) {
            return;
        }
        let view = self.health_view();
        for entry in self.sessions.values_mut() {
            let due = entry.health.as_mut().is_some_and(|w| w.due(&view));
            if due && entry.pushes.health(view.clone()) == Pushed::Gone {
                tracing::debug!(
                    client = ?entry.name,
                    "session not given the health view: its connection has ended"
                );
            }
        }
    }

    /// Create the session of the connection that said `hello`: its sink on the
    /// `plane` it asked for, and the pump of its stream into that sink.
    async fn hello(
        &mut self,
        client: String,
        hold: Hold,
        pushes: PushQueue,
        plane: DataPlane,
        cmd_tx: &mpsc::Sender<ServerCommand>,
    ) -> Refused<Opened> {
        let (sink, service) = match plane {
            DataPlane::Service => {
                let (sink, service) = self.open_data_service(&client)?;
                (sink, Some(service))
            }
            DataPlane::Socket(sink) => {
                self.has_place_for(&client)?;
                (sink, None)
            }
        };

        let client_session = self.dm.client_session();
        let stream = client_session
            .take_events()
            .await
            .map_err(|e| Box::new(reply_from_library_error(&e)))?;
        let (closing, _) = watch::channel(false);
        // Minted before the pump starts: the pump names its session by it.
        let session = SessionId(self.next_session_id);
        self.next_session_id += 1;
        let pump = spawn_pump(
            stream,
            Arc::clone(&sink),
            closing.subscribe(),
            TearDown {
                session,
                cmd_tx: cmd_tx.clone(),
                on_connection: service.is_none(),
            },
        );
        self.insert_session(
            session,
            SessionEntry {
                name: client,
                session: Some(client_session),
                sink,
                pump,
                service: service.clone(),
                closing,
                commands: CommandCount::default(),
                reclaimed: false,
                pushes,
                health: None,
                connection: Some(hold),
            },
        );
        let welcome = Reply::welcome(env!("CARGO_PKG_VERSION"), service);
        Ok((session, welcome))
    }

    /// Refuses `client` a session unless its name is free and there is room
    /// under `max_clients`.
    fn has_place_for(&mut self, client: &str) -> Refused<()> {
        if self.names.contains_key(client) {
            return Err(Box::new(refuse(
                Code::DuplicateClient,
                format!("client {client:?} already has a session"),
            )));
        }
        self.closing.retain(|closing| !closing.task.is_finished());
        client_cap_refusal(self.max_clients, self.sessions.len(), self.closing.len())
            .map_or(Ok(()), |refusal| Err(Box::new(refusal)))
    }

    /// The iceoryx2 data service of a new session of `client`, if it may have
    /// one: the sink that publishes on it, and its name.
    #[cfg(not(windows))]
    fn open_data_service(&mut self, client: &str) -> Refused<(Arc<dyn EventSink>, String)> {
        self.has_place_for(client)?;
        let name = DataServiceName::new(&self.service_prefix, self.next_client_id);
        let sink = Iceoryx2DataSink::new(&self.node, name)
            .map_err(|e| Box::new(refuse(Code::Internal, format!("data sink: {e:?}"))))?;
        self.next_client_id += 1;
        let service = sink.data_service_name().to_string();
        Ok((Arc::new(sink), service))
    }

    /// Windows has no iceoryx2 node, so there is no data service for any
    /// client.
    #[cfg(windows)]
    #[allow(clippy::unused_self)] // symmetric with the unix arm's `&mut self`
    fn open_data_service(&mut self, _client: &str) -> Refused<(Arc<dyn EventSink>, String)> {
        Err(Box::new(refuse(
            Code::UnsupportedOnWindows,
            "hello (the iceoryx2 data plane) is unavailable on Windows; use the WS data surface",
        )))
    }

    /// Open a bounded historical query on `session`: validate the range, open
    /// the query, then allocate its own short-lived iceoryx2 data service and
    /// pump the bounded stream into it. Unix/macOS only — this is the
    /// iceoryx2 data flow, which has no node on Windows.
    ///
    /// # Attach race
    ///
    /// The pump does nothing until the connection's writer reports the reply
    /// written on the [`ReplyWritten`] returned with it, and publishes nothing
    /// until the client has then attached to the named service. A query no
    /// client attaches to within [`QUERY_ATTACH_GRACE`] of the reply being
    /// written is reaped unpublished. One whose reply cannot be written is
    /// reaped as soon as that is known. A query holds its `max_queries` slot
    /// from its opening until it is reaped, the wait for its reply to be
    /// written included. See `Iceoryx2Client::query`'s "Attach race" for the
    /// client-side contract.
    #[cfg(not(windows))]
    async fn open_query(
        &mut self,
        spec: QuerySpec,
        session: SessionId,
        cmd_tx: &mpsc::Sender<ServerCommand>,
    ) -> (Reply, Option<ReplyWritten>) {
        // Only a live session's teardown reaps its queries.
        if !self.sessions.contains_key(&session) {
            return (session_closing(), None);
        }
        // Validate and open the query BEFORE allocating the sink, so every
        // fail-fast path is reachable without an iceoryx2 node.
        if let Some(reply) =
            validate_query_open(spec.from, spec.to, self.queries.len(), self.max_queries)
        {
            return (reply, None);
        }
        let request = QueryRequest::new(spec.instrument, spec.kind, spec.from, spec.to)
            .with_persistence(self.query_persistence);
        // Returning on an error below drops the query, which stops its fetch.
        let query = match self.dm.query(request).await {
            Ok(query) => query,
            Err(e) => return (reply_from_library_error(&e), None),
        };

        let id = self.next_client_id;
        let name = DataServiceName::new(&self.service_prefix, id);
        let sink = match Iceoryx2DataSink::new(&self.node, name) {
            Ok(sink) => sink,
            Err(e) => {
                let refusal = refuse(Code::Internal, format!("query data sink: {e:?}"));
                return (refusal, None);
            }
        };
        let service = sink.data_service_name().to_string();
        let sink = Arc::new(sink);
        let (written, replied) = AwaitReplyWritten::pair();
        let pump = spawn_query_pump(query, sink.clone(), id, replied, cmd_tx.clone());

        self.next_client_id += 1;
        self.queries.insert(
            id,
            QueryEntry {
                session,
                sink,
                pump,
                service: service.clone(),
            },
        );
        (Reply::from_query(id, service), Some(written))
    }

    /// Send `answer`, an `open-query`'s, on `reply`, with the `written` its
    /// pump waits on if it opened a query. With nobody there to learn its id,
    /// that query is dropped, which frees its `max_queries` slot.
    #[cfg(not(windows))]
    fn answer_open_query(
        &mut self,
        reply: oneshot::Sender<Answer>,
        answer: Reply,
        written: Option<ReplyWritten>,
    ) {
        let opened = answer.query();
        let answer = match written {
            Some(written) => Answer::Awaited {
                reply: Box::new(answer),
                written,
            },
            None => answer.into(),
        };
        if reply.send(answer).is_err()
            && let Some(query) = opened
        {
            self.queries.remove(&query);
            tracing::debug!(query, "query dropped: its asker gave up on it");
        }
    }

    /// Windows opens no query, so there is none to drop.
    #[cfg(windows)]
    #[allow(clippy::unused_self)] // symmetric with the unix arm's `&mut self`
    fn answer_open_query(
        &mut self,
        reply: oneshot::Sender<Answer>,
        answer: Reply,
        _written: Option<ReplyWritten>,
    ) {
        let _ = reply.send(answer.into());
    }

    /// Windows: a query needs a data service, and there is no node for one. The
    /// control pipe's `hello` opens no session, so its connection refuses
    /// `open-query` for want of one, and this gives that same refusal.
    #[cfg(windows)]
    #[allow(clippy::unused_async)] // symmetric with the unix arm the dispatcher awaits
    async fn open_query(
        &mut self,
        spec: QuerySpec,
        _session: SessionId,
        _cmd_tx: &mpsc::Sender<ServerCommand>,
    ) -> (Reply, Option<ReplyWritten>) {
        (needs_session(&SessionOp::OpenQuery { spec }), None)
    }

    /// Cancel an in-flight query of `session`, releasing its `max_queries` slot
    /// at once, and its data service as soon as its pump has stopped, whether
    /// or not a subscriber is reading. The session is told the query's end when
    /// the pump reports it, which is never before the query's `open-query`
    /// reply is written: `Ok`, or the refusal if the pump had already ended on
    /// a failed fetch. Another session's query is unknown to this one.
    #[cfg(not(windows))]
    fn cancel_query(&mut self, query: QueryId, session: SessionId) -> Reply {
        let owned = self
            .queries
            .get(&query)
            .is_some_and(|entry| entry.session == session);
        if owned && let Some(QueryEntry { pump, .. }) = self.queries.remove(&query) {
            pump.cancel();
            self.cancelled.insert(
                query,
                CancelledQuery {
                    session,
                    _pump: pump,
                },
            );
            tracing::debug!(query, "query cancelled");
            Reply::ok()
        } else {
            // The query the cancel wants gone is gone.
            Reply::refused(Refusal::new(
                Code::UnknownQuery,
                Verdict::AlreadySo,
                format!("no in-flight query {query} (already finished or cancelled)"),
            ))
        }
    }

    /// Reap `query`, in flight or cancelled, whose pump reported `outcome`, and
    /// tell its session. The one place a session is told of a query's end.
    #[cfg(not(windows))]
    fn reap_query(&mut self, query: QueryId, outcome: &QueryOutcome) {
        let session = if let Some(entry) = self.queries.remove(&query) {
            tracing::debug!(query, service = %entry.service, ?outcome, "query finished");
            entry.session
        } else if let Some(cancelled) = self.cancelled.remove(&query) {
            tracing::debug!(query, ?outcome, "cancelled query finished");
            cancelled.session
        } else {
            return;
        };
        if let Some(told) = outcome.told() {
            self.tell_query_end(session, query, told);
        }
    }

    /// Tell `session`, if it is live, that `query`'s fetch ended. A session
    /// whose connection has no room for the line is not waited for.
    #[cfg(not(windows))]
    fn tell_query_end(
        &self,
        session: SessionId,
        query: QueryId,
        outcome: std::result::Result<(), Refusal>,
    ) {
        let Some(entry) = self.sessions.get(&session) else {
            return;
        };
        match entry.pushes.push(&Push::query_end(query, outcome)) {
            Pushed::Queued => {}
            Pushed::Full => tracing::warn!(
                client = ?entry.name,
                query,
                "session not told its query ended: the push was not queued"
            ),
            // A client that hangs up as its query ends.
            Pushed::Gone => tracing::debug!(
                client = ?entry.name,
                query,
                "session not told its query ended: its connection has ended"
            ),
        }
    }

    /// List in-flight query ids, sorted for a stable reply.
    #[cfg(not(windows))]
    fn list_queries(&self) -> Reply {
        let mut ids: Vec<QueryId> = self.queries.keys().copied().collect();
        ids.sort_unstable();
        Reply::from_queries(ids)
    }

    /// Windows: refused for want of a session, as `open_query` is, before it
    /// reaches this.
    #[cfg(windows)]
    #[allow(clippy::unused_self)] // symmetric with the unix arm's `&mut self`
    fn cancel_query(&mut self, query: QueryId, _session: SessionId) -> Reply {
        needs_session(&SessionOp::CancelQuery { query })
    }

    /// Windows has no iceoryx2 node, so the in-flight query list is always empty.
    #[cfg(windows)]
    #[allow(clippy::unused_self)] // symmetric with the unix arm's `&self`
    fn list_queries(&self) -> Reply {
        Reply::from_queries(Vec::new())
    }

    /// Abort every in-flight query on shutdown. In-flight queries are aborted,
    /// not drained: a bounded fetch has no graceful finish worth waiting on,
    /// and blocking shutdown on a multi-year bar fetch would be unacceptable.
    /// Each pump ends at once, wherever it waits, and drops its sink and its
    /// `cmd_tx` clone; so does a cancelled one yet to report its end.
    #[cfg(not(windows))]
    fn abort_all_queries(&mut self) {
        for (id, _) in self.queries.drain() {
            tracing::debug!(query = id, "aborted in-flight query for shutdown");
        }
        self.cancelled.clear();
    }

    /// Windows has no iceoryx2 node, so there is nothing to abort.
    #[cfg(windows)]
    #[allow(clippy::unused_self)] // symmetric with the unix arm's `&mut self`
    fn abort_all_queries(&mut self) {}

    /// Take a snapshot from a task that replies once the cache catalog is
    /// read, so a slow disk stalls no other request. A snapshot asked for
    /// while one is reading gets that read's answer. The drain does not wait
    /// on the task; the runtime's shutdown, bounded by the exit deadline,
    /// stops one still reading.
    fn snapshot(&self, reply: oneshot::Sender<Answer>) {
        let Some(read) = self.snapshot_waiters.join(reply) else {
            return;
        };
        let dm = self.dm.clone();
        tokio::spawn(async move {
            let answer = match dm.snapshot().await {
                Ok(snapshot) => Reply::from_snapshot(snapshot),
                Err(e) => reply_from_library_error(&e),
            };
            read.answer(&answer);
        });
    }

    /// Queue a subscribe on `session`, and hand it to its asker to settle (see
    /// [`InFlight::reply_by`]). Queueing here, on the actor, is what applies a
    /// session's commands for a pair in the order its connection sent them.
    /// None is refused `session_busy`: a connection has at most
    /// [`CONNECTION_WINDOW`] requests in flight, fewer than the commands a
    /// session has room for. A subscribe given up on leaves its place. An
    /// unsubscribe given up on keeps its place until the open ahead of it ends,
    /// but that open came from an earlier line, whose time is up no later. So
    /// neither collects.
    fn subscribe(
        &self,
        session: SessionId,
        spec: &SubscriptionSpec,
        reply: oneshot::Sender<Answer>,
    ) {
        let queued = self.session_entry(session).and_then(|(entry, client)| {
            let command = entry.queue_subscribe(client, spec)?;
            Ok((entry, client, command))
        });
        match queued {
            Ok((entry, client, command)) => {
                entry.hand_over_subscribe(client, spec, command, reply);
            }
            Err(refusal) => {
                let _ = reply.send(Answer::Now(refusal));
            }
        }
    }

    /// Queue an unsubscribe on `session`, and hand it to its asker to settle
    /// (see [`InFlight::reply_by`]). The session handles one for a pair being
    /// opened after that open. It takes effect whether or not its asker still
    /// waits.
    fn unsubscribe(
        &self,
        session: SessionId,
        spec: UnsubscribeSpec,
        reply: oneshot::Sender<Answer>,
    ) {
        let queued = self
            .session_entry(session)
            .and_then(|(entry, client)| entry.queue_unsubscribe(client, spec));
        let _ = reply.send(match queued {
            Ok(command) => Answer::Unsubscribe(command),
            Err(refusal) => Answer::Now(refusal),
        });
    }

    /// `session`'s entry and client session, or `session_closed` once it is
    /// torn down.
    fn session_entry(&self, session: SessionId) -> Refused<(&SessionEntry, &ClientSession)> {
        let entry = self
            .sessions
            .get(&session)
            .ok_or_else(|| Box::new(session_closing()))?;
        Ok((entry, entry.open_session()?))
    }

    /// Put `entry` in as the live `session`, under a name no live session has.
    fn insert_session(&mut self, session: SessionId, entry: SessionEntry) {
        let taken = self.names.insert(entry.name.clone(), session);
        debug_assert!(taken.is_none(), "{:?} has a live session", entry.name);
        self.sessions.insert(session, entry);
    }

    /// End `session`, if it is still live: cancel its queries, then flush and
    /// close it on a task of its own, which counts toward `max_clients` until
    /// it ends and then lets the session's connection close. A subscribe or
    /// unsubscribe in flight answers `session_closed`. The close cancels the
    /// opens in flight and does not wait for their providers: a subscription
    /// a provider still returns for one is released then.
    fn teardown_session(&mut self, session: SessionId) {
        let Some(entry) = self.sessions.remove(&session) else {
            return;
        };
        self.names.remove(&entry.name);
        let service = entry.service.as_deref().map(tracing::field::display);
        tracing::info!(client = ?entry.name, service, "tearing down session");
        entry.closing.send_replace(true);
        // So that none follows the reply to a `close`.
        entry.pushes.take_back_health();
        #[cfg(not(windows))]
        {
            self.queries.retain(|_, query| query.session != session);
            self.cancelled.retain(|_, query| query.session != session);
        }
        self.closing.push(ClosingClient::start(entry));
    }
}

/// A subscribe that waits its longest for its pair's turn is still answered.
const _: () = assert!(ANSWER_WITHIN.as_secs() > datamancer::LIVE_TURN_LIMIT.as_secs());

/// The refusal of a `hello` at the `max` client cap, with `open`
/// sessions live and `closing` more still holding their slots.
fn client_cap_refusal(max: usize, open: usize, closing: usize) -> Option<Reply> {
    if open + closing < max {
        return None;
    }
    let message = match closing {
        0 => format!("service cap {max} exceeded"),
        1 => format!(
            "service cap {max} exceeded: 1 closed client still holds its slot until its close ends"
        ),
        closing => format!(
            "service cap {max} exceeded: {closing} closed clients still hold their slots until their closes end"
        ),
    };
    Some(refuse(Code::ServiceCapExceeded, message))
}

/// The snapshots waiting on one cache catalog read: `None` while no read is
/// in flight.
type Waiting = Arc<std::sync::Mutex<Option<Vec<oneshot::Sender<Answer>>>>>;

/// Where a snapshot joins the cache catalog read in flight, or starts one.
#[derive(Default)]
struct SnapshotWaiters(Waiting);

impl SnapshotWaiters {
    /// Wait on the read in flight, or, with none, start the wait a new read
    /// answers and return that read. The waits given up on are let go, so a
    /// read that never ends does not collect them.
    fn join(&self, reply: oneshot::Sender<Answer>) -> Option<SnapshotRead> {
        let mut waiting = self.0.lock().expect("snapshot waiters mutex poisoned");
        if let Some(waiters) = waiting.as_mut() {
            waiters.retain(|waiter| !waiter.is_closed());
            waiters.push(reply);
            None
        } else {
            *waiting = Some(vec![reply]);
            Some(SnapshotRead(Some(Arc::clone(&self.0))))
        }
    }
}

/// The one cache catalog read its [`SnapshotWaiters`] wait on, and the only
/// way to end that wait. Dropped without an [`answer`](Self::answer), as by
/// a panicking task, it answers them `internal`.
struct SnapshotRead(Option<Waiting>);

impl SnapshotRead {
    fn answer(mut self, answer: &Reply) {
        self.finish(answer);
    }

    /// Answer every waiter and end the wait, so the next snapshot starts a
    /// fresh read.
    fn finish(&mut self, answer: &Reply) {
        let Some(waiting) = self.0.take() else {
            return;
        };
        let waiters = waiting
            .lock()
            .expect("snapshot waiters mutex poisoned")
            .take()
            .unwrap_or_default();
        for waiter in waiters {
            let _ = waiter.send(answer.clone().into());
        }
    }
}

impl Drop for SnapshotRead {
    fn drop(&mut self) {
        self.finish(&refuse(
            Code::Internal,
            "the snapshot read ended without an answer",
        ));
    }
}

/// The reply to a request on a session that is torn down.
fn session_closing() -> Reply {
    refuse(Code::SessionClosed, "client session is closing")
}

/// The refusal of a request that had no answer within [`ANSWER_WITHIN`].
fn timed_out() -> Reply {
    refuse(
        Code::TimedOut,
        "no answer within the time the daemon allows",
    )
}

/// The refusal of a request that comes once the daemon is stopping.
fn stopping() -> Reply {
    refuse(Code::ShuttingDown, "daemon is shutting down")
}

/// Validate an `open-query` request *before* any query or sink is
/// allocated: the range must not be inverted, and the concurrent-query cap
/// must not already be met. `Some(reply)` means reject with that reply;
/// `None` means the caller may proceed. Callers must run this before
/// `Datamancer::query` and before `Iceoryx2DataSink::new` — that ordering is
/// what makes both fail-fast paths reachable without a live iceoryx2 node.
/// Unix/macOS only — its sole non-test caller is the unix `open_query`.
#[cfg(not(windows))]
fn validate_query_open(
    from: Timestamp,
    to: Timestamp,
    in_flight: usize,
    max: usize,
) -> Option<Reply> {
    if from > to {
        return Some(refuse(
            Code::BadRequest,
            format!("inverted query range: from={from:?} > to={to:?}"),
        ));
    }
    if in_flight >= max {
        return Some(refuse(
            Code::ServiceCapExceeded,
            format!("query cap {max} exceeded"),
        ));
    }
    None
}

/// Reject a control request that carries unknown JSON keys at its top level.
/// `serde`'s `deny_unknown_fields` cannot cover `Request` (it is an
/// internally-tagged enum, which disables the attribute), so compare the
/// input object's keys, `id` among them, against the keys the parsed frame
/// round-trips to.
/// Any input key absent from the canonical form was silently ignored and is
/// reported as an error. A request that flattens a spec needs no comparison:
/// the spec refuses every key left over while decoding
/// ([`datamancer_client::spec::NoOtherKeys`]).
fn reject_unknown_keys(line: &str, frame: &RequestFrame) -> std::result::Result<(), String> {
    if matches!(
        frame.request,
        Request::Subscribe { .. } | Request::Unsubscribe { .. } | Request::OpenQuery { .. }
    ) {
        return Ok(());
    }
    reject_keys_not_round_tripped(line, frame)
}

/// The first key of the JSON object `line` that `parsed` (what `line`
/// decoded to) does not write back, as an error; or a key `line` gives twice
/// in one object, at any depth.
///
/// `line` can hold a secret, so no value of it is kept, and `parsed` is
/// written into memory that is cleared.
fn reject_keys_not_round_tripped(
    line: &str,
    parsed: &impl serde::Serialize,
) -> std::result::Result<(), String> {
    use serde::de::IgnoredAny;

    let Some(input) = crate::config::unique_keys(line)? else {
        return Ok(());
    };
    let canonical = control_line(parsed).map_err(|e| format!("invalid request: {e}"))?;
    #[expect(
        clippy::zero_sized_map_values,
        reason = "serde reads an object into a map, not into a set of its keys"
    )]
    let canonical = serde_json::from_slice::<HashMap<String, IgnoredAny>>(&canonical);
    // What was just encoded reads back, unless it is no object.
    if let Ok(canonical) = canonical
        && let Some(key) = input.iter().find(|key| !canonical.contains_key(*key))
    {
        return Err(format!("unknown field `{key}`"));
    }
    Ok(())
}

/// Pump a session's multiplexed stream into its sink, in arrival
/// order (`(instrument, kind, seq)`; no cross-pair order is created). A single
/// sequential pump preserves the stream's existing order.
///
/// An event the sink refuses, as the iceoryx2 sink does while no consumer is
/// attached, is held and published again, after a wait that starts at
/// [`REPUBLISH_FIRST_WAIT`] and doubles up to [`REPUBLISH_MAX_WAIT`], until
/// the sink takes it or the client is `closing`. Meanwhile the pump reads
/// nothing more, so the client session holds what follows and tells its own
/// loss there, as a `Gap` per subscription. A publish that fails, rather than
/// is refused, is a broken transport: the pump logs it, asks the actor through
/// `tear_down` to tear its client down, and stops. So does a stream that ends
/// with its client not `closing`: the client session is gone, and nothing more
/// can come of it.
fn spawn_pump<S>(
    stream: S,
    sink: Arc<dyn EventSink>,
    closing: watch::Receiver<bool>,
    tear_down: TearDown,
) -> JoinHandle<()>
where
    S: futures::Stream<Item = datamancer::MarketEvent> + Send + Unpin + 'static,
{
    tokio::spawn(pump(stream, sink, closing, tear_down))
}

/// First wait before a client's pump publishes a refused event again.
const REPUBLISH_FIRST_WAIT: Duration = Duration::from_millis(5);

/// Longest wait between two publishes of a refused event.
const REPUBLISH_MAX_WAIT: Duration = Duration::from_millis(100);

/// How [`publish_held`] left one event.
enum Held {
    /// The sink took it.
    Delivered,
    /// The client was closing while the sink refused it.
    Closing,
    /// The publish failed: the transport is broken.
    Failed(SinkFailure),
}

/// Publish `ev`, holding a refused event and publishing it again after a wait
/// that starts at [`REPUBLISH_FIRST_WAIT`] and doubles up to
/// [`REPUBLISH_MAX_WAIT`], until the sink takes it, the publish fails or the
/// client is `closing`.
async fn publish_held(
    sink: &dyn EventSink,
    mut ev: datamancer::MarketEvent,
    closing: &mut watch::Receiver<bool>,
) -> Held {
    let mut wait = REPUBLISH_FIRST_WAIT;
    loop {
        match sink.publish(ev).await {
            datamancer::traits::PublishOutcome::Delivered => return Held::Delivered,
            datamancer::traits::PublishOutcome::Rejected(refused) => {
                if wait == REPUBLISH_FIRST_WAIT {
                    tracing::debug!("sink refused an event; holding it until it is taken");
                }
                ev = refused;
            }
            datamancer::traits::PublishOutcome::Failed { cause, .. } => return Held::Failed(cause),
        }
        tokio::select! {
            () = tokio::time::sleep(wait) => {}
            // A sender gone counts as closing: its client is gone.
            _ = closing.wait_for(|closing| *closing) => {
                tracing::debug!("client closing with an event refused; stopping pump");
                return Held::Closing;
            }
        }
        wait = (wait * 2).min(REPUBLISH_MAX_WAIT);
    }
}

/// The body of [`spawn_pump`]: publish until the stream ends or a publish
/// fails, holding a refused event until the sink takes it, then flush. A
/// client `closing` while an event is refused ends the pump: nobody is left to
/// take it. A sink on the client's connection that closed or stalled is not
/// warned of: that connection's writer has ended or is ending on the same peer,
/// and its end is warned of.
async fn pump<S>(
    mut stream: S,
    sink: Arc<dyn EventSink>,
    mut closing: watch::Receiver<bool>,
    tear_down: TearDown,
) where
    S: futures::Stream<Item = datamancer::MarketEvent> + Send + Unpin + 'static,
{
    loop {
        let Some(ev) = stream.next().await else {
            if !*closing.borrow() {
                tracing::warn!("client's event stream ended without a close; stopping pump");
            }
            tear_down.ask_unless(&closing).await;
            break;
        };
        match publish_held(sink.as_ref(), ev, &mut closing).await {
            Held::Delivered => {}
            Held::Closing => break,
            Held::Failed(cause) => {
                let writer_tells = tear_down.on_connection
                    && matches!(cause, SinkFailure::Closed | SinkFailure::Stalled);
                if writer_tells {
                    tracing::debug!(%cause, "sink failed; stopping pump");
                } else {
                    tracing::warn!(%cause, "sink failed; stopping pump");
                }
                tear_down.ask_unless(&closing).await;
                break;
            }
        }
    }
    if let Err(e) = sink.flush().await {
        tracing::warn!(error = %e, "final sink flush failed");
    }
}

/// Pump a query's bounded stream into its own sink, then tell the actor to reap
/// the entry. Unlike the client pump, this one **must** report its exit: a
/// completed query has to release its data service without the consumer having
/// to call `cancel-query`.
///
/// Nothing happens before `replied` tells that the query's reply is written,
/// and nothing is published before a subscriber then attaches; see
/// `open_query`'s "Attach race".
#[cfg(not(windows))]
fn spawn_query_pump(
    stream: datamancer::Query,
    sink: Arc<Iceoryx2DataSink>,
    query: QueryId,
    replied: AwaitReplyWritten,
    cmd_tx: mpsc::Sender<ServerCommand>,
) -> QueryPump {
    spawn_once_replied(pump_query(stream, sink, query), query, replied, cmd_tx)
}

/// Start `query`'s pump `pumped`: held until its `open-query` reply is written
/// (see [`once_replied`]), its end then reported (see [`spawn_reporting`]). So
/// the actor hears of no end before the reply is out, and what it tells the
/// session of that end comes behind the reply.
#[cfg(not(windows))]
fn spawn_once_replied(
    pumped: impl Future<Output = QueryOutcome> + Send + 'static,
    query: QueryId,
    replied: AwaitReplyWritten,
    cmd_tx: mpsc::Sender<ServerCommand>,
) -> QueryPump {
    let cancel = Arc::new(Notify::new());
    let pumped = once_replied(replied, Arc::clone(&cancel), pumped);
    QueryPump {
        task: spawn_reporting(pumped, query, cmd_tx),
        cancel,
    }
}

/// Run `pumped` once the query's `open-query` reply is written, until it ends
/// or `cancel` is told. A reply that is not written leaves nobody who knows the
/// query's id: nothing is published.
///
/// A cancel drops `pumped`, and all it holds, at once, but this still ends only
/// once the reply is written or given up on. It comes before any end `pumped`
/// has not yet returned: a fetch may have failed by then, and the outcome is
/// [`QueryOutcome::Cancelled`] all the same.
#[cfg(not(windows))]
async fn once_replied(
    replied: AwaitReplyWritten,
    cancel: Arc<Notify>,
    pumped: impl Future<Output = QueryOutcome>,
) -> QueryOutcome {
    let mut replied = std::pin::pin!(replied.reported());
    let written = tokio::select! {
        biased;
        written = &mut replied => written,
        () = cancel.notified() => {
            drop(pumped);
            return if replied.await {
                QueryOutcome::Cancelled
            } else {
                QueryOutcome::Unanswered
            };
        }
    };
    if !written {
        return QueryOutcome::Unanswered;
    }
    tokio::select! {
        biased;
        () = cancel.notified() => QueryOutcome::Cancelled,
        outcome = pumped => outcome,
    }
}

/// Run `pumped` and report how it ended as [`ServerCommand::QueryFinished`], a
/// panic included, so a query cannot keep its `max_queries` slot past its
/// pump. An aborted task reports nothing.
#[cfg(not(windows))]
fn spawn_reporting(
    pumped: impl Future<Output = QueryOutcome> + Send + 'static,
    query: QueryId,
    cmd_tx: mpsc::Sender<ServerCommand>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let outcome = std::panic::AssertUnwindSafe(pumped)
            .catch_unwind()
            .await
            .unwrap_or(QueryOutcome::Panicked);
        match &outcome {
            // A failed query was already warned of, with its error.
            QueryOutcome::Completed | QueryOutcome::FetchFailed(_) | QueryOutcome::Cancelled => {}
            QueryOutcome::Unanswered => {
                tracing::debug!(query, "query ended: its reply was not written");
            }
            QueryOutcome::Expired
            | QueryOutcome::Rejected
            | QueryOutcome::Failed
            | QueryOutcome::Panicked
            | QueryOutcome::Stalled => tracing::warn!(query, ?outcome, "query ended early"),
        }
        let _ = cmd_tx
            .send(ServerCommand::QueryFinished { query, outcome })
            .await;
    })
}

/// Publish a query's stream into `sink` once a subscriber has attached, which
/// it has [`QUERY_ATTACH_GRACE`] to do. Polled first once the query's reply is
/// written (see [`once_replied`]), so the grace counts from then.
#[cfg(not(windows))]
async fn pump_query(
    stream: datamancer::Query,
    sink: Arc<Iceoryx2DataSink>,
    query: QueryId,
) -> QueryOutcome {
    if !sink.wait_for_subscriber(QUERY_ATTACH_GRACE).await {
        return QueryOutcome::Expired;
    }
    publish_query(stream, sink.as_ref(), query).await
}

/// The body of [`pump_query`], once a subscriber has attached: publish until
/// the stream ends, yields an error, or the sink does not take an event, then
/// flush.
///
/// # How the consumer learns the end
///
/// The query's stream carries data alone and ends when its range is
/// delivered, so this pump publishes the terminal `SessionClosing` itself
/// once it has read to `None`. A `SessionClosing` tells the consumer that it
/// holds the whole range. A query that yields an error is sent none: its
/// service closes without one, the error is logged here, and the query's
/// session is told its refusal, which goes with the outcome (see
/// [`QueryOutcome::told`]), unless a cancel comes before this returns. A
/// fetch that ran and failed is also on the provider's history surface; the
/// other errors (a disabled provider, a cache that could not be read, an
/// interrupted query) are not.
#[cfg(not(windows))]
async fn publish_query<S>(mut stream: S, sink: &dyn EventSink, query: QueryId) -> QueryOutcome
where
    S: futures::Stream<Item = datamancer::Result<MarketEvent>> + Send + Unpin,
{
    let outcome = loop {
        let (event, last) = match stream.next().await {
            Some(Ok(event)) => (event, false),
            Some(Err(e)) => {
                let refusal = refusal_from_library_error(&e);
                tracing::warn!(
                    query,
                    code = ?refusal.code,
                    error = %refusal.message,
                    "query failed; ending it without SessionClosing"
                );
                break QueryOutcome::FetchFailed(refusal);
            }
            None => {
                let closing = Control {
                    at: wall_clock_ts(),
                    kind: ControlKind::SessionClosing,
                };
                (MarketEvent::Control(closing), true)
            }
        };
        if let Some(stopped) = publish_query_event(sink, event, query).await {
            break stopped;
        }
        if last {
            break QueryOutcome::Completed;
        }
    };
    drop(stream);
    if let Err(e) = sink.flush().await {
        tracing::warn!(query, error = %e, "final query sink flush failed");
    }
    outcome
}

/// Publish one event of a query, within
/// [`STALL_LIMIT`](datamancer_core::STALL_LIMIT). `Some` is how the query ends
/// when the sink did not take it.
#[cfg(not(windows))]
async fn publish_query_event(
    sink: &dyn EventSink,
    event: MarketEvent,
    query: QueryId,
) -> Option<QueryOutcome> {
    // Bounds a sink that does not keep the publish stall limit.
    match tokio::time::timeout(datamancer_core::STALL_LIMIT, sink.publish(event)).await {
        Ok(PublishOutcome::Delivered) => None,
        Err(_)
        | Ok(PublishOutcome::Failed {
            cause: datamancer::traits::SinkFailure::Stalled,
            ..
        }) => Some(QueryOutcome::Stalled),
        Ok(PublishOutcome::Rejected(_)) => Some(QueryOutcome::Rejected),
        Ok(PublishOutcome::Failed { cause, .. }) => {
            tracing::warn!(query, %cause, "query sink failed; stopping pump");
            Some(QueryOutcome::Failed)
        }
    }
}

/// Bind the control socket at `path`, owner-only (`0600`) from the first
/// instant: it is bound and given its mode inside a private directory beside
/// `path` (see [`control_socket_staging`]), then linked into place, which
/// fails if `path` is taken. The directory `path` sits in is left as it is.
///
/// # Errors
///
/// Any step failing, with nothing left at `path` or beside it: among them a
/// taken `path`, and a private path too long for a socket address, which
/// [`check_admin_socket`] refuses before boot.
#[cfg(unix)]
fn bind_owner_only(path: &Path) -> std::io::Result<UnixListener> {
    use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
    let ControlSocketStaging {
        dir: private,
        socket: staged,
    } = control_socket_staging(path)?;

    clear_stale_bind_dir(&private, &staged)?;
    std::fs::DirBuilder::new().mode(0o700).create(&private)?;
    // The umask masks `mode`, so set it again: one that took the owner's
    // search bit away would leave the directory unenterable.
    let bound = std::fs::set_permissions(&private, std::fs::Permissions::from_mode(0o700))
        .and_then(|()| bind_and_link(&staged, path));
    // The listener is reached through `path`, so neither is needed again.
    let _ = std::fs::remove_file(&staged);
    let _ = std::fs::remove_dir(&private);
    bound
}

/// Bind at `staged`, make the socket `0600`, and link it to `path`.
#[cfg(unix)]
fn bind_and_link(staged: &Path, path: &Path) -> std::io::Result<UnixListener> {
    use std::os::unix::fs::PermissionsExt as _;
    let listener = UnixListener::bind(staged)?;
    std::fs::set_permissions(staged, std::fs::Permissions::from_mode(0o600))?;
    // A link, not a rename: a rename would replace what is at `path`.
    std::fs::hard_link(staged, path)?;
    Ok(listener)
}

/// Remove what an unclean exit left of [`bind_owner_only`]'s private
/// directory: the socket in it, then the directory, only if that emptied it.
///
/// Like [`clear_stale_socket`](Server::clear_stale_socket), this relies
/// on the global single-instance lock (acquired before `run`): no other
/// `datamancerd` can be binding there, so what is left is stale.
#[cfg(unix)]
fn clear_stale_bind_dir(private: &Path, staged: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::FileTypeExt as _;
    match std::fs::symlink_metadata(private) {
        Ok(meta) if meta.is_dir() => {}
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        // Nothing there, or something else, which creating the directory
        // then refuses.
        _ => return Ok(()),
    }
    if std::fs::symlink_metadata(staged).is_ok_and(|meta| meta.file_type().is_socket()) {
        std::fs::remove_file(staged)?;
    }
    std::fs::remove_dir(private)
}

/// What a control connection answers from without the actor.
#[derive(Clone)]
pub(crate) struct Backends {
    dm: Datamancer,
    hub: Arc<CredentialHub>,
    config_hub: Arc<crate::config_hub::ConfigHub>,
}

/// How long a listener waits after a failed accept. One that has no file
/// descriptor to accept with fails again at once.
#[cfg(any(unix, feature = "ws"))]
pub(crate) const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// Accept control connections and spawn a reader per connection.
#[cfg(unix)]
async fn accept_loop(
    listener: UnixListener,
    cmd_tx: mpsc::Sender<ServerCommand>,
    backends: Backends,
    own_euid: u32,
) {
    loop {
        let stream = next_connection(&listener).await;
        tokio::spawn(handle_connection(
            stream,
            cmd_tx.clone(),
            backends.clone(),
            own_euid,
        ));
    }
}

/// The next connection on `listener`. A failed accept is logged and tried
/// again after [`ACCEPT_PAUSE`].
#[cfg(unix)]
async fn next_connection(listener: &UnixListener) -> UnixStream {
    loop {
        match listener.accept().await {
            Ok((stream, _addr)) => return stream,
            Err(e) => {
                tracing::warn!(error = %e, "control accept failed");
                tokio::time::sleep(ACCEPT_PAUSE).await;
            }
        }
    }
}

/// List the instruments of `provider`, or of every provider (see
/// [`Route::Instruments`]).
async fn dispatch_instruments(dm: &Datamancer, provider: Option<&ProviderId>) -> Reply {
    match dm.instrument_catalog(provider).await {
        Ok(catalog) => Reply::from_instruments(catalog),
        Err(e) => reply_from_library_error(&e),
    }
}

/// Look up per-instrument capabilities (see [`Route::Capabilities`]).
async fn dispatch_capabilities(dm: &Datamancer, instruments: &[Instrument]) -> Reply {
    match dm.instrument_capabilities(instruments).await {
        Ok(entries) => Reply::from_capabilities(entries),
        Err(e) => reply_from_library_error(&e),
    }
}

/// Windows control accept loop. Named pipes have no single listener object:
/// each waiting instance is a separate handle. The pattern is *mint → wait →
/// pre-mint the next → serve*, so a client can always queue on a fresh instance
/// while an earlier one is being served. Every accepted connection is the
/// daemon owner's (the owner-only DACL enforced that at connect), so the shared
/// dispatch runs for the owner (see [`Peer`]). See [`crate::win_control`].
///
/// The loop is **resilient and never returns on its own** (mirroring the Unix
/// `accept_loop`, which logs and continues on accept errors): a failure to mint
/// a pipe instance would otherwise leave the daemon running with no control
/// surface — no shutdown, config, or credential access — which must not happen
/// silently. Instead it logs loudly and retries with bounded backoff until it
/// recovers. The supervisor tears this task down explicitly via `accept.abort()`
/// during drain.
#[cfg(windows)]
async fn win_accept_loop(
    pipe: crate::win_control::ControlPipe,
    first: tokio::net::windows::named_pipe::NamedPipeServer,
    allow_any: bool,
    cmd_tx: mpsc::Sender<ServerCommand>,
    backends: Backends,
) {
    use std::os::windows::io::AsRawHandle as _;

    /// Mint the next pipe instance, retrying indefinitely with bounded backoff
    /// so a transient failure can't kill the control surface.
    async fn next_instance(
        pipe: &crate::win_control::ControlPipe,
    ) -> tokio::net::windows::named_pipe::NamedPipeServer {
        const BACKOFF_START: Duration = Duration::from_millis(100);
        const BACKOFF_MAX: Duration = Duration::from_secs(5);
        let mut backoff = BACKOFF_START;
        loop {
            match pipe.create_instance(false) {
                Ok(server) => return server,
                Err(e) => {
                    tracing::error!(
                        error = %e,
                        backoff_ms = backoff.as_millis(),
                        "cannot create control pipe instance; retrying (control surface degraded)"
                    );
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(BACKOFF_MAX);
                }
            }
        }
    }

    let mut server = first;
    // Backoff for the connect-error path, so a *persistently* failing
    // `connect()` (instance succeeds to mint but never accepts) can't hot-spin.
    // Reset on every healthy accept.
    let mut connect_backoff = Duration::from_millis(100);
    loop {
        if let Err(e) = server.connect().await {
            tracing::warn!(error = %e, backoff_ms = connect_backoff.as_millis(), "control pipe connect failed; recreating instance after backoff");
            tokio::time::sleep(connect_backoff).await;
            connect_backoff = (connect_backoff * 2).min(Duration::from_secs(5));
            server = next_instance(&pipe).await;
            continue;
        }
        connect_backoff = Duration::from_millis(100);
        // Pre-create the next instance before serving this one, so a new client
        // can always queue on a fresh instance.
        let next = next_instance(&pipe).await;
        let connected = std::mem::replace(&mut server, next);
        // Read the client's integrity synchronously while we hold the raw handle
        // (no await between here and the split).
        let client_rid = datamancer_winsec::client_process_integrity(connected.as_raw_handle());
        let (read, write) = tokio::io::split(connected);
        match client_rid {
            Ok(rid) if datamancer_winsec::integrity_ok(rid, allow_any) => {
                tokio::spawn(serve_connection(
                    read,
                    write,
                    Peer::of_owner_only_pipe(),
                    cmd_tx.clone(),
                    backends.clone(),
                    DataPlane::Service,
                ));
            }
            Ok(rid) => {
                let level = datamancer_winsec::classify(rid).describe();
                tracing::warn!(level, "rejecting control client at non-Medium integrity");
                drop(read);
                tokio::spawn(reject_connection(
                    write,
                    format!(
                        "client is running at {level} integrity; the control \
                         channel requires Medium integrity. Re-launch the client \
                         without elevation (or below-Medium sandboxing)."
                    ),
                ));
            }
            Err(e) => {
                tracing::warn!(error = %e, "cannot determine control client integrity; rejecting");
                drop(read);
                tokio::spawn(reject_connection(
                    write,
                    "unable to verify client integrity level".to_string(),
                ));
            }
        }
    }
}

/// Write one clear `integrity_rejected` error line to a refused control client,
/// then close (drop). Runs in its own task so a slow/hostile client cannot stall
/// the accept loop.
#[cfg(windows)]
async fn reject_connection<W>(mut write: W, message: String)
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let reply = refuse(crate::control::Code::IntegrityRejected, message);
    if let Ok(mut line) = serde_json::to_vec(&reply) {
        line.push(b'\n');
        let _ = write.write_all(&line).await;
        let _ = write.flush().await;
    }
}

/// Put an authorized credential op to the credential hub.
async fn dispatch_credential_op(op: CredentialOp, hub: &CredentialHub) -> Reply {
    match op {
        CredentialOp::Set {
            provider,
            credentials,
        } => hub.set(&provider, credentials).await,
        CredentialOp::Get { provider } => hub.get(&provider).await,
        CredentialOp::Clear { provider } => hub.clear(&provider).await,
    }
}

/// Put an authorized config mutation to the config hub.
async fn dispatch_config_op(op: ConfigOp, config_hub: &Arc<crate::config_hub::ConfigHub>) -> Reply {
    match op {
        ConfigOp::Configure { provider, settings } => {
            config_hub.configure_provider(&provider, settings).await
        }
        ConfigOp::Remove { provider } => config_hub.remove_provider(&provider).await,
    }
}

/// Put an authorized mode change to the config hub.
async fn dispatch_set_mode(
    mode: datamancer_provider::Mode,
    config_hub: &Arc<crate::config_hub::ConfigHub>,
) -> Reply {
    match config_hub.set_mode(mode).await {
        Ok(state) => Reply::switched(wire_switch(SwitchState::Standalone(state))),
        Err(not_kept) => not_kept.into_reply(),
    }
}

/// Unix transport arm for one control connection: decide its [`Peer`]
/// (`SO_PEERCRED` vs the daemon's own euid), split the `UnixStream`, and hand
/// it to the shared [`serve_connection`] dispatch.
#[cfg(unix)]
async fn handle_connection(
    stream: UnixStream,
    cmd_tx: mpsc::Sender<ServerCommand>,
    backends: Backends,
    own_euid: u32,
) {
    let peer_uid = stream.peer_cred().ok().map(|c| c.uid());
    let peer = Peer::of_uid(peer_uid, own_euid);
    let (read, write) = stream.into_split();
    serve_connection(read, write, peer, cmd_tx, backends, DataPlane::Service).await;
}

/// A connection's session, as its connection holds it.
struct SessionHandle {
    id: SessionId,
    /// Reached once the session's entry is dropped: the daemon closes the
    /// connection then.
    ended: HoldEnd,
}

/// The most bytes of request lines, their newlines counted, a connection
/// still takes once the daemon has let go of it. None of them is promised to
/// be read. That is room for one longest line partly read and what a
/// transport's default buffer holds, and a bound on a peer that goes on
/// sending. The line that would pass it is dropped, not carried out.
const READ_AFTER_END: usize = MAX_REQUEST_LINE + 256 * 1024;

/// What [`read_request_line`] found.
enum RequestLine {
    /// One line, without its line ending. A `set-credentials` or
    /// `check-credentials` line holds a secret, so every line clears itself.
    Text(Zeroizing<String>),
    /// The line runs past [`MAX_REQUEST_LINE`]; the rest of it is unread.
    /// `id` is its request's, if the part read holds it whole.
    TooLong { id: Option<RequestId> },
    /// The peer has sent all it will.
    End,
}

/// How much a [`ClearingReader`] reads at once.
const READ_BUFFER: usize = 8 * 1024;

/// A buffered reader for request lines, which can hold secrets: what is
/// consumed is cleared at once, and the rest when this is dropped.
struct ClearingReader<R> {
    inner: R,
    /// Never resized, so its memory never moves.
    buffer: Zeroizing<Box<[u8]>>,
    /// The part of `buffer` that is read and not yet consumed.
    unread: std::ops::Range<usize>,
}

impl<R> ClearingReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            buffer: Zeroizing::new(vec![0; READ_BUFFER].into_boxed_slice()),
            unread: 0..0,
        }
    }
}

impl<R: tokio::io::AsyncRead + Unpin> tokio::io::AsyncRead for ClearingReader<R> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        out: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let available = std::task::ready!(self.as_mut().poll_fill_buf(cx))?;
        let taken = available.len().min(out.remaining());
        out.put_slice(&available[..taken]);
        self.consume(taken);
        Poll::Ready(Ok(()))
    }
}

impl<R: tokio::io::AsyncRead + Unpin> AsyncBufRead for ClearingReader<R> {
    fn poll_fill_buf(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<&[u8]>> {
        let this = self.get_mut();
        if this.unread.is_empty() {
            let mut room = tokio::io::ReadBuf::new(&mut this.buffer);
            std::task::ready!(Pin::new(&mut this.inner).poll_read(cx, &mut room))?;
            this.unread = 0..room.filled().len();
        }
        Poll::Ready(Ok(&this.buffer[this.unread.clone()]))
    }

    fn consume(mut self: Pin<&mut Self>, amount: usize) {
        let start = self.unread.start;
        let end = self.unread.end.min(start + amount);
        self.buffer[start..end].zeroize();
        self.unread.start = end;
    }
}

/// Add `bytes` to `line`. A vector that grew by itself would free its old
/// memory as it is, so one with no room is moved here, and the old memory
/// cleared.
fn append_clearing(line: &mut Vec<u8>, bytes: &[u8]) {
    let length = line.len() + bytes.len();
    if length > line.capacity() {
        let mut roomier = Vec::with_capacity(length.max(2 * line.capacity()));
        roomier.extend_from_slice(line);
        line.zeroize();
        *line = roomier;
    }
    line.extend_from_slice(bytes);
}

/// Read one request line of at most [`MAX_REQUEST_LINE`] bytes, its newline
/// aside; a `\r` before the newline counts. `buf` holds
/// the part of the line read so far: a caller that drops this future keeps it
/// and passes it to the next call, so the line is still counted whole. It is
/// left empty by a complete line.
///
/// No copy of the line made here is freed before it is cleared, if `buf`
/// clears itself. What `reader` holds of it is the reader's to clear (see
/// [`ClearingReader`]).
///
/// # Errors
///
/// A failed read, or `InvalidData` for a line that is not UTF-8, which says
/// nothing of what the line holds.
async fn read_request_line<R>(reader: &mut R, buf: &mut Vec<u8>) -> std::io::Result<RequestLine>
where
    R: AsyncBufRead + Unpin,
{
    // One byte past the bound holds the newline of a line exactly at it.
    while buf.len() <= MAX_REQUEST_LINE {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            break;
        }
        let room = available.len().min(MAX_REQUEST_LINE + 1 - buf.len());
        let newline = available[..room].iter().position(|b| *b == b'\n');
        let taken = newline.map_or(room, |at| at + 1);
        append_clearing(buf, &available[..taken]);
        reader.consume(taken);
        if newline.is_some() {
            break;
        }
    }
    if buf.last() == Some(&b'\n') {
        buf.pop();
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
    } else if buf.len() > MAX_REQUEST_LINE {
        return Ok(RequestLine::TooLong {
            id: recover_id(buf),
        });
    } else if buf.is_empty() {
        return Ok(RequestLine::End);
    }
    match String::from_utf8(std::mem::take(buf)) {
        Ok(line) => Ok(RequestLine::Text(Zeroizing::new(line))),
        Err(e) => {
            // `e` holds the line, so only its reason goes on.
            let reason = e.utf8_error();
            e.into_bytes().zeroize();
            Err(std::io::Error::new(std::io::ErrorKind::InvalidData, reason))
        }
    }
}

/// The request line a connection is to answer, or how the connection ends
/// when it takes no more: the peer has sent all it will, the line could not
/// be read, or it is past [`MAX_REQUEST_LINE`], which is refused on
/// `outbound` first.
async fn line_to_answer(
    read: std::io::Result<RequestLine>,
    outbound: &Outbound,
) -> std::result::Result<Zeroizing<String>, End> {
    match read {
        Ok(RequestLine::Text(line)) => Ok(line),
        Ok(RequestLine::TooLong { id }) => {
            let refusal = refuse(
                Code::BadRequest,
                format!("request line longer than {MAX_REQUEST_LINE} bytes"),
            );
            // The connection ends whether or not the peer takes this.
            let _ = outbound.reply(id, refusal).await;
            Err(End::Broken)
        }
        Ok(RequestLine::End) => Err(End::Peer),
        Err(_) => Err(End::Broken),
    }
}

/// How many lines a connection's outbound queue holds, and how many tasks may
/// be answering its requests before the reader takes no further line. The
/// [`run_admin`] worker is one such task, with a queue of its own
/// ([`ADMIN_QUEUE`]). With that many the reader reads nothing at all, so a
/// peer's EOF is seen only once one of them ends.
const CONNECTION_WINDOW: usize = 256;

/// How many of a remote connection's lookups are put to the providers at once.
/// The owner's rate limits pay for each.
const REMOTE_LOOKUPS: usize = 4;

/// How long a remote connection may last without a session.
const HELLO_WITHIN: Duration = Duration::from_secs(10);

/// How many ops wait for a connection's [`run_admin`] worker before the reader
/// waits too.
const ADMIN_QUEUE: usize = 64;

/// One encoded line for a connection's peer. A `get-credentials` reply carries
/// stored secrets, so every line's memory is cleared when it is dropped:
/// written, failed to be written, or still queued when the connection ends.
struct OutLine {
    bytes: Zeroizing<Box<[u8]>>,
    /// Told as the line begins to be written and once the whole line is out;
    /// dropped if it is not.
    written: Option<ReplyWritten>,
}

impl OutLine {
    /// `line` as JSON with its newline, or `None` if it does not encode.
    fn new(line: &impl serde::Serialize, written: Option<ReplyWritten>) -> Option<Self> {
        let bytes = control_line(line).ok()?;
        Some(Self { bytes, written })
    }
}

/// The sending side of a connection's writer task. Everything
/// [`serve_connection`] writes to its peer goes through one, so two lines
/// never interleave.
#[derive(Clone)]
struct Outbound {
    tx: mpsc::Sender<OutLine>,
    /// The writer's health slot; see [`PushQueue::health`].
    health: watch::Sender<Option<HealthView>>,
}

impl Outbound {
    /// Queue `reply`, echoing `id`, and wait until the whole line is written
    /// to the peer. `false` when it is not: the writer has ended or gave up
    /// on the peer.
    async fn reply(&self, id: Option<RequestId>, reply: Reply) -> bool {
        let (written, awaiting) = AwaitReplyWritten::pair();
        self.queue(id, reply, Some(written)).await && awaiting.reported().await
    }

    /// Queue `reply`, echoing `id`, waiting for room for as long as the writer
    /// runs, and report on `written` once the line is out. `false` when the
    /// line was not queued: the writer has ended.
    ///
    /// The wait has no limit of its own. The writer ends once the peer takes
    /// nothing for [`STALL_LIMIT`](datamancer_core::STALL_LIMIT), so it either
    /// makes room or ends; a limit here would count the lines ahead of this
    /// one against a peer that takes each of them in time.
    async fn queue(
        &self,
        id: Option<RequestId>,
        reply: Reply,
        written: Option<ReplyWritten>,
    ) -> bool {
        match OutLine::new(&reply.with_id(id), written) {
            Some(line) => self.tx.send(line).await.is_ok(),
            None => false,
        }
    }

    /// The queue and the health slot as a session's entry holds them.
    fn pushes(&self) -> PushQueue {
        PushQueue {
            lines: self.tx.downgrade(),
            health: self.health.clone(),
        }
    }

    /// Resolves once the writer has ended: nothing more reaches the peer.
    async fn closed(&self) {
        self.tx.closed().await;
    }

    /// Whether the writer has ended, as [`closed`](Self::closed) waits for.
    fn is_closed(&self) -> bool {
        self.tx.is_closed()
    }
}

/// A connection's outbound queue and health slot, for the lines its peer did
/// not ask for. It does not keep the writer running: a connection whose peer
/// is gone does not wait for its session's teardown to let go of this.
struct PushQueue {
    lines: mpsc::WeakSender<OutLine>,
    /// The newest health view the writer has yet to take, which it does
    /// between two lines, leaving the slot empty.
    health: watch::Sender<Option<HealthView>>,
}

/// What became of a [`PushQueue::push`] or a [`PushQueue::health`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Pushed {
    Queued,
    /// The queue has no room, since the peer is not reading, or the push does
    /// not encode.
    Full,
    /// The connection's writer has ended, so no push will arrive.
    Gone,
}

impl PushQueue {
    /// Queue `push` if there is room, without waiting.
    fn push(&self, push: &Push) -> Pushed {
        let Some(tx) = self.lines.upgrade() else {
            return Pushed::Gone;
        };
        let Some(line) = OutLine::new(push, None) else {
            return Pushed::Full;
        };
        match tx.try_send(line) {
            Ok(()) => Pushed::Queued,
            Err(mpsc::error::TrySendError::Full(_)) => Pushed::Full,
            Err(mpsc::error::TrySendError::Closed(_)) => Pushed::Gone,
        }
    }

    /// Have `view` written as a [`Push::Health`], without waiting: in place of
    /// one the writer has yet to take, so a peer slow to read is sent only the
    /// newest. Never [`Pushed::Full`].
    fn health(&self, view: HealthView) -> Pushed {
        match self.health.send(Some(view)) {
            Ok(()) => Pushed::Queued,
            Err(_) => Pushed::Gone,
        }
    }

    /// Empty the health slot: a view the writer has yet to take is given back
    /// here and not written.
    fn take_back_health(&self) -> Option<HealthView> {
        take_health(&self.health)
    }
}

/// Take the view out of a writer's health slot, leaving it empty and waking
/// nobody.
fn take_health(slot: &watch::Sender<Option<HealthView>>) -> Option<HealthView> {
    let mut taken = None;
    slot.send_if_modified(|view| {
        taken = view.take();
        false
    });
    taken
}

/// Ask the actor on `cmd_tx` every `interval` to compare the daemon's health
/// with what its sessions were last given, until the actor is gone. A tick the
/// actor has no room for is skipped: the next one compares the same. The actor
/// is not asked again until an interval after it has compared, so two compares
/// are never closer than that, however long it was busy.
async fn health_ticks(cmd_tx: mpsc::Sender<ServerCommand>, interval: Duration) {
    let mut ticks = tokio::time::interval(interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        let (compared, done) = oneshot::channel();
        match cmd_tx.try_send(ServerCommand::HealthDue { compared }) {
            Ok(()) => {
                // An error is an actor that is gone, which the next tick finds.
                let _ = done.await;
                ticks.reset();
            }
            Err(mpsc::error::TrySendError::Full(_)) => {}
            Err(mpsc::error::TrySendError::Closed(_)) => return,
        }
    }
}

/// Beat on `pushes` every [`HEARTBEAT`] until its connection's writer has
/// ended. A beat that finds no room is skipped: the lines ahead of it say as
/// much once they are read.
async fn beat(pushes: PushQueue) {
    let mut ticks = tokio::time::interval_at(Instant::now() + HEARTBEAT, HEARTBEAT);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        if pushes.push(&Push::beat()) == Pushed::Gone {
            return;
        }
    }
}

use taken_request::TakenRequest;
mod taken_request {
    use super::{Instant, Outbound, Reply, ReplyWritten, RequestId};

    /// A request whose line a connection has taken: the id its reply echoes,
    /// and when it is answered `timed_out` if it has no answer yet.
    ///
    /// Made once per line and never copied. Answering gives it up and nothing
    /// else hands out the id, so a request is not answered twice, nor with the
    /// id of another.
    pub(super) struct TakenRequest {
        id: Option<RequestId>,
        deadline: Instant,
    }

    impl TakenRequest {
        /// The request that carried `id`, if any, to be answered by `deadline`.
        pub(super) fn new(id: Option<RequestId>, deadline: Instant) -> Self {
            Self { id, deadline }
        }

        pub(super) fn deadline(&self) -> Instant {
            self.deadline
        }

        pub(super) fn has_id(&self) -> bool {
            self.id.is_some()
        }

        /// The id as a log names it.
        pub(super) fn log_id(&self) -> Option<u64> {
            self.id.map(RequestId::get)
        }

        /// Answer with `reply` as [`Outbound::queue`] queues it.
        pub(super) async fn queue(
            self,
            outbound: &Outbound,
            reply: Reply,
            written: Option<ReplyWritten>,
        ) -> bool {
            outbound.queue(self.id, reply, written).await
        }

        /// Answer with `reply` as [`Outbound::reply`] writes it.
        pub(super) async fn reply(self, outbound: &Outbound, reply: Reply) -> bool {
            outbound.reply(self.id, reply).await
        }
    }
}

/// Start the task that writes a connection's lines to `write`, in the order
/// they were queued, and between two of them the health view in its slot, if
/// one waits there. It ends when every [`Outbound`] is dropped and the queue
/// is written out, when a write fails, or when one write is not taken within
/// `limit`; it then shuts `write` down.
fn spawn_writer<W>(write: W, limit: Duration) -> (Outbound, JoinHandle<()>)
where
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let (tx, rx) = mpsc::channel(CONNECTION_WINDOW);
    let (health, given) = watch::channel(None);
    let writer = tokio::spawn(write_lines(write, limit, rx, health.clone(), given));
    (Outbound { tx, health }, writer)
}

/// The body of the task [`spawn_writer`] starts. It takes each health view out
/// of `slot`, whose receiver `given` says when there is one: with `given`
/// dropped at its end, a view sent to the slot is refused.
async fn write_lines<W>(
    mut write: W,
    limit: Duration,
    mut rx: mpsc::Receiver<OutLine>,
    slot: watch::Sender<Option<HealthView>>,
    mut given: watch::Receiver<Option<HealthView>>,
) where
    W: tokio::io::AsyncWrite + Unpin,
{
    loop {
        let line = tokio::select! {
            line = rx.recv() => match line {
                Some(line) => line,
                None => break,
            },
            // Never fails: `slot` is a sender of it.
            Ok(()) = given.changed() => {
                let view = take_health(&slot);
                match view.and_then(|view| OutLine::new(&Push::health(view), None)) {
                    Some(line) => line,
                    None => continue,
                }
            }
        };
        if let Some(written) = &line.written {
            written.begin();
        }
        match tokio::time::timeout(limit, write.write_all(&line.bytes)).await {
            Ok(Ok(())) => {
                if let Some(written) = line.written {
                    written.report();
                }
            }
            Ok(Err(_)) => break,
            Err(_) => {
                tracing::warn!(
                    "control peer did not take a line within the stall limit; closing it"
                );
                break;
            }
        }
    }
    // Refuse what is still queued, so every sender learns the peer is gone.
    rx.close();
    let _ = write.shutdown().await;
}

/// Read one request line: the id its reply echoes, and where the request
/// goes, or why the line is refused. The refusal of a line that does not
/// decode echoes the id [`recover_id`] finds in it.
fn read_route(line: &str) -> (Option<RequestId>, std::result::Result<Route, String>) {
    match serde_json::from_str::<RequestFrame>(line) {
        Ok(frame) => {
            let known = reject_unknown_keys(line, &frame);
            (frame.id, known.map(|()| Route::from(frame.request)))
        }
        Err(e) => (
            recover_id(line.as_bytes()),
            Err(format!("invalid request: {e}")),
        ),
    }
}

/// The `id` of a request line that is refused, so its sender learns which
/// request the refusal answers. `line` may break off or stop being JSON after
/// the id. `None` when it is no JSON object, or its `id` is absent, given
/// twice, not an unsigned integer, or not followed by a further key or the
/// object's end: a number the line breaks off in may be only part of the id.
pub(crate) fn recover_id(line: &[u8]) -> Option<RequestId> {
    use serde::Deserializer as _;
    use serde::de::{IgnoredAny, MapAccess, Visitor};

    /// Keeps the id it has read when the line fails after it.
    struct IdIn<'a>(&'a mut Option<RequestId>);

    impl<'de> Visitor<'de> for IdIn<'_> {
        type Value = ();

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a JSON object")
        }

        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
            let mut key = map.next_key::<String>()?;
            while let Some(name) = key {
                if name == "id" {
                    let twice = self.0.take().is_some();
                    let id = map.next_value()?;
                    key = map.next_key()?;
                    if twice {
                        return Ok(());
                    }
                    *self.0 = Some(id);
                } else {
                    map.next_value::<IgnoredAny>()?;
                    key = map.next_key()?;
                }
            }
            Ok(())
        }
    }

    let mut id = None;
    // An error only says where the reading stopped.
    let _ = serde_json::Deserializer::from_slice(line).deserialize_map(IdIn(&mut id));
    id
}

/// Serve one control connection over any byte transport: read newline-JSON
/// requests, dispatch each, and have the connection's writer task write the
/// reply line, echoing the request's `id`. Transport-agnostic — Unix
/// drives it with the two halves of a `UnixStream`, Windows with the two
/// halves of a `NamedPipeServer` — so the control vocabulary and its gating
/// live in exactly one place.
///
/// `plane` is where the events of the session it becomes go.
///
/// `peer` is the per-connection authorization decision (whether the peer
/// is the daemon's owner). It is computed once by the transport arm — Unix from
/// `SO_PEERCRED`, Windows from the connect-time owner-DACL — because it cannot
/// change over a connection's life. [`Route`] says which ops it gates and
/// which are answered here rather than by the actor. A remote peer is held to
/// less (see [`Route::for_remote`]), and to nothing but `hello` before it has a
/// session. Its lookups run [`REMOTE_LOOKUPS`] at a time.
///
/// # With a session, and without
///
/// A connection starts without a session: each request is served alone, the
/// next line read only once its reply is written, so a peer that sends
/// without reading stops being served once the transport's own buffer is
/// full. An op that needs a session is refused `bad_request`.
///
/// `hello` makes the connection a session, for as long as it lasts. Its
/// requests carry an `id` each, or are refused `bad_request`, and are served
/// beside one another: the next line is read while answers are pending, and
/// replies come in the order the answers do. `hello`, `close` and `shutdown`
/// hold the next line until they are answered. A session op read once the
/// session has ended goes to the actor as any other does, and is answered the
/// same way whoever ended the session.
///
/// Line order still holds where it matters. The reader itself hands the actor
/// each request, before it reads the next line, and only the wait for the
/// answer runs on a task, so the actor takes a connection's commands in the
/// order sent. Credential, config and mode ops, and `get-config`, run on one
/// worker ([`run_admin`]) one at a time, whichever way they are served.
///
/// At most [`CONNECTION_WINDOW`] tasks answer one connection's requests; with
/// that many, nothing is read, an EOF included, until one ends.
///
/// # How long an answer takes
///
/// Every request is answered within [`ANSWER_WITHIN`] of its line being taken,
/// with or without a session. One with no answer by then is refused
/// `timed_out`, and the connection goes on. One the actor or the [`run_admin`]
/// worker comes to later is not started. Of those under way, a lookup is
/// dropped, a subscribe is undone, an unsubscribe still takes effect (see
/// [`InFlight::reply_by`]), a query or a session opened too late is ended, and
/// an admin op runs to its end, a write among them taking effect, while the
/// ones behind it wait. It does so whether or not its connection outlives it.
///
/// # How it ends
///
/// On EOF, a line past [`MAX_REQUEST_LINE`] (which is refused), a line that
/// cannot be read, one that is not UTF-8 among them (which is not), the
/// connection's session having ended, its sink flushed and dropped (whoever
/// ended it: its `close`, its pump, once that fails or its stream ends with no
/// close, or the shutdown drain) and, for the connection that asked for the
/// shutdown, session or not, the end of the drain (see
/// [`Connection::shutdown_hold`]), the writer ending (see [`spawn_writer`]), a
/// remote peer without a session [`HELLO_WITHIN`] of the start, or a request
/// that got no answer, or whose write ended without a result. Such a
/// request is refused `internal` (see [`outcome_unknown`]), with its id if it
/// carried one, unless it has been answered `timed_out`, and its connection,
/// if it is still open, ends rather than go on without it.
///
/// Once the daemon has let go of the connection, the lines found ready to
/// read are still taken and answered, up to [`READ_AFTER_END`], so a peer that
/// goes on sending does not put off the end. This is best effort: a line can
/// wait in the transport and the read not find it yet, and it is then left
/// unread. With [`CONNECTION_WINDOW`] tasks answering, lines are read as the
/// tasks end: the lookups among them are dropped for that at once, and the
/// others are waited for, as they are at any end (below).
///
/// A session still live is then ended, behind every command already handed to
/// the actor, which answers that session's commands still in flight. A lookup
/// still in flight is dropped unanswered; every other request is waited for
/// until it is answered, [`ANSWER_WITHIN`] of its line being taken at the
/// latest, the admin ops already queued among them. The ones queued behind an
/// admin op that got no answer are not run: each is refused `internal`.
///
/// An admin op answered `timed_out` is not waited for, however long it hangs,
/// on a keychain prompt say: it runs on without the connection, and how it
/// ends is only logged, a write that ends without a result included. Once the
/// writer has given up on the peer, the admin op running is not waited for
/// either, and the ones queued behind it are not run.
///
/// So every request taken is answered before the connection closes, the
/// lookups dropped at its end aside, and one with no reply by then was not
/// carried out. That does not hold for a peer the writer gave up on, or once
/// the daemon's process ends, which waits for no connection: each may leave a
/// request carried out and its peer without the reply.
///
/// A connection the daemon ends is shut only once its session's sink is
/// flushed and dropped, so nothing is published for the session after the
/// peer reads that end, and, if it asked for the shutdown, only once the drain
/// has ended. Whether the stream is whole is told by its terminal
/// `SessionClosing`, not by this. Nothing more is read meanwhile. The
/// exceptions are a peer the writer gave up on, whose connection is shut at
/// once, a peer that ended the connection itself, and a session whose teardown
/// panicked, whose sink is dropped without a whole flush.
///
/// This returns once the writer has ended, and the writer first writes every
/// line already queued: the replies to the requests waited for, and the pushes
/// queued while the connection waited for its session's end. Only a peer the
/// writer gave up on, or one with a line queued that is too long for its
/// transport, is not sent them all.
pub(crate) async fn serve_connection<R, W>(
    read: R,
    write: W,
    peer: Peer,
    cmd_tx: mpsc::Sender<ServerCommand>,
    backends: Backends,
    plane: DataPlane,
) where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    // A socket's own writer gives up on a peer that takes nothing for the stall
    // limit, and `write` then fails. A limit here would count the lines ahead.
    let limit = match plane {
        DataPlane::Socket(_) => Duration::MAX,
        DataPlane::Service => datamancer_core::STALL_LIMIT,
    };
    let (outbound, writer) = spawn_writer(write, limit);
    let mut connection = Connection::new(read, outbound, peer, cmd_tx, backends, plane);
    let end = connection.serve().await;
    connection.finish(end, writer).await;
}

/// One control connection being served (see [`serve_connection`]).
struct Connection<R> {
    reader: ClearingReader<R>,
    /// The part of the next line read so far.
    partial_line: Zeroizing<Vec<u8>>,
    peer: Peer,
    cmd_tx: mpsc::Sender<ServerCommand>,
    backends: Backends,
    outbound: Outbound,
    /// What its `hello` asks for, until a `hello` is accepted: from then on the
    /// session's entry and pump alone hold its sink.
    plane: Option<DataPlane>,
    /// The session, once this connection has said `hello`.
    session: Option<SessionHandle>,
    /// Set once this connection has asked for a shutdown: reached when the
    /// connection is let go after the drain, or when the ask was refused because
    /// another shutdown came first. The connection closes then, or at its
    /// session's end if that comes later.
    shutdown_hold: Option<HoldEnd>,
    /// The tasks answering requests off the reader, the admin worker among
    /// them and the lookups aside. Each yields whether every request it took
    /// was answered and its reply queued.
    in_flight: tokio::task::JoinSet<bool>,
    /// The `instruments` and `capabilities` lookups, which change nothing and
    /// so are aborted when the connection ends. Each yields as `in_flight`'s
    /// tasks do.
    lookups: tokio::task::JoinSet<bool>,
    /// A permit for each lookup that may run at once.
    lookup_turns: Arc<Semaphore>,
    /// When a remote connection that has no session ends.
    hello_due: Instant,
    /// The queue of this connection's [`run_admin`] worker, started with the
    /// first op for it.
    admin: Option<mpsc::Sender<AdminJob>>,
}

/// One op for a connection's [`run_admin`] worker.
struct AdminJob {
    /// The request that asks for it. No job behind it has an earlier deadline.
    taken: TakenRequest,
    op: AdminOp,
    /// Told once the reply is written, if the reader waits for that.
    written: Option<ReplyWritten>,
}

/// Why an op was not handed to the [`run_admin`] worker, with its request where
/// that is still owed an answer.
enum NotQueued {
    /// The connection's writer has ended, so no answer would reach the peer.
    PeerGone,
    /// The worker had no room for it by its deadline.
    TimedOut(TakenRequest),
    /// The worker has stopped, and takes nothing more.
    WorkerStopped(TakenRequest),
}

/// The ops a [`run_admin`] worker has been handed and not taken up yet.
struct AdminQueue {
    jobs: mpsc::Receiver<AdminJob>,
    /// The first of them, if it has been looked at.
    first: Option<AdminJob>,
}

impl AdminQueue {
    fn new(jobs: mpsc::Receiver<AdminJob>) -> Self {
        Self { jobs, first: None }
    }

    /// Take the first job, waiting for one. `None` once the queue is closed and
    /// empty.
    async fn take_first(&mut self) -> Option<AdminJob> {
        match self.first.take() {
            Some(job) => Some(job),
            None => self.jobs.recv().await,
        }
    }

    /// Take the first job once it reaches its deadline, which none behind it
    /// does sooner. `None` once the queue is closed and empty. Cancel safe: a
    /// job not due yet stays first.
    async fn take_expired(&mut self) -> Option<AdminJob> {
        if self.first.is_none() {
            self.first = self.jobs.recv().await;
        }
        let deadline = self.first.as_ref()?.taken.deadline();
        tokio::time::sleep_until(deadline).await;
        self.first.take()
    }

    /// Take no more jobs than are here.
    fn close(&mut self) {
        self.jobs.close();
    }
}

/// What a [`run_admin`] worker runs.
enum AdminOp {
    /// Already authorized.
    Settings(SettingsOp),
    GetConfig,
}

/// How a connection's reader stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
    /// The peer sent all it will.
    Peer,
    /// The daemon has let go of the connection (see [`closed_by_daemon`]): its
    /// session has ended, and the drain is done with it if it asked for a
    /// shutdown. A shutdown refused because another came first holds it no
    /// longer than its refusal.
    Daemon,
    /// The daemon ends the connection, its session perhaps still live: a line
    /// was past the bound or could not be read, a request got no answer, a
    /// remote peer opened no session in time, or the writer gave up on the peer.
    Broken,
}

/// Go on serving if a reply is out, or end the connection.
fn go_on_if(replied: bool) -> std::ops::ControlFlow<End> {
    if replied {
        std::ops::ControlFlow::Continue(())
    } else {
        std::ops::ControlFlow::Break(End::Broken)
    }
}

/// What a finished reply task yielded; `false` for one that panicked.
fn all_replied(finished: std::result::Result<bool, tokio::task::JoinError>) -> bool {
    finished.unwrap_or_else(|e| {
        tracing::error!(error = %e, "a control request's task failed");
        false
    })
}

/// What `answer` gives, or `None` if it gives nothing or panics, which is
/// logged with the request's `id`.
async fn answer_or_lost<T>(
    id: Option<u64>,
    answer: impl std::future::Future<Output = Option<T>>,
) -> Option<T> {
    use futures::FutureExt as _;

    // What `answer` held is dropped with it, so nothing a panic left half
    // changed is used after it.
    let answer = std::panic::AssertUnwindSafe(answer).catch_unwind().await;
    let answer = answer.ok().flatten();
    if answer.is_none() {
        tracing::error!(id, "a control request ended without an answer");
    }
    answer
}

/// Answer `taken` with the reply `answer` gives, which the writer reports
/// written to whoever waits for that. An `answer` that gives none, or panics,
/// has its request refused `internal`. Yields whether the connection goes on:
/// `answer` gave a reply that knows the request's outcome (see
/// [`is_outcome_unknown`]), and it was queued.
async fn queue_answer(
    outbound: &Outbound,
    taken: TakenRequest,
    answer: impl std::future::Future<Output = Option<Answered>>,
) -> bool {
    let Answered { reply, written } = answer_or_lost(taken.log_id(), answer)
        .await
        .unwrap_or_else(|| unanswered().into());
    let known = !is_outcome_unknown(&reply);
    taken.queue(outbound, reply, written).await && known
}

/// The refusal of a request that got no answer. Its connection is ending, so
/// it says to connect again.
fn unanswered() -> Reply {
    outcome_unknown("the request ended without an answer")
}

/// Refuse a request that got no answer, and end its connection. A refusal
/// without an `id` can only be of the one request outstanding: a session's
/// requests carry an `id` each, and off a session a request is served alone.
async fn end_unanswered(outbound: &Outbound, taken: TakenRequest) -> std::ops::ControlFlow<End> {
    // The connection ends whether or not the peer takes this.
    let _ = taken.queue(outbound, unanswered(), None).await;
    std::ops::ControlFlow::Break(End::Broken)
}

impl<R> Connection<R>
where
    R: tokio::io::AsyncRead + Unpin,
{
    /// A connection that has read nothing yet.
    fn new(
        read: R,
        outbound: Outbound,
        peer: Peer,
        cmd_tx: mpsc::Sender<ServerCommand>,
        backends: Backends,
        plane: DataPlane,
    ) -> Self {
        let lookups_at_once = if peer.is_remote() {
            REMOTE_LOOKUPS
        } else {
            CONNECTION_WINDOW
        };
        Self {
            reader: ClearingReader::new(read),
            partial_line: Zeroizing::default(),
            peer,
            cmd_tx,
            backends,
            outbound,
            plane: Some(plane),
            session: None,
            shutdown_hold: None,
            in_flight: tokio::task::JoinSet::new(),
            lookups: tokio::task::JoinSet::new(),
            lookup_turns: Arc::new(Semaphore::new(lookups_at_once)),
            hello_due: Instant::now() + HELLO_WITHIN,
            admin: None,
        }
    }

    /// Take request lines until the connection ends.
    async fn serve(&mut self) -> End {
        use futures::FutureExt as _;

        let mut left_after_end = READ_AFTER_END;
        loop {
            let has_room = self.in_flight.len() + self.lookups.len() < CONNECTION_WINDOW;
            let line = tokio::select! {
                // Nothing more is taken from a peer that cannot be answered.
                // Otherwise a request line found ready is read before the
                // end signal, up to `READ_AFTER_END`.
                biased;
                () = self.outbound.closed() => return End::Broken,
                Some(finished) = self.in_flight.join_next() => {
                    if all_replied(finished) {
                        continue;
                    }
                    return End::Broken;
                }
                Some(finished) = self.lookups.join_next() => {
                    if all_replied(finished) {
                        continue;
                    }
                    return End::Broken;
                }
                () = tokio::time::sleep_until(self.hello_due),
                    if self.peer.is_remote() && self.session.is_none() =>
                {
                    return End::Broken;
                }
                line = read_request_line(&mut self.reader, &mut self.partial_line),
                    if has_room => line,
                // Without room only a lookup to drop makes this worth asking:
                // the other requests are waited for either way.
                () = closed_by_daemon(&mut self.session, &mut self.shutdown_hold),
                    if has_room || !self.lookups.is_empty() =>
                {
                    if !has_room {
                        // The end drops these unanswered. Dropped here, they
                        // make room for the lines ready to read.
                        self.lookups.shutdown().await;
                        continue;
                    }
                    // A session's sink is flushed and dropped: nothing more
                    // is published for it after this close. A drain cut off
                    // at the exit deadline keeps no such order: a pump in
                    // mid-publish can still publish after this close.
                    return End::Daemon;
                }
            };
            let line = match line_to_answer(line, &self.outbound).await {
                Ok(line) => line,
                Err(end) => return end,
            };
            // With a line always ready the select never comes to its last arm.
            let let_go = closed_by_daemon(&mut self.session, &mut self.shutdown_hold);
            if let_go.now_or_never().is_some() {
                match left_after_end.checked_sub(line.len() + 1) {
                    Some(left) => left_after_end = left,
                    None => return End::Daemon,
                }
            }
            if line.trim().is_empty() {
                continue;
            }
            if let std::ops::ControlFlow::Break(end) = self.take(line).await {
                return end;
            }
        }
    }

    /// Serve one request line: alone on a connection without a session, whose
    /// reply is written before this returns, and beside the ones in flight on
    /// a session (see [`serve_connection`]). What a session's actor or admin
    /// worker answers is handed to it here, on the reader, so each takes these
    /// requests in line order.
    async fn take(&mut self, line: Zeroizing<String>) -> std::ops::ControlFlow<End> {
        let deadline = Instant::now() + ANSWER_WITHIN;
        let (id, route) = read_route(&line);
        // Cleared before the answer, which can take as long as the bound.
        drop(line);
        let taken = TakenRequest::new(id, deadline);
        let route = route
            .map_err(|detail| Box::new(refuse(Code::BadRequest, detail)))
            .and_then(|route| self.admit(route));
        let reply = match route {
            Err(refusal) => *refusal,
            Ok(Route::Hello { client }) => match self.plane.clone() {
                Some(plane) => return self.hello(taken, client, plane).await,
                None => refuse(Code::BadRequest, "this connection is a session already"),
            },
            Ok(_) if self.session.is_some() && !taken.has_id() => {
                refuse(Code::BadRequest, "a request on a session carries an id")
            }
            Ok(Route::Instruments { provider }) => {
                let dm = self.backends.dm.clone();
                let lookup = async move { dispatch_instruments(&dm, provider.as_ref()).await };
                return self.look_up(taken, lookup).await;
            }
            Ok(Route::Capabilities { instruments }) => {
                let dm = self.backends.dm.clone();
                let lookup = async move { dispatch_capabilities(&dm, &instruments).await };
                return self.look_up(taken, lookup).await;
            }
            Ok(Route::GetConfig) => return self.admin(taken, AdminOp::GetConfig).await,
            Ok(Route::Owner(gated)) => match gated.authorize(self.peer) {
                Err(refusal) => *refusal,
                Ok(OwnerOp::Settings(op)) => {
                    return self.admin(taken, AdminOp::Settings(op)).await;
                }
                Ok(OwnerOp::Shutdown) => return self.shutdown(taken).await,
            },
            Ok(Route::Session(op)) => return self.session_op(taken, op).await,
            Ok(Route::Actor(request)) => return self.ask(taken, request).await,
        };
        self.answer(taken, reply).await
    }

    /// `route`, unless the peer is remote and may not ask for it.
    fn admit(&self, route: Route) -> Refused<Route> {
        if self.peer.is_remote() {
            route.for_remote(self.session.is_some())
        } else {
            Ok(route)
        }
    }

    /// Answer `taken` with `reply`: queued on a session, and written before
    /// this returns without one or without an id.
    async fn answer(&self, taken: TakenRequest, reply: Reply) -> std::ops::ControlFlow<End> {
        go_on_if(if self.session.is_some() && taken.has_id() {
            taken.queue(&self.outbound, reply, None).await
        } else {
            taken.reply(&self.outbound, reply).await
        })
    }

    /// Answer `taken` as [`Self::answer`] does, or end the connection if it
    /// got no `reply`.
    async fn answer_or_end(
        &self,
        taken: TakenRequest,
        reply: Option<Reply>,
    ) -> std::ops::ControlFlow<End> {
        match reply {
            Some(reply) => self.answer(taken, reply).await,
            None => end_unanswered(&self.outbound, taken).await,
        }
    }

    /// Answer with what `lookup`, once it has its turn, finds by its deadline:
    /// from a task on a session, and here without one. One that has found nothing
    /// by then is dropped.
    async fn look_up(
        &mut self,
        taken: TakenRequest,
        lookup: impl std::future::Future<Output = Reply> + Send + 'static,
    ) -> std::ops::ControlFlow<End> {
        let deadline = taken.deadline();
        let turns = Arc::clone(&self.lookup_turns);
        let in_turn = async move {
            let _turn = turns.acquire().await.expect("never closed");
            lookup.await
        };
        let lookup = async move {
            let found = tokio::time::timeout_at(deadline, in_turn).await;
            Some(Answered::from(found.unwrap_or_else(|_elapsed| timed_out())))
        };
        if self.session.is_none() {
            let found = answer_or_lost(taken.log_id(), lookup).await;
            let reply = found.map(|answered| answered.reply);
            return self.answer_or_end(taken, reply).await;
        }
        let outbound = self.outbound.clone();
        self.lookups
            .spawn(async move { queue_answer(&outbound, taken, lookup).await });
        std::ops::ControlFlow::Continue(())
    }

    /// Put `request` to the actor, to be answered by its deadline, leaving the
    /// wait for its answer to a task on a session.
    async fn ask(
        &mut self,
        taken: TakenRequest,
        request: ActorRequest,
    ) -> std::ops::ControlFlow<End> {
        if self.session.is_some() {
            return self.queue_for_actor(taken, request).await;
        }
        let reply = ask_actor(request, &self.cmd_tx, taken.deadline()).await;
        self.answer_or_end(taken, reply).await
    }

    /// Put an already-gated shutdown to the actor and write its reply to the
    /// peer, reporting it written for the drain. The drain then closes the
    /// connection. One with no answer by its deadline is not carried out, and
    /// the connection goes on. Breaks if the connection should end at once: the
    /// answer was lost or the reply was not written.
    async fn shutdown(&mut self, taken: TakenRequest) -> std::ops::ControlFlow<End> {
        use std::ops::ControlFlow::{Break, Continue};

        let (reply_tx, reply_rx) = oneshot::channel();
        let (written_tx, written_rx) = AwaitReplyWritten::pair();
        let (asker, hold) = Hold::pair();
        let shutdown = ServerCommand::Shutdown {
            reply: reply_tx,
            written: written_rx,
            asker,
        };
        let answer = ask_for(&self.cmd_tx, shutdown, reply_rx, taken.deadline()).await;
        let given_up_on = matches!(answer, Err(NoAnswer::TimedOut));
        let Some(reply) = answer.map_or_else(NoAnswer::refusal, Some) else {
            return end_unanswered(&self.outbound, taken).await;
        };
        if !taken.reply(&self.outbound, reply).await {
            return Break(End::Broken);
        }
        if !given_up_on {
            // The first ask is the one the drain may hold: a repeat is
            // refused, and does not close the connection early.
            self.shutdown_hold.get_or_insert(hold);
            written_tx.report();
        }
        Continue(())
    }

    /// Say `hello` for this connection, which has no session, asking for its
    /// events on `plane`. A session's beats start once its reply is written.
    /// One with no answer by its deadline makes no session. That ends a
    /// connection whose events come on itself: the actor may have made the
    /// session as the deadline passed, and that one's stream must not end in
    /// the next one's.
    async fn hello(
        &mut self,
        taken: TakenRequest,
        client: String,
        plane: DataPlane,
    ) -> std::ops::ControlFlow<End> {
        let on_connection = matches!(plane, DataPlane::Socket(_));
        let (hold, ended) = Hold::pair();
        let (reply, answer) = oneshot::channel();
        let hello = ServerCommand::Hello {
            client,
            hold,
            pushes: self.outbound.pushes(),
            plane,
            reply,
        };
        let answer = ask_for(&self.cmd_tx, hello, answer, taken.deadline()).await;
        let ends = on_connection && matches!(answer, Err(NoAnswer::TimedOut));
        let reply = match answer {
            Ok(Ok((id, welcome))) => {
                self.session = Some(SessionHandle { id, ended });
                self.plane = None;
                Some(welcome)
            }
            Ok(Err(refusal)) => Some(*refusal),
            Err(why) => why.refusal(),
        };
        let Some(reply) = reply else {
            return end_unanswered(&self.outbound, taken).await;
        };
        let written = taken.reply(&self.outbound, reply).await;
        if written && self.session.is_some() {
            tokio::spawn(beat(self.outbound.pushes()));
        }
        go_on_if(written && !ends)
    }

    /// Start an op on this connection's session, to be answered by its
    /// deadline. `close` is answered before the next line is read; the others
    /// leave the wait to a task.
    async fn session_op(
        &mut self,
        taken: TakenRequest,
        op: SessionOp,
    ) -> std::ops::ControlFlow<End> {
        let Some(session) = &self.session else {
            return self.answer(taken, needs_session(&op)).await;
        };
        let closes = matches!(op, SessionOp::Close);
        let request = ActorRequest::Session {
            session: session.id,
            op,
        };
        if !closes {
            return self.queue_for_actor(taken, request).await;
        }
        let reply = ask_actor(request, &self.cmd_tx, taken.deadline()).await;
        self.answer_or_end(taken, reply).await
    }

    /// Hand `request` to the actor, and leave the wait for its answer, up to
    /// its deadline, to a task.
    async fn queue_for_actor(
        &mut self,
        taken: TakenRequest,
        request: ActorRequest,
    ) -> std::ops::ControlFlow<End> {
        let deadline = taken.deadline();
        let (reply, answer) = oneshot::channel();
        let command = ServerCommand::Request { request, reply };
        let handed = hand_to_actor(&self.cmd_tx, command, deadline).await;
        let outbound = self.outbound.clone();
        let reply = async move {
            match handed {
                Ok(()) => reply_by(answer, deadline).await,
                Err(why) => why.refusal().map(Answered::from),
            }
        };
        self.in_flight
            .spawn(async move { queue_answer(&outbound, taken, reply).await });
        std::ops::ControlFlow::Continue(())
    }

    /// Run `op` on the admin worker, behind the ops it already has, to be
    /// answered by its deadline. Without a session this returns once the reply
    /// is written.
    async fn admin(&mut self, taken: TakenRequest, op: AdminOp) -> std::ops::ControlFlow<End> {
        use std::ops::ControlFlow::Continue;

        if self.session.is_some() {
            self.queue_admin(taken, op, None).await?;
            return Continue(());
        }
        let (written, awaiting) = AwaitReplyWritten::pair();
        if self.queue_admin(taken, op, Some(written)).await? {
            return go_on_if(awaiting.reported().await);
        }
        Continue(())
    }

    /// Hand `op` to the admin worker as [`Self::hand_to_admin`] does. Yields
    /// whether it was handed over: with no room by its deadline it is answered
    /// `timed_out` here instead. Breaks, with `op` not handed over, once the
    /// writer has ended or the worker has stopped.
    async fn queue_admin(
        &mut self,
        taken: TakenRequest,
        op: AdminOp,
        written: Option<ReplyWritten>,
    ) -> std::ops::ControlFlow<End, bool> {
        use std::ops::ControlFlow::{Break, Continue};

        match self.hand_to_admin(taken, op, written).await {
            Ok(()) => Continue(true),
            Err(NotQueued::PeerGone) => Break(End::Broken),
            Err(NotQueued::TimedOut(taken)) => {
                self.answer(taken, timed_out()).await?;
                Continue(false)
            }
            Err(NotQueued::WorkerStopped(taken)) => {
                end_unanswered(&self.outbound, taken).await?;
                Continue(false)
            }
        }
    }

    /// Hand `op` to the admin worker, starting the worker with the first one
    /// and waiting for room in its queue.
    ///
    /// # Errors
    ///
    /// Why it was not handed over, by its deadline at the latest.
    async fn hand_to_admin(
        &mut self,
        taken: TakenRequest,
        op: AdminOp,
        written: Option<ReplyWritten>,
    ) -> std::result::Result<(), NotQueued> {
        let admin = self.admin.get_or_insert_with(|| {
            let (jobs_tx, jobs) = mpsc::channel(ADMIN_QUEUE);
            self.in_flight.spawn(run_admin(
                jobs,
                self.backends.clone(),
                self.outbound.clone(),
            ));
            jobs_tx
        });
        let place = tokio::select! {
            // The op running can hold the queue full up to the bound, and the
            // session of a peer that is gone does not wait for it.
            biased;
            () = self.outbound.closed() => return Err(NotQueued::PeerGone),
            place = admin.reserve() => place,
            () = tokio::time::sleep_until(taken.deadline()) => {
                return Err(NotQueued::TimedOut(taken));
            }
        };
        match place {
            Ok(place) => {
                place.send(AdminJob { taken, op, written });
                Ok(())
            }
            Err(_stopped) => Err(NotQueued::WorkerStopped(taken)),
        }
    }

    /// End the connection: have what it leaves open torn down, drop its
    /// lookups, then wait for its other reply tasks, for the daemon to let go
    /// of it (see [`closed_by_daemon`]) if the daemon is ending the
    /// connection, and for its writer.
    async fn finish(mut self, end: End, writer: JoinHandle<()>) {
        tracing::debug!(?end, "control connection ended");
        // A dropped connection, a crashed consumer's say, leaves no stream or
        // query running unread. The actor gone, there is nothing to end.
        if let Some(session) = &self.session
            && end != End::Daemon
        {
            let _ = self
                .cmd_tx
                .send(ServerCommand::EndSession(session.id))
                .await;
        }
        self.lookups.shutdown().await;
        // The admin worker ends once it has answered what it was handed, each
        // by its deadline, or the writer has ended.
        self.admin = None;
        while let Some(finished) = self.in_flight.join_next().await {
            all_replied(finished);
        }
        // The writer writes what is queued during this wait, and shuts the
        // connection only after it. The teardown bounds the wait for the
        // session: each of its steps has a limit. The exit deadline bounds
        // the shutdown drain.
        if end == End::Broken && (self.session.is_some() || self.shutdown_hold.is_some()) {
            tokio::select! {
                // Nothing is promised to a peer the writer gave up on.
                () = self.outbound.closed() => {}
                () = closed_by_daemon(&mut self.session, &mut self.shutdown_hold) => {}
            }
        }
        // The replies queued are written whichever way the connection ended.
        // The writer ends once the peer takes nothing for the stall limit.
        drop(self.outbound);
        let _ = writer.await;
    }
}

/// Run one connection's admin ops one at a time, in the order handed over,
/// queueing each reply before the next op starts (see [`run_admin_job`] for
/// the ones that reach their deadline). Ends when the connection hands over no
/// more and each op handed over has its answer, though one answered `timed_out`
/// may still be running; or once an op gives no answer, is refused with its
/// outcome unknown (a write that ended without a result), or its reply cannot
/// be queued. The ops behind that one are not run, and each is refused
/// `internal` while refusals can be queued. No op is started once the writer
/// has ended, whatever became of the one before it. Yields whether every op
/// was answered and its reply queued.
async fn run_admin(jobs: mpsc::Receiver<AdminJob>, backends: Backends, outbound: Outbound) -> bool {
    let mut queue = AdminQueue::new(jobs);
    while let Some(job) = queue.take_first().await {
        // An op answered `timed_out` ends with nothing to queue, so its end
        // does not tell whether the peer is still there.
        if outbound.is_closed() || !run_admin_job(job, &mut queue, &backends, &outbound).await {
            queue.close();
            while let Some(AdminJob { taken, written, .. }) = queue.take_first().await {
                if !taken.queue(&outbound, unanswered(), written).await {
                    break;
                }
            }
            return false;
        }
    }
    true
}

/// Run one admin op and answer it, `timed_out` if it has not ended by its
/// deadline. From then on the ops behind it in `queue` whose time runs out are
/// answered `timed_out` and not run. An op already at its deadline is not
/// started. Yields whether the worker goes on.
///
/// The op itself runs to its end whatever becomes of its answer (see
/// [`RunningOp`]). It is waited for until then, so that the next one starts
/// behind it, but for two cases, in which none is to start: every op has its
/// answer and `queue` is closed, or the writer has ended.
async fn run_admin_job(
    job: AdminJob,
    queue: &mut AdminQueue,
    backends: &Backends,
    outbound: &Outbound,
) -> bool {
    let AdminJob { taken, op, written } = job;
    let deadline = taken.deadline();
    if Instant::now() >= deadline {
        return taken.queue(outbound, timed_out(), written).await;
    }
    let mut running = RunningOp::start(taken.log_id(), op, backends.clone());
    tokio::select! {
        biased;
        reply = running.ended() => {
            let reply = reply.unwrap_or_else(unanswered);
            let known = !is_outcome_unknown(&reply);
            return taken.queue(outbound, reply, written).await && known;
        }
        () = outbound.closed() => return false,
        () = tokio::time::sleep_until(deadline) => {}
    }
    if !taken.queue(outbound, timed_out(), written).await {
        return false;
    }
    loop {
        let expired = tokio::select! {
            biased;
            reply = running.ended() => {
                log_late_end(running.id, reply.as_ref());
                return reply.is_some_and(|reply| !is_outcome_unknown(&reply));
            }
            () = outbound.closed() => return false,
            expired = queue.take_expired() => expired,
        };
        let Some(AdminJob { taken, written, .. }) = expired else {
            return true;
        };
        if !taken.queue(outbound, timed_out(), written).await {
            return false;
        }
    }
}

/// An admin op on a task of its own, which runs to its end though this is
/// dropped: a write cut short leaves its outcome unknown, and the op can hold
/// a lock that other connections' ops wait for. Only the end of the daemon's
/// process cuts it short.
///
/// How it ended is logged if this is dropped before [`ended`](Self::ended) has
/// told it, whether the op ends before that or after, and a write that ended
/// without a result included.
struct RunningOp {
    /// Its request's id, for the log.
    id: Option<u64>,
    /// `None` comes if it gives no reply.
    reply: oneshot::Receiver<Option<Reply>>,
}

impl RunningOp {
    /// Start `op`, which a request with this `id` asks for.
    fn start(id: Option<u64>, op: AdminOp, backends: Backends) -> Self {
        let (ended, reply) = oneshot::channel();
        tokio::spawn(async move {
            let reply = answer_or_lost(id, async {
                Some(match op {
                    AdminOp::GetConfig => backends.config_hub.get_config().await,
                    AdminOp::Settings(op) => dispatch_settings_op(op, &backends).await,
                })
            });
            if let Err(reply) = ended.send(reply.await) {
                log_late_end(id, reply.as_ref());
            }
        });
        Self { id, reply }
    }

    /// Wait for the op to end, and take its reply: `None` if it gave none. Not
    /// to be asked again once it has told. Cancel safe.
    async fn ended(&mut self) -> Option<Reply> {
        (&mut self.reply).await.ok().flatten()
    }
}

impl Drop for RunningOp {
    fn drop(&mut self) {
        // Closed before it is read: the op's task finds it closed and logs the
        // end itself, or the reply is here.
        self.reply.close();
        if let Ok(reply) = self.reply.try_recv() {
            log_late_end(self.id, reply.as_ref());
        }
    }
}

/// Log how an admin op ended that its asker hears nothing more of: it was
/// answered `timed_out`, or its connection's writer has ended. `reply` is
/// `None` if it ended without one.
fn log_late_end(id: Option<u64>, reply: Option<&Reply>) {
    tracing::info!(
        id,
        ok = reply.is_some_and(Reply::is_ok),
        code = ?reply.and_then(Reply::code),
        "an admin op has ended with nobody waiting for its reply"
    );
}

/// Put an authorized credential, config or mode op to what answers it.
async fn dispatch_settings_op(
    op: SettingsOp,
    Backends {
        dm,
        hub,
        config_hub,
    }: &Backends,
) -> Reply {
    match op {
        SettingsOp::Credential(op) => dispatch_credential_op(op, hub).await,
        SettingsOp::Config(op) => dispatch_config_op(op, config_hub).await,
        SettingsOp::SetMode { mode } => dispatch_set_mode(mode, config_hub).await,
        SettingsOp::CheckCredentials {
            brokerage,
            mode,
            credentials,
        } => crate::key_check::check_credentials(brokerage, mode, credentials, hub).await,
        SettingsOp::ProviderStatus => crate::key_check::provider_status(hub, config_hub, dm).await,
        SettingsOp::Provision { mode, brokerages } => {
            crate::provision::provision(mode, &brokerages, hub, config_hub, dm).await
        }
    }
}

/// Put `request` to the actor and wait for its reply, a refusal if none comes
/// by `deadline`. `None` if the actor took it and its answer was lost. Nothing
/// asked this way opens a query, so nobody waits for the reply to be written.
async fn ask_actor(
    request: ActorRequest,
    cmd_tx: &mpsc::Sender<ServerCommand>,
    deadline: Instant,
) -> Option<Reply> {
    let (reply, answer) = oneshot::channel();
    let command = ServerCommand::Request { request, reply };
    match hand_to_actor(cmd_tx, command, deadline).await {
        Ok(()) => Some(reply_by(answer, deadline).await?.reply),
        Err(why) => why.refusal(),
    }
}

/// Why a request for the actor has no answer from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NoAnswer {
    /// The actor took it and dropped it unanswered: whether it was carried out
    /// is not known.
    Lost,
    /// The actor had no room for it, or gave no answer, by the deadline. The
    /// actor does not start it after this.
    TimedOut,
    /// The actor has stopped, which it does only when the daemon is stopping,
    /// and did not take it.
    Stopped,
}

impl NoAnswer {
    /// The refusal that says so, or `None` for a lost answer, whose connection
    /// ends (see [`end_unanswered`]).
    fn refusal(self) -> Option<Reply> {
        match self {
            Self::Lost => None,
            Self::TimedOut => Some(timed_out()),
            Self::Stopped => Some(stopping()),
        }
    }
}

/// What the actor answers on `answer` by `deadline`.
async fn receive_by<T>(
    mut answer: oneshot::Receiver<T>,
    deadline: Instant,
) -> std::result::Result<T, NoAnswer> {
    if let Ok(answer) = tokio::time::timeout_at(deadline, &mut answer).await {
        return answer.map_err(|_| NoAnswer::Lost);
    }
    // Closed before it is read: the actor sees it closed, or its answer is here.
    answer.close();
    answer.try_recv().map_err(|_| NoAnswer::TimedOut)
}

/// The reply to a request handed to the actor, `timed_out` if none comes by
/// `deadline`. `None` if it was lost.
async fn reply_by(answer: oneshot::Receiver<Answer>, deadline: Instant) -> Option<Answered> {
    match receive_by(answer, deadline).await {
        Ok(answer) => Some(answer.reply_by(deadline).await),
        Err(why) => why.refusal().map(Answered::from),
    }
}

/// Hand `command`, a peer's request, to the actor, waiting for room in its
/// queue.
///
/// # Errors
///
/// [`NoAnswer::TimedOut`] if there is no room by `deadline`, and
/// [`NoAnswer::Stopped`] once the actor has stopped. `command` is dropped then,
/// and was certainly not carried out.
async fn hand_to_actor(
    cmd_tx: &mpsc::Sender<ServerCommand>,
    command: ServerCommand,
    deadline: Instant,
) -> std::result::Result<(), NoAnswer> {
    match tokio::time::timeout_at(deadline, cmd_tx.reserve()).await {
        Ok(Ok(place)) => {
            place.send(command);
            Ok(())
        }
        Ok(Err(_stopped)) => Err(NoAnswer::Stopped),
        Err(_elapsed) => Err(NoAnswer::TimedOut),
    }
}

/// Hand `command` to the actor and wait for what it answers on `answer`, both
/// by `deadline`.
async fn ask_for<T>(
    cmd_tx: &mpsc::Sender<ServerCommand>,
    command: ServerCommand,
    answer: oneshot::Receiver<T>,
    deadline: Instant,
) -> std::result::Result<T, NoAnswer> {
    hand_to_actor(cmd_tx, command, deadline).await?;
    receive_by(answer, deadline).await
}

/// The refusal of `op` on a connection that has not said `hello`.
fn needs_session(op: &SessionOp) -> Reply {
    refuse(
        Code::BadRequest,
        format!("{} needs a session: send hello first", op.name()),
    )
}

/// Wait until the daemon has let go of a connection: its session, if it has
/// had one, is gone (see [`SessionEntry::connection`]), and the shutdown, if it
/// asked for one, is done with it (see [`Connection::shutdown_hold`]). Pends
/// forever on a connection with neither.
async fn closed_by_daemon(
    session: &mut Option<SessionHandle>,
    shutdown_hold: &mut Option<HoldEnd>,
) {
    if session.is_none() && shutdown_hold.is_none() {
        return std::future::pending().await;
    }
    if let Some(session) = session {
        session.ended.reached().await;
    }
    if let Some(hold) = shutdown_hold {
        hold.reached().await;
    }
}

/// Spawn the diagnostics ticker: assemble the snapshot on cadence and publish
/// it on the diagnostics plane. `snapshot()` is async (the cache catalog does
/// I/O); awaiting it here keeps the ticker off the actor's critical path.
/// Unix/macOS only — the ticker publishes on an iceoryx2 plane, which does not
/// exist on Windows.
#[cfg(not(windows))]
fn spawn_diagnostics(
    dm: Datamancer,
    publisher: Iceoryx2DiagnosticsPublisher,
    interval: Duration,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            match dm.snapshot().await {
                Ok(snapshot) => {
                    if let Err(e) = publisher.publish(&snapshot) {
                        tracing::warn!(error = %e, "diagnostics publish failed");
                    }
                }
                Err(e) => {
                    tracing::warn!(error = %e, "diagnostics snapshot failed");
                }
            }
        }
    })
}

/// The two deadlines of an exit, counted from the signal.
struct ExitDeadlines {
    /// The steps before the drain end by here, half the budget.
    steps: tokio::time::Instant,
    /// The whole exit ends by here.
    exit: tokio::time::Instant,
}

impl ExitDeadlines {
    /// Start the exit's clock, then wait for the asker of a shutdown, if any,
    /// to have its reply written, for up to [`SHUTDOWN_REPLY_WAIT`] and within
    /// the steps' half of the budget. Every drain step takes its deadlines
    /// from here, so none can close the asker's connection before its reply.
    async fn after_shutdown_reply(
        shutdown_timeout: Duration,
        written: Option<AwaitReplyWritten>,
    ) -> Self {
        let deadlines = Self::from_now(shutdown_timeout);
        if let Some(written) = written {
            let limit = (tokio::time::Instant::now() + SHUTDOWN_REPLY_WAIT).min(deadlines.steps);
            match written.until(limit).await {
                ReplyWrite::Written => {}
                ReplyWrite::GivenUp => {
                    tracing::debug!("shutdown reply could not be written; the drain goes on");
                }
                ReplyWrite::TimedOut => {
                    tracing::debug!("shutdown reply not written in time; the drain goes on");
                }
            }
        }
        deadlines
    }

    fn from_now(shutdown_timeout: Duration) -> Self {
        let now = tokio::time::Instant::now();
        Self {
            steps: deadline_after(now, shutdown_timeout / 2),
            exit: deadline_after(now, shutdown_timeout),
        }
    }
}

/// A wait too long ever to end, and short enough to add to any `Instant`.
pub(crate) const FAR: Duration = Duration::from_hours(30 * 365 * 24);

/// `now + timeout`, or a deadline too far out ever to arrive when that sum
/// would overflow an `Instant`.
fn deadline_after(now: tokio::time::Instant, timeout: Duration) -> tokio::time::Instant {
    now.checked_add(timeout).unwrap_or_else(|| now + FAR)
}

/// How long the drain waits for the asker of a shutdown to have its reply
/// written: a local socket write takes far less unless the peer stops reading.
const SHUTDOWN_REPLY_WAIT: Duration = Duration::from_secs(1);

/// The deadline of the web surface's step before the drain: 5 s from now, or
/// `steps_deadline` if that comes first.
#[cfg(feature = "web-ui")]
fn step_deadline(steps_deadline: tokio::time::Instant) -> tokio::time::Instant {
    (tokio::time::Instant::now() + Duration::from_secs(5)).min(steps_deadline)
}

/// Run `drain_fut` to completion while still servicing `cmd_rx`: the accept
/// loop is aborted at the start of `drain`, but connection tasks already
/// spawned may still send a request. Reply `shutting_down` promptly so a
/// producer never blocks forever on its reply channel (which would otherwise
/// leave a wedged connection task and could stall a clean exit). Whatever is
/// still queued when the drain ends, or is cut off, is answered too, so a
/// shutdown that lost a race with another is handed `shutting_down`; nothing
/// waits for its connection to write that, so a process ending at once can
/// still close the connection first. `cmd_rx` is closed on return, with nothing
/// left in it: the sender of a later command learns that the actor has stopped
/// (see [`hand_to_actor`]). Returns `false` if `deadline` passed first.
async fn drain_servicing_late_requests(
    drain_fut: impl std::future::Future<Output = ()>,
    cmd_rx: &mut mpsc::Receiver<ServerCommand>,
    deadline: tokio::time::Instant,
) -> bool {
    tokio::pin!(drain_fut);
    let drained = tokio::time::timeout_at(deadline, async {
        let mut producers_open = true;
        loop {
            tokio::select! {
                // Biased so a finished drain always ends the loop and every
                // command still queued reaches the sweep below, which its
                // test can then hit every time rather than by chance.
                biased;
                () = &mut drain_fut => break,
                maybe = cmd_rx.recv(), if producers_open => match maybe {
                    Some(cmd) => answer_late(cmd),
                    None => producers_open = false,
                },
            }
        }
    })
    .await;
    // Closed first, so no command can slip in behind the sweep and be dropped
    // unanswered. A send under way at the close is waited for, up to the
    // deadline. With the deadline already past the sweep gets one poll, and
    // unconstrained that one takes everything queued.
    cmd_rx.close();
    let sweep = tokio::task::unconstrained(async {
        while let Some(cmd) = cmd_rx.recv().await {
            answer_late(cmd);
        }
    });
    let _ = tokio::time::timeout_at(deadline, sweep).await;
    drained.is_ok()
}

/// Answer a command sent to the actor after the actor loop ended: a request,
/// `hello` or shutdown hears `shutting_down`; the rest ask for nothing.
fn answer_late(cmd: ServerCommand) {
    match cmd {
        ServerCommand::Request { reply, .. } => {
            let _ = reply.send(stopping().into());
        }
        ServerCommand::Shutdown { reply, .. } => {
            let _ = reply.send(stopping());
        }
        ServerCommand::Hello { reply, .. } => {
            let _ = reply.send(Err(Box::new(stopping())));
        }
        #[cfg(not(windows))]
        ServerCommand::QueryFinished { .. } => {}
        // The drain has every session, and `run` cancelled the queries before
        // it, so there is nothing to end.
        ServerCommand::EndSession(_) => {}
        ServerCommand::HealthDue { .. } => {}
    }
}

/// A SIGTERM stream (Unix). Wrapped so `run` can `select!` on it.
#[cfg(unix)]
fn unix_terminate() -> Result<tokio::signal::unix::Signal> {
    Ok(tokio::signal::unix::signal(
        tokio::signal::unix::SignalKind::terminate(),
    )?)
}

#[cfg(test)]
pub(crate) mod tests {
    #[test]
    fn the_wire_switch_names_the_mode_and_where_it_came_from() {
        use crate::mode_file::{ModeState, SwitchState};
        use datamancer_core::{ModeFrom, Switch};
        use datamancer_provider::Mode;
        for (state, mode, from) in [
            (ModeState::Chosen(Mode::Live), "live", ModeFrom::Chosen),
            (ModeState::Default, "paper", ModeFrom::Default),
            (ModeState::Unreadable, "paper", ModeFrom::Unreadable),
        ] {
            assert_eq!(
                super::wire_switch(SwitchState::Standalone(state)),
                Switch::standalone(mode, from)
            );
        }
        assert_eq!(
            super::wire_switch(SwitchState::HostedWaiting),
            Switch::HostedWaiting
        );
        assert_eq!(
            super::wire_switch(SwitchState::Hosted(Mode::Live)),
            Switch::hosted("live")
        );
    }

    use super::*;
    use datamancer_client::protocol::control::{MAX_REMOTE_CLIENT_NAME, ServerLine};
    #[cfg(not(windows))]
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use tokio::io::BufReader;

    /// A socket that is no listener fails each accept at once, as one with no
    /// file descriptor left does.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_failing_accept_is_tried_again_after_a_pause() {
        let (socket, peer) = std::os::unix::net::UnixStream::pair().unwrap();
        drop(peer);
        socket.set_nonblocking(true).unwrap();
        let socket = std::os::fd::OwnedFd::from(socket);
        let listener = UnixListener::from_std(socket.into()).unwrap();

        let (logged, _guard) = capture_logs();
        let accepted = tokio::time::timeout(ACCEPT_PAUSE * 7 / 2, next_connection(&listener)).await;
        assert!(accepted.is_err(), "there is nobody to accept");
        let failures = logged().matches("control accept failed").count();
        assert_eq!(failures, 4, "at 0, 100, 200 and 300 ms");
    }

    #[test]
    fn an_exit_deadline_past_instant_range_does_not_panic() {
        let now = tokio::time::Instant::now();
        let deadlines = ExitDeadlines::from_now(Duration::MAX);
        assert!(deadlines.exit > now && deadlines.steps > now);
    }

    /// The effective prefix is the configured value scoped to this process,
    /// and a name derived from it parses back to that scoped prefix and the
    /// plain client id. A bad configured value is a config error naming the
    /// knob.
    #[cfg(not(windows))]
    #[test]
    fn effective_prefix_is_the_configured_prefix_scoped_to_this_process() {
        let effective = effective_service_prefix("datamancerd").expect("valid prefix");
        let expected_tail = format!("-{}", std::process::id());
        assert!(
            effective.as_str().starts_with("datamancerd/"),
            "{effective}"
        );
        assert!(effective.as_str().ends_with(&expected_tail), "{effective}");
        let name = DataServiceName::new(&effective, 7);
        let parsed: DataServiceName = name.to_string().parse().expect("advertised shape");
        assert_eq!(parsed.prefix().as_str(), effective.as_str());
        assert_eq!(parsed.client_id(), 7);
        let empty = effective_service_prefix("")
            .expect_err("empty prefix")
            .to_string();
        assert!(empty.contains("[server].service_prefix"), "{empty}");
        assert!(empty.contains("empty"), "{empty}");
        assert!(effective_service_prefix(&"p".repeat(300)).is_err());
    }

    #[cfg(not(windows))]
    #[test]
    fn two_boots_in_one_second_get_different_prefixes() {
        let boot = |nanos| {
            let now = std::time::UNIX_EPOCH + Duration::new(1_729_600_000, nanos);
            scoped_at("datamancerd", now, 4321).expect("valid prefix")
        };
        assert_ne!(boot(1_000), boot(2_000));
    }

    #[cfg(not(windows))]
    #[test]
    fn host_global_open_error_names_the_stale_service_and_the_recovery() {
        use datamancer::transport::TransportError;
        let stale = host_global_open_error(
            "diagnostics publisher",
            &TransportError::StaleService("datamancer/diagnostics".to_string()),
        );
        let text = stale.to_string();
        assert!(text.contains("diagnostics publisher"), "{text}");
        assert!(text.contains("datamancer/diagnostics"), "{text}");
        assert!(text.contains("marked for destruction"), "{text}");
        assert!(
            text.contains("Recovering from a crashed predecessor"),
            "{text}"
        );
        let other = host_global_open_error(
            "diagnostics publisher",
            &TransportError::Service("ExceedsMaxNumberOfNodes".to_string()),
        );
        let text = other.to_string();
        assert!(text.contains("ExceedsMaxNumberOfNodes"), "{text}");
        assert!(!text.contains("Recovering"), "{text}");
    }

    /// A client's pump holds an event its sink refused for want of a
    /// consumer, and delivers it once one attaches, ahead of what follows:
    /// nothing the stream was sent is lost to a late consumer.
    #[cfg(not(windows))]
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_pump_holds_what_no_consumer_took_until_one_attaches() {
        use datamancer::transport::{DataSubscriber, Polled};
        use datamancer::{Price, ProviderId, Quantity, Seq, Trade};

        let node = create_node().expect("node");
        let prefix = effective_service_prefix("pump-hold-test").expect("prefix");
        let sink =
            Arc::new(Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, 0)).expect("sink"));
        let print = |seq: u64| {
            let ts = i64::try_from(seq).expect("small");
            datamancer::MarketEvent::Trade(Trade {
                instrument: Instrument::from_static(ProviderId::from_static("fake"), "AAPL"),
                source_ts: Timestamp(ts),
                rx_ts: Timestamp(ts),
                seq: Seq(seq),
                price: Price::from_f64_round(1.0),
                size: Quantity::from_units(1),
            })
        };
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        let (_closing, closed) = watch::channel(false);
        let pump = spawn_pump(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            closed,
            no_tear_down(),
        );
        tx.send(print(0)).await.expect("queued");
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut sub = DataSubscriber::open(&node, sink.data_service_name()).expect("subscriber");
        tx.send(print(1)).await.expect("queued");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut seqs = Vec::new();
        while seqs.len() < 2 && tokio::time::Instant::now() < deadline {
            match sub.poll().expect("poll") {
                Polled::Events(events) => seqs.extend(events.into_iter().filter_map(|ev| ev.seq())),
                Polled::Closed { .. } => break,
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(seqs, [Seq(0), Seq(1)], "held {}", sub.held_len());
        drop(tx);
        pump.await.expect("the pump ends with its stream");
    }

    /// A session can have events before its consumer attaches, which it does
    /// some time after the `hello` reply names the service. A consumer that
    /// attaches then resolves the pair's symbol and receives its events.
    #[cfg(not(windows))]
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_consumer_attaching_after_the_hello_reply_receives_the_pairs_events() {
        use datamancer::transport::{DataSubscriber, Polled};
        use datamancer::{Control, EventKind, Price, ProviderId, Quantity, Seq, Trade};

        let node = create_node().expect("node");
        let prefix = effective_service_prefix("late-attach-test").expect("prefix");
        let sink =
            Arc::new(Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, 0)).expect("sink"));
        let aapl = Instrument::from_static(ProviderId::from_static("fake"), "AAPL");
        let acknowledged = datamancer::MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::Stream {
                subscription: datamancer::SubscriptionRef {
                    instrument: aapl.clone(),
                    kind: EventKind::Trade,
                },
                state: datamancer::SubscriptionState::Up {
                    data: datamancer::MarketDataState::Unknown,
                },
            },
        });
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(acknowledged).await.expect("queued");
        let (_closing, closed) = watch::channel(false);
        let pump = spawn_pump(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            closed,
            no_tear_down(),
        );
        // The acknowledgement is ready well before the consumer attaches.
        tokio::time::sleep(Duration::from_millis(200)).await;
        let mut sub = DataSubscriber::open(&node, sink.data_service_name()).expect("subscriber");
        tx.send(datamancer::MarketEvent::Trade(Trade {
            instrument: aapl,
            source_ts: Timestamp(2),
            rx_ts: Timestamp(2),
            seq: Seq(1),
            price: Price::from_f64_round(1.0),
            size: Quantity::from_units(1),
        }))
        .await
        .expect("queued");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let mut seen = Vec::new();
        while seen.len() < 2 && tokio::time::Instant::now() < deadline {
            match sub.poll().expect("poll") {
                Polled::Events(events) => seen.extend(events),
                Polled::Closed { .. } => break,
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(
            seen.len(),
            2,
            "the consumer saw {seen:?}, holding {} for an announcement",
            sub.held_len()
        );
        drop(tx);
        pump.await.expect("the pump ends with its stream");
    }

    /// A client closed before its consumer attaches does not wait for one:
    /// its pump gives up the event the sink refuses and ends, well inside the
    /// close's own bound.
    #[cfg(not(windows))]
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_client_closed_before_its_consumer_attaches_ends_its_pump_promptly() {
        let node = create_node().expect("node");
        let prefix = effective_service_prefix("close-before-attach-test").expect("prefix");
        let sink =
            Arc::new(Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, 0)).expect("sink"));
        let (tx, rx) = tokio::sync::mpsc::channel::<datamancer::MarketEvent>(8);
        let (closing, closed) = watch::channel(false);
        let pump = spawn_pump(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            closed,
            no_tear_down(),
        );
        tx.send(one_trade()).await.expect("queued");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!pump.is_finished(), "the pump holds the refused event");
        closing.send_replace(true);
        tokio::time::timeout(Duration::from_millis(500), pump)
            .await
            .expect("the pump ends without waiting for a consumer")
            .expect("the pump did not panic");
    }

    /// An idle client whose consumer has attached has no command in flight
    /// while its pump runs on, though the pump watches the client's close.
    #[cfg(not(windows))]
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn an_idle_client_whose_consumer_attached_does_not_close_beside_the_flush() {
        use datamancer::transport::DataSubscriber;

        let node = create_node().expect("node");
        let prefix = effective_service_prefix("idle-after-attach-test").expect("prefix");
        let sink =
            Arc::new(Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, 0)).expect("sink"));
        let (tx, rx) = tokio::sync::mpsc::channel::<datamancer::MarketEvent>(8);
        let mut entry = closing_entry(Arc::clone(&sink) as Arc<dyn EventSink>);
        entry.pump = spawn_pump(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            entry.closing.subscribe(),
            no_tear_down(),
        );
        let _consumer = DataSubscriber::open(&node, sink.data_service_name()).expect("subscriber");

        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while entry.commands_in_flight() > 0 && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!entry.pump.is_finished(), "the pump still runs");
        assert_eq!(entry.commands_in_flight(), 0);
        assert!(!entry.closes_beside_flush());
        drop(tx);
    }

    /// A client whose consumer has not attached yet has no command in flight:
    /// its pump holding an event for that consumer is not counted as one.
    #[cfg(not(windows))]
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_client_awaiting_its_consumer_has_no_command_in_flight() {
        let node = create_node().expect("node");
        let prefix = effective_service_prefix("adv-awaiting-attach").expect("prefix");
        let sink =
            Arc::new(Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, 0)).expect("sink"));
        let (tx, rx) = tokio::sync::mpsc::channel::<datamancer::MarketEvent>(8);
        let mut entry = closing_entry(Arc::clone(&sink) as Arc<dyn EventSink>);
        entry.pump = spawn_pump(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            entry.closing.subscribe(),
            no_tear_down(),
        );
        tx.send(one_trade()).await.expect("queued");
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(entry.commands_in_flight(), 0, "no command was queued");
        assert!(
            !entry.closes_beside_flush(),
            "an idle client closes before the flush"
        );
        drop(tx);
    }

    /// A pump waiting on a reader that has stopped ends as soon as it is
    /// aborted and lets go of the sink, round after round, so a torn-down
    /// client leaves no task or publisher behind.
    #[cfg(not(windows))]
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_pump_waiting_on_a_stalled_reader_ends_when_aborted() {
        use datamancer::transport::DataSubscriber;
        use datamancer::{Price, ProviderId, Quantity, Seq, Trade};

        let node = create_node().expect("node");
        let prefix = effective_service_prefix("pump-abort-test").expect("prefix");
        for round in 0..3 {
            let sink = Arc::new(
                Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, round)).expect("sink"),
            );
            let _reader = DataSubscriber::open(&node, sink.data_service_name()).expect("reader");
            let released = Arc::downgrade(&sink);
            let events = futures::stream::iter((0_i64..).map(|ts| {
                datamancer::MarketEvent::Trade(Trade {
                    instrument: Instrument::from_static(ProviderId::from_static("fake"), "AAPL"),
                    source_ts: Timestamp(ts),
                    rx_ts: Timestamp(ts),
                    seq: Seq(u64::try_from(ts).expect("non-negative")),
                    price: Price::from_f64_round(1.0),
                    size: Quantity::from_units(1),
                })
            }));
            let (_closing, closed) = watch::channel(false);
            let pump = spawn_pump(events, sink as Arc<dyn EventSink>, closed, no_tear_down());
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(
                !pump.is_finished(),
                "round {round}: the pump waits on the full queue"
            );

            pump.abort();
            let ended = tokio::time::timeout(Duration::from_secs(2), pump)
                .await
                .unwrap_or_else(|_| panic!("round {round}: the aborted pump is still running"));
            assert!(ended.expect_err("aborted").is_cancelled(), "round {round}");
            assert!(
                released.upgrade().is_none(),
                "round {round}: the aborted pump still holds the sink"
            );
        }
    }

    /// A sink whose flush never returns.
    struct StuckSink;

    #[async_trait]
    impl EventSink for StuckSink {
        async fn publish(&self, _: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            datamancer::traits::PublishOutcome::Delivered
        }

        async fn flush(&self) -> datamancer::Result<()> {
            std::future::pending().await
        }
    }

    /// A sink that fails every publish for `cause`, and none as a refusal
    /// for want of a consumer.
    struct FailingSink {
        cause: datamancer::traits::SinkFailure,
        publishes: std::sync::atomic::AtomicUsize,
    }

    impl FailingSink {
        fn new(cause: datamancer::traits::SinkFailure) -> Self {
            Self {
                cause,
                publishes: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    #[async_trait]
    impl EventSink for FailingSink {
        async fn publish(&self, ev: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            self.publishes.fetch_add(1, Ordering::SeqCst);
            datamancer::traits::PublishOutcome::Failed {
                event: ev,
                cause: self.cause.clone(),
            }
        }

        async fn flush(&self) -> datamancer::Result<()> {
            Ok(())
        }
    }

    /// A pump's way to have its client torn down, with nothing listening.
    fn no_tear_down() -> TearDown {
        TearDown {
            session: SessionId(0),
            cmd_tx: mpsc::channel(1).0,
            on_connection: false,
        }
    }

    fn one_trade() -> datamancer::MarketEvent {
        use datamancer::{Price, ProviderId, Quantity, Seq, Trade};

        datamancer::MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("fake"), "AAPL"),
            source_ts: datamancer::Timestamp(1),
            rx_ts: datamancer::Timestamp(1),
            seq: Seq(1),
            price: Price::from_f64_round(1.0),
            size: Quantity::from_units(1),
        })
    }

    /// Run a pump over one event into a [`FailingSink`] to its end, and
    /// answer what it asked of the actor.
    #[cfg(not(windows))]
    async fn asked_by_a_failing_pump(
        session: SessionId,
        events: impl futures::Stream<Item = datamancer::MarketEvent> + Send + Unpin + 'static,
        closing: bool,
    ) -> Option<ServerCommand> {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
        let (_closing, closed) = watch::channel(closing);
        let tear_down = TearDown {
            session,
            cmd_tx,
            on_connection: false,
        };
        spawn_pump(
            events,
            Arc::new(FailingSink::new(datamancer::traits::SinkFailure::Closed)),
            closed,
            tear_down,
        );
        tokio::time::timeout(Duration::from_secs(2), cmd_rx.recv())
            .await
            .expect("the pump ends")
    }

    /// A pump whose sink fails asks the actor to tear its client down.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_failed_pump_tears_its_client_down() {
        let events = futures::stream::iter([one_trade()]).chain(futures::stream::pending());

        let asked = asked_by_a_failing_pump(SessionId(7), events, false).await;

        let Some(ServerCommand::EndSession(session)) = asked else {
            panic!("the pump asked for no teardown");
        };
        assert_eq!(session, SessionId(7));
    }

    /// A pump whose stream ends with its client not closing asks the actor to
    /// tear its client down, once.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_pump_whose_stream_ends_tears_its_client_down() {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
        let (_closing, closed) = watch::channel(false);
        let session = SessionId(7);

        let pump = spawn_pump(
            futures::stream::empty(),
            Arc::new(FailingSink::new(datamancer::traits::SinkFailure::Closed)),
            closed,
            TearDown {
                session,
                cmd_tx,
                on_connection: false,
            },
        );

        assert_one_hangup(&mut cmd_rx, Some(session)).await;
        pump.await.expect("the pump ends");
    }

    /// A pump whose client is already closing asks for nothing, whether its
    /// sink fails or its stream ends.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_pump_of_a_closing_client_asks_for_no_teardown() {
        let session = SessionId(0);
        let ended = asked_by_a_failing_pump(session, futures::stream::empty(), true).await;
        assert!(ended.is_none(), "a stream that ends");

        let events = futures::stream::iter([one_trade()]);
        let failed = asked_by_a_failing_pump(session, events, true).await;
        assert!(failed.is_none(), "a sink that fails");
    }

    /// Put `request` to `server` and wait for its reply.
    #[cfg(not(windows))]
    async fn answer_of(server: &mut Server, request: ActorRequest) -> Reply {
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        let (reply, answer) = oneshot::channel();
        let _ = server
            .handle(ServerCommand::Request { request, reply }, &cmd_tx)
            .await;
        settled(answer).await
    }

    /// The reply to a request the actor was handed, whose answer comes on
    /// `answer`.
    async fn settled(answer: oneshot::Receiver<Answer>) -> Reply {
        let deadline = Instant::now() + Duration::from_secs(5);
        let answered = reply_by(answer, deadline).await;
        answered.expect("answered").reply
    }

    /// The push queue of a connection whose writer is gone.
    fn unread_pushes() -> PushQueue {
        PushQueue {
            lines: mpsc::channel(1).0.downgrade(),
            health: watch::channel(None).0,
        }
    }

    /// Say `hello` to `server` as `name`: its answer, and what the connection
    /// waits on for the session's end.
    async fn hello_as(server: &mut Server, name: &str) -> (Refused<Opened>, HoldEnd) {
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        let (hold, gone) = Hold::pair();
        let (reply, answer) = oneshot::channel();
        let hello = ServerCommand::Hello {
            client: name.to_string(),
            hold,
            pushes: unread_pushes(),
            plane: DataPlane::Service,
            reply,
        };
        let _ = server.handle(hello, &cmd_tx).await;
        (answer.await.expect("answered"), gone)
    }

    /// Say `hello` to `server` as `name`, which it must accept.
    #[cfg(not(windows))]
    async fn open_session_as(server: &mut Server, name: &str) -> (SessionId, HoldEnd) {
        let (opened, gone) = hello_as(server, name).await;
        let (session, _) = opened.expect("a session is opened");
        (session, gone)
    }

    /// `hello` creates a session under its client's name and answers the
    /// daemon's version, its two figures and the session's data service.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn hello_creates_a_session_and_answers_the_figures() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());

        let (opened, _gone) = hello_as(&mut server, "c").await;

        let (session, reply) = opened.expect("a session is opened");
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.version(), Some(env!("CARGO_PKG_VERSION")));
        assert_eq!(reply.heartbeat_ms(), Some(1_000));
        assert_eq!(reply.answer_within_ms(), Some(35_000));
        let service = reply.service().expect("a service name");
        assert!(service.parse::<DataServiceName>().is_ok(), "{service}");
        assert!(server.sessions.contains_key(&session));
        assert_eq!(server.names.get("c"), Some(&session));
        let listed = answer_of(&mut server, ActorRequest::ListClients).await;
        assert_eq!(listed.clients(), Some(&["c".to_string()][..]));
    }

    /// `watch-health` answers the daemon's view in its reply, and a session
    /// that has ended is refused it.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn watch_health_answers_the_view_at_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, _gone) = open_session_as(&mut server, "c").await;
        let watch = || ActorRequest::Session {
            session,
            op: SessionOp::WatchHealth,
        };

        let reply = answer_of(&mut server, watch()).await;

        assert!(reply.is_ok(), "{reply:?}");
        let view = reply.health().expect("the view");
        assert_eq!(
            view.daemon.version.as_deref(),
            Some(env!("CARGO_PKG_VERSION"))
        );
        assert_eq!(view.daemon.switch, Some(server.stamp.switch()));

        let close = ActorRequest::Session {
            session,
            op: SessionOp::Close,
        };
        assert!(answer_of(&mut server, close).await.is_ok());
        let reply = answer_of(&mut server, watch()).await;
        assert_eq!(reply.code(), Some(Code::SessionClosed), "{reply:?}");
    }

    /// A provider the daemon does not have, in `state`.
    #[cfg(not(windows))]
    fn other_provider(state: datamancer::ProviderState) -> datamancer_core::ProviderHealth {
        serde_json::from_value(serde_json::json!({
            "provider": "other",
            "state": state,
            "detail": null,
            "notices": [],
        }))
        .expect("a provider's health")
    }

    /// The view `server` would answer, with a provider in `state` that it
    /// does not have.
    #[cfg(not(windows))]
    fn view_with_other(server: &Server, state: datamancer::ProviderState) -> HealthView {
        let mut view = server.health_view();
        view.providers.push(other_provider(state));
        view
    }

    /// Open a session on `server`, watching health if `watching`, and give
    /// its health slot to read.
    #[cfg(not(windows))]
    async fn open_with_slot(
        server: &mut Server,
        watching: bool,
    ) -> (SessionId, watch::Receiver<Option<HealthView>>, HoldEnd) {
        let (session, gone) = open_session_as(server, "c").await;
        let (health, slot) = watch::channel(None);
        let entry = server.sessions.get_mut(&session).expect("just opened");
        entry.pushes.health = health;
        if watching {
            let answer = ask_to_watch(server, session).await;
            write_answer(answer).await;
        }
        (session, slot, gone)
    }

    /// Hand `server` a `watch-health` of `session`: where its answer comes.
    #[cfg(not(windows))]
    async fn ask_to_watch(server: &mut Server, session: SessionId) -> oneshot::Receiver<Answer> {
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        let (reply, answer) = oneshot::channel();
        let op = SessionOp::WatchHealth;
        let request = ActorRequest::Session { session, op };
        let _ = server
            .handle(ServerCommand::Request { request, reply }, &cmd_tx)
            .await;
        answer
    }

    /// Queue what comes on `answer` on `outbound`, as its connection does.
    #[cfg(not(windows))]
    async fn queue_on(outbound: &Outbound, answer: oneshot::Receiver<Answer>) -> bool {
        let deadline = Instant::now() + ANSWER_WITHIN;
        let taken = TakenRequest::new(Some(RequestId::new(1)), deadline);
        queue_answer(outbound, taken, reply_by(answer, deadline)).await
    }

    /// Write the health view that comes on `answer` whole to a peer.
    #[cfg(not(windows))]
    async fn write_answer(answer: oneshot::Receiver<Answer>) {
        let (peer, daemon_side) = tokio::io::duplex(8192);
        let (outbound, writer) = spawn_writer(daemon_side);
        assert!(queue_on(&outbound, answer).await, "queued");
        drop(outbound);
        writer.await.expect("the writer ends");
        let mut lines = BufReader::new(peer).lines();
        let reply = next_reply(&mut lines).await.expect("a reply");
        assert!(reply.health().is_some(), "{reply:?}");
    }

    /// Have `session`, which is watching health, last given a view that
    /// `server`'s own differs from.
    #[cfg(not(windows))]
    fn give_a_stale_view(server: &mut Server, session: SessionId) {
        let stale = view_with_other(server, datamancer::ProviderState::Idle);
        let entry = server.sessions.get_mut(&session).expect("open");
        let watching = entry.health.as_mut().expect("watching");
        watching.last_given = HealthWatch::given(&stale);
    }

    /// Hand `server` a tick of the health compare.
    #[cfg(not(windows))]
    async fn tick_health(server: &mut Server) {
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        let (compared, _done) = oneshot::channel();
        let due = ServerCommand::HealthDue { compared };
        let _ = server.handle(due, &cmd_tx).await;
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_health_tick_with_no_change_gives_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (_, slot, _gone) = open_with_slot(&mut server, true).await;

        for _ in 0..3 {
            tick_health(&mut server).await;
        }

        assert_eq!(*slot.borrow(), None);
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_health_tick_after_a_change_gives_the_view_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, mut slot, _gone) = open_with_slot(&mut server, true).await;
        give_a_stale_view(&mut server, session);

        tick_health(&mut server).await;

        let given = slot.borrow_and_update().clone().expect("a view is given");
        assert_eq!(given.providers, server.health_view().providers);
        assert_eq!(given.daemon.switch, Some(server.stamp.switch()));
        tick_health(&mut server).await;
        assert!(!slot.has_changed().expect("open"), "given twice");
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_session_not_watching_is_given_no_health() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        server.max_clients = 2;
        let (_, unwatched, _gone) = open_with_slot(&mut server, false).await;
        // One that does watch, so the tick has a view to give.
        let (watching, _other_gone) = open_session_as(&mut server, "watching").await;
        let answer = ask_to_watch(&mut server, watching).await;
        write_answer(answer).await;
        give_a_stale_view(&mut server, watching);

        tick_health(&mut server).await;

        assert_eq!(*unwatched.borrow(), None);
    }

    /// Once the daemon is shutting down a session is given no view, and one
    /// its connection has yet to write is taken back.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_draining_daemon_gives_no_health() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, slot, _gone) = open_with_slot(&mut server, true).await;
        give_a_stale_view(&mut server, session);
        tick_health(&mut server).await;
        assert!(slot.borrow().is_some(), "a view waits to be written");

        server.draining = true;
        server.tell_sessions_closing();
        assert_eq!(*slot.borrow(), None, "sent behind `closing`");
        give_a_stale_view(&mut server, session);
        tick_health(&mut server).await;

        assert_eq!(*slot.borrow(), None);
    }

    /// A `watch-health` answers the newest view, so an older one still
    /// waiting to be written is not sent behind it, and a later view is
    /// compared with the one answered.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn asking_for_health_again_takes_back_an_unwritten_view() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, slot, _gone) = open_with_slot(&mut server, true).await;
        give_a_stale_view(&mut server, session);
        tick_health(&mut server).await;
        assert!(slot.borrow().is_some(), "a view waits to be written");
        give_a_stale_view(&mut server, session);

        let answer = ask_to_watch(&mut server, session).await;
        write_answer(answer).await;

        assert_eq!(*slot.borrow(), None);
        tick_health(&mut server).await;
        assert_eq!(*slot.borrow(), None, "given what the reply carried");
    }

    /// A change found while the `watch-health` reply is still to be written is
    /// given by the first tick after it is.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_health_push_never_precedes_the_watch_health_reply() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, slot, _gone) = open_with_slot(&mut server, false).await;
        let answer = ask_to_watch(&mut server, session).await;
        give_a_stale_view(&mut server, session);

        tick_health(&mut server).await;
        assert_eq!(*slot.borrow(), None, "given ahead of the reply");
        write_answer(answer).await;
        tick_health(&mut server).await;

        assert!(slot.borrow().is_some(), "the change was lost");
    }

    /// Each ask holds the pushes until its own reply is written, though an
    /// earlier one's has been.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_second_ask_holds_health_until_its_reply_is_written() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, slot, _gone) = open_with_slot(&mut server, true).await;
        let answer = ask_to_watch(&mut server, session).await;
        give_a_stale_view(&mut server, session);

        tick_health(&mut server).await;
        assert_eq!(*slot.borrow(), None, "given ahead of the second reply");
        write_answer(answer).await;
        tick_health(&mut server).await;

        assert!(slot.borrow().is_some(), "the change was lost");
    }

    /// A `watch-health` asked before the connection has begun to write the last
    /// one's reply is told to retry later and changes nothing: that reply
    /// carries its view, the change found meanwhile is given behind it, and the
    /// same request is then served.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_health_ask_before_the_last_is_answered_is_told_to_retry_later() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, slot, _gone) = open_with_slot(&mut server, false).await;
        let first = ask_to_watch(&mut server, session).await;
        give_a_stale_view(&mut server, session);

        let second = ask_to_watch(&mut server, session).await;

        let refusal = settled(second).await;
        assert_eq!(refusal.code(), Some(Code::SessionBusy), "{refusal:?}");
        assert_eq!(refusal.verdict(), Some(Verdict::Later), "{refusal:?}");
        tick_health(&mut server).await;
        assert_eq!(*slot.borrow(), None, "given ahead of the first reply");
        write_answer(first).await;
        tick_health(&mut server).await;
        assert!(slot.borrow().is_some(), "the change was lost");
        let third = ask_to_watch(&mut server, session).await;
        write_answer(third).await;
    }

    /// A writer to `inner` whose peer has the bytes of a write before that
    /// write returns: the first one returns only once `release` is told.
    #[cfg(not(windows))]
    struct ReturnsLate<W> {
        inner: W,
        /// What `inner` took of the write that has yet to return.
        taken: Option<usize>,
        release: Option<oneshot::Receiver<()>>,
    }

    #[cfg(not(windows))]
    impl<W: tokio::io::AsyncWrite + Unpin> tokio::io::AsyncWrite for ReturnsLate<W> {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let taken = match self.taken {
                Some(taken) => taken,
                None => std::task::ready!(Pin::new(&mut self.inner).poll_write(cx, buf))?,
            };
            self.taken = Some(taken);
            if let Some(release) = &mut self.release {
                let _ = std::task::ready!(Pin::new(release).poll(cx));
            }
            self.release = None;
            self.taken = None;
            Poll::Ready(Ok(taken))
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<std::io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    /// A peer that has read the whole `watch-health` reply may ask again at
    /// once, though the daemon's write of it has not returned. The pushes are
    /// then held until the second reply is written.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_read_the_reply_and_asks_again_is_served() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, _slot, _gone) = open_with_slot(&mut server, false).await;
        let (peer, inner) = tokio::io::duplex(65536);
        let (release, released) = oneshot::channel();
        let (outbound, _writer) = spawn_writer(ReturnsLate {
            inner,
            taken: None,
            release: Some(released),
        });
        let entry = server.sessions.get_mut(&session).expect("open");
        entry.pushes = outbound.pushes();
        let mut lines = BufReader::new(peer).lines();
        let first = ask_to_watch(&mut server, session).await;
        assert!(queue_on(&outbound, first).await, "queued");
        let reply = next_reply(&mut lines).await.expect("the first reply");
        assert!(reply.health().is_some(), "{reply:?}");

        let second = ask_to_watch(&mut server, session).await;

        let (reply, written) = match second.await.expect("an answer") {
            Answer::Awaited { reply, written } => (*reply, written),
            refused => panic!("the second ask was not served: {refused:?}"),
        };
        give_a_stale_view(&mut server, session);
        tick_health(&mut server).await;
        release.send(()).expect("the first write has yet to return");
        run_clock(Duration::ZERO).await;
        tick_health(&mut server).await;
        let id = Some(RequestId::new(2));
        assert!(outbound.queue(id, reply, Some(written)).await, "queued");
        // `next_reply` would pass over a push that came first.
        let line = lines.next_line().await.expect("read").expect("open");
        let reply: Reply = serde_json::from_str(&line).expect("a reply, not a push");
        assert!(reply.health().is_some(), "{reply:?}");
        run_clock(Duration::ZERO).await;
        tick_health(&mut server).await;
        let change = next_health_push(&mut lines).await;
        assert!(change.is_some(), "the change was lost");
    }

    /// Hand `server` a `watch-health` of `session` whose asker is gone as the
    /// actor answers, past its look at whether it is.
    #[cfg(not(windows))]
    fn ask_and_give_up(server: &mut Server, session: SessionId) {
        let (reply, answer) = oneshot::channel();
        drop(answer);
        server.watch_health(session, reply);
    }

    /// An ask whose asker has given up leaves the watch the session had: a
    /// view waiting to be written stays, and a later change is given.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn an_ask_given_up_on_leaves_the_watch_before_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, mut slot, _gone) = open_with_slot(&mut server, true).await;
        give_a_stale_view(&mut server, session);
        tick_health(&mut server).await;
        let waiting = slot.borrow_and_update().clone();
        assert!(waiting.is_some(), "a view waits to be written");

        ask_and_give_up(&mut server, session);

        assert_eq!(*slot.borrow_and_update(), waiting);
        give_a_stale_view(&mut server, session);
        tick_health(&mut server).await;
        assert!(slot.has_changed().expect("open"), "the watch has ended");
    }

    /// The same of a view the connection has written: it is not put back, so
    /// it is not sent twice, and a later change is.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn an_ask_given_up_on_sends_no_written_view_again() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, _slot, _gone) = open_with_slot(&mut server, true).await;
        let (peer, daemon_side) = tokio::io::duplex(8192);
        let (outbound, _writer) = spawn_writer(daemon_side);
        let entry = server.sessions.get_mut(&session).expect("open");
        entry.pushes = outbound.pushes();
        let mut lines = BufReader::new(peer).lines();
        give_a_stale_view(&mut server, session);
        tick_health(&mut server).await;
        next_health_push(&mut lines).await.expect("the change");

        ask_and_give_up(&mut server, session);

        assert_eq!(next_health_push(&mut lines).await, None, "sent twice");
        give_a_stale_view(&mut server, session);
        tick_health(&mut server).await;
        let later = next_health_push(&mut lines).await;
        assert!(later.is_some(), "the watch has ended");
    }

    /// A session that closes with a view waiting to be written is not sent it
    /// behind the reply to its `close`.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_closed_session_is_sent_no_health_after_its_reply() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, slot, _gone) = open_with_slot(&mut server, true).await;
        give_a_stale_view(&mut server, session);
        tick_health(&mut server).await;
        assert!(slot.borrow().is_some(), "a view waits to be written");

        let op = SessionOp::Close;
        let reply = answer_of(&mut server, ActorRequest::Session { session, op }).await;

        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(*slot.borrow(), None, "sent behind the reply");
        tick_health(&mut server).await;
        assert_eq!(*slot.borrow(), None);
    }

    /// A session whose `watch-health` reply cannot be written, its connection
    /// ending, is given nothing: whether its writer has ended or the task that
    /// was to queue the reply is gone.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_watch_health_reply_never_written_gives_no_health() {
        for writer_ended in [true, false] {
            let dir = tempfile::tempdir().expect("tempdir");
            let dm = Datamancer::builder().build().expect("build");
            let mut server = test_server(dm, dir.path());
            let (session, slot, _gone) = open_with_slot(&mut server, false).await;
            let answer = ask_to_watch(&mut server, session).await;
            give_a_stale_view(&mut server, session);
            if writer_ended {
                let (peer, daemon_side) = tokio::io::duplex(1);
                drop(peer);
                let (outbound, _writer) = spawn_writer(daemon_side);
                queue_on(&outbound, answer).await;
                outbound.closed().await;
            } else {
                drop(answer);
            }

            for _ in 0..2 {
                tick_health(&mut server).await;
                assert_eq!(*slot.borrow(), None, "writer ended: {writer_ended}");
            }
        }
    }

    /// However long the actor was busy with something else, a session is sent
    /// at most one view an interval.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn ticks_behind_a_busy_actor_send_one_view_per_interval() {
        const INTERVAL: Duration = Duration::from_millis(100);
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, _slot, _gone) = open_with_slot(&mut server, true).await;
        let (peer, daemon_side) = tokio::io::duplex(65536);
        let (outbound, _writer) = spawn_writer(daemon_side);
        server.sessions.get_mut(&session).expect("open").pushes = outbound.pushes();
        let mut lines = BufReader::new(peer).lines();
        let (cmd_tx, mut cmd_rx) = mpsc::channel(256);
        let ticking = tokio::spawn(health_ticks(cmd_tx.clone(), INTERVAL));

        // The actor is busy until halfway between two ticks.
        tokio::time::sleep(INTERVAL * 5 + INTERVAL / 2).await;
        let until = Instant::now() + INTERVAL * 4;
        let mut sent = Vec::new();
        while let Ok(Some(command)) = tokio::time::timeout_at(until, cmd_rx.recv()).await {
            // A provider changes between two compares.
            give_a_stale_view(&mut server, session);
            let _ = server.handle(command, &cmd_tx).await;
            lines.next_line().await.expect("reads").expect("a push");
            sent.push(Instant::now());
        }
        ticking.abort();

        assert!(sent.len() > 1, "the compares stopped");
        let apart: Vec<_> = sent.windows(2).map(|two| two[1] - two[0]).collect();
        assert!(apart.iter().all(|gap| *gap >= INTERVAL), "{apart:?}");
    }

    /// The ticker asks for a compare each interval, skips one the actor has no
    /// room for, asks for none while one waits, and ends with the actor.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn the_health_ticker_skips_a_full_actor_and_ends_with_it() {
        const INTERVAL: Duration = Duration::from_millis(100);
        let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
        let place = cmd_tx.clone().try_reserve_owned().expect("room");
        let ticking = tokio::spawn(health_ticks(cmd_tx, INTERVAL));

        // Several ticks find the one place taken.
        tokio::time::sleep(INTERVAL * 5).await;
        assert!(cmd_rx.try_recv().is_err(), "a skipped tick was kept");
        drop(place);
        let asked = tokio::time::timeout(INTERVAL * 2, cmd_rx.recv()).await;
        let Ok(Some(ServerCommand::HealthDue { compared })) = asked else {
            panic!("no compare was asked for");
        };
        let more = tokio::time::timeout(INTERVAL * 5, cmd_rx.recv()).await;
        assert!(more.is_err(), "asked again before it was compared");
        compared.send(()).expect("the ticker waits");
        let next = tokio::time::timeout(INTERVAL * 2, cmd_rx.recv()).await;
        assert!(matches!(next, Ok(Some(ServerCommand::HealthDue { .. }))));

        // The one still waiting goes with the actor.
        drop((next, cmd_rx));
        let ended = tokio::time::timeout(INTERVAL * 2, ticking).await;
        ended.expect("it ends").expect("joins");
    }

    /// A name a live session has is refused `later`, and makes no session.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_second_hello_under_a_live_name_is_refused_later() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        server.max_clients = 2;
        let (session, _gone) = open_session_as(&mut server, "c").await;

        let (opened, _second_gone) = hello_as(&mut server, "c").await;

        let reply = opened.expect_err("a refused hello opens no session");
        assert_eq!(reply.code(), Some(Code::DuplicateClient), "{reply:?}");
        assert_eq!(reply.verdict(), Some(Verdict::Later), "{reply:?}");
        assert_eq!(server.sessions.len(), 1);
        assert_eq!(server.names.get("c"), Some(&session));
    }

    /// A hang-up acts on the session it names, not on a later one under the
    /// same client name.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_hangup_leaves_a_later_session_of_the_same_name() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        server.max_clients = 2;
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);

        let (first, _first_gone) = open_session_as(&mut server, "c").await;
        let close = ActorRequest::Session {
            session: first,
            op: SessionOp::Close,
        };
        assert!(answer_of(&mut server, close).await.is_ok());
        assert!(server.names.is_empty(), "an ended session keeps its name");

        let (second, _second_gone) = open_session_as(&mut server, "c").await;
        assert_ne!(first, second);
        let _ = server
            .handle(ServerCommand::EndSession(first), &cmd_tx)
            .await;
        assert!(server.sessions.contains_key(&second));
        assert_eq!(server.names.get("c"), Some(&second));

        let _ = server
            .handle(ServerCommand::EndSession(second), &cmd_tx)
            .await;
        assert!(server.sessions.is_empty());
        assert!(server.names.is_empty(), "an ended session keeps its name");
    }

    /// A session whose flush panics still lets go of its sink, then of its
    /// connection, and its name and its slot can be taken again.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_session_whose_flush_panics_still_lets_its_connection_go() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let sink: Arc<dyn EventSink> = Arc::new(PanickingSink);
        let released = Arc::downgrade(&sink);
        let (mut entry, mut gone) = connected_entry(Arc::clone(&sink));
        entry.name = "c".to_string();
        // A pump still running holds the sink too.
        entry.pump = tokio::spawn(async move {
            let _sink = sink;
            std::future::pending::<()>().await;
        });
        let session = SessionId(server.next_session_id);
        server.next_session_id += 1;
        server.insert_session(session, entry);

        server.teardown_session(session);

        tokio::time::timeout(Duration::from_secs(5), gone.reached())
            .await
            .expect("the connection is let go");
        assert!(released.upgrade().is_none(), "let go before the sink");
        open_session_as(&mut server, "c").await;
    }

    /// Each session call read after its session has ended has one answer,
    /// whether the session's own `close` or the daemon ended it: `close` is
    /// `ok` and `cancel-query` "already so", since what each asks for is so,
    /// and the others are told to connect again. None opens anything.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_session_call_after_the_sessions_end_answers_as_documented() {
        let closed = Some((Code::SessionClosed, Verdict::Relink));
        let gone = Some((Code::UnknownQuery, Verdict::AlreadySo));
        for by_the_daemon in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let dm = Datamancer::builder().build().expect("build");
            let mut server = test_server(dm, dir.path());
            let mut conn = spawn_connection(Peer::owner());
            // Its flush is held, so the connection outlives the session.
            let (mut entry, _gated, _) = gated_entry();
            entry.connection = Some(conn.say_hello().await);
            server.insert_session(SessionId(7), entry);
            if by_the_daemon {
                let (cmd_tx, _cmd_rx) = mpsc::channel(4);
                let end = ServerCommand::EndSession(SessionId(7));
                let _ = server.handle(end, &cmd_tx).await;
            } else {
                let reply = conn.ask_server(&mut server, r#""op":"close""#).await;
                assert!(reply.is_ok(), "{reply:?}");
            }
            assert!(server.sessions.is_empty(), "the session is still live");

            for (call, refusal) in [
                (SUBSCRIBE_AAPL, closed),
                (
                    r#""op":"unsubscribe","provider":"scripted","symbol":"AAPL","kind":"trade""#,
                    closed,
                ),
                (
                    r#""op":"open-query","provider":"scripted","symbol":"AAPL","kind":"trade","from":1,"to":2"#,
                    closed,
                ),
                (r#""op":"cancel-query","query":1"#, gone),
                (r#""op":"close""#, None),
            ] {
                let reply = conn.ask_server(&mut server, call).await;
                let told = format!("{call}, ended by the daemon: {by_the_daemon}: {reply:?}");
                assert_eq!(reply.is_ok(), refusal.is_none(), "{told}");
                assert_eq!(reply.code().zip(reply.verdict()), refusal, "{told}");
            }
            assert!(server.queries.is_empty(), "a query was opened");
            assert!(server.sessions.is_empty(), "a session was opened");
        }
    }

    /// A query is cancelled by its own session alone, and ends with it.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_query_belongs_to_the_session_that_opened_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (owner, _gone) = open_ready_client(&mut server, "owner", "s-owner");
        let (other, _other_gone) = open_ready_client(&mut server, "other", "s-other");
        for query in [3, 4] {
            let pump = tokio::spawn(std::future::pending());
            insert_query(&mut server, query, owner, uncancellable(pump));
        }
        let cancel = |session| ActorRequest::Session {
            session,
            op: SessionOp::CancelQuery { query: 3 },
        };

        let refused = answer_of(&mut server, cancel(other)).await;
        assert_eq!(refused.code(), Some(Code::UnknownQuery), "{refused:?}");
        assert!(server.queries.contains_key(&3), "another session's query");
        assert!(answer_of(&mut server, cancel(owner)).await.is_ok());
        assert!(!server.queries.contains_key(&3));

        server.teardown_session(other);
        assert!(server.queries.contains_key(&4), "another session's end");
        server.teardown_session(owner);
        assert!(server.queries.is_empty(), "a query outlived its session");
    }

    /// A session the daemon ends for a failed pump has its connection let go
    /// only after its sink is flushed and dropped.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_session_ended_for_a_failed_pump_has_its_connection_closed_after_the_flush() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("datamancer");
        let mut server = test_server(dm, dir.path());
        let (entry, gated, mut watch) = gated_entry();
        let session = SessionId(3);
        server.insert_session(session, entry);
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);

        let _ = server
            .handle(ServerCommand::EndSession(session), &cmd_tx)
            .await;
        assert!(server.sessions.is_empty(), "the session is still listed");
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(watch.is_held(), "let go before the flush ended");

        gated.gate.notify_one();
        drop(gated);
        watch.assert_let_go_after_the_sink().await;
    }

    /// A `hello` whose connection stops waiting while it is carried out leaves no
    /// session and no name behind: nobody holds the session, so no hang-up
    /// would end it.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_hello_whose_connection_is_gone_leaves_no_session() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());

        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        let (reply, answer) = oneshot::channel();
        let hello = ServerCommand::Hello {
            client: "c".to_string(),
            hold: Hold::pair().0,
            pushes: unread_pushes(),
            plane: DataPlane::Service,
            reply,
        };
        let mut handled = Box::pin(server.handle(hello, &cmd_tx));
        assert!(futures::poll!(&mut handled).is_pending(), "done at once");
        drop(answer);
        assert!(handled.await.is_continue());

        assert_eq!(server.next_session_id, 1, "a session was opened");
        assert!(server.sessions.is_empty(), "the session has no holder");
        assert!(server.names.is_empty(), "its name stays taken");
    }

    /// A request given up on before the actor comes to it is not carried out.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_request_given_up_on_is_not_carried_out() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        server.max_clients = 2;
        let (session, _gone) = open_session_as(&mut server, "c").await;
        let next_session_id = server.next_session_id;

        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        // Bound first: each receiver is dropped at the end of this statement.
        let given_up_on = [
            (
                "shutdown",
                ServerCommand::Shutdown {
                    reply: oneshot::channel().0,
                    written: AwaitReplyWritten::pair().1,
                    asker: Hold::pair().0,
                },
            ),
            (
                "hello",
                ServerCommand::Hello {
                    client: "d".to_string(),
                    hold: Hold::pair().0,
                    pushes: unread_pushes(),
                    plane: DataPlane::Service,
                    reply: oneshot::channel().0,
                },
            ),
            (
                "close",
                ServerCommand::Request {
                    request: ActorRequest::Session {
                        session,
                        op: SessionOp::Close,
                    },
                    reply: oneshot::channel().0,
                },
            ),
        ];
        for (name, command) in given_up_on {
            let flow = server.handle(command, &cmd_tx).await;
            assert!(flow.is_continue(), "{name} stopped the daemon");
            assert_eq!(server.next_session_id, next_session_id, "{name}");
            assert_eq!(server.names.get("c"), Some(&session), "{name}");
            assert_eq!(server.sessions.len(), 1, "{name}");
        }
    }

    /// A query opened for a connection that gave up as it opened holds no
    /// `max_queries` slot, since nobody was told its id.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn an_open_query_nobody_waits_for_is_dropped() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, _gone) = open_ready_client(&mut server, "c", "s-c");
        for waited_for in [true, false] {
            let pump = tokio::spawn(std::future::pending());
            let running = pump.abort_handle();
            insert_query(&mut server, 3, session, uncancellable(pump));
            let (reply, answer) = oneshot::channel();
            let answer = waited_for.then_some(answer);
            let (written, replied) = AwaitReplyWritten::pair();

            let opened = Reply::from_query(3, "service".to_string());
            server.answer_open_query(reply, opened, Some(written));

            assert_eq!(server.queries.contains_key(&3), waited_for);
            tokio::task::yield_now().await;
            assert_eq!(!running.is_finished(), waited_for, "its pump");
            if let Some(answer) = answer {
                let Ok(Answer::Awaited { written, .. }) = answer.await else {
                    panic!("an opened query is answered with its report");
                };
                written.report();
            }
            assert_eq!(replied.reported().await, waited_for);
        }
    }

    /// The named-pipe control surface refuses `hello`: the daemon has no
    /// same-host data plane on Windows, so no session is made.
    #[cfg(windows)]
    #[tokio::test]
    async fn win_control_hello_is_unsupported_and_makes_no_session() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());

        let (opened, _gone) = hello_as(&mut server, "c").await;

        let reply = opened.expect_err("a refused hello opens no session");
        assert_eq!(reply.code(), Some(Code::UnsupportedOnWindows), "{reply:?}");
        assert!(server.sessions.is_empty());
        assert!(server.names.is_empty());
    }

    /// A sink whose publish never returns, as one does whose reader stopped.
    #[cfg(not(windows))]
    struct HungSink;

    #[cfg(not(windows))]
    #[async_trait]
    impl EventSink for HungSink {
        async fn publish(&self, _: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            std::future::pending().await
        }

        async fn flush(&self) -> datamancer::Result<()> {
            Ok(())
        }
    }

    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_query_whose_reader_stops_ends_stalled_after_the_limit() {
        let publishing = publish_query(futures::stream::iter([Ok(one_trade())]), &HungSink, 7);
        tokio::pin!(publishing);

        tokio::time::timeout(Duration::from_secs(29), &mut publishing)
            .await
            .expect_err("still waiting on the reader");
        let outcome = tokio::time::timeout(Duration::from_secs(1), &mut publishing)
            .await
            .expect("the query ends at the limit");
        assert_eq!(outcome, QueryOutcome::Stalled);
    }

    /// A query whose sink reports its reader stalled ends stalled, as one
    /// whose publish the daemon timed out does.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_query_whose_sink_gives_up_on_its_reader_ends_stalled() {
        let sink = FailingSink::new(datamancer::traits::SinkFailure::Stalled);

        let outcome = publish_query(futures::stream::iter([Ok(one_trade())]), &sink, 7).await;
        assert_eq!(outcome, QueryOutcome::Stalled);
    }

    /// Keeps every event published to it.
    #[cfg(any(not(windows), feature = "scripted-provider"))]
    #[derive(Default)]
    struct RecordingSink(std::sync::Mutex<Vec<datamancer::MarketEvent>>);

    #[cfg(any(not(windows), feature = "scripted-provider"))]
    #[async_trait]
    impl EventSink for RecordingSink {
        async fn publish(&self, ev: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            self.0.lock().unwrap().push(ev);
            datamancer::traits::PublishOutcome::Delivered
        }

        async fn flush(&self) -> datamancer::Result<()> {
            Ok(())
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_query_stream_that_ends_is_closed_with_session_closing() {
        let sink = RecordingSink::default();

        let stream = futures::stream::iter([Ok(one_trade()), Ok(one_trade())]);
        let outcome = publish_query(stream, &sink, 7).await;

        assert_eq!(outcome, QueryOutcome::Completed);
        let published = sink.0.into_inner().unwrap();
        assert_eq!(published[..2], [one_trade(), one_trade()]);
        assert!(
            matches!(
                &published[2..],
                [datamancer::MarketEvent::Control(c)] if c.kind == ControlKind::SessionClosing
            ),
            "{published:?}"
        );
    }

    /// A consumer reads a `SessionClosing` as the whole range delivered, so a
    /// query that failed is sent none.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_query_stream_that_fails_is_not_closed_cleanly() {
        let sink = RecordingSink::default();
        let failure = datamancer::Error::Provider {
            provider: ProviderId::from_static("fake"),
            message: "HTTP 500".to_string(),
        };
        let refusal = refusal_from_library_error(&failure);
        assert_eq!(
            (refusal.code, refusal.verdict),
            (Code::Provider, Verdict::Later)
        );

        let stream = futures::stream::iter([Ok(one_trade()), Err(failure)]);
        let outcome = publish_query(stream, &sink, 7).await;

        assert_eq!(outcome, QueryOutcome::FetchFailed(refusal));
        assert_eq!(*sink.0.lock().unwrap(), [one_trade()]);
    }

    /// A sink that fails, rather than refuses, ends its client's pump at
    /// once: the pump does not hold the event and publish it again, and it
    /// reads nothing more.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_pump_stops_on_a_failed_publish_and_does_not_retry() {
        use datamancer::{Price, ProviderId, Quantity, Seq, Trade};

        let trade = |seq: u64| {
            let ts = i64::try_from(seq).expect("small");
            datamancer::MarketEvent::Trade(Trade {
                instrument: Instrument::from_static(ProviderId::from_static("fake"), "AAPL"),
                source_ts: Timestamp(ts),
                rx_ts: Timestamp(ts),
                seq: Seq(seq),
                price: Price::from_f64_round(1.0),
                size: Quantity::from_units(1),
            })
        };
        let sink = Arc::new(FailingSink::new(datamancer::traits::SinkFailure::Closed));
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tx.send(trade(0)).await.expect("queued");
        tx.send(trade(1)).await.expect("queued");
        let (_closing, closed) = watch::channel(false);
        let pump = spawn_pump(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            closed,
            no_tear_down(),
        );
        tokio::time::timeout(Duration::from_secs(2), pump)
            .await
            .expect("the pump stops on a failed publish, with its stream still open")
            .expect("the pump ends cleanly");
        assert_eq!(
            sink.publishes.load(Ordering::SeqCst),
            1,
            "the failed event is not published again, and nothing after it is"
        );
        drop(tx);
    }

    /// A sink whose flush returns at once.
    struct ReadySink;

    #[async_trait]
    impl EventSink for ReadySink {
        async fn publish(&self, _: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            datamancer::traits::PublishOutcome::Delivered
        }

        async fn flush(&self) -> datamancer::Result<()> {
            Ok(())
        }
    }

    /// A sink whose flush panics.
    #[cfg(not(windows))]
    struct PanickingSink;

    #[cfg(not(windows))]
    #[async_trait]
    impl EventSink for PanickingSink {
        async fn publish(&self, _: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            datamancer::traits::PublishOutcome::Delivered
        }

        async fn flush(&self) -> datamancer::Result<()> {
            panic!("the flush fails")
        }
    }

    fn closing_entry(sink: Arc<dyn EventSink>) -> SessionEntry {
        SessionEntry {
            name: "closing".to_string(),
            session: None,
            sink,
            pump: tokio::spawn(async {}),
            service: Some("service".to_string()),
            closing: watch::channel(false).0,
            commands: CommandCount::default(),
            reclaimed: false,
            pushes: unread_pushes(),
            health: None,
            connection: None,
        }
    }

    /// Insert a connected client named `name` on `service` whose sink is
    /// ready, returning its session and the receiver its connection waits on.
    #[cfg(not(windows))]
    fn open_ready_client(server: &mut Server, name: &str, service: &str) -> (SessionId, HoldEnd) {
        let (mut entry, gone) = connected_entry(Arc::new(ReadySink));
        entry.name = name.to_string();
        entry.service = Some(service.to_string());
        let session = SessionId(server.next_session_id);
        server.next_session_id += 1;
        server.insert_session(session, entry);
        (session, gone)
    }

    /// [`closing_entry`] opened by a connection, and what that connection
    /// waits on to learn the client is gone.
    #[cfg(not(windows))]
    fn connected_entry(sink: Arc<dyn EventSink>) -> (SessionEntry, HoldEnd) {
        let (hold, gone) = Hold::pair();
        let mut entry = closing_entry(sink);
        entry.connection = Some(hold);
        (entry, gone)
    }

    /// Run the shutdown drain over `entry` alone, its closes under `close_limit`.
    fn spawn_drain_of(entry: SessionEntry, close_limit: Duration) -> JoinHandle<()> {
        tokio::spawn(async move {
            drain(
                &DrainRecorder::default(),
                || {},
                || {},
                vec![Box::new(entry) as Box<dyn DrainClient>],
                close_limit,
                Vec::<()>::new(),
                None,
            )
            .await;
        })
    }

    /// A teardown the shutdown drain cuts short hands its entry back, sink
    /// and service intact, for the drain to flush and drop in its own order.
    #[tokio::test]
    async fn a_teardown_cut_short_hands_its_entry_back() {
        let sink: Arc<dyn EventSink> = Arc::new(StuckSink);
        let released = Arc::downgrade(&sink);
        let closing = ClosingClient::start(closing_entry(sink));
        tokio::task::yield_now().await;

        let entry = closing.reclaim().await.expect("the entry comes back");

        assert_eq!(entry.name, "closing");
        assert!(released.upgrade().is_some(), "the sink was dropped");
    }

    /// A datamancer whose scripted provider takes `delay` to connect.
    #[cfg(feature = "scripted-provider")]
    fn scripted_datamancer_connecting_in(delay: Duration) -> Datamancer {
        use crate::scripted::{ScriptedProvider, ScriptedSettings};

        let settings = ScriptedSettings {
            connect_delay_ms: u64::try_from(delay.as_millis()).expect("a short delay"),
            ..ScriptedSettings::default()
        };
        Datamancer::builder()
            .provider(Box::new(ScriptedProvider::new(
                datamancer::SettingsSource::Static(settings),
            )))
            .build()
            .expect("datamancer")
    }

    /// A subscribe answered as its asker gave up on it is undone, since nobody
    /// was told of it. One whose asker waits is held.
    #[cfg(all(not(windows), feature = "scripted-provider"))]
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_answered_to_nobody_is_undone() {
        let spec: SubscriptionSpec =
            serde_json::from_str(r#"{"provider":"scripted","symbol":"AAPL","kind":"trade"}"#)
                .expect("spec");
        let pair = (spec.instrument.clone(), spec.kind);
        for waited_for in [true, false] {
            let dm = scripted_datamancer_connecting_in(Duration::ZERO);
            let session = dm.client_session();
            let entry = closing_entry(Arc::new(ReadySink));
            let command = entry.queue_subscribe(&session, &spec).expect("queued");
            // The session opens the pair, and answers.
            tokio::time::sleep(Duration::from_secs(5)).await;
            assert_eq!(session.subscriptions().await, std::slice::from_ref(&pair));

            let (reply, answer) = oneshot::channel();
            let answer = waited_for.then_some(answer);
            entry.hand_over_subscribe(&session, &spec, command, reply);

            tokio::time::sleep(Duration::from_secs(5)).await;
            let held = session.subscriptions().await;
            assert_eq!(held.contains(&pair), waited_for, "{held:?}");
            if let Some(answer) = answer {
                let answer = answer.await.expect("handed over");
                let reply = answer.reply_by(Instant::now()).await.reply;
                assert!(reply.is_ok(), "{reply:?}");
            }
            assert_eq!(entry.commands_in_flight(), 0);
        }
    }

    /// A client closed while its subscribe waits for its provider, whose
    /// consumer has stopped reading, does not hold up the anchor drop or the
    /// first tap-log flush. Its teardown still waits for that consumer when
    /// the drain takes it back, with no command in flight, and the drain
    /// closes it beside the clients the first flush waits for.
    #[cfg(all(not(windows), feature = "scripted-provider"))]
    #[tokio::test]
    async fn a_client_closed_mid_subscribe_does_not_hold_up_the_first_tap_log_flush() {
        use std::sync::Mutex as StdMutex;

        struct TimedTapLog {
            flushes: StdMutex<Vec<tokio::time::Instant>>,
        }

        #[async_trait]
        impl TapLog for TimedTapLog {
            async fn append(&self, _: &datamancer::MarketEvent) -> datamancer::Result<()> {
                Ok(())
            }
            async fn flush(&self) -> datamancer::Result<()> {
                self.flushes
                    .lock()
                    .unwrap()
                    .push(tokio::time::Instant::now());
                Ok(())
            }
            fn as_replay_source(&self) -> Box<dyn datamancer::ReplaySource> {
                unreachable!("not used")
            }
        }

        let dm = scripted_datamancer_connecting_in(Duration::from_mins(1));

        // The client, as `hello` builds it, with one subscribe in flight.
        let session = dm.client_session();
        let stream = session.take_events().await.expect("stream");
        // Its consumer never takes the pair's first state.
        let sink: Arc<dyn EventSink> = Arc::new(HungSink);
        let (closing, closed) = watch::channel(false);
        let pump = spawn_pump(stream, sink.clone(), closed, no_tear_down());
        let mut entry = SessionEntry {
            name: "closing".to_string(),
            session: None,
            sink,
            pump,
            service: Some("service".to_string()),
            closing,
            commands: CommandCount::default(),
            reclaimed: false,
            pushes: unread_pushes(),
            health: None,
            connection: None,
        };
        let spec: SubscriptionSpec =
            serde_json::from_str(r#"{"provider":"scripted","symbol":"AAPL","kind":"trade"}"#)
                .expect("spec");
        let in_flight = entry
            .queue_subscribe(&session, &spec)
            .expect("the session takes the subscribe");
        entry.session = Some(session);
        let far = Instant::now() + ANSWER_WITHIN;
        let answer =
            tokio::spawn(in_flight.reply_by(far, Reply::from_subscribed, subscribe_refused));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(entry.closes_beside_flush(), "the subscribe is in flight");

        // A `close`, exactly as `teardown_session` does it.
        entry.closing.send_replace(true);
        let closing = ClosingClient::start(entry);
        let answer = answer.await.expect("answer task");
        assert_eq!(answer.code(), Some(Code::SessionClosed), "{answer:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;

        // Shutdown, exactly as `run` does it.
        let entry = closing
            .reclaim()
            .await
            .expect("the teardown still waits for the consumer");
        assert_eq!(entry.commands_in_flight(), 0);
        let tap = Arc::new(TimedTapLog {
            flushes: StdMutex::new(Vec::new()),
        });
        let started = tokio::time::Instant::now();
        drain(
            &DrainRecorder::default(),
            || {},
            || {},
            vec![Box::new(entry) as Box<dyn DrainClient>],
            Duration::from_secs(5),
            Vec::<()>::new(),
            Some(tap.clone() as Arc<dyn TapLog>),
        )
        .await;
        let first_flush = tap.flushes.lock().unwrap()[0] - started;
        assert!(
            first_flush < Duration::from_millis(500),
            "the first tap-log flush waited {first_flush:?} for a client taken back from its teardown"
        );
    }

    /// A command that fails as its session is torn down answers
    /// `session_closed`, whatever it failed with; on a live session it answers
    /// its own refusal.
    #[test]
    fn a_command_failed_by_its_sessions_teardown_answers_session_closed() {
        let (closing, closed) = watch::channel(false);
        let e = datamancer::Error::NotSubscribed {
            instrument: "scripted:AAPL".parse().expect("instrument"),
            kind: datamancer::EventKind::Trade,
        };
        let refused = |e: &datamancer::Error| Reply::refused(unsubscribe_refusal(e));

        let live = refusal_of(&e, &closed, refused);
        assert_eq!(live.code(), Some(Code::NotSubscribed), "{live:?}");

        closing.send_replace(true);
        let torn_down = refusal_of(&e, &closed, refused);
        assert_eq!(torn_down.code(), Some(Code::SessionClosed), "{torn_down:?}");
    }

    /// A teardown that finished has dropped its entry, and has none to hand
    /// back.
    #[tokio::test]
    async fn a_finished_teardown_has_no_entry_to_hand_back() {
        let closing = ClosingClient::start(closing_entry(Arc::new(ReadySink)));
        while !closing.task.is_finished() {
            tokio::task::yield_now().await;
        }

        assert!(closing.reclaim().await.is_none());
    }

    #[cfg(not(windows))]
    async fn reported_end(
        pumped: impl Future<Output = QueryOutcome> + Send + 'static,
    ) -> QueryOutcome {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
        spawn_reporting(pumped, 7, cmd_tx);
        match cmd_rx.recv().await {
            Some(ServerCommand::QueryFinished { query: 7, outcome }) => outcome,
            _ => panic!("the pump did not report query 7's end"),
        }
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_query_pump_reports_how_it_ended() {
        assert_eq!(
            reported_end(async { QueryOutcome::Expired }).await,
            QueryOutcome::Expired
        );
    }

    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_query_pump_that_panics_still_reports_its_end() {
        assert_eq!(
            reported_end(async { panic!("pump failure") }).await,
            QueryOutcome::Panicked
        );
    }

    /// A query's pump is not polled while its `open-query` reply waits to be
    /// written, however long that is, and runs once it is.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_query_pump_does_not_start_before_its_open_reply_is_written() {
        let started = Arc::new(AtomicBool::new(false));
        let (written, replied) = AwaitReplyWritten::pair();
        let pump = tokio::spawn(once_replied(replied, Arc::default(), {
            let started = Arc::clone(&started);
            async move {
                started.store(true, Ordering::Release);
                QueryOutcome::Completed
            }
        }));

        tokio::time::sleep(Duration::from_mins(1)).await;
        assert!(
            !started.load(Ordering::Acquire),
            "started before its reply was written"
        );

        written.report();
        assert_eq!(pump.await.expect("no panic"), QueryOutcome::Completed);
        assert!(started.load(Ordering::Acquire));
    }

    /// A query whose `open-query` reply is given up on ends without its pump
    /// being polled.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_query_whose_open_reply_is_not_written_ends_unanswered() {
        let (written, replied) = AwaitReplyWritten::pair();
        drop(written);
        let pumped = async { panic!("the pump was polled") };
        let outcome = once_replied(replied, Arc::default(), pumped).await;
        assert_eq!(outcome, QueryOutcome::Unanswered);
    }

    /// The refusal of a fetch its provider failed.
    #[cfg(not(windows))]
    fn failed_fetch() -> Refusal {
        Refusal::new(Code::Provider, Verdict::Later, "HTTP 500")
    }

    /// A session is told the refusal of a failed fetch, `Ok` for every other
    /// end, and nothing of a query whose id it never learned.
    #[cfg(not(windows))]
    #[test]
    fn each_query_end_says_what_its_session_is_told() {
        for (outcome, told) in [
            (QueryOutcome::Unanswered, None),
            (QueryOutcome::Completed, Some(Ok(()))),
            (
                QueryOutcome::FetchFailed(failed_fetch()),
                Some(Err(failed_fetch())),
            ),
            (QueryOutcome::Expired, Some(Ok(()))),
            (QueryOutcome::Rejected, Some(Ok(()))),
            (QueryOutcome::Failed, Some(Ok(()))),
            (QueryOutcome::Panicked, Some(Ok(()))),
            (QueryOutcome::Stalled, Some(Ok(()))),
            (QueryOutcome::Cancelled, Some(Ok(()))),
        ] {
            assert_eq!(outcome.told(), told, "{outcome:?}");
        }
    }

    /// The connection of a session of [`open_client_with_pushes`].
    #[cfg(not(windows))]
    struct PeerEnd {
        outbound: Outbound,
        peer: tokio::io::DuplexStream,
        _gone: HoldEnd,
    }

    #[cfg(not(windows))]
    impl PeerEnd {
        /// Every line written to the peer, read once nothing more can be
        /// queued.
        async fn all_lines(self) -> Vec<String> {
            drop(self.outbound);
            let mut lines = BufReader::new(self.peer).lines();
            let mut read = Vec::new();
            while let Some(line) = lines.next_line().await.expect("read") {
                read.push(line);
            }
            read
        }
    }

    /// [`open_ready_client`] whose pushes are written to a connection that
    /// holds `room` unread bytes.
    #[cfg(not(windows))]
    fn open_client_with_pushes(
        server: &mut Server,
        name: &str,
        room: usize,
    ) -> (SessionId, PeerEnd) {
        let (session, gone) = open_ready_client(server, name, &format!("s-{name}"));
        let (peer, daemon_side) = tokio::io::duplex(room);
        let (outbound, _writer) = spawn_writer(daemon_side);
        let entry = server.sessions.get_mut(&session).expect("just opened");
        entry.pushes = outbound.pushes();
        let end = PeerEnd {
            outbound,
            peer,
            _gone: gone,
        };
        (session, end)
    }

    /// Give `session` an in-flight query `query` that `pump` runs.
    #[cfg(not(windows))]
    fn insert_query(server: &mut Server, query: QueryId, session: SessionId, pump: QueryPump) {
        let entry = QueryEntry {
            session,
            sink: Arc::new(ReadySink),
            pump,
            service: "service".to_string(),
        };
        server.queries.insert(query, entry);
    }

    /// `task` as a query's pump that takes no heed of a cancel.
    #[cfg(not(windows))]
    fn uncancellable(task: JoinHandle<()>) -> QueryPump {
        QueryPump {
            task,
            cancel: Arc::default(),
        }
    }

    /// Give `session` a query 3 that runs `pumped` as the daemon runs a pump:
    /// what reports its `open-query` reply written, and where the actor hears
    /// of its end.
    #[cfg(not(windows))]
    fn start_query(
        server: &mut Server,
        session: SessionId,
        pumped: impl Future<Output = QueryOutcome> + Send + 'static,
    ) -> (ReplyWritten, mpsc::Receiver<ServerCommand>) {
        let (cmd_tx, cmd_rx) = mpsc::channel(1);
        let (written, replied) = AwaitReplyWritten::pair();
        let pump = spawn_once_replied(pumped, 3, replied, cmd_tx);
        insert_query(server, 3, session, pump);
        (written, cmd_rx)
    }

    /// What a pump reports next, or `None` once its task has ended without.
    /// Fails if neither comes within a minute.
    #[cfg(not(windows))]
    async fn next_report(cmd_rx: &mut mpsc::Receiver<ServerCommand>) -> Option<ServerCommand> {
        tokio::time::timeout(Duration::from_mins(1), cmd_rx.recv())
            .await
            .expect("the pump's task still runs")
    }

    /// Have `server` act on the end query 3's pump reports next, and yield it.
    #[cfg(not(windows))]
    async fn act_on_end(
        server: &mut Server,
        cmd_rx: &mut mpsc::Receiver<ServerCommand>,
    ) -> QueryOutcome {
        let Some(ServerCommand::QueryFinished { query: 3, outcome }) = next_report(cmd_rx).await
        else {
            panic!("the pump reports query 3's end");
        };
        finish_query(server, 3, outcome.clone()).await;
        outcome
    }

    /// `session`'s cancel of query 3.
    #[cfg(not(windows))]
    fn cancel_by(session: SessionId) -> ActorRequest {
        ActorRequest::Session {
            session,
            op: SessionOp::CancelQuery { query: 3 },
        }
    }

    /// Answer query 3's `open-query`, request 9, on `outbound`, as its
    /// connection does.
    #[cfg(not(windows))]
    async fn queue_open_reply(server: &mut Server, outbound: &Outbound, written: ReplyWritten) {
        let deadline = Instant::now() + ANSWER_WITHIN;
        let taken = TakenRequest::new(Some(RequestId::new(9)), deadline);
        let (reply, answer) = oneshot::channel();
        let opened = Reply::from_query(3, "service".to_string());
        server.answer_open_query(reply, opened, Some(written));
        assert!(queue_answer(outbound, taken, reply_by(answer, deadline)).await);
    }

    /// Have the peer read, `server` acting on query 3's end meanwhile: it
    /// reads request 9's reply, then one end with no refusal, then no more.
    #[cfg(not(windows))]
    async fn assert_told_behind_the_reply(
        server: &mut Server,
        end: PeerEnd,
        cmd_rx: &mut mpsc::Receiver<ServerCommand>,
    ) {
        let outbound = end.outbound.clone();
        let acting = async {
            act_on_end(server, cmd_rx).await;
            drop(outbound);
        };
        let ((), lines) = tokio::join!(acting, end.all_lines());

        let [reply, told] = lines.as_slice() else {
            panic!("the reply, then the end: {lines:?}");
        };
        let reply: serde_json::Value = serde_json::from_str(reply).expect("json");
        assert_eq!(
            (&reply["id"], &reply["ok"], &reply["query"]),
            (&9.into(), &true.into(), &3.into()),
            "{reply}"
        );
        assert_eq!(
            told,
            r#"{"push":"query-end","query":3,"outcome":{"ok":true}}"#
        );
    }

    /// Have `server` act on `query`'s pump reporting `outcome`.
    #[cfg(not(windows))]
    async fn finish_query(server: &mut Server, query: QueryId, outcome: QueryOutcome) {
        let (cmd_tx, _cmd_rx) = mpsc::channel(1);
        let finished = ServerCommand::QueryFinished { query, outcome };
        assert!(server.handle(finished, &cmd_tx).await.is_continue());
    }

    /// Only the session that opened a query is told how its fetch ended, with
    /// the refusal of a failed one, and only once.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_finished_query_is_told_to_its_session_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (owner, owner_end) = open_client_with_pushes(&mut server, "owner", 1024);
        let (_other, other_end) = open_client_with_pushes(&mut server, "other", 1024);
        insert_query(&mut server, 3, owner, uncancellable(tokio::spawn(async {})));

        for _ in 0..2 {
            let failed = QueryOutcome::FetchFailed(failed_fetch());
            finish_query(&mut server, 3, failed).await;
            assert!(server.queries.is_empty());
        }

        assert_eq!(
            owner_end.all_lines().await,
            [
                r#"{"push":"query-end","query":3,"outcome":{"ok":false,"code":"provider","verdict":"later","message":"HTTP 500"}}"#
            ]
        );
        assert_eq!(other_end.all_lines().await, [""; 0], "another session");
    }

    /// A cancelled query's session is told that its fetch ended, once, and the
    /// query is gone at once. A cancel that is refused tells nobody.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_query_is_told_ended() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (owner, owner_end) = open_client_with_pushes(&mut server, "owner", 1024);
        let (other, other_end) = open_client_with_pushes(&mut server, "other", 1024);
        let (written, mut cmd_rx) = start_query(&mut server, owner, std::future::pending());
        written.report();
        // The pump is past its wait for the reply once nothing else can run.
        tokio::time::sleep(Duration::from_secs(1)).await;

        let refused = answer_of(&mut server, cancel_by(other)).await;
        assert_eq!(refused.code(), Some(Code::UnknownQuery), "{refused:?}");
        assert!(answer_of(&mut server, cancel_by(owner)).await.is_ok());
        assert!(server.queries.is_empty(), "it still holds its slot");
        let again = answer_of(&mut server, cancel_by(owner)).await;
        assert_eq!(again.code(), Some(Code::UnknownQuery), "{again:?}");

        let outcome = act_on_end(&mut server, &mut cmd_rx).await;
        assert_eq!(outcome, QueryOutcome::Cancelled);
        assert!(server.cancelled.is_empty());
        finish_query(&mut server, 3, QueryOutcome::Cancelled).await;

        assert_eq!(
            owner_end.all_lines().await,
            [r#"{"push":"query-end","query":3,"outcome":{"ok":true}}"#]
        );
        assert_eq!(other_end.all_lines().await, [""; 0], "another session");
    }

    /// A query cancelled before its `open-query` reply is out stops at once,
    /// and its session is told so behind that reply, once.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_query_cancelled_before_its_open_reply_is_told_behind_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        // Less room than the reply takes.
        let (session, end) = open_client_with_pushes(&mut server, "c", 16);
        let held = Arc::new(());
        let released = Arc::downgrade(&held);
        let (written, mut cmd_rx) = start_query(&mut server, session, async move {
            std::future::pending::<()>().await;
            drop(held);
            QueryOutcome::Completed
        });

        assert!(answer_of(&mut server, cancel_by(session)).await.is_ok());
        assert!(server.queries.is_empty(), "it still holds its slot");
        queue_open_reply(&mut server, &end.outbound, written).await;

        let early = tokio::time::timeout(Duration::from_secs(10), cmd_rx.recv()).await;
        assert!(early.is_err(), "ended before its reply was read");
        assert!(released.upgrade().is_none(), "the pump was not dropped");

        assert_told_behind_the_reply(&mut server, end, &mut cmd_rx).await;
        assert!(server.cancelled.is_empty());
    }

    /// A cancelled query whose `open-query` reply cannot be written ends
    /// untold, and the actor keeps nothing of it.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_query_whose_open_reply_is_not_written_is_forgotten() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, end) = open_client_with_pushes(&mut server, "c", 16);
        let (written, mut cmd_rx) = start_query(&mut server, session, std::future::pending());
        queue_open_reply(&mut server, &end.outbound, written).await;
        assert!(answer_of(&mut server, cancel_by(session)).await.is_ok());

        drop(end.peer);
        let outcome = act_on_end(&mut server, &mut cmd_rx).await;

        assert_eq!(outcome, QueryOutcome::Unanswered);
        assert_eq!(outcome.told(), None);
        assert!(server.cancelled.is_empty());
        assert!(next_report(&mut cmd_rx).await.is_none(), "a second end");
    }

    /// A query cancelled before its `open-query` reply is out, whose session
    /// or daemon then ends, is not told of, and its task ends.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_query_that_ends_with_its_session_is_not_told() {
        for shutdown in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let dm = Datamancer::builder().build().expect("build");
            let mut server = test_server(dm, dir.path());
            let (session, end) = open_client_with_pushes(&mut server, "c", 1024);
            let (_written, mut cmd_rx) = start_query(&mut server, session, std::future::pending());
            assert!(answer_of(&mut server, cancel_by(session)).await.is_ok());

            if shutdown {
                server.abort_all_queries();
            } else {
                server.teardown_session(session);
            }

            assert!(server.cancelled.is_empty(), "shutdown: {shutdown}");
            let report = next_report(&mut cmd_rx).await;
            assert!(report.is_none(), "shutdown: {shutdown}");
            assert_eq!(end.all_lines().await, [""; 0], "shutdown: {shutdown}");
        }
    }

    /// A query that had ended on a failed fetch when its cancel came is told that
    /// refusal.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_query_that_failed_before_its_cancel_is_told_its_refusal() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, end) = open_client_with_pushes(&mut server, "c", 1024);
        let failing = async { QueryOutcome::FetchFailed(failed_fetch()) };
        let (written, mut cmd_rx) = start_query(&mut server, session, failing);
        written.report();
        tokio::time::sleep(Duration::from_secs(1)).await;

        assert!(answer_of(&mut server, cancel_by(session)).await.is_ok());
        act_on_end(&mut server, &mut cmd_rx).await;

        assert_eq!(
            end.all_lines().await,
            [
                r#"{"push":"query-end","query":3,"outcome":{"ok":false,"code":"provider","verdict":"later","message":"HTTP 500"}}"#
            ]
        );
    }

    /// A query is reaped, and the actor waits for nothing, though its session's
    /// connection has no room for the push or is gone.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_query_end_that_cannot_be_queued_still_reaps_the_query() {
        for expected in [Pushed::Full, Pushed::Gone] {
            let dir = tempfile::tempdir().expect("tempdir");
            let dm = Datamancer::builder().build().expect("build");
            let mut server = test_server(dm, dir.path());
            let (session, end) = open_client_with_pushes(&mut server, "c", 1);
            let line = || OutLine {
                bytes: Zeroizing::new(Box::from(*b"xx")),
                written: None,
            };
            // The writer holds one line in its stalled write; the queue takes
            // the rest.
            while end.outbound.tx.try_send(line()).is_ok() {
                tokio::task::yield_now().await;
            }
            let peer = (expected == Pushed::Full).then_some(end.peer);
            if peer.is_none() {
                end.outbound.closed().await;
            }
            let push = Push::query_end(3, Ok(()));
            assert_eq!(server.sessions[&session].pushes.push(&push), expected);
            insert_query(
                &mut server,
                3,
                session,
                uncancellable(tokio::spawn(async {})),
            );

            let started = Instant::now();
            finish_query(&mut server, 3, QueryOutcome::Completed).await;

            assert_eq!(started.elapsed(), Duration::ZERO, "{expected:?}: it waited");
            assert!(server.queries.is_empty(), "{expected:?}");
        }
    }

    /// A query that its session's end or the shutdown stops is not told of,
    /// even if its pump had reported an end the actor had yet to read.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_query_that_ends_with_its_session_is_not_told() {
        for shutdown in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let dm = Datamancer::builder().build().expect("build");
            let mut server = test_server(dm, dir.path());
            let (session, end) = open_client_with_pushes(&mut server, "c", 1024);
            insert_query(
                &mut server,
                3,
                session,
                uncancellable(tokio::spawn(std::future::pending())),
            );

            if shutdown {
                server.abort_all_queries();
            } else {
                server.teardown_session(session);
            }
            assert!(server.queries.is_empty(), "shutdown: {shutdown}");
            finish_query(&mut server, 3, QueryOutcome::Completed).await;

            assert_eq!(end.all_lines().await, [""; 0], "shutdown: {shutdown}");
        }
    }

    /// A query whose `open-query` reply did not reach its session, unwritten
    /// or given up on, ends without a word.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_query_nobody_was_told_of_is_not_told_ended() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (session, end) = open_client_with_pushes(&mut server, "c", 1024);

        insert_query(
            &mut server,
            3,
            session,
            uncancellable(tokio::spawn(async {})),
        );
        finish_query(&mut server, 3, QueryOutcome::Unanswered).await;
        assert!(server.queries.is_empty(), "reply not written");

        insert_query(
            &mut server,
            4,
            session,
            uncancellable(tokio::spawn(std::future::pending())),
        );
        let (reply, answer) = oneshot::channel();
        drop(answer);
        let (written, _replied) = AwaitReplyWritten::pair();
        let opened = Reply::from_query(4, "service".to_string());
        server.answer_open_query(reply, opened, Some(written));
        assert!(server.queries.is_empty(), "asker gone");

        assert_eq!(end.all_lines().await, [""; 0]);
    }

    /// A query that ends at once is still told of behind its `open-query`
    /// reply, however slowly the peer reads: its pump, started as the daemon
    /// starts one, does not run until the whole reply is out.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn query_end_never_precedes_the_open_reply() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        // Less room than the reply takes.
        let (session, end) = open_client_with_pushes(&mut server, "c", 16);
        let ends_at_once = async { QueryOutcome::Completed };
        let (written, mut cmd_rx) = start_query(&mut server, session, ends_at_once);
        queue_open_reply(&mut server, &end.outbound, written).await;

        let early = tokio::time::timeout(Duration::from_secs(10), cmd_rx.recv()).await;
        assert!(early.is_err(), "ended before its reply was read");

        assert_told_behind_the_reply(&mut server, end, &mut cmd_rx).await;
    }

    /// The web step leaves the drain at least half of `shutdown_timeout`.
    #[cfg(feature = "web-ui")]
    #[test]
    fn the_web_step_leaves_the_drain_half_the_budget() {
        let shutdown_timeout = Duration::from_secs(3);
        let deadlines = ExitDeadlines::from_now(shutdown_timeout);
        let left = deadlines.exit - step_deadline(deadlines.steps);
        assert!(left >= shutdown_timeout / 2, "the drain has {left:?}");
    }

    /// The drain gets what is left of the exit deadline once the steps before
    /// it have spent part of it, not a fresh `shutdown_timeout`.
    #[tokio::test]
    async fn the_drain_gets_only_what_is_left_of_the_exit_deadline() {
        let exit_deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
        let started = tokio::time::Instant::now();
        assert!(
            !drain_servicing_late_requests(std::future::pending(), &mut cmd_rx, exit_deadline)
                .await,
            "a drain that never finishes runs out of time"
        );
        let took = started.elapsed();
        assert!(took < Duration::from_millis(1200), "the drain ran {took:?}");
        assert!(cmd_tx.is_closed(), "a later command would go unanswered");
    }

    /// One control connection being served, in memory unless `S` says
    /// otherwise, as its peer and the actor see it.
    struct Served<S = tokio::io::DuplexStream> {
        write: tokio::io::WriteHalf<S>,
        replies: tokio::io::Lines<BufReader<tokio::io::ReadHalf<S>>>,
        cmd_rx: mpsc::Receiver<ServerCommand>,
        task: JoinHandle<()>,
        /// Where the daemon keeps its files.
        dir: tempfile::TempDir,
    }

    impl<S: tokio::io::AsyncRead + tokio::io::AsyncWrite> Served<S> {
        /// Send `line` and its newline.
        async fn send(&mut self, line: &str) {
            self.write
                .write_all(format!("{line}\n").as_bytes())
                .await
                .expect("write");
        }

        /// Say `hello` as `exec-1`, answering as the actor would, and hand
        /// back the hold the session's entry would keep.
        async fn say_hello(&mut self) -> Hold {
            self.send(r#"{"op":"hello","client":"exec-1"}"#).await;
            let (client, hold, reply) = next_hello(&mut self.cmd_rx).await;
            assert_eq!(client, "exec-1");
            let welcome = Reply::welcome("0.0.0", Some("svc-1".to_string()));
            reply
                .send(Ok((SessionId(7), welcome)))
                .expect("connection waits for the reply");
            next_reply(&mut self.replies).await.expect("hello's reply");
            hold
        }

        /// Ask with id 1 for the session's end, answering `ok` as the actor
        /// would, and read that reply.
        async fn close_session(&mut self) {
            self.send(r#"{"op":"close","id":1}"#).await;
            let (request, reply) = next_request(&mut self.cmd_rx).await;
            assert!(matches!(
                request,
                ActorRequest::Session {
                    session: SessionId(7),
                    op: SessionOp::Close
                }
            ));
            reply
                .send(Reply::ok().into())
                .expect("the connection waits");
            let closed = next_reply(&mut self.replies)
                .await
                .expect("the close's reply");
            assert_eq!(closed.id(), Some(RequestId::new(1)));
            assert!(closed.is_ok(), "{closed:?}");
        }

        /// Send `call`, a request's keys but its id, have `server` answer it
        /// as the actor, and read that reply.
        #[cfg(not(windows))]
        async fn ask_server(&mut self, server: &mut Server, call: &str) -> Reply {
            self.send(&format!("{{{call},\"id\":3}}")).await;
            let (request, reply) = next_request(&mut self.cmd_rx).await;
            reply
                .send(answer_of(server, request).await.into())
                .expect("the connection waits");
            let answer = next_reply(&mut self.replies).await.expect("a reply");
            assert_eq!(answer.id(), Some(RequestId::new(3)));
            answer
        }

        /// Ask for a shutdown with `line`, answering `ok` as the actor would,
        /// and read that reply. Yields the hold the drain would drop last.
        async fn ask_for_shutdown(&mut self, line: &str) -> Hold {
            self.send(line).await;
            let Some(ServerCommand::Shutdown { reply, asker, .. }) = self.cmd_rx.recv().await
            else {
                panic!("the shutdown reaches the actor");
            };
            reply.send(Reply::ok()).expect("the connection waits");
            let answer = next_reply(&mut self.replies)
                .await
                .expect("the shutdown's reply");
            assert!(answer.is_ok(), "{answer:?}");
            asker
        }

        /// Send a full window of pings, their ids counting up from 0, and hand
        /// back where the actor would answer each, in that order.
        async fn fill_window(&mut self) -> Vec<oneshot::Sender<Answer>> {
            let mut held = Vec::new();
            for id in 0..CONNECTION_WINDOW {
                self.send(&format!("{{\"op\":\"ping\",\"id\":{id}}}")).await;
                held.push(next_request(&mut self.cmd_rx).await.1);
            }
            held
        }
    }

    /// Requests read once the drain has ended and the actor is gone are refused
    /// `shutting_down`, as during the drain, on a session and off one.
    #[tokio::test]
    async fn a_request_read_after_the_drain_is_answered_shutting_down() {
        for (session, line) in [
            (true, r#"{"op":"cancel-query","query":1,"id":5}"#),
            (true, r#"{"op":"close","id":5}"#),
            (true, r#"{"op":"shutdown","id":5}"#),
            (false, r#"{"op":"ping","id":5}"#),
            (false, r#"{"op":"hello","client":"exec-1","id":5}"#),
            (false, r#"{"op":"shutdown","id":5}"#),
        ] {
            let mut conn = spawn_connection(Peer::owner());
            let entry_holds = if session {
                Some(conn.say_hello().await)
            } else {
                None
            };
            // The drain drops the session's entry as its last step; `run` then
            // returns, and drops the actor's end of the channel.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            let drain = async move { drop(entry_holds) };
            assert!(drain_servicing_late_requests(drain, &mut conn.cmd_rx, deadline).await);
            drop(std::mem::replace(&mut conn.cmd_rx, mpsc::channel(1).1));

            conn.send(line).await;
            let answer = next_reply(&mut conn.replies).await.expect("a reply");
            assert_eq!(answer.id(), Some(RequestId::new(5)), "{line}");
            assert_eq!(
                answer.code(),
                Some(Code::ShuttingDown),
                "{line}: {answer:?}"
            );
            assert_eq!(
                answer.verdict(),
                Some(Verdict::Relink),
                "{line}: {answer:?}"
            );
        }
    }

    /// A connection's writer on `write`, with the control socket's limit.
    fn spawn_writer<W>(write: W) -> (Outbound, JoinHandle<()>)
    where
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        super::spawn_writer(write, datamancer_core::STALL_LIMIT)
    }

    /// Serve one in-memory connection of a daemon with no provider.
    fn spawn_connection(peer: Peer) -> Served {
        let dm = Datamancer::builder()
            .build()
            .expect("build provider-less datamancer");
        spawn_connection_of(dm, peer)
    }

    /// Serve one in-memory connection of a daemon running `dm`.
    fn spawn_connection_of(dm: Datamancer, peer: Peer) -> Served {
        spawn_connection_over(tokio::io::duplex(8192), dm, peer)
    }

    /// Serve the second of two joined streams as a connection of a daemon
    /// running `dm`, its peer holding the first.
    fn spawn_connection_over<S>(streams: (S, S), dm: Datamancer, peer: Peer) -> Served<S>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static,
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let backends = backends_in(dm, dir.path());
        spawn_connection_with(streams, dir, backends, peer)
    }

    /// Serve the second of two joined streams as a connection of a daemon that
    /// answers from `backends` and keeps its files in `dir`.
    fn spawn_connection_with<S>(
        streams: (S, S),
        dir: tempfile::TempDir,
        backends: Backends,
        peer: Peer,
    ) -> Served<S>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static,
    {
        let actor = mpsc::channel(4);
        spawn_connection_to(actor, streams, dir, backends, peer, DataPlane::Service)
    }

    /// Serve the second of two joined streams as a connection to the actor
    /// `cmd_tx` leads to, whose session's events go to `plane`. A test that is
    /// that actor reads what the connection hands it from `cmd_rx`.
    fn spawn_connection_to<S>(
        (cmd_tx, cmd_rx): (mpsc::Sender<ServerCommand>, mpsc::Receiver<ServerCommand>),
        (client, server): (S, S),
        dir: tempfile::TempDir,
        backends: Backends,
        peer: Peer,
        plane: DataPlane,
    ) -> Served<S>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Send + Sync + 'static,
    {
        let (s_read, s_write) = tokio::io::split(server);
        let task = tokio::spawn(serve_connection(
            s_read, s_write, peer, cmd_tx, backends, plane,
        ));
        let (read, write) = tokio::io::split(client);
        Served {
            write,
            replies: BufReader::new(read).lines(),
            cmd_rx,
            task,
            dir,
        }
    }

    /// The backends of a daemon that runs `dm` and keeps its files in `dir`.
    pub(crate) fn backends_in(dm: Datamancer, dir: &std::path::Path) -> Backends {
        let credentials = datamancer_credentials::FileBackend::new(dir.join("creds.json"));
        backends_over(dm, dir, credentials)
    }

    /// [`backends_in`], with its credentials kept in `credentials`.
    fn backends_over(
        dm: Datamancer,
        dir: &std::path::Path,
        credentials: impl datamancer_credentials::CredentialBackend + 'static,
    ) -> Backends {
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(credentials));
        let (hub, _sourced) = CredentialHub::with_store(store);
        let (config_hub, _seeds) = crate::config_hub::ConfigHub::unkeyed(
            Config::parse("").expect("empty config parses to defaults"),
            dir.join("config.toml"),
            crate::mode_file::ModeFile::in_dir(dir),
        );
        Backends {
            dm,
            hub: Arc::new(hub),
            config_hub,
        }
    }

    async fn runtime_for(config: &Config) -> (Datamancer, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_hub, seeds) = crate::config_hub::ConfigHub::unkeyed(
            config.clone(),
            dir.path().join("config.toml"),
            crate::mode_file::ModeFile::in_dir(dir.path()),
        );
        let dm = config
            .clone()
            .build_runtime(seeds)
            .await
            .expect("runtime")
            .datamancer;
        (dm, dir)
    }

    /// A cache whose catalog read waits until `release` is notified, or
    /// `panics`.
    #[derive(Default)]
    struct BlockingCatalogCache {
        release: Arc<tokio::sync::Notify>,
        reads: Arc<AtomicUsize>,
        panics: bool,
    }

    #[async_trait]
    impl datamancer::HistoricalCache for BlockingCatalogCache {
        async fn lookup(
            &self,
            _key: &datamancer::CacheKey,
        ) -> datamancer::Result<Option<datamancer::CacheCoverage>> {
            Ok(None)
        }
        async fn store(
            &self,
            _key: &datamancer::CacheKey,
            _events: &[datamancer::MarketEvent],
        ) -> datamancer::Result<()> {
            Ok(())
        }
        async fn catalog(&self) -> datamancer::Result<Vec<datamancer::CacheCatalogEntry>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            assert!(!self.panics, "the catalog read fails");
            self.release.notified().await;
            Ok(Vec::new())
        }
        fn as_replay_source(
            &self,
            _key: datamancer::CacheKey,
        ) -> Box<dyn datamancer::ReplaySource> {
            unimplemented!("never replayed")
        }
    }

    /// A server around `dm` with no anchors, clients or tap log.
    pub(crate) fn test_server(dm: Datamancer, dir: &std::path::Path) -> Server {
        let Backends {
            dm,
            hub,
            config_hub,
        } = backends_in(dm, dir);
        Server {
            dm,
            #[cfg(not(windows))]
            node: create_node().expect("node"),
            tap_log: None,
            anchors: Vec::new(),
            sessions: HashMap::new(),
            names: HashMap::new(),
            next_session_id: 0,
            closing: Vec::new(),
            snapshot_waiters: SnapshotWaiters::default(),
            #[cfg(not(windows))]
            queries: HashMap::new(),
            #[cfg(not(windows))]
            cancelled: HashMap::new(),
            #[cfg(not(windows))]
            max_queries: 1,
            #[cfg(not(windows))]
            query_persistence: datamancer::PersistenceOptions::none(),
            #[cfg(not(windows))]
            next_client_id: 0,
            #[cfg(not(windows))]
            service_prefix: effective_service_prefix("datamancerd-test").expect("prefix"),
            max_clients: 1,
            admin_socket: dir.join("admin.sock"),
            shutdown_timeout: Duration::from_secs(1),
            diag_interval: Duration::from_secs(1),
            #[cfg(feature = "web-ui")]
            web: None,
            #[cfg(feature = "ws")]
            ws: None,
            hub,
            stamp: Stamp::new("file", config_hub.switch()),
            config_hub,
            #[cfg(windows)]
            allow_any_integrity: false,
            draining: false,
        }
    }

    /// Ping answers the switch the config hub holds: here, the owner's live
    /// choice read from the mode file at boot.
    #[tokio::test]
    async fn ping_reports_the_switch() {
        let dir = tempfile::tempdir().expect("tempdir");
        crate::mode_file::ModeFile::in_dir(dir.path())
            .write(
                datamancer_provider::Mode::Live,
                crate::config_hub::WriteTurn::for_test(),
            )
            .expect("seed mode");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        let (ping_tx, ping_rx) = oneshot::channel();
        let _ = server
            .handle(
                ServerCommand::Request {
                    request: ActorRequest::Ping,
                    reply: ping_tx,
                },
                &cmd_tx,
            )
            .await;
        let pong = settled(ping_rx).await;
        assert_eq!(
            pong.switch(),
            Some(&datamancer_core::Switch::standalone(
                "live",
                datamancer_core::ModeFrom::Chosen
            ))
        );
    }

    /// Every health stamp carries the switch as it stands when stamped.
    #[tokio::test]
    async fn stamped_health_carries_the_switch() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (config_hub, _seeds) = crate::config_hub::ConfigHub::unkeyed(
            Config::parse("").expect("parse"),
            dir.path().join("config.toml"),
            crate::mode_file::ModeFile::in_dir(dir.path()),
        );
        let stamp = Stamp::new("file", config_hub.switch());
        let dm = Datamancer::builder().build().expect("build");

        let before = stamped_health_view(&dm.snapshot_live(), &stamp);
        assert!(
            config_hub
                .set_mode(datamancer_provider::Mode::Live)
                .await
                .is_ok()
        );
        let after = stamped_health_view(&dm.snapshot_live(), &stamp);

        assert_eq!(before.daemon.credential_backend.as_deref(), Some("file"));
        assert_eq!(
            before.daemon.switch.as_ref().and_then(|s| s.mode()),
            Some("paper")
        );
        assert_eq!(
            after.daemon.switch.as_ref().and_then(|s| s.mode()),
            Some("live")
        );
    }

    /// A snapshot whose cache catalog read blocks leaves the actor answering
    /// `ping`, and replies once the read returns.
    #[tokio::test]
    async fn a_snapshot_waiting_on_the_cache_does_not_stall_ping() {
        let release = Arc::new(tokio::sync::Notify::new());
        let dm = Datamancer::builder()
            .historical_cache(Box::new(BlockingCatalogCache {
                release: release.clone(),
                ..Default::default()
            }))
            .build()
            .expect("build");
        let dir = tempfile::tempdir().expect("tempdir");
        let mut server = test_server(dm, dir.path());
        let (cmd_tx, _cmd_rx) = mpsc::channel::<ServerCommand>(4);

        let (snapshot_tx, snapshot_rx) = oneshot::channel();
        let handled = tokio::time::timeout(
            Duration::from_secs(2),
            server.handle(
                ServerCommand::Request {
                    request: ActorRequest::Snapshot,
                    reply: snapshot_tx,
                },
                &cmd_tx,
            ),
        )
        .await;
        assert!(handled.is_ok(), "the actor waited on the cache catalog");

        let (ping_tx, ping_rx) = oneshot::channel();
        let _ = server
            .handle(
                ServerCommand::Request {
                    request: ActorRequest::Ping,
                    reply: ping_tx,
                },
                &cmd_tx,
            )
            .await;
        let pong = settled(ping_rx).await;
        assert!(pong.is_ok(), "{pong:?}");

        release.notify_one();
        let snapshot = settled(snapshot_rx).await;
        assert!(snapshot.is_ok(), "{snapshot:?}");
    }

    /// The drain's deadlines come only once the shutdown's asker has its
    /// reply written, so no drain step can start before the reply is out.
    #[tokio::test]
    async fn the_drain_deadlines_come_only_after_the_shutdown_reply_is_written() {
        let (written_tx, written) = AwaitReplyWritten::pair();
        let start = tokio::time::Instant::now();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(200)).await;
            written_tx.report();
        });
        let deadlines =
            ExitDeadlines::after_shutdown_reply(Duration::from_secs(10), Some(written)).await;
        assert!(
            start.elapsed() >= Duration::from_millis(200),
            "{:?}",
            start.elapsed()
        );
        // The exit's clock started before the wait, not after it.
        assert!(
            deadlines.exit < start + Duration::from_secs(10) + Duration::from_millis(100),
            "the exit deadline counts from the start of the wait"
        );
    }

    /// A command still queued when the drain finishes is answered
    /// `shutting_down`, not dropped: a shutdown that lost a race with another
    /// hears the daemon is stopping instead of seeing its connection close.
    #[tokio::test]
    async fn a_command_queued_as_the_drain_ends_is_answered_shutting_down() {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(4);
        let (reply_tx, reply_rx) = oneshot::channel();
        let (_written_tx, written_rx) = AwaitReplyWritten::pair();
        cmd_tx
            .send(ServerCommand::Shutdown {
                reply: reply_tx,
                written: written_rx,
                asker: Hold::pair().0,
            })
            .await
            .expect("queue the shutdown");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        assert!(drain_servicing_late_requests(std::future::ready(()), &mut cmd_rx, deadline).await);
        assert!(cmd_tx.is_closed(), "a later command would go unanswered");
        drop(cmd_rx);
        let answer = reply_rx.await.expect("the queued shutdown is answered");
        assert_eq!(answer.code(), Some(Code::ShuttingDown), "{answer:?}");
    }

    /// The actor answers a shutdown and stops, handing `run` the asker's
    /// report that the reply is written, for `run` to wait on before the
    /// drain, and the hold on the asker's connection, to drop after it.
    #[tokio::test]
    async fn the_actor_answers_a_shutdown_and_stops_with_the_askers_report() {
        let dm = Datamancer::builder().build().expect("build");
        let dir = tempfile::tempdir().expect("tempdir");
        let mut server = test_server(dm, dir.path());
        let (cmd_tx, _cmd_rx) = mpsc::channel::<ServerCommand>(4);
        let (reply_tx, reply_rx) = oneshot::channel();
        let (written_tx, written_rx) = AwaitReplyWritten::pair();
        let (asker, mut asker_closes) = Hold::pair();

        let flow = server
            .handle(
                ServerCommand::Shutdown {
                    reply: reply_tx,
                    written: written_rx,
                    asker,
                },
                &cmd_tx,
            )
            .await;

        let std::ops::ControlFlow::Break((written, asker)) = flow else {
            panic!("the actor went on after a shutdown");
        };
        assert!(
            is_held(&mut asker_closes),
            "the asker's connection was let go"
        );
        drop(asker);
        let answer = reply_rx.await.expect("the shutdown is answered");
        assert!(answer.is_ok(), "{answer:?}");
        written_tx.report();
        let far = tokio::time::Instant::now() + Duration::from_secs(5);
        assert_eq!(written.until(far).await, ReplyWrite::Written);
    }

    /// Compiles only for a type that clears its memory when it is dropped.
    fn clears_on_drop(_: &impl zeroize::ZeroizeOnDrop) {}

    /// A push is queued only if there is room: the actor never waits on a
    /// peer that is not reading.
    #[tokio::test(start_paused = true)]
    async fn a_closing_push_never_waits_on_a_full_queue() {
        let (peer, daemon_side) = tokio::io::duplex(1);
        let (outbound, _writer) = spawn_writer(daemon_side);
        let pushes = outbound.pushes();
        let line = || OutLine {
            bytes: Zeroizing::new(Box::from(*b"xx")),
            written: None,
        };
        // The writer holds one line in its stalled write; the queue takes the
        // rest.
        while outbound.tx.try_send(line()).is_ok() {
            tokio::task::yield_now().await;
        }

        let started = tokio::time::Instant::now();
        assert_eq!(
            pushes.push(&Push::closing()),
            Pushed::Full,
            "queued past the bound"
        );
        assert_eq!(started.elapsed(), Duration::ZERO, "the push waited");
        drop(peer);
    }

    /// A session's entry can push to its connection and does not keep that
    /// connection's writer running: with the connection gone, the writer
    /// writes what is queued and ends, and nothing more can be pushed.
    #[tokio::test]
    async fn a_push_queue_does_not_keep_the_writer_running() {
        let (peer, daemon_side) = tokio::io::duplex(1024);
        let (outbound, writer) = spawn_writer(daemon_side);
        let pushes = outbound.pushes();
        assert_eq!(
            pushes.push(&Push::closing()),
            Pushed::Queued,
            "there is room"
        );

        drop(outbound);
        writer.await.expect("the writer ends");

        assert_eq!(
            pushes.push(&Push::closing()),
            Pushed::Gone,
            "queued for a peer gone"
        );
        let mut lines = BufReader::new(peer).lines();
        assert_eq!(
            lines.next_line().await.expect("read").as_deref(),
            Some(r#"{"push":"closing"}"#)
        );
        assert_eq!(lines.next_line().await.expect("read"), None);
    }

    /// A peer slow to read a reply is sent, of the views given meanwhile, only
    /// the newest, behind that reply.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_slow_health_reader_gets_the_latest_view_only() {
        use datamancer::ProviderState::{Connected, Connecting, Disconnected};
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let server = test_server(dm, dir.path());
        let (peer, daemon_side) = tokio::io::duplex(64);
        let (outbound, _writer) = spawn_writer(daemon_side);
        let pushes = outbound.pushes();
        let reply = Reply::from_clients(vec!["c".repeat(100)]);
        assert!(outbound.queue(None, reply.clone(), None).await);
        run_clock(Duration::ZERO).await; // the writer waits in the reply

        for state in [Connecting, Connected, Disconnected] {
            let view = view_with_other(&server, state);
            assert_eq!(pushes.health(view), Pushed::Queued);
            run_clock(Duration::ZERO).await;
        }

        let mut lines = BufReader::new(peer).lines();
        let mut read = Vec::new();
        while let Ok(line) = tokio::time::timeout(Duration::from_secs(1), lines.next_line()).await {
            read.push(line.expect("read").expect("open"));
        }
        let [first, second] = &read[..] else {
            panic!("not a reply and one push: {read:?}");
        };
        assert_eq!(*first, serde_json::to_string(&reply).expect("encodes"));
        let ServerLine::Push(Push::Health { view, .. }) = ServerLine::parse(second).expect("parse")
        else {
            panic!("not a health push: {second}");
        };
        assert_eq!(view.providers, [other_provider(Disconnected)]);
    }

    /// The view of the next line, which is a health push, or `None` if no line
    /// comes within a second.
    #[cfg(not(windows))]
    async fn next_health_push(
        lines: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
    ) -> Option<HealthView> {
        let next = tokio::time::timeout(Duration::from_secs(1), lines.next_line()).await;
        let line = next.ok()?.expect("read").expect("open");
        match ServerLine::parse(&line).expect("parse") {
            ServerLine::Push(Push::Health { view, .. }) => Some(view),
            _ => panic!("not a health push: {line}"),
        }
    }

    /// Once the writer has a view it cannot be taken back, and the view is
    /// written once.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_written_health_view_leaves_the_slot_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let server = test_server(dm, dir.path());
        let (peer, daemon_side) = tokio::io::duplex(8192);
        let (outbound, _writer) = spawn_writer(daemon_side);
        let pushes = outbound.pushes();
        let mut lines = BufReader::new(peer).lines();
        let view = server.health_view();

        assert_eq!(pushes.health(view.clone()), Pushed::Queued);

        assert_eq!(next_health_push(&mut lines).await, Some(view));
        assert_eq!(pushes.take_back_health(), None, "still in the slot");
        assert_eq!(next_health_push(&mut lines).await, None, "written twice");
    }

    /// A view for a connection whose writer has ended is not kept.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_view_for_an_ended_writer_is_gone() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let server = test_server(dm, dir.path());
        let (_peer, daemon_side) = tokio::io::duplex(64);
        let (outbound, writer) = spawn_writer(daemon_side);
        let pushes = outbound.pushes();
        drop(outbound);
        writer
            .await
            .expect("the writer ends though the slot is held");

        assert_eq!(pushes.health(server.health_view()), Pushed::Gone);
    }

    /// With every other sender of the health slot gone the writer waits on its
    /// queue alone: it is not woken by the slot, writes what is queued, and ends
    /// with the queue.
    #[tokio::test(start_paused = true)]
    async fn a_writer_whose_health_slot_is_gone_still_writes_its_queue() {
        let (peer, daemon_side) = tokio::io::duplex(64);
        let (tx, rx) = mpsc::channel(CONNECTION_WINDOW);
        let (health, given) = watch::channel(None);
        let polls = Arc::new(AtomicUsize::new(0));
        let writer = tokio::spawn({
            let polls = Arc::clone(&polls);
            let mut writing = Box::pin(write_lines(
                daemon_side,
                datamancer_core::STALL_LIMIT,
                rx,
                health.clone(),
                given,
            ));
            std::future::poll_fn(move |cx| {
                polls.fetch_add(1, Ordering::SeqCst);
                writing.as_mut().poll(cx)
            })
        });
        drop(health);
        run_clock(Duration::ZERO).await;
        let polled = polls.load(Ordering::SeqCst);
        assert!(polled <= 3, "the idle writer was polled {polled} times");

        for _ in 0..2 {
            let line = OutLine::new(&Reply::ok(), None).expect("encodes");
            assert!(tx.send(line).await.is_ok(), "the writer runs");
        }
        drop(tx);
        tokio::time::timeout(Duration::from_secs(1), writer)
            .await
            .expect("the writer ends")
            .expect("joins");
        let mut lines = BufReader::new(peer).lines();
        for _ in 0..2 {
            let line = lines.next_line().await.expect("read");
            assert_eq!(line.as_deref(), Some(r#"{"ok":true}"#));
        }
        assert_eq!(lines.next_line().await.expect("read"), None);
    }

    /// A session is told each second that the daemon is alive, from the
    /// `hello` reply on, and a connection without one is told nothing.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_session_hears_a_beat_every_second() {
        let mut conn = spawn_connection(Peer::owner());
        let quiet = tokio::time::timeout(Duration::from_secs(10), conn.replies.next_line()).await;
        assert!(quiet.is_err(), "a line on a connection with no session");

        let _entry_holds = conn.say_hello().await;
        let from = Instant::now();
        for beat in 1..=3 {
            let line = tokio::time::timeout(HEARTBEAT * 2, conn.replies.next_line())
                .await
                .expect("a beat is due")
                .expect("read")
                .expect("open");
            assert_eq!(line, r#"{"push":"beat"}"#);
            let at = from.elapsed();
            let due = HEARTBEAT * beat;
            assert!(
                at >= due && at < due + Duration::from_millis(50),
                "beat {beat} at {at:?}"
            );
        }
    }

    /// A session is told that the daemon is alive until its connection closes:
    /// after its own `close`, and after the daemon said that it is closing.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn beats_go_on_until_an_ending_sessions_connection_closes() {
        for daemon_closing in [false, true] {
            let mut conn = spawn_connection(Peer::owner());
            conn.send(r#"{"op":"hello","client":"exec-1"}"#).await;
            let Some(ServerCommand::Hello {
                hold,
                pushes,
                reply,
                ..
            }) = conn.cmd_rx.recv().await
            else {
                panic!("a hello reaches the actor");
            };
            let welcome = Reply::welcome("0.0.0", Some("svc-1".to_string()));
            assert!(reply.send(Ok((SessionId(7), welcome))).is_ok());
            next_reply(&mut conn.replies).await.expect("hello's reply");

            let mut expected = vec![r#"{"push":"beat"}"#; 3];
            if daemon_closing {
                assert_eq!(pushes.push(&Push::closing()), Pushed::Queued);
                expected.insert(0, r#"{"push":"closing"}"#);
            } else {
                conn.close_session().await;
            }
            for expected in expected {
                let line = tokio::time::timeout(HEARTBEAT * 2, conn.replies.next_line())
                    .await
                    .expect("a beat is due")
                    .expect("read");
                assert_eq!(line.as_deref(), Some(expected), "{daemon_closing}");
            }

            drop(hold);
            assert!(next_reply(&mut conn.replies).await.is_none());
        }
    }

    /// The beat does not keep a connection's writer running, and ends with it.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_beat_ends_with_its_connection() {
        let (peer, daemon_side) = tokio::io::duplex(1024);
        let (outbound, writer) = spawn_writer(daemon_side);
        let beating = tokio::spawn(beat(outbound.pushes()));
        tokio::time::sleep(HEARTBEAT * 2).await;
        assert!(!beating.is_finished());
        drop(outbound);
        writer.await.expect("the writer ends");
        tokio::time::timeout(HEARTBEAT * 2, beating)
            .await
            .expect("the beat ends")
            .expect("joins");
        drop(peer);
    }

    /// Beats a peer never reads count as lines it does not take: they fill its
    /// connection, and its session ends at the stall limit after that.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_never_reads_is_ended_by_its_unread_beats() {
        let dm = Datamancer::builder().build().expect("build");
        // Room for the `hello` reply and a few beats.
        let mut conn = spawn_connection_over(tokio::io::duplex(256), dm, Peer::owner());
        let entry_holds = conn.say_hello().await;
        let from = Instant::now();
        let end = tokio::time::timeout(Duration::from_mins(2), conn.cmd_rx.recv()).await;
        assert!(matches!(
            end,
            Ok(Some(ServerCommand::EndSession(SessionId(7))))
        ));
        let took = from.elapsed();
        assert!(took >= datamancer_core::STALL_LIMIT, "ended after {took:?}");
        drop(entry_holds);
        conn.task.await.expect("serve_connection task joins");
    }

    /// Check that the daemon leaves the connection open for as long as `hold`
    /// is held, and closes it once that is dropped.
    async fn assert_closed_by_dropping(
        hold: Hold,
        replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
    ) {
        assert_only_beats_for(replies, Duration::from_secs(1)).await;
        drop(hold);
        let closed = tokio::time::timeout(Duration::from_secs(1), next_reply_line(replies))
            .await
            .expect("the daemon closes the connection")
            .expect("a clean close");
        assert_eq!(closed, None);
    }

    /// The connection that asked for the shutdown hears its reply, then stays
    /// open until it is let go after the drain, with the peer still connected. A
    /// second ask on it, refused, does not close it sooner.
    #[tokio::test(start_paused = true)]
    async fn the_connection_that_asked_for_shutdown_is_closed_too() {
        let mut conn = spawn_connection(Peer::owner());
        let line = r#"{"op":"shutdown"}"#;
        let asker = conn.ask_for_shutdown(line).await;

        conn.send(line).await;
        answer_late(conn.cmd_rx.recv().await.expect("the second ask"));
        let refused = next_reply(&mut conn.replies).await.expect("its reply");
        assert_eq!(refused.code(), Some(Code::ShuttingDown), "{refused:?}");

        assert_closed_by_dropping(asker, &mut conn.replies).await;
        conn.task.await.expect("serve_connection task joins");
    }

    /// A session that asked for the shutdown is not closed ahead of its own
    /// end by the end of its hold as the asker: one whose shutdown lost to
    /// another still gets its stream to the end first.
    #[tokio::test(start_paused = true)]
    async fn a_session_that_asked_for_shutdown_stays_open_until_its_session_ends() {
        let mut conn = spawn_connection(Peer::owner());
        let entry_holds = conn.say_hello().await;
        let line = r#"{"op":"shutdown","id":1}"#;
        let asker = conn.ask_for_shutdown(line).await;

        drop(asker);
        assert_closed_by_dropping(entry_holds, &mut conn.replies).await;
        conn.task.await.expect("serve_connection task joins");
        assert!(
            !reached_actor(&mut conn.cmd_rx),
            "a hang-up of a session gone"
        );
    }

    /// A connection that closed its session and then asked for the shutdown
    /// stays open past its own session's end, until it is let go after the
    /// drain.
    #[tokio::test(start_paused = true)]
    async fn an_asker_that_closed_its_session_stays_open_until_the_drain_ends() {
        let mut conn = spawn_connection(Peer::owner());
        let entry_holds = conn.say_hello().await;
        conn.close_session().await;
        let asker = conn.ask_for_shutdown(r#"{"op":"shutdown","id":2}"#).await;

        // Its own teardown ends while the drain still has other sessions.
        drop(entry_holds);
        assert_closed_by_dropping(asker, &mut conn.replies).await;
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, None).await;
    }

    /// A connection that asked for the shutdown and then sends a line the
    /// daemon cannot take is served no further, and stays open until it is let
    /// go after the drain, whether or not it had a session.
    #[tokio::test(start_paused = true)]
    async fn an_asker_that_sends_a_line_the_daemon_cannot_take_stays_open_until_the_drain_ends() {
        let over_long = vec![b'a'; MAX_REQUEST_LINE + 1];
        for (line, refused) in [(over_long, true), (b"\xff\n".to_vec(), false)] {
            for with_session in [false, true] {
                let mut conn = spawn_connection(Peer::owner());
                if with_session {
                    let entry_holds = conn.say_hello().await;
                    conn.close_session().await;
                    // Its own teardown ends while the drain goes on.
                    drop(entry_holds);
                }
                let asker = conn.ask_for_shutdown(r#"{"op":"shutdown","id":2}"#).await;

                conn.write.write_all(&line).await.expect("write");
                if refused {
                    let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
                    assert_eq!(refusal.code(), Some(Code::BadRequest), "{refusal:?}");
                }
                // The connection may be gone already, which the next check
                // reports.
                let _ = conn.write.write_all(b"{\"op\":\"ping\",\"id\":3}\n").await;
                assert_closed_by_dropping(asker, &mut conn.replies).await;
                conn.task.await.expect("serve_connection task joins");
            }
        }
    }

    /// The writer reports a line written only once the whole line is out:
    /// while the peer has not read enough for it to fit, `run` hears nothing.
    #[tokio::test(start_paused = true)]
    async fn a_shutdown_reply_is_reported_only_once_the_whole_line_is_out() {
        let (mut peer, daemon_side) = tokio::io::duplex(4);
        let (outbound, writer) = spawn_writer(daemon_side);
        let (written, awaiting) = AwaitReplyWritten::pair();
        assert!(outbound.queue(None, Reply::ok(), Some(written)).await);
        let soon = tokio::time::Instant::now() + Duration::from_millis(50);
        // Four bytes of `{"ok":true}` fit; the rest waits for the reader.
        let mut report = Box::pin(awaiting.until(soon + Duration::from_secs(5)));
        assert!(
            tokio::time::timeout_at(soon, &mut report).await.is_err(),
            "reported before the line was read"
        );
        let mut line = String::new();
        BufReader::new(&mut peer)
            .read_line(&mut line)
            .await
            .expect("read");
        assert_eq!(line, "{\"ok\":true}\n");
        assert_eq!(report.await, ReplyWrite::Written);
        drop(outbound);
        writer.await.expect("the writer ends");
    }

    /// The `open-query` reply of a session tells the query's pump that it is
    /// written once the peer has taken the whole line, and not before.
    #[cfg(not(windows))]
    #[tokio::test(start_paused = true)]
    async fn an_open_query_reply_reports_itself_written() {
        const PIPE: usize = 256;
        let dm = Datamancer::builder().build().expect("build");
        let mut conn = spawn_connection_over(tokio::io::duplex(PIPE), dm, Peer::owner());
        let _entry_holds = conn.say_hello().await;
        conn.send(
            r#"{"op":"open-query","id":2,"provider":"scripted","symbol":"AAPL","kind":"trade","from":1,"to":2}"#,
        )
        .await;
        let (request, reply) = next_request(&mut conn.cmd_rx).await;
        assert!(matches!(
            request,
            ActorRequest::Session {
                session: SessionId(7),
                op: SessionOp::OpenQuery { .. }
            }
        ));
        let (written, replied) = AwaitReplyWritten::pair();
        // A line the pipe cannot hold, so its write ends only once it is read.
        let service = "s".repeat(2 * PIPE);
        reply
            .send(Answer::Awaited {
                reply: Box::new(Reply::from_query(3, service)),
                written,
            })
            .expect("the connection waits");

        let mut reported = Box::pin(replied.reported());
        assert!(
            tokio::time::timeout(Duration::from_secs(5), &mut reported)
                .await
                .is_err(),
            "reported before the line was read"
        );
        let answer = next_reply(&mut conn.replies).await.expect("a reply");
        assert_eq!(answer.id(), Some(RequestId::new(2)));
        assert_eq!(answer.query(), Some(3));
        assert!(reported.await, "the line is out");
    }

    /// A peer that reads nothing is given up on once a line has waited the
    /// stall limit, and no sooner.
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_takes_nothing_for_the_stall_limit_ends_its_connection() {
        // A one-byte pipe nobody reads: the first write never completes.
        let (peer, daemon_side) = tokio::io::duplex(1);
        let (outbound, writer) = spawn_writer(daemon_side);
        let (written, awaiting) = AwaitReplyWritten::pair();
        assert!(outbound.queue(None, Reply::ok(), Some(written)).await);
        let second = Duration::from_secs(1);
        tokio::time::sleep(datamancer_core::STALL_LIMIT.saturating_sub(second)).await;
        assert!(!writer.is_finished(), "ended before the limit");
        tokio::time::sleep(2 * second).await;
        assert!(writer.is_finished(), "still waiting past the limit");
        writer.await.expect("the writer ends");
        assert!(!awaiting.reported().await, "reported a line never taken");
        assert!(
            !outbound.reply(None, Reply::ok()).await,
            "a line was queued for a peer given up on"
        );
        drop(peer);
    }

    /// A connection waiting for its next request ends once its writer gives
    /// up on a peer that stopped reading.
    #[tokio::test(start_paused = true)]
    async fn a_connection_ends_when_its_peer_stops_reading() {
        let mut conn = spawn_connection(Peer::owner());
        // The replies overfill the pipe, so one of them waits to be written
        // and the reader waits on it.
        conn.write
            .write_all("x\n".repeat(200).as_bytes())
            .await
            .expect("send lines that do not parse");
        let second = Duration::from_secs(1);
        tokio::time::sleep(datamancer_core::STALL_LIMIT.saturating_sub(second)).await;
        assert!(!conn.task.is_finished(), "ended before the limit");
        tokio::time::timeout(2 * second, conn.task)
            .await
            .expect("the connection ends at the limit")
            .expect("serve_connection task joins");
        assert!(conn.cmd_rx.recv().await.is_none(), "a request was taken");
        drop(conn.write);
    }

    /// A request sent behind a reply that does not fit the pipe is not taken
    /// until the peer has read enough for that reply to be written.
    #[tokio::test(start_paused = true)]
    async fn a_request_behind_an_unread_reply_does_not_reach_the_actor() {
        let mut conn = spawn_connection(Peer::owner());
        conn.write
            .write_all(b"{\"op\":\"ping\"}\n{\"op\":\"list-clients\"}\n")
            .await
            .expect("write both");
        let Some(ServerCommand::Request { reply, .. }) = conn.cmd_rx.recv().await else {
            panic!("the ping reaches the actor");
        };
        reply
            .send(oversize_reply().into())
            .expect("the connection waits");

        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            matches!(
                conn.cmd_rx.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ),
            "the second request was taken before the first reply was written"
        );

        assert!(conn.replies.next_line().await.expect("read").is_some());
        let Some(ServerCommand::Request { request, .. }) = conn.cmd_rx.recv().await else {
            panic!("the second request follows the first reply");
        };
        assert!(matches!(request, ActorRequest::ListClients));
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    /// A shutdown's reply holds the next request too, and is given up on,
    /// ending the connection, when the peer never reads it.
    #[tokio::test(start_paused = true)]
    async fn an_unread_shutdown_reply_holds_the_next_request_and_is_given_up_on() {
        let mut conn = spawn_connection(Peer::owner());
        conn.write
            .write_all(b"{\"op\":\"shutdown\"}\n{\"op\":\"ping\"}\n")
            .await
            .expect("write both");
        let Some(ServerCommand::Shutdown {
            reply,
            written,
            asker: _asker,
        }) = conn.cmd_rx.recv().await
        else {
            panic!("the shutdown reaches the actor");
        };
        reply.send(oversize_reply()).expect("the connection waits");

        let past_the_limit = tokio::time::Instant::now() + 2 * datamancer_core::STALL_LIMIT;
        assert_eq!(written.until(past_the_limit).await, ReplyWrite::GivenUp);
        assert!(
            conn.cmd_rx.recv().await.is_none(),
            "the ping was taken behind an unread reply"
        );
        conn.task.await.expect("serve_connection task joins");
        drop(conn.write);
    }

    /// A reply longer than the pipe of [`spawn_connection`], so it is not
    /// written until the peer reads.
    fn oversize_reply() -> Reply {
        Reply::from_query(0, "s".repeat(10_000))
    }

    /// Snapshots asked for while one reads the cache catalog share that read:
    /// against a stalled disk they wait on one read rather than queue a read
    /// each.
    #[tokio::test]
    async fn snapshots_asked_during_a_catalog_read_share_it() {
        let release = Arc::new(tokio::sync::Notify::new());
        let reads = Arc::new(AtomicUsize::new(0));
        let dm = Datamancer::builder()
            .historical_cache(Box::new(BlockingCatalogCache {
                release: release.clone(),
                reads: reads.clone(),
                ..Default::default()
            }))
            .build()
            .expect("build");
        let dir = tempfile::tempdir().expect("tempdir");
        let mut server = test_server(dm, dir.path());
        let (cmd_tx, _cmd_rx) = mpsc::channel::<ServerCommand>(4);

        let mut answers = Vec::new();
        for _ in 0..3 {
            let (tx, rx) = oneshot::channel();
            let _ = server
                .handle(
                    ServerCommand::Request {
                        request: ActorRequest::Snapshot,
                        reply: tx,
                    },
                    &cmd_tx,
                )
                .await;
            answers.push(rx);
        }
        // Let the first read reach the catalog before it is released.
        while reads.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        release.notify_one();

        for answer in answers {
            let snapshot = settled(answer).await;
            assert!(snapshot.is_ok(), "{snapshot:?}");
        }
        assert_eq!(reads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn an_anchor_on_a_disabled_provider_is_skipped_and_any_other_failure_aborts() {
        let anchors = r#"
[[startup_session]]
provider = "alpaca"
symbol = "AAPL"
kind = "trade"
always_on = true

[[startup_session]]
provider = "alpaca"
symbol = "AAPL"
kind = "bar5m"
always_on = true
"#;
        let disabled = Config::parse(anchors).expect("a compiled provider with no section parses");
        let (dm, _dir) = runtime_for(&disabled).await;
        assert!(
            open_anchor(&dm, &disabled.startup_session[0])
                .await
                .expect("a disabled provider does not abort boot")
                .is_none()
        );

        let enabled = Config::parse(&format!(
            "[provider.alpaca]\naccount_type = \"paper\"\n{anchors}"
        ))
        .expect("parse");
        let (dm, _dir) = runtime_for(&enabled).await;
        match open_anchor(&dm, &enabled.startup_session[1]).await {
            Err(DaemonError::Library(datamancer::Error::UnsupportedEventKind { .. })) => {}
            other => panic!(
                "an enabled provider that does not serve the pair aborts: {:?}",
                other.map(|session| session.is_some())
            ),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_control_socket_is_owner_only_from_bind() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("control.sock");
        let _listener = bind_owner_only(&path).expect("bind");
        let mode = std::fs::metadata(&path)
            .expect("socket metadata")
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600, "mode {mode:o}");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn binding_the_control_socket_leaves_only_the_socket() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("c.sock");
        let names = || -> Vec<_> {
            std::fs::read_dir(dir.path())
                .expect("read dir")
                .map(|entry| entry.expect("entry").file_name())
                .collect()
        };
        // What an unclean exit between bind and link leaves behind.
        let stale = dir.path().join(".c.sock.bind");
        std::fs::create_dir(&stale).expect("stale dir");
        drop(std::os::unix::net::UnixListener::bind(stale.join("s")).expect("stale socket"));

        let listener = bind_owner_only(&path).expect("bind");
        assert_eq!(names(), ["c.sock"]);
        let (client, accepted) = tokio::join!(UnixStream::connect(&path), listener.accept());
        client.expect("connect through the final path");
        accepted.expect("accept");

        let taken = bind_owner_only(&path).expect_err("the path is taken");
        assert_eq!(taken.kind(), std::io::ErrorKind::AlreadyExists);
        assert_eq!(names(), ["c.sock"]);
        UnixStream::connect(&path)
            .await
            .expect("the first listener still serves");
    }

    #[tokio::test]
    async fn a_request_line_over_the_bound_is_refused_and_ends_the_connection() {
        let mut conn = spawn_connection(Peer::owner());
        let line = vec![b'a'; MAX_REQUEST_LINE + 1];
        tokio::time::timeout(Duration::from_secs(5), conn.write.write_all(&line))
            .await
            .expect("the line is read")
            .expect("write request");
        let reply = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
            .await
            .expect("an over-long line is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest), "{reply:?}");
        assert!(
            reply.message().unwrap_or_default().contains("1048576"),
            "{reply:?}"
        );
        let next = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
            .await
            .expect("the connection ends");
        assert!(matches!(next, Ok(None)), "{next:?}");
        conn.task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn a_request_line_at_the_bound_is_read() {
        let mut conn = spawn_connection(Peer::owner());
        let mut sent =
            br#"{"op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL "}]}"#
                .to_vec();
        sent.resize(MAX_REQUEST_LINE, b' ');
        sent.push(b'\n');
        tokio::time::timeout(Duration::from_secs(5), conn.write.write_all(&sent))
            .await
            .expect("the line is read")
            .expect("write request");
        let reply = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
            .await
            .expect("a line at the bound is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest), "{reply:?}");
        assert!(
            reply
                .message()
                .unwrap_or_default()
                .contains("invalid symbol `AAPL `"),
            "{reply:?}"
        );
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn a_request_line_read_in_two_goes_is_bounded_whole() {
        let (mut peer, server) = tokio::io::duplex(MAX_REQUEST_LINE * 2);
        let mut reader = BufReader::new(server);
        let mut partial = Vec::new();
        peer.write_all(&vec![b'a'; MAX_REQUEST_LINE])
            .await
            .expect("write the first part");
        let cut = tokio::time::timeout(
            Duration::from_secs(2),
            read_request_line(&mut reader, &mut partial),
        )
        .await;
        assert!(cut.is_err(), "the line has not ended");
        assert_eq!(partial.len(), MAX_REQUEST_LINE);
        peer.write_all(b"a\n").await.expect("write the rest");
        let line = read_request_line(&mut reader, &mut partial)
            .await
            .expect("read");
        assert!(matches!(line, RequestLine::TooLong { .. }));
    }

    /// A line taken is cleared from the reader at once, while lines after it
    /// still wait there. The line, and what is left at the end, are of types
    /// that clear their memory when dropped.
    #[tokio::test]
    async fn a_request_line_taken_is_cleared_from_the_reader() {
        let (taken, waiting) = (&b"a secret\n"[..], &b"next\n"[..]);
        let sent = [taken, waiting].concat();
        let mut reader = ClearingReader::new(sent.as_slice());
        let read = read_request_line(&mut reader, &mut Vec::new()).await;
        let Ok(RequestLine::Text(line)) = read else {
            panic!("a whole line");
        };
        assert_eq!(line.as_str(), "a secret");
        clears_on_drop(&line);
        clears_on_drop(&reader.buffer);
        assert_eq!(reader.buffer[..taken.len()], [0; 9]);
        assert_eq!(&reader.buffer[taken.len()..sent.len()], waiting);
    }

    /// Lines come whole and in order whatever their length, a last one without
    /// a newline among them, and leave nothing in the reader.
    #[tokio::test]
    async fn request_lines_come_whole_whatever_their_length() {
        let long = "x".repeat(5 * READ_BUFFER);
        let text = format!("one\n\n{long}\ntwo\r\nlast");
        let mut reader = ClearingReader::new(text.as_bytes());
        let mut partial = Vec::new();
        for expected in ["one", "", &long, "two", "last"] {
            let read = read_request_line(&mut reader, &mut partial).await;
            let Ok(RequestLine::Text(line)) = read else {
                panic!("a line");
            };
            assert_eq!(line.as_str(), expected);
        }
        let end = read_request_line(&mut reader, &mut partial).await;
        assert!(matches!(end, Ok(RequestLine::End)));
        assert!(reader.buffer.iter().all(|byte| *byte == 0));
    }

    /// The error for a line that is not text holds only why, not the line.
    #[tokio::test]
    async fn the_error_for_a_line_that_is_not_text_does_not_hold_it() {
        let mut reader = ClearingReader::new(&b"a secret\xff\n"[..]);
        let read = read_request_line(&mut reader, &mut Vec::new()).await;
        let Err(error) = read else {
            panic!("the line is not text");
        };
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        let reason = error.into_inner().expect("a reason");
        assert!(reason.is::<std::str::Utf8Error>(), "{reason:?}");
    }

    /// What [`reject_keys_not_round_tripped`] answers, worked out from whole
    /// values.
    fn keys_not_round_tripped_by_value(
        line: &str,
        parsed: &impl serde::Serialize,
    ) -> std::result::Result<(), String> {
        let input = crate::config::unique_json(line)?;
        let canonical = serde_json::to_value(parsed).expect("encodes");
        if let (Some(input), Some(canonical)) = (input.as_object(), canonical.as_object())
            && let Some(key) = input.keys().find(|key| !canonical.contains_key(*key))
        {
            return Err(format!("unknown field `{key}`"));
        }
        Ok(())
    }

    /// The key check answers a line as one that keeps every value would, word
    /// for word: with keys that are odd, escaped, repeated at any depth or
    /// unknown, with values that do not read, and with no object at all.
    #[test]
    fn the_key_check_answers_as_one_on_whole_values_does() {
        let deep = |depth: usize| format!("{{\"a\":{}1{}}}", "[".repeat(depth), "]".repeat(depth));
        let mut lines: Vec<String> = [
            "",
            "{",
            "null",
            "7",
            "[1,{\"a\":1,\"a\":2}]",
            "[{\"b\":1}]",
            "\"a\"",
            "{} trailing",
            "{\"a\":1,}",
            "{1:2}",
        ]
        .map(str::to_owned)
        .into();
        lines.extend([deep(20), deep(126), deep(127), deep(200)]);
        let keys = [
            r#""a""#,
            r#""\u0061""#,
            r#""b""#,
            r#""z\n\"\\""#,
            r#""\u00e9""#,
            "\"\u{e9}\"",
            r#""""#,
            r#""\ud83d\ude00""#,
            r#""\ud800""#,
        ];
        let values = [
            "null",
            "true",
            "-1",
            "18446744073709551616",
            "1.5",
            "1e999",
            r#""s\u0001\"""#,
            r#""\ud800""#,
            r#"[1,"x",{"k":[{}]}]"#,
            r#"{"k":1,"\u006b":2}"#,
            r#"[[{"k":{"n":1,"n":1}}]]"#,
            "nul",
        ];
        for one in keys {
            for value in values {
                lines.push(format!("{{{one}:{value}}}"));
                for two in keys {
                    lines.push(format!("{{{one}:{value},{two}:0}}"));
                    lines.push(format!("{{{two}:0 , {one} : {value}}}"));
                }
            }
        }
        let parsed = [
            serde_json::json!({"a": "s\u{1}\"", "\u{e9}": {"b": 1}, "": [1.5, null]}),
            serde_json::json!({}),
            serde_json::json!([{"a": 1}]),
            serde_json::json!("a"),
        ];
        for line in &lines {
            for parsed in &parsed {
                assert_eq!(
                    reject_keys_not_round_tripped(line, parsed),
                    keys_not_round_tripped_by_value(line, parsed),
                    "{line} against {parsed}"
                );
            }
        }
    }

    /// The same holds of what the requests that carry a secret decode to.
    #[test]
    fn the_key_check_answers_the_same_for_requests_with_a_secret() {
        let secret =
            r#""credentials":{"type":"api_key_pair","key_id":"K","secret":"s\"\u0001","more":1}"#;
        let repeated =
            r#""credentials":{"type":"api_key_pair","key_id":"K","secret":"s","more":1,"more":2}"#;
        for credentials in [secret, repeated] {
            for request in [
                r#""op":"set-credentials","provider":"alpaca""#,
                r#""op":"check-credentials","brokerage":"alpaca","mode":"live""#,
            ] {
                for more in [
                    "",
                    r#","id":3"#,
                    r#","bogus":1"#,
                    r#","z":1,"bogus":"\ud800""#,
                ] {
                    let line = format!("{{{request},{credentials}{more}}}");
                    let Ok(frame) = serde_json::from_str::<RequestFrame>(&line) else {
                        assert!(more.contains("ud800"), "{line} does not decode");
                        continue;
                    };
                    let checked = reject_keys_not_round_tripped(&line, &frame);
                    assert_eq!(
                        checked,
                        keys_not_round_tripped_by_value(&line, &frame),
                        "{line}"
                    );
                    let known = credentials == secret && !more.contains("bogus");
                    assert_eq!(checked.is_ok(), known, "{line}: {checked:?}");
                }
            }
        }
    }

    /// A `capabilities` symbol with outer whitespace fails the request's
    /// decode on the connection, answered `bad_request` naming the symbol.
    #[tokio::test]
    async fn a_capabilities_symbol_with_outer_whitespace_is_bad_request() {
        let mut conn = spawn_connection(Peer::owner());
        let line =
            r#"{"op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL "}]}"#;
        conn.send(line).await;
        let reply = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
            .await
            .expect("an untrimmed symbol is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest), "{reply:?}");
        assert!(
            reply
                .message()
                .unwrap_or_default()
                .contains("invalid symbol `AAPL `")
        );
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn a_subscribe_with_an_untrimmed_symbol_is_bad_request() {
        let mut conn = spawn_connection(Peer::owner());
        let line = r#"{"op":"subscribe","provider":"alpaca","symbol":"AAPL ","kind":"trade"}"#;
        conn.send(line).await;
        let reply = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
            .await
            .expect("an untrimmed symbol is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest));
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn a_subscribe_carrying_asset_class_is_bad_request() {
        let mut conn = spawn_connection(Peer::owner());
        let line = r#"{"op":"subscribe","provider":"alpaca","asset_class":"equity","symbol":"AAPL","kind":"trade"}"#;
        conn.send(line).await;
        let reply = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
            .await
            .expect("a subscribe with asset_class is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest));
        let detail = reply.message().unwrap_or_default();
        assert!(detail.contains("asset_class"), "{detail}");
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn a_subscribe_naming_an_invalid_provider_is_bad_request() {
        let mut conn = spawn_connection(Peer::owner());
        let line = r#"{"op":"subscribe","provider":"Alpaca","symbol":"AAPL","kind":"trade"}"#;
        conn.send(line).await;
        let reply = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
            .await
            .expect("an invalid provider is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest));
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    /// The admin ops carry a typed provider id, so a malformed one fails the
    /// request's decode and is answered `bad_request`, not `unknown_provider`.
    #[tokio::test]
    async fn a_set_credentials_naming_a_malformed_provider_is_bad_request() {
        let mut conn = spawn_connection(Peer::owner());
        let line = r#"{"op":"set-credentials","provider":"Alpaca","credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}}"#;
        conn.send(line).await;
        let reply = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
            .await
            .expect("a malformed provider is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest), "{reply:?}");
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn serve_connection_answers_a_disagreeing_scope_pair_bad_request() {
        let mut conn = spawn_connection(Peer::owner());

        for (fields, message) in [
            (
                r#""scope":"live_backfill""#,
                "scope live_backfill requires backfill_from",
            ),
            (
                r#""scope":"live","backfill_from":7"#,
                "backfill_from requires scope live_backfill",
            ),
            (
                r#""scope":"live_backfill","backfill_from":7,"seed":false"#,
                "seed requires scope live",
            ),
        ] {
            let line = format!(
                r#"{{"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"trade",{fields}}}"#
            );
            conn.send(&line).await;
            let reply = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
                .await
                .expect("a refused pair is answered")
                .expect("read reply")
                .expect("reply line present");
            let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
            assert_eq!(reply.code(), Some(Code::BadRequest));
            let detail = reply.message().expect("message");
            assert!(detail.contains(message), "{detail}");
        }

        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
        assert!(
            !reached_actor(&mut conn.cmd_rx),
            "a frame that does not parse never reaches the actor"
        );
    }

    /// Whether anything reached the actor's command channel. Call once the
    /// connection's task has joined.
    fn reached_actor(cmd_rx: &mut mpsc::Receiver<ServerCommand>) -> bool {
        cmd_rx.try_recv().is_ok()
    }

    /// A connection's EOF names the session it opened, by the id the actor
    /// told it, so a later session under the same name is not torn down.
    #[tokio::test]
    async fn a_connection_eof_names_the_session_it_opened() {
        let mut conn = spawn_connection(Peer::owner());
        // Held as the session's entry would hold it: the session stays open.
        let _entry_holds = conn.say_hello().await;

        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
    }

    /// Once the entry of a connection's session is dropped, the daemon closes
    /// that connection, with the peer still connected.
    #[tokio::test]
    async fn serve_connection_closes_once_its_sessions_entry_is_dropped() {
        let mut conn = spawn_connection(Peer::owner());
        let entry_holds = conn.say_hello().await;

        assert_only_beats_for(&mut conn.replies, Duration::from_millis(50)).await;

        drop(entry_holds);

        let closed =
            tokio::time::timeout(Duration::from_secs(5), next_reply_line(&mut conn.replies))
                .await
                .expect("the daemon closes the connection")
                .expect("a clean close");
        assert_eq!(closed, None);
        conn.task.await.expect("serve_connection task joins");
        assert!(
            !reached_actor(&mut conn.cmd_rx),
            "a teardown was asked for a session already gone"
        );
    }

    /// A connection that never says `hello` answers one request before it
    /// reads the next: a second line sent behind a request the actor has not
    /// answered does not reach the actor.
    #[tokio::test]
    async fn a_connection_without_hello_is_served_one_call_at_a_time() {
        let mut conn = spawn_connection(Peer::owner());
        conn.write
            .write_all(b"{\"op\":\"ping\"}\n{\"op\":\"list-clients\"}\n")
            .await
            .expect("write both");

        let Some(ServerCommand::Request { request, reply, .. }) = conn.cmd_rx.recv().await else {
            panic!("the ping reaches the actor");
        };
        assert!(matches!(request, ActorRequest::Ping));
        tokio::task::yield_now().await;
        assert!(
            matches!(
                conn.cmd_rx.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ),
            "the second request was taken before the first was answered"
        );
        reply
            .send(Reply::ok().into())
            .expect("the connection waits");
        assert!(conn.replies.next_line().await.expect("read").is_some());
        let Some(ServerCommand::Request { request, .. }) = conn.cmd_rx.recv().await else {
            panic!("the second request follows the first reply");
        };
        assert!(matches!(request, ActorRequest::ListClients));
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    /// A reply echoes the id its request carried, a refusal's included, and
    /// carries none otherwise.
    #[tokio::test]
    async fn a_reply_echoes_the_request_id() {
        let mut conn = spawn_connection(Peer::owner());
        for (line, id) in [
            (r#"{"op":"get-config","id":41}"#, Some(41)),
            (r#"{"op":"get-config"}"#, None),
            (r#"{"id":42,"op":"ping","bogus":1}"#, Some(42)),
        ] {
            conn.send(line).await;
            let reply = conn
                .replies
                .next_line()
                .await
                .expect("read")
                .expect("a reply");
            let reply: Reply = serde_json::from_str(&reply).expect("reply parses");
            assert_eq!(reply.id(), id.map(RequestId::new), "{line}: {reply:?}");
        }
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    /// Read reply lines until one echoes `id`.
    async fn reply_with_id(
        replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
        id: u64,
    ) -> serde_json::Value {
        let read = async {
            loop {
                let line = next_reply_line(replies)
                    .await
                    .expect("read")
                    .expect("the connection stays open");
                let reply: serde_json::Value = serde_json::from_str(&line).expect("json");
                if reply["id"] == id {
                    return reply;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), read)
            .await
            .unwrap_or_else(|_| panic!("no reply with id {id}"))
    }

    /// The next request the connection hands the actor.
    async fn next_request(
        cmd_rx: &mut mpsc::Receiver<ServerCommand>,
    ) -> (ActorRequest, oneshot::Sender<Answer>) {
        let next = tokio::time::timeout(Duration::from_secs(5), cmd_rx.recv())
            .await
            .expect("a request reaches the actor");
        let Some(ServerCommand::Request { request, reply }) = next else {
            panic!("the actor is handed something other than a request");
        };
        (request, reply)
    }

    /// The next `hello` the connection hands the actor: its client, its hold
    /// and where it is answered.
    async fn next_hello(
        cmd_rx: &mut mpsc::Receiver<ServerCommand>,
    ) -> (String, Hold, oneshot::Sender<Refused<Opened>>) {
        let next = tokio::time::timeout(Duration::from_secs(5), cmd_rx.recv())
            .await
            .expect("hello reaches the actor");
        let Some(ServerCommand::Hello {
            client,
            hold,
            reply,
            ..
        }) = next
        else {
            panic!("the actor is handed something other than a hello");
        };
        (client, hold, reply)
    }

    const SUBSCRIBE_AAPL: &str =
        r#""op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade""#;

    /// A request a session's connection refuses itself, without the actor.
    const ANOTHER_HELLO: &str = r#""op":"hello","client":"exec-2""#;

    /// A lookup sent behind a subscribe the actor has not answered is
    /// answered first.
    #[tokio::test]
    async fn a_subscribe_waiting_for_its_answer_does_not_delay_a_lookup() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;

        conn.send(&format!("{{{SUBSCRIBE_AAPL},\"id\":1}}")).await;
        let (request, held) = next_request(&mut conn.cmd_rx).await;
        assert!(matches!(
            request,
            ActorRequest::Session {
                session: SessionId(7),
                op: SessionOp::Subscribe { .. }
            }
        ));

        conn.send(r#"{"op":"capabilities","instruments":[],"id":2}"#)
            .await;
        let lookup = reply_with_id(&mut conn.replies, 2).await;
        assert_eq!(lookup["ok"], true, "{lookup}");

        held.send(Reply::ok().into())
            .expect("the wait is still there");
        assert_eq!(reply_with_id(&mut conn.replies, 1).await["ok"], true);
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    /// The actor is handed a connection's commands in the order their lines
    /// were sent, with none of them answered.
    #[tokio::test]
    async fn session_commands_are_applied_in_line_order() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;

        let unsubscribe = SUBSCRIBE_AAPL.replace("subscribe", "unsubscribe");
        let lines = format!(
            "{{{SUBSCRIBE_AAPL},\"id\":1}}\n{{{unsubscribe},\"id\":2}}\n{{{SUBSCRIBE_AAPL},\"id\":3}}\n"
        );
        conn.write.write_all(lines.as_bytes()).await.expect("write");
        let mut held = Vec::new();
        for want in ["subscribe", "unsubscribe", "subscribe"] {
            let (request, reply) = next_request(&mut conn.cmd_rx).await;
            let ActorRequest::Session { op, .. } = request else {
                panic!("unexpected {request:?}");
            };
            assert_eq!(op.name(), want);
            held.push(reply);
        }
        // Answered last to first, each reply still carries its own id.
        for (reply, id) in held.into_iter().zip([1, 2, 3]).rev() {
            reply
                .send(Reply::ok().into())
                .expect("the wait is still there");
            assert_eq!(reply_with_id(&mut conn.replies, id).await["ok"], true);
        }
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    /// Credential and config calls of one connection are answered in the
    /// order sent: a read behind a write reads that write.
    #[tokio::test]
    async fn credential_calls_on_one_connection_run_one_at_a_time() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;

        // Behind an actor request held open, so the calls are served beside it.
        let lines = [
            r#"{"op":"ping","id":9}"#,
            r#"{"op":"set-credentials","provider":"alpaca","credentials":{"type":"api_key_pair","key_id":"K1","secret":"s"},"id":1}"#,
            r#"{"op":"get-credentials","provider":"alpaca","id":2}"#,
            r#"{"op":"clear-credentials","provider":"alpaca","id":3}"#,
            r#"{"op":"get-credentials","provider":"alpaca","id":4}"#,
            r#"{"op":"get-config","id":5}"#,
        ];
        conn.write
            .write_all(format!("{}\n", lines.join("\n")).as_bytes())
            .await
            .expect("write");
        let (_, held) = next_request(&mut conn.cmd_rx).await;
        let mut answers = Vec::new();
        for _ in 1..lines.len() {
            let line =
                tokio::time::timeout(Duration::from_secs(5), next_reply_line(&mut conn.replies))
                    .await
                    .expect("answered beside the held request")
                    .expect("read")
                    .expect("line");
            answers.push(serde_json::from_str::<serde_json::Value>(&line).expect("json"));
        }
        let order: Vec<_> = answers.iter().map(|reply| reply["id"].as_u64()).collect();
        assert_eq!(
            order,
            [Some(1), Some(2), Some(3), Some(4), Some(5)],
            "answered out of order"
        );
        assert_eq!(answers[1]["credentials"]["key_id"], "K1", "{}", answers[1]);
        assert!(answers[3].get("credentials").is_none(), "{}", answers[3]);
        drop(held);
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    /// At EOF with a subscribe unanswered the connection names its session
    /// once, after the subscribe, and ends once the wait is answered.
    #[tokio::test]
    async fn an_eof_with_a_subscribe_in_flight_ends_its_session_once() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        conn.send(&format!("{{{SUBSCRIBE_AAPL},\"id\":1}}")).await;
        let (_, held) = next_request(&mut conn.cmd_rx).await;
        drop(conn.write);
        drop(conn.replies);
        let hangup = tokio::time::timeout(Duration::from_secs(5), conn.cmd_rx.recv())
            .await
            .expect("the EOF is seen with the subscribe unanswered");
        assert!(
            matches!(hangup, Some(ServerCommand::EndSession(SessionId(7)))),
            "the hangup follows the subscribe and names the session"
        );
        assert!(
            !conn.task.is_finished(),
            "the connection ended with a request in flight"
        );
        // As the teardown answers it.
        held.send(session_closing().into())
            .expect("the wait is still there");
        conn.task.await.expect("serve_connection task joins");
        assert!(
            !reached_actor(&mut conn.cmd_rx),
            "a second teardown was asked"
        );
    }

    /// A connection with no request in hand ends, and hangs up on the actor,
    /// once its writer gives up on a peer that stopped reading; until then
    /// the unread reply holds up no request behind it.
    #[tokio::test(start_paused = true)]
    async fn an_idle_connection_ends_when_its_writer_gives_up() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        conn.send(r#"{"op":"ping","id":1}"#).await;
        let (_, reply) = next_request(&mut conn.cmd_rx).await;
        reply
            .send(oversize_reply().into())
            .expect("the wait is there");
        let second = Duration::from_secs(1);
        tokio::time::sleep(second).await;
        conn.send(r#"{"op":"ping","id":2}"#).await;
        let (_, reply) = next_request(&mut conn.cmd_rx).await;
        reply.send(Reply::ok().into()).expect("the wait is there");

        tokio::time::sleep(datamancer_core::STALL_LIMIT.saturating_sub(2 * second)).await;
        assert!(!conn.task.is_finished(), "ended before the limit");
        tokio::time::timeout(2 * second, conn.task)
            .await
            .expect("the connection ends at the limit")
            .expect("serve_connection task joins");
        assert!(matches!(
            conn.cmd_rx.recv().await,
            Some(ServerCommand::EndSession(SessionId(7)))
        ));
        drop((conn.write, conn.replies));
    }

    /// A peer that takes a line a second is never past the stall limit, so it
    /// keeps its connection and gets every reply, though the last ones wait
    /// longer than that for room in the queue.
    #[tokio::test(start_paused = true)]
    async fn a_slow_peer_that_takes_every_line_keeps_its_session() {
        const REQUESTS: u64 = 320;
        let mut conn = spawn_connection(Peer::owner());
        let entry_holds = conn.say_hello().await;
        let actor = tokio::spawn(async move {
            // Dropped at the hang-up, as the session's teardown would.
            let mut entry_holds = Some(entry_holds);
            while let Some(cmd) = conn.cmd_rx.recv().await {
                match cmd {
                    ServerCommand::Request { reply, .. } => {
                        let _ = reply.send(oversize_reply().into());
                    }
                    ServerCommand::EndSession(_) => drop(entry_holds.take()),
                    _ => {}
                }
            }
        });
        let requests = tokio::spawn(async move {
            for id in 0..REQUESTS {
                let line = format!("{{\"op\":\"ping\",\"id\":{id}}}\n");
                if conn.write.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
            }
            conn.write
        });
        let started = tokio::time::Instant::now();
        let mut answered = 0;
        while answered < REQUESTS {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let Some(line) = conn.replies.next_line().await.expect("read") else {
                panic!(
                    "closed after {answered} of {REQUESTS} replies, {:?} in, though a line was taken every second",
                    started.elapsed()
                );
            };
            if !is_push(&line) {
                answered += 1;
            }
        }
        drop(requests.await.expect("the requests are sent"));
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
        actor.await.expect("the actor ends");
    }

    /// A reply waiting for room in a full queue is let go once the writer
    /// gives up on a peer that takes nothing.
    #[tokio::test(start_paused = true)]
    async fn a_reply_waiting_for_room_ends_when_the_writer_gives_up() {
        let (peer, daemon_side) = tokio::io::duplex(1);
        let (outbound, writer) = spawn_writer(daemon_side);
        // One line is being written, and the rest fill the queue.
        for id in 0..=CONNECTION_WINDOW as u64 {
            assert!(
                outbound
                    .queue(Some(RequestId::new(id)), Reply::ok(), None)
                    .await
            );
            tokio::task::yield_now().await;
        }
        let second = Duration::from_secs(1);
        let mut waiting = Box::pin(outbound.queue(Some(RequestId::new(1_000)), Reply::ok(), None));
        assert!(
            tokio::time::timeout(
                datamancer_core::STALL_LIMIT.saturating_sub(second),
                &mut waiting
            )
            .await
            .is_err(),
            "let go before the limit"
        );
        let queued = tokio::time::timeout(2 * second, waiting)
            .await
            .expect("let go at the limit");
        assert!(!queued, "queued for a peer given up on");
        writer.await.expect("the writer ends");
        drop(peer);
    }

    /// With as many requests unanswered as a connection may have, the next
    /// line waits until one of them is answered.
    #[tokio::test(start_paused = true)]
    async fn a_connection_reads_no_further_with_its_window_full() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        let mut held = conn.fill_window().await;
        conn.send(r#"{"op":"ping","id":999}"#).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(
            matches!(
                conn.cmd_rx.try_recv(),
                Err(mpsc::error::TryRecvError::Empty)
            ),
            "a request past the window was taken"
        );
        let answered = held.swap_remove(9);
        answered
            .send(Reply::ok().into())
            .expect("the wait is there");
        let (_, last) = next_request(&mut conn.cmd_rx).await;
        assert_eq!(reply_with_id(&mut conn.replies, 9).await["ok"], true);
        drop((held, last, conn.write, conn.replies));
        conn.task.await.expect("serve_connection task joins");
    }

    /// Every op that needs a session is refused on a connection without one,
    /// naming what it lacks, and does not reach the actor.
    #[tokio::test]
    async fn a_session_call_without_hello_is_refused() {
        let pair = r#""provider":"alpaca","symbol":"AAPL","kind":"trade""#;
        let requests = [
            format!(r#"{{"op":"subscribe",{pair}}}"#),
            format!(r#"{{"op":"unsubscribe",{pair}}}"#),
            format!(r#"{{"op":"open-query",{pair},"from":1,"to":2}}"#),
            r#"{"op":"cancel-query","query":1}"#.to_string(),
            r#"{"op":"close"}"#.to_string(),
            r#"{"op":"watch-health"}"#.to_string(),
        ]
        .map(|line| serde_json::from_str::<Request>(&line).expect(&line));
        let (replies, reached_actor) = exchange(Peer::owner(), &requests).await;
        for (reply, op) in replies.iter().zip([
            "subscribe",
            "unsubscribe",
            "open-query",
            "cancel-query",
            "close",
            "watch-health",
        ]) {
            assert_eq!(reply["code"], "bad_request", "{reply}");
            let message = reply["message"].as_str().expect("a message");
            assert!(
                message.starts_with(op) && message.contains("hello"),
                "{reply}"
            );
        }
        assert!(!reached_actor, "a refused op reached the actor");
    }

    /// A request on a session is refused without an id, whatever it asks,
    /// and the session goes on.
    #[tokio::test]
    async fn a_request_on_a_session_without_an_id_is_a_bad_request() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        for line in [
            r#"{"op":"ping"}"#.to_string(),
            r#"{"op":"get-config"}"#.to_string(),
            r#"{"op":"shutdown"}"#.to_string(),
            r#"{"op":"close"}"#.to_string(),
            format!("{{{SUBSCRIBE_AAPL}}}"),
        ] {
            conn.send(&line).await;
            let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
            assert_eq!(refusal.id(), None, "{line}");
            assert_eq!(
                refusal.code(),
                Some(Code::BadRequest),
                "{line}: {refusal:?}"
            );
            let message = refusal.message().expect("a message");
            assert!(message.contains("carries an id"), "{line}: {message}");
        }
        drop((conn.write, conn.replies));
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
    }

    /// One connection is one session: a further `hello` is refused, with an
    /// id or without, and the session goes on.
    #[tokio::test]
    async fn a_second_hello_on_a_session_connection_is_a_bad_request() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        for (line, id) in [
            (r#"{"op":"hello","client":"exec-2"}"#, None),
            (r#"{"op":"hello","client":"exec-2","id":4}"#, Some(4)),
        ] {
            conn.send(line).await;
            let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
            assert_eq!(refusal.id(), id.map(RequestId::new), "{line}");
            assert_eq!(
                refusal.code(),
                Some(Code::BadRequest),
                "{line}: {refusal:?}"
            );
            let message = refusal.message().expect("a message");
            assert!(message.contains("a session already"), "{line}: {message}");
        }
        drop((conn.write, conn.replies));
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
    }

    /// A refused `hello` leaves the connection without a session, and it may
    /// say `hello` again.
    #[tokio::test]
    async fn a_refused_hello_makes_no_session() {
        let mut conn = spawn_connection(Peer::owner());
        conn.write
            .write_all(b"{\"op\":\"hello\",\"client\":\"taken\"}\n{\"op\":\"close\"}\n")
            .await
            .expect("write");
        let (_, hold, reply) = next_hello(&mut conn.cmd_rx).await;
        assert!(
            reply
                .send(Err(Box::new(refuse(Code::DuplicateClient, "taken"))))
                .is_ok(),
            "the connection waits"
        );
        drop(hold);
        let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
        assert_eq!(refusal.code(), Some(Code::DuplicateClient), "{refusal:?}");
        let refusal = next_reply(&mut conn.replies)
            .await
            .expect("the close's refusal");
        assert_eq!(refusal.code(), Some(Code::BadRequest), "{refusal:?}");

        let _entry_holds = conn.say_hello().await;
        drop((conn.write, conn.replies));
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
    }

    /// A connection that asked for its session's end stays open until the
    /// session is gone, then the daemon closes it and asks for no second
    /// teardown.
    #[tokio::test(start_paused = true)]
    async fn a_connection_is_closed_once_the_session_it_closed_is_gone() {
        let mut conn = spawn_connection(Peer::owner());
        let entry_holds = conn.say_hello().await;
        conn.close_session().await;

        // Until the session is gone.
        assert_only_beats_for(&mut conn.replies, Duration::from_secs(1)).await;

        drop(entry_holds);
        assert!(next_reply(&mut conn.replies).await.is_none());
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, None).await;
        drop(conn.write);
    }

    /// Once a closed session is gone its connection is closed, though its peer
    /// goes on sending: requests, or lines that ask for nothing.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_closed_sessions_connection_ends_though_its_peer_goes_on_sending() {
        for line in [format!("{{{ANOTHER_HELLO},\"id\":2}}\n"), "\n".to_string()] {
            let dm = Datamancer::builder().build().expect("build");
            // A socket, as the daemon serves: its reader can find a line ready
            // every time it looks.
            let socket = UnixStream::pair().expect("pair");
            let mut conn = spawn_connection_over(socket, dm, Peer::owner());
            let entry_holds = conn.say_hello().await;
            conn.close_session().await;

            let lines = line.repeat(65536 / line.len());
            let sender = tokio::spawn(async move {
                while conn.write.write_all(lines.as_bytes()).await.is_ok() {}
            });
            tokio::time::sleep(Duration::from_millis(50)).await;
            drop(entry_holds);
            let closed = tokio::time::timeout(Duration::from_secs(30), async {
                while let Ok(Some(_)) = conn.replies.next_line().await {}
            })
            .await;
            assert!(
                closed.is_ok(),
                "still open 30 s after its session ended, sent {:?} over and over",
                line.trim_end()
            );
            conn.task.await.expect("serve_connection task joins");
            sender
                .await
                .expect("the sender finds the connection closed");
        }
    }

    /// The lines a connection finds ready to read after its session's end are
    /// answered before it closes, up to one the daemon cannot take. In memory
    /// every line sent is found ready.
    #[tokio::test]
    async fn lines_ready_to_read_after_the_session_ended_are_answered() {
        let mut conn = spawn_connection(Peer::owner());
        let entry_holds = conn.say_hello().await;
        conn.close_session().await;

        let mut lines = Vec::new();
        for id in 2..52 {
            lines.extend(format!("{{{ANOTHER_HELLO},\"id\":{id}}}\n").bytes());
        }
        lines.extend(b"\xff\n");
        // The connection runs next once both have happened.
        conn.write.write_all(&lines).await.expect("write");
        drop(entry_holds);

        for id in 2..52 {
            let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
            assert_eq!(refusal.id(), Some(RequestId::new(id)));
            assert_eq!(refusal.code(), Some(Code::BadRequest), "{refusal:?}");
        }
        assert!(next_reply(&mut conn.replies).await.is_none());
        conn.task.await.expect("serve_connection task joins");
    }

    /// Of the lines sent to a socket as its session ends, those the daemon
    /// takes are answered, each once, and it closes the connection without the
    /// rest, which it does not carry out.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_request_unanswered_at_the_close_was_not_carried_out() {
        let sent = 2..42;
        for round in 0..100 {
            let dm = Datamancer::builder().build().expect("build");
            let socket = UnixStream::pair().expect("pair");
            let mut conn = spawn_connection_over(socket, dm, Peer::owner());
            let entry_holds = conn.say_hello().await;
            conn.close_session().await;
            let actor = tokio::spawn(async move {
                let mut carried_out = 0;
                while let Some(command) = conn.cmd_rx.recv().await {
                    let ServerCommand::Request { reply, .. } = command else {
                        panic!("only requests were sent");
                    };
                    carried_out += 1;
                    reply
                        .send(Reply::ok().into())
                        .expect("the connection waits");
                }
                carried_out
            });

            // Further hellos, which the connection refuses itself, and pings,
            // which reach the actor.
            let lines: String = sent
                .clone()
                .map(|id| match id % 2 {
                    0 => format!("{{{ANOTHER_HELLO},\"id\":{id}}}\n"),
                    _ => format!("{{\"op\":\"ping\",\"id\":{id}}}\n"),
                })
                .collect();
            conn.write.write_all(lines.as_bytes()).await.expect("write");
            drop(entry_holds);

            let mut answered = std::collections::HashSet::new();
            let mut pings_answered = 0;
            while let Some(reply) = next_reply(&mut conn.replies).await {
                let id = reply.id().expect("an id").get();
                assert!(sent.contains(&id), "round {round}: {reply:?}");
                assert!(answered.insert(id), "round {round}: {id} answered twice");
                if id % 2 == 0 {
                    assert_eq!(reply.code(), Some(Code::BadRequest), "{reply:?}");
                } else {
                    assert!(reply.is_ok(), "{reply:?}");
                    pings_answered += 1;
                }
            }
            tokio::time::timeout(Duration::from_secs(5), conn.task)
                .await
                .expect("the connection ends")
                .expect("serve_connection task joins");
            let carried_out = actor.await.expect("the actor's task joins");
            assert_eq!(carried_out, pings_answered, "round {round}");
        }
    }

    /// With the window full as the session ends, the connection still waits
    /// for the requests in it, and answers the line found ready behind them.
    #[tokio::test(start_paused = true)]
    async fn a_line_ready_behind_a_full_window_is_answered_after_the_session_ended() {
        let mut conn = spawn_connection(Peer::owner());
        let entry_holds = conn.say_hello().await;
        let held = conn.fill_window().await;
        conn.send(r#"{"op":"get-config","id":999}"#).await;
        drop(entry_holds);
        tokio::time::sleep(Duration::from_secs(1)).await;

        for answer in held {
            answer.send(Reply::ok().into()).expect("the wait is there");
        }
        let mut ids = Vec::new();
        while let Some(reply) = next_reply(&mut conn.replies).await {
            ids.push(reply.id().expect("an id").get());
        }
        ids.sort_unstable();
        let sent: Vec<u64> = (0..CONNECTION_WINDOW as u64).chain([999]).collect();
        assert_eq!(ids, sent, "one reply for each line sent");
        conn.task.await.expect("serve_connection task joins");
    }

    /// Lookups that never come do not keep a connection open past its
    /// session's end with the window full of them, and the line found ready
    /// behind them is answered.
    #[tokio::test(start_paused = true)]
    async fn a_window_full_of_lookups_does_not_outlast_the_session() {
        let mut conn = spawn_connection_of(unlisted(false), Peer::owner());
        let entry_holds = conn.say_hello().await;
        for id in 0..CONNECTION_WINDOW {
            conn.send(&format!("{{\"op\":\"instruments\",\"id\":{id}}}"))
                .await;
        }
        conn.send(r#"{"op":"get-config","id":999}"#).await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        drop(entry_holds);

        let reply = next_reply(&mut conn.replies).await.expect("a reply");
        assert_eq!(reply.id(), Some(RequestId::new(999)), "{reply:?}");
        assert!(next_reply(&mut conn.replies).await.is_none());
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, None).await;
    }

    /// Whether `line`, as the daemon wrote it, is a push.
    fn is_push(line: &str) -> bool {
        matches!(
            ServerLine::parse(line).expect("a whole line"),
            ServerLine::Push(_)
        )
    }

    /// The next line the daemon writes that is no push, or `None` at the end
    /// of the connection. The caller bounds the wait: beats go on for as long
    /// as the connection does.
    async fn next_reply_line(
        replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
    ) -> std::io::Result<Option<String>> {
        loop {
            match replies.next_line().await? {
                Some(line) if is_push(&line) => {}
                line => return Ok(line),
            }
        }
    }

    /// Check that the connection stays open for `limit` and carries nothing in
    /// that time but beats.
    async fn assert_only_beats_for(
        replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
        limit: Duration,
    ) {
        let until = Instant::now() + limit;
        while let Ok(read) = tokio::time::timeout_at(until, replies.next_line()).await {
            let line = read.expect("read");
            assert_eq!(
                line.as_deref(),
                Some(r#"{"push":"beat"}"#),
                "a line, or closed too soon"
            );
        }
    }

    /// The next reply the daemon writes, read whole, or `None` at the end of
    /// the connection.
    async fn next_reply(
        replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
    ) -> Option<Reply> {
        next_reply_within(replies, Duration::from_secs(5)).await
    }

    /// [`next_reply`], waiting up to `limit` for it.
    async fn next_reply_within(
        replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
        limit: Duration,
    ) -> Option<Reply> {
        let line = tokio::time::timeout(limit, next_reply_line(replies))
            .await
            .expect("the daemon writes a reply or closes");
        // A socket the daemon closed with lines of the peer's still unread
        // ends, on Linux, with a reset where another system reports a plain
        // end. Either way every line written before it has been read.
        match line {
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => None,
            line => line
                .expect("read")
                .map(|line| serde_json::from_str(&line).expect("a whole reply line")),
        }
    }

    /// Check that `refusal` is that of a request that carried `id`, if any, and
    /// whose answer was lost: its connection is ending, so it says to connect
    /// again.
    #[track_caller]
    fn assert_unanswered(refusal: &Reply, id: Option<u64>) {
        assert_eq!(refusal.id(), id.map(RequestId::new), "{refusal:?}");
        assert_eq!(refusal.code(), Some(Code::Internal), "{refusal:?}");
        assert_eq!(refusal.verdict(), Some(Verdict::Relink), "{refusal:?}");
    }

    /// What a connection that has ended leaves for the actor is one hang-up
    /// naming `session`, or nothing without one.
    async fn assert_one_hangup(
        cmd_rx: &mut mpsc::Receiver<ServerCommand>,
        session: Option<SessionId>,
    ) {
        if let Some(session) = session {
            let Some(ServerCommand::EndSession(named)) = cmd_rx.recv().await else {
                panic!("the connection hangs up");
            };
            assert_eq!(named, session);
        }
        assert!(
            cmd_rx.recv().await.is_none(),
            "the actor was handed something more"
        );
    }

    /// A request whose answer is dropped is refused `internal` and ends its
    /// connection. A reply the peer has yet to read still arrives whole.
    #[tokio::test]
    async fn a_request_nobody_answers_is_refused_and_ends_the_connection() {
        let mut conn = spawn_connection(Peer::owner());
        let entry_holds = conn.say_hello().await;
        conn.write
            .write_all(b"{\"op\":\"ping\",\"id\":1}\n{\"op\":\"ping\",\"id\":2}\n")
            .await
            .expect("write");
        let (_, first) = next_request(&mut conn.cmd_rx).await;
        let (_, second) = next_request(&mut conn.cmd_rx).await;
        first
            .send(oversize_reply().into())
            .expect("the wait is there");
        // The first reply fills the pipe before the second answer is lost.
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(second);
        tokio::time::sleep(Duration::from_millis(50)).await;

        let first = next_reply(&mut conn.replies)
            .await
            .expect("the first reply");
        assert_eq!(first.id(), Some(RequestId::new(1)));
        assert!(first.is_ok(), "{first:?}");
        let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
        assert_unanswered(&refusal, Some(2));
        drop(entry_holds);
        assert!(next_reply(&mut conn.replies).await.is_none());
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
        drop(conn.write);
    }

    /// Check that a connection the daemon is ending outlives its session's
    /// stream: once the hang-up starts the teardown, it stays open, and takes
    /// no further line, until the sink is flushed and dropped. `ended` is what
    /// [`Served::say_hello`] hands back.
    async fn assert_closed_after_the_flush(ended: Hold, mut conn: Served) {
        let hangup = tokio::time::timeout(Duration::from_secs(5), conn.cmd_rx.recv())
            .await
            .expect("the connection hangs up");
        assert!(matches!(
            hangup,
            Some(ServerCommand::EndSession(SessionId(7)))
        ));
        let (mut entry, gated, _) = gated_entry();
        entry.connection = Some(ended);
        let teardown = ClosingClient::start(entry);
        // The connection may be gone already, which the next check reports.
        let _ = conn.write.write_all(b"{\"op\":\"ping\",\"id\":9}\n").await;
        // Until the flush.
        assert_only_beats_for(&mut conn.replies, Duration::from_secs(1)).await;

        gated.gate.notify_one();
        let sink = Arc::downgrade(&gated);
        drop(gated);
        assert!(next_reply(&mut conn.replies).await.is_none());
        assert!(sink.upgrade().is_none(), "closed before the sink dropped");
        conn.task.await.expect("serve_connection task joins");
        teardown.task.await.expect("the teardown ends");
        assert_one_hangup(&mut conn.cmd_rx, None).await;
    }

    /// A session's line over the bound is refused at once, and its connection
    /// closes only after the session's sink is flushed and dropped.
    #[tokio::test(start_paused = true)]
    async fn an_over_long_line_closes_its_sessions_connection_only_after_the_flush() {
        let mut conn = spawn_connection(Peer::owner());
        let ended = conn.say_hello().await;
        conn.write
            .write_all(&vec![b'a'; MAX_REQUEST_LINE + 1])
            .await
            .expect("write request");
        let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
        assert_eq!(refusal.code(), Some(Code::BadRequest), "{refusal:?}");
        assert_closed_after_the_flush(ended, conn).await;
    }

    /// A session's line that is not UTF-8 gets no answer, and its connection
    /// closes only after the session's sink is flushed and dropped.
    #[tokio::test(start_paused = true)]
    async fn a_line_that_is_not_utf8_closes_its_sessions_connection_only_after_the_flush() {
        let mut conn = spawn_connection(Peer::owner());
        let ended = conn.say_hello().await;
        conn.write
            .write_all(b"\xff\n")
            .await
            .expect("write request");
        assert_closed_after_the_flush(ended, conn).await;
    }

    /// A session's request whose answer is lost is refused at once, and its
    /// connection closes only after the session's sink is flushed and dropped.
    #[tokio::test(start_paused = true)]
    async fn a_lost_answer_closes_its_sessions_connection_only_after_the_flush() {
        let mut conn = spawn_connection(Peer::owner());
        let ended = conn.say_hello().await;
        conn.send(r#"{"op":"ping","id":1}"#).await;
        let (_, answer) = next_request(&mut conn.cmd_rx).await;
        drop(answer);
        let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
        assert_unanswered(&refusal, Some(1));
        assert_closed_after_the_flush(ended, conn).await;
    }

    /// A peer that takes no line for the stall limit has its connection closed
    /// then, with its session's sink still to be flushed.
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_stops_reading_is_closed_without_waiting_for_the_flush() {
        let mut conn = spawn_connection(Peer::owner());
        let ended = conn.say_hello().await;
        conn.send(r#"{"op":"ping","id":1}"#).await;
        let (_, reply) = next_request(&mut conn.cmd_rx).await;
        reply
            .send(oversize_reply().into())
            .expect("the wait is there");

        let second = Duration::from_secs(1);
        let hangup =
            tokio::time::timeout(datamancer_core::STALL_LIMIT + second, conn.cmd_rx.recv())
                .await
                .expect("the connection hangs up at the limit");
        assert!(matches!(
            hangup,
            Some(ServerCommand::EndSession(SessionId(7)))
        ));
        let (mut entry, _gated, _) = gated_entry();
        entry.connection = Some(ended);
        let teardown = ClosingClient::start(entry);
        tokio::time::timeout(second, conn.task)
            .await
            .expect("the connection does not wait for the flush")
            .expect("serve_connection task joins");
        assert!(!teardown.task.is_finished(), "the sink was flushed");
        assert_one_hangup(&mut conn.cmd_rx, None).await;
        drop((conn.write, conn.replies));
    }

    /// A credential store whose `set` waits for the test, as one behind a
    /// keychain prompt does, and counts its calls. A call is cut off by a
    /// message from the test, and goes through once the test drops its end.
    struct HeldStore {
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
        sets: Arc<AtomicUsize>,
    }

    impl datamancer_credentials::CredentialBackend for HeldStore {
        fn name(&self) -> &'static str {
            "held"
        }

        fn get(
            &self,
            _provider: &str,
        ) -> std::result::Result<
            Option<datamancer_provider::ProviderCredentials>,
            datamancer_credentials::CredentialError,
        > {
            Ok(None)
        }

        fn set(
            &self,
            _provider: &str,
            _creds: &datamancer_provider::ProviderCredentials,
        ) -> std::result::Result<(), datamancer_credentials::CredentialError> {
            self.sets.fetch_add(1, Ordering::SeqCst);
            let cut_off = self.release.lock().expect("lock").recv().is_ok();
            assert!(!cut_off, "the call is cut off");
            Ok(())
        }

        fn clear(
            &self,
            _provider: &str,
        ) -> std::result::Result<(), datamancer_credentials::CredentialError> {
            Ok(())
        }
    }

    /// The backends of a daemon that keeps its files in `dir` and its
    /// credentials in a [`HeldStore`], with what releases that store's writes
    /// once dropped, and its count of them.
    fn held_backends(
        dir: &std::path::Path,
    ) -> (Backends, std::sync::mpsc::Sender<()>, Arc<AtomicUsize>) {
        let (release, held) = std::sync::mpsc::channel();
        let sets = Arc::new(AtomicUsize::new(0));
        let store = HeldStore {
            release: std::sync::Mutex::new(held),
            sets: Arc::clone(&sets),
        };
        let dm = Datamancer::builder().build().expect("build");
        (backends_over(dm, dir, store), release, sets)
    }

    /// Move the paused clock on by `time`, in whole seconds, letting every task
    /// run at each. A clock moved by hand goes on while a store call is on its
    /// thread, where it stands still by itself.
    async fn run_clock(time: Duration) {
        let settle = async || {
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
        };
        for _ in 0..time.as_secs() {
            settle().await;
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        settle().await;
    }

    /// The next reply, which the daemon has written already.
    #[track_caller]
    fn reply_out(replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>) -> Reply {
        use futures::FutureExt as _;

        let reply = next_reply(replies).now_or_never();
        reply.expect("no reply is out").expect("closed")
    }

    /// A peer that takes no line for the stall limit has its session ended
    /// then, though a credential call is running, with the admin queue full
    /// and a further call read as well as with room in it. Its connection does
    /// not wait for the running call, and those behind it are not run.
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_stops_reading_ends_its_session_beside_queued_admin_ops() {
        for behind in [ADMIN_QUEUE, ADMIN_QUEUE + 1] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (backends, release, sets) = held_backends(dir.path());
            let mut conn =
                spawn_connection_with(tokio::io::duplex(8192), dir, backends, Peer::owner());
            let _entry_holds = conn.say_hello().await;
            conn.send(&set_key(0)).await;
            conn.send(r#"{"op":"ping","id":1000}"#).await;
            let (_, reply) = next_request(&mut conn.cmd_rx).await;
            reply
                .send(oversize_reply().into())
                .expect("the wait is there");
            for n in 1..=behind {
                conn.send(&set_key(n as u64)).await;
            }

            run_clock(datamancer_core::STALL_LIMIT + Duration::from_secs(1)).await;
            let hangup = conn.cmd_rx.try_recv();
            assert!(
                matches!(hangup, Ok(ServerCommand::EndSession(SessionId(7)))),
                "{behind} calls behind the running one: the session outlives its connection"
            );
            assert!(conn.task.is_finished(), "the running call is waited for");

            drop(release);
            conn.task.await.expect("serve_connection task joins");
            assert_eq!(sets.load(Ordering::SeqCst), 1, "a queued call was run");
            assert_one_hangup(&mut conn.cmd_rx, None).await;
        }
    }

    /// Once the writer has ended, a peer's stall or its close alike, a call
    /// queued behind the one running is not run, though the running one was
    /// answered `timed_out` and so ends with nothing left to send.
    #[tokio::test(start_paused = true)]
    async fn a_call_behind_a_timed_out_one_is_not_run_once_the_writer_has_ended() {
        let second = Duration::from_secs(1);
        for closes in [false, true] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (backends, release, sets) = held_backends(dir.path());
            let mut conn =
                spawn_connection_with(tokio::io::duplex(8192), dir, backends, Peer::owner());
            let _entry_holds = conn.say_hello().await;
            conn.send(&set_key(1)).await;
            run_clock(ANSWER_WITHIN + second).await;
            assert_timed_out(&reply_out(&mut conn.replies), 1);

            // The peer reads nothing more, and asks for one more write.
            conn.send(r#"{"op":"ping","id":1000}"#).await;
            let (_, reply) = next_request(&mut conn.cmd_rx).await;
            reply
                .send(oversize_reply().into())
                .expect("the wait is there");
            run_clock(second * 5).await;
            conn.send(&set_key(2)).await;
            run_clock(second).await;
            if closes {
                drop((conn.write, conn.replies));
                run_clock(second).await;
            } else {
                run_clock(datamancer_core::STALL_LIMIT.saturating_sub(second * 5)).await;
            }
            assert!(
                matches!(
                    conn.cmd_rx.try_recv(),
                    Ok(ServerCommand::EndSession(SessionId(7)))
                ),
                "closes {closes}: the session outlives its connection"
            );
            assert_eq!(sets.load(Ordering::SeqCst), 1, "only the first is running");
            assert!(conn.task.is_finished(), "closes {closes}: held open");

            drop(release); // the running call finishes, and any run after it
            conn.task.await.expect("serve_connection task joins");
            let ran = sets.load(Ordering::SeqCst);
            assert_eq!(ran, 1, "closes {closes}: a queued call was run");
        }
    }

    /// How a connection comes to its end, with a call of its own hung.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Ending {
        /// A request line over the bound.
        OverLongLine,
        /// A request line that is not UTF-8.
        NotUtf8,
        /// A request whose answer is lost.
        LostAnswer,
        /// The session's entry is dropped, as its `close`, its failed pump, its
        /// stream's end and the shutdown drain all do at last.
        SessionGone,
        /// The peer has sent all it will, and still reads.
        Eof,
    }

    impl Ending {
        /// Bring `conn` to this end, and its session's entry, `entry_holds`,
        /// to its own; then read the refusal of what was sent for it, if it
        /// gets one.
        async fn bring(self, conn: &mut Served, entry_holds: Option<Hold>) {
            let refused = match self {
                Self::OverLongLine => {
                    let line = vec![b'a'; MAX_REQUEST_LINE + 1];
                    conn.write.write_all(&line).await.expect("write");
                    Some(Code::BadRequest)
                }
                Self::NotUtf8 => {
                    conn.write.write_all(b"\xff\n").await.expect("write");
                    None
                }
                Self::LostAnswer => {
                    conn.send(r#"{"op":"ping","id":1000}"#).await;
                    let (_, answer) = next_request(&mut conn.cmd_rx).await;
                    drop(answer);
                    Some(Code::Internal)
                }
                Self::SessionGone => None,
                Self::Eof => {
                    conn.write.shutdown().await.expect("half-close");
                    None
                }
            };
            drop(entry_holds);
            if let Some(code) = refused {
                let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
                assert_eq!(refusal.code(), Some(code), "{self:?}: {refusal:?}");
            }
        }
    }

    /// A credential write that hangs, already answered `timed_out`, does not
    /// hold its connection open: however the connection ends, with a session
    /// or without, it closes with the write still hung.
    #[tokio::test(start_paused = true)]
    async fn a_hung_call_already_answered_does_not_hold_its_connection_open() {
        for (ending, session) in [
            (Ending::OverLongLine, true),
            (Ending::OverLongLine, false),
            (Ending::NotUtf8, true),
            (Ending::NotUtf8, false),
            (Ending::LostAnswer, true),
            (Ending::LostAnswer, false),
            (Ending::SessionGone, true),
            (Ending::Eof, true),
            (Ending::Eof, false),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (backends, release, sets) = held_backends(dir.path());
            let streams = tokio::io::duplex(8192);
            let mut conn = spawn_connection_with(streams, dir, backends, Peer::owner());
            let mut entry_holds = None;
            if session {
                entry_holds = Some(conn.say_hello().await);
            }
            conn.send(&set_key(1)).await;
            run_clock(ANSWER_WITHIN + Duration::from_secs(1)).await;
            assert_timed_out(&reply_out(&mut conn.replies), 1);

            ending.bring(&mut conn, entry_holds).await;
            run_clock(Duration::from_secs(1)).await;

            assert!(
                conn.task.is_finished(),
                "{ending:?}, session {session}: the hung call holds the connection open"
            );
            let more = next_reply(&mut conn.replies).await;
            assert!(more.is_none(), "{ending:?}, session {session}: {more:?}");
            assert_eq!(sets.load(Ordering::SeqCst), 1);
            drop(release);
        }
    }

    /// A connection that ends with a credential write hung and another behind
    /// it answers each at its own bound, once, and closes then. The hung write
    /// runs on, to its end: another connection's write for the same provider
    /// waits for it. The one behind it is not run.
    #[tokio::test(start_paused = true)]
    async fn a_connection_ending_with_a_hung_call_closes_once_its_last_call_is_answered() {
        use futures::FutureExt as _;

        let second = Duration::from_secs(1);
        let apart = Duration::from_secs(10);
        for ending in [
            Ending::OverLongLine,
            Ending::NotUtf8,
            Ending::LostAnswer,
            Ending::SessionGone,
            Ending::Eof,
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (backends, release, sets) = held_backends(dir.path());
            let streams = tokio::io::duplex(8192);
            let mut conn = spawn_connection_with(streams, dir, backends.clone(), Peer::owner());
            let entry_holds = conn.say_hello().await;
            conn.send(&set_key(1)).await;
            run_clock(apart).await;
            conn.send(&set_key(2)).await;
            run_clock(second).await;
            ending.bring(&mut conn, Some(entry_holds)).await;

            for (n, wait) in [
                (1, ANSWER_WITHIN.saturating_sub(apart + second)),
                (2, apart),
            ] {
                run_clock(wait.saturating_sub(second)).await;
                let early = next_reply(&mut conn.replies).now_or_never();
                assert!(early.is_none(), "{ending:?}: before {n} is due: {early:?}");
                run_clock(second).await;
                assert_timed_out(&reply_out(&mut conn.replies), n);
            }
            run_clock(second).await;
            assert!(conn.task.is_finished(), "{ending:?}: held open");
            let more = next_reply(&mut conn.replies).await;
            assert!(more.is_none(), "{ending:?}: {more:?}");

            let dir = tempfile::tempdir().expect("tempdir");
            let streams = tokio::io::duplex(8192);
            let mut other = spawn_connection_with(streams, dir, backends, Peer::owner());
            other.send(&set_key(3)).await;
            run_clock(second).await;
            assert_eq!(sets.load(Ordering::SeqCst), 1, "{ending:?}: cut short");
            drop(release);
            let set = next_reply(&mut other.replies).await.expect("a reply");
            assert!(set.is_ok(), "{ending:?}: {set:?}");
            assert_eq!(sets.load(Ordering::SeqCst), 2, "{ending:?}: 2 was run");
        }
    }

    /// A task of the connection that panics ends it.
    #[tokio::test]
    async fn a_panicking_reply_task_ends_the_connection() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let backends = backends_in(dm, dir.path());
        let (cmd_tx, mut cmd_rx) = mpsc::channel(4);
        let (peer, daemon_side) = tokio::io::duplex(8192);
        let (read, write) = tokio::io::split(daemon_side);
        let (outbound, writer) = spawn_writer(write);
        let mut connection = Connection::new(
            read,
            outbound,
            Peer::owner(),
            cmd_tx,
            backends,
            DataPlane::Service,
        );
        connection
            .in_flight
            .spawn(async { panic!("a reply task fails") });
        let served = tokio::time::timeout(Duration::from_secs(5), async {
            let end = connection.serve().await;
            connection.finish(end, writer).await;
            end
        });
        assert_eq!(served.await.expect("the connection ends"), End::Broken);
        assert_one_hangup(&mut cmd_rx, None).await;
        drop(peer);
    }

    /// A provider whose instrument listing never comes, or which `panics` when
    /// asked for it, for its metrics, or for what it supports. A session asks
    /// the last on its own task, and dies of it.
    struct UnlistedProvider {
        panics: bool,
    }

    #[async_trait]
    impl datamancer::Provider for UnlistedProvider {
        fn id(&self) -> ProviderId {
            ProviderId::from_static("unlisted")
        }

        fn supports(
            &self,
            _: &Instrument,
            _: datamancer::EventKind,
            _: datamancer::Surface,
        ) -> bool {
            assert!(!self.panics, "the support check fails");
            false
        }

        async fn start_live(
            &self,
            _: mpsc::Sender<datamancer::ProviderEvent>,
        ) -> std::result::Result<Box<dyn datamancer::LiveHandle>, datamancer::StartError> {
            Err(datamancer::StartError::ProviderDisabled)
        }

        async fn fetch_history(
            &self,
            _: datamancer::HistoryRequest,
            _: mpsc::Sender<datamancer::ProviderData>,
        ) -> datamancer::Result<()> {
            Ok(())
        }

        fn metrics(&self) -> Option<Arc<dyn datamancer::ProviderMetrics>> {
            assert!(!self.panics, "the metrics fail");
            None
        }

        async fn list_instruments(
            &self,
        ) -> datamancer::Result<Vec<(String, datamancer::InstrumentMetadata)>> {
            assert!(!self.panics, "the listing fails");
            std::future::pending().await
        }
    }

    fn unlisted(panics: bool) -> Datamancer {
        Datamancer::builder()
            .provider_arc(Arc::new(UnlistedProvider { panics }))
            .build()
            .expect("build")
    }

    /// A provider that takes a second over each lookup and counts those it has
    /// at once.
    #[derive(Default)]
    struct CountedLookups {
        running: AtomicUsize,
        most: AtomicUsize,
    }

    impl CountedLookups {
        async fn look_up(&self) {
            let running = self.running.fetch_add(1, Ordering::SeqCst) + 1;
            self.most.fetch_max(running, Ordering::SeqCst);
            tokio::time::sleep(Duration::from_secs(1)).await;
            self.running.fetch_sub(1, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl datamancer::Provider for CountedLookups {
        fn id(&self) -> ProviderId {
            ProviderId::from_static("counted")
        }

        fn supports(
            &self,
            _: &Instrument,
            _: datamancer::EventKind,
            _: datamancer::Surface,
        ) -> bool {
            false
        }

        async fn start_live(
            &self,
            _: mpsc::Sender<datamancer::ProviderEvent>,
        ) -> std::result::Result<Box<dyn datamancer::LiveHandle>, datamancer::StartError> {
            Err(datamancer::StartError::ProviderDisabled)
        }

        async fn fetch_history(
            &self,
            _: datamancer::HistoryRequest,
            _: mpsc::Sender<datamancer::ProviderData>,
        ) -> datamancer::Result<()> {
            Ok(())
        }

        async fn capabilities(
            &self,
            _: &Instrument,
        ) -> datamancer::Result<Option<datamancer::InstrumentMetadata>> {
            self.look_up().await;
            Ok(None)
        }

        async fn list_instruments(
            &self,
        ) -> datamancer::Result<Vec<(String, datamancer::InstrumentMetadata)>> {
            self.look_up().await;
            Ok(Vec::new())
        }
    }

    /// A remote peer's lookups are put to the providers four at a time, and one
    /// on the daemon's host has them all put at once. Each is answered, and a
    /// subscribe behind them does not wait for them.
    #[tokio::test(start_paused = true)]
    async fn a_remote_peers_lookups_run_four_at_a_time() {
        const LOOKUPS: usize = 40;
        for (peer, most) in [(Peer::remote(), 4), (Peer::owner(), LOOKUPS)] {
            let provider = Arc::new(CountedLookups::default());
            let dm = Datamancer::builder()
                .provider_arc(Arc::clone(&provider) as Arc<dyn datamancer::Provider>)
                .build()
                .expect("build");
            let mut conn = spawn_connection_of(dm, peer);
            let _entry_holds = conn.say_hello().await;
            for id in 1..=LOOKUPS {
                let asked = if id % 2 == 0 {
                    r#""op":"instruments""#
                } else {
                    r#""op":"capabilities","instruments":[{"provider":"counted","symbol":"A"}]"#
                };
                conn.send(&format!("{{{asked},\"id\":{id}}}")).await;
            }
            conn.send(&format!("{{{SUBSCRIBE_AAPL},\"id\":99}}")).await;
            let (_, reply) = next_request(&mut conn.cmd_rx).await;
            reply.send(Reply::ok().into()).expect("the wait is there");

            let first = next_reply(&mut conn.replies).await.expect("a reply");
            assert_eq!(first.id(), Some(RequestId::new(99)), "{peer:?}: {first:?}");
            let mut answered = std::collections::BTreeSet::new();
            while answered.len() < LOOKUPS {
                let reply = next_reply(&mut conn.replies).await.expect("a reply");
                assert!(reply.is_ok(), "{peer:?}: {reply:?}");
                answered.insert(reply.id().expect("an id").get());
            }
            assert_eq!(provider.most.load(Ordering::SeqCst), most, "{peer:?}");
        }
    }

    /// A remote peer's lookup still waiting behind the ones running when its
    /// bound comes is answered `timed_out`, as they are.
    #[tokio::test(start_paused = true)]
    async fn a_remote_peers_waiting_lookup_is_timed_out_at_the_bound() {
        let mut conn = spawn_connection_of(unlisted(false), Peer::remote());
        let _entry_holds = conn.say_hello().await;
        let asked = Instant::now();
        for id in 0..6 {
            conn.send(&format!("{{\"op\":\"instruments\",\"id\":{id}}}"))
                .await;
        }
        for _ in 0..6 {
            let limit = ANSWER_WITHIN + Duration::from_secs(1);
            let reply = next_reply_within(&mut conn.replies, limit).await;
            let reply = reply.expect("a reply");
            assert_eq!(reply.code(), Some(Code::TimedOut), "{reply:?}");
        }
        assert!(asked.elapsed() < ANSWER_WITHIN + Duration::from_secs(1));
    }

    /// A lookup that panics is refused `internal` with its id, and ends the
    /// connection.
    #[tokio::test]
    async fn a_lookup_that_panics_is_refused_and_ends_the_connection() {
        let mut conn = spawn_connection_of(unlisted(true), Peer::owner());
        let entry_holds = conn.say_hello().await;
        conn.send(r#"{"op":"instruments","id":1}"#).await;
        let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
        assert_unanswered(&refusal, Some(1));
        drop(entry_holds);
        assert!(next_reply(&mut conn.replies).await.is_none());
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
        drop(conn.write);
    }

    /// Without a session too, a request whose answer is lost is refused
    /// `internal`, whatever it asks and whether or not it carried an id, and
    /// ends the connection.
    #[tokio::test]
    async fn a_lost_answer_without_a_session_is_refused_with_an_id_or_without() {
        for (request, for_the_actor) in [
            (r#""op":"hello","client":"exec-1""#, true),
            (r#""op":"ping""#, true),
            (r#""op":"health""#, true),
            (r#""op":"shutdown""#, true),
            (r#""op":"instruments""#, false),
            (r#""op":"provider-status""#, false),
        ] {
            for id in [Some(1), None] {
                let mut conn = spawn_connection_of(unlisted(true), Peer::owner());
                let line = match id {
                    Some(id) => format!("{{{request},\"id\":{id}}}"),
                    None => format!("{{{request}}}"),
                };
                conn.send(&line).await;
                if for_the_actor {
                    let taken = conn.cmd_rx.recv().await;
                    drop(taken.expect("the request reaches the actor"));
                }
                let refusal = next_reply(&mut conn.replies)
                    .await
                    .unwrap_or_else(|| panic!("closed with no refusal: {line}"));
                assert_unanswered(&refusal, id);
                let more = next_reply(&mut conn.replies).await;
                assert!(more.is_none(), "{line}: {more:?}");
                conn.task.await.expect("serve_connection task joins");
                assert_one_hangup(&mut conn.cmd_rx, None).await;
            }
        }
    }

    /// An admin op that panics is refused `internal`, and so is each one queued
    /// behind it.
    #[tokio::test]
    async fn admin_ops_queued_behind_one_that_panics_are_refused() {
        let mut conn = spawn_connection_of(unlisted(true), Peer::owner());
        let entry_holds = conn.say_hello().await;
        // One write, so all three are queued before the worker takes the first.
        conn.write
            .write_all(
                b"{\"op\":\"provider-status\",\"id\":1}\n\
                  {\"op\":\"get-config\",\"id\":2}\n\
                  {\"op\":\"get-config\",\"id\":3}\n",
            )
            .await
            .expect("write");
        for id in 1..=3 {
            let refusal = next_reply(&mut conn.replies).await.expect("a refusal");
            assert_unanswered(&refusal, Some(id));
        }
        drop(entry_holds);
        assert!(next_reply(&mut conn.replies).await.is_none());
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
        drop(conn.write);
    }

    /// Check that `refusal` is that of the request that carried `id`, which
    /// had no answer in time: it says to ask again.
    #[track_caller]
    fn assert_timed_out(refusal: &Reply, id: u64) {
        assert_eq!(refusal.id(), Some(RequestId::new(id)), "{refusal:?}");
        assert_eq!(refusal.code(), Some(Code::TimedOut), "{refusal:?}");
        assert_eq!(refusal.verdict(), Some(Verdict::Later), "{refusal:?}");
    }

    /// Read the reply to the request `id`, sent at `asked`, and check that it
    /// is `timed_out` and comes at the bound.
    async fn assert_timed_out_at_the_bound(
        replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
        id: u64,
        asked: Instant,
    ) {
        let refusal = next_reply_within(replies, ANSWER_WITHIN * 2)
            .await
            .expect("a reply");
        assert_timed_out(&refusal, id);
        let took = asked.elapsed();
        assert!(
            took >= ANSWER_WITHIN && took < ANSWER_WITHIN + Duration::from_secs(1),
            "{took:?}"
        );
    }

    /// Ping with `id`, answering as the actor would, and read the reply.
    async fn assert_goes_on(conn: &mut Served, id: u64) {
        conn.send(&format!("{{\"op\":\"ping\",\"id\":{id}}}")).await;
        let (_, reply) = next_request(&mut conn.cmd_rx).await;
        assert!(reply.send(Reply::ok().into()).is_ok(), "nobody waits");
        let pong = next_reply(&mut conn.replies).await.expect("a reply");
        assert_eq!(pong.id(), Some(RequestId::new(id)));
        assert!(pong.is_ok(), "{pong:?}");
    }

    /// A request with no answer at the bound is answered `timed_out`, not
    /// before it, and its connection goes on. One the next line waits for,
    /// `close`, is no different.
    #[tokio::test(start_paused = true)]
    async fn a_request_still_running_at_the_bound_is_answered_timed_out() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        for (id, op) in [(1, "snapshot"), (2, "close")] {
            let asked = Instant::now();
            conn.send(&format!("{{\"op\":\"{op}\",\"id\":{id}}}")).await;
            let (_, held) = next_request(&mut conn.cmd_rx).await;

            assert_timed_out_at_the_bound(&mut conn.replies, id, asked).await;
            assert!(held.is_closed(), "the actor is not told it was given up on");
        }
        assert_goes_on(&mut conn, 3).await;
    }

    /// A request the actor has no room for is answered `timed_out` at the
    /// bound and never reaches it. The ones that fill its queue reach their
    /// own bound there.
    #[tokio::test(start_paused = true)]
    async fn a_request_the_actor_has_no_room_for_is_answered_timed_out() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        let asked = Instant::now();
        let room = conn.cmd_rx.max_capacity() as u64;
        for id in 0..=room {
            conn.send(&format!("{{\"op\":\"ping\",\"id\":{id}}}")).await;
        }

        let mut timed_out = Vec::new();
        for _ in 0..=room {
            let refusal = next_reply_within(&mut conn.replies, ANSWER_WITHIN * 2)
                .await
                .expect("a reply");
            let id = refusal.id().expect("an id").get();
            assert_timed_out(&refusal, id);
            timed_out.push(id);
        }
        assert!(asked.elapsed() >= ANSWER_WITHIN, "{:?}", asked.elapsed());
        timed_out.sort_unstable();
        assert_eq!(timed_out, (0..=room).collect::<Vec<_>>());

        for _ in 0..room {
            let (_, reply) = next_request(&mut conn.cmd_rx).await;
            assert!(reply.is_closed(), "not given up on");
        }
        assert!(
            !reached_actor(&mut conn.cmd_rx),
            "the one past the room reached the actor"
        );
        assert_goes_on(&mut conn, room + 1).await;
    }

    /// A `hello` or a `shutdown` with no answer at the bound, taken by the
    /// actor or not, is answered `timed_out` and leaves its connection to ask
    /// again.
    #[tokio::test(start_paused = true)]
    async fn a_hello_or_shutdown_at_the_bound_is_answered_timed_out() {
        for op in [r#""op":"hello","client":"c""#, r#""op":"shutdown""#] {
            for taken in [true, false] {
                let mut conn = spawn_connection(Peer::owner());
                let ahead = if taken { 0 } else { conn.cmd_rx.max_capacity() };
                // Each waits out its bound and stays in the actor's queue.
                for id in 0..ahead as u64 {
                    let asked = Instant::now();
                    conn.send(&format!("{{\"op\":\"ping\",\"id\":{id}}}")).await;
                    assert_timed_out_at_the_bound(&mut conn.replies, id, asked).await;
                }
                let asked = Instant::now();
                conn.send(&format!("{{{op},\"id\":9}}")).await;
                assert_timed_out_at_the_bound(&mut conn.replies, 9, asked).await;

                let mut queued = 0;
                while let Ok(command) = conn.cmd_rx.try_recv() {
                    let asked_again = !matches!(command, ServerCommand::Request { .. });
                    assert_eq!(asked_again, taken, "{op}");
                    queued += 1;
                }
                assert_eq!(queued, ahead.max(1), "{op}");
                let _entry_holds = conn.say_hello().await;
                assert_goes_on(&mut conn, 10).await;
            }
        }
    }

    /// A lookup that has found nothing at the bound is answered `timed_out`,
    /// on a session and off one, and its connection goes on.
    #[tokio::test(start_paused = true)]
    async fn a_lookup_at_the_bound_is_answered_timed_out() {
        for session in [true, false] {
            let mut conn = spawn_connection_of(unlisted(false), Peer::owner());
            let _entry_holds = if session {
                Some(conn.say_hello().await)
            } else {
                None
            };
            let asked = Instant::now();
            conn.send(r#"{"op":"instruments","id":1}"#).await;
            assert_timed_out_at_the_bound(&mut conn.replies, 1, asked).await;
            assert_goes_on(&mut conn, 2).await;
        }
    }

    /// A subscribe answered `timed_out` leaves its session without the pair,
    /// though its provider connects later.
    #[cfg(all(not(windows), feature = "scripted-provider"))]
    #[tokio::test(start_paused = true)]
    async fn a_timed_out_subscribe_holds_no_pair() {
        let connect = Duration::from_mins(1);
        let dm = scripted_datamancer_connecting_in(connect);
        let dir = tempfile::tempdir().expect("tempdir");
        let mut server = test_server(dm.clone(), dir.path());
        let mut conn = spawn_connection_of(dm, Peer::owner());
        let (cmd_tx, _server_rx) = mpsc::channel(4);

        conn.send(r#"{"op":"hello","client":"c"}"#).await;
        let hello = conn.cmd_rx.recv().await.expect("hello");
        let _ = server.handle(hello, &cmd_tx).await;
        let welcome = next_reply(&mut conn.replies).await.expect("a reply");
        assert!(welcome.is_ok(), "{welcome:?}");
        let asked = Instant::now();
        conn.send(&format!("{{{SUBSCRIBE_AAPL},\"id\":1}}")).await;
        let subscribe = conn.cmd_rx.recv().await.expect("subscribe");
        let _ = server.handle(subscribe, &cmd_tx).await;
        let entry = server.sessions.values().next().expect("the session lives");
        let client = entry.session.as_ref().expect("open");
        assert_eq!(client.subscriptions().await.len(), 1, "being opened");

        assert_timed_out_at_the_bound(&mut conn.replies, 1, asked).await;

        assert_eq!(entry.commands_in_flight(), 0);
        let held = client.subscriptions().await;
        assert!(held.is_empty(), "the pair stayed: {held:?}");
        tokio::time::sleep(connect).await;
        let held = client.subscriptions().await;
        assert!(held.is_empty(), "the late connect took it: {held:?}");
    }

    /// A credential write past the bound is answered `timed_out` and still
    /// finishes. The calls behind it are answered at their own bound and not
    /// run, and a call sent once the write is done is served.
    #[tokio::test(start_paused = true)]
    async fn admin_calls_behind_a_held_one_time_out_and_are_not_run() {
        use futures::FutureExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let (backends, release, sets) = held_backends(dir.path());
        let mut conn = spawn_connection_with(tokio::io::duplex(8192), dir, backends, Peer::owner());
        let _entry_holds = conn.say_hello().await;
        let later = Duration::from_secs(10);
        let second = Duration::from_secs(1);
        conn.send(&set_key(1)).await;
        run_clock(later).await;
        for n in 2..=4 {
            conn.send(&set_key(n)).await;
        }

        run_clock(ANSWER_WITHIN.saturating_sub(later + second)).await;
        let early = next_reply(&mut conn.replies).now_or_never();
        assert!(early.is_none(), "before the bound: {early:?}");
        run_clock(second * 2).await;
        assert_timed_out(&reply_out(&mut conn.replies), 1);
        let early = next_reply(&mut conn.replies).now_or_never();
        assert!(early.is_none(), "before its own bound: {early:?}");
        run_clock(later).await;
        for n in 2..=4 {
            assert_timed_out(&reply_out(&mut conn.replies), n);
        }

        drop(release); // lets every store call through
        conn.send(&set_key(5)).await;
        let served = next_reply(&mut conn.replies).await.expect("a reply");
        assert_eq!(served.id(), Some(RequestId::new(5)));
        assert!(served.is_ok(), "{served:?}");
        // The first and the last: calls run in order, so one of the others
        // would have been counted by the time the last is answered.
        assert_eq!(
            sets.load(Ordering::SeqCst),
            2,
            "a call answered timed_out was run"
        );
    }

    /// A credential write answered `timed_out` that then ends without a result
    /// ends its connection, with no second answer. The call behind it is not
    /// run and is refused `internal`.
    #[tokio::test(start_paused = true)]
    async fn a_timed_out_write_with_no_result_ends_the_connection() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (backends, release, sets) = held_backends(dir.path());
        let mut conn = spawn_connection_with(tokio::io::duplex(8192), dir, backends, Peer::owner());
        let entry_holds = conn.say_hello().await;
        conn.send(&set_key(1)).await;
        run_clock(Duration::from_secs(10)).await;
        conn.send(&set_key(2)).await;
        run_clock(ANSWER_WITHIN.saturating_sub(Duration::from_secs(9))).await;
        assert_timed_out(&reply_out(&mut conn.replies), 1);

        release.send(()).expect("the write waits");
        drop(release); // a call run after it would go through
        let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
        assert_unanswered(&refusal, Some(2));
        drop(entry_holds);
        let more = next_reply(&mut conn.replies).await;
        assert!(more.is_none(), "{more:?}");
        conn.task.await.expect("serve_connection task joins");
        assert_eq!(sets.load(Ordering::SeqCst), 1, "the call behind was run");
    }

    /// A held credential write whose `timed_out` finds no room, its peer not
    /// reading, goes on: once the store lets it end, another connection's
    /// write for the same provider is made, with that peer still not reading.
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_stops_reading_does_not_hold_up_anothers_write() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (backends, release, _) = held_backends(dir.path());
        let streams = tokio::io::duplex(8192);
        let mut stalled = spawn_connection_with(streams, dir, backends.clone(), Peer::owner());
        let _entry_holds = stalled.say_hello().await;
        let dir = tempfile::tempdir().expect("tempdir");
        let streams = tokio::io::duplex(8192);
        let mut other = spawn_connection_with(streams, dir, backends, Peer::owner());
        stalled.send(&set_key(1)).await;
        // Late enough that the writer has not given up on the peer by the
        // bound: it waits on the first line, and the others fill the queue.
        let filled = Duration::from_secs(20);
        run_clock(filled).await;
        for n in 0..=CONNECTION_WINDOW {
            let ping = format!("{{\"op\":\"ping\",\"id\":{}}}", 1000 + n);
            stalled.send(&ping).await;
            let (_, reply) = next_request(&mut stalled.cmd_rx).await;
            let answer = if n == 0 {
                oversize_reply()
            } else {
                Reply::ok()
            };
            reply.send(answer.into()).expect("the wait is there");
        }
        run_clock(ANSWER_WITHIN.saturating_sub(filled) + Duration::from_secs(1)).await;

        other.send(&set_key(2)).await;
        run_clock(Duration::ZERO).await;
        drop(release); // lets every store call through
        let set = next_reply(&mut other.replies).await.expect("a reply");
        assert_eq!(set.id(), Some(RequestId::new(2)));
        assert!(set.is_ok(), "{set:?}");

        // Its peer reading again, the first write's answer is out.
        let refusal = loop {
            let reply = next_reply(&mut stalled.replies).await.expect("a reply");
            if reply.id() == Some(RequestId::new(1)) {
                break reply;
            }
        };
        assert_timed_out(&refusal, 1);
    }

    /// The job the admin worker is handed for [`set_key`]`(1)`, to be answered by
    /// `deadline`.
    fn set_key_job(deadline: Instant) -> AdminJob {
        let (id, Ok(Route::Owner(gated))) = read_route(&set_key(1)) else {
            panic!("a credential write is for the owner");
        };
        let Ok(OwnerOp::Settings(op)) = gated.authorize(Peer::owner()) else {
            panic!("a credential write is for the admin worker");
        };
        AdminJob {
            taken: TakenRequest::new(id, deadline),
            op: AdminOp::Settings(op),
            written: None,
        }
    }

    /// An admin op already at its deadline when its turn comes is answered
    /// `timed_out` and not run.
    #[tokio::test]
    async fn an_admin_op_at_its_deadline_is_not_started() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (backends, release, sets) = held_backends(dir.path());
        drop(release); // a call started would go through
        let (jobs_tx, jobs) = mpsc::channel(1);
        let job = set_key_job(Instant::now());
        assert!(jobs_tx.send(job).await.is_ok(), "the queue is open");
        drop(jobs_tx);
        let (peer, daemon_side) = tokio::io::duplex(8192);
        let (outbound, _writer) = spawn_writer(daemon_side);

        assert!(run_admin(jobs, backends, outbound).await, "not answered");

        let mut replies = BufReader::new(peer).lines();
        let refusal = next_reply(&mut replies).await.expect("a reply");
        assert_timed_out(&refusal, 1);
        assert_eq!(sets.load(Ordering::SeqCst), 0, "started");
    }

    /// What this thread logs until the guard is dropped.
    fn capture_logs() -> (impl Fn() -> String, tracing::subscriber::DefaultGuard) {
        #[derive(Clone, Default)]
        struct Buf(Arc<std::sync::Mutex<Vec<u8>>>);

        impl std::io::Write for Buf {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().expect("lock").extend_from_slice(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let buf = Buf::default();
        let writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        let logged = move || String::from_utf8(buf.0.lock().expect("lock").clone()).expect("text");
        (logged, datamancer::test_support::capture(subscriber))
    }

    /// An admin op that ends while its `timed_out` waits for room has its end
    /// logged, once, though the writer then gives up on the peer.
    #[tokio::test(start_paused = true)]
    async fn an_admin_op_that_ends_as_its_timed_out_waits_for_room_is_logged() {
        const LATE_END: &str = "an admin op has ended with nobody waiting for its reply";

        let (logged, _capturing) = capture_logs();
        let dir = tempfile::tempdir().expect("tempdir");
        let (backends, release, _) = held_backends(dir.path());
        let (tx, unread) = mpsc::channel(1);
        let outbound = Outbound {
            tx,
            health: watch::channel(None).0,
        };
        assert!(outbound.queue(None, Reply::ok(), None).await, "has room");
        let (jobs_tx, jobs) = mpsc::channel(1);
        let job = set_key_job(Instant::now() + Duration::from_secs(1));
        assert!(jobs_tx.send(job).await.is_ok(), "the queue is open");
        let hub = Arc::clone(&backends.hub);
        let worker = tokio::spawn(run_admin(jobs, backends, outbound));
        run_clock(Duration::from_secs(2)).await;

        drop(release); // lets the store call end
        // Writes for one provider take turns, so the op's own is done.
        let provider = datamancer::providers::alpaca::PROVIDER_ID;
        assert!(hub.set(&provider, key_pair(2)).await.is_ok());
        run_clock(Duration::ZERO).await;
        drop(unread);

        assert!(
            !worker.await.expect("the worker ends"),
            "nothing was queued"
        );
        assert_eq!(logged().matches(LATE_END).count(), 1, "{}", logged());
    }

    /// Without a session too, an admin call still running at the bound is
    /// answered `timed_out`, as is one sent behind it, and the connection goes
    /// on.
    #[tokio::test(start_paused = true)]
    async fn an_admin_call_without_a_session_is_answered_at_the_bound() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (backends, _release, _) = held_backends(dir.path());
        let mut conn = spawn_connection_with(tokio::io::duplex(8192), dir, backends, Peer::owner());
        for n in 1..=2 {
            conn.send(&set_key(n)).await;
            run_clock(ANSWER_WITHIN + Duration::from_secs(1)).await;
            assert_timed_out(&reply_out(&mut conn.replies), n);
        }
        assert_goes_on(&mut conn, 3).await;
    }

    /// Run `server` as the actor `conn` hands its commands to, and answer how
    /// to hand it more. The server's own tasks reach it too.
    #[cfg(not(windows))]
    fn act_for(
        conn: &mut Served,
        mut server: Server,
    ) -> (mpsc::Sender<ServerCommand>, JoinHandle<()>) {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(4);
        let mut from_conn = std::mem::replace(&mut conn.cmd_rx, mpsc::channel(1).1);
        let own = cmd_tx.clone();
        let actor = tokio::spawn(async move {
            loop {
                let cmd = tokio::select! {
                    Some(cmd) = from_conn.recv() => cmd,
                    Some(cmd) = cmd_rx.recv() => cmd,
                    else => break,
                };
                let _ = server.handle(cmd, &own).await;
            }
        });
        (cmd_tx, actor)
    }

    /// A session whose event stream ends without the session having been
    /// closed is ended by the daemon: its name is free and its connection
    /// closes.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_session_whose_event_stream_ends_on_its_own_is_ended() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = unlisted(true);
        let server = test_server(dm.clone(), dir.path());
        let mut conn = spawn_connection_of(dm, Peer::owner());
        let (cmd_tx, actor) = act_for(&mut conn, server);
        conn.send(r#"{"op":"hello","client":"a"}"#).await;
        let welcome = next_reply(&mut conn.replies).await.expect("a reply");
        assert!(welcome.is_ok(), "{welcome:?}");

        conn.send(
            r#"{"op":"subscribe","provider":"unlisted","symbol":"AAPL","kind":"trade","id":1}"#,
        )
        .await;
        let refusal = next_reply(&mut conn.replies).await.expect("a reply");
        assert_eq!(refusal.code(), Some(Code::SessionClosed), "{refusal:?}");

        let end =
            tokio::time::timeout(Duration::from_secs(5), next_reply_line(&mut conn.replies)).await;
        let clients = ask_actor(
            ActorRequest::ListClients,
            &cmd_tx,
            Instant::now() + ANSWER_WITHIN,
        )
        .await;
        let clients = clients.expect("the actor answers");
        assert_eq!(clients.clients(), Some(&[][..]), "its name is still held");
        let end = end.expect("its connection is still open").expect("read");
        assert_eq!(end, None, "a line behind the refusal");
        conn.task.await.expect("serve_connection task joins");
        actor.abort();
    }

    /// Check that `refusal` is that of a read that ended without a result: it
    /// changed nothing, so it says to ask again.
    #[track_caller]
    fn assert_read_cut_off(refusal: &Reply, id: u64) {
        assert_eq!(refusal.id(), Some(RequestId::new(id)), "{refusal:?}");
        assert_eq!(refusal.code(), Some(Code::Internal), "{refusal:?}");
        assert_eq!(refusal.verdict(), Some(Verdict::Later), "{refusal:?}");
    }

    /// A `snapshot` whose read ends without a result is refused `internal`
    /// with the verdict `later`, and its connection and session go on.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_snapshot_with_no_result_is_refused_later_and_the_connection_goes_on() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder()
            .historical_cache(Box::new(BlockingCatalogCache {
                panics: true,
                ..Default::default()
            }))
            .build()
            .expect("build");
        let server = test_server(dm.clone(), dir.path());
        let mut conn = spawn_connection_of(dm, Peer::owner());
        let (_cmd_tx, actor) = act_for(&mut conn, server);
        conn.send(r#"{"op":"hello","client":"a"}"#).await;
        let welcome = next_reply(&mut conn.replies).await.expect("a reply");
        assert!(welcome.is_ok(), "{welcome:?}");

        conn.send(r#"{"op":"snapshot","id":1}"#).await;
        let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
        assert_read_cut_off(&refusal, 1);

        conn.send(r#"{"op":"list-clients","id":2}"#).await;
        let clients = next_reply(&mut conn.replies).await.expect("a reply");
        assert_eq!(clients.clients(), Some(&["a".to_string()][..]));
        actor.abort();
    }

    /// A credential store whose calls panic while `cut_off` is set, a write
    /// after it was made.
    #[derive(Default)]
    struct CutOffStore {
        cut_off: Arc<std::sync::atomic::AtomicBool>,
        kept: std::sync::Mutex<Option<datamancer_provider::ProviderCredentials>>,
    }

    impl CutOffStore {
        fn check(&self) {
            assert!(!self.cut_off.load(Ordering::SeqCst), "the call is cut off");
        }
    }

    impl datamancer_credentials::CredentialBackend for CutOffStore {
        fn name(&self) -> &'static str {
            "cut-off"
        }

        fn get(
            &self,
            _: &str,
        ) -> std::result::Result<
            Option<datamancer_provider::ProviderCredentials>,
            datamancer_credentials::CredentialError,
        > {
            self.check();
            Ok(self.kept.lock().expect("lock").clone())
        }

        fn set(
            &self,
            _: &str,
            creds: &datamancer_provider::ProviderCredentials,
        ) -> std::result::Result<(), datamancer_credentials::CredentialError> {
            *self.kept.lock().expect("lock") = Some(creds.clone());
            self.check();
            Ok(())
        }

        fn clear(
            &self,
            _: &str,
        ) -> std::result::Result<(), datamancer_credentials::CredentialError> {
            *self.kept.lock().expect("lock") = None;
            self.check();
            Ok(())
        }
    }

    /// The backends of a daemon that keeps its files in `dir` and its
    /// credentials in a [`CutOffStore`], and that store's switch, not yet set.
    fn cut_off_backends(dir: &std::path::Path) -> (Backends, Arc<std::sync::atomic::AtomicBool>) {
        let store = CutOffStore::default();
        let cut_off = Arc::clone(&store.cut_off);
        (backends_over(unlisted(false), dir, store), cut_off)
    }

    /// A `get-credentials` whose read ends without a result is refused
    /// `internal` with the verdict `later`, and its connection goes on, with a
    /// session or without: asked again, it is answered.
    #[tokio::test]
    async fn a_get_credentials_with_no_result_is_refused_later_and_the_connection_goes_on() {
        for session in [true, false] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (backends, cut_off) = cut_off_backends(dir.path());
            let streams = tokio::io::duplex(8192);
            let mut conn = spawn_connection_with(streams, dir, backends, Peer::owner());
            let mut _entry_holds = None;
            if session {
                _entry_holds = Some(conn.say_hello().await);
            }

            cut_off.store(true, Ordering::SeqCst);
            conn.send(r#"{"op":"get-credentials","provider":"alpaca","id":1}"#)
                .await;
            let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
            assert_read_cut_off(&refusal, 1);

            cut_off.store(false, Ordering::SeqCst);
            conn.send(r#"{"op":"get-credentials","provider":"alpaca","id":2}"#)
                .await;
            let read = next_reply(&mut conn.replies).await.expect("a reply");
            assert!(read.is_ok(), "{read:?}");
        }
    }

    /// After a `set-credentials` whose write ended without a result, the key
    /// read back is the stored one, which the provider may not have been
    /// given. The same request sent again gives it to the provider.
    #[tokio::test]
    async fn a_set_with_no_result_is_settled_by_sending_it_again_not_by_reading_back() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (backends, cut_off) = cut_off_backends(dir.path());
        let hub = Arc::clone(&backends.hub);
        let in_use = || {
            hub.held(&datamancer::providers::alpaca::PROVIDER_ID)
                .and_then(|key| key.key_id)
        };
        let streams = tokio::io::duplex(8192);
        let mut conn = spawn_connection_with(streams, dir, backends.clone(), Peer::owner());

        cut_off.store(true, Ordering::SeqCst);
        conn.send(&set_key(1)).await;
        let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
        assert_unanswered(&refusal, Some(1));
        assert!(next_reply(&mut conn.replies).await.is_none());

        cut_off.store(false, Ordering::SeqCst);
        let dir = tempfile::tempdir().expect("tempdir");
        let streams = tokio::io::duplex(8192);
        let mut conn = spawn_connection_with(streams, dir, backends, Peer::owner());
        conn.send(r#"{"op":"get-credentials","provider":"alpaca","id":1}"#)
            .await;
        let read = next_reply(&mut conn.replies).await.expect("a reply");
        assert_eq!(read.credentials(), Some(&key_pair(1)), "what is stored");
        assert_eq!(in_use(), None, "what the provider was given");

        conn.send(&set_key(1)).await;
        let set = next_reply(&mut conn.replies).await.expect("a reply");
        assert!(set.is_ok(), "{set:?}");
        assert_eq!(in_use().as_deref(), Some("K1"), "sent again");
    }

    /// A credential write that ends without a result may have been made, so
    /// it is refused as a request whose answer was lost is, and ends its
    /// connection as that does, with a session or without.
    #[tokio::test]
    async fn a_credential_write_with_no_result_is_refused_and_ends_the_connection() {
        for request in [
            r#""op":"set-credentials","provider":"alpaca","credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}"#,
            r#""op":"clear-credentials","provider":"alpaca""#,
        ] {
            for session in [true, false] {
                let dir = tempfile::tempdir().expect("tempdir");
                let (backends, cut_off) = cut_off_backends(dir.path());
                let streams = tokio::io::duplex(8192);
                let mut conn = spawn_connection_with(streams, dir, backends, Peer::owner());
                let mut entry_holds = None;
                if session {
                    entry_holds = Some(conn.say_hello().await);
                }
                cut_off.store(true, Ordering::SeqCst);
                conn.send(&format!("{{{request},\"id\":1}}")).await;
                let refusal = next_reply(&mut conn.replies).await.expect("the refusal");
                assert_unanswered(&refusal, Some(1));
                drop(entry_holds);
                let more = next_reply(&mut conn.replies).await;
                assert!(more.is_none(), "{request}: {more:?}");
                conn.task.await.expect("serve_connection task joins");
                let hung_up = session.then_some(SessionId(7));
                assert_one_hangup(&mut conn.cmd_rx, hung_up).await;
            }
        }
    }

    /// A connection with no session whose admin queue is `admin`, and its peer.
    fn connection_with_admin_queue(
        dir: &std::path::Path,
        admin: mpsc::Sender<AdminJob>,
    ) -> (
        Connection<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
        tokio::io::DuplexStream,
    ) {
        let dm = Datamancer::builder().build().expect("build");
        let backends = backends_in(dm, dir);
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        let (peer, daemon_side) = tokio::io::duplex(8192);
        let (read, write) = tokio::io::split(daemon_side);
        let (outbound, _writer) = spawn_writer(write);
        let mut connection = Connection::new(
            read,
            outbound,
            Peer::owner(),
            cmd_tx,
            backends,
            DataPlane::Service,
        );
        connection.admin = Some(admin);
        (connection, peer)
    }

    /// The request that carried `id`, to be answered by `deadline`.
    fn taken(id: u64, deadline: Instant) -> TakenRequest {
        TakenRequest::new(Some(RequestId::new(id)), deadline)
    }

    /// An admin op read once the worker has stopped is refused `internal` and
    /// ends the connection.
    #[tokio::test]
    async fn an_admin_op_for_a_stopped_worker_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (stopped, jobs) = mpsc::channel(1);
        drop(jobs);
        let (mut connection, peer) = connection_with_admin_queue(dir.path(), stopped);

        let deadline = Instant::now() + ANSWER_WITHIN;
        let next = connection
            .queue_admin(taken(5, deadline), AdminOp::GetConfig, None)
            .await;

        assert_eq!(next, std::ops::ControlFlow::Break(End::Broken));
        let refusal = next_reply(&mut BufReader::new(peer).lines())
            .await
            .expect("the refusal");
        assert_unanswered(&refusal, Some(5));
    }

    /// An admin op the worker has no room for by its deadline is answered
    /// `timed_out` and not handed over, and the connection goes on.
    #[tokio::test(start_paused = true)]
    async fn an_admin_op_the_worker_has_no_room_for_is_answered_timed_out() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (full, mut jobs) = mpsc::channel(1);
        let (mut connection, peer) = connection_with_admin_queue(dir.path(), full);
        let asked = Instant::now();
        let deadline = asked + ANSWER_WITHIN;
        let ahead = connection
            .queue_admin(taken(1, deadline), AdminOp::GetConfig, None)
            .await;
        assert_eq!(ahead, std::ops::ControlFlow::Continue(true));

        let handed = connection.admin(taken(2, deadline), AdminOp::GetConfig);
        let next = tokio::time::timeout(ANSWER_WITHIN * 2, handed).await;

        let next = next.expect("answered at its deadline");
        assert_eq!(next, std::ops::ControlFlow::Continue(()));
        assert!(asked.elapsed() >= ANSWER_WITHIN, "{:?}", asked.elapsed());
        let refusal = next_reply(&mut BufReader::new(peer).lines())
            .await
            .expect("the refusal");
        assert_timed_out(&refusal, 2);
        let queued = jobs.try_recv().expect("the one ahead");
        assert_eq!(queued.taken.log_id(), Some(1));
        assert!(jobs.try_recv().is_err(), "handed over all the same");
    }

    /// A lookup its provider never answers does not hold the connection open
    /// once its session is gone, nor once the peer has left.
    #[tokio::test]
    async fn a_lookup_in_flight_does_not_delay_the_close() {
        for by_the_daemon in [true, false] {
            let mut conn = spawn_connection_of(unlisted(false), Peer::owner());
            let entry_holds = conn.say_hello().await;
            // The ping behind the lookup shows that the lookup was taken.
            conn.write
                .write_all(b"{\"op\":\"instruments\",\"id\":1}\n{\"op\":\"ping\",\"id\":2}\n")
                .await
                .expect("write");
            let (_, ping) = next_request(&mut conn.cmd_rx).await;
            ping.send(Reply::ok().into()).expect("the wait is there");
            let answered = next_reply(&mut conn.replies)
                .await
                .expect("the ping's reply");
            assert_eq!(answered.id(), Some(RequestId::new(2)));

            let session = if by_the_daemon {
                drop(entry_holds);
                None
            } else {
                conn.write.shutdown().await.expect("half-close");
                Some(SessionId(7))
            };
            assert!(next_reply(&mut conn.replies).await.is_none());
            conn.task.await.expect("serve_connection task joins");
            assert_one_hangup(&mut conn.cmd_rx, session).await;
        }
    }

    /// A `set-credentials` line for key `n`, whose secret names the key.
    fn set_key(n: u64) -> String {
        format!(
            r#"{{"op":"set-credentials","provider":"alpaca","credentials":{{"type":"api_key_pair","key_id":"K{n}","secret":"s{n}"}},"id":{n}}}"#
        )
    }

    /// The key a daemon that kept its files in `dir` has stored.
    fn stored_key(dir: &std::path::Path) -> Option<datamancer_provider::ProviderCredentials> {
        datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.join("creds.json")),
        ))
        .get("alpaca")
        .expect("the store reads whole")
    }

    /// Admin ops queued at a peer's EOF all run, in order, and are answered
    /// to a peer still reading, before the connection ends.
    #[tokio::test]
    async fn admin_ops_queued_at_eof_run_to_completion() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        for n in 1..=4 {
            conn.write
                .write_all(format!("{}\n", set_key(n)).as_bytes())
                .await
                .expect("write");
        }
        conn.write.shutdown().await.expect("half-close");
        for n in 1..=4 {
            let reply = next_reply(&mut conn.replies)
                .await
                .expect("each op is answered");
            assert_eq!(reply.id(), Some(RequestId::new(n)));
            assert!(reply.is_ok(), "{reply:?}");
        }
        assert!(next_reply(&mut conn.replies).await.is_none());
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
        assert_eq!(stored_key(conn.dir.path()), Some(key_pair(4)));
    }

    /// With the peer gone altogether, the first queued admin op has run whole
    /// once the connection has ended, and no other is cut short.
    #[tokio::test]
    async fn admin_ops_queued_as_the_peer_leaves_are_not_cut_short() {
        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        let lines: String = (1..=4).map(|n| set_key(n) + "\n").collect();
        conn.write.write_all(lines.as_bytes()).await.expect("write");
        drop((conn.write, conn.replies));
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
        let stored = stored_key(conn.dir.path()).expect("the first op ran");
        assert!((1..=4).any(|n| stored == key_pair(n)), "{stored:?}");
    }

    /// The credentials [`set_key`] sets.
    fn key_pair(n: u64) -> datamancer_provider::ProviderCredentials {
        datamancer_provider::ProviderCredentials::ApiKeyPair {
            key_id: format!("K{n}"),
            secret: datamancer_provider::Secret::new(format!("s{n}")),
        }
    }

    /// A shutdown's reply is written, with its id, before the drain hears of
    /// it, and does not wait for a request still in flight.
    #[tokio::test]
    async fn a_shutdown_beside_a_request_in_flight_is_answered_before_the_drain() {
        use futures::FutureExt as _;

        let mut conn = spawn_connection(Peer::owner());
        let _entry_holds = conn.say_hello().await;
        conn.write
            .write_all(b"{\"op\":\"ping\",\"id\":1}\n{\"op\":\"shutdown\",\"id\":2}\n")
            .await
            .expect("write");
        let (_, held) = next_request(&mut conn.cmd_rx).await;
        let Some(ServerCommand::Shutdown {
            reply,
            written,
            asker: _asker,
        }) = conn.cmd_rx.recv().await
        else {
            panic!("the shutdown reaches the actor");
        };
        reply.send(Reply::ok()).expect("the connection waits");
        let far = tokio::time::Instant::now() + Duration::from_secs(5);
        assert_eq!(written.until(far).await, ReplyWrite::Written);
        let answer = next_reply(&mut conn.replies)
            .now_or_never()
            .expect("the reply is out when the drain hears of it")
            .expect("a reply");
        assert_eq!(answer.id(), Some(RequestId::new(2)));
        assert!(answer.is_ok(), "{answer:?}");

        held.send(Reply::ok().into())
            .expect("the wait is still there");
        let ping = next_reply(&mut conn.replies)
            .await
            .expect("the ping's reply");
        assert_eq!(ping.id(), Some(RequestId::new(1)));
        drop((conn.write, conn.replies));
        conn.task.await.expect("serve_connection task joins");
    }

    /// The refusal of a line that does not decode echoes the id the line
    /// carries, and none when no one id can be read from it.
    #[tokio::test]
    async fn a_refused_line_echoes_the_id_it_carries() {
        let mut conn = spawn_connection(Peer::owner());
        for (line, id) in [
            (r#"{"op":"no-such-op","id":7}"#, Some(7)),
            (r#"{"id":8,"op":"subscribe","client":3}"#, Some(8)),
            (r#"{"id":9,"op":"ping""#, Some(9)),
            ("not json", None),
            ("[1]", None),
            (r#"{"op":"no-such-op"}"#, None),
            (r#"{"op":"no-such-op","id":"7"}"#, None),
            (r#"{"op":"no-such-op","id":7,"id":8}"#, None),
            (r#"{"op":"no-such-op","nested":{"id":7}}"#, None),
        ] {
            conn.send(line).await;
            let reply = conn
                .replies
                .next_line()
                .await
                .expect("read")
                .expect("a reply");
            let reply: Reply = serde_json::from_str(&reply).expect("reply parses");
            assert_eq!(reply.code(), Some(Code::BadRequest), "{line}: {reply:?}");
            assert_eq!(reply.id(), id.map(RequestId::new), "{line}: {reply:?}");
        }
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
    }

    /// The refusal of an over-long line echoes an id within the part read,
    /// and none for an id that part may have cut short.
    #[tokio::test]
    async fn an_over_long_lines_refusal_echoes_an_id_read_whole() {
        let early = format!(r#"{{"id":7,"op":"{}"#, "a".repeat(MAX_REQUEST_LINE));
        let (opening, ending) = (r#"{"op":""#, r#"","id":12"#);
        let pad = MAX_REQUEST_LINE + 1 - opening.len() - ending.len();
        let cut = format!("{opening}{}{ending}345}}", "a".repeat(pad));
        for (line, id) in [(early, Some(7)), (cut, None)] {
            let mut reader = BufReader::new(line.as_bytes());
            let read = read_request_line(&mut reader, &mut Vec::new()).await;
            let (daemon_side, peer) = tokio::io::duplex(8192);
            let (outbound, writer) = spawn_writer(daemon_side);
            assert!(line_to_answer(read, &outbound).await.is_err());
            drop(outbound);
            writer.await.expect("the writer ends");
            let mut lines = BufReader::new(peer).lines();
            let reply = lines.next_line().await.expect("read").expect("a reply");
            let reply: Reply = serde_json::from_str(&reply).expect("reply parses");
            assert_eq!(reply.code(), Some(Code::BadRequest), "{reply:?}");
            assert_eq!(reply.id(), id.map(RequestId::new));
        }
    }

    /// A connection answers a shutdown and only then tells the actor the
    /// reply is written, so the drain, which may close the connection or end
    /// the process, cannot overtake the reply.
    #[tokio::test]
    async fn a_connection_reports_its_shutdown_reply_written() {
        use futures::FutureExt as _;

        let mut conn = spawn_connection(Peer::owner());
        conn.send(r#"{"op":"shutdown"}"#).await;
        let Some(ServerCommand::Shutdown {
            reply,
            written,
            asker: _asker,
        }) = conn.cmd_rx.recv().await
        else {
            panic!("the shutdown reaches the actor as a shutdown");
        };
        reply
            .send(Reply::ok())
            .expect("the connection waits for the reply");
        let far = tokio::time::Instant::now() + Duration::from_secs(5);
        assert_eq!(written.until(far).await, ReplyWrite::Written);
        let line = conn
            .replies
            .next_line()
            .now_or_never()
            .expect("the reply is already written when the report arrives")
            .expect("read reply")
            .expect("reply line present");
        let answer: Reply = serde_json::from_str(&line).expect("reply parses");
        assert!(answer.is_ok(), "{answer:?}");
    }

    /// A sink whose flush waits to be let through, and which reports, as it is
    /// dropped, whether its session's connection is still held open.
    struct GatedSink {
        gate: tokio::sync::Notify,
        hold: Arc<std::sync::Mutex<HoldEnd>>,
        held_at_drop: Option<oneshot::Sender<bool>>,
    }

    #[async_trait]
    impl EventSink for GatedSink {
        async fn publish(&self, _: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            datamancer::traits::PublishOutcome::Delivered
        }

        async fn flush(&self) -> datamancer::Result<()> {
            self.gate.notified().await;
            Ok(())
        }
    }

    impl Drop for GatedSink {
        fn drop(&mut self) {
            if let Some(report) = self.held_at_drop.take() {
                let _ = report.send(is_held(&mut self.hold.lock().expect("lock")));
            }
        }
    }

    /// Whether the [`Hold`] that `end` waits on is still there.
    fn is_held(end: &mut HoldEnd) -> bool {
        matches!(end.0.try_recv(), Err(oneshot::error::TryRecvError::Empty))
    }

    /// What a test sees of a [`gated_entry`]: its connection's hold, and what
    /// its sink found of that hold as it was dropped.
    struct HoldWatch {
        hold: Arc<std::sync::Mutex<HoldEnd>>,
        held_at_drop: oneshot::Receiver<bool>,
    }

    impl HoldWatch {
        fn is_held(&self) -> bool {
            is_held(&mut self.hold.lock().expect("lock"))
        }

        /// The sink is dropped with the connection still held, which is then
        /// let go.
        async fn assert_let_go_after_the_sink(&mut self) {
            let limit = Duration::from_secs(5);
            let held = tokio::time::timeout(limit, &mut self.held_at_drop)
                .await
                .expect("the sink is dropped")
                .expect("the sink reports");
            assert!(
                held,
                "the connection was let go before the sink was dropped"
            );
            tokio::time::timeout(limit, async {
                while self.is_held() {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("the connection is let go");
        }
    }

    /// A session's entry on a [`GatedSink`], that sink, and what to watch.
    fn gated_entry() -> (SessionEntry, Arc<GatedSink>, HoldWatch) {
        let (connection, gone) = Hold::pair();
        let (report, held_at_drop) = oneshot::channel();
        let hold = Arc::new(std::sync::Mutex::new(gone));
        let gated = Arc::new(GatedSink {
            gate: tokio::sync::Notify::new(),
            hold: Arc::clone(&hold),
            held_at_drop: Some(report),
        });
        let mut entry = closing_entry(gated.clone());
        entry.connection = Some(connection);
        (entry, gated, HoldWatch { hold, held_at_drop })
    }

    /// The shutdown drain lets a client's connection close only after the
    /// client's sink is flushed and dropped.
    #[tokio::test]
    async fn the_drain_closes_a_clients_connection_only_after_its_sink_is_flushed() {
        let (entry, gated, mut watch) = gated_entry();

        let draining = spawn_drain_of(entry, Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(watch.is_held(), "let go before the flush ended");

        gated.gate.notify_one();
        drop(gated);
        watch.assert_let_go_after_the_sink().await;
        draining.await.expect("the drain ends");
    }

    /// A sink whose publish holds its thread for a while, as a publish does
    /// that is on-CPU when its pump is aborted.
    #[cfg(not(windows))]
    struct SlowPublishSink {
        published: Arc<AtomicBool>,
    }

    #[cfg(not(windows))]
    #[async_trait]
    impl EventSink for SlowPublishSink {
        async fn publish(&self, _: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            std::thread::sleep(Duration::from_millis(400));
            self.published.store(true, Ordering::SeqCst);
            datamancer::traits::PublishOutcome::Delivered
        }

        async fn flush(&self) -> datamancer::Result<()> {
            Ok(())
        }
    }

    /// A close the drain's time limit cut off leaves the pump running. The
    /// drain waits for the aborted pump to let go of the sink before it lets
    /// go of the connection, so no publish lands after the client saw it close.
    #[cfg(not(windows))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_close_cut_off_by_the_limit_still_drops_the_sink_before_the_connection() {
        use datamancer::{Price, ProviderId, Quantity, Seq, Trade};

        let published = Arc::new(AtomicBool::new(false));
        let sink: Arc<dyn EventSink> = Arc::new(SlowPublishSink {
            published: Arc::clone(&published),
        });
        let released = Arc::downgrade(&sink);
        let (mut entry, mut gone) = connected_entry(Arc::clone(&sink));
        // One event, then the stream stays open: the pump is mid-publish
        // when the drain's limit cuts the close off.
        let events = futures::stream::iter([datamancer::MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("fake"), "AAPL"),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(1),
            seq: Seq(1),
            price: Price::from_f64_round(1.0),
            size: Quantity::from_units(1),
        })])
        .chain(futures::stream::pending());
        entry.pump = spawn_pump(events, sink, entry.closing.subscribe(), no_tear_down());
        tokio::time::sleep(Duration::from_millis(20)).await;

        let draining = spawn_drain_of(entry, Duration::from_millis(100));

        gone.reached().await;
        let sink_held = released.upgrade().is_some();
        let published_at_close = published.load(Ordering::SeqCst);
        draining.await.expect("the drain ends");
        tokio::time::sleep(Duration::from_millis(600)).await;
        let published_later = published.load(Ordering::SeqCst);
        assert!(
            !sink_held && (published_at_close || !published_later),
            "connection let go with sink still held: {sink_held}; published at close: \
             {published_at_close}; published after close: {published_later}"
        );
    }

    /// A drain cut off at the exit deadline promises nothing about
    /// `SessionClosing`. The closes publish it early, and the cut-off here
    /// lands later, in a stalled tap-log flush: the client was sent its
    /// `SessionClosing`, and then its connection is let go as the cut-off
    /// drain is dropped.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_drain_cut_off_in_the_tap_log_flush_had_published_session_closing() {
        use datamancer::Control;

        struct StalledTapLog;

        #[async_trait]
        impl TapLog for StalledTapLog {
            async fn append(&self, _: &datamancer::MarketEvent) -> datamancer::Result<()> {
                Ok(())
            }
            async fn flush(&self) -> datamancer::Result<()> {
                std::future::pending().await
            }
            fn as_replay_source(&self) -> Box<dyn datamancer::ReplaySource> {
                unreachable!("not used")
            }
        }

        struct ClosingSeen(Arc<AtomicBool>);

        #[async_trait]
        impl EventSink for ClosingSeen {
            async fn publish(
                &self,
                ev: datamancer::MarketEvent,
            ) -> datamancer::traits::PublishOutcome {
                if matches!(&ev, datamancer::MarketEvent::Control(c) if c.kind == ControlKind::SessionClosing)
                {
                    self.0.store(true, Ordering::SeqCst);
                }
                datamancer::traits::PublishOutcome::Delivered
            }
            async fn flush(&self) -> datamancer::Result<()> {
                Ok(())
            }
        }

        let closing_published = Arc::new(AtomicBool::new(false));
        let sink: Arc<dyn EventSink> = Arc::new(ClosingSeen(Arc::clone(&closing_published)));
        let (mut entry, mut gone) = connected_entry(Arc::clone(&sink));
        // What a session close emits: the terminal event, then the stream ends.
        entry.pump = spawn_pump(
            futures::stream::iter([datamancer::MarketEvent::Control(Control {
                at: Timestamp(1),
                kind: ControlKind::SessionClosing,
            })]),
            sink,
            entry.closing.subscribe(),
            no_tear_down(),
        );

        let recorder = DrainRecorder::default();
        let drain_fut = drain(
            &recorder,
            || {},
            || {},
            vec![Box::new(entry) as Box<dyn DrainClient>],
            Duration::from_secs(5),
            Vec::<()>::new(),
            Some(Arc::new(StalledTapLog) as Arc<dyn TapLog>),
        );
        let (_cmd_tx, mut cmd_rx) = mpsc::channel::<ServerCommand>(1);
        let exit_deadline = tokio::time::Instant::now() + Duration::from_millis(300);
        assert!(
            !drain_servicing_late_requests(drain_fut, &mut cmd_rx, exit_deadline).await,
            "the drain is cut off at the exit deadline"
        );
        assert_eq!(
            recorder.entries().last().map(String::as_str),
            Some("tap-log-flush"),
            "the cut-off lands in the stalled tap-log flush"
        );
        // The cut-off drain lets go of the connection.
        gone.reached().await;
        assert!(
            closing_published.load(Ordering::SeqCst),
            "the closes had published SessionClosing before the cut-off"
        );
    }

    /// The non-owner denial **wiring** (not just the predicate).
    /// `credentials::tests::gate_requires_exact_uid_match` proves the decision
    /// function; this proves `serve_connection` actually *honors* it — a gated
    /// op from an unprivileged peer is rejected with `PERMISSION_DENIED` and,
    /// crucially, is never forwarded to the actor. A regression that dispatched
    /// before checking the gate would pass the predicate test but fail here.
    /// Cross-platform: the gate is transport-agnostic, so this runs on the Linux
    /// core job as well as the Windows native job (every daemon e2e connects as
    /// the daemon's own uid, so this is the only coverage of the deny arm).
    #[tokio::test]
    async fn serve_connection_denies_gated_ops_when_unprivileged() {
        // Every owner-only request, serialized via the `Request` enum so the
        // wire form can never drift out of sync with `Route::from`.
        let (labels, requests): (Vec<_>, Vec<_>) = owner_only_requests().into_iter().unzip();
        let (replies, reached_actor) = exchange(Peer::other(), &requests).await;

        for (label, v) in labels.iter().zip(&replies) {
            assert_eq!(
                v["ok"],
                serde_json::Value::Bool(false),
                "{label} must be denied for an unprivileged peer: {v}"
            );
            assert_eq!(
                v["code"],
                serde_json::json!(Code::PermissionDenied),
                "{label} must be denied with PERMISSION_DENIED: {v}"
            );
            if ["set-mode", "check-credentials", "provider-status"].contains(label) {
                assert!(
                    v["message"].as_str().is_some_and(|m| m.contains(*label)),
                    "the {label} denial names it: {v}"
                );
            }
        }
        // The wiring proof: no gated op was forwarded to the actor.
        assert!(
            !reached_actor,
            "an unprivileged gated op must never reach the actor command channel"
        );
    }

    /// Each owner-only request, labelled for assertion messages.
    fn owner_only_requests() -> [(&'static str, Request); 10] {
        let provider = || datamancer::providers::alpaca::PROVIDER_ID;
        [
            (
                "set-credentials",
                Request::SetCredentials {
                    provider: provider(),
                    credentials: datamancer_provider::ProviderCredentials::ApiKeyPair {
                        key_id: "TESTKEY".to_string(),
                        secret: datamancer_provider::Secret::new("test-secret".to_string()),
                    },
                },
            ),
            (
                "get-credentials",
                Request::GetCredentials {
                    provider: provider(),
                },
            ),
            (
                "clear-credentials",
                Request::ClearCredentials {
                    provider: provider(),
                },
            ),
            (
                "configure-provider",
                Request::ConfigureProvider {
                    provider: provider(),
                    settings: serde_json::json!({"account_type": "paper"}),
                },
            ),
            (
                "remove-provider",
                Request::RemoveProvider {
                    provider: provider(),
                },
            ),
            ("shutdown", Request::Shutdown),
            (
                "set-mode",
                Request::SetMode {
                    mode: datamancer_provider::Mode::Live,
                },
            ),
            (
                "check-credentials",
                Request::CheckCredentials {
                    brokerage: provider(),
                    mode: datamancer_provider::Mode::Paper,
                    credentials: None,
                },
            ),
            ("provider-status", Request::ProviderStatus),
            (
                "provision",
                Request::Provision {
                    mode: datamancer_provider::Mode::Paper,
                    brokerages: std::collections::BTreeMap::new(),
                },
            ),
        ]
    }

    /// Send each request on one connection and return its replies, in order,
    /// and whether anything reached the actor's command channel. A request the
    /// actor would answer gets no reply here, since no actor runs, so each
    /// read is bounded: a mis-route fails rather than hangs.
    async fn exchange(peer: Peer, requests: &[Request]) -> (Vec<serde_json::Value>, bool) {
        let mut conn = spawn_connection(peer);
        let mut replies = Vec::new();
        for request in requests {
            let mut line = serde_json::to_string(request).expect("serialize request");
            line.push('\n');
            conn.write
                .write_all(line.as_bytes())
                .await
                .expect("write request");
            let reply = tokio::time::timeout(Duration::from_secs(5), conn.replies.next_line())
                .await
                .unwrap_or_else(|_| panic!("no reply to {request:?}: did it reach the actor?"))
                .expect("read reply")
                .expect("reply line present");
            replies.push(serde_json::from_str(&reply).expect("parse reply"));
        }
        drop(conn.write);
        drop(conn.replies);
        conn.task.await.expect("serve_connection task joins");
        (replies, reached_actor(&mut conn.cmd_rx))
    }

    /// Run `server` as the actor of more than one connection: how to hand it
    /// commands.
    pub(crate) fn run_as_actor(mut server: Server) -> mpsc::Sender<ServerCommand> {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(4);
        let own = cmd_tx.clone();
        tokio::spawn(async move {
            while let Some(cmd) = cmd_rx.recv().await {
                let _ = server.handle(cmd, &own).await;
            }
        });
        cmd_tx
    }

    /// A connection to the actor `cmd_tx` leads to, over a transport that
    /// holds `room` bytes.
    fn connect(
        cmd_tx: &mpsc::Sender<ServerCommand>,
        room: usize,
        peer: Peer,
        plane: DataPlane,
    ) -> Served {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let backends = backends_in(dm, dir.path());
        let actor = (cmd_tx.clone(), mpsc::channel(1).1);
        spawn_connection_to(actor, tokio::io::duplex(room), dir, backends, peer, plane)
    }

    /// A remote peer's connection whose session's events go to `sink`.
    fn connect_remote(cmd_tx: &mpsc::Sender<ServerCommand>, sink: Arc<dyn EventSink>) -> Served {
        connect(cmd_tx, 8192, Peer::remote(), DataPlane::Socket(sink))
    }

    /// Send `line` on `conn` and read its reply.
    async fn answer_to(conn: &mut Served, line: &str) -> Reply {
        conn.send(line).await;
        next_reply(&mut conn.replies).await.expect("a reply")
    }

    /// Check that the live sessions are those of `names`, as an owner asking on
    /// a connection of its own is told.
    pub(crate) async fn assert_live_sessions(cmd_tx: &mpsc::Sender<ServerCommand>, names: &[&str]) {
        let mut owner = connect(cmd_tx, 8192, Peer::owner(), DataPlane::Service);
        let listed = answer_to(&mut owner, r#"{"op":"list-clients"}"#).await;
        assert_eq!(listed.clients().expect("the clients"), names);
    }

    /// A session whose events go to its connection is welcomed with the
    /// daemon's version and figures and no service name, and is listed.
    #[tokio::test(start_paused = true)]
    async fn a_socket_plane_session_is_welcomed_without_a_service() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let cmd_tx = run_as_actor(test_server(dm, dir.path()));
        let mut conn = connect_remote(&cmd_tx, Arc::new(ReadySink));

        let welcome = answer_to(&mut conn, r#"{"op":"hello","client":"a"}"#).await;

        assert!(welcome.is_ok(), "{welcome:?}");
        assert_eq!(welcome.version(), Some(env!("CARGO_PKG_VERSION")));
        assert_eq!(welcome.heartbeat_ms(), Some(1_000));
        assert_eq!(welcome.answer_within_ms(), Some(35_000));
        assert_eq!(welcome.service(), None);
        assert_live_sessions(&cmd_tx, &["a"]).await;
    }

    /// What a session subscribes to is published to its connection's sink,
    /// from the pair's first state on.
    #[cfg(feature = "scripted-provider")]
    #[tokio::test(start_paused = true)]
    async fn a_socket_plane_session_publishes_to_its_sink() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = scripted_datamancer_connecting_in(Duration::ZERO);
        let cmd_tx = run_as_actor(test_server(dm, dir.path()));
        let sink = Arc::new(RecordingSink::default());
        let mut conn = connect_remote(&cmd_tx, sink.clone());
        let welcome = answer_to(&mut conn, r#"{"op":"hello","client":"a"}"#).await;
        assert!(welcome.is_ok(), "{welcome:?}");

        let subscribed = answer_to(&mut conn, &format!("{{{SUBSCRIBE_AAPL},\"id\":1}}")).await;

        assert!(subscribed.is_ok(), "{subscribed:?}");
        let first = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(first) = sink.0.lock().expect("lock").first() {
                    return first.clone();
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        let first = first.await.expect("an event is published");
        let datamancer::MarketEvent::Control(datamancer::Control {
            kind:
                datamancer::ControlKind::Stream {
                    subscription,
                    state,
                },
            ..
        }) = first
        else {
            panic!("the pair's state comes first: {first:?}");
        };
        assert_eq!(subscription.instrument.symbol(), "AAPL");
        assert_eq!(state, datamancer::SubscriptionState::Pending);
    }

    /// A session whose events go to its connection holds a `max_clients` slot
    /// as any other does.
    #[tokio::test(start_paused = true)]
    async fn a_socket_plane_session_counts_against_max_clients() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        server.max_clients = 1;
        let cmd_tx = run_as_actor(server);
        let mut first = connect_remote(&cmd_tx, Arc::new(ReadySink));
        let mut second = connect_remote(&cmd_tx, Arc::new(ReadySink));

        let welcome = answer_to(&mut first, r#"{"op":"hello","client":"a"}"#).await;
        assert!(welcome.is_ok(), "{welcome:?}");
        let refusal = answer_to(&mut second, r#"{"op":"hello","client":"b"}"#).await;

        assert_eq!(
            refusal.code(),
            Some(Code::ServiceCapExceeded),
            "{refusal:?}"
        );
        assert_live_sessions(&cmd_tx, &["a"]).await;
    }

    /// A session whose events go to its connection is refused a live session's
    /// name, and its connection may ask again under another.
    #[tokio::test(start_paused = true)]
    async fn a_socket_plane_session_refuses_a_name_in_use() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        server.max_clients = 2;
        let cmd_tx = run_as_actor(server);
        let mut first = connect_remote(&cmd_tx, Arc::new(ReadySink));
        let mut second = connect_remote(&cmd_tx, Arc::new(ReadySink));

        let welcome = answer_to(&mut first, r#"{"op":"hello","client":"a"}"#).await;
        assert!(welcome.is_ok(), "{welcome:?}");
        let refusal = answer_to(&mut second, r#"{"op":"hello","client":"a"}"#).await;
        assert_eq!(refusal.code(), Some(Code::DuplicateClient), "{refusal:?}");
        let welcome = answer_to(&mut second, r#"{"op":"hello","client":"b"}"#).await;

        assert!(welcome.is_ok(), "{welcome:?}");
        assert_live_sessions(&cmd_tx, &["a", "b"]).await;
    }

    /// A `hello` whose events are to come on its connection ends the connection
    /// when it is answered `timed_out`, taken by the actor or not: a session
    /// the actor made too late would publish on it, and pass for the next one's.
    #[tokio::test(start_paused = true)]
    async fn a_socket_plane_hello_at_the_bound_ends_its_connection() {
        for taken in [true, false] {
            let dir = tempfile::tempdir().expect("tempdir");
            let dm = Datamancer::builder().build().expect("build");
            let backends = backends_in(dm, dir.path());
            let (cmd_tx, cmd_rx) = mpsc::channel(1);
            let actor = cmd_tx.clone();
            if !taken {
                actor
                    .try_send(ServerCommand::EndSession(SessionId(0)))
                    .expect("room");
            }
            let mut conn = spawn_connection_to(
                (cmd_tx, cmd_rx),
                tokio::io::duplex(8192),
                dir,
                backends,
                Peer::remote(),
                DataPlane::Socket(Arc::new(ReadySink)),
            );
            let asked = Instant::now();
            conn.send(r#"{"op":"hello","client":"a","id":9}"#).await;
            assert_timed_out_at_the_bound(&mut conn.replies, 9, asked).await;

            tokio::time::timeout(Duration::from_secs(1), conn.task)
                .await
                .unwrap_or_else(|_| panic!("taken {taken}: the connection goes on"))
                .expect("serve_connection task joins");
        }
    }

    /// Refuses the first `refusals` publishes, noting when each publish came.
    struct RefusesFirst {
        refusals: usize,
        at: std::sync::Mutex<Vec<Instant>>,
    }

    impl RefusesFirst {
        fn new(refusals: usize) -> Arc<Self> {
            Arc::new(Self {
                refusals,
                at: std::sync::Mutex::default(),
            })
        }
    }

    #[async_trait]
    impl EventSink for RefusesFirst {
        async fn publish(&self, ev: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            let mut at = self.at.lock().expect("lock");
            at.push(Instant::now());
            if at.len() <= self.refusals {
                datamancer::traits::PublishOutcome::Rejected(ev)
            } else {
                datamancer::traits::PublishOutcome::Delivered
            }
        }

        async fn flush(&self) -> datamancer::Result<()> {
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_pump_holding_a_refused_event_ends_when_its_client_closes() {
        let (closing, closed) = watch::channel(false);
        let events = futures::stream::iter([one_trade()]);
        let sink = RefusesFirst::new(usize::MAX);
        let pump = spawn_pump(events, sink, closed, no_tear_down());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!pump.is_finished(), "gave up on an open client");
        closing.send_replace(true);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(pump.is_finished(), "still publishing after the close");
    }

    /// The wait between two publishes of a refused event doubles from the
    /// first wait and stops growing at the longest.
    #[tokio::test(start_paused = true)]
    async fn a_refused_event_is_published_again_after_doubling_waits_up_to_a_cap() {
        let mut expected = vec![REPUBLISH_FIRST_WAIT];
        while expected.len() < 3 || expected[expected.len() - 2] < REPUBLISH_MAX_WAIT {
            let next = (*expected.last().expect("one wait") * 2).min(REPUBLISH_MAX_WAIT);
            expected.push(next);
        }
        let sink = RefusesFirst::new(expected.len());
        let (_closing, closed) = watch::channel(false);
        let events = futures::stream::iter([one_trade()]);
        let publishes = Arc::clone(&sink) as Arc<dyn EventSink>;
        spawn_pump(events, publishes, closed, no_tear_down())
            .await
            .expect("pump");
        let at = sink.at.lock().expect("lock");
        let waits: Vec<Duration> = at.windows(2).map(|w| w[1] - w[0]).collect();
        assert_eq!(waits, expected);
    }

    /// A session whose events go to its connection leaves a sink that closed or
    /// stalled to the connection's writer to warn of, since that writer ends on
    /// the same peer. Any other failure, and any of a session on a service, the
    /// pump warns of.
    #[tokio::test]
    async fn a_pump_leaves_its_connections_writer_to_tell_of_the_peer() {
        use datamancer::traits::SinkFailure;

        let unsupported = SinkFailure::Unsupported {
            detail: "new".to_owned(),
        };
        for (cause, on_connection, warns) in [
            (SinkFailure::Closed, true, 0),
            (SinkFailure::Stalled, true, 0),
            (unsupported, true, 1),
            (SinkFailure::Closed, false, 1),
            (SinkFailure::Stalled, false, 1),
        ] {
            let case = format!("{cause:?}, on the connection: {on_connection}");
            let (logged, _guard) = capture_logs();
            let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
            let (_closing, closed) = watch::channel(false);
            let tear_down = TearDown {
                session: SessionId(3),
                cmd_tx,
                on_connection,
            };
            let sink = Arc::new(FailingSink::new(cause));
            let events = futures::stream::iter([one_trade()]);
            spawn_pump(events, sink, closed, tear_down)
                .await
                .expect("pump");
            assert!(
                matches!(
                    cmd_rx.try_recv(),
                    Ok(ServerCommand::EndSession(SessionId(3)))
                ),
                "{case}: the session is not torn down"
            );
            let logged = logged();
            assert_eq!(logged.matches("WARN").count(), warns, "{case}: {logged}");
        }
    }

    /// Once its session is opened a connection keeps no hold on the session's
    /// sink, so the session's end drops it.
    #[tokio::test(start_paused = true)]
    async fn a_connection_keeps_no_hold_on_its_sessions_sink() {
        let sink: Arc<dyn EventSink> = Arc::new(ReadySink);
        let held = Arc::downgrade(&sink);
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let backends = backends_in(dm, dir.path());
        let mut conn = spawn_connection_to(
            mpsc::channel(4),
            tokio::io::duplex(8192),
            dir,
            backends,
            Peer::remote(),
            DataPlane::Socket(sink),
        );
        assert!(held.upgrade().is_some(), "dropped before its session");

        // Answered by a test actor that drops the sink it is handed.
        let _entry_holds = conn.say_hello().await;

        assert!(held.upgrade().is_none(), "the connection holds the sink");
    }

    /// A request with its keys as `line` gives them.
    fn request(line: &str) -> Request {
        serde_json::from_str(line).expect(line)
    }

    /// What a remote peer with a session may ask.
    fn requests_open_to_a_remote_peer() -> [Request; 9] {
        let pair = r#""provider":"alpaca","symbol":"AAPL","kind":"trade""#;
        [
            request(&format!(r#"{{"op":"subscribe",{pair}}}"#)),
            request(&format!(r#"{{"op":"unsubscribe",{pair}}}"#)),
            Request::Snapshot,
            Request::Instruments { provider: None },
            Request::Capabilities {
                instruments: Vec::new(),
            },
            Request::Health,
            Request::WatchHealth,
            Request::Ping,
            Request::Close,
        ]
    }

    /// What is refused a remote peer though no owner gate stands before it, and
    /// how.
    fn ungated_requests_refused_a_remote_peer() -> [(Request, Code); 5] {
        let pair = r#""provider":"alpaca","symbol":"AAPL","kind":"trade""#;
        [
            (Request::GetConfig, Code::PermissionDenied),
            (Request::ListClients, Code::PermissionDenied),
            (Request::ListQueries, Code::PermissionDenied),
            (
                request(&format!(r#"{{"op":"open-query",{pair},"from":1,"to":2}}"#)),
                Code::UnsupportedTransport,
            ),
            (
                Request::CancelQuery { query: 1 },
                Code::UnsupportedTransport,
            ),
        ]
    }

    /// The name of every op the protocol has, as decoding one it does not have
    /// lists them.
    fn every_op() -> std::collections::BTreeSet<String> {
        let refused = serde_json::from_str::<Request>(r#"{"op":"no-such-op"}"#)
            .expect_err("no such op")
            .to_string();
        let (_, ops) = refused.split_once("expected one of ").expect(&refused);
        ops.split('`')
            .skip(1)
            .step_by(2)
            .map(str::to_owned)
            .collect()
    }

    /// Every op but `hello` is either open to a remote peer or refused it: one
    /// new to the protocol is sorted here before it is served.
    #[test]
    fn every_op_is_open_to_a_remote_peer_or_refused_it() {
        let sorted = requests_open_to_a_remote_peer()
            .into_iter()
            .chain(ungated_requests_refused_a_remote_peer().map(|(request, _)| request))
            .chain(owner_only_requests().map(|(_, request)| request));
        let mut ops = every_op();
        assert!(ops.remove("hello"), "{ops:?}");
        for request in sorted {
            let line = serde_json::to_value(&request).expect("serialize request");
            let op = line["op"].as_str().expect("an op");
            assert!(ops.remove(op), "{op} is listed twice");
        }
        assert!(ops.is_empty(), "in no list: {ops:?}");
    }

    /// `request` as a line carrying `id`.
    fn line_with_id(request: Request, id: u64) -> String {
        let frame = RequestFrame::new(RequestId::new(id), request);
        serde_json::to_string(&frame).expect("serialize request")
    }

    /// Check that a remote peer's session refuses each request with its code,
    /// that none reaches the actor, and that the session goes on.
    async fn assert_refused_a_remote_peer(refused: impl IntoIterator<Item = (Request, Code)>) {
        let mut conn = spawn_connection(Peer::remote());
        let _entry_holds = conn.say_hello().await;
        for (id, (request, code)) in (1..).zip(refused) {
            let line = line_with_id(request, id);
            let refusal = answer_to(&mut conn, &line).await;
            assert_eq!(refusal.id(), Some(RequestId::new(id)), "{line}");
            assert_eq!(refusal.code(), Some(code), "{line}: {refusal:?}");
            let message = refusal.message().expect("a message");
            assert!(!message.contains("uid"), "{line}: {message}");
        }
        drop((conn.write, conn.replies));
        conn.task.await.expect("serve_connection task joins");
        assert_one_hangup(&mut conn.cmd_rx, Some(SessionId(7))).await;
    }

    /// An owner op is refused a remote peer, as it is any peer but the owner,
    /// in words that do not speak of a uid.
    #[tokio::test(start_paused = true)]
    async fn a_remote_peer_is_refused_every_owner_op() {
        let ops = owner_only_requests().map(|(_, request)| (request, Code::PermissionDenied));
        assert_refused_a_remote_peer(ops).await;
    }

    /// What the control socket answers any peer it admits is refused a remote
    /// one: the daemon's config, clients and queries, and queries of its own.
    #[tokio::test(start_paused = true)]
    async fn a_remote_peer_is_refused_what_the_socket_leaves_ungated() {
        assert_refused_a_remote_peer(ungated_requests_refused_a_remote_peer()).await;
    }

    /// A remote peer is answered nothing before its `hello`, neither what it
    /// may ask after it nor what it may not.
    #[tokio::test(start_paused = true)]
    async fn a_remote_peer_must_say_hello_first() {
        let requests: Vec<Request> = requests_open_to_a_remote_peer()
            .into_iter()
            .chain(ungated_requests_refused_a_remote_peer().map(|(request, _)| request))
            .chain(owner_only_requests().map(|(_, request)| request))
            .collect();
        let (replies, reached_actor) = exchange(Peer::remote(), &requests).await;
        for (reply, request) in replies.iter().zip(&requests) {
            assert_eq!(reply["code"], "bad_request", "{request:?}: {reply}");
            let message = reply["message"].as_str().expect("a message");
            assert!(message.contains("hello"), "{request:?}: {reply}");
        }
        assert!(!reached_actor, "a refused op reached the actor");
    }

    /// A remote connection that has no session ten seconds after it was made is
    /// ended, and a `hello` refused meanwhile puts that off no further.
    #[tokio::test(start_paused = true)]
    async fn a_remote_connection_without_a_session_is_ended_at_its_limit() {
        let limit = Duration::from_secs(10);
        for refused in [false, true] {
            let mut conn = spawn_connection(Peer::remote());
            let made = Instant::now();
            if refused {
                tokio::time::sleep(limit / 2).await;
                conn.send(r#"{"op":"hello","client":"taken"}"#).await;
                let (_, _, reply) = next_hello(&mut conn.cmd_rx).await;
                let refusal = refuse(Code::DuplicateClient, "taken");
                reply.send(Err(Box::new(refusal))).expect("it waits");
                let refusal = next_reply(&mut conn.replies).await.expect("a reply");
                assert_eq!(refusal.code(), Some(Code::DuplicateClient));
            }

            let more = next_reply_within(&mut conn.replies, limit * 2).await;

            assert!(more.is_none(), "refused {refused}: {more:?}");
            let took = made.elapsed();
            let late = limit + Duration::from_millis(10);
            assert!(
                (limit..late).contains(&took),
                "refused {refused}: ended after {took:?}"
            );
            conn.task.await.expect("serve_connection task joins");
        }
    }

    /// The limit on a connection without a session ends neither a remote one
    /// whose `hello` is accepted, be it only after the limit, nor one on the
    /// daemon's host.
    #[tokio::test(start_paused = true)]
    async fn a_session_and_a_connection_on_the_host_outlast_the_hello_limit() {
        let second = Duration::from_secs(1);
        let mut remote = spawn_connection(Peer::remote());
        let mut local = spawn_connection(Peer::owner());
        tokio::time::sleep(second * 9).await;
        remote.send(r#"{"op":"hello","client":"slow"}"#).await;
        let (_, _hold, reply) = next_hello(&mut remote.cmd_rx).await;
        tokio::time::sleep(second * 3).await;
        let welcome = Reply::welcome("0.0.0", None);
        reply.send(Ok((SessionId(7), welcome))).expect("it waits");
        assert!(next_reply(&mut remote.replies).await.is_some());

        assert_only_beats_for(&mut remote.replies, second * 20).await;
        assert_only_beats_for(&mut local.replies, second * 20).await;
    }

    /// A remote peer's `hello` under a name that is empty, too long or holds a
    /// control character is refused and does not reach the actor; the
    /// connection may say `hello` again. A peer on the daemon's host is not held
    /// to that.
    #[tokio::test(start_paused = true)]
    async fn a_remote_hello_under_an_unfit_name_is_refused() {
        let hello = |client: &str| {
            serde_json::json!({"op": "hello", "client": client, "id": 1}).to_string()
        };
        let longest = "x".repeat(MAX_REMOTE_CLIENT_NAME);
        let too_long = format!("{longest}x");
        let unfit = ["", &too_long, "a\nb", "a\u{7}", "\u{9b}31m"];

        let mut conn = spawn_connection(Peer::remote());
        for name in unfit {
            let refusal = answer_to(&mut conn, &hello(name)).await;
            assert_eq!(refusal.code(), Some(Code::BadRequest), "{name:?}");
            assert_eq!(refusal.id(), Some(RequestId::new(1)), "{name:?}");
        }
        assert!(conn.cmd_rx.try_recv().is_err(), "one reached the actor");
        conn.send(&hello(&longest)).await;
        assert_eq!(next_hello(&mut conn.cmd_rx).await.0, longest);

        for name in unfit {
            let mut conn = spawn_connection(Peer::owner());
            conn.send(&hello(name)).await;
            assert_eq!(next_hello(&mut conn.cmd_rx).await.0, name);
        }
    }

    /// A client's name does not break the log line that tells it, whatever it
    /// holds.
    #[tokio::test(start_paused = true)]
    async fn a_clients_name_cannot_make_a_log_line() {
        let (logged, _capturing) = capture_logs();
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let cmd_tx = run_as_actor(test_server(dm, dir.path()));
        let sink = DataPlane::Socket(Arc::new(ReadySink));
        let mut conn = connect(&cmd_tx, 8192, Peer::owner(), sink);
        let hello = r#"{"op":"hello","client":"a\nforged"}"#;
        assert!(answer_to(&mut conn, hello).await.is_ok());
        assert!(
            answer_to(&mut conn, r#"{"op":"close","id":1}"#)
                .await
                .is_ok()
        );

        let logged = logged();
        assert!(logged.contains("forged"), "the name is not told: {logged}");
        let forged = logged.lines().any(|line| line.starts_with("forged"));
        assert!(!forged, "{logged}");
    }

    /// A remote peer's session is served what the session contract needs.
    #[tokio::test(start_paused = true)]
    async fn a_remote_peer_with_a_session_is_served_what_it_may_ask() {
        let mut conn = spawn_connection(Peer::remote());
        let _entry_holds = conn.say_hello().await;
        for (id, request) in (1..).zip(requests_open_to_a_remote_peer()) {
            let looked_up = matches!(
                request,
                Request::Instruments { .. } | Request::Capabilities { .. }
            );
            let line = line_with_id(request, id);
            conn.send(&line).await;
            if !looked_up {
                let (_, reply) = next_request(&mut conn.cmd_rx).await;
                reply
                    .send(Reply::ok().into())
                    .expect("the connection waits");
            }
            let answer = next_reply(&mut conn.replies).await.expect("a reply");
            assert_eq!(answer.id(), Some(RequestId::new(id)), "{line}");
            assert!(answer.is_ok(), "{line}: {answer:?}");
        }
    }

    /// Read a control line as the connection loop does: decode, then refuse
    /// an unknown top-level key.
    fn read_request(line: &str) -> std::result::Result<RequestFrame, String> {
        let frame: RequestFrame = serde_json::from_str(line).map_err(|e| e.to_string())?;
        reject_unknown_keys(line, &frame)?;
        Ok(frame)
    }

    /// A null id is refused whether or not the op flattens a spec, rather
    /// than read as no id.
    #[test]
    fn a_null_id_is_refused_for_every_op() {
        for line in [
            r#"{"op":"ping","id":null}"#,
            r#"{"op":"subscribe","id":null,"provider":"alpaca","symbol":"AAPL","kind":"trade"}"#,
        ] {
            let (id, route) = read_route(line);
            assert_eq!(id, None, "{line}");
            let refused = route.expect_err(line);
            assert!(
                refused.contains("`id` must be an unsigned integer"),
                "{line}: {refused}"
            );
        }
    }

    /// An unknown key beside an id is refused.
    #[test]
    fn an_unknown_key_beside_an_id_is_refused() {
        assert!(read_request(r#"{"op":"ping","id":3}"#).is_ok());
        let err = read_request(r#"{"op":"ping","id":3,"bogus":1}"#).expect_err("refused");
        assert!(err.contains("unknown field `bogus`"), "{err}");
    }

    /// The owner's credential and config ops pass the gate, each reaches its
    /// own handler (seen in a reply only that handler gives), and none goes
    /// to the actor.
    #[tokio::test]
    #[allow(
        clippy::too_many_lines,
        reason = "one exchange, with an assertion for each owner op"
    )]
    async fn serve_connection_answers_owner_ops_for_the_owner() {
        let [
            set,
            get,
            clear,
            configure,
            remove,
            _shutdown,
            set_mode,
            check,
            status,
            provision,
        ] = owner_only_requests().map(|(_, request)| request);
        let (replies, reached_actor) = exchange(
            Peer::owner(),
            &[
                set,
                get.clone(),
                clear,
                get,
                configure,
                Request::GetConfig,
                remove,
                Request::GetConfig,
                set_mode,
                check,
                status,
                provision,
            ],
        )
        .await;
        let [
            set,
            got,
            cleared,
            gone,
            configured,
            enabled,
            removed,
            disabled,
            switched,
            checked,
            statused,
            provisioned,
        ] = &replies[..]
        else {
            panic!("twelve replies expected: {replies:?}");
        };
        assert_eq!(
            provisioned["code"],
            serde_json::json!("not_hosted"),
            "provision is answered by its handler: {provisioned}"
        );
        assert_eq!(
            statused["brokerages"][0]["brokerage"],
            serde_json::json!("alpaca"),
            "provider-status is answered by its handler: {statused}"
        );
        assert_eq!(
            *checked,
            serde_json::json!({"ok": true, "check": {"outcome": "nothing_held", "code": "nothing_held"}}),
            "check-credentials is answered by its handler: {checked}"
        );
        assert_eq!(
            switched["switch"],
            serde_json::json!({"state": "standalone", "mode": "live", "from": "chosen"}),
            "set-mode is applied by the config hub: {switched}"
        );
        assert_eq!(set["ok"], serde_json::Value::Bool(true), "set: {set}");
        assert_eq!(
            got["credentials"]["key_id"],
            serde_json::json!("TESTKEY"),
            "get returns what set stored: {got}"
        );
        assert_eq!(
            cleared["ok"],
            serde_json::Value::Bool(true),
            "clear: {cleared}"
        );
        assert_eq!(
            *gone,
            serde_json::json!({"ok": true}),
            "get after clear finds nothing: {gone}"
        );
        assert_eq!(
            configured["applied"],
            serde_json::json!("live"),
            "configure-provider is applied by the config hub: {configured}"
        );
        assert_eq!(
            removed["applied"],
            serde_json::json!("live"),
            "remove-provider is applied by the config hub: {removed}"
        );
        // Both config ops reply alike, so their handlers are told apart by
        // what each leaves in the config.
        assert!(
            enabled["config"]["provider"]["alpaca"].is_object(),
            "configure-provider enables the provider: {enabled}"
        );
        assert!(
            disabled["config"]["provider"]["alpaca"].is_null(),
            "remove-provider disables the provider: {disabled}"
        );
        assert!(!reached_actor, "an owner op is answered on the connection");
    }

    /// `get-config` is ungated: a peer other than the owner gets the config.
    #[tokio::test]
    async fn serve_connection_answers_get_config_for_any_peer() {
        let (replies, reached_actor) = exchange(Peer::other(), &[Request::GetConfig]).await;
        assert_eq!(
            replies[0]["ok"],
            serde_json::Value::Bool(true),
            "{}",
            replies[0]
        );
        assert!(!reached_actor, "get-config is answered on the connection");
    }

    #[test]
    fn reject_unknown_keys_accepts_omitted_settings_on_configure_provider() {
        let line = r#"{"op":"configure-provider","provider":"alpaca"}"#;
        let frame: RequestFrame = serde_json::from_str(line).expect("parse");
        assert!(
            reject_unknown_keys(line, &frame).is_ok(),
            "omitted `settings` must round-trip to the canonical `\"settings\":null` form"
        );
    }

    /// A key given twice in `configure-provider`'s settings is refused, as
    /// the web save refuses it, rather than taking its last value.
    #[test]
    fn a_key_given_twice_in_provider_settings_is_refused() {
        let line = r#"{"op":"configure-provider","provider":"alpaca","settings":{"account_type":"paper","account_type":"live"}}"#;
        let refused = read_request(line).expect_err("refused");
        assert!(refused.contains("account_type"), "{refused}");
    }

    #[test]
    fn reject_unknown_keys_accepts_a_live_backfill_frame() {
        let line = r#"{"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"trade","scope":"live_backfill","backfill_from":7}"#;
        let frame: RequestFrame = serde_json::from_str(line).expect("parse");
        assert!(reject_unknown_keys(line, &frame).is_ok());
    }

    #[test]
    fn reject_unknown_keys_reads_a_null_backfill_from_as_absent() {
        let line = r#"{"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"trade","scope":"live","backfill_from":null}"#;
        let frame: RequestFrame = serde_json::from_str(line).expect("parse");
        assert!(
            reject_unknown_keys(line, &frame).is_ok(),
            "`backfill_from: null` is the absent form, not an unknown field"
        );
        let bogus = r#"{"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"trade","backfill_from":null,"bogus":1}"#;
        assert!(read_request(bogus).is_err());
    }

    #[test]
    fn reject_unknown_keys_refuses_a_null_valued_key_the_request_does_not_declare() {
        for line in [
            r#"{"op":"ping","bogus":null}"#,
            r#"{"op":"ping","backfill_from":null}"#,
            r#"{"op":"configure-provider","provider":"alpaca","acount_type":null}"#,
            r#"{"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"trade","backfil_from":null}"#,
        ] {
            assert!(read_request(line).is_err(), "{line}");
        }
    }

    #[test]
    fn reject_unknown_keys_accepts_seed_under_live_in_every_spelling() {
        for seed in ["true", "false", "null"] {
            let line = format!(
                r#"{{"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"trade","scope":"live","seed":{seed}}}"#
            );
            let frame: RequestFrame = serde_json::from_str(&line).expect("parse");
            assert!(reject_unknown_keys(&line, &frame).is_ok(), "{line}");
        }
    }

    #[test]
    fn reject_unknown_keys_refuses_a_seed_off_a_subscribe() {
        let line = r#"{"op":"ping","seed":true}"#;
        let frame: RequestFrame = serde_json::from_str(line).expect("parse");
        assert!(reject_unknown_keys(line, &frame).is_err());
    }

    /// A `check-credentials` line whose credentials do not decode is
    /// refused as `bad_request` naming what was wrong, never quoting the
    /// value.
    #[tokio::test]
    async fn a_malformed_credential_is_refused_without_its_value() {
        let mut conn = spawn_connection(Peer::owner());
        for (line, names) in [
            (
                r#"{"op":"check-credentials","brokerage":"alpaca","mode":"live","credentials":{"type":"api_key_pair","key_id":"AK1","secret":12345}}"#,
                "secret",
            ),
            (
                r#"{"op":"check-credentials","brokerage":"alpaca","mode":"live","credentials":{"type":"bogus12345","key_id":"AK1","secret":"s"}}"#,
                "type",
            ),
        ] {
            conn.send(line).await;
            let reply = conn
                .replies
                .next_line()
                .await
                .expect("read")
                .expect("a reply");
            let reply: serde_json::Value = serde_json::from_str(&reply).expect("json");
            assert_eq!(
                reply["code"],
                serde_json::json!(Code::BadRequest),
                "{reply}"
            );
            let message = reply["message"].as_str().expect("a message");
            assert!(message.contains(names), "{message}");
            assert!(!message.contains("12345"), "{message}");
        }
    }

    #[test]
    fn check_credentials_takes_omitted_or_null_credentials_but_no_unknown_key() {
        for line in [
            r#"{"op":"check-credentials","brokerage":"alpaca","mode":"live"}"#,
            r#"{"op":"check-credentials","brokerage":"alpaca","mode":"live","credentials":null}"#,
            r#"{"op":"provider-status"}"#,
        ] {
            assert!(read_request(line).is_ok(), "{line}");
        }
        for line in [
            r#"{"op":"check-credentials","brokerage":"alpaca","mode":"live","bogus":1}"#,
            r#"{"op":"provider-status","brokerage":"alpaca"}"#,
        ] {
            assert!(read_request(line).is_err(), "{line}");
        }
    }

    #[test]
    fn reject_unknown_keys_still_rejects_bogus_top_level_key_on_configure_provider() {
        let line = r#"{"op":"configure-provider","provider":"alpaca","bogus":1}"#;
        let frame: RequestFrame = serde_json::from_str(line).expect("parse");
        assert!(reject_unknown_keys(line, &frame).is_err());
    }

    #[test]
    fn cancel_query_and_list_queries_survive_unknown_key_rejection() {
        for line in [
            r#"{"op":"cancel-query","query":3}"#,
            r#"{"op":"list-queries"}"#,
        ] {
            let frame: RequestFrame = serde_json::from_str(line).expect("parse");
            assert!(reject_unknown_keys(line, &frame).is_ok(), "{line}");
        }
        let bogus = r#"{"op":"cancel-query","query":3,"client":"x"}"#;
        let frame: RequestFrame = serde_json::from_str(bogus).expect("parse");
        assert!(reject_unknown_keys(bogus, &frame).is_err());
    }

    /// The version gate of the client's `Ensure` (`datamancer-client`'s
    /// `app::check_version`) requires the daemon's `ping` version
    /// (`env!("CARGO_PKG_VERSION")`, stamped above in `ActorRequest::Ping`) to be
    /// major.minor-compatible with the client's own `CARGO_PKG_VERSION` —
    /// but `datamancerd` and `datamancer-client` version independently in
    /// this workspace. Nothing else enforces they stay in lockstep, so pin
    /// it here: this test fails the moment one crate is bumped without the
    /// other, which is the signal to bump both together.
    #[test]
    fn daemon_and_client_versions_stay_in_lockstep() {
        assert_eq!(
            env!("CARGO_PKG_VERSION"),
            datamancer_client::VERSION,
            "datamancerd and datamancer-client must be version-bumped together — \
             the ping version gate of the client's Ensure compares them"
        );
    }

    #[test]
    fn open_query_frame_round_trips_through_unknown_key_rejection() {
        let line = r#"{"op":"open-query","provider":"alpaca","symbol":"AAPL","kind":"bar1d","from":1,"to":2}"#;
        let frame: RequestFrame = serde_json::from_str(line).expect("parse");
        assert!(reject_unknown_keys(line, &frame).is_ok());
    }

    #[test]
    fn open_query_rejects_an_unknown_top_level_key() {
        let line = r#"{"op":"open-query","provider":"alpaca","symbol":"AAPL","kind":"bar1d","from":1,"to":2,"persistence":"cached"}"#;
        assert!(
            read_request(line).is_err(),
            "queries carry no persistence selector; it must be rejected, not ignored"
        );
    }

    #[test]
    fn a_query_spec_parses_to_its_instrument_and_kind() {
        let spec: QuerySpec = serde_json::from_str(
            r#"{"provider":"alpaca","symbol":"BTC/USD","kind":"bar1d","from":1,"to":2}"#,
        )
        .expect("parse");
        let instrument = &spec.instrument;
        assert_eq!(
            spec.kind,
            datamancer::EventKind::Bar(datamancer::BarInterval::OneDay)
        );
        assert_eq!(instrument.symbol(), "BTC/USD");
        assert_eq!(instrument.provider().as_str(), "alpaca");
    }

    // `validate_query_open` is unix/macOS only (see its definition); Windows
    // has no `open_query` arm that calls it.
    #[cfg(not(windows))]
    #[test]
    fn validate_query_open_rejects_an_inverted_range() {
        let reply = validate_query_open(Timestamp(2), Timestamp(1), 0, 2)
            .expect("inverted range must be rejected");
        assert!(!reply.is_ok());
        assert_eq!(reply.code(), Some(Code::BadRequest));
    }

    #[cfg(not(windows))]
    #[test]
    fn validate_query_open_rejects_at_the_cap() {
        let reply =
            validate_query_open(Timestamp(1), Timestamp(2), 2, 2).expect("at-cap must be rejected");
        assert!(!reply.is_ok());
        assert_eq!(reply.code(), Some(Code::ServiceCapExceeded));
    }

    /// A snapshot that joins an open read gets that read's answer, and the
    /// first snapshot after the answer starts a fresh read.
    #[tokio::test]
    async fn snapshot_waiters_share_one_read_and_the_next_starts_another() {
        let waiters = SnapshotWaiters::default();
        let (first_tx, first_rx) = oneshot::channel();
        let (second_tx, second_rx) = oneshot::channel();

        let read = waiters
            .join(first_tx)
            .expect("no read in flight: this one reads");
        assert!(
            waiters.join(second_tx).is_none(),
            "joined the read in flight"
        );
        read.answer(&Reply::ok());

        assert!(settled(first_rx).await.is_ok());
        assert!(settled(second_rx).await.is_ok());
        let (third_tx, _third_rx) = oneshot::channel();
        assert!(
            waiters.join(third_tx).is_some(),
            "a snapshot after the answer starts a fresh read"
        );
    }

    /// A read that ends without an answer, as a panicking task does, still
    /// answers its waiters and frees the next snapshot to read.
    #[tokio::test]
    async fn a_snapshot_read_dropped_unanswered_answers_internal() {
        let waiters = SnapshotWaiters::default();
        let (first_tx, first_rx) = oneshot::channel();

        let read = waiters.join(first_tx).expect("no read in flight");
        drop(read);

        let reply = settled(first_rx).await;
        assert_eq!(reply.code(), Some(Code::Internal));
        let (next_tx, _next_rx) = oneshot::channel();
        assert!(waiters.join(next_tx).is_some(), "the wait ended");
    }

    /// A refusal at the client cap says how many slots closed clients still
    /// hold, since `list-clients` no longer names them.
    #[cfg(not(windows))]
    #[test]
    fn the_client_cap_refusal_counts_the_clients_still_closing() {
        assert!(client_cap_refusal(2, 1, 0).is_none());

        let full = client_cap_refusal(2, 2, 0).expect("at the cap");
        assert_eq!(full.code(), Some(Code::ServiceCapExceeded));
        assert_eq!(full.message(), Some("service cap 2 exceeded"));

        let closing = client_cap_refusal(2, 1, 1).expect("at the cap");
        assert_eq!(closing.code(), Some(Code::ServiceCapExceeded));
        assert_eq!(
            closing.message(),
            Some(
                "service cap 2 exceeded: 1 closed client still holds its slot until its close ends"
            )
        );
    }

    #[cfg(not(windows))]
    #[test]
    fn validate_query_open_allows_a_valid_range_under_cap() {
        assert!(validate_query_open(Timestamp(1), Timestamp(2), 1, 2).is_none());
    }

    /// An `op` is one of the ops' names; a number is none of them, the
    /// position of one among them included.
    #[test]
    fn a_request_whose_op_is_a_number_is_refused() {
        let mut taken = Vec::new();
        for n in 0..25 {
            for rest in [
                "",
                ",\"client\":\"x\"",
                ",\"query\":1",
                ",\"mode\":\"live\"",
            ] {
                let line = format!("{{\"id\":1,\"op\":{n}{rest}}}");
                if let (_, Ok(route)) = read_route(&line) {
                    taken.push(format!("{line} -> {route:?}"));
                }
            }
        }
        assert!(taken.is_empty(), "taken as requests:\n{}", taken.join("\n"));
    }

    /// A served connection answers such a request `bad_request`, and nothing
    /// reaches the actor.
    #[tokio::test]
    async fn a_request_whose_op_is_a_number_is_not_carried_out() {
        let mut conn = spawn_connection(Peer::owner());
        let _hold = conn.say_hello().await;
        // The position of `close` among the ops.
        conn.send(r#"{"id":1,"op":1}"#).await;
        tokio::select! {
            cmd = conn.cmd_rx.recv() => {
                let Some(ServerCommand::Request { request, .. }) = cmd else { panic!("no request") };
                panic!("carried out as {request:?}");
            }
            reply = next_reply(&mut conn.replies) => {
                let reply = reply.expect("a reply");
                assert_eq!(reply.code(), Some(Code::BadRequest));
                assert_eq!(reply.id(), Some(RequestId::new(1)));
            }
        }
    }
}
