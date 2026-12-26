//! The daemon supervisor: process lifecycle, the per-client registry, the
//! control listener, the diagnostics ticker, and graceful shutdown.
//!
//! A single async **actor task** (`run`) owns the client registry and (on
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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
// The iceoryx2 node + its sink/publishers are the unix/macOS data-plane
// transport. On Windows the data plane is WS-loopback (iceoryx2 shm cannot
// create a node at runtime — native-Windows spec §2.5), so the whole iceoryx2
// node stack is `#[cfg(not(windows))]` and the daemon boots WS-only there.
#[cfg(not(windows))]
use datamancer::transport::{
    BootScopedPrefix, DataServiceName, Iceoryx2DataSink, Iceoryx2DiagnosticsPublisher,
    Iceoryx2HealthPublisher, ServicePrefix,
};
use datamancer::{
    ClientSession, Datamancer, HealthView, Instrument, ProviderId, Scope, Session, TapLog,
    traits::EventSink,
};
// Named only by the unix `open-client` arm.
#[cfg(not(windows))]
use datamancer::LiveScope;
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
// `QuerySpec` names both `open_query` arms (unix and the Windows stub both take
// one), so it's imported unconditionally. `QueryId` is a plain `u64` alias
// (not itself cfg-gated) and now also names the platform-agnostic EOF
// teardown state (`opened_queries` in `serve_connection`,
// `ServerCommand::Hangup`), so it too is imported unconditionally.
use datamancer_client::spec::{QueryId, QuerySpec, UnsubscribeSpec};
// `PublishOutcome` and the `StreamExt` combinators drive the iceoryx2 per-client
// pump (`spawn_pump`), which is unix-only (WS has its own pump in `ws/conn.rs`).
#[cfg(not(windows))]
use datamancer::traits::PublishOutcome;
#[cfg(not(windows))]
use futures::{FutureExt as _, StreamExt as _};
#[cfg(not(windows))]
use iceoryx2::prelude::{NodeBuilder, ipc_threadsafe};
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt as _, AsyncReadExt as _, AsyncWriteExt as _, BufReader,
};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinHandle;

use crate::config::Config;
use crate::control::{
    Code, Refusal, Reply, Request, SubscriptionSpec, Verdict, refuse, reply_from_library_error,
    subscribe_refused, unsubscribe_refusal,
};
use crate::credentials::{CredentialHub, Peer};
use crate::error::{DaemonError, Result};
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
/// ritual happens, shared by the UDS `Request::Health` reply, the
/// diagnostics-plane health publisher, and (when `web-ui` is enabled) the
/// `/api/health` HTTP handler. Byte-identical behavior everywhere: same
/// [`HealthView::DEFAULT_QUIET_AFTER_NS`], same `CARGO_PKG_VERSION` (all call
/// sites live in this crate, so the version constant is identical).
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
fn wire_switch(state: crate::mode_file::ModeState) -> datamancer_core::Switch {
    use crate::mode_file::ModeState;
    use datamancer_core::{ModeFrom, Switch};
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
    switch: tokio::sync::watch::Receiver<crate::mode_file::ModeState>,
}

impl Stamp {
    pub(crate) fn new(
        credential_backend: &'static str,
        switch: tokio::sync::watch::Receiver<crate::mode_file::ModeState>,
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
        let (_gone, switch) = tokio::sync::watch::channel(crate::mode_file::ModeState::Default);
        Self::new(credential_backend, switch)
    }
}

/// One connected client: its multiplexing session, its per-client data-plane
/// sink, the pump task feeding the sink, and its service name. Dropping the
/// entry aborts the pump.
struct ClientEntry {
    name: String,
    session: Option<ClientSession>,
    sink: Arc<dyn EventSink>,
    pump: JoinHandle<()>,
    service: String,
    /// Set once the client is torn down; each [`InFlight`] command watches
    /// it, and so does a pump still waiting for its consumer.
    closing: watch::Sender<bool>,
    /// The commands still waiting for their answer: each [`InFlight`]
    /// command holds one count.
    commands: CommandCount,
    /// Whether `open-client` has answered `ok`. Until then the client takes
    /// no other command.
    opened: Arc<AtomicBool>,
    /// Whether the shutdown drain took this client back from a teardown,
    /// which may have been waiting for a consumer that stopped reading.
    reclaimed: bool,
    /// How the connection that opened this client learns that it is gone.
    /// Dropped unsent, the daemon ended the client itself and the
    /// connection closes: the shutdown drain takes it and drops it after
    /// the entry. Sent, the connection stays as it is: a `close-client` or the
    /// connection's own EOF ended the client. A failed pump's teardown, which
    /// the daemon ends itself but tells the consumer on the data plane only
    /// (`Polled::Closed { .. }`), keeps it unsent in [`Server::finished`], so
    /// the connection and its queries stay and the client's later requests
    /// hear `session_closed`.
    ended: Option<oneshot::Sender<()>>,
}

impl ClientEntry {
    /// How many commands of this client are still waiting for their answer.
    fn commands_in_flight(&self) -> usize {
        self.commands.get()
    }

    /// The session, for a command other than the client's own open: the
    /// refusal if the client is still opening or already closing.
    fn open_session(&self) -> Refused<&ClientSession> {
        if !self.opened.load(Ordering::Acquire) {
            // The open ends by itself, and the same command is then taken
            // or answered for good.
            return Err(Box::new(Reply::refused(Refusal::new(
                Code::UnknownClient,
                Verdict::Later,
                format!("client {:?} is still opening", self.name),
            ))));
        }
        self.session
            .as_ref()
            .ok_or_else(|| Box::new(session_closing()))
    }

    /// Queue an `open-client`'s initial `subscriptions` on its new `session`,
    /// in order. A refusal drops the answers of the ones already queued, which
    /// undoes them: the session skips those it has not started and cancels the
    /// opens of the rest. A new session's empty queue holds
    /// [`MAX_INITIAL_SUBSCRIPTIONS`], so it is not expected to be full here;
    /// if it is, the list is refused as one over that limit is.
    #[cfg(not(windows))]
    fn queue_initial(
        &self,
        session: &ClientSession,
        subscriptions: &[SubscriptionSpec],
    ) -> Refused<Vec<InFlight<datamancer::Subscribed>>> {
        subscriptions
            .iter()
            .map(|spec| self.queue_subscribe(session, spec))
            .collect::<Refused<Vec<_>>>()
            .map_err(|refusal| {
                if refusal.code() == Some(Code::SessionBusy) {
                    Box::new(refuse(
                        Code::BadRequest,
                        format!(
                            "open-client has {} initial subscriptions, more than a session \
                             queues; open with fewer and subscribe the rest",
                            subscriptions.len()
                        ),
                    ))
                } else {
                    refusal
                }
            })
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
/// answer, and gives it up once the client is torn down.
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
struct Counted(Arc<AtomicUsize>);

impl Drop for Counted {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<T> InFlight<T> {
    /// The command's answer, or `None` if the client was torn down first.
    async fn answer(mut self) -> Option<datamancer::Result<T>> {
        tokio::select! {
            biased;
            _ = self.closed.wait_for(|closed| *closed) => None,
            answer = self.answer => Some(answer),
        }
    }
}

impl Drop for ClientEntry {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

#[async_trait]
impl DrainClient for ClientEntry {
    fn name(&self) -> &str {
        &self.name
    }

    async fn flush_sink(&self) {
        if let Err(e) = self.sink.flush().await {
            tracing::warn!(client = %self.name, error = %e, "sink flush failed during drain");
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
        let ended = self.ended.take()?;
        Some(Box::new(ended))
    }
}

/// A torn-down client whose flush and close run on a task of their own. It
/// counts toward `max_clients` until that task ends.
struct ClosingClient {
    task: JoinHandle<()>,
    /// The entry, until the task has finished with it and dropped it.
    entry: Arc<tokio::sync::Mutex<Option<ClientEntry>>>,
}

impl ClosingClient {
    /// Flush and close `entry` on a task of its own, then drop it.
    fn start(entry: ClientEntry) -> Self {
        let entry = Arc::new(tokio::sync::Mutex::new(Some(entry)));
        let held = Arc::clone(&entry);
        let task = tokio::spawn(async move {
            let mut held = held.lock().await;
            if let Some(entry) = held.as_mut() {
                entry.flush_sink().await;
                entry.close().await;
            }
            *held = None;
        });
        Self { task, entry }
    }

    /// Stop the teardown where it is and take the entry back, so the
    /// shutdown drain flushes its sink and drops its service in the drain's
    /// own order. `None` if the teardown had already finished.
    async fn reclaim(self) -> Option<ClientEntry> {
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
    #[allow(dead_code)] // held to keep the service alive for the pump's lifetime
    sink: Arc<dyn EventSink>,
    pump: JoinHandle<()>,
    service: String,
}

#[cfg(not(windows))]
impl Drop for QueryEntry {
    fn drop(&mut self) {
        self.pump.abort();
    }
}

/// How long a query waits for its client to attach before it is reaped.
#[cfg(not(windows))]
const QUERY_ATTACH_GRACE: Duration = Duration::from_secs(5);

/// How a query's pump ended.
#[cfg(not(windows))]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueryOutcome {
    /// The whole range was published, then a `SessionClosing`.
    Completed,
    /// The query yielded an error. What came before it was published, and no
    /// `SessionClosing`.
    FetchFailed,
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
}

/// One opening of a client: its name and the data service it was opened
/// with. A name can be opened again once its teardown has started, so the
/// pair, not the name, says which client is meant.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ClientKey {
    name: String,
    service: String,
}

/// What a client's pump needs to have its client torn down.
#[cfg(not(windows))]
struct TearDown {
    key: ClientKey,
    cmd_tx: mpsc::Sender<ServerCommand>,
}

#[cfg(not(windows))]
impl TearDown {
    fn new(client: &str, service: &str, cmd_tx: &mpsc::Sender<ServerCommand>) -> Self {
        Self {
            key: ClientKey {
                name: client.to_string(),
                service: service.to_string(),
            },
            cmd_tx: cmd_tx.clone(),
        }
    }
}

/// A command handed to the server actor by a control connection.
enum ServerCommand {
    /// A request the actor answers, plus the channel to reply on.
    Request {
        request: ActorRequest,
        reply: oneshot::Sender<Reply>,
        /// With an `open-client`: what the entry of the client it opens
        /// holds as [`ClientEntry::ended`]. Dropped at once if none is opened.
        ended: Option<oneshot::Sender<()>>,
    },
    /// A same-uid shutdown asked on a control connection, with what `run`
    /// waits on to learn its reply is out (see
    /// [`ExitDeadlines::after_shutdown_reply`]).
    Shutdown {
        reply: oneshot::Sender<Reply>,
        written: AwaitReplyWritten,
    },
    /// Tear down the client this key names, if that opening of it is still
    /// the one open: one of its initial subscriptions was refused.
    #[cfg(not(windows))]
    Disconnect(ClientKey),
    /// The pump of the client this key names failed to publish: tear the
    /// client down, if that opening of it is still the one open, and
    /// remember it as finished (see [`Server::finished`]).
    #[cfg(not(windows))]
    PumpFailed(ClientKey),
    /// A query's pump ended on its own; reap the entry.
    #[cfg(not(windows))]
    QueryFinished {
        query: QueryId,
        outcome: QueryOutcome,
    },
    /// A control connection ended, sent once for every connection whatever
    /// it did: tear down the client it still had open (if that opening of
    /// it is still the one open), cancel every query it opened, and forget
    /// the finished clients no connection waits on any more. Unconditional
    /// (not `#[cfg(not(windows))]`) because `serve_connection` — the shared,
    /// platform-agnostic connection loop — is what sends it; on Windows
    /// `open-query` always fails, so `queries` is always empty there in
    /// practice, but the variant itself must compile on both platforms.
    Hangup {
        client: Option<ClientKey>,
        queries: Vec<QueryId>,
    },
}

use reply_written::{AwaitReplyWritten, ReplyWrite};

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
    /// Answered by the actor (see [`ActorRequest`]).
    Actor(ActorRequest),
}

/// An op only the daemon's owner may ask for (see [`Route::Owner`]).
#[derive(Debug)]
enum OwnerOp {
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
    /// Put to the actor as [`ServerCommand::Shutdown`] once authorized: the
    /// actor answers it, since ending the run loop is its decision.
    Shutdown,
}

/// The owner gate, in a module of its own so that nothing else can take an
/// [`OwnerOp`] out of a [`Gated`].
mod owner_gate {
    use super::{Code, OwnerOp, Peer, Refused, Route, refuse};

    /// An owner-only op not yet checked against its connection's [`Peer`].
    #[derive(Debug)]
    pub(super) struct Gated(OwnerOp);

    impl From<OwnerOp> for Route {
        fn from(op: OwnerOp) -> Self {
            Self::Owner(Gated(op))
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
                OwnerOp::Credential(_) => "credential ops require the daemon owner's uid",
                OwnerOp::Config(_) => "config mutation ops require the daemon owner's uid",
                OwnerOp::SetMode { .. } => "set-mode requires the daemon owner's uid",
                OwnerOp::CheckCredentials { .. } => {
                    "check-credentials requires the daemon owner's uid"
                }
                OwnerOp::ProviderStatus => "provider-status requires the daemon owner's uid",
                OwnerOp::Shutdown => "shutdown requires the daemon owner's uid",
            };
            Err(Box::new(refuse(Code::PermissionDenied, message)))
        }
    }
}

use owner_gate::Gated;

/// A request the actor answers (see [`Route`]).
#[derive(Debug)]
enum ActorRequest {
    OpenClient {
        client: String,
        subscriptions: Vec<SubscriptionSpec>,
    },
    Subscribe {
        client: String,
        spec: SubscriptionSpec,
    },
    Unsubscribe {
        client: String,
        spec: UnsubscribeSpec,
    },
    CloseClient {
        client: String,
    },
    OpenQuery {
        spec: QuerySpec,
    },
    CancelQuery {
        query: QueryId,
    },
    ListQueries,
    ListClients,
    Snapshot,
    Ping,
    Health,
}

/// A credential broker op (see [`OwnerOp::Credential`]).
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

/// A config-hub mutation (see [`OwnerOp::Config`]).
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
            Request::Instruments { provider } => Self::Instruments { provider },
            Request::Capabilities { instruments } => Self::Capabilities { instruments },
            Request::GetConfig => Self::GetConfig,
            Request::SetCredentials {
                provider,
                credentials,
            } => Self::from(OwnerOp::Credential(CredentialOp::Set {
                provider,
                credentials,
            })),
            Request::GetCredentials { provider } => {
                Self::from(OwnerOp::Credential(CredentialOp::Get { provider }))
            }
            Request::ClearCredentials { provider } => {
                Self::from(OwnerOp::Credential(CredentialOp::Clear { provider }))
            }
            Request::ConfigureProvider { provider, settings } => {
                Self::from(OwnerOp::Config(ConfigOp::Configure { provider, settings }))
            }
            Request::RemoveProvider { provider } => {
                Self::from(OwnerOp::Config(ConfigOp::Remove { provider }))
            }
            Request::Shutdown => Self::from(OwnerOp::Shutdown),
            Request::OpenClient {
                client,
                subscriptions,
            } => Self::Actor(ActorRequest::OpenClient {
                client,
                subscriptions,
            }),
            Request::Subscribe { client, spec } => {
                Self::Actor(ActorRequest::Subscribe { client, spec })
            }
            Request::Unsubscribe { client, spec } => {
                Self::Actor(ActorRequest::Unsubscribe { client, spec })
            }
            Request::CloseClient { client } => Self::Actor(ActorRequest::CloseClient { client }),
            Request::OpenQuery { spec } => Self::Actor(ActorRequest::OpenQuery { spec }),
            Request::CancelQuery { query } => Self::Actor(ActorRequest::CancelQuery { query }),
            Request::ListQueries => Self::Actor(ActorRequest::ListQueries),
            Request::ListClients => Self::Actor(ActorRequest::ListClients),
            Request::Snapshot => Self::Actor(ActorRequest::Snapshot),
            Request::Ping => Self::Actor(ActorRequest::Ping),
            Request::Health => Self::Actor(ActorRequest::Health),
            Request::SetMode { mode } => Self::from(OwnerOp::SetMode { mode }),
            Request::CheckCredentials {
                brokerage,
                mode,
                credentials,
            } => Self::from(OwnerOp::CheckCredentials {
                brokerage,
                mode,
                credentials,
            }),
            Request::ProviderStatus => Self::from(OwnerOp::ProviderStatus),
        }
    }
}

/// The handshake by which a connection tells `run` its shutdown reply is out.
mod reply_written {
    use tokio::sync::oneshot;

    use super::{Reply, write_reply};

    /// A connection's report that the reply to its shutdown is written.
    /// Dropping it reports that the connection gave up, which ends
    /// [`AwaitReplyWritten`]'s wait just the same.
    pub(super) struct ReplyWritten(oneshot::Sender<()>);

    impl ReplyWritten {
        /// Write `reply` to the peer and, once it is out, report it written.
        /// A failed write drops the report instead.
        pub(super) async fn write<W>(self, write: &mut W, reply: &Reply) -> std::io::Result<()>
        where
            W: tokio::io::AsyncWrite + Unpin,
        {
            write_reply(write, reply).await?;
            let _ = self.0.send(());
            Ok(())
        }
    }

    /// `run`'s side of a [`ReplyWritten`].
    pub(super) struct AwaitReplyWritten(oneshot::Receiver<()>);

    impl AwaitReplyWritten {
        pub(super) fn pair() -> (ReplyWritten, Self) {
            let (tx, rx) = oneshot::channel();
            (ReplyWritten(tx), Self(rx))
        }

        /// Wait until the report is made or given up on, or `deadline` passes.
        pub(super) async fn until(self, deadline: tokio::time::Instant) -> ReplyWrite {
            match tokio::time::timeout_at(deadline, self.0).await {
                Ok(Ok(())) => ReplyWrite::Written,
                Ok(Err(_)) => ReplyWrite::GivenUp,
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

/// The daemon supervisor.
pub struct Server {
    dm: Datamancer,
    /// The process-wide iceoryx2 node backing the unix data/diagnostics/health
    /// planes. Absent on Windows (WS-loopback carries the data plane there).
    #[cfg(not(windows))]
    node: Node,
    tap_log: Option<Arc<dyn TapLog>>,
    /// Startup-session anchors, held for the process lifetime.
    anchors: Vec<Session>,
    clients: HashMap<String, ClientEntry>,
    /// The clients the daemon ended itself (a failed pump), each with its
    /// [`ClientEntry::ended`], held unsent while the connection that opened
    /// the client waits on it. A request that names one hears
    /// `session_closed`, and its `close-client` answers `ok` and sends the
    /// signal. One is forgotten when the connection that waits on it ends
    /// ([`ServerCommand::Hangup`], sent however the connection ended), or
    /// once its name is opened again, so there are never more than
    /// connections.
    finished: HashMap<String, oneshot::Sender<()>>,
    /// Clients torn down whose close is still running.
    closing: Vec<ClosingClient>,
    /// The sessions of the WS surface's connections.
    #[cfg(feature = "ws")]
    ws_sessions: crate::ws::WsSessions,
    /// The snapshots waiting on the cache catalog read in flight, if one is.
    snapshot_waiters: SnapshotWaiters,
    /// In-flight historical queries, keyed by id. Ids share `next_client_id`
    /// with clients, so a query's data-service name can never collide with a
    /// client's.
    #[cfg(not(windows))]
    queries: HashMap<QueryId, QueryEntry>,
    /// Bounds concurrent queries (see `[iceoryx2] max_queries`). Unix/macOS
    /// only — read by `open_query`, which has no Windows arm to read it.
    #[cfg(not(windows))]
    max_queries: usize,
    /// Daemon-wide cache policy for queries, resolved once at boot. Unix/macOS
    /// only, for the same reason as `max_queries`.
    #[cfg(not(windows))]
    query_persistence: datamancer::PersistenceOptions,
    /// Monotonic id for the next iceoryx2 data service (`open-client`); unix-only
    /// since Windows opens no iceoryx2 clients.
    #[cfg(not(windows))]
    next_client_id: u64,
    // `service_prefix`/`max_clients` name and bound the per-client iceoryx2
    // data services; the whole `open-client` flow is unix-only (Windows data
    // rides WS), so both are `#[cfg(not(windows))]`.
    #[cfg(not(windows))]
    service_prefix: BootScopedPrefix,
    #[cfg(not(windows))]
    max_clients: usize,
    admin_socket: PathBuf,
    shutdown_timeout: Duration,
    /// Diagnostics/health publish cadence. Read by the unix iceoryx2 diagnostics
    /// ticker and by the WS health push (`start_ws`); on Windows without `ws`
    /// neither runs, so it is dead only in that one config.
    #[cfg_attr(all(windows, not(feature = "ws")), allow(dead_code))]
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

/// Check that `path` is not empty and that both it and the private path
/// [`bind_owner_only`] binds at first fit a Unix socket address, so boot
/// binds a socket a client can find by its path.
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
    let invalid = |e: std::io::Error| {
        DaemonError::ConfigInvalid(format!("[server].admin_socket {}: {e}", path.display()))
    };
    std::os::unix::net::SocketAddr::from_pathname(path).map_err(invalid)?;
    let BindPaths { staged, .. } = BindPaths::beside(path).map_err(invalid)?;
    std::os::unix::net::SocketAddr::from_pathname(&staged)
        .map(drop)
        .map_err(|e| {
            invalid(std::io::Error::new(
                e.kind(),
                format!(
                    "the private bind path {} does not fit: {e}",
                    staged.display()
                ),
            ))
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
            Scope::Live(startup.resolve_scope()?),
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
                "skipping always_on startup session: its provider is disabled; restart after enabling it"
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
        mode_file: crate::mode_file::ModeFile,
    ) -> Result<Self> {
        let admin_socket = config.server.admin_socket.clone();
        #[cfg(not(windows))]
        let service_prefix = effective_service_prefix(&config.server.service_prefix)?;
        #[cfg(not(windows))]
        let max_clients = config.iceoryx2.max_clients;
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

        // Open the credential store and seed watch channels for every
        // compiled-in provider (so set-credentials works before a provider is
        // enabled).
        let configured = config.keyed_providers();
        let all_ids = crate::config::compiled_provider_ids();
        let (hub, sources) = CredentialHub::bootstrap(&all_ids, &configured)?;
        let hub_backend = hub.backend_name();

        let (config_hub, seeds) =
            crate::config_hub::ConfigHub::bootstrap(config.clone(), config_path, mode_file);

        let built = config.build_runtime(&sources, seeds).await?;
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
            clients: HashMap::new(),
            finished: HashMap::new(),
            closing: Vec::new(),
            #[cfg(feature = "ws")]
            ws_sessions: crate::ws::WsSessions::default(),
            snapshot_waiters: SnapshotWaiters::default(),
            #[cfg(not(windows))]
            queries: HashMap::new(),
            #[cfg(not(windows))]
            max_queries,
            #[cfg(not(windows))]
            query_persistence,
            #[cfg(not(windows))]
            next_client_id: 0,
            #[cfg(not(windows))]
            service_prefix,
            #[cfg(not(windows))]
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
    /// publishers, the web UI or the WS surface cannot bind or open.
    #[allow(
        clippy::too_many_lines,
        reason = "one sequential boot-then-select-loop-then-drain shutdown ordering; \
                  splitting the drain steps across functions would scatter load-bearing order"
    )]
    pub async fn run(mut self) -> Result<std::time::Instant> {
        let (cmd_tx, mut cmd_rx) = mpsc::channel::<ServerCommand>(256);
        let accept = self.spawn_control(cmd_tx.clone())?;

        // The iceoryx2 diagnostics + health push planes (unix/macOS). On Windows
        // there is no node: health is pushed over WS (`spawn_health_push`) and
        // diagnostics are pulled via the WS `snapshot` op, so no ticker runs.
        #[cfg(not(windows))]
        let diagnostics = {
            let publisher = Iceoryx2DiagnosticsPublisher::new(&self.node)
                .map_err(|e| host_global_open_error("diagnostics publisher", &e))?;
            let health_publisher = Iceoryx2HealthPublisher::new(&self.node)
                .map_err(|e| host_global_open_error("health publisher", &e))?;
            spawn_diagnostics(
                self.dm.clone(),
                publisher,
                health_publisher,
                self.stamp.clone(),
                self.diag_interval,
            )
        };

        // Windows has no iceoryx2 data plane; warn if there is also no WS data
        // plane serving (admin-only). Not a hard error — the control-transport
        // CI build is intentionally ws-less.
        #[cfg(windows)]
        self.warn_if_no_data_plane();

        #[cfg(feature = "web-ui")]
        let mut web_handles = self.start_web().await?;

        #[cfg(feature = "ws")]
        let (ws_task, ws_shutdown) = self.start_ws().await?;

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
        let shutdown_reply_written = loop {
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
                            if let std::ops::ControlFlow::Break(written) =
                                self.handle(cmd, &cmd_tx).await
                            {
                                break Some(written);
                            }
                        }
                        None => break None,
                    }
                }
            }
        };

        self.draining = true;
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

        // Stop accepting new WS clients and let in-flight connections tear down.
        #[cfg(feature = "ws")]
        if let Some(trigger) = ws_shutdown {
            let _ = trigger.send(());
            let mut ws_task = ws_task;
            if tokio::time::timeout_at(step_deadline(deadlines.steps), &mut ws_task)
                .await
                .is_err()
            {
                tracing::warn!("ws surface did not drain within timeout; aborting it");
                // Dropping the handle would leave the listener and its
                // connections running through the rest of the drain.
                ws_task.abort();
                let _ = ws_task.await;
            }
            // A connection that was aborted let go of its session without
            // closing it, and that session ends on a task of its own. Wait
            // for those, inside this step's deadline, so what they release
            // is in the tap log before it is flushed.
            let deadline = (tokio::time::Instant::now() + WS_SESSION_WAIT).min(deadlines.steps);
            if !wait_for_ws_sessions(&self.dm, &self.ws_sessions, deadline).await {
                tracing::debug!("ws sessions still ending; the drain goes on without them");
            }
        }

        // Abort in-flight queries up front; this also unblocks `cmd_rx` closing below.
        self.abort_all_queries();

        let recorder = DrainRecorder::default();
        let mut clients: Vec<Box<dyn DrainClient>> = self
            .clients
            .drain()
            .map(|(_, entry)| Box::new(entry) as Box<dyn DrainClient>)
            .collect();
        for closing in self.closing.drain(..) {
            if let Some(entry) = closing.reclaim().await {
                clients.push(Box::new(entry));
            }
        }
        // Half of what is left for the client closes, so the tap-log and
        // sink flushes keep the other half.
        let close_limit = exit_deadline.saturating_duration_since(tokio::time::Instant::now()) / 2;
        let drain_fut = drain(
            &recorder,
            move || accept.abort(),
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

        // Drop the supervisor's own `cmd_tx` clone so `cmd_rx` closes once the
        // accept loop and connection tasks release theirs.
        drop(cmd_tx);

        if !drain_servicing_late_requests(drain_fut, &mut cmd_rx, exit_deadline).await {
            tracing::error!("shutdown drain exceeded timeout; forcing exit");
        }
        tracing::debug!(phases = ?recorder.entries(), "drain phases");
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

    /// Start the WS client surface if enabled. Returns the serve task and its
    /// shutdown trigger (both `None`-equivalent when disabled: a no-op task and a
    /// dropped sender).
    ///
    /// # Errors
    ///
    /// Propagates the WS listener's bind error.
    #[cfg(feature = "ws")]
    async fn start_ws(
        &self,
    ) -> Result<(
        tokio::task::JoinHandle<std::io::Result<()>>,
        Option<oneshot::Sender<()>>,
    )> {
        let Some(cfg) = self.ws.as_ref().filter(|w| w.enabled).cloned() else {
            return Ok((tokio::spawn(async { Ok(()) }), None));
        };
        // Bound before the task spawns, as the web UI's is, so a port already
        // taken refuses boot.
        let listener = crate::ws::bind(&cfg).await?;
        let (shutdown, shutdown_rx) = oneshot::channel::<()>();
        let dm = self.dm.clone();
        let stamp = self.stamp.clone();
        let diag_interval = self.diag_interval;
        let sessions = self.ws_sessions.clone();
        let task = tokio::spawn(async move {
            let shutdown = async move {
                let _ = shutdown_rx.await;
            };
            crate::ws::serve(listener, dm, cfg, stamp, diag_interval, shutdown, sessions).await
        });
        Ok((task, Some(shutdown)))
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
            self.dm.clone(),
            self.hub.clone(),
            self.config_hub.clone(),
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
            self.dm.clone(),
            self.hub.clone(),
            self.config_hub.clone(),
        )))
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

    async fn handle(
        &mut self,
        cmd: ServerCommand,
        cmd_tx: &mpsc::Sender<ServerCommand>,
    ) -> std::ops::ControlFlow<AwaitReplyWritten> {
        match cmd {
            ServerCommand::Request {
                request,
                reply,
                ended,
            } => {
                self.dispatch(request, reply, ended, cmd_tx).await;
            }
            ServerCommand::Shutdown { reply, written } => {
                tracing::info!("shutdown requested via control op");
                let _ = reply.send(Reply::ok());
                return std::ops::ControlFlow::Break(written);
            }
            #[cfg(not(windows))]
            ServerCommand::Disconnect(key) => {
                self.teardown_if_open(&key);
            }
            #[cfg(not(windows))]
            ServerCommand::PumpFailed(key) => {
                if self.is_open(&key) {
                    let ended = self
                        .clients
                        .get_mut(&key.name)
                        .and_then(|entry| entry.ended.take());
                    self.teardown_client(&key.name);
                    if let Some(ended) = ended {
                        self.finished.insert(key.name, ended);
                    }
                    self.finished.retain(|_, ended| !ended.is_closed());
                }
            }
            #[cfg(not(windows))]
            ServerCommand::QueryFinished { query, outcome } => {
                if let Some(entry) = self.queries.remove(&query) {
                    tracing::debug!(query, service = %entry.service, ?outcome, "query finished");
                }
            }
            ServerCommand::Hangup { client, queries } => {
                if let Some(key) = client {
                    self.teardown_if_open(&key);
                }
                for query in queries {
                    let _ = self.cancel_query(query);
                }
                // The connection has dropped every signal it held, so a
                // finished client it waited on is closed now.
                self.finished.retain(|_, ended| !ended.is_closed());
            }
        }
        std::ops::ControlFlow::Continue(())
    }

    /// Answer `request` on `reply`: most at once, and the ones that wait on a
    /// provider from a task of their own.
    async fn dispatch(
        &mut self,
        request: ActorRequest,
        reply: oneshot::Sender<Reply>,
        ended: Option<oneshot::Sender<()>>,
        cmd_tx: &mpsc::Sender<ServerCommand>,
    ) {
        if self.draining {
            let _ = reply.send(refuse(Code::ShuttingDown, "daemon is shutting down"));
            return;
        }
        let response = match request {
            // A subscribe waits on its provider, a cold one's connect
            // included, and the client's other commands for that pair wait
            // behind it, so these answer from a task of their own.
            ActorRequest::OpenClient {
                client,
                subscriptions,
            } => {
                return self
                    .open_client(client, subscriptions, reply, ended, cmd_tx)
                    .await;
            }
            ActorRequest::Subscribe { client, spec } => {
                return self.subscribe(&client, &spec, reply);
            }
            ActorRequest::Unsubscribe { client, spec } => {
                return self.unsubscribe(&client, spec, reply);
            }
            // A snapshot waits on the cache catalog's disk read.
            ActorRequest::Snapshot => return self.snapshot(reply),
            ActorRequest::CloseClient { client } => {
                if self.clients.contains_key(&client) {
                    self.teardown_client(&client);
                    Reply::ok()
                } else if self.forget_finished(&client) {
                    Reply::ok()
                } else {
                    unknown_client(&client)
                }
            }
            ActorRequest::ListClients => {
                Reply::from_clients(self.clients.keys().cloned().collect())
            }
            ActorRequest::Ping => Reply::pong(
                env!("CARGO_PKG_VERSION"),
                self.stamp.credential_backend(),
                self.stamp.switch(),
            ),
            ActorRequest::OpenQuery { spec } => self.open_query(spec, cmd_tx).await,
            ActorRequest::CancelQuery { query } => self.cancel_query(query),
            ActorRequest::ListQueries => self.list_queries(),
            ActorRequest::Health => {
                let view = stamped_health_view(&self.dm.snapshot_live(), &self.stamp);
                Reply::from_health(view)
            }
        };
        let _ = reply.send(response);
    }

    /// Open an iceoryx2 same-host client: create a per-client data service +
    /// sink and pump the session's stream to it. Unix/macOS only — this is the
    /// iceoryx2 data flow, which has no node on Windows.
    #[cfg(windows)]
    #[allow(clippy::unused_async)] // symmetric with the unix (async) arm the actor awaits
    async fn open_client(
        &mut self,
        _client: String,
        _subscriptions: Vec<SubscriptionSpec>,
        reply: oneshot::Sender<Reply>,
        _ended: Option<oneshot::Sender<()>>,
        _cmd_tx: &mpsc::Sender<ServerCommand>,
    ) {
        // On Windows the control plane is the admin surface only; data rides the
        // WS-loopback transport, so there is no iceoryx2 data service to open.
        let _ = reply.send(refuse(
            Code::UnsupportedOnWindows,
            "open-client (iceoryx2 data plane) is unavailable on Windows; use the WS data surface",
        ));
    }

    /// Open an iceoryx2 same-host client. The entry, its sink and its pump
    /// exist before the initial subscriptions are made, from a task that
    /// replies once they all are; on a refusal the task tears the client down
    /// and replies the refusal.
    #[cfg(not(windows))]
    async fn open_client(
        &mut self,
        client: String,
        subscriptions: Vec<SubscriptionSpec>,
        reply: oneshot::Sender<Reply>,
        ended: Option<oneshot::Sender<()>>,
        cmd_tx: &mpsc::Sender<ServerCommand>,
    ) {
        if self.clients.contains_key(&client) {
            let _ = reply.send(refuse(
                Code::DuplicateClient,
                format!("client {client:?} already open"),
            ));
            return;
        }
        self.closing.retain(|closing| !closing.task.is_finished());
        if let Some(refusal) =
            client_cap_refusal(self.max_clients, self.clients.len(), self.closing.len())
        {
            let _ = reply.send(refusal);
            return;
        }
        if let Some(refusal) = validate_initial_subscriptions(&subscriptions) {
            let _ = reply.send(refusal);
            return;
        }

        let id = self.next_client_id;
        let name = DataServiceName::new(&self.service_prefix, id);
        let sink = match Iceoryx2DataSink::new(&self.node, name) {
            Ok(sink) => sink,
            Err(e) => {
                let _ = reply.send(refuse(Code::Internal, format!("data sink: {e:?}")));
                return;
            }
        };
        let service = sink.data_service_name().to_string();
        let sink = Arc::new(sink);

        let session = self.dm.client_session();
        let stream = match session.take_events().await {
            Ok(stream) => stream,
            Err(e) => {
                let _ = reply.send(reply_from_library_error(&e));
                return;
            }
        };
        let (closing, _) = watch::channel(false);
        let tear_down = TearDown::new(&client, &service, cmd_tx);
        let pump = if subscriptions.is_empty() {
            spawn_pump(stream, sink.clone(), closing.subscribe(), tear_down)
        } else {
            spawn_pump_after_attach(stream, Arc::clone(&sink), closing.subscribe(), tear_down)
        };
        let sink = sink as Arc<dyn EventSink>;
        let opened = Arc::new(AtomicBool::new(subscriptions.is_empty()));
        let mut entry = ClientEntry {
            name: client.clone(),
            session: None,
            sink,
            pump,
            service: service.clone(),
            closing,
            commands: CommandCount::default(),
            opened: Arc::clone(&opened),
            reclaimed: false,
            ended,
        };
        let initial = match entry.queue_initial(&session, &subscriptions) {
            Ok(initial) => initial,
            Err(refusal) => {
                let _ = reply.send(*refusal);
                return;
            }
        };
        entry.session = Some(session);

        self.next_client_id += 1;
        self.insert_client(client.clone(), entry);
        if initial.is_empty() {
            let _ = reply.send(Reply::from_service(service));
            return;
        }

        let cmd_tx = cmd_tx.clone();
        tokio::spawn(async move {
            // In the order they answer, so a refusal ends the open at once
            // even when it is not the first subscription's.
            let mut answers: futures::stream::FuturesUnordered<_> =
                initial.into_iter().map(InFlight::answer).collect();
            while let Some(answer) = answers.next().await {
                match answer {
                    None => {
                        let _ = reply.send(session_closing());
                        return;
                    }
                    Some(Ok(_)) => {}
                    Some(Err(e)) => {
                        // Queued ahead of anything the opener sends after the
                        // reply.
                        let _ = cmd_tx
                            .send(ServerCommand::Disconnect(ClientKey {
                                name: client,
                                service,
                            }))
                            .await;
                        let _ = reply.send(initial_subscription_refused(&e));
                        return;
                    }
                }
            }
            opened.store(true, Ordering::Release);
            let _ = reply.send(Reply::from_service(service));
        });
    }

    /// Open a bounded historical query: validate the range, open the query,
    /// then allocate its own short-lived iceoryx2 data service and pump the
    /// bounded stream into it. Unix/macOS only — this is the iceoryx2 data
    /// flow, which has no node on Windows.
    ///
    /// # Attach race
    ///
    /// The pump publishes nothing until the client has attached to the named
    /// service. A query no client attaches to within [`QUERY_ATTACH_GRACE`]
    /// is reaped unpublished, and holds its `max_queries` slot until then. See
    /// `Iceoryx2Client::query`'s "Attach race" for the client-side contract.
    #[cfg(not(windows))]
    async fn open_query(&mut self, spec: QuerySpec, cmd_tx: &mpsc::Sender<ServerCommand>) -> Reply {
        // Validate and open the query BEFORE allocating the sink, so every
        // fail-fast path is reachable without an iceoryx2 node.
        if let Some(reply) =
            validate_query_open(spec.from, spec.to, self.queries.len(), self.max_queries)
        {
            return reply;
        }
        let request = QueryRequest::new(spec.instrument, spec.kind, spec.from, spec.to)
            .with_persistence(self.query_persistence);
        // Returning on an error below drops the query, which stops its fetch.
        let query = match self.dm.query(request).await {
            Ok(query) => query,
            Err(e) => return reply_from_library_error(&e),
        };

        let id = self.next_client_id;
        let name = DataServiceName::new(&self.service_prefix, id);
        let sink = match Iceoryx2DataSink::new(&self.node, name) {
            Ok(sink) => sink,
            Err(e) => return refuse(Code::Internal, format!("query data sink: {e:?}")),
        };
        let service = sink.data_service_name().to_string();
        let sink = Arc::new(sink);
        let pump = spawn_query_pump(query, sink.clone(), id, cmd_tx.clone());

        self.next_client_id += 1;
        self.queries.insert(
            id,
            QueryEntry {
                sink,
                pump,
                service: service.clone(),
            },
        );
        Reply::from_query(id, service)
    }

    /// Windows: historical queries also ride the iceoryx2 data plane, which
    /// has no node on Windows.
    #[cfg(windows)]
    #[allow(clippy::unused_async)] // symmetric with the unix arm the dispatcher awaits
    async fn open_query(
        &mut self,
        _spec: QuerySpec,
        _cmd_tx: &mpsc::Sender<ServerCommand>,
    ) -> Reply {
        refuse(
            Code::UnsupportedOnWindows,
            "historical queries ride the iceoryx2 data plane, which has no Windows node",
        )
    }

    /// Cancel an in-flight query, releasing its data service and its
    /// `max_queries` slot at once, whether or not a subscriber is reading.
    #[cfg(not(windows))]
    fn cancel_query(&mut self, query: QueryId) -> Reply {
        if self.queries.remove(&query).is_some() {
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

    /// List in-flight query ids, sorted for a stable reply.
    #[cfg(not(windows))]
    fn list_queries(&self) -> Reply {
        let mut ids: Vec<QueryId> = self.queries.keys().copied().collect();
        ids.sort_unstable();
        Reply::from_queries(ids)
    }

    /// Windows has no iceoryx2 node, so no query can ever be in flight.
    #[cfg(windows)]
    #[allow(clippy::unused_self)] // symmetric with the unix arm's `&mut self`
    fn cancel_query(&mut self, _query: QueryId) -> Reply {
        refuse(
            Code::UnsupportedOnWindows,
            "historical queries are unavailable on Windows",
        )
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
    /// `cmd_tx` clone.
    #[cfg(not(windows))]
    fn abort_all_queries(&mut self) {
        for (id, _) in self.queries.drain() {
            tracing::debug!(query = id, "aborted in-flight query for shutdown");
        }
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
    fn snapshot(&self, reply: oneshot::Sender<Reply>) {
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

    /// Queue `client`'s subscribe on its session, then answer from a task once
    /// the provider has the pair, or `session_closed` if the client is torn
    /// down first. Queueing here, on the actor, is what applies a client's
    /// commands for a pair in the order the daemon received them, whichever
    /// connection sent them. A session that cannot take one more command
    /// answers `session_busy` at once.
    fn subscribe(&self, client: &str, spec: &SubscriptionSpec, reply: oneshot::Sender<Reply>) {
        let queued = self
            .open_client_entry(client)
            .and_then(|(entry, session)| entry.queue_subscribe(session, spec));
        answer_from_task(queued, reply, Reply::from_subscribed, subscribe_refused);
    }

    /// Queue `client`'s unsubscribe on its session, then answer from a task
    /// once the session has handled it, which for a pair being opened is
    /// after that open, or `session_closed` if the client is torn down first.
    fn unsubscribe(
        &self,
        client: &str,
        spec: datamancer_client::spec::UnsubscribeSpec,
        reply: oneshot::Sender<Reply>,
    ) {
        let queued = self
            .open_client_entry(client)
            .and_then(|(entry, session)| entry.queue_unsubscribe(session, spec));
        answer_from_task(
            queued,
            reply,
            |()| Reply::ok(),
            |e| Reply::refused(unsubscribe_refusal(e)),
        );
    }

    /// `client`'s entry and session, or the refusal for a client that is
    /// unknown, still opening or closing.
    fn open_client_entry(&self, client: &str) -> Refused<(&ClientEntry, &ClientSession)> {
        let entry = self
            .clients
            .get(client)
            .ok_or_else(|| Box::new(self.not_open(client)))?;
        Ok((entry, entry.open_session()?))
    }

    /// Whether `key` names the opening of its client that is open.
    fn is_open(&self, key: &ClientKey) -> bool {
        self.clients
            .get(&key.name)
            .is_some_and(|entry| entry.service == key.service)
    }

    /// Tear down the client `key` names, if that opening of it is still the
    /// one open.
    fn teardown_if_open(&mut self, key: &ClientKey) {
        if self.is_open(key) {
            self.teardown_client(&key.name);
        }
    }

    /// The refusal for a request naming `client`, which is not open:
    /// `session_closed` if the daemon ended it and its connection still waits
    /// on it, `unknown_client` otherwise.
    fn not_open(&self, client: &str) -> Reply {
        if self
            .finished
            .get(client)
            .is_some_and(|ended| !ended.is_closed())
        {
            refuse(
                Code::SessionClosed,
                format!("client {client:?} was ended by the daemon"),
            )
        } else {
            unknown_client(client)
        }
    }

    /// Put `entry` in as the open `client`, which is no longer finished.
    #[cfg(not(windows))]
    fn insert_client(&mut self, client: String, entry: ClientEntry) {
        self.forget_finished(&client);
        self.clients.insert(client, entry);
    }

    /// Forget `client` as finished and tell its connection it is gone, which
    /// keeps that connection open. Whether a connection still waited on it.
    fn forget_finished(&mut self, client: &str) -> bool {
        self.finished
            .remove(client)
            .is_some_and(|ended| ended.send(()).is_ok())
    }

    /// Remove `client` and flush and close it on a task of its own, which
    /// counts toward `max_clients` until it ends. A subscribe or unsubscribe
    /// in flight answers `session_closed`. The close cancels the opens in
    /// flight and does not wait for their providers: a subscription a
    /// provider still returns for one is released then.
    fn teardown_client(&mut self, client: &str) {
        if let Some(mut entry) = self.clients.remove(client) {
            tracing::info!(client, service = %entry.service, "tearing down client");
            entry.closing.send_replace(true);
            // Asked for: the opening connection stays open, as it may hold
            // queries or open another client. A failed pump's signal was
            // taken first, for `finished`.
            if let Some(ended) = entry.ended.take() {
                let _ = ended.send(());
            }
            self.closing.push(ClosingClient::start(entry));
        }
    }
}

/// The refusal for an `open-client` at the `max` client cap, with `open`
/// clients listed and `closing` more still holding their slots.
#[cfg(not(windows))]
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

/// The longest the drain waits for the WS surface's sessions to end.
#[cfg(feature = "ws")]
const WS_SESSION_WAIT: Duration = Duration::from_secs(1);

/// Wait until none of the sessions `ws` still holds is alive in `dm`; `false`
/// if one still is at `deadline`.
#[cfg(feature = "ws")]
async fn wait_for_ws_sessions(
    dm: &Datamancer,
    ws: &crate::ws::WsSessions,
    deadline: tokio::time::Instant,
) -> bool {
    let ended = async {
        while dm
            .snapshot_live()
            .client_sessions
            .iter()
            .any(|session| ws.holds(session.id))
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout_at(deadline, ended).await.is_ok()
}

/// The snapshots waiting on one cache catalog read: `None` while no read is
/// in flight.
type Waiting = Arc<std::sync::Mutex<Option<Vec<oneshot::Sender<Reply>>>>>;

/// Where a snapshot joins the cache catalog read in flight, or starts one.
#[derive(Default)]
struct SnapshotWaiters(Waiting);

impl SnapshotWaiters {
    /// Wait on the read in flight, or, with none, start the wait a new read
    /// answers and return that read.
    fn join(&self, reply: oneshot::Sender<Reply>) -> Option<SnapshotRead> {
        let mut waiting = self.0.lock().expect("snapshot waiters mutex poisoned");
        if let Some(waiters) = waiting.as_mut() {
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
            let _ = waiter.send(answer.clone());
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

/// The reply to an `open-client` one of whose subscriptions failed. The
/// client is not opened, so a pair the request names twice is a fault in the
/// request, not a state that already holds.
#[cfg(not(windows))]
fn initial_subscription_refused(err: &datamancer::Error) -> Reply {
    match err {
        datamancer::Error::DuplicateSubscription {
            instrument, kind, ..
        }
        | datamancer::Error::SubscriptionDiffers { instrument, kind } => refuse(
            Code::BadRequest,
            format!("open-client names {kind} on {instrument} more than once"),
        ),
        _ => reply_from_library_error(err),
    }
}

/// The reply to a request on a client that is being torn down.
fn session_closing() -> Reply {
    refuse(Code::SessionClosed, "client session is closing")
}

/// The reply to a request that names a client the daemon does not have open.
fn unknown_client(client: &str) -> Reply {
    refuse(Code::UnknownClient, format!("no such client {client:?}"))
}

/// Send `reply` the refusal, or spawn a task that sends it the queued
/// command's answer once the session gives one.
fn answer_from_task<T: Send + 'static>(
    queued: Refused<InFlight<T>>,
    reply: oneshot::Sender<Reply>,
    answered: fn(T) -> Reply,
    refused: fn(&datamancer::Error) -> Reply,
) {
    match queued {
        Err(refusal) => {
            let _ = reply.send(*refusal);
        }
        Ok(command) => {
            tokio::spawn(async move {
                let response = match command.answer().await {
                    None => session_closing(),
                    Some(Ok(answer)) => answered(answer),
                    Some(Err(e)) => refused(&e),
                };
                let _ = reply.send(response);
            });
        }
    }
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

/// The most initial subscriptions one `open-client` takes. It must not exceed
/// what a new client session's command queue holds, or whether a longer list
/// is refused would depend on how fast the session empties that queue.
#[cfg(not(windows))]
const MAX_INITIAL_SUBSCRIPTIONS: usize = 1024;

/// Validate the initial subscriptions, their number and each one, before
/// subscribing any.
#[cfg(not(windows))]
fn validate_initial_subscriptions(subscriptions: &[SubscriptionSpec]) -> Option<Reply> {
    if subscriptions.len() > MAX_INITIAL_SUBSCRIPTIONS {
        return Some(refuse(
            Code::BadRequest,
            format!(
                "open-client has {} initial subscriptions, more than the \
                 {MAX_INITIAL_SUBSCRIPTIONS} it takes; open with fewer and subscribe the rest",
                subscriptions.len()
            ),
        ));
    }
    subscriptions
        .iter()
        .find(|spec| !matches!(spec.scope, LiveScope::Live { .. }))
        .map(|spec| {
            refuse(
                Code::BadRequest,
                format!(
                    "open-client subscription {} is not live; subscribe after opening to backfill",
                    spec.instrument.symbol()
                ),
            )
        })
}

/// Reject a control request that carries unknown JSON keys at its top level.
/// `serde`'s `deny_unknown_fields` cannot cover `Request` (it is an
/// internally-tagged enum, which disables the attribute), so compare the
/// input object's keys against the keys the parsed request round-trips to.
/// Any input key absent from the canonical form was silently ignored and is
/// reported as an error. A request that flattens a spec needs no comparison:
/// the spec refuses every key left over while decoding
/// ([`datamancer_client::spec::NoOtherKeys`]), as does each `open-client`
/// subscriptions element.
fn reject_unknown_keys(line: &str, request: &Request) -> std::result::Result<(), String> {
    if matches!(
        request,
        Request::Subscribe { .. } | Request::Unsubscribe { .. } | Request::OpenQuery { .. }
    ) {
        return Ok(());
    }
    reject_keys_not_round_tripped(line, request)
}

/// The first key of the JSON object `line` that `parsed` (what `line`
/// decoded to) does not write back, as an error; or a key `line` gives twice
/// in one object, at any depth.
pub(crate) fn reject_keys_not_round_tripped(
    line: &str,
    parsed: &impl serde::Serialize,
) -> std::result::Result<(), String> {
    let input = crate::config::unique_json(line)?;
    let canonical = serde_json::to_value(parsed).map_err(|e| format!("invalid request: {e}"))?;
    if let (Some(input), Some(canonical)) = (input.as_object(), canonical.as_object())
        && let Some(key) = input.keys().find(|key| !canonical.contains_key(*key))
    {
        return Err(format!("unknown field `{key}`"));
    }
    Ok(())
}

/// Pump a client's multiplexed stream into its per-client sink, in arrival
/// order (`(instrument, kind, seq)`; no cross-pair order is created). A single
/// sequential pump preserves the stream's existing order. Unix/macOS only —
/// this drives the iceoryx2 `open-client` sink; the WS surface has its own
/// pump (`ws/conn.rs`).
///
/// An event the sink refuses, as the iceoryx2 sink does while no consumer is
/// attached, is held and published again, after a wait that starts at
/// [`REPUBLISH_FIRST_WAIT`] and doubles up to [`REPUBLISH_MAX_WAIT`], until
/// the sink takes it or the client is `closing`. Meanwhile the pump reads
/// nothing more, so the client session holds what follows and tells its own
/// loss there, as a `Gap` per subscription. A publish that fails, rather than
/// is refused, is a broken transport: the pump logs it, asks the actor through
/// `tear_down` to tear its client down, and stops.
#[cfg(not(windows))]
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
#[cfg(any(not(windows), feature = "ws"))]
pub(crate) const REPUBLISH_FIRST_WAIT: Duration = Duration::from_millis(5);

/// Longest wait between two publishes of a refused event.
#[cfg(any(not(windows), feature = "ws"))]
pub(crate) const REPUBLISH_MAX_WAIT: Duration = Duration::from_millis(100);

/// How [`publish_held`] left one event.
#[cfg(any(not(windows), feature = "ws"))]
pub(crate) enum Held {
    /// The sink took it.
    Delivered,
    /// The client was closing while the sink refused it.
    Closing,
    /// The publish failed: the transport is broken.
    Failed(datamancer::traits::SinkFailure),
}

/// Publish `ev`, holding a refused event and publishing it again after a wait
/// that starts at [`REPUBLISH_FIRST_WAIT`] and doubles up to
/// [`REPUBLISH_MAX_WAIT`], until the sink takes it, the publish fails or the
/// client is `closing`.
#[cfg(any(not(windows), feature = "ws"))]
pub(crate) async fn publish_held(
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
/// take it.
#[cfg(not(windows))]
async fn pump<S>(
    mut stream: S,
    sink: Arc<dyn EventSink>,
    mut closing: watch::Receiver<bool>,
    tear_down: TearDown,
) where
    S: futures::Stream<Item = datamancer::MarketEvent> + Send + Unpin + 'static,
{
    while let Some(ev) = stream.next().await {
        match publish_held(sink.as_ref(), ev, &mut closing).await {
            Held::Delivered => {}
            Held::Closing => break,
            Held::Failed(cause) => {
                tracing::warn!(%cause, "sink failed; stopping pump");
                if !*closing.borrow() {
                    // The actor gone, there is no client left to tear down.
                    let _ = tear_down
                        .cmd_tx
                        .send(ServerCommand::PumpFailed(tear_down.key))
                        .await;
                }
                break;
            }
        }
    }
    if let Err(e) = sink.flush().await {
        tracing::warn!(error = %e, "final sink flush failed");
    }
}

/// [`spawn_pump`] for a client opened with initial subscriptions, whose
/// events can come before its consumer attaches: that is only after the
/// reply. The pump publishes nothing until the consumer has attached, or
/// [`QUERY_ATTACH_GRACE`] has passed, as a query's pump waits, or the client
/// is `closing`, whose close then waits on no consumer; the client session
/// holds the events meanwhile. Past the wait the pump publishes as
/// [`spawn_pump`] does: the sink refuses an event while no consumer is
/// attached, and the pump holds it until one is, so the first state still
/// reaches a consumer that attaches after the grace.
#[cfg(not(windows))]
fn spawn_pump_after_attach<S>(
    stream: S,
    sink: Arc<Iceoryx2DataSink>,
    mut closing: watch::Receiver<bool>,
    tear_down: TearDown,
) -> JoinHandle<()>
where
    S: futures::Stream<Item = datamancer::MarketEvent> + Send + Unpin + 'static,
{
    tokio::spawn(async move {
        tokio::select! {
            attached = sink.wait_for_subscriber(QUERY_ATTACH_GRACE) => {
                if !attached {
                    tracing::debug!(
                        service = %sink.data_service_name(),
                        "no consumer attached within the grace; holding what it refuses"
                    );
                }
            }
            // A sender gone counts as closing: its client is gone.
            _ = closing.wait_for(|closing| *closing) => {}
        }
        pump(stream, sink, closing, tear_down).await;
    })
}

/// Pump a query's bounded stream into its own sink, then tell the actor to reap
/// the entry. Unlike the client pump, this one **must** report its exit: a
/// completed query has to release its data service without the consumer having
/// to call `cancel-query`.
///
/// Nothing is published before a subscriber attaches; see `open_query`'s
/// "Attach race".
#[cfg(not(windows))]
fn spawn_query_pump(
    stream: datamancer::Query,
    sink: Arc<Iceoryx2DataSink>,
    query: QueryId,
    cmd_tx: mpsc::Sender<ServerCommand>,
) -> JoinHandle<()> {
    spawn_reporting(pump_query(stream, sink, query), query, cmd_tx)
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
        // A failed query was already warned of, with its error.
        if !matches!(outcome, QueryOutcome::Completed | QueryOutcome::FetchFailed) {
            tracing::warn!(query, ?outcome, "query ended early");
        }
        let _ = cmd_tx
            .send(ServerCommand::QueryFinished { query, outcome })
            .await;
    })
}

/// Publish a query's stream into `sink` once a subscriber has attached.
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
/// service closes without one, which the client reports as a dropped query,
/// and the error is logged here. A fetch that ran and failed is also on the
/// provider's history surface; the other errors (a disabled provider, a cache
/// that could not be read, an interrupted query) are not.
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
                break QueryOutcome::FetchFailed;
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

/// Where [`bind_owner_only`] binds the control socket before linking it to
/// its path: a private directory beside it, `.<name>.bind`, and the socket
/// in it, `s`. Boot and [`check_admin_socket`] both take it from here.
#[cfg(unix)]
struct BindPaths {
    /// The private directory.
    private: std::path::PathBuf,
    /// The socket's first path, inside `private`.
    staged: std::path::PathBuf,
}

#[cfg(unix)]
impl BindPaths {
    /// The private paths for a control socket at `path`.
    ///
    /// # Errors
    ///
    /// [`std::io::ErrorKind::InvalidInput`] when `path` has no file name.
    fn beside(path: &Path) -> std::io::Result<Self> {
        let name = path.file_name().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "the path names no file")
        })?;
        let mut private_name = std::ffi::OsString::from(".");
        private_name.push(name);
        private_name.push(".bind");
        let private = path.with_file_name(private_name);
        let staged = private.join("s");
        Ok(Self { private, staged })
    }
}

/// Bind the control socket at `path`, owner-only (`0600`) from the first
/// instant: it is bound and given its mode inside a private directory beside
/// `path` (its [`BindPaths`]), then linked into place, which fails if `path`
/// is taken. The directory `path` sits in is left as it is.
///
/// # Errors
///
/// Any step failing, with nothing left at `path` or beside it: among them a
/// taken `path`, and a private path too long for a socket address, which
/// [`check_admin_socket`] refuses before boot.
#[cfg(unix)]
fn bind_owner_only(path: &Path) -> std::io::Result<UnixListener> {
    use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};
    let BindPaths { private, staged } = BindPaths::beside(path)?;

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

/// Accept control connections and spawn a reader per connection.
#[cfg(unix)]
async fn accept_loop(
    listener: UnixListener,
    cmd_tx: mpsc::Sender<ServerCommand>,
    dm: Datamancer,
    hub: Arc<CredentialHub>,
    config_hub: Arc<crate::config_hub::ConfigHub>,
    own_euid: u32,
) {
    loop {
        match listener.accept().await {
            Ok((stream, _addr)) => {
                tokio::spawn(handle_connection(
                    stream,
                    cmd_tx.clone(),
                    dm.clone(),
                    hub.clone(),
                    config_hub.clone(),
                    own_euid,
                ));
            }
            Err(e) => {
                tracing::warn!(error = %e, "control accept failed");
            }
        }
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
    dm: Datamancer,
    hub: Arc<CredentialHub>,
    config_hub: Arc<crate::config_hub::ConfigHub>,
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
                    dm.clone(),
                    hub.clone(),
                    config_hub.clone(),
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

/// Put an already-gated shutdown to the actor and write its reply to the
/// peer, reporting it written for the drain. Breaks once the connection
/// should end: the actor is gone or the write failed.
async fn answer_shutdown<W>(
    cmd_tx: &mpsc::Sender<ServerCommand>,
    write: &mut W,
) -> std::ops::ControlFlow<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    use std::ops::ControlFlow::{Break, Continue};

    let (reply_tx, reply_rx) = oneshot::channel();
    let (written_tx, written_rx) = AwaitReplyWritten::pair();
    let shutdown = ServerCommand::Shutdown {
        reply: reply_tx,
        written: written_rx,
    };
    if cmd_tx.send(shutdown).await.is_err() {
        return Break(());
    }
    let Ok(reply) = reply_rx.await else {
        return Break(());
    };
    match written_tx.write(write, &reply).await {
        Ok(()) => Continue(()),
        Err(_) => Break(()),
    }
}

/// Unix transport arm for one control connection: decide its [`Peer`]
/// (`SO_PEERCRED` vs the daemon's own euid), split the `UnixStream`, and hand
/// it to the shared [`serve_connection`] dispatch.
#[cfg(unix)]
async fn handle_connection(
    stream: UnixStream,
    cmd_tx: mpsc::Sender<ServerCommand>,
    dm: Datamancer,
    hub: Arc<CredentialHub>,
    config_hub: Arc<crate::config_hub::ConfigHub>,
    own_euid: u32,
) {
    let peer_uid = stream.peer_cred().ok().map(|c| c.uid());
    let peer = Peer::of_uid(peer_uid, own_euid);
    let (read, write) = stream.into_split();
    serve_connection(read, write, peer, cmd_tx, dm, hub, config_hub).await;
}

/// The EOF-teardown state one request/reply pair may arm or disarm, captured
/// from the request before it is forwarded to the actor (which consumes it).
struct TeardownArm {
    /// For an `open-client`: the client's name, and what resolves once the
    /// client it opened is gone.
    open_client: Option<(String, oneshot::Receiver<()>)>,
    is_open_query: bool,
    cancelled_query: Option<QueryId>,
}

/// The client a connection opened, and what resolves once it is gone.
///
/// A connection keeps only the last client it opened: the daemon ending an
/// earlier one does not close the connection, and its EOF tears down only
/// the last.
struct OpenedClient {
    key: ClientKey,
    ended: oneshot::Receiver<()>,
}

impl TeardownArm {
    /// The arm for `request`, and for an `open-client` the sender its
    /// client's entry holds until it is dropped.
    fn of(request: &ActorRequest) -> (Self, Option<oneshot::Sender<()>>) {
        let (ended, open_client) = match request {
            ActorRequest::OpenClient { client, .. } => {
                let (tx, rx) = oneshot::channel();
                (Some(tx), Some((client.clone(), rx)))
            }
            _ => (None, None),
        };
        let arm = Self {
            open_client,
            is_open_query: matches!(request, ActorRequest::OpenQuery { .. }),
            cancelled_query: match request {
                ActorRequest::CancelQuery { query } => Some(*query),
                _ => None,
            },
        };
        (arm, ended)
    }

    /// Fold this pair's outcome into the connection's teardown state.
    fn apply(
        self,
        reply: &Reply,
        opened_client: &mut Option<OpenedClient>,
        opened_queries: &mut Vec<QueryId>,
    ) {
        // Arm teardown only after a *successful* open, so a rejected open
        // (e.g. duplicate-name) never causes the EOF path to tear down the
        // existing client/query it did not actually create.
        if reply.is_ok() {
            if let Some((name, ended)) = self.open_client
                && let Some(service) = reply.service()
            {
                *opened_client = Some(OpenedClient {
                    key: ClientKey {
                        name,
                        service: service.to_owned(),
                    },
                    ended,
                });
            }
            if self.is_open_query
                && let Some(id) = reply.query()
            {
                opened_queries.push(id);
            }
        }
        // Disarm on a cancel the daemon acted on, so a long-lived connection
        // issuing many queries does not accumulate every id it ever opened and
        // then send them all as no-op cancels at EOF. `unknown_query` disarms
        // too: it means the id is definitively no longer in flight (already
        // completed, reaped or cancelled).
        if let Some(id) = self.cancelled_query
            && (reply.is_ok() || reply.code() == Some(Code::UnknownQuery))
        {
            opened_queries.retain(|open| *open != id);
        }
    }
}

/// The longest request line a control connection takes, in bytes, its newline
/// aside; a `\r` before the newline counts.
const MAX_REQUEST_LINE: usize = 1024 * 1024;

/// What [`read_request_line`] found.
enum RequestLine {
    /// One line, without its line ending.
    Text(String),
    /// The line runs past [`MAX_REQUEST_LINE`]; the rest of it is unread.
    TooLong,
    /// The peer has sent all it will.
    End,
}

/// Read one request line of at most [`MAX_REQUEST_LINE`] bytes. `buf` holds
/// the part of the line read so far: a caller that drops this future keeps it
/// and passes it to the next call, so the line is still counted whole. It is
/// left empty by a complete line.
///
/// # Errors
///
/// A failed read, or `InvalidData` for a line that is not UTF-8.
async fn read_request_line<R>(reader: &mut R, buf: &mut Vec<u8>) -> std::io::Result<RequestLine>
where
    R: AsyncBufRead + Unpin,
{
    // One byte past the bound holds the newline of a line exactly at it.
    let limit = (MAX_REQUEST_LINE + 1).saturating_sub(buf.len());
    reader.take(limit as u64).read_until(b'\n', buf).await?;
    if buf.last() == Some(&b'\n') {
        buf.pop();
        if buf.last() == Some(&b'\r') {
            buf.pop();
        }
    } else if buf.len() > MAX_REQUEST_LINE {
        return Ok(RequestLine::TooLong);
    } else if buf.is_empty() {
        return Ok(RequestLine::End);
    }
    String::from_utf8(std::mem::take(buf))
        .map(RequestLine::Text)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

/// The request line a connection is to answer, or `None` when it takes no
/// more: the peer has sent all it will, the read failed, or the line is past
/// [`MAX_REQUEST_LINE`], which is refused on `write` first.
async fn line_to_answer<W>(read: std::io::Result<RequestLine>, write: &mut W) -> Option<String>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    match read {
        Ok(RequestLine::Text(line)) => Some(line),
        Ok(RequestLine::TooLong) => {
            let refusal = refuse(
                Code::BadRequest,
                format!("request line longer than {MAX_REQUEST_LINE} bytes"),
            );
            // The connection ends whether or not the peer takes this.
            let _ = write_reply(write, &refusal).await;
            None
        }
        Ok(RequestLine::End) | Err(_) => None,
    }
}

/// Serve one control connection over any byte transport: read newline-JSON
/// requests, dispatch each, write the reply line. Transport-agnostic — Unix
/// drives it with the two halves of a `UnixStream`, Windows with the two
/// halves of a `NamedPipeServer` — so the control vocabulary and its gating
/// live in exactly one place.
///
/// `peer` is the per-connection authorization decision (whether the peer
/// is the daemon's owner). It is computed once by the transport arm — Unix from
/// `SO_PEERCRED`, Windows from the connect-time owner-DACL — because it cannot
/// change over a connection's life. [`Route`] says which ops it gates and
/// which are answered here rather than by the actor. A line past
/// [`MAX_REQUEST_LINE`] is refused and ends the connection. When the
/// connection ends, if it had opened a client, an emergency teardown is
/// signalled.
async fn serve_connection<R, W>(
    read: R,
    mut write: W,
    peer: Peer,
    cmd_tx: mpsc::Sender<ServerCommand>,
    dm: Datamancer,
    hub: Arc<CredentialHub>,
    config_hub: Arc<crate::config_hub::ConfigHub>,
) where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut reader = BufReader::new(read);
    let mut partial_line = Vec::new();
    let mut opened_client: Option<OpenedClient> = None;
    let mut opened_queries: Vec<QueryId> = Vec::new();

    loop {
        let line = tokio::select! {
            // A request line already received is read before the end signal.
            biased;
            line = read_request_line(&mut reader, &mut partial_line) => line,
            by_the_daemon = ended(&mut opened_client) => {
                if by_the_daemon {
                    // In a drain that ran to its end its sink is flushed and
                    // dropped: nothing more reaches the peer, so the close
                    // tells it the stream is whole. A drain cut off at the
                    // exit deadline keeps no such order: a pump in
                    // mid-publish can still publish after this close.
                    break;
                }
                continue;
            }
        };
        let Some(line) = line_to_answer(line, &mut write).await else {
            break;
        };
        if line.trim().is_empty() {
            continue;
        }
        let reply = match serde_json::from_str::<Request>(&line) {
            Ok(request) => {
                if let Err(detail) = reject_unknown_keys(&line, &request) {
                    refuse(Code::BadRequest, detail)
                } else {
                    match Route::from(request) {
                        Route::Instruments { provider } => {
                            match dm.instrument_catalog(provider.as_ref()).await {
                                Ok(catalog) => Reply::from_instruments(catalog),
                                Err(e) => reply_from_library_error(&e),
                            }
                        }
                        Route::Capabilities { instruments } => {
                            dispatch_capabilities(&dm, &instruments).await
                        }
                        Route::GetConfig => config_hub.get_config().await,
                        Route::Owner(gated) => match gated.authorize(peer) {
                            Err(refusal) => *refusal,
                            Ok(OwnerOp::Credential(op)) => dispatch_credential_op(op, &hub).await,
                            Ok(OwnerOp::Config(op)) => dispatch_config_op(op, &config_hub).await,
                            Ok(OwnerOp::SetMode { mode }) => {
                                match config_hub.set_mode(mode).await {
                                    Ok(state) => Reply::switched(wire_switch(state)),
                                    Err(not_kept) => not_kept.into_reply(),
                                }
                            }
                            Ok(OwnerOp::CheckCredentials {
                                brokerage,
                                mode,
                                credentials,
                            }) => {
                                crate::key_check::check_credentials(
                                    brokerage,
                                    mode,
                                    credentials,
                                    &hub,
                                )
                                .await
                            }
                            Ok(OwnerOp::ProviderStatus) => {
                                crate::key_check::provider_status(&hub, &config_hub, &dm).await
                            }
                            Ok(OwnerOp::Shutdown) => {
                                match answer_shutdown(&cmd_tx, &mut write).await {
                                    std::ops::ControlFlow::Continue(()) => continue,
                                    std::ops::ControlFlow::Break(()) => break,
                                }
                            }
                        },
                        Route::Actor(request) => {
                            // The next line is read only once this reply is in, so a
                            // connection's requests are answered in the order sent.
                            let Some(reply) = ask_actor(
                                request,
                                &cmd_tx,
                                &mut opened_client,
                                &mut opened_queries,
                            )
                            .await
                            else {
                                break;
                            };
                            reply
                        }
                    }
                }
            }
            Err(e) => refuse(Code::BadRequest, format!("invalid request: {e}")),
        };
        if write_reply(&mut write, &reply).await.is_err() {
            break;
        }
    }

    let opened_client = opened_client.map(|opened| opened.key);
    emergency_teardown(&cmd_tx, opened_client, opened_queries).await;
}

/// Write `reply` to the peer as one line. An error means the whole line did
/// not go out and the connection can take no more.
async fn write_reply<W>(write: &mut W, reply: &Reply) -> std::io::Result<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    let mut buf = serde_json::to_vec(reply).map_err(std::io::Error::other)?;
    buf.push(b'\n');
    write.write_all(&buf).await
}

/// Put `request` to the actor and wait for its reply, folding the outcome
/// into the connection's teardown state. `None` once the actor is gone.
async fn ask_actor(
    request: ActorRequest,
    cmd_tx: &mpsc::Sender<ServerCommand>,
    opened_client: &mut Option<OpenedClient>,
    opened_queries: &mut Vec<QueryId>,
) -> Option<Reply> {
    let (teardown, ended) = TeardownArm::of(&request);
    let (tx, rx) = oneshot::channel();
    cmd_tx
        .send(ServerCommand::Request {
            request,
            reply: tx,
            ended,
        })
        .await
        .ok()?;
    let reply = rx.await.ok()?;
    teardown.apply(&reply, opened_client, opened_queries);
    Some(reply)
}

/// Wait until the client a connection opened is gone, forget it, and answer
/// whether the daemon ended it itself (see [`ClientEntry::ended`]). Pends
/// forever while the connection has no client open.
async fn ended(opened_client: &mut Option<OpenedClient>) -> bool {
    match opened_client {
        Some(opened) => {
            let by_the_daemon = (&mut opened.ended).await.is_err();
            *opened_client = None;
            by_the_daemon
        }
        None => std::future::pending().await,
    }
}

/// EOF emergency teardown for one control connection, sent however it
/// ended: abort whatever this connection leaves live — its client's stream
/// and any query it opened — so a dropped connection (e.g. a crashed
/// backtest) never keeps running unread, burning provider rate limit in the
/// client case or the query cap in the query case, and let the actor forget
/// a finished client this connection was the last to wait on.
async fn emergency_teardown(
    cmd_tx: &mpsc::Sender<ServerCommand>,
    opened_client: Option<ClientKey>,
    opened_queries: Vec<QueryId>,
) {
    let _ = cmd_tx
        .send(ServerCommand::Hangup {
            client: opened_client,
            queries: opened_queries,
        })
        .await;
}

/// Spawn the diagnostics ticker: assemble the snapshot on cadence and publish
/// it on both the diagnostics plane and the health plane (one snapshot feeds
/// both — the health view is stamped with the daemon version and credential
/// backend, same as the `ActorRequest::Health` dispatch arm). `snapshot()` is
/// async (the cache catalog does I/O); awaiting it here keeps the ticker off
/// the actor's critical path. Unix/macOS only — the ticker publishes on the
/// iceoryx2 planes, which do not exist on Windows (health rides WS instead).
#[cfg(not(windows))]
fn spawn_diagnostics(
    dm: Datamancer,
    publisher: Iceoryx2DiagnosticsPublisher,
    health_publisher: Iceoryx2HealthPublisher,
    stamp: Stamp,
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
                    let view = stamped_health_view(&snapshot, &stamp);
                    if let Err(e) = health_publisher.publish(&view) {
                        tracing::warn!(error = %e, "health publish failed");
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
    /// The web and WS drain steps end by here, half the budget.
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

/// The deadline of one bounded web or WS drain step: 5 s from now, or
/// `steps_deadline` if that comes first.
#[cfg(any(feature = "web-ui", feature = "ws"))]
fn step_deadline(steps_deadline: tokio::time::Instant) -> tokio::time::Instant {
    (tokio::time::Instant::now() + Duration::from_secs(5)).min(steps_deadline)
}

/// Run `drain_fut` to completion while still servicing `cmd_rx`: the accept
/// loop is aborted at the start of `drain`, but connection tasks already
/// spawned may still send a request. Reply `shutting_down` promptly so a
/// producer never blocks forever on its reply channel (which would otherwise
/// leave a wedged connection task and could stall a clean exit). Whatever is
/// still queued when the drain ends is answered too, so a shutdown that lost
/// a race with another is handed `shutting_down`; nothing waits for its
/// connection to write that, so a process ending at once can still close the
/// connection first. Returns `false` if `deadline` passed first.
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
        while let Ok(cmd) = cmd_rx.try_recv() {
            answer_late(cmd);
        }
    })
    .await;
    drained.is_ok()
}

/// Answer a command that reached the actor's channel after the actor loop
/// ended: a request or shutdown hears `shutting_down`; the rest have nothing
/// left to act on.
fn answer_late(cmd: ServerCommand) {
    match cmd {
        ServerCommand::Request { reply, .. } | ServerCommand::Shutdown { reply, .. } => {
            let _ = reply.send(refuse(Code::ShuttingDown, "daemon is shutting down"));
        }
        #[cfg(not(windows))]
        ServerCommand::Disconnect(_)
        | ServerCommand::PumpFailed(_)
        | ServerCommand::QueryFinished { .. } => {}
        // Queries were already aborted up front in `run`'s drain setup; a late
        // `Hangup` from a connection hitting EOF during drain has nothing
        // left to cancel.
        ServerCommand::Hangup { .. } => {}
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
mod tests {
    #[test]
    fn the_wire_switch_names_the_mode_and_where_it_came_from() {
        use crate::mode_file::ModeState;
        use datamancer_core::{ModeFrom, Switch};
        use datamancer_provider::Mode;
        for (state, mode, from) in [
            (ModeState::Chosen(Mode::Live), "live", ModeFrom::Chosen),
            (ModeState::Default, "paper", ModeFrom::Default),
            (ModeState::Unreadable, "paper", ModeFrom::Unreadable),
        ] {
            assert_eq!(super::wire_switch(state), Switch::standalone(mode, from));
        }
    }

    use super::*;
    use std::sync::atomic::AtomicUsize;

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
            "health publisher",
            &TransportError::StaleService("datamancer/health".to_string()),
        );
        let text = stale.to_string();
        assert!(text.contains("health publisher"), "{text}");
        assert!(text.contains("datamancer/health"), "{text}");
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

    /// A client opened with initial subscriptions has events before its
    /// consumer can attach, which is only after the reply. A consumer that
    /// attaches then resolves the pair's symbol and receives its events.
    #[cfg(not(windows))]
    #[tokio::test]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_consumer_attaching_after_the_open_reply_receives_the_pairs_events() {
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
        let pump = spawn_pump_after_attach(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink),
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

    /// A client closed before its consumer attaches does not wait out the
    /// attach grace: its pump stops waiting on the close and ends with its
    /// stream, well inside the close's own bound.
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
        let pump = spawn_pump_after_attach(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink),
            closed,
            no_tear_down(),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
        closing.send_replace(true);
        drop(tx);
        tokio::time::timeout(Duration::from_millis(500), pump)
            .await
            .expect("the pump ends without waiting out the attach grace")
            .expect("the pump did not panic");
    }

    /// A client opened with initial subscriptions has no command in flight
    /// once its consumer has attached: its pump stops watching the client's
    /// close when the attach wait ends, so an idle client is not taken for
    /// one with a command in flight while its pump runs on.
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
        entry.pump = spawn_pump_after_attach(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink),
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

    /// An opened client (every initial subscribe answered) whose consumer
    /// has not attached yet has no command in flight: its pump's attach
    /// wait is not counted as one.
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
        entry.pump = spawn_pump_after_attach(
            tokio_stream::wrappers::ReceiverStream::new(rx),
            Arc::clone(&sink),
            entry.closing.subscribe(),
            no_tear_down(),
        );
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
    #[cfg(not(windows))]
    struct FailingSink {
        cause: datamancer::traits::SinkFailure,
        publishes: std::sync::atomic::AtomicUsize,
    }

    #[cfg(not(windows))]
    impl FailingSink {
        fn new(cause: datamancer::traits::SinkFailure) -> Self {
            Self {
                cause,
                publishes: std::sync::atomic::AtomicUsize::new(0),
            }
        }
    }

    #[cfg(not(windows))]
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
    #[cfg(not(windows))]
    fn no_tear_down() -> TearDown {
        TearDown {
            key: ClientKey {
                name: "c".to_string(),
                service: "s".to_string(),
            },
            cmd_tx: mpsc::channel(1).0,
        }
    }

    #[cfg(not(windows))]
    fn one_trade() -> datamancer::MarketEvent {
        use datamancer::{Price, ProviderId, Quantity, Seq, Trade};

        datamancer::MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("fake"), "AAPL"),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(1),
            seq: Seq(1),
            price: Price::from_f64_round(1.0),
            size: Quantity::from_units(1),
        })
    }

    /// Run a pump over one event into a [`FailingSink`] to its end, and
    /// answer what it asked of the actor.
    #[cfg(not(windows))]
    async fn asked_by_a_failing_pump(
        events: impl futures::Stream<Item = datamancer::MarketEvent> + Send + Unpin + 'static,
        closing: bool,
    ) -> Option<ServerCommand> {
        let (cmd_tx, mut cmd_rx) = mpsc::channel(1);
        let (_closing, closed) = watch::channel(closing);
        let tear_down = TearDown {
            cmd_tx,
            ..no_tear_down()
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

        let asked = asked_by_a_failing_pump(events, false).await;

        let Some(ServerCommand::PumpFailed(key)) = asked else {
            panic!("the pump asked for no teardown");
        };
        assert_eq!(key, no_tear_down().key);
    }

    /// A pump whose stream ends, or whose client is already closing, asks
    /// for nothing.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_pump_that_ends_or_is_closing_asks_for_no_teardown() {
        let ended = asked_by_a_failing_pump(futures::stream::empty(), false).await;
        assert!(ended.is_none(), "a stream that ends");

        let closing = asked_by_a_failing_pump(futures::stream::iter([one_trade()]), true).await;
        assert!(closing.is_none(), "a client that is closing");
    }

    /// Put `request` to `server` and wait for its reply.
    #[cfg(not(windows))]
    async fn answer_of(server: &mut Server, request: ActorRequest) -> Reply {
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        let (reply, answer) = oneshot::channel();
        let _ = server
            .handle(
                ServerCommand::Request {
                    request,
                    reply,
                    ended: None,
                },
                &cmd_tx,
            )
            .await;
        tokio::time::timeout(Duration::from_secs(2), answer)
            .await
            .expect("answered in time")
            .expect("answered")
    }

    /// A client the daemon ended itself, its pump's sink having failed, is
    /// finished, not unknown, while the connection that opened it stays
    /// open: a request that names it hears `relink`, and its `close-client`
    /// answers `ok` and lets that connection go on without it. Once that
    /// connection is gone, the name is unknown again.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_client_the_daemon_ended_is_told_to_relink() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        let key = no_tear_down().key;
        let subscribe = || ActorRequest::Subscribe {
            client: key.name.clone(),
            spec: serde_json::from_str(r#"{"provider":"fake","symbol":"AAPL","kind":"trade"}"#)
                .expect("spec"),
        };
        let fail_pump = || async {
            let events = futures::stream::iter([one_trade()]).chain(futures::stream::pending());
            asked_by_a_failing_pump(events, false)
                .await
                .expect("the pump asks for a teardown")
        };
        let open = |server: &mut Server| open_ready_client(server, &key.name, &key.service);

        let mut gone = open(&mut server);
        let _ = server.handle(fail_pump().await, &cmd_tx).await;

        let subscribed = answer_of(&mut server, subscribe()).await;
        assert_eq!(
            subscribed.code(),
            Some(Code::SessionClosed),
            "{subscribed:?}"
        );
        assert_eq!(
            subscribed.verdict(),
            Some(Verdict::Relink),
            "{subscribed:?}"
        );
        assert!(
            matches!(gone.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "the connection is neither closed nor told the client is gone"
        );
        let closed = answer_of(
            &mut server,
            ActorRequest::CloseClient {
                client: key.name.clone(),
            },
        )
        .await;
        assert!(closed.is_ok(), "{closed:?}");
        assert!(
            gone.try_recv().is_ok(),
            "the connection goes on without the client"
        );
        let again = answer_of(&mut server, subscribe()).await;
        assert_eq!(again.code(), Some(Code::UnknownClient), "{again:?}");

        let gone = open(&mut server);
        let _ = server.handle(fail_pump().await, &cmd_tx).await;
        drop(gone);
        let after = answer_of(&mut server, subscribe()).await;
        assert_eq!(after.code(), Some(Code::UnknownClient), "{after:?}");
        assert_eq!(after.verdict(), Some(Verdict::Refused), "{after:?}");
    }

    /// A finished client is forgotten when the connection that waited on it
    /// ends, whatever else that connection did: here each one opens a second
    /// client after the daemon ended its first, closes it with
    /// `close-client`, and hangs up with no client open. Its hang-up alone
    /// prunes the entry, so there are never more entries than connections.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_finished_client_is_forgotten_when_its_connection_ends() {
        let dir = tempfile::tempdir().expect("tempdir");
        let dm = Datamancer::builder().build().expect("build");
        let mut server = test_server(dm, dir.path());
        let (cmd_tx, _cmd_rx) = mpsc::channel(4);
        // Three connections each open a client whose pump's sink fails.
        let mut waiting = Vec::new();
        for round in 0..3 {
            let failed = format!("failed-{round}");
            let gone_failed = open_ready_client(&mut server, &failed, &format!("s-{failed}"));
            let _ = server
                .handle(
                    ServerCommand::PumpFailed(ClientKey {
                        name: failed.clone(),
                        service: format!("s-{failed}"),
                    }),
                    &cmd_tx,
                )
                .await;
            waiting.push(gone_failed);
        }
        for (round, gone_failed) in waiting.into_iter().enumerate() {
            let other = format!("other-{round}");
            // It opens `other`: `apply` replaces its `opened_client`,
            // dropping the receiver of `failed`.
            let mut gone_other = open_ready_client(&mut server, &other, &format!("s-{other}"));
            drop(gone_failed);
            // It closes `other`: its `ended` resolves `Ok`, `opened_client`
            // becomes `None`.
            let closed = answer_of(&mut server, ActorRequest::CloseClient { client: other }).await;
            assert!(closed.is_ok(), "{closed:?}");
            assert!(gone_other.try_recv().is_ok());
            // It hangs up with no client open, as `emergency_teardown`
            // tells it.
            drop(gone_other);
            let _ = server
                .handle(
                    ServerCommand::Hangup {
                        client: None,
                        queries: Vec::new(),
                    },
                    &cmd_tx,
                )
                .await;
        }
        assert!(
            server.finished.is_empty(),
            "{} finished entries held with no connection open",
            server.finished.len()
        );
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
    #[cfg(not(windows))]
    #[derive(Default)]
    struct RecordingSink(std::sync::Mutex<Vec<datamancer::MarketEvent>>);

    #[cfg(not(windows))]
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

        let stream = futures::stream::iter([Ok(one_trade()), Err(failure)]);
        let outcome = publish_query(stream, &sink, 7).await;

        assert_eq!(outcome, QueryOutcome::FetchFailed);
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

    fn closing_entry(sink: Arc<dyn EventSink>) -> ClientEntry {
        ClientEntry {
            name: "closing".to_string(),
            session: None,
            sink,
            pump: tokio::spawn(async {}),
            service: "service".to_string(),
            closing: watch::channel(false).0,
            commands: CommandCount::default(),
            opened: Arc::new(AtomicBool::new(true)),
            reclaimed: false,
            ended: None,
        }
    }

    /// Insert a connected client named `name` on `service` whose sink is
    /// ready, returning the receiver its connection waits on.
    #[cfg(not(windows))]
    fn open_ready_client(server: &mut Server, name: &str, service: &str) -> oneshot::Receiver<()> {
        let (mut entry, gone) = connected_entry(Arc::new(ReadySink));
        entry.name = name.to_string();
        entry.service = service.to_string();
        server.clients.insert(name.to_string(), entry);
        gone
    }

    /// [`closing_entry`] opened by a connection, and what that connection
    /// waits on to learn the client is gone.
    fn connected_entry(sink: Arc<dyn EventSink>) -> (ClientEntry, oneshot::Receiver<()>) {
        let (ended, gone) = oneshot::channel();
        let mut entry = closing_entry(sink);
        entry.ended = Some(ended);
        (entry, gone)
    }

    /// Run the shutdown drain over `entry` alone, its closes under `close_limit`.
    fn spawn_drain_of(entry: ClientEntry, close_limit: Duration) -> JoinHandle<()> {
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

    /// A client closed while its subscribe waits for its provider, whose
    /// consumer has stopped reading, does not hold up the anchor drop or the
    /// first tap-log flush. Its teardown still waits for that consumer when
    /// the drain takes it back, with no command in flight, and the drain
    /// closes it beside the clients the first flush waits for.
    #[cfg(all(not(windows), feature = "scripted-provider"))]
    #[tokio::test]
    async fn a_client_closed_mid_subscribe_does_not_hold_up_the_first_tap_log_flush() {
        use crate::scripted::{ScriptedProvider, ScriptedSettings};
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

        // A provider whose connect takes a minute.
        let settings = ScriptedSettings {
            connect_delay_ms: 60_000,
            ..ScriptedSettings::default()
        };
        let dm = Datamancer::builder()
            .provider(Box::new(ScriptedProvider::new(
                datamancer::SettingsSource::Static(settings),
            )))
            .build()
            .expect("datamancer");

        // The client, as `open_client` builds it, with one subscribe in flight.
        let session = dm.client_session();
        let stream = session.take_events().await.expect("stream");
        // Its consumer never takes the pair's first state.
        let sink: Arc<dyn EventSink> = Arc::new(HungSink);
        let (closing, closed) = watch::channel(false);
        let pump = spawn_pump(stream, sink.clone(), closed, no_tear_down());
        let mut entry = ClientEntry {
            name: "closing".to_string(),
            session: None,
            sink,
            pump,
            service: "service".to_string(),
            closing,
            commands: CommandCount::default(),
            opened: Arc::new(AtomicBool::new(true)),
            reclaimed: false,
            ended: None,
        };
        let spec: SubscriptionSpec =
            serde_json::from_str(r#"{"provider":"scripted","symbol":"AAPL","kind":"trade"}"#)
                .expect("spec");
        let in_flight = entry
            .queue_subscribe(&session, &spec)
            .expect("the session takes the subscribe");
        entry.session = Some(session);
        let answer = tokio::spawn(in_flight.answer());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(entry.closes_beside_flush(), "the subscribe is in flight");

        // `close-client`, exactly as `teardown_client` does it.
        entry.closing.send_replace(true);
        let closing = ClosingClient::start(entry);
        assert!(
            answer.await.expect("answer task").is_none(),
            "the subscribe answers session_closed"
        );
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

    /// The web and WS steps, which share one deadline, leave the drain at
    /// least half of `shutdown_timeout`.
    #[cfg(any(feature = "web-ui", feature = "ws"))]
    #[test]
    fn the_web_and_ws_steps_leave_the_drain_half_the_budget() {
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
        let (_cmd_tx, mut cmd_rx) = mpsc::channel(1);
        let started = tokio::time::Instant::now();
        assert!(
            !drain_servicing_late_requests(std::future::pending(), &mut cmd_rx, exit_deadline)
                .await,
            "a drain that never finishes runs out of time"
        );
        let took = started.elapsed();
        assert!(took < Duration::from_millis(1200), "the drain ran {took:?}");
    }

    /// Serve one in-memory connection.
    fn spawn_connection(
        peer: Peer,
    ) -> (
        tokio::io::DuplexStream,
        JoinHandle<()>,
        mpsc::Receiver<ServerCommand>,
        tempfile::TempDir,
    ) {
        let dm = Datamancer::builder()
            .build()
            .expect("build provider-less datamancer");
        let (cmd_tx, cmd_rx) = mpsc::channel::<ServerCommand>(4);
        let dir = tempfile::tempdir().expect("tempdir");
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.path().join("creds.json")),
        ));
        let (hub, _sources) =
            CredentialHub::with_store(store, &[datamancer::providers::alpaca::PROVIDER_ID]);
        let (config_hub, _seeds) = crate::config_hub::ConfigHub::bootstrap(
            Config::parse("").expect("empty config parses to defaults"),
            dir.path().join("config.toml"),
            crate::mode_file::ModeFile::in_dir(dir.path()),
        );
        let (client, server) = tokio::io::duplex(8192);
        let (s_read, s_write) = tokio::io::split(server);
        let task = tokio::spawn(serve_connection(
            s_read,
            s_write,
            peer,
            cmd_tx,
            dm,
            Arc::new(hub),
            config_hub,
        ));
        (client, task, cmd_rx, dir)
    }

    async fn runtime_for(config: &Config) -> (Datamancer, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_hub, seeds) = crate::config_hub::ConfigHub::bootstrap(
            config.clone(),
            dir.path().join("config.toml"),
            crate::mode_file::ModeFile::in_dir(dir.path()),
        );
        let dm = config
            .clone()
            .build_runtime(&std::collections::HashMap::new(), seeds)
            .await
            .expect("runtime")
            .datamancer;
        (dm, dir)
    }

    /// A cache whose catalog read waits until `release` is notified.
    struct BlockingCatalogCache {
        release: Arc<tokio::sync::Notify>,
        reads: Arc<AtomicUsize>,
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
    fn test_server(dm: Datamancer, dir: &std::path::Path) -> Server {
        let config = Config::parse("").expect("empty config parses to defaults");
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.join("creds.json")),
        ));
        let (hub, _sources) =
            CredentialHub::with_store(store, &[datamancer::providers::alpaca::PROVIDER_ID]);
        let (config_hub, _seeds) = crate::config_hub::ConfigHub::bootstrap(
            config.clone(),
            dir.join("config.toml"),
            crate::mode_file::ModeFile::in_dir(dir),
        );
        Server {
            dm,
            #[cfg(not(windows))]
            node: create_node().expect("node"),
            tap_log: None,
            anchors: Vec::new(),
            clients: HashMap::new(),
            finished: HashMap::new(),
            closing: Vec::new(),
            #[cfg(feature = "ws")]
            ws_sessions: crate::ws::WsSessions::default(),
            snapshot_waiters: SnapshotWaiters::default(),
            #[cfg(not(windows))]
            queries: HashMap::new(),
            #[cfg(not(windows))]
            max_queries: 1,
            #[cfg(not(windows))]
            query_persistence: datamancer::PersistenceOptions::none(),
            #[cfg(not(windows))]
            next_client_id: 0,
            #[cfg(not(windows))]
            service_prefix: effective_service_prefix("datamancerd-test").expect("prefix"),
            #[cfg(not(windows))]
            max_clients: 1,
            admin_socket: dir.join("admin.sock"),
            shutdown_timeout: Duration::from_secs(1),
            diag_interval: Duration::from_secs(1),
            #[cfg(feature = "web-ui")]
            web: None,
            #[cfg(feature = "ws")]
            ws: None,
            hub: Arc::new(hub),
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
                    ended: None,
                },
                &cmd_tx,
            )
            .await;
        let pong = ping_rx.await.expect("ping answered");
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
        let (config_hub, _seeds) = crate::config_hub::ConfigHub::bootstrap(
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
                reads: Arc::default(),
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
                    ended: None,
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
                    ended: None,
                },
                &cmd_tx,
            )
            .await;
        let pong = ping_rx.await.expect("ping answered");
        assert!(pong.is_ok(), "{pong:?}");

        release.notify_one();
        let snapshot = tokio::time::timeout(Duration::from_secs(5), snapshot_rx)
            .await
            .expect("snapshot answered once the catalog returns")
            .expect("reply sent");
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
            written_tx
                .write(&mut tokio::io::sink(), &Reply::ok())
                .await
                .expect("write to a sink");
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
            })
            .await
            .expect("queue the shutdown");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        assert!(drain_servicing_late_requests(std::future::ready(()), &mut cmd_rx, deadline).await);
        drop(cmd_rx);
        let answer = reply_rx.await.expect("the queued shutdown is answered");
        assert_eq!(answer.code(), Some(Code::ShuttingDown), "{answer:?}");
    }

    /// The actor answers a shutdown and stops, handing `run` the asker's
    /// report that the reply is written, for `run` to wait on before the drain.
    #[tokio::test]
    async fn the_actor_answers_a_shutdown_and_stops_with_the_askers_report() {
        let dm = Datamancer::builder().build().expect("build");
        let dir = tempfile::tempdir().expect("tempdir");
        let mut server = test_server(dm, dir.path());
        let (cmd_tx, _cmd_rx) = mpsc::channel::<ServerCommand>(4);
        let (reply_tx, reply_rx) = oneshot::channel();
        let (written_tx, written_rx) = AwaitReplyWritten::pair();

        let flow = server
            .handle(
                ServerCommand::Shutdown {
                    reply: reply_tx,
                    written: written_rx,
                },
                &cmd_tx,
            )
            .await;

        let std::ops::ControlFlow::Break(written) = flow else {
            panic!("the actor went on after a shutdown");
        };
        let answer = reply_rx.await.expect("the shutdown is answered");
        assert!(answer.is_ok(), "{answer:?}");
        written_tx
            .write(&mut tokio::io::sink(), &answer)
            .await
            .expect("write to a sink");
        let far = tokio::time::Instant::now() + Duration::from_secs(5);
        assert_eq!(written.until(far).await, ReplyWrite::Written);
    }

    /// The report is made only once the whole reply line is out: while the
    /// peer has not read enough for the line to fit, `run` hears nothing.
    #[tokio::test]
    async fn a_shutdown_reply_is_reported_only_once_the_whole_line_is_out() {
        use futures::FutureExt as _;

        let (written_tx, written) = AwaitReplyWritten::pair();
        let (mut peer, mut ours) = tokio::io::duplex(4);
        let reply = Reply::ok();
        let mut write = Box::pin(written_tx.write(&mut ours, &reply));
        assert!(
            (&mut write).now_or_never().is_none(),
            "the line overfills the pipe"
        );
        assert_eq!(
            written.until(tokio::time::Instant::now()).await,
            ReplyWrite::TimedOut,
            "reported written with the line only partly out"
        );
        let mut lines = BufReader::new(&mut peer).lines();
        let (line, sent) = tokio::join!(lines.next_line(), write);
        sent.expect("the line goes out once the peer reads");
        line.expect("read").expect("the whole reply line");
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
                        ended: None,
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
            let snapshot = tokio::time::timeout(Duration::from_secs(5), answer)
                .await
                .expect("every waiting snapshot answered by the one read")
                .expect("reply sent");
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
        let (client, task, _cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let line = vec![b'a'; MAX_REQUEST_LINE + 1];
        tokio::time::timeout(Duration::from_secs(5), c_write.write_all(&line))
            .await
            .expect("the line is read")
            .expect("write request");
        let reply = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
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
        let next = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
            .await
            .expect("the connection ends");
        assert!(matches!(next, Ok(None)), "{next:?}");
        task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn a_long_request_line_under_the_bound_is_read() {
        let (client, task, _cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let mut sent = vec![b' '; MAX_REQUEST_LINE - 1];
        sent.push(b'\n');
        sent.extend_from_slice(
            br#"{"op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL "}]}"#,
        );
        sent.push(b'\n');
        tokio::time::timeout(Duration::from_secs(5), c_write.write_all(&sent))
            .await
            .expect("both lines are read")
            .expect("write requests");
        let reply = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
            .await
            .expect("the line after a long blank one is answered")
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
        drop(c_write);
        drop(replies);
        task.await.expect("serve_connection task joins");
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
        assert!(matches!(line, RequestLine::TooLong));
    }

    /// A `capabilities` symbol with outer whitespace fails the request's
    /// decode on the connection, answered `bad_request` naming the symbol.
    #[tokio::test]
    async fn a_capabilities_symbol_with_outer_whitespace_is_bad_request() {
        let (client, task, _cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let line =
            r#"{"op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL "}]}"#;
        c_write
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("write request");
        let reply = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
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
        drop(c_write);
        drop(replies);
        task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn a_subscribe_with_an_untrimmed_symbol_is_bad_request() {
        let (client, task, _cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let line = r#"{"op":"subscribe","client":"exec-1","provider":"alpaca","symbol":"AAPL ","kind":"trade"}"#;
        c_write
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("write request");
        let reply = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
            .await
            .expect("an untrimmed symbol is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest));
        drop(c_write);
        drop(replies);
        task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn a_subscribe_carrying_asset_class_is_bad_request() {
        let (client, task, _cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let line = r#"{"op":"subscribe","client":"exec-1","provider":"alpaca","asset_class":"equity","symbol":"AAPL","kind":"trade"}"#;
        c_write
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("write request");
        let reply = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
            .await
            .expect("a subscribe with asset_class is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest));
        let detail = reply.message().unwrap_or_default();
        assert!(detail.contains("asset_class"), "{detail}");
        drop(c_write);
        drop(replies);
        task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn a_subscribe_naming_an_invalid_provider_is_bad_request() {
        let (client, task, _cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let line = r#"{"op":"subscribe","client":"exec-1","provider":"Alpaca","symbol":"AAPL","kind":"trade"}"#;
        c_write
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("write request");
        let reply = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
            .await
            .expect("an invalid provider is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest));
        drop(c_write);
        drop(replies);
        task.await.expect("serve_connection task joins");
    }

    /// The admin ops carry a typed provider id, so a malformed one fails the
    /// request's decode and is answered `bad_request`, not `unknown_provider`.
    #[tokio::test]
    async fn a_set_credentials_naming_a_malformed_provider_is_bad_request() {
        let (client, task, _cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let line = r#"{"op":"set-credentials","provider":"Alpaca","credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}}"#;
        c_write
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("write request");
        let reply = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
            .await
            .expect("a malformed provider is answered")
            .expect("read reply")
            .expect("reply line present");
        let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
        assert_eq!(reply.code(), Some(Code::BadRequest), "{reply:?}");
        drop(c_write);
        drop(replies);
        task.await.expect("serve_connection task joins");
    }

    #[tokio::test]
    async fn serve_connection_answers_a_disagreeing_scope_pair_bad_request() {
        let (client, task, mut cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();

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
                r#"{{"op":"subscribe","client":"exec-1","provider":"alpaca","symbol":"AAPL","kind":"trade",{fields}}}"#
            );
            c_write
                .write_all(format!("{line}\n").as_bytes())
                .await
                .expect("write request");
            let reply = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
                .await
                .expect("a refused pair is answered")
                .expect("read reply")
                .expect("reply line present");
            let reply: Reply = serde_json::from_str(&reply).expect("parse reply");
            assert_eq!(reply.code(), Some(Code::BadRequest));
            let detail = reply.message().expect("message");
            assert!(detail.contains(message), "{detail}");
        }

        drop(c_write);
        drop(replies);
        task.await.expect("serve_connection task joins");
        assert!(
            !reached_actor(&mut cmd_rx),
            "a frame that does not parse never reaches the actor"
        );
    }

    /// Whether anything but the connection's hang-up with nothing to tear
    /// down reached the actor's command channel. Call once the connection's
    /// task has joined.
    fn reached_actor(cmd_rx: &mut mpsc::Receiver<ServerCommand>) -> bool {
        std::iter::from_fn(|| cmd_rx.try_recv().ok()).any(|cmd| {
            !matches!(
                cmd,
                ServerCommand::Hangup { client: None, ref queries } if queries.is_empty()
            )
        })
    }

    /// A connection's EOF tears down the client it opened, naming the
    /// service its `open-client` was answered with, so a later client opened
    /// under that name is not torn down.
    #[tokio::test]
    async fn serve_connection_eof_names_the_opened_clients_service() {
        let (client, task, mut cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        // Held as the client's entry would hold it: the client stays open.
        let _entry_holds = open_exec_1(&mut c_write, &mut replies, &mut cmd_rx).await;

        drop(c_write);
        drop(replies);
        task.await.expect("serve_connection task joins");
        match cmd_rx.recv().await {
            Some(ServerCommand::Hangup {
                client:
                    Some(ClientKey {
                        name: client,
                        service,
                    }),
                ..
            }) => {
                assert_eq!(client, "exec-1");
                assert_eq!(service, "svc-1");
            }
            _ => panic!("EOF names no client to tear down"),
        }
    }

    /// Open client `exec-1` over `c_write`, answering as the actor would,
    /// and hand back the sender its entry would hold.
    async fn open_exec_1(
        c_write: &mut (impl tokio::io::AsyncWrite + Unpin),
        replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
        cmd_rx: &mut mpsc::Receiver<ServerCommand>,
    ) -> oneshot::Sender<()> {
        c_write
            .write_all(b"{\"op\":\"open-client\",\"client\":\"exec-1\"}\n")
            .await
            .expect("write request");
        let Some(ServerCommand::Request {
            request,
            reply,
            ended,
        }) = cmd_rx.recv().await
        else {
            panic!("open-client reaches the actor");
        };
        assert!(matches!(request, ActorRequest::OpenClient { .. }));
        reply
            .send(Reply::from_service("svc-1".to_string()))
            .expect("connection waits for the reply");
        replies
            .next_line()
            .await
            .expect("read reply")
            .expect("reply line present");
        ended.expect("an open-client carries the sender for its entry")
    }

    /// Once the entry of the client a connection opened is dropped, the
    /// daemon closes that connection, with the peer still connected.
    #[tokio::test]
    async fn serve_connection_closes_once_its_clients_entry_is_dropped() {
        let (client, task, mut cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let entry_holds = open_exec_1(&mut c_write, &mut replies, &mut cmd_rx).await;

        let still_open = tokio::time::timeout(Duration::from_millis(50), replies.next_line()).await;
        assert!(still_open.is_err(), "closed while the client was open");

        drop(entry_holds);

        let closed = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
            .await
            .expect("the daemon closes the connection")
            .expect("a clean close");
        assert_eq!(closed, None);
        task.await.expect("serve_connection task joins");
        assert!(
            !reached_actor(&mut cmd_rx),
            "a teardown was asked for a client already gone"
        );
    }

    /// A connection answers a shutdown and only then tells the actor the
    /// reply is written, so the drain, which may close the connection or end
    /// the process, cannot overtake the reply.
    #[tokio::test]
    async fn a_connection_reports_its_shutdown_reply_written() {
        use futures::FutureExt as _;

        let (client, _task, mut cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        c_write
            .write_all(b"{\"op\":\"shutdown\"}\n")
            .await
            .expect("send shutdown");
        let Some(ServerCommand::Shutdown { reply, written }) = cmd_rx.recv().await else {
            panic!("the shutdown reaches the actor as a shutdown");
        };
        reply
            .send(Reply::ok())
            .expect("the connection waits for the reply");
        let far = tokio::time::Instant::now() + Duration::from_secs(5);
        assert_eq!(written.until(far).await, ReplyWrite::Written);
        let line = replies
            .next_line()
            .now_or_never()
            .expect("the reply is already written when the report arrives")
            .expect("read reply")
            .expect("reply line present");
        let answer: Reply = serde_json::from_str(&line).expect("reply parses");
        assert!(answer.is_ok(), "{answer:?}");
    }

    /// A connection whose client was closed because someone asked stays
    /// open: it may hold queries, or open another client.
    #[tokio::test]
    async fn a_connection_stays_open_when_its_client_was_closed_by_request() {
        let (client, _task, mut cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let entry_holds = open_exec_1(&mut c_write, &mut replies, &mut cmd_rx).await;

        // As `teardown_client` does it.
        entry_holds.send(()).expect("the connection waits to hear");
        // Let the connection hear it while no request waits.
        tokio::time::sleep(Duration::from_millis(50)).await;

        c_write
            .write_all(b"{\"op\":\"ping\"}\n")
            .await
            .expect("the connection still takes requests");
        let Some(ServerCommand::Request { request, .. }) = cmd_rx.recv().await else {
            panic!("the ping reaches the actor");
        };
        assert!(matches!(request, ActorRequest::Ping));
    }

    /// Opens client `name` over `c_write`, the actor answering with
    /// `service`; hands back the sender the client's entry would hold.
    async fn open_client_named(
        name: &str,
        service: &str,
        c_write: &mut (impl tokio::io::AsyncWrite + Unpin),
        replies: &mut tokio::io::Lines<impl tokio::io::AsyncBufRead + Unpin>,
        cmd_rx: &mut mpsc::Receiver<ServerCommand>,
    ) -> oneshot::Sender<()> {
        c_write
            .write_all(format!("{{\"op\":\"open-client\",\"client\":\"{name}\"}}\n").as_bytes())
            .await
            .expect("write request");
        let Some(ServerCommand::Request { reply, ended, .. }) = cmd_rx.recv().await else {
            panic!("open-client reaches the actor");
        };
        reply
            .send(Reply::from_service(service.to_string()))
            .expect("connection waits for the reply");
        replies
            .next_line()
            .await
            .expect("read reply")
            .expect("reply line present");
        ended.expect("an open-client carries the sender for its entry")
    }

    /// A connection that opened two clients stays open when the daemon ends
    /// the earlier one, closes for the later one, and asks for no teardown.
    #[tokio::test]
    async fn a_connection_with_two_clients_closes_for_the_last_one_only() {
        let (client, task, mut cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut replies = BufReader::new(c_read).lines();
        let first = open_client_named("a", "svc-a", &mut c_write, &mut replies, &mut cmd_rx).await;
        let second = open_client_named("b", "svc-b", &mut c_write, &mut replies, &mut cmd_rx).await;

        drop(first);
        let still_open =
            tokio::time::timeout(Duration::from_millis(100), replies.next_line()).await;
        assert!(still_open.is_err(), "closed for the earlier client");

        drop(second);
        let closed = tokio::time::timeout(Duration::from_secs(5), replies.next_line())
            .await
            .expect("the daemon closes the connection for its last client")
            .expect("a clean close");
        assert_eq!(closed, None);
        task.await.expect("serve_connection task joins");
        assert!(
            !reached_actor(&mut cmd_rx),
            "a teardown was asked for a client already gone"
        );
    }

    /// A sink whose flush waits to be let through.
    struct GatedSink(tokio::sync::Notify);

    #[async_trait]
    impl EventSink for GatedSink {
        async fn publish(&self, _: datamancer::MarketEvent) -> datamancer::traits::PublishOutcome {
            datamancer::traits::PublishOutcome::Delivered
        }

        async fn flush(&self) -> datamancer::Result<()> {
            self.0.notified().await;
            Ok(())
        }
    }

    /// The shutdown drain lets a client's connection close only after the
    /// client's sink is flushed. That the sink is dropped first as well is
    /// `shutdown_drain_order`'s to show: here the two drops have nothing
    /// between them for this test to see.
    #[tokio::test]
    async fn the_drain_closes_a_clients_connection_only_after_its_sink_is_flushed() {
        let gated = Arc::new(GatedSink(tokio::sync::Notify::new()));
        let sink: Arc<dyn EventSink> = gated.clone();
        let released = Arc::downgrade(&sink);
        let (entry, mut gone) = connected_entry(sink);

        let draining = spawn_drain_of(entry, Duration::from_secs(5));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            matches!(gone.try_recv(), Err(oneshot::error::TryRecvError::Empty)),
            "the connection was let go before the flush ended"
        );

        gated.0.notify_one();
        drop(gated);
        assert!(
            (&mut gone).await.is_err(),
            "the drain ends a client itself, so its connection closes"
        );
        assert!(
            released.upgrade().is_none(),
            "the connection was let go while the sink was still held"
        );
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
        let (mut entry, gone) = connected_entry(Arc::clone(&sink));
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

        assert!(gone.await.is_err(), "the drain ends the client itself");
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
        let (mut entry, gone) = connected_entry(Arc::clone(&sink));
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
        assert!(
            gone.await.is_err(),
            "the cut-off drain lets go of the connection"
        );
        assert!(
            closing_published.load(Ordering::SeqCst),
            "the closes had published SessionClosing before the cut-off"
        );
    }

    /// A `close-client` tells the opening connection to stay open.
    #[cfg(not(windows))]
    #[tokio::test]
    async fn a_close_client_leaves_the_opening_connection_open() {
        let dm = Datamancer::builder().build().expect("build");
        let dir = tempfile::tempdir().expect("tempdir");
        let mut server = test_server(dm, dir.path());
        let (entry, gone) = connected_entry(Arc::new(ReadySink));
        server.clients.insert("closing".to_string(), entry);

        server.teardown_client("closing");

        assert_eq!(gone.await, Ok(()));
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
    fn owner_only_requests() -> [(&'static str, Request); 9] {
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
        ]
    }

    /// Send each request on one connection and return its replies, in order,
    /// and whether anything but its hang-up reached the actor's command
    /// channel. A request
    /// the actor would answer gets no reply here, since no actor runs, so each
    /// read is bounded: a mis-route fails rather than hangs.
    async fn exchange(peer: Peer, requests: &[Request]) -> (Vec<serde_json::Value>, bool) {
        let (client, task, mut cmd_rx, _dir) = spawn_connection(peer);
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut lines = BufReader::new(c_read).lines();
        let mut replies = Vec::new();
        for request in requests {
            let mut line = serde_json::to_string(request).expect("serialize request");
            line.push('\n');
            c_write
                .write_all(line.as_bytes())
                .await
                .expect("write request");
            let reply = tokio::time::timeout(Duration::from_secs(5), lines.next_line())
                .await
                .unwrap_or_else(|_| panic!("no reply to {request:?}: did it reach the actor?"))
                .expect("read reply")
                .expect("reply line present");
            replies.push(serde_json::from_str(&reply).expect("parse reply"));
        }
        drop(c_write);
        drop(lines);
        task.await.expect("serve_connection task joins");
        (replies, reached_actor(&mut cmd_rx))
    }

    /// Read a control line as the connection loop does: decode, then refuse
    /// an unknown top-level key.
    fn read_request(line: &str) -> std::result::Result<Request, String> {
        let request: Request = serde_json::from_str(line).map_err(|e| e.to_string())?;
        reject_unknown_keys(line, &request)?;
        Ok(request)
    }

    /// The owner's credential and config ops pass the gate, each reaches its
    /// own handler (seen in a reply only that handler gives), and none goes
    /// to the actor.
    #[tokio::test]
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
        ] = &replies[..]
        else {
            panic!("eleven replies expected: {replies:?}");
        };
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
        let request: Request = serde_json::from_str(line).expect("parse");
        assert!(
            reject_unknown_keys(line, &request).is_ok(),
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

    #[cfg(not(windows))]
    #[test]
    fn an_initial_subscription_that_is_not_live_is_refused() {
        let live: SubscriptionSpec =
            serde_json::from_str(r#"{"provider":"alpaca","symbol":"AAPL","kind":"trade"}"#)
                .expect("parse");
        let unseeded = live.clone().without_seed();
        assert!(validate_initial_subscriptions(&[live.clone(), unseeded]).is_none());

        let backfill = live.clone().with_backfill_from(Timestamp(7));
        let reply = validate_initial_subscriptions(&[live, backfill]).expect("refused");
        assert_eq!(reply.code(), Some(Code::BadRequest));
    }

    #[test]
    fn reject_unknown_keys_accepts_a_live_backfill_frame() {
        let line = r#"{"op":"subscribe","client":"exec-1","provider":"alpaca","symbol":"AAPL","kind":"trade","scope":"live_backfill","backfill_from":7}"#;
        let request: Request = serde_json::from_str(line).expect("parse");
        assert!(reject_unknown_keys(line, &request).is_ok());
    }

    #[test]
    fn reject_unknown_keys_reads_a_null_backfill_from_as_absent() {
        let line = r#"{"op":"subscribe","client":"exec-1","provider":"alpaca","symbol":"AAPL","kind":"trade","scope":"live","backfill_from":null}"#;
        let request: Request = serde_json::from_str(line).expect("parse");
        assert!(
            reject_unknown_keys(line, &request).is_ok(),
            "`backfill_from: null` is the absent form, not an unknown field"
        );
        let bogus = r#"{"op":"subscribe","client":"exec-1","provider":"alpaca","symbol":"AAPL","kind":"trade","backfill_from":null,"bogus":1}"#;
        assert!(read_request(bogus).is_err());
    }

    #[test]
    fn reject_unknown_keys_refuses_a_null_valued_key_the_request_does_not_declare() {
        for line in [
            r#"{"op":"ping","bogus":null}"#,
            r#"{"op":"ping","backfill_from":null}"#,
            r#"{"op":"configure-provider","provider":"alpaca","acount_type":null}"#,
            r#"{"op":"subscribe","client":"exec-1","provider":"alpaca","symbol":"AAPL","kind":"trade","backfil_from":null}"#,
        ] {
            assert!(read_request(line).is_err(), "{line}");
        }
    }

    #[test]
    fn reject_unknown_keys_accepts_seed_under_live_in_every_spelling() {
        for seed in ["true", "false", "null"] {
            let line = format!(
                r#"{{"op":"subscribe","client":"exec-1","provider":"alpaca","symbol":"AAPL","kind":"trade","scope":"live","seed":{seed}}}"#
            );
            let request: Request = serde_json::from_str(&line).expect("parse");
            assert!(reject_unknown_keys(&line, &request).is_ok(), "{line}");
        }
    }

    #[test]
    fn an_unknown_key_in_a_subscriptions_element_is_refused() {
        let element = r#"{"provider":"alpaca","symbol":"AAPL","kind":"trade""#;
        for (extra, ok) in [
            ("", true),
            (r#","seed":true"#, true),
            (r#","seed":false"#, true),
            (r#","backfill_from":null"#, true),
            (r#","sed":false"#, false),
        ] {
            let line = format!(
                r#"{{"op":"open-client","client":"exec-1","subscriptions":[{element}}},{element}{extra}}}]}}"#
            );
            let result = read_request(&line);
            assert_eq!(result.is_ok(), ok, "{line}: {result:?}");
        }
    }

    #[test]
    fn reject_unknown_keys_refuses_a_seed_off_a_subscribe() {
        let line = r#"{"op":"ping","seed":true}"#;
        let request: Request = serde_json::from_str(line).expect("parse");
        assert!(reject_unknown_keys(line, &request).is_err());
    }

    /// A `check-credentials` line whose credentials do not decode is
    /// refused as `bad_request` naming what was wrong, never quoting the
    /// value.
    #[tokio::test]
    async fn a_malformed_credential_is_refused_without_its_value() {
        let (client, _task, _cmd_rx, _dir) = spawn_connection(Peer::owner());
        let (c_read, mut c_write) = tokio::io::split(client);
        let mut lines = BufReader::new(c_read).lines();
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
            c_write
                .write_all(format!("{line}\n").as_bytes())
                .await
                .expect("write");
            let reply = lines.next_line().await.expect("read").expect("a reply");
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
        let request: Request = serde_json::from_str(line).expect("parse");
        assert!(reject_unknown_keys(line, &request).is_err());
    }

    #[test]
    fn cancel_query_and_list_queries_survive_unknown_key_rejection() {
        for line in [
            r#"{"op":"cancel-query","query":3}"#,
            r#"{"op":"list-queries"}"#,
        ] {
            let request: Request = serde_json::from_str(line).expect("parse");
            assert!(reject_unknown_keys(line, &request).is_ok(), "{line}");
        }
        let bogus = r#"{"op":"cancel-query","query":3,"client":"x"}"#;
        let request: Request = serde_json::from_str(bogus).expect("parse");
        assert!(reject_unknown_keys(bogus, &request).is_err());
    }

    /// `AppHandle::ensure`'s version gate (`datamancer-client`'s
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
             the ping version gate in AppHandle::ensure compares them"
        );
    }

    #[test]
    fn open_query_frame_round_trips_through_unknown_key_rejection() {
        let line = r#"{"op":"open-query","provider":"alpaca","symbol":"AAPL","kind":"bar1d","from":1,"to":2}"#;
        let request: Request = serde_json::from_str(line).expect("parse");
        assert!(reject_unknown_keys(line, &request).is_ok());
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

    /// The wait for the WS surface's sessions ends as soon as the ones it
    /// still holds are gone, whatever other sessions are alive, and at its
    /// deadline if one is not.
    #[cfg(feature = "ws")]
    #[tokio::test]
    async fn the_wait_for_ws_sessions_ends_when_they_are_gone_or_at_its_deadline() {
        const LIMIT: Duration = Duration::from_millis(200);
        let dm = Datamancer::builder().build().expect("datamancer");
        let ws = crate::ws::WsSessions::default();
        let other = dm.client_session();
        let aborted = dm.client_session();
        ws.opened(aborted.id());

        let started = tokio::time::Instant::now();
        drop(aborted);
        assert!(wait_for_ws_sessions(&dm, &ws, started + LIMIT).await);
        assert!(started.elapsed() < LIMIT);

        let stuck = dm.client_session();
        ws.opened(stuck.id());
        let started = tokio::time::Instant::now();
        assert!(!wait_for_ws_sessions(&dm, &ws, started + LIMIT).await);
        assert!(started.elapsed() >= LIMIT);

        ws.closed(stuck.id());
        assert!(wait_for_ws_sessions(&dm, &ws, tokio::time::Instant::now() + LIMIT).await);
        let _ = stuck.close().await;
        let _ = other.close().await;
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

        assert!(first_rx.await.expect("first answer").is_ok());
        assert!(second_rx.await.expect("second answer").is_ok());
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

        let reply = tokio::time::timeout(Duration::from_secs(2), first_rx)
            .await
            .expect("answered on drop")
            .expect("reply sent");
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
}
