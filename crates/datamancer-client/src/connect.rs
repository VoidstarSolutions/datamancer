//! How a link to the daemon is obtained: [`Connect`], what it yields
//! ([`Link`]) and how it fails ([`ConnectError`]), with [`Attach`], which
//! connects to a daemon that is already running.

use std::fmt;
use std::future::Future;
use std::path::PathBuf;

use crate::Client;
use crate::codes::{Refusal, Verdict};
use crate::error::ClientError;

/// A way to obtain a [`Link`], as often as it is asked.
///
/// The crate provides [`Attach`], which connects to a running daemon and
/// whose link carries no admin calls (`Admin = ()`), and under feature `app`
/// `Ensure`, which finds or spawns one and whose link carries an
/// `AdminHandle`.
pub trait Connect: Send + 'static {
    /// The client of every link this yields.
    type Client: Client;
    /// What a link offers beyond its [`Client`].
    type Admin: Clone + Send + Sync + 'static;

    /// Obtain a link.
    ///
    /// # Arguments
    ///
    /// - `attempt`: which try this is, counted from 1 by the caller. A
    ///   [`Feed`](crate::feed::Feed) passes a count that starts at 1 and never
    ///   repeats in the feed's life, so a `Connect` may build a name from it.
    ///
    /// # Errors
    ///
    /// [`ConnectError`], whose `retry` says whether another attempt can
    /// succeed with nothing changed.
    ///
    /// # Cancel safety
    ///
    /// A dropped call yields no link. A daemon it had started, as `Ensure` does,
    /// goes on running, and the next call finds it.
    fn connect(
        &mut self,
        attempt: u32,
    ) -> impl Future<Output = Result<Link<Self::Client, Self::Admin>, ConnectError>> + Send;
}

/// One connection to the daemon: its client, the client's event stream and
/// what the [`Connect`] that made it adds.
pub struct Link<C: Client, A> {
    /// The session's client.
    pub client: C,
    /// The session's event stream.
    pub events: C::Events,
    /// What this link offers beyond `client`.
    ///
    /// It is valid while `client` is open: drop it with the link. What it
    /// does once the client is [closed](Client::close) is unspecified and
    /// differs by platform.
    pub admin: A,
}

impl<C: Client, A> fmt::Debug for Link<C, A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Link").finish_non_exhaustive()
    }
}

/// Why no link was obtained, and whether trying again can help.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{cause}")]
pub struct ConnectError {
    /// What a caller does next. On `true` it tries again, spacing or bounding
    /// its attempts: the next may succeed, and need not. On `false` it stops,
    /// since no attempt succeeds until what [`Self::cause`] tells of is put right.
    pub retry: bool,
    /// What went wrong.
    pub cause: ConnectCause,
}

impl ConnectError {
    /// A failure another attempt may get past.
    ///
    /// # Arguments
    ///
    /// * `cause` - what went wrong, a [`ConnectCause`].
    #[must_use]
    pub fn retryable(cause: ConnectCause) -> Self {
        Self { retry: true, cause }
    }

    /// A failure no attempt gets past until something changes.
    ///
    /// # Arguments
    ///
    /// * `cause` - what went wrong, a [`ConnectCause`].
    #[must_use]
    pub fn fatal(cause: ConnectCause) -> Self {
        Self {
            retry: false,
            cause,
        }
    }

    /// The daemon's refusal, retried when its verdict is
    /// [`Verdict::Later`] or [`Verdict::Relink`].
    ///
    /// # Arguments
    ///
    /// * `refusal` - the daemon's [`Refusal`], kept as the cause.
    #[must_use]
    pub fn refused(refusal: Refusal) -> Self {
        Self {
            retry: matches!(refusal.verdict, Verdict::Later | Verdict::Relink),
            cause: ConnectCause::Refused(refusal),
        }
    }
}

/// What kept a [`Connect`] from yielding a link.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConnectCause {
    /// No daemon answers, and the path of the binary to start names no file.
    /// Never retried: install the binary there, or give its path.
    #[error("no daemon binary at {binary}", binary = binary.display())]
    DaemonMissing {
        /// Where the binary was looked for.
        binary: PathBuf,
    },
    /// The daemon and this client are of versions that do not talk: crate
    /// versions, or over WebSocket wire versions. Never retried: replace one of
    /// the two.
    #[error("daemon {daemon} cannot work with client {client}")]
    VersionSkew {
        /// The version the daemon speaks, as it answered; for a WebSocket wire
        /// version, which is not read, words that name none.
        daemon: String,
        /// The version this client speaks.
        client: String,
    },
    /// The control endpoint is one this process cannot use, whatever daemon
    /// starts, or one that no daemon can be started for: its path is too long,
    /// say, or on Windows another user owns the pipe. Never retried: change the
    /// path, or what `reason` names.
    #[error("the control endpoint at {endpoint} cannot be used: {reason}", endpoint = endpoint.display())]
    EndpointUnusable {
        /// The control socket's path, or on Windows the pipe's name.
        endpoint: PathBuf,
        /// What is wrong with it, for a person to read.
        reason: String,
    },
    /// Nothing is at the control endpoint, or it refuses the connection, as macOS
    /// also does for a daemon with too many waiting. This attempt starts no daemon:
    /// [`Attach`] never does, and `Ensure` does not without a binary, or on unix
    /// where the control socket's path is a symlink, which no daemon binds.
    /// Always retried: a daemon started by other means may answer.
    ///
    /// An endpoint that gives no answer in time, or that this process could not
    /// look at, may have a daemon, and is a [`Self::Transport`].
    ///
    /// Over WebSocket a daemon that is not running is a [`Self::Transport`].
    #[error("no daemon answers at {endpoint}: {reason}", endpoint = endpoint.display())]
    NotRunning {
        /// The control socket's path, or on Windows the pipe's name.
        endpoint: PathBuf,
        /// How the look for a daemon failed, and from `Ensure` why it starts
        /// none, for a person to read.
        reason: String,
    },
    /// The control socket or the daemon's log was given no path, and the
    /// platform has no default for it here. Never retried: give the path in
    /// `setting`.
    #[error("no default path here: give one in {setting}")]
    NoDefaultPath {
        /// The setting to give.
        setting: PathSetting,
    },
    /// The log that the daemon's output goes to cannot be opened, so no daemon
    /// was started. Retried unless the fault is known to last: make the log one
    /// that can be opened, or give another path.
    #[error("the daemon log at {path} cannot be opened: {reason}", path = path.display())]
    LogUnusable {
        /// The log's path.
        path: PathBuf,
        /// What is wrong with it, for a person to read.
        reason: String,
    },
    /// The path of the config file to start a daemon with has a NUL byte in it, so
    /// no program can be given it and none was started. Never retried: give another
    /// path.
    /// What the file holds is the daemon's to read, and a daemon that cannot use
    /// it is a [`Self::NotReady`].
    #[error("the daemon config at {path} cannot be used: {reason}", path = path.display())]
    ConfigUnusable {
        /// The config file's path.
        path: PathBuf,
        /// What is wrong with it, for a person to read.
        reason: String,
    },
    /// The daemon's binary is there and cannot be run. Retried unless the fault
    /// is known to last: make the file one this process can execute, or give
    /// another path.
    #[error("the daemon binary at {binary} cannot be run: {reason}", binary = binary.display())]
    BinaryUnusable {
        /// The binary's path.
        binary: PathBuf,
        /// What is wrong with it, for a person to read.
        reason: String,
    },
    /// A daemon was started and is not ready in time. Always retried: it may
    /// be slow, or have exited over something that passes.
    #[error("daemon not ready: {0}")]
    NotReady(String),
    /// The session was refused: by the daemon, or by this client, which asks none
    /// for a client name that the daemon does not take. The [`Refusal`] says why.
    /// Retried as [`ConnectError::refused`] says.
    #[error("{0}")]
    Refused(Refusal),
    /// The connection failed. Retried unless the fault is known to last until
    /// something changes: the URL or the token cannot be used, say.
    #[error("{0}")]
    Transport(String),
}

/// A path that `EnsureConfig` or its `SpawnConfig` may leave to the platform's default. Displayed as
/// the field that holds it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathSetting {
    /// `EnsureConfig::control_socket`.
    ControlSocket,
    /// `SpawnConfig::log_path`.
    DaemonLog,
}

impl fmt::Display for PathSetting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ControlSocket => "EnsureConfig::control_socket",
            Self::DaemonLog => "SpawnConfig::log_path",
        })
    }
}

/// A failed [`Client::connect`], for a client whose own error says whether it
/// can be retried: a refusal by its verdict, a connection that ended or timed
/// out as a retryable [`ConnectCause::Transport`], a `hello` too long to send as
/// one that is not, and the client's error as its `Into<ConnectError>` says.
impl<E> From<ClientError<E>> for ConnectError
where
    E: std::error::Error + Into<ConnectError>,
{
    fn from(err: ClientError<E>) -> Self {
        match err {
            ClientError::Refused(refusal) => Self::refused(refusal),
            ClientError::Transport(err) => err.into(),
            err @ (ClientError::Ended(_) | ClientError::TimedOut) => {
                Self::retryable(ConnectCause::Transport(err.to_string()))
            }
            // Trying again asks the same. The last two answer no connect.
            err @ (ClientError::RequestTooLong { .. }
            | ClientError::ScopeNotHonored { .. }
            | ClientError::QueryDropped { .. }) => {
                Self::fatal(ConnectCause::Transport(err.to_string()))
            }
        }
    }
}

/// Connects to a daemon that is already running, and starts none.
///
/// Its link carries no admin calls. What a client's failures are reported as, and
/// which are not retried, is on the `From` impls for [`ConnectError`] of
/// [`ClientError`] and of the client's own error.
pub struct Attach<C: Client> {
    config: Box<dyn FnMut(u32) -> C::Config + Send>,
}

impl<C: Client> fmt::Debug for Attach<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Attach").finish_non_exhaustive()
    }
}

impl<C: Client> Attach<C> {
    /// Connect with `config` on every attempt.
    ///
    /// Every link's client then has the one name `config` gives it. A caller
    /// that connects again while the daemon still holds its last session, as
    /// a feed does after a lost link, is refused that name until the daemon
    /// lets the session go; [`with`](Self::with) builds a config, and so a
    /// name, for each attempt.
    ///
    /// # Arguments
    ///
    /// * `config` - the client's [`Client::Config`], cloned for each attempt.
    #[must_use]
    pub fn new(config: C::Config) -> Self
    where
        C::Config: Clone + Send + 'static,
    {
        Self::with(move |_attempt| config.clone())
    }

    /// Connect with the config `make` builds for each attempt, so that each
    /// can carry its own client name, say.
    ///
    /// # Arguments
    ///
    /// * `make` - called once per attempt with the attempt's number; returns
    ///   that attempt's [`Client::Config`].
    #[must_use]
    pub fn with(make: impl FnMut(u32) -> C::Config + Send + 'static) -> Self {
        Self {
            config: Box::new(make),
        }
    }
}

impl<C> Connect for Attach<C>
where
    C: Client,
    C::Config: Send,
    C::Error: Into<ConnectError>,
{
    type Client = C;
    type Admin = ();

    async fn connect(&mut self, attempt: u32) -> Result<Link<C, ()>, ConnectError> {
        let config = (self.config)(attempt);
        let (client, events) = C::connect(config).await?;
        Ok(Link {
            client,
            events,
            admin: (),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};

    use datamancer_core::{
        Instrument, InstrumentCatalog, InstrumentEntry, MarketEvent, ProviderId, Subscribed,
        SystemSnapshot,
    };
    use futures::stream::{self, Empty};

    use super::*;
    use crate::codes::Code;
    use crate::health::HealthStream;
    use crate::link::{LinkEnd, LinkWatch};
    use crate::protocol::control::HEARTBEAT;
    use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

    /// The fake's own failure: one a retry gets past, and one it does not.
    #[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
    enum FakeError {
        #[error("busy")]
        Busy,
        #[error("misconfigured")]
        Misconfigured,
    }

    impl From<FakeError> for ConnectError {
        fn from(err: FakeError) -> Self {
            let cause = ConnectCause::Transport(err.to_string());
            match err {
                FakeError::Busy => Self::retryable(cause),
                FakeError::Misconfigured => Self::fatal(cause),
            }
        }
    }

    type Outcome = Result<(), ClientError<FakeError>>;

    /// What a [`Scripted`] connect answers, in order, and the names it was
    /// asked under.
    #[derive(Clone, Default)]
    struct Script {
        outcomes: Arc<Mutex<VecDeque<Outcome>>>,
        asked_as: Arc<Mutex<Vec<String>>>,
    }

    impl Script {
        fn answering(outcomes: impl IntoIterator<Item = Outcome>) -> Self {
            Self {
                outcomes: Arc::new(Mutex::new(outcomes.into_iter().collect())),
                asked_as: Arc::default(),
            }
        }

        fn named(&self, name: impl Into<String>) -> (Self, String) {
            (self.clone(), name.into())
        }
    }

    /// A client whose `connect` answers from a [`Script`]; its other calls
    /// are never made here.
    #[derive(Clone)]
    struct Scripted {
        name: String,
        link: LinkWatch,
    }

    impl Client for Scripted {
        type Config = (Script, String);
        type Error = FakeError;
        type Events = Empty<MarketEvent>;
        type Query = Empty<Result<MarketEvent, ClientError<FakeError>>>;

        async fn connect(
            (script, name): Self::Config,
        ) -> Result<(Self, Self::Events), ClientError<Self::Error>> {
            script.asked_as.lock().unwrap().push(name.clone());
            let outcome = script.outcomes.lock().unwrap().pop_front();
            outcome.expect("a scripted outcome per connect")?;
            let (_reporter, link) = LinkWatch::channel(HEARTBEAT);
            Ok((Self { name, link }, stream::empty()))
        }
        async fn subscribe(
            &self,
            _spec: &SubscriptionSpec,
        ) -> Result<Subscribed, ClientError<Self::Error>> {
            unimplemented!()
        }
        async fn unsubscribe(
            &self,
            _spec: &UnsubscribeSpec,
        ) -> Result<(), ClientError<Self::Error>> {
            unimplemented!()
        }
        async fn snapshot(&self) -> Result<SystemSnapshot, ClientError<Self::Error>> {
            unimplemented!()
        }
        async fn instruments(
            &self,
            _provider: Option<&ProviderId>,
        ) -> Result<InstrumentCatalog, ClientError<Self::Error>> {
            unimplemented!()
        }
        async fn capabilities(
            &self,
            _instruments: &[Instrument],
        ) -> Result<Vec<InstrumentEntry>, ClientError<Self::Error>> {
            unimplemented!()
        }
        fn daemon_version(&self) -> &'static str {
            "unknown"
        }
        fn link(&self) -> LinkWatch {
            self.link.clone()
        }
        async fn watch_health(&self) -> Result<HealthStream, ClientError<Self::Error>> {
            unimplemented!()
        }
        async fn close(&self) {}
        async fn query(
            &self,
            _spec: &QuerySpec,
        ) -> Result<(QueryId, Self::Query), ClientError<Self::Error>> {
            unimplemented!()
        }
        async fn cancel_query(&self, _query: QueryId) -> Result<(), ClientError<Self::Error>> {
            unimplemented!()
        }
    }

    fn refusal(verdict: Verdict) -> Refusal {
        Refusal::new(Code::DuplicateClient, verdict, "refused")
    }

    async fn failure_of(outcome: Outcome) -> ConnectError {
        let script = Script::answering([outcome]);
        let mut attach = Attach::<Scripted>::new(script.named("app"));
        attach
            .connect(1)
            .await
            .expect_err("the scripted connect fails")
    }

    #[tokio::test]
    async fn attach_hands_back_the_client_and_its_events() {
        let script = Script::answering([Ok(()), Ok(())]);
        let mut attach = Attach::<Scripted>::new(script.named("app"));

        let first = attach.connect(1).await.expect("a link");
        let second = attach.connect(2).await.expect("a second link");

        assert_eq!(first.client.name, "app");
        assert_eq!(second.client.name, "app");
        let _: ((), Empty<MarketEvent>) = (first.admin, first.events);
    }

    #[tokio::test]
    async fn a_failed_connect_can_be_unwrapped_for_its_error() {
        let script = Script::answering([Err(ClientError::TimedOut)]);
        let mut attach = Attach::<Scripted>::new(script.named("app"));

        let err = attach.connect(1).await.expect_err("a timed-out connect");

        assert!(err.retry);
        assert_eq!(format!("{attach:?}"), "Attach { .. }");
    }

    #[tokio::test]
    async fn attach_with_builds_a_config_per_attempt() {
        let script = Script::answering([Ok(()), Err(ClientError::TimedOut), Ok(())]);
        let seen = script.asked_as.clone();
        let mut attach =
            Attach::<Scripted>::with(move |attempt| script.named(format!("app-{attempt}")));

        for attempt in 1..=3 {
            let _ = attach.connect(attempt).await;
        }

        assert_eq!(*seen.lock().unwrap(), ["app-1", "app-2", "app-3"]);
    }

    #[tokio::test]
    async fn a_refusal_is_retried_by_its_verdict() {
        for (verdict, retry) in [
            (Verdict::Later, true),
            (Verdict::Relink, true),
            (Verdict::Refused, false),
            (Verdict::AlreadySo, false),
        ] {
            let err = failure_of(Err(ClientError::Refused(refusal(verdict)))).await;

            assert_eq!(err.retry, retry, "{verdict:?}");
            assert_eq!(err.cause, ConnectCause::Refused(refusal(verdict)));
        }
    }

    #[tokio::test]
    async fn an_ended_or_timed_out_connect_is_retried_as_transport() {
        for outcome in [
            Err(ClientError::Ended(LinkEnd::lost("gone"))),
            Err(ClientError::TimedOut),
        ] {
            let err = failure_of(outcome).await;

            assert!(err.retry);
            assert!(matches!(err.cause, ConnectCause::Transport(_)), "{err:?}");
        }
    }

    #[tokio::test]
    async fn a_hello_too_long_to_send_is_not_retried() {
        let too_long = || ClientError::RequestTooLong { length: 9, max: 8 };

        let err = failure_of(Err(too_long())).await;

        let text = ClientError::<FakeError>::to_string(&too_long());
        assert_eq!(err, ConnectError::fatal(ConnectCause::Transport(text)));
    }

    #[tokio::test]
    async fn a_clients_own_error_maps_through_its_from() {
        let busy = failure_of(Err(ClientError::Transport(FakeError::Busy))).await;
        let misconfigured = failure_of(Err(ClientError::Transport(FakeError::Misconfigured))).await;

        assert_eq!(
            busy,
            ConnectError::retryable(ConnectCause::Transport("busy".into()))
        );
        assert_eq!(
            misconfigured,
            ConnectError::fatal(ConnectCause::Transport("misconfigured".into()))
        );
    }
}
