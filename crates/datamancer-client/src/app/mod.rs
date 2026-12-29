//! App-facing facade for datamancerd: find a running daemon or spawn one,
//! connect, and expose typed health.
//!
//! Adds **no** protocol semantics — every capability maps to control-surface
//! ops a hand-rolled client could issue. Spawn is detached and unsupervised:
//! the daemon is a shared host service that outlives the app that spawned it;
//! if it dies, the event stream ends and the app calls [`AppHandle::ensure`]
//! again (reconnect-by-recreate). A health stream rides the same session and
//! ends with it too.

mod admin;
mod ensure;
mod error;
mod lifecycle;
#[cfg(unix)]
mod platform;
#[cfg(windows)]
mod platform_windows;
#[cfg(windows)]
use platform_windows as platform;

pub use admin::AdminHandle;
pub use ensure::Ensure;
pub use error::{EnsureError, ReadyDiagnosis};

/// The daemon's current configuration (TOML as JSON) and whether it takes a
/// restart to fully apply.
#[derive(Debug, Clone, PartialEq)]
pub struct DaemonConfig {
    pub config: serde_json::Value,
    pub restart_required: bool,
}

pub use crate::protocol::uds::Applied;

use std::path::PathBuf;
use std::time::Duration;

use datamancer_core::{
    HealthView, Instrument, InstrumentCatalog, InstrumentEntry, ProviderId, Subscribed,
    SystemSnapshot,
};

use crate::Client as _;
use crate::ProviderCredentials;
use crate::error::ClientError;
use crate::health::HealthStream;
#[cfg(not(windows))]
use crate::iceoryx2::{Iceoryx2Client, Iceoryx2ClientError};
use crate::link::LinkWatch;
use crate::protocol::uds::{BrokerageStatus, Check};
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

// Windows hybrid: admin ops ride the owner-DACL named pipe, the data plane
// rides WS-loopback (iceoryx2 shm is not viable on Windows). Unix is
// a single `Iceoryx2Client` carrying both.
#[cfg(windows)]
pub use crate::pipe_control::PipeControlError;
#[cfg(windows)]
use crate::ws::WsClient;

/// The client of a link that [`Ensure`] made: the same-host iceoryx2 client.
#[cfg(not(windows))]
pub type AppClient = Iceoryx2Client;
/// The client of a link that [`Ensure`] made: the WebSocket client, over
/// loopback.
#[cfg(windows)]
pub type AppClient = WsClient;

/// The multiplexed event stream (same contract as the underlying
/// [`crate::Client`] impl: `(instrument, kind, seq)`-ordered, loss never
/// silent).
#[cfg(not(windows))]
pub type AppEvents = <Iceoryx2Client as crate::Client>::Events;
#[cfg(windows)]
pub type AppEvents = <WsClient as crate::Client>::Events;

/// Transport error surfaced by the admin (control-plane) methods —
/// `ping`/`health`/credentials/config/`shutdown`. Unix: the iceoryx2 client's
/// error (control is UDS). Windows: the named-pipe control error (admin stays
/// on the owner-DACL pipe). Daemon rejections are `ClientError::Refused` with a
/// stable code regardless; this is only the transport-failure type.
#[cfg(not(windows))]
pub type AdminError = Iceoryx2ClientError;
#[cfg(windows)]
pub type AdminError = PipeControlError;

/// Transport error surfaced by the data-plane methods —
/// `subscribe`/`unsubscribe`/`snapshot`/`instruments`/`capabilities`/`query`.
/// Unix: the iceoryx2 client's error. Windows: the WS-loopback client's error.
#[cfg(not(windows))]
pub type DataError = Iceoryx2ClientError;
#[cfg(windows)]
pub type DataError = crate::ws::WsClientError;

/// The data client's bounded historical stream type. Follows [`DataError`]:
/// iceoryx2 off Windows, WS on it (where queries answer
/// `unsupported_transport`).
#[cfg(not(windows))]
pub type AppQuery = crate::iceoryx2::QueryStream;
#[cfg(windows)]
pub type AppQuery = <crate::ws::WsClient as crate::Client>::Query;

/// Default WS-loopback data endpoint for the Windows hybrid, used when
/// [`EnsureConfig::ws_data_url`] is `None`. Must match the daemon's `[ws]`
/// loopback scaffold in `datamancerd`'s `paths::default_config_toml`
/// (`bind = "127.0.0.1"`, `port = 9001`) — changing the scaffold port there
/// requires updating this default (or setting `ws_data_url` explicitly).
#[cfg(windows)]
const DEFAULT_WS_DATA_ENDPOINT: &str = "ws://127.0.0.1:9001";

/// Gate the connection on the daemon's reported version.
fn check_version(daemon: &str) -> Result<(), EnsureError> {
    let client = env!("CARGO_PKG_VERSION");
    if crate::version::compatible(client, daemon) {
        Ok(())
    } else {
        Err(EnsureError::VersionSkew {
            daemon: daemon.to_string(),
            client: client.to_string(),
        })
    }
}

/// Parameters for `AppHandle::ensure` (`AppHandle` lands with the facade).
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EnsureConfig {
    /// The datamancerd binary to spawn if none is running. Explicit — no
    /// `PATH` search (a bundling app knows its sidecar's location; guessing
    /// invites version skew and PATH hijack).
    pub daemon_binary: PathBuf,
    /// Daemon config file. `None` = the daemon's platform default (which
    /// self-scaffolds on first run).
    pub config_path: Option<PathBuf>,
    /// Control socket. `None` = `crate::default_control_socket()`.
    pub control_socket: Option<PathBuf>,
    /// The name this client says `hello` with; unique among the daemon's live
    /// sessions.
    pub client_name: String,
    /// Bound on spawn-to-ready. Default 10 s.
    pub ready_timeout: Duration,
    /// Spawned daemon's stdout/stderr destination. `None` = the platform
    /// default (`crate::paths::default_daemon_log()`).
    pub log_path: Option<PathBuf>,
    /// Forwarded to the iceoryx2 client (idle poll sleep).
    pub poll_interval: Duration,
    /// Forwarded to the iceoryx2 client (local event buffer bound).
    pub event_buffer: usize,
    /// Windows hybrid only: the WS-loopback data endpoint (`ws://host:port`)
    /// the data plane dials. `None` = the loopback default
    /// (`ws://127.0.0.1:9001`), matching the daemon's `[ws]` scaffold. Ignored
    /// on unix (the data plane is iceoryx2 shm, which needs no TCP endpoint) —
    /// the field is `#[cfg(windows)]` so unix `EnsureConfig` is unchanged.
    #[cfg(windows)]
    pub ws_data_url: Option<String>,
}

impl EnsureConfig {
    /// Defaults: 10 s ready timeout, 1 ms poll, 8192-event buffer, platform
    /// socket/config/log paths.
    #[must_use]
    pub fn new(daemon_binary: impl Into<PathBuf>, client_name: impl Into<String>) -> Self {
        Self {
            daemon_binary: daemon_binary.into(),
            config_path: None,
            control_socket: None,
            client_name: client_name.into(),
            ready_timeout: Duration::from_secs(10),
            log_path: None,
            poll_interval: crate::iceoryx2::Iceoryx2Config::DEFAULT_POLL_INTERVAL,
            event_buffer: crate::DEFAULT_EVENT_BUFFER,
            #[cfg(windows)]
            ws_data_url: None,
        }
    }
}

/// The app-facing daemon handle: found-or-spawned, connected, versioned.
///
/// Adds no protocol semantics — every method maps to control-surface ops. Unix
/// holds one same-host [`Iceoryx2Client`] carrying both control and shm data.
///
/// Every method takes `&self`, so tasks can share one handle (in an `Arc`, say)
/// and their calls run at once.
#[cfg(not(windows))]
pub struct AppHandle {
    client: Iceoryx2Client,
    admin: AdminHandle,
    daemon_hello: lifecycle::DaemonHello,
}

/// The app-facing daemon handle (Windows **hybrid**): admin ops ride the
/// owner-DACL named-pipe control connection (`admin`), the data plane rides
/// WS-loopback (`data`) since iceoryx2 shm is not viable on Windows. Two
/// independent connections; still no new protocol semantics.
///
/// Every method takes `&self`, so tasks can share one handle (in an `Arc`, say).
/// Data calls run at once, though the daemon answers them one at a time; admin
/// calls take turns on the pipe, one round trip each, and
/// [fail in their own way](AdminHandle#failures-common-to-every-admin-call).
/// An admin call may be dropped: its answer goes to no other call. One dropped
/// while its request is being written leaves the pipe unusable, and every later
/// admin call fails with [`ClientError::Transport`] until another handle is made. So does one
/// whose answer is too large for the pipe to hold and goes unread for
/// [`STALL_LIMIT`](crate::STALL_LIMIT), since the daemon then closes the pipe.
#[cfg(windows)]
pub struct AppHandle {
    admin: AdminHandle,
    data: WsClient,
    daemon_hello: lifecycle::DaemonHello,
}

/// The admin calls are those of the [`AdminHandle`] it holds, and fail as
/// [that says](AdminHandle#failures-common-to-every-admin-call). The data
/// calls, [`subscribe`](Self::subscribe) and the others that name
/// [`Client`](crate::Client), fail as that says on either platform.
impl AppHandle {
    /// Find a running daemon at the (default or configured) control socket,
    /// or spawn `cfg.daemon_binary` detached and await readiness; then
    /// connect. Losing a spawn race to another app's daemon is success.
    ///
    /// # Errors
    ///
    /// [`EnsureError`] — each variant is app-actionable (see its docs).
    pub async fn ensure(cfg: EnsureConfig) -> Result<(Self, AppEvents), EnsureError> {
        let (link, daemon_hello) = ensure::find_or_spawn(&cfg).await?;
        let handle = {
            #[cfg(not(windows))]
            {
                Self {
                    client: link.client,
                    admin: link.admin,
                    daemon_hello,
                }
            }
            #[cfg(windows)]
            {
                Self {
                    admin: link.admin,
                    data: link.client,
                    daemon_hello,
                }
            }
        };
        Ok((handle, link.events))
    }

    /// The daemon version reported at connect (`ping`).
    #[must_use]
    pub fn daemon_version(&self) -> &str {
        &self.daemon_hello.version
    }

    /// Watch the connection the events arrive on, as [`crate::Client::link`]
    /// says: the one same-host connection on Unix, and on Windows the
    /// WebSocket one, which says nothing of the control pipe.
    #[must_use]
    pub fn link(&self) -> LinkWatch {
        self.data().link()
    }

    /// The data-plane client. Unix: the shared iceoryx2 client (control + shm).
    /// Windows: the WS-loopback client.
    #[cfg(not(windows))]
    fn data(&self) -> &Iceoryx2Client {
        &self.client
    }

    #[cfg(windows)]
    fn data(&self) -> &WsClient {
        &self.data
    }

    /// See [`AdminHandle::health`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::health`].
    pub async fn health(&self) -> Result<HealthView, ClientError<AdminError>> {
        self.admin.health().await
    }

    /// See [`AdminHandle::set_mode`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::set_mode`].
    pub async fn set_mode(
        &self,
        mode: datamancer_provider::Mode,
    ) -> Result<(), ClientError<AdminError>> {
        self.admin.set_mode(mode).await
    }

    /// See [`AdminHandle::check_credentials`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::check_credentials`].
    pub async fn check_credentials(
        &self,
        brokerage: &ProviderId,
        mode: datamancer_provider::Mode,
        credentials: ProviderCredentials,
    ) -> Result<Check, ClientError<AdminError>> {
        self.admin
            .check_credentials(brokerage, mode, credentials)
            .await
    }

    /// See [`AdminHandle::check_held_credentials`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::check_held_credentials`].
    pub async fn check_held_credentials(
        &self,
        brokerage: &ProviderId,
        mode: datamancer_provider::Mode,
    ) -> Result<Check, ClientError<AdminError>> {
        self.admin.check_held_credentials(brokerage, mode).await
    }

    /// See [`AdminHandle::provider_status`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::provider_status`].
    pub async fn provider_status(&self) -> Result<Vec<BrokerageStatus>, ClientError<AdminError>> {
        self.admin.provider_status().await
    }

    /// See [`AdminHandle::set_credentials`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::set_credentials`].
    pub async fn set_credentials(
        &self,
        provider: &ProviderId,
        credentials: ProviderCredentials,
    ) -> Result<(), ClientError<AdminError>> {
        self.admin.set_credentials(provider, credentials).await
    }

    /// See [`AdminHandle::get_credentials`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::get_credentials`].
    pub async fn get_credentials(
        &self,
        provider: &ProviderId,
    ) -> Result<Option<ProviderCredentials>, ClientError<AdminError>> {
        self.admin.get_credentials(provider).await
    }

    /// See [`AdminHandle::clear_credentials`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::clear_credentials`].
    pub async fn clear_credentials(
        &self,
        provider: &ProviderId,
    ) -> Result<(), ClientError<AdminError>> {
        self.admin.clear_credentials(provider).await
    }

    /// See [`AdminHandle::get_config`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::get_config`].
    pub async fn get_config(&self) -> Result<DaemonConfig, ClientError<AdminError>> {
        self.admin.get_config().await
    }

    /// See [`AdminHandle::configure_provider`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::configure_provider`].
    pub async fn configure_provider(
        &self,
        provider: &ProviderId,
        settings: serde_json::Value,
    ) -> Result<Applied, ClientError<AdminError>> {
        self.admin.configure_provider(provider, settings).await
    }

    /// See [`AdminHandle::remove_provider`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::remove_provider`].
    pub async fn remove_provider(
        &self,
        provider: &ProviderId,
    ) -> Result<Applied, ClientError<AdminError>> {
        self.admin.remove_provider(provider).await
    }

    /// See [`AdminHandle::shutdown_daemon`].
    ///
    /// # Errors
    ///
    /// See [`AdminHandle::shutdown_daemon`].
    pub async fn shutdown_daemon(&self) -> Result<(), ClientError<AdminError>> {
        self.admin.shutdown_daemon().await
    }

    /// See [`crate::Client::subscribe`].
    ///
    /// # Errors
    ///
    /// See [`crate::Client::subscribe`].
    pub async fn subscribe(
        &self,
        spec: &SubscriptionSpec,
    ) -> Result<Subscribed, ClientError<DataError>> {
        self.data().subscribe(spec).await
    }

    /// See [`crate::Client::query`].
    ///
    /// # Errors
    ///
    /// See [`crate::Client::query`].
    pub async fn query(
        &self,
        spec: &QuerySpec,
    ) -> Result<(QueryId, AppQuery), ClientError<DataError>> {
        self.data().query(spec).await
    }

    /// See [`crate::Client::cancel_query`].
    ///
    /// # Errors
    ///
    /// See [`crate::Client::cancel_query`].
    pub async fn cancel_query(&self, query: QueryId) -> Result<(), ClientError<DataError>> {
        self.data().cancel_query(query).await
    }

    /// See [`crate::Client::unsubscribe`].
    ///
    /// # Errors
    ///
    /// See [`crate::Client::unsubscribe`].
    pub async fn unsubscribe(&self, spec: &UnsubscribeSpec) -> Result<(), ClientError<DataError>> {
        self.data().unsubscribe(spec).await
    }

    /// See [`crate::Client::instruments`].
    ///
    /// # Errors
    ///
    /// See [`crate::Client::instruments`].
    pub async fn instruments(
        &self,
        provider: Option<&ProviderId>,
    ) -> Result<InstrumentCatalog, ClientError<DataError>> {
        self.data().instruments(provider).await
    }

    /// See [`crate::Client::capabilities`].
    ///
    /// # Errors
    ///
    /// See [`crate::Client::capabilities`].
    pub async fn capabilities(
        &self,
        instruments: &[Instrument],
    ) -> Result<Vec<InstrumentEntry>, ClientError<DataError>> {
        self.data().capabilities(instruments).await
    }

    /// The raw diagnostics snapshot (prefer [`Self::health`] for rendering).
    ///
    /// # Errors
    ///
    /// See [`crate::Client::snapshot`].
    pub async fn snapshot(&self) -> Result<SystemSnapshot, ClientError<DataError>> {
        self.data().snapshot().await
    }

    /// Watch the daemon's health, stamped as [`Self::health`] is, on the
    /// connection the events arrive on. See [`crate::Client::watch_health`].
    ///
    /// # Errors
    ///
    /// See [`crate::Client::watch_health`].
    pub async fn watch_health(&self) -> Result<HealthStream, ClientError<DataError>> {
        self.data().watch_health().await
    }

    /// Graceful close of this client (the daemon keeps running — see
    /// [`Self::shutdown_daemon`] to stop it deliberately), as
    /// [`crate::Client::close`] says. Every later call on the handle that asks
    /// the daemon something fails with [`ClientError::Ended`] once the
    /// connection has ended.
    #[cfg(not(windows))]
    pub async fn close(&self) {
        self.data().close().await;
    }

    /// Graceful close of the data plane, as [`crate::Client::close`] says. The
    /// control pipe stays open, and the admin methods go on working, until the
    /// handle is dropped. The daemon keeps running (see
    /// [`Self::shutdown_daemon`]).
    #[cfg(windows)]
    pub async fn close(&self) {
        self.data().close().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn app_query_alias_matches_the_platform_data_client() {
        // Compile-time proof that the alias names the data client's own stream
        // type: on Windows the WS client's, elsewhere the iceoryx2 client's.
        fn assert_is_market_event_stream<
            T: futures::Stream<Item = Result<datamancer_core::MarketEvent, ClientError<DataError>>>,
        >() {
        }
        assert_is_market_event_stream::<AppQuery>();
    }

    #[test]
    fn skew_gate_produces_typed_error() {
        // Derive an incompatible daemon version from our own (next major)
        // instead of hardcoding one, so crate version bumps can't silently
        // make the "skewed" fixture compatible again.
        let major: u64 = env!("CARGO_PKG_VERSION")
            .split('.')
            .next()
            .and_then(|m| m.parse().ok())
            .expect("CARGO_PKG_VERSION starts with a numeric major");
        let skewed = format!("{}.0.0", major + 1);
        match check_version(&skewed) {
            Err(EnsureError::VersionSkew { daemon, client }) => {
                assert_eq!(daemon, skewed);
                assert_eq!(client, env!("CARGO_PKG_VERSION"));
            }
            other => panic!("expected VersionSkew, got {other:?}"),
        }
        assert!(check_version(env!("CARGO_PKG_VERSION")).is_ok());
    }

    /// A daemon replaced by one of another version after it answered the
    /// `ping` is the same version skew as one the `ping` reports.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_skew_first_seen_at_hello_is_the_same_error() {
        use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

        use crate::protocol::uds::Reply;

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move {
            let ours = env!("CARGO_PKG_VERSION");
            for answer in [
                Reply::pong(ours, "file", datamancer_core::Switch::HostedWaiting),
                Reply::welcome("999.0.0", 1_000, 35_000, "dm/1-2/v6/data/0"),
            ] {
                let (stream, _) = listener.accept().await.unwrap();
                let (read, mut write) = stream.into_split();
                let mut lines = BufReader::new(read).lines();
                let line = lines.next_line().await.unwrap().expect("a request");
                let request: crate::protocol::uds::RequestFrame =
                    serde_json::from_str(&line).unwrap();
                let mut reply = serde_json::to_vec(&answer.with_id(request.id)).unwrap();
                reply.push(b'\n');
                write.write_all(&reply).await.unwrap();
            }
        });
        let mut cfg = EnsureConfig::new("/nonexistent/datamancerd", "test-client");
        cfg.control_socket = Some(socket);
        cfg.log_path = Some(dir.path().join("daemon.log"));

        match AppHandle::ensure(cfg).await {
            Err(EnsureError::VersionSkew { daemon, client }) => {
                assert_eq!(daemon, "999.0.0");
                assert_eq!(client, env!("CARGO_PKG_VERSION"));
            }
            Err(other) => panic!("not a version skew: {other:?}"),
            Ok(_) => panic!("connected"),
        }
    }

    // `fill_health` and its unit tests (`health_fill_sets_daemon_version`,
    // `health_fill_sets_backend_alongside_version`) were removed with the
    // client-side reduction: `health()` now sends `Request::Health` and the
    // daemon stamps `version`/`credential_backend` server-side (see
    // `datamancerd::server::Server::dispatch`'s `ActorRequest::Health` arm). The
    // actor isn't unit-testable without a live `Datamancer`/iceoryx2
    // runtime (no existing `dispatch` arm has a unit test for the same
    // reason), so the stamping assertions live in the daemon e2e
    // test instead.
}
