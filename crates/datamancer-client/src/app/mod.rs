//! App-facing facade for datamancerd: find a running daemon or spawn one,
//! connect, and expose typed health.
//!
//! Adds **no** protocol semantics — every capability maps to control-surface
//! ops a hand-rolled client could issue. Spawn is detached and unsupervised:
//! the daemon is a shared host service that outlives the app that spawned it;
//! if it dies, the event stream ends and the app calls [`AppHandle::ensure`]
//! again (reconnect-by-recreate). On Unix the health stream is a host-wide
//! service and does not end with the daemon: it goes quiet. On Windows it
//! rides the daemon's socket and ends with it.

mod error;
mod lifecycle;
#[cfg(unix)]
mod platform;
#[cfg(windows)]
mod platform_windows;
#[cfg(windows)]
use platform_windows as platform;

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
use crate::codes::Code;
use crate::error::ClientError;
#[cfg(not(windows))]
use crate::iceoryx2::{Iceoryx2Client, Iceoryx2ClientError, Iceoryx2Config};
use crate::link::{LinkEnd, LinkWatch};
use crate::protocol::uds::{BrokerageStatus, Check, Reply, Request};
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

// Windows hybrid: admin ops ride the owner-DACL named pipe, the data plane
// rides WS-loopback (iceoryx2 shm is not viable on Windows). Unix is
// a single `Iceoryx2Client` carrying both.
#[cfg(windows)]
use crate::pipe_control::PipeControlClient;
#[cfg(windows)]
pub use crate::pipe_control::PipeControlError;
#[cfg(windows)]
use crate::ws::{WsClient, WsConfig};
#[cfg(windows)]
use tokio::net::windows::named_pipe::NamedPipeClient;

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
/// [fail in their own way](Self#failures-common-to-every-admin-call).
/// An admin call may be dropped: its answer goes to no other call. One dropped
/// while its request is being written leaves the pipe unusable, and every later
/// admin call fails with [`ClientError::Transport`] until another handle is made. So does one
/// whose answer is too large for the pipe to hold and goes unread for
/// [`STALL_LIMIT`](crate::STALL_LIMIT), since the daemon then closes the pipe.
#[cfg(windows)]
pub struct AppHandle {
    /// Locked for one round trip: the pipe answers one request at a time.
    admin: tokio::sync::Mutex<PipeControlClient<NamedPipeClient>>,
    data: WsClient,
    /// The WS health-push stream, subscribed eagerly at [`AppHandle::ensure`]
    /// and handed out (once) by [`AppHandle::watch_health`]. `None` if the
    /// eager subscribe failed (health degrades silently, matching the unix
    /// contract). Behind a `Mutex` so `watch_health` keeps its `&self` signature.
    health: std::sync::Mutex<Option<HealthStream>>,
    daemon_hello: lifecycle::DaemonHello,
}

/// # Failures common to every admin call
///
/// The admin calls are [`health`](Self::health), [`set_mode`](Self::set_mode),
/// [`shutdown_daemon`](Self::shutdown_daemon) and those on credentials,
/// providers and the config. The `# Errors` of each lists its own refusals. Each
/// can also be [`ClientError::Refused`], with a code that
/// [`Client`](crate::Client#failures-common-to-every-call) lists for every call
/// among others, and can fail without an answer it can use, which reads
/// differently by platform.
///
/// On Unix the admin calls share the one connection with the data calls:
///
/// - [`ClientError::Ended`] when the connection has ended, before the call or
///   while it waited;
/// - [`ClientError::TimedOut`] when no answer came within the daemon's own bound
///   and [`MISSED_BEATS`](LinkWatch::MISSED_BEATS) beats more;
/// - [`ClientError::Transport`] when the reply cannot be read or lacks what was
///   asked for. The connection goes on.
///
/// On Windows they go over a control pipe of their own, one at a time, and
/// neither `Ended` nor `TimedOut` is returned:
///
/// - [`ClientError::Transport`] stands for all of it: a pipe that has closed,
///   before the call or while it waited, a read or write that failed, and a
///   reply that cannot be read or lacks what was asked for. Once the pipe has
///   closed or a write to it has failed, every later admin call fails so until
///   another handle is made; after an unreadable reply the pipe goes on.
///   [`ClientError::verdict`] is `None` for all of them, and
///   [`link`](Self::link) says nothing of the pipe;
/// - a call has no limit on the client's side. It waits until the daemon answers,
///   which refuses it [`Code::TimedOut`] when its own bound runs out, or until
///   the pipe closes.
///
/// The data calls, [`subscribe`](Self::subscribe) and the others that name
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
        let socket = cfg
            .control_socket
            .clone()
            .or_else(crate::default_control_socket)
            .ok_or(EnsureError::NoSocketPath)?;
        let log_path = cfg
            .log_path
            .clone()
            .or_else(crate::paths::default_daemon_log)
            .ok_or(EnsureError::NoSocketPath)?;
        let daemon_hello = lifecycle::ensure_daemon(
            &platform::TokioEndpoint,
            &platform::ProcessSpawner::new(log_path),
            &cfg,
            &socket,
        )
        .await?;
        check_version(&daemon_hello.version)?;

        #[cfg(not(windows))]
        {
            let mut shm = Iceoryx2Config::new(socket, cfg.client_name.clone());
            shm.poll_interval = cfg.poll_interval;
            shm.event_buffer = cfg.event_buffer;
            let (client, events) = Iceoryx2Client::connect(shm).await?;
            Ok((
                Self {
                    client,
                    daemon_hello,
                },
                events,
            ))
        }

        // Windows hybrid: connect the admin plane (owner-verified pipe) and the
        // data plane (WS-loopback) as two independent connections. The pipe is
        // re-verified here (owner SID + integrity) even though `ensure_daemon`
        // already pinged it — `connect_verified` is the security boundary for
        // every privileged send, not a one-time probe.
        #[cfg(windows)]
        {
            let admin = tokio::sync::Mutex::new(PipeControlClient::connect(&socket).await?);
            let url = cfg
                .ws_data_url
                .clone()
                .unwrap_or_else(|| DEFAULT_WS_DATA_ENDPOINT.to_string());
            let mut ws = WsConfig::new(url);
            ws.event_buffer = cfg.event_buffer;
            let (data, events) = WsClient::connect(ws).await?;
            // Eagerly subscribe to the health push so `watch_health` keeps its
            // `&self`, infallible signature. A subscribe failure degrades to no
            // health (unix contract: a setup failure just ends the stream), it
            // does not fail `ensure` — the data/admin planes are already up.
            let health = std::sync::Mutex::new(data.watch_health().await.ok());
            Ok((
                Self {
                    admin,
                    data,
                    health,
                    daemon_hello,
                },
                events,
            ))
        }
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

    // --- internal plane routing (cfg-split so the public methods above stay
    // platform-neutral) ---

    /// Route an admin (control-plane) request and map the reply to the
    /// two-layer error model. Unix: the iceoryx2 client's UDS control. Windows:
    /// the owner-DACL named pipe — the reject-to-`ClientError::Refused` mapping
    /// (which `Iceoryx2Client::control_request` does on unix) is applied here.
    #[cfg(not(windows))]
    async fn admin_request(&self, req: &Request) -> Result<Reply, ClientError<AdminError>> {
        self.client.control_request(req).await
    }

    #[cfg(windows)]
    async fn admin_request(&self, req: &Request) -> Result<Reply, ClientError<AdminError>> {
        let reply = self
            .admin
            .lock()
            .await
            .request(req)
            .await
            .map_err(ClientError::Transport)?;
        reply.into_result().map_err(ClientError::Refused)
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

    /// The daemon's app-facing health view, reduced and stamped daemon-side
    /// (version, credential backend, `schema_version`). The `ensure` version
    /// gate makes daemon/client schema skew unrepresentable in practice; the
    /// `schema_version` field is the detectable degradation if it ever isn't.
    ///
    /// # Errors
    ///
    /// The failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn health(&self) -> Result<HealthView, ClientError<AdminError>> {
        let reply = self.admin_request(&Request::Health).await?;
        reply
            .health
            .ok_or_else(|| admin_protocol_error("ok health reply missing health payload"))
    }

    /// Set the live/paper mode the whole daemon runs in. `Ok` means the
    /// daemon persisted the mode sent and now runs in it; the daemon persists
    /// the choice before it applies it. [`health`](Self::health) reports the
    /// switch as it stands.
    ///
    /// # Arguments
    ///
    /// - `mode`: the [`Mode`](crate::Mode) to run in.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them
    /// [`Code::PermissionDenied`], [`Code::Config`] (here it means only that
    /// the daemon could not write the mode file) or
    /// [`Code::Internal`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// choice may be persisted, running or not: set it again, on another handle
    /// if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended. [`health`](Self::health) shows only the mode running. Any other
    /// error leaves the mode as it was.
    pub async fn set_mode(
        &self,
        mode: datamancer_provider::Mode,
    ) -> Result<(), ClientError<AdminError>> {
        self.admin_request(&Request::SetMode { mode }).await?;
        Ok(())
    }

    /// Check `credentials` against `brokerage` for `mode`. Nothing is stored
    /// or applied, and the running providers are not touched. The daemon ends
    /// the check within
    /// [`CHECK_DEADLINE`](crate::protocol::uds::CHECK_DEADLINE): a provider
    /// that has not answered by then gives
    /// [`Outcome::Unreachable`](crate::protocol::uds::Outcome::Unreachable).
    ///
    /// # Arguments
    ///
    /// - `brokerage`: the brokerage, such as `alpaca`.
    /// - `mode`: the mode to check the key for, whatever mode the daemon
    ///   runs in.
    /// - `credentials`: the key to check.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them
    /// [`Code::UnknownProvider`] (no such brokerage), [`Code::BadRequest`]
    /// (credentials of a shape the brokerage does not take) or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn check_credentials(
        &self,
        brokerage: &ProviderId,
        mode: datamancer_provider::Mode,
        credentials: ProviderCredentials,
    ) -> Result<Check, ClientError<AdminError>> {
        self.check(brokerage, mode, Some(credentials)).await
    }

    /// Check the key `brokerage`'s entries hold for `mode`, as
    /// [`check_credentials`](Self::check_credentials) checks a given key.
    /// When no entry holds one, the check's outcome is
    /// [`Outcome::NothingHeld`](crate::protocol::uds::Outcome::NothingHeld).
    ///
    /// # Arguments
    ///
    /// - `brokerage`: the brokerage, such as `alpaca`.
    /// - `mode`: the mode to check the key for, whatever mode the daemon
    ///   runs in.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them
    /// [`Code::UnknownProvider`] (no such brokerage) or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn check_held_credentials(
        &self,
        brokerage: &ProviderId,
        mode: datamancer_provider::Mode,
    ) -> Result<Check, ClientError<AdminError>> {
        self.check(brokerage, mode, None).await
    }

    /// One `check-credentials` request: of `credentials`, or with `None` of
    /// the held key.
    async fn check(
        &self,
        brokerage: &ProviderId,
        mode: datamancer_provider::Mode,
        credentials: Option<ProviderCredentials>,
    ) -> Result<Check, ClientError<AdminError>> {
        let reply = self
            .admin_request(&Request::CheckCredentials {
                brokerage: brokerage.clone(),
                mode,
                credentials,
            })
            .await?;
        check_from(reply)
    }

    /// Report, per brokerage, whether its key was accepted, and per entry
    /// the key it holds and its state.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn provider_status(&self) -> Result<Vec<BrokerageStatus>, ClientError<AdminError>> {
        let reply = self.admin_request(&Request::ProviderStatus).await?;
        status_from(reply)
    }

    /// Store (create or rotate) provider credentials in the daemon's broker.
    /// Applies live: a configured provider reconnects with the new
    /// credentials. A key [`check_credentials`](Self::check_credentials)
    /// would answer unsendable for is refused and nothing is stored.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`],
    /// [`Code::BadRequest`], [`Code::KeyUnsendable`] (a key no check would
    /// send), [`Code::CredentialBackendUnavailable`] or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// change may be stored, running or not: make the same call again, on
    /// another handle if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended.
    /// [`get_credentials`](Self::get_credentials) shows only what is stored.
    pub async fn set_credentials(
        &self,
        provider: &ProviderId,
        credentials: ProviderCredentials,
    ) -> Result<(), ClientError<AdminError>> {
        self.admin_request(&Request::SetCredentials {
            provider: provider.clone(),
            credentials,
        })
        .await
        .map(|_| ())
    }

    /// Read back stored credentials for `provider`; `None` when none are
    /// stored.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`],
    /// [`Code::CredentialBackendUnavailable`] or [`Code::PermissionDenied`];
    /// and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn get_credentials(
        &self,
        provider: &ProviderId,
    ) -> Result<Option<ProviderCredentials>, ClientError<AdminError>> {
        let reply = self
            .admin_request(&Request::GetCredentials {
                provider: provider.clone(),
            })
            .await?;
        Ok(reply.credentials)
    }

    /// Remove stored credentials for `provider` and withdraw them from the
    /// running provider, which parks until
    /// [`set_credentials`](Self::set_credentials) delivers a pair. The reply
    /// does not wait for the key to be out of use; the full contract is on
    /// [`Request::ClearCredentials`].
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`],
    /// [`Code::CredentialBackendUnavailable`] or [`Code::PermissionDenied`];
    /// and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// change may be stored, running or not: make the same call again, on
    /// another handle if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended.
    /// [`get_credentials`](Self::get_credentials) shows only what is stored.
    pub async fn clear_credentials(
        &self,
        provider: &ProviderId,
    ) -> Result<(), ClientError<AdminError>> {
        self.admin_request(&Request::ClearCredentials {
            provider: provider.clone(),
        })
        .await
        .map(|_| ())
    }

    /// Fetch the daemon's current config.
    ///
    /// # Errors
    ///
    /// The failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    pub async fn get_config(&self) -> Result<DaemonConfig, ClientError<AdminError>> {
        let reply = self.admin_request(&Request::GetConfig).await?;
        daemon_config_from(&reply)
    }

    /// Enable (or re-configure) a compiled-in provider. `settings` is the
    /// provider's config-section shape, e.g.
    /// `json!({"account_type": "live"})`; pass `json!({})` for defaults.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`],
    /// [`Code::UnknownConfigField`], [`Code::BadRequest`] or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// change may be stored, running or not: make the same call again, on
    /// another handle if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended.
    /// [`get_config`](Self::get_config) shows only what is running.
    pub async fn configure_provider(
        &self,
        provider: &ProviderId,
        settings: serde_json::Value,
    ) -> Result<Applied, ClientError<AdminError>> {
        let reply = self
            .admin_request(&Request::ConfigureProvider {
                provider: provider.clone(),
                settings,
            })
            .await?;
        Ok(applied_from(&reply))
    }

    /// Disable a compiled-in provider. Stored credentials are untouched;
    /// re-enabling reuses them.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] for a refusal, among them [`Code::UnknownProvider`] or
    /// [`Code::PermissionDenied`]; and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    ///
    /// Where [`ClientError::may_have_taken_effect`] is true of the error, the
    /// change may be stored, running or not: make the same call again, on
    /// another handle if [`ClientError::verdict`] is
    /// [`Verdict::Relink`](crate::codes::Verdict::Relink) or the connection has
    /// ended.
    /// [`get_config`](Self::get_config) shows only what is running.
    pub async fn remove_provider(
        &self,
        provider: &ProviderId,
    ) -> Result<Applied, ClientError<AdminError>> {
        let reply = self
            .admin_request(&Request::RemoveProvider {
                provider: provider.clone(),
            })
            .await?;
        Ok(applied_from(&reply))
    }

    /// Deliberately stop the daemon (graceful drain). It returns once the
    /// daemon has accepted; the connection ends when the daemon has drained,
    /// and the calls after that fail. The event stream that came with this
    /// handle goes on to its end: its last item is
    /// [`ControlKind::SessionClosing`], unless the drain is cut short. Keep
    /// reading that stream, or drop it: one left unread can slow the daemon's
    /// drain. Returns
    /// `Ok` too when another shutdown or a stop signal got there first: the
    /// daemon answers [`Code::ShuttingDown`], or closes the connection saying
    /// that it is shutting down ([`LinkEnd::Shutdown`]).
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] with [`Code::PermissionDenied`], and the failures
    /// [common to every admin call](Self#failures-common-to-every-admin-call).
    /// One that says the connection failed can also mean that the daemon stopped
    /// before it could answer.
    ///
    /// [`ControlKind::SessionClosing`]: datamancer_core::ControlKind::SessionClosing
    pub async fn shutdown_daemon(&self) -> Result<(), ClientError<AdminError>> {
        shutdown_outcome(self.admin_request(&Request::Shutdown).await)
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

    /// Graceful close of this client (the daemon keeps running — see
    /// [`Self::shutdown_daemon`] to stop it deliberately), as
    /// [`crate::Client::close`] says. Every later call on the handle that asks
    /// the daemon something fails with [`ClientError::Ended`] once the
    /// connection has ended.
    #[cfg(not(windows))]
    pub async fn close(&self) {
        self.data().close().await;
    }

    /// Graceful close of the data plane, as [`crate::Client::close`] says for
    /// the WebSocket client. The control pipe stays open, and the admin methods
    /// go on working, until the handle is dropped. The daemon keeps running
    /// (see [`Self::shutdown_daemon`]).
    #[cfg(windows)]
    pub async fn close(&self) {
        self.data().close().await;
    }

    /// Subscribe to pushed health views on the `datamancer/health` plane (the
    /// daemon publishes on its diagnostics cadence, daemon-stamped the same
    /// way as [`Self::health`]). Late joiners immediately receive the most
    /// recent view (`history_size(1)`).
    ///
    /// This is a same-host shared-memory subscription independent of the
    /// control connection: it does not consume `self.client` and cannot fail
    /// synchronously — a setup failure (node/service open) ends the returned
    /// stream immediately instead. Drop the stream to stop the poll task.
    ///
    /// On Unix the stream does not end when the daemon dies; it stops
    /// yielding. A watcher learns the daemon is gone from the event stream
    /// ending, or from views that stop arriving on the daemon's diagnostics
    /// cadence.
    #[cfg(not(windows))]
    #[must_use]
    pub fn watch_health(&self) -> HealthStream {
        let (tx, rx) = tokio::sync::mpsc::channel::<HealthView>(4);
        tokio::task::spawn_blocking(move || {
            let Ok(node) = ::iceoryx2::prelude::NodeBuilder::new()
                .create::<::iceoryx2::prelude::ipc_threadsafe::Service>()
            else {
                return; // stream ends; caller observes termination
            };
            let Ok(subscriber) =
                datamancer_transport_iceoryx2::Iceoryx2HealthSubscriber::open(&node)
            else {
                return;
            };
            while !tx.is_closed() {
                match subscriber.receive() {
                    Ok(Some(view)) => {
                        if tx.blocking_send(view).is_err() {
                            return;
                        }
                    }
                    Ok(None) => std::thread::sleep(HEALTH_POLL_INTERVAL),
                    Err(_) => return,
                }
            }
        });
        tokio_stream::wrappers::ReceiverStream::new(rx)
    }

    /// Windows hybrid health push (WS-loopback, not iceoryx2 shm).
    /// The subscription is established **eagerly at [`Self::ensure`]** (a
    /// `watch-health` op over the WS data socket): the daemon then pushes
    /// daemon-stamped [`HealthView`]s on its diagnostics cadence, demuxed onto
    /// a dedicated channel by the WS reader task. This method hands out that
    /// stream.
    ///
    /// Two Windows-only nuances vs. the unix iceoryx2 arm, both consequences of
    /// the push riding the single WS socket (subscribed once) rather than an
    /// independent shm plane:
    /// - **Single-shot:** the first call returns the live stream; later calls
    ///   return an already-ended stream (the unix arm can be called repeatedly,
    ///   each opening a fresh shm subscriber).
    /// - **Silent degradation preserved:** if the eager subscribe failed at
    ///   `ensure` (it does not fail `ensure`), this returns an immediately-ended
    ///   stream — matching the unix contract that a setup failure just ends the
    ///   stream. The `&self`, infallible signature is identical across platforms.
    #[cfg(windows)]
    #[must_use]
    pub fn watch_health(&self) -> HealthStream {
        // A poisoned lock (impossible here — the guard is never held across a
        // panic-prone section) degrades to an ended stream rather than
        // panicking, keeping this truly infallible like the unix arm.
        self.health
            .lock()
            .ok()
            .and_then(|mut slot| slot.take())
            .unwrap_or_else(ended_health_stream)
    }
}

/// An immediately-ended [`HealthStream`] (sender dropped): the Windows
/// `watch_health` fallback when no live health subscription is available.
#[cfg(windows)]
fn ended_health_stream() -> HealthStream {
    let (_tx, rx) = tokio::sync::mpsc::channel::<HealthView>(1);
    tokio_stream::wrappers::ReceiverStream::new(rx)
}

/// Push stream of daemon-stamped [`HealthView`]s (the `datamancer/health`
/// plane; the daemon publishes on its diagnostics cadence). The stream ends
/// if the subscription fails; drop the stream to stop the poll task.
pub type HealthStream = tokio_stream::wrappers::ReceiverStream<HealthView>;

/// Idle-poll sleep for [`AppHandle::watch_health`] (unix iceoryx2 arm only —
/// the Windows arm consumes a pushed WS channel, no polling). Not derived from
/// [`EnsureConfig::poll_interval`]: that value lives on the one-shot `ensure`
/// config and isn't retained on `AppHandle`, and this loop's cadence is
/// bounded above by the daemon's independent diagnostics publish interval
/// regardless, so a fixed short poll is simplest.
#[cfg(not(windows))]
const HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Construct an admin-plane transport `Protocol` error (a malformed ok reply
/// from the control plane). The concrete transport type is [`AdminError`],
/// which differs by platform (iceoryx2 UDS on unix, named pipe on Windows).
#[cfg(not(windows))]
fn admin_protocol_error(msg: &str) -> ClientError<AdminError> {
    ClientError::Transport(Iceoryx2ClientError::Protocol(msg.to_string()))
}
#[cfg(windows)]
fn admin_protocol_error(msg: &str) -> ClientError<AdminError> {
    ClientError::Transport(PipeControlError::Protocol(msg.to_string()))
}

/// Map an ok `get-config` reply to [`DaemonConfig`], or a transport error if
/// the reply is missing its `config` payload.
fn daemon_config_from(reply: &Reply) -> Result<DaemonConfig, ClientError<AdminError>> {
    let config = reply
        .config
        .clone()
        .ok_or_else(|| admin_protocol_error("ok get-config reply missing config payload"))?;
    Ok(DaemonConfig {
        config,
        restart_required: reply.restart_required.unwrap_or(false),
    })
}

/// A shutdown's outcome: the daemon stopping because of an earlier shutdown
/// or a stop signal is the outcome the asker wanted, whether it says so or
/// closes the connection before it answers.
fn shutdown_outcome(
    reply: Result<Reply, ClientError<AdminError>>,
) -> Result<(), ClientError<AdminError>> {
    match reply {
        Ok(_) | Err(ClientError::Ended(LinkEnd::Shutdown)) => Ok(()),
        Err(ClientError::Refused(refusal)) if refusal.code == Code::ShuttingDown => Ok(()),
        Err(e) => Err(e),
    }
}

/// The check carried by an ok `check-credentials` reply.
fn check_from(reply: Reply) -> Result<Check, ClientError<AdminError>> {
    reply
        .check
        .ok_or_else(|| admin_protocol_error("ok check-credentials reply missing check payload"))
}

/// The rows carried by an ok `provider-status` reply.
fn status_from(reply: Reply) -> Result<Vec<BrokerageStatus>, ClientError<AdminError>> {
    reply
        .brokerages
        .ok_or_else(|| admin_protocol_error("ok provider-status reply missing brokerages payload"))
}

/// How an ok config-mutation reply says it took effect; a reply that does
/// not say reads [`Applied::Live`].
fn applied_from(reply: &Reply) -> Applied {
    reply.applied.unwrap_or(Applied::Live)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::codes::{Refusal, Verdict};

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

    /// A shutdown someone else already started still stops the daemon, so
    /// the asker hears it succeeded; other refusals and failures stay errors.
    #[test]
    fn a_shutdown_already_under_way_counts_as_done() {
        let refused = |code: Code| -> Result<Reply, ClientError<AdminError>> {
            Err(ClientError::Refused(Refusal::new(
                code,
                Verdict::Relink,
                "",
            )))
        };
        assert!(shutdown_outcome(Ok(Reply::ok())).is_ok());
        assert!(shutdown_outcome(refused(Code::ShuttingDown)).is_ok());
        assert!(matches!(
            shutdown_outcome(refused(Code::PermissionDenied)),
            Err(ClientError::Refused(Refusal { code, .. })) if code == Code::PermissionDenied
        ));
    }

    /// A daemon that said it was shutting down and closed the connection
    /// before its answer came has stopped; any other end says nothing of it.
    #[test]
    fn a_connection_the_shutdown_ended_counts_as_done() {
        assert!(shutdown_outcome(Err(ClientError::Ended(LinkEnd::Shutdown))).is_ok());
        for end in [
            LinkEnd::Closed,
            LinkEnd::lost("gone"),
            LinkEnd::unreadable("not JSON"),
        ] {
            let outcome = shutdown_outcome(Err(ClientError::Ended(end.clone())));
            assert!(
                matches!(&outcome, Err(ClientError::Ended(e)) if *e == end),
                "{outcome:?}"
            );
        }
    }

    #[test]
    fn applied_from_maps_restart_required() {
        let reply = Reply::applied_restart_required();
        assert_eq!(applied_from(&reply), Applied::RestartRequired);
    }

    #[test]
    fn applied_from_maps_live() {
        let reply = Reply::applied_live();
        assert_eq!(applied_from(&reply), Applied::Live);
    }

    #[test]
    fn applied_from_defaults_to_live_when_absent() {
        let reply = Reply::from_config(serde_json::json!({}), false);
        assert!(reply.applied.is_none());
        assert_eq!(applied_from(&reply), Applied::Live);
    }

    #[test]
    fn daemon_config_from_reads_config_and_restart_flag() {
        let reply = Reply::from_config(serde_json::json!({"providers": {}}), true);
        let config = daemon_config_from(&reply).expect("config payload present");
        assert_eq!(config.config, serde_json::json!({"providers": {}}));
        assert!(config.restart_required);
    }

    #[test]
    fn daemon_config_from_missing_config_is_transport_error() {
        let reply = Reply::applied_live();
        match daemon_config_from(&reply) {
            // The concrete transport type is `AdminError` (platform-specific);
            // assert on its `Display` so the test holds on both the iceoryx2
            // (unix) and named-pipe (Windows) admin errors.
            Err(ClientError::Transport(e)) => {
                assert!(e.to_string().contains("config"));
            }
            other => panic!("expected Transport(_), got {other:?}"),
        }
    }

    #[test]
    fn check_from_reads_the_check() {
        let check = Check::accepted();
        let reply = Reply::checked(check.clone());
        assert_eq!(check_from(reply).expect("check present"), check);
    }

    #[test]
    fn check_from_missing_check_is_transport_error() {
        match check_from(Reply::ok()) {
            Err(ClientError::Transport(e)) => assert!(e.to_string().contains("check")),
            other => panic!("expected Transport(_), got {other:?}"),
        }
    }

    #[test]
    fn status_from_reads_the_brokerages() {
        assert_eq!(
            status_from(Reply::from_status(Vec::new())).expect("brokerages present"),
            Vec::new()
        );
    }

    #[test]
    fn status_from_missing_brokerages_is_transport_error() {
        match status_from(Reply::ok()) {
            Err(ClientError::Transport(e)) => assert!(e.to_string().contains("brokerages")),
            other => panic!("expected Transport(_), got {other:?}"),
        }
    }
}
