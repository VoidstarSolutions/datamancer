//! For an app on the daemon's host: [`Ensure`] finds a running daemon or
//! spawns one and connects, and the link it yields carries an
//! [`AdminHandle`] beside its client.
//!
//! Adds **no** protocol semantics — every capability maps to control-surface
//! ops a hand-rolled client could issue. Spawn is detached and unsupervised:
//! the daemon is a shared host service that outlives the app that spawned it;
//! if it dies, the event stream ends and the app asks its [`Ensure`] for
//! another link. A health stream rides the same session and ends with it too.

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

/// The daemon's current configuration (TOML as JSON) and whether it takes a
/// restart to fully apply.
#[derive(Debug, Clone, PartialEq)]
pub struct DaemonConfig {
    pub config: serde_json::Value,
    pub restart_required: bool,
}

pub use crate::protocol::control::Applied;

use std::path::PathBuf;
use std::time::Duration;

#[cfg(not(windows))]
use crate::iceoryx2::{Iceoryx2Client, Iceoryx2ClientError};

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

/// Transport error surfaced by the [`AdminHandle`]'s calls. Unix: the iceoryx2 client's
/// error (control is UDS). Windows: the named-pipe control error (admin stays
/// on the owner-DACL pipe). Daemon rejections are `ClientError::Refused` with a
/// stable code regardless; this is only the transport-failure type.
#[cfg(not(windows))]
pub type AdminError = Iceoryx2ClientError;
#[cfg(windows)]
pub type AdminError = PipeControlError;

/// Default WS-loopback data endpoint for the Windows hybrid, used when
/// [`EnsureConfig::ws_data_url`] is `None`. Must match the daemon's `[ws]`
/// loopback scaffold in `datamancerd`'s `paths::default_config_toml`
/// (`bind = "127.0.0.1"`, `port = 9001`) — changing the scaffold port there
/// requires updating this default (or setting `ws_data_url` explicitly).
#[cfg(windows)]
const DEFAULT_WS_DATA_ENDPOINT: &str = "ws://127.0.0.1:9001";

/// Gate the connection on the daemon's reported version.
fn check_version(daemon: &str) -> Result<(), error::EnsureFailure> {
    let client = env!("CARGO_PKG_VERSION");
    if crate::version::compatible(client, daemon) {
        Ok(())
    } else {
        Err(error::EnsureFailure::VersionSkew {
            daemon: daemon.to_string(),
            client: client.to_string(),
        })
    }
}

/// What an [`Ensure`] finds or spawns, and how it connects.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EnsureConfig {
    /// How to start a daemon if none is running. `None` finds a running one and
    /// starts none, as [`Self::running_only`] sets.
    pub spawn: Option<SpawnConfig>,
    /// Control socket. `None` = `crate::default_control_socket()`.
    ///
    /// On unix a path that ends in no file's name, or that no socket address can
    /// hold, is refused. No daemon is started for a symlink, or for a path too
    /// long for the daemon to bind, which the error names. One that answers there
    /// all the same is connected to.
    pub control_socket: Option<PathBuf>,
    /// What this client's name starts with. Each connect says
    /// `hello` as `{client_name}-{pid}-{attempt}`, with this process's id and
    /// the attempt [`Connect::connect`](crate::Connect::connect) was given,
    /// and the daemon refuses a name one of its live sessions has. A connect
    /// fails at once, on every platform and with no daemon started, unless the
    /// whole name passes
    /// [`check_remote_client_name`](crate::protocol::control::check_remote_client_name)
    /// at the longest process id and attempt: this may be up to
    /// [`Self::MAX_CLIENT_NAME`] bytes, with no control character.
    pub client_name: String,
    /// Forwarded to the iceoryx2 client (idle poll sleep).
    pub poll_interval: Duration,
    /// The bound on the events the link's client holds that are not yet read
    /// from its event stream. It is the
    /// [`event_buffer`](crate::iceoryx2::Iceoryx2Config::event_buffer) of the
    /// iceoryx2 client off Windows, where a full one slows the daemon and drops
    /// nothing, and that of the WebSocket client on Windows, where events past
    /// [it](crate::ws::WsConfig::event_buffer) are dropped and told as a `Gap`.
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
    /// The longest [`Self::client_name`], in bytes: the name of the longest
    /// process id and attempt is then one the daemon takes on every platform.
    pub const MAX_CLIENT_NAME: usize =
        crate::protocol::control::MAX_REMOTE_CLIENT_NAME - "-4294967295-4294967295".len();

    /// Find a running daemon, or start one as `spawn` says. Defaults: 1 ms poll,
    /// platform control socket, and the event buffer of the client a link has:
    /// [`Iceoryx2Config::DEFAULT_EVENT_BUFFER`](crate::iceoryx2::Iceoryx2Config::DEFAULT_EVENT_BUFFER)
    /// off Windows, and the larger
    /// [`WsConfig::DEFAULT_EVENT_BUFFER`](crate::ws::WsConfig::DEFAULT_EVENT_BUFFER)
    /// on Windows.
    ///
    /// # Arguments
    ///
    /// * `spawn` - how to start a daemon, a [`SpawnConfig`].
    /// * `client_name` - the name the daemon knows this client by.
    #[must_use]
    pub fn new(spawn: SpawnConfig, client_name: impl Into<String>) -> Self {
        Self {
            spawn: Some(spawn),
            ..Self::running_only(client_name)
        }
    }

    /// Find a running daemon and never start one, with the defaults of
    /// [`Self::new`].
    ///
    /// # Arguments
    ///
    /// * `client_name` - the name the daemon knows this client by.
    #[must_use]
    pub fn running_only(client_name: impl Into<String>) -> Self {
        Self {
            spawn: None,
            control_socket: None,
            client_name: client_name.into(),
            poll_interval: crate::iceoryx2::Iceoryx2Config::DEFAULT_POLL_INTERVAL,
            event_buffer: if cfg!(windows) {
                crate::ws::WsConfig::DEFAULT_EVENT_BUFFER
            } else {
                crate::iceoryx2::Iceoryx2Config::DEFAULT_EVENT_BUFFER
            },
            #[cfg(windows)]
            ws_data_url: None,
        }
    }
}

/// How [`Ensure`] starts a daemon.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SpawnConfig {
    /// The datamancerd binary. Explicit — no
    /// `PATH` search (a bundling app knows its sidecar's location; guessing
    /// invites version skew and PATH hijack): a name alone is a file in the
    /// current directory.
    pub binary: PathBuf,
    /// Daemon config file. `None` = the daemon's platform default (which
    /// self-scaffolds on first run). A path with a NUL byte in it is refused.
    pub config_path: Option<PathBuf>,
    /// The daemon's stdout/stderr destination. `None` = the platform
    /// default (`crate::paths::default_daemon_log()`). A FIFO that nobody reads is
    /// refused.
    pub log_path: Option<PathBuf>,
    /// Bound on spawn-to-ready. Default 10 s.
    /// One too long for the clock to count, such as [`Duration::MAX`], is no
    /// bound: a daemon that exits and leaves none answering is then waited on for
    /// ever.
    pub ready_timeout: Duration,
}

impl SpawnConfig {
    /// Start `binary`, with a 10 s ready timeout and the platform's config and
    /// log paths.
    ///
    /// # Arguments
    ///
    /// * `binary` - the daemon's binary, as [`Self::binary`].
    #[must_use]
    pub fn new(binary: impl Into<PathBuf>) -> Self {
        Self {
            binary: binary.into(),
            config_path: None,
            log_path: None,
            ready_timeout: Duration::from_secs(10),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The link's client starts with the event buffer of its transport.
    #[test]
    fn the_event_buffer_starts_as_the_platforms_client_has_it() {
        let expected = if cfg!(windows) { 65_536 } else { 8192 };
        assert_eq!(EnsureConfig::running_only("c").event_buffer, expected);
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
            Err(error::EnsureFailure::VersionSkew { daemon, client }) => {
                assert_eq!(daemon, skewed);
                assert_eq!(client, env!("CARGO_PKG_VERSION"));
            }
            other => panic!("expected VersionSkew, got {other:?}"),
        }
        assert!(check_version(env!("CARGO_PKG_VERSION")).is_ok());
    }
}
