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

pub use crate::protocol::uds::Applied;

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
    /// The datamancerd binary to spawn if none is running. Explicit — no
    /// `PATH` search (a bundling app knows its sidecar's location; guessing
    /// invites version skew and PATH hijack).
    pub daemon_binary: PathBuf,
    /// Daemon config file. `None` = the daemon's platform default (which
    /// self-scaffolds on first run).
    pub config_path: Option<PathBuf>,
    /// Control socket. `None` = `crate::default_control_socket()`.
    ///
    /// On unix a path that ends in no file's name, or that no socket address can
    /// hold, is refused. No daemon is started for a symlink, or for a path too
    /// long for the daemon to bind, which the error names. One that answers there
    /// all the same is connected to.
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

#[cfg(test)]
mod tests {
    use super::*;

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
