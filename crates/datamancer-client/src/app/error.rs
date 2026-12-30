use std::path::PathBuf;
use std::time::Duration;

use crate::ClientError;
use crate::codes::Refusal;
use crate::connect::{ConnectCause, ConnectError};
#[cfg(not(windows))]
use crate::iceoryx2::Iceoryx2ClientError;

/// Why a spawned daemon never became ready (inside
/// [`EnsureFailure::ReadyTimeout`]).
#[derive(Debug)]
pub(super) enum Unready {
    /// The spawned process exited before the socket answered — and a
    /// subsequent connect never succeeded either (a lost spawn race whose
    /// winner answers is success, not this).
    DaemonExited {
        status: Option<i32>,
        /// Tail of the daemon log (best effort; empty if unreadable).
        stderr_tail: String,
    },
    /// The process appears alive but the socket never answered a ping.
    Unresponsive {
        /// The final probe's diagnostic reason (connect refused, stale
        /// socket, bad reply…). `None` only if no probe ran.
        last_ping_failure: Option<String>,
    },
}

impl std::fmt::Display for Unready {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DaemonExited {
                status,
                stderr_tail,
            } => {
                let status = status.map_or_else(|| "unknown".to_string(), |s| s.to_string());
                write!(
                    f,
                    "daemon exited (status: {status}), stderr tail: {stderr_tail}"
                )
            }
            Self::Unresponsive {
                last_ping_failure: Some(reason),
            } => write!(f, "daemon unresponsive: {reason}"),
            Self::Unresponsive {
                last_ping_failure: None,
            } => write!(f, "daemon unresponsive (no probe completed)"),
        }
    }
}

/// Failure to find-or-spawn-and-connect a daemon.
#[derive(Debug, thiserror::Error)]
pub(super) enum EnsureFailure {
    /// Neither set nor derivable: the control socket's path, or the daemon
    /// log's. Both stem from the same no-home-dir condition.
    #[error(
        "no control-socket (or daemon-log) path: no platform default derivable \
         (no home/runtime dir); set EnsureConfig::control_socket/log_path explicitly"
    )]
    NoDefaultPath,
    /// No daemon can bind the control endpoint, so none was started.
    #[cfg(unix)]
    #[error("the control endpoint at {endpoint} cannot be used: {reason}", endpoint = endpoint.display())]
    EndpointUnusable { endpoint: PathBuf, reason: String },
    /// No daemon answers at the control endpoint, and `reason` says why none is
    /// started.
    #[cfg(unix)]
    #[error("no daemon answers at {endpoint}: {reason}", endpoint = endpoint.display())]
    NotRunning { endpoint: PathBuf, reason: String },
    /// The binary's path names no file.
    #[error("no daemon binary at {binary}", binary = binary.display())]
    BinaryMissing { binary: PathBuf },
    /// The binary is there and did not start.
    #[error("the binary at {binary} cannot be run: {source}", binary = binary.display())]
    SpawnFailed {
        binary: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// The log file the spawned daemon's output goes to cannot be prepared,
    /// so no daemon was started.
    #[error("cannot open the daemon log at {path}: {source}", path = path.display())]
    LogUnusable {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    /// The daemon at the control socket answered a `ping` with a refusal.
    #[error("the daemon refused the ping: {0}")]
    Refused(Refusal),
    #[error("daemon not ready within {timeout:?}: {diagnosis}")]
    ReadyTimeout {
        timeout: Duration,
        diagnosis: Unready,
    },
    /// The daemon is of a version this client does not talk to, as its
    /// `ping` reports it or, off Windows, as the connection that follows
    /// does.
    #[error("version skew: daemon {daemon} incompatible with client {client}")]
    VersionSkew {
        /// The version the daemon answered with.
        daemon: String,
        /// This client's version.
        client: String,
    },
    /// The data-plane client failed to connect. On unix this is the iceoryx2
    /// client (control + shm), whose version skew is
    /// [`Self::VersionSkew`] instead; on Windows the hybrid's WS-loopback data
    /// client.
    #[cfg(not(windows))]
    #[error(transparent)]
    Connect(ClientError<Iceoryx2ClientError>),
    #[cfg(windows)]
    #[error(transparent)]
    Connect(#[from] ClientError<crate::ws::WsClientError>),
    /// The Windows hybrid's admin (named-pipe control) plane failed to connect.
    /// Distinct from [`Self::Connect`] (the WS data plane) — the two planes are
    /// independent connections on Windows.
    #[cfg(windows)]
    #[error("admin control pipe connect failed: {0}")]
    AdminConnect(#[from] crate::pipe_control::PipeControlError),
}

#[cfg(not(windows))]
impl From<ClientError<Iceoryx2ClientError>> for EnsureFailure {
    fn from(err: ClientError<Iceoryx2ClientError>) -> Self {
        match err {
            ClientError::Transport(Iceoryx2ClientError::VersionSkew { daemon, client }) => {
                Self::VersionSkew { daemon, client }
            }
            err => Self::Connect(err),
        }
    }
}

/// A failed find-or-spawn, retried as [`Ensure`](super::Ensure#failures) lists.
impl From<EnsureFailure> for ConnectError {
    fn from(err: EnsureFailure) -> Self {
        match err {
            EnsureFailure::NoDefaultPath | EnsureFailure::LogUnusable { .. } => {
                Self::fatal(ConnectCause::NotReady(err.to_string()))
            }
            #[cfg(unix)]
            EnsureFailure::EndpointUnusable { endpoint, reason } => {
                Self::fatal(ConnectCause::EndpointUnusable { endpoint, reason })
            }
            #[cfg(unix)]
            EnsureFailure::NotRunning { endpoint, reason } => {
                Self::retryable(ConnectCause::NotRunning { endpoint, reason })
            }
            EnsureFailure::BinaryMissing { binary } => {
                Self::fatal(ConnectCause::DaemonMissing { binary })
            }
            // "Not found" with the binary there: what it needs to start (its
            // interpreter, its loader) is missing, and stays so on a retry.
            EnsureFailure::SpawnFailed { ref source, .. }
                if source.kind() == std::io::ErrorKind::NotFound =>
            {
                Self::fatal(ConnectCause::Transport(err.to_string()))
            }
            EnsureFailure::SpawnFailed { .. } => {
                Self::retryable(ConnectCause::Transport(err.to_string()))
            }
            EnsureFailure::ReadyTimeout { timeout, diagnosis } => Self::retryable(
                ConnectCause::NotReady(format!("{diagnosis}, waited {timeout:?}")),
            ),
            EnsureFailure::Refused(refusal) => Self::refused(refusal),
            EnsureFailure::VersionSkew { daemon, client } => {
                Self::fatal(ConnectCause::VersionSkew { daemon, client })
            }
            EnsureFailure::Connect(err) => err.into(),
            #[cfg(windows)]
            EnsureFailure::AdminConnect(_) => {
                Self::retryable(ConnectCause::Transport(err.to_string()))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;
    use crate::codes::{Code, Refusal, Verdict};

    fn spawn_failed(kind: io::ErrorKind) -> EnsureFailure {
        EnsureFailure::SpawnFailed {
            binary: PathBuf::from("/bundle/datamancerd"),
            source: io::Error::from(kind),
        }
    }

    fn refused(verdict: Verdict) -> (EnsureFailure, Refusal) {
        let refusal = Refusal::new(Code::DuplicateClient, verdict, "refused");
        (
            EnsureFailure::Connect(ClientError::Refused(refusal.clone())),
            refusal,
        )
    }

    #[test]
    fn each_ensure_failure_maps_to_its_cause_and_retry() {
        let no_path = ConnectError::from(EnsureFailure::NoDefaultPath);
        assert!(!no_path.retry);
        assert!(matches!(no_path.cause, ConnectCause::NotReady(_)));

        assert_eq!(
            ConnectError::from(EnsureFailure::BinaryMissing {
                binary: PathBuf::from("/bundle/datamancerd"),
            }),
            ConnectError::fatal(ConnectCause::DaemonMissing {
                binary: PathBuf::from("/bundle/datamancerd"),
            })
        );

        let cannot_run = ConnectError::from(spawn_failed(io::ErrorKind::NotFound));
        assert!(!cannot_run.retry);
        assert!(
            matches!(&cannot_run.cause, ConnectCause::Transport(text)
                if text.contains("/bundle/datamancerd") && text.contains("cannot be run")),
            "{cannot_run:?}"
        );

        for kind in [io::ErrorKind::NotFound, io::ErrorKind::PermissionDenied] {
            let no_log = ConnectError::from(EnsureFailure::LogUnusable {
                path: PathBuf::from("/logs/daemon.log"),
                source: io::Error::from(kind),
            });
            assert!(!no_log.retry, "{no_log:?}");
            assert!(
                matches!(&no_log.cause, ConnectCause::NotReady(text)
                    if text.contains("/logs/daemon.log") && text.contains(&io::Error::from(kind).to_string())),
                "{no_log:?}"
            );
        }

        let denied = ConnectError::from(spawn_failed(io::ErrorKind::PermissionDenied));
        assert!(denied.retry);
        assert!(
            matches!(&denied.cause, ConnectCause::Transport(text) if text.contains("/bundle/datamancerd")),
            "{denied:?}"
        );

        let slow = ConnectError::from(EnsureFailure::ReadyTimeout {
            timeout: Duration::from_secs(10),
            diagnosis: Unready::Unresponsive {
                last_ping_failure: Some("connect refused".into()),
            },
        });
        assert!(slow.retry);
        assert!(
            matches!(&slow.cause, ConnectCause::NotReady(text)
                if text.contains("connect refused") && text.contains("10s")),
            "{slow:?}"
        );

        assert_eq!(
            ConnectError::from(EnsureFailure::VersionSkew {
                daemon: "9.0.0".into(),
                client: "1.0.0".into(),
            }),
            ConnectError::fatal(ConnectCause::VersionSkew {
                daemon: "9.0.0".into(),
                client: "1.0.0".into(),
            })
        );

        for (verdict, retry) in [
            (Verdict::Later, true),
            (Verdict::Relink, true),
            (Verdict::Refused, false),
        ] {
            let (_, refusal) = refused(verdict);
            assert_eq!(
                ConnectError::from(EnsureFailure::Refused(refusal.clone())),
                ConnectError {
                    retry,
                    cause: ConnectCause::Refused(refusal),
                },
                "a refused ping, {verdict:?}"
            );
            let (err, refusal) = refused(verdict);
            assert_eq!(
                ConnectError::from(err),
                ConnectError {
                    retry,
                    cause: ConnectCause::Refused(refusal),
                },
                "{verdict:?}"
            );
        }

        let timed_out = ConnectError::from(EnsureFailure::Connect(ClientError::TimedOut));
        assert!(timed_out.retry);
        assert!(matches!(timed_out.cause, ConnectCause::Transport(_)));
    }

    /// A skew the connect found, had it stayed inside the connect's error,
    /// reads as the skew `ping` reports.
    #[cfg(not(windows))]
    #[test]
    fn a_skew_inside_a_connect_failure_is_a_version_skew() {
        let skew = ClientError::Transport(Iceoryx2ClientError::VersionSkew {
            daemon: "9.0.0".into(),
            client: "1.0.0".into(),
        });

        assert_eq!(
            ConnectError::from(EnsureFailure::Connect(skew)),
            ConnectError::fatal(ConnectCause::VersionSkew {
                daemon: "9.0.0".into(),
                client: "1.0.0".into(),
            })
        );
    }

    #[cfg(windows)]
    #[test]
    fn a_failed_pipe_connect_is_retried_as_transport() {
        let err = ConnectError::from(EnsureFailure::AdminConnect(
            crate::pipe_control::PipeControlError::Protocol("no pipe".into()),
        ));

        assert!(err.retry);
        assert!(
            matches!(&err.cause, ConnectCause::Transport(text) if text.contains("no pipe")),
            "{err:?}"
        );
    }
}
