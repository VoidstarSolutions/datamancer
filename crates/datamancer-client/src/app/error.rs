use std::path::PathBuf;
use std::time::Duration;

use crate::ClientError;
use crate::codes::Refusal;
use crate::connect::{ConnectCause, ConnectError, PathSetting};
use crate::faults::stands;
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

/// Failure to find-or-spawn-and-connect a daemon. It is reported as the
/// [`ConnectError`] it converts to, which holds the message.
#[derive(Debug)]
pub(super) enum EnsureFailure {
    /// The client's name could make one the daemon refuses, so none was
    /// started or looked for.
    BadClientName(Refusal),
    /// The path that `setting` holds is neither set nor derivable, for want of a
    /// home or runtime directory.
    NoDefaultPath { setting: PathSetting },
    /// No daemon can bind the control endpoint, or this process cannot use it
    /// whatever daemon starts.
    EndpointUnusable { endpoint: PathBuf, reason: String },
    /// No daemon answers at the control endpoint, and `reason` says why none is
    /// started.
    NotRunning { endpoint: PathBuf, reason: String },
    /// The control endpoint gave no answer, which does not tell whether a daemon
    /// runs there, and `reason` says why none is started.
    NoAnswer { endpoint: PathBuf, reason: String },
    /// The path of the daemon's config file is one that no program can be given,
    /// so no daemon was started.
    ConfigUnusable { path: PathBuf, reason: &'static str },
    /// The binary's path names no file.
    BinaryMissing { binary: PathBuf },
    /// The binary is there and did not start.
    SpawnFailed {
        binary: PathBuf,
        source: std::io::Error,
    },
    /// The log file the spawned daemon's output goes to cannot be prepared,
    /// so no daemon was started.
    LogUnusable {
        path: PathBuf,
        source: std::io::Error,
    },
    /// The daemon at the control socket answered a `ping` with a refusal.
    Refused(Refusal),
    ReadyTimeout {
        timeout: Duration,
        diagnosis: Unready,
    },
    /// The daemon is of a version this client does not talk to, as its
    /// `ping` reports it or as the connection that follows does.
    VersionSkew {
        /// The version the daemon answered with.
        daemon: String,
        /// This client's version.
        client: String,
    },
    /// The data-plane client failed to connect. On unix this is the iceoryx2
    /// client (control + shm); on Windows the hybrid's WS-loopback data
    /// client. The version skew of either is [`Self::VersionSkew`] instead.
    #[cfg(not(windows))]
    Connect(ClientError<Iceoryx2ClientError>),
    #[cfg(windows)]
    Connect(ClientError<crate::ws::WsClientError>),
    /// The Windows hybrid's admin (named-pipe control) plane failed to connect.
    /// Distinct from [`Self::Connect`] (the WS data plane) — the two planes are
    /// independent connections on Windows.
    #[cfg(windows)]
    AdminConnect(Iceoryx2ClientError),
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

#[cfg(windows)]
impl From<ClientError<crate::ws::WsClientError>> for EnsureFailure {
    fn from(err: ClientError<crate::ws::WsClientError>) -> Self {
        match err {
            ClientError::Transport(crate::ws::WsClientError::VersionSkew { daemon, client }) => {
                Self::VersionSkew { daemon, client }
            }
            err => Self::Connect(err),
        }
    }
}

/// Whether a daemon that did not start for `fault` will not on a later try
/// either. "Not found" is the fault of one whose interpreter or loader is
/// missing.
pub(super) fn start_fault_stands(fault: &std::io::Error) -> bool {
    stands(fault) || fault.kind() == std::io::ErrorKind::NotFound
}

/// A failed find-or-spawn, retried as [`Ensure`](super::Ensure#failures) lists.
impl From<EnsureFailure> for ConnectError {
    fn from(err: EnsureFailure) -> Self {
        use std::io::ErrorKind::{AlreadyExists, NotFound};

        match err {
            EnsureFailure::NoDefaultPath { setting } => {
                Self::fatal(ConnectCause::NoDefaultPath { setting })
            }
            EnsureFailure::EndpointUnusable { endpoint, reason } => {
                Self::fatal(ConnectCause::EndpointUnusable { endpoint, reason })
            }
            EnsureFailure::NotRunning { endpoint, reason } => {
                Self::retryable(ConnectCause::NotRunning { endpoint, reason })
            }
            EnsureFailure::NoAnswer { endpoint, reason } => Self::retryable(
                ConnectCause::Transport(format!("no answer at {}: {reason}", endpoint.display())),
            ),
            EnsureFailure::ConfigUnusable { path, reason } => {
                Self::fatal(ConnectCause::ConfigUnusable {
                    path,
                    reason: reason.to_string(),
                })
            }
            // The log and its directory are created if missing: "already
            // exists" is something other than a directory where the log's is
            // to be, and "not found" on unix a dangling symlink. On Windows it
            // is also a drive or a share that is away, which may come back.
            EnsureFailure::LogUnusable { path, source } => Self {
                retry: !(stands(&source)
                    || source.kind() == AlreadyExists
                    || (cfg!(unix) && source.kind() == NotFound)),
                cause: ConnectCause::LogUnusable {
                    path,
                    reason: source.to_string(),
                },
            },
            EnsureFailure::BinaryMissing { binary } => {
                Self::fatal(ConnectCause::DaemonMissing { binary })
            }
            EnsureFailure::SpawnFailed { binary, source } => Self {
                retry: !start_fault_stands(&source),
                cause: ConnectCause::BinaryUnusable {
                    binary,
                    reason: source.to_string(),
                },
            },
            EnsureFailure::ReadyTimeout { timeout, diagnosis } => Self::retryable(
                ConnectCause::NotReady(format!("{diagnosis}, waited {timeout:?}")),
            ),
            EnsureFailure::BadClientName(refusal) | EnsureFailure::Refused(refusal) => {
                Self::refused(refusal)
            }
            EnsureFailure::VersionSkew { daemon, client } => {
                Self::fatal(ConnectCause::VersionSkew { daemon, client })
            }
            // It answered its `ping` just now, and may be the daemon this
            // attempt started, so it is not reported as `NotRunning`.
            // On Windows the pipe's own arm below does the same.
            #[cfg(not(windows))]
            EnsureFailure::Connect(ClientError::Transport(
                gone @ Iceoryx2ClientError::NotRunning { .. },
            )) => Self::retryable(ConnectCause::Transport(gone.to_string())),
            EnsureFailure::Connect(err) => err.into(),
            #[cfg(windows)]
            EnsureFailure::AdminConnect(err @ Iceoryx2ClientError::EndpointUnusable { .. }) => {
                err.into()
            }
            #[cfg(windows)]
            EnsureFailure::AdminConnect(err) => Self::retryable(ConnectCause::Transport(format!(
                "admin control pipe connect failed: {err}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io;

    use super::*;
    use crate::codes::{Code, Refusal, Verdict};

    fn refused(verdict: Verdict) -> (EnsureFailure, Refusal) {
        let refusal = Refusal::new(Code::DuplicateClient, verdict, "refused");
        (
            EnsureFailure::Connect(ClientError::Refused(refusal.clone())),
            refusal,
        )
    }

    #[test]
    fn each_ensure_failure_maps_to_its_cause_and_retry() {
        let setting = PathSetting::DaemonLog;
        let no_path = ConnectError::from(EnsureFailure::NoDefaultPath { setting });
        assert_eq!(
            no_path,
            ConnectError::fatal(ConnectCause::NoDefaultPath { setting })
        );
        assert!(
            no_path.to_string().contains("SpawnConfig::log_path"),
            "{no_path}"
        );

        assert_eq!(
            ConnectError::from(EnsureFailure::BinaryMissing {
                binary: PathBuf::from("/bundle/datamancerd"),
            }),
            ConnectError::fatal(ConnectCause::DaemonMissing {
                binary: PathBuf::from("/bundle/datamancerd"),
            })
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

    /// Whether a log fault and a spawn fault, each of `source`, are retried.
    fn retried(source: &dyn Fn() -> io::Error) -> [bool; 2] {
        let no_log = ConnectError::from(EnsureFailure::LogUnusable {
            path: PathBuf::from("/logs/daemon.log"),
            source: source(),
        });
        assert_eq!(
            no_log.cause,
            ConnectCause::LogUnusable {
                path: PathBuf::from("/logs/daemon.log"),
                reason: source().to_string(),
            }
        );
        let no_spawn = ConnectError::from(EnsureFailure::SpawnFailed {
            binary: PathBuf::from("/bundle/datamancerd"),
            source: source(),
        });
        assert_eq!(
            no_spawn.cause,
            ConnectCause::BinaryUnusable {
                binary: PathBuf::from("/bundle/datamancerd"),
                reason: source().to_string(),
            }
        );
        [no_log.retry, no_spawn.retry]
    }

    #[test]
    fn an_io_fault_is_retried_only_if_it_can_pass_by_itself() {
        for kind in [
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::NotADirectory,
            io::ErrorKind::IsADirectory,
            io::ErrorKind::ReadOnlyFilesystem,
            io::ErrorKind::InvalidInput,
            io::ErrorKind::InvalidFilename,
        ] {
            assert_eq!(
                retried(&|| io::Error::from(kind)),
                [false, false],
                "{kind:?}"
            );
        }
        for kind in [
            io::ErrorKind::WouldBlock,
            io::ErrorKind::Interrupted,
            io::ErrorKind::OutOfMemory,
            io::ErrorKind::StorageFull,
            io::ErrorKind::ExecutableFileBusy,
        ] {
            assert_eq!(retried(&|| io::Error::from(kind)), [true, true], "{kind:?}");
        }
        // A share that cannot be reached is "not found" on Windows, and may
        // come back.
        assert_eq!(
            retried(&|| io::Error::from(io::ErrorKind::NotFound)),
            [cfg!(windows), false]
        );
    }

    /// Faults of no stable kind, by the platform's own code.
    #[test]
    fn a_fault_of_no_stable_kind_is_retried_by_its_code() {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        let (standing, passing) = ([6, 7, 8, 40, 80, 97], 24);
        #[cfg(target_vendor = "apple")]
        let (standing, passing) = ([6, 7, 8, 62, 85, 86, 88], 24);
        #[cfg(all(
            unix,
            not(any(target_os = "linux", target_os = "android", target_vendor = "apple"))
        ))]
        let (standing, passing) = ([6, 7, 8], 24);
        #[cfg(windows)]
        let (standing, passing) = ([193, 216, 740, 1260, 1921], 4);

        for code in standing {
            let fault = || io::Error::from_raw_os_error(code);
            assert_eq!(retried(&fault), [false, false], "{}", fault());
        }
        // Out of file handles.
        let fault = || io::Error::from_raw_os_error(passing);
        assert_eq!(retried(&fault), [true, true], "{}", fault());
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
    fn a_pipe_this_process_may_not_use_is_not_retried() {
        let pipe = PathBuf::from(r"\\.\pipe\datamancer\me\control");
        let denied = io::Error::from(io::ErrorKind::PermissionDenied);
        let fault = Iceoryx2ClientError::unconnected(&pipe, denied);
        let err = ConnectError::from(EnsureFailure::AdminConnect(fault));

        assert!(!err.retry);
        assert!(
            matches!(&err.cause, ConnectCause::EndpointUnusable { endpoint, .. }
                if *endpoint == pipe),
            "{err:?}"
        );
    }

    #[cfg(windows)]
    #[test]
    fn a_failed_pipe_connect_is_retried() {
        let pipe = PathBuf::from(r"\\.\pipe\datamancer\me\control");
        let connecting = |kind| {
            let fault = Iceoryx2ClientError::unconnected(&pipe, io::Error::from(kind));
            ConnectError::from(EnsureFailure::AdminConnect(fault))
        };
        let absent = connecting(io::ErrorKind::NotFound);
        let busy = connecting(io::ErrorKind::ResourceBusy);

        for err in [absent, busy] {
            assert!(err.retry, "{err:?}");
            assert!(matches!(err.cause, ConnectCause::Transport(_)), "{err:?}");
        }
    }
}
