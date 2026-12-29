//! [`Ensure`]: find a running daemon or spawn one, then connect to it.

use std::fmt;

use super::error::EnsureFailure;
use super::lifecycle;
use super::{AdminHandle, AppClient, EnsureConfig, check_version, platform};
use crate::Client as _;
use crate::connect::{Connect, ConnectError, Link};
#[cfg(not(windows))]
use crate::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
#[cfg(windows)]
use crate::pipe_control::PipeControlClient;
#[cfg(windows)]
use crate::ws::{WsClient, WsConfig};

/// Finds the daemon at the control socket, or spawns one and waits for it to
/// be ready, then connects: a [`Connect`] whose link carries an
/// [`AdminHandle`].
///
/// Every [`connect`](Connect::connect) looks for the daemon again, so a
/// daemon that has died is started again. The spawn is detached and
/// unsupervised: the daemon is a host service that outlives the app that
/// started it, and losing a spawn race to another app's daemon is success.
///
/// # Failures
///
/// A failed attempt is a [`ConnectError`]. Whether it is retried, by its
/// [`ConnectCause`]:
///
/// - [`ConnectCause::DaemonMissing`]: no daemon answers and
///   [`EnsureConfig::daemon_binary`] names no file: nothing is at the path,
///   or what is there is not a regular file (a directory, say). Not retried.
/// - [`ConnectCause::VersionSkew`]: the daemon is of a version this client
///   does not talk to. Not retried.
/// - [`ConnectCause::NotReady`]: not retried when no socket or log path can
///   be derived, when on unix the control socket's path is longer than a
///   socket path can be, or when the daemon's log file cannot be opened (no
///   daemon is started in any of these); retried when the spawned daemon is
///   not ready within [`EnsureConfig::ready_timeout`].
/// - [`ConnectCause::Refused`]: the daemon refused the session, or answered
///   a `ping` with a refusal (no daemon is started because of it, and a wait
///   for a spawned one ends). Retried as [`ConnectError::refused`] says.
/// - [`ConnectCause::Transport`]: not retried when the binary is there and
///   its spawn answers "not found" (its interpreter or loader is missing);
///   retried when the spawn fails otherwise with the binary there, and when
///   the connection fails, unless the client's own error says that no attempt
///   gets past it.
///
/// `retry: true` says that another attempt may succeed, not that it will (a
/// daemon that exits at once is retried, since a later start can differ), so
/// a caller bounds or spaces its attempts.
///
/// [`ConnectCause`]: crate::ConnectCause
/// [`ConnectCause::DaemonMissing`]: crate::ConnectCause::DaemonMissing
/// [`ConnectCause::VersionSkew`]: crate::ConnectCause::VersionSkew
/// [`ConnectCause::NotReady`]: crate::ConnectCause::NotReady
/// [`ConnectCause::Refused`]: crate::ConnectCause::Refused
/// [`ConnectCause::Transport`]: crate::ConnectCause::Transport
pub struct Ensure {
    cfg: EnsureConfig,
}

impl fmt::Debug for Ensure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Ensure").finish_non_exhaustive()
    }
}

impl Ensure {
    /// Find or spawn the daemon `cfg` names, on every attempt.
    ///
    /// # Arguments
    ///
    /// * `cfg` - what to find or spawn and how to connect, an
    ///   [`EnsureConfig`].
    #[must_use]
    pub fn new(cfg: EnsureConfig) -> Self {
        Self { cfg }
    }
}

impl Connect for Ensure {
    type Client = AppClient;
    type Admin = AdminHandle;

    async fn connect(
        &mut self,
        _attempt: u32,
    ) -> Result<Link<AppClient, AdminHandle>, ConnectError> {
        Ok(find_or_spawn(&self.cfg).await?)
    }
}

/// The longest unix socket path, in bytes, that can be bound: the size of
/// `sockaddr_un.sun_path` (104 on macOS and the BSDs, 108 on Linux, in each
/// platform's `sys/un.h`) less one for the closing NUL.
#[cfg(all(unix, any(target_os = "linux", target_os = "android")))]
const SOCKET_PATH_MAX: usize = 108 - 1;
#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
const SOCKET_PATH_MAX: usize = 104 - 1;

/// Find a running daemon at the (default or configured) control socket, or
/// spawn `cfg.daemon_binary` detached and await readiness; then connect.
async fn find_or_spawn(cfg: &EnsureConfig) -> Result<Link<AppClient, AdminHandle>, EnsureFailure> {
    let socket = cfg
        .control_socket
        .clone()
        .or_else(crate::default_control_socket)
        .ok_or(EnsureFailure::NoDefaultPath)?;
    // Nothing can bind or answer at a longer path, so no ping is tried and
    // no daemon started.
    #[cfg(unix)]
    if socket.as_os_str().as_encoded_bytes().len() > SOCKET_PATH_MAX {
        return Err(EnsureFailure::SocketPathTooLong {
            path: socket,
            limit: SOCKET_PATH_MAX,
        });
    }
    let log_path = cfg
        .log_path
        .clone()
        .or_else(crate::paths::default_daemon_log)
        .ok_or(EnsureFailure::NoDefaultPath)?;
    let daemon_hello = lifecycle::ensure_daemon(
        &platform::TokioEndpoint,
        &platform::ProcessSpawner::new(log_path),
        cfg,
        &socket,
    )
    .await?;
    check_version(&daemon_hello.version)?;

    #[cfg(not(windows))]
    let (client, events, admin) = {
        let mut shm = Iceoryx2Config::new(socket, cfg.client_name.clone());
        shm.poll_interval = cfg.poll_interval;
        shm.event_buffer = cfg.event_buffer;
        let (client, events) = Iceoryx2Client::connect(shm).await?;
        let admin = AdminHandle::over(client.clone());
        (client, events, admin)
    };

    // Windows hybrid: connect the admin plane (owner-verified pipe) and the
    // data plane (WS-loopback) as two independent connections. The pipe is
    // re-verified here (owner SID + integrity) even though `ensure_daemon`
    // already pinged it — `connect_verified` is the security boundary for
    // every privileged send, not a one-time probe.
    #[cfg(windows)]
    let (client, events, admin) = {
        let admin = AdminHandle::over(PipeControlClient::connect(&socket).await?);
        let url = cfg
            .ws_data_url
            .clone()
            .unwrap_or_else(|| super::DEFAULT_WS_DATA_ENDPOINT.to_string());
        let mut ws = WsConfig::new(url);
        ws.event_buffer = cfg.event_buffer;
        let (client, events) = WsClient::connect(ws).await?;
        (client, events, admin)
    };

    Ok(Link {
        client,
        events,
        admin,
    })
}

#[cfg(all(test, unix))]
mod tests {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

    use super::*;
    use crate::ConnectCause;
    use crate::protocol::uds::{Reply, RequestFrame};

    /// Answer the first request of the next connection to `listener` with
    /// `answer`.
    async fn answer_one(listener: &tokio::net::UnixListener, answer: Reply) {
        let (stream, _) = listener.accept().await.unwrap();
        let (read, mut write) = stream.into_split();
        let line = BufReader::new(read).lines().next_line().await.unwrap();
        let request: RequestFrame = serde_json::from_str(&line.expect("a request")).unwrap();
        let mut reply = serde_json::to_vec(&answer.with_id(request.id)).unwrap();
        reply.push(b'\n');
        write.write_all(&reply).await.unwrap();
    }

    /// Write `script` as an executable `datamancerd` in `dir`.
    fn executable(dir: &std::path::Path, script: &str) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt as _;

        let binary = dir.join("datamancerd");
        std::fs::write(&binary, script).unwrap();
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o755)).unwrap();
        binary
    }

    /// A `ping` answered by a daemon of `version`.
    fn pong(version: &str) -> Reply {
        Reply::pong(version, "file", datamancer_core::Switch::HostedWaiting)
    }

    /// A daemon replaced by one of another version after it answered the
    /// `ping` is the same version skew as one the `ping` reports.
    #[tokio::test]
    async fn a_skew_first_seen_at_hello_is_the_same_error() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move {
            answer_one(&listener, pong(env!("CARGO_PKG_VERSION"))).await;
            let welcome = Reply::welcome("999.0.0", 1_000, 35_000, "dm/1-2/v6/data/0");
            answer_one(&listener, welcome).await;
        });
        let mut cfg = EnsureConfig::new("/nonexistent/datamancerd", "test-client");
        cfg.control_socket = Some(socket);
        cfg.log_path = Some(dir.path().join("daemon.log"));

        let err = Ensure::new(cfg)
            .connect(1)
            .await
            .expect_err("a version skew");
        assert_eq!(
            err,
            ConnectError::fatal(ConnectCause::VersionSkew {
                daemon: "999.0.0".into(),
                client: env!("CARGO_PKG_VERSION").into(),
            })
        );
    }

    #[tokio::test]
    async fn a_log_that_cannot_be_opened_is_not_a_missing_binary() {
        let dir = tempfile::tempdir().unwrap();
        let binary = executable(dir.path(), "#!/bin/sh\nexit 0\n");
        let log = dir.path().join("daemon.log");
        std::os::unix::fs::symlink(dir.path().join("gone/away.log"), &log).unwrap();
        let mut cfg = EnsureConfig::new(binary, "log-fault");
        cfg.control_socket = Some(dir.path().join("control.sock"));
        cfg.log_path = Some(log.clone());
        cfg.ready_timeout = std::time::Duration::from_millis(300);

        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

        assert!(
            !matches!(err.cause, ConnectCause::DaemonMissing { .. }),
            "binary exists, yet: {err}"
        );
        assert!(!err.retry, "{err:?}");
        assert!(
            matches!(&err.cause, ConnectCause::NotReady(text)
                if text.contains(log.to_str().unwrap())),
            "{err:?}"
        );
    }

    /// A binary whose interpreter is missing fails to start as "not found",
    /// with the binary itself in place.
    #[tokio::test]
    async fn a_binary_that_is_there_is_not_reported_missing() {
        let dir = tempfile::tempdir().unwrap();
        let binary = executable(dir.path(), "#!/nonexistent/interpreter\n");
        let mut cfg = EnsureConfig::new(&binary, "no-interpreter");
        cfg.control_socket = Some(dir.path().join("control.sock"));
        cfg.log_path = Some(dir.path().join("daemon.log"));
        cfg.ready_timeout = std::time::Duration::from_millis(300);

        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

        assert!(binary.exists());
        assert!(
            !matches!(err.cause, ConnectCause::DaemonMissing { .. }),
            "the binary is there, yet: {err}"
        );
        assert!(!err.retry, "{err:?}");
        assert!(
            matches!(&err.cause, ConnectCause::Transport(text)
                if text.contains(binary.to_str().unwrap()) && text.contains("cannot be run")),
            "{err:?}"
        );
    }

    /// No daemon can bind a socket path longer than the OS takes, so no
    /// attempt at it can succeed.
    #[tokio::test]
    async fn a_socket_path_too_long_to_bind_is_not_retried_and_spawns_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("spawned");
        let script = format!("#!/bin/sh\necho x >> {}\nexit 0\n", marker.display());
        let binary = executable(dir.path(), &script);
        let socket = dir.path().join("s".repeat(200));
        let mut cfg = EnsureConfig::new(&binary, "long-socket");
        cfg.control_socket = Some(socket.clone());
        cfg.log_path = Some(dir.path().join("daemon.log"));
        cfg.ready_timeout = std::time::Duration::from_millis(300);

        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

        assert!(!err.retry, "{err:?}");
        assert!(
            matches!(&err.cause, ConnectCause::NotReady(text)
                if text.contains(socket.to_str().unwrap())
                    && text.contains(&SOCKET_PATH_MAX.to_string())),
            "{err:?}"
        );
        assert!(!marker.exists(), "a daemon was spawned");
    }

    /// An endpoint that answers `ping` with a refusal is a running daemon:
    /// its refusal is the error, and no second daemon is started.
    #[tokio::test]
    async fn a_refused_ping_ends_the_connect_with_the_refusal_and_spawns_nothing() {
        use crate::codes::{Code, Refusal, Verdict};

        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let (read, mut write) = stream.into_split();
                    let mut lines = BufReader::new(read).lines();
                    while let Ok(Some(_)) = lines.next_line().await {
                        let refusal = concat!(
                            r#"{"ok":false,"code":"integrity_rejected","#,
                            r#""message":"this client may not use the daemon"}"#,
                            "\n"
                        );
                        if write.write_all(refusal.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        let marker = dir.path().join("spawned");
        let script = format!("#!/bin/sh\necho x >> {}\nexit 1\n", marker.display());
        let binary = executable(dir.path(), &script);
        let mut cfg = EnsureConfig::new(&binary, "refused-ping");
        cfg.control_socket = Some(socket);
        cfg.log_path = Some(dir.path().join("daemon.log"));
        cfg.ready_timeout = std::time::Duration::from_millis(300);

        let err = Ensure::new(cfg).connect(1).await.expect_err("a refusal");

        assert!(!marker.exists(), "a daemon was spawned: {err:?}");
        let refusal = Refusal::new(
            Code::IntegrityRejected,
            Verdict::Refused,
            "this client may not use the daemon",
        );
        assert_eq!(err, ConnectError::refused(refusal));
        assert!(matches!(err.cause, ConnectCause::Refused(_)), "{err:?}");
    }

    #[tokio::test]
    async fn a_binary_path_that_names_no_file_is_daemon_missing() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("plain");
        std::fs::write(&plain, "not a directory").unwrap();
        let folder = dir.path().join("folder");
        std::fs::create_dir(&folder).unwrap();
        // Under a regular file; a directory; a bare name that is a directory of
        // the working directory and is not on PATH.
        for binary in [plain.join("datamancerd"), folder, "src".into()] {
            assert!(!binary.is_file());
            let mut cfg = EnsureConfig::new(&binary, "no-file");
            cfg.control_socket = Some(dir.path().join("control.sock"));
            cfg.log_path = Some(dir.path().join("daemon.log"));
            cfg.ready_timeout = std::time::Duration::from_millis(300);
            let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");
            assert_eq!(
                err,
                ConnectError::fatal(ConnectCause::DaemonMissing {
                    binary: binary.clone()
                }),
                "{}",
                binary.display()
            );
        }
    }

    /// With nothing at the socket the first connect tries to spawn; once a
    /// daemon answers there, the second finds it and spawns nothing.
    #[tokio::test]
    async fn a_second_connect_finds_or_spawns_again() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let binary = dir.path().join("no-such-datamancerd");
        let mut cfg = EnsureConfig::new(&binary, "test-client");
        cfg.control_socket = Some(socket.clone());
        cfg.log_path = Some(dir.path().join("daemon.log"));
        let mut ensure = Ensure::new(cfg);

        let first = ensure.connect(1).await.expect_err("nothing to connect to");
        assert_eq!(
            first,
            ConnectError::fatal(ConnectCause::DaemonMissing { binary })
        );

        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move { answer_one(&listener, pong("999.0.0")).await });
        let second = ensure.connect(2).await.expect_err("a fake daemon");
        assert_eq!(
            second,
            ConnectError::fatal(ConnectCause::VersionSkew {
                daemon: "999.0.0".into(),
                client: env!("CARGO_PKG_VERSION").into(),
            })
        );
    }
}
