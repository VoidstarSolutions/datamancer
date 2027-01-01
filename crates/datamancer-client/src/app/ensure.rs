//! [`Ensure`]: find a running daemon or spawn one, then connect to it.

use std::fmt;

use super::error::EnsureFailure;
use super::lifecycle;
use super::{AdminHandle, AppClient, EnsureConfig, check_version, platform};
use crate::Client as _;
use crate::codes::Refusal;
use crate::connect::{Connect, ConnectError, Link, PathSetting};
#[cfg(not(windows))]
use crate::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
#[cfg(windows)]
use crate::pipe_control::PipeControlClient;
use crate::protocol::control::check_remote_client_name;
#[cfg(windows)]
use crate::ws::{WsClient, WsConfig};

/// Finds the daemon at the control socket, or spawns one and waits for it to
/// be ready, then connects: a [`Connect`] whose link carries an
/// [`AdminHandle`]. With no [`EnsureConfig::spawn`] it spawns none.
///
/// Every [`connect`](Connect::connect) looks for the daemon again, so a
/// daemon that has died is started again. Each names its client
/// `{client_name}-{pid}-{attempt}`: [`EnsureConfig::client_name`], this
/// process's id and the attempt it was given. A caller that never repeats an
/// attempt, as a [`Feed`](crate::feed::Feed) does not, so gives every link a name
/// of its own, and a link made while the daemon still holds the last one's
/// session is not refused as its duplicate. The spawn is detached and
/// unsupervised: the daemon is a host service that outlives the app that
/// started it, and losing a spawn race to another app's daemon is success.
///
/// # Failures
///
/// [`ConnectCause`] says what each failure means, and [`ConnectError::retry`]
/// what to do next. What is particular to this way to connect:
///
/// - A daemon is started only when none answers, and none is if there is no
///   binary, or on unix if the control socket's path is a symlink
///   ([`ConnectCause::NotRunning`]) or too long to bind
///   ([`ConnectCause::EndpointUnusable`]). A daemon that answers there is
///   connected to.
/// - One that answers with a refusal is running, so none is started, and a wait
///   for a started one ends: the attempt is a [`ConnectCause::Refused`].
/// - An [`EnsureConfig::client_name`] that a daemon could refuse is refused first,
///   as a [`ConnectCause::Refused`] that is not retried: no daemon is looked for
///   or started.
/// - A missing binary, an empty path included, is final
///   ([`ConnectCause::DaemonMissing`]). One that is there and cannot be run
///   ([`ConnectCause::BinaryUnusable`]) is final if the fault is known to last.
/// - The log is opened before the binary is looked for, so with both at fault the
///   log's ([`ConnectCause::LogUnusable`]) is the one reported, unless the
///   binary's path is empty.
/// - A daemon that exits at once is retried, since a later start can differ, and
///   is reported ([`ConnectCause::NotReady`]) only when
///   [`SpawnConfig::ready_timeout`](super::SpawnConfig::ready_timeout) is over.
///   An endless one waits for ever, unless some daemon answers.
/// - On unix a control socket whose own permissions keep this process out counts
///   as no answer, since a daemon that starts replaces it.
///
/// [`ConnectCause`]: crate::ConnectCause
/// [`ConnectCause::BinaryUnusable`]: crate::ConnectCause::BinaryUnusable
/// [`ConnectCause::DaemonMissing`]: crate::ConnectCause::DaemonMissing
/// [`ConnectCause::EndpointUnusable`]: crate::ConnectCause::EndpointUnusable
/// [`ConnectCause::LogUnusable`]: crate::ConnectCause::LogUnusable
/// [`ConnectCause::NotReady`]: crate::ConnectCause::NotReady
/// [`ConnectCause::NotRunning`]: crate::ConnectCause::NotRunning
/// [`ConnectCause::Refused`]: crate::ConnectCause::Refused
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
        attempt: u32,
    ) -> Result<Link<AppClient, AdminHandle>, ConnectError> {
        Ok(find_or_spawn(&self.cfg, attempt).await?)
    }
}

/// The name process `pid` gives its client of `attempt`.
fn session_name(client_name: &str, pid: u32, attempt: u32) -> String {
    format!("{client_name}-{pid}-{attempt}")
}

/// Refuse a `client_name` whose sessions the daemon could refuse for their
/// name, on any platform and at any process id and attempt.
fn check_client_name(client_name: &str) -> Result<(), EnsureFailure> {
    check_remote_client_name(&session_name(client_name, u32::MAX, u32::MAX)).map_err(|refusal| {
        EnsureFailure::BadClientName(Refusal {
            message: format!(
                "EnsureConfig::client_name is {} bytes; it can be at most {}, with no control \
                 character",
                client_name.len(),
                EnsureConfig::MAX_CLIENT_NAME,
            ),
            ..refusal
        })
    })
}

/// Find a running daemon at the (default or configured) control socket, or
/// start one as `cfg.spawn` says, detached, and await readiness; then connect,
/// under a name that ends in this process's id and `attempt`.
async fn find_or_spawn(
    cfg: &EnsureConfig,
    attempt: u32,
) -> Result<Link<AppClient, AdminHandle>, EnsureFailure> {
    check_client_name(&cfg.client_name)?;
    let socket = cfg
        .control_socket
        .clone()
        .or_else(crate::default_control_socket)
        .ok_or(EnsureFailure::NoDefaultPath {
            setting: PathSetting::ControlSocket,
        })?;
    let daemon_hello = lifecycle::ensure_daemon(
        &platform::TokioEndpoint,
        &platform::ProcessSpawner,
        cfg,
        &socket,
    )
    .await?;
    check_version(&daemon_hello.version)?;
    let name = session_name(&cfg.client_name, std::process::id(), attempt);

    #[cfg(not(windows))]
    let (client, events, admin) = {
        let mut shm = Iceoryx2Config::new(socket, name);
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
        let pipe = PipeControlClient::connect(&socket)
            .await
            .map_err(EnsureFailure::AdminConnect)?;
        let admin = AdminHandle::over(pipe);
        let url = cfg
            .ws_data_url
            .clone()
            .unwrap_or_else(|| super::DEFAULT_WS_DATA_ENDPOINT.to_string());
        let mut ws = WsConfig::new(url, name);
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

    use super::super::SpawnConfig;
    use super::*;
    use crate::ConnectCause;
    use crate::protocol::control::{Reply, Request, RequestFrame};

    /// Answer the first request of the next connection to `listener` with
    /// `answer`, and give the request back.
    async fn answer_one(listener: &tokio::net::UnixListener, answer: Reply) -> Request {
        let (stream, _) = listener.accept().await.unwrap();
        let (read, mut write) = stream.into_split();
        let line = BufReader::new(read).lines().next_line().await.unwrap();
        let request: RequestFrame = serde_json::from_str(&line.expect("a request")).unwrap();
        let mut reply = serde_json::to_vec(&answer.with_id(request.id)).unwrap();
        reply.push(b'\n');
        write.write_all(&reply).await.unwrap();
        request.request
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

    /// Answer a `ping` as a daemon of this client's version, and the `hello`
    /// after it as one of version `999.0.0`.
    async fn skew_at_hello(listener: tokio::net::UnixListener) {
        answer_one(&listener, pong(env!("CARGO_PKG_VERSION"))).await;
        let welcome = Reply::welcome("999.0.0", Some("dm/1-2/v6/data/0".to_owned()));
        answer_one(&listener, welcome).await;
    }

    /// `true` is on every `PATH`, and not in the directory tests run in.
    #[tokio::test]
    async fn a_binary_given_by_name_alone_is_not_looked_for_on_path() {
        let dir = tempfile::tempdir().unwrap();
        let mut spawn = SpawnConfig::new("true");
        spawn.log_path = Some(dir.path().join("daemon.log"));
        spawn.ready_timeout = std::time::Duration::from_millis(200);
        let mut cfg = EnsureConfig::new(spawn, "app");
        cfg.control_socket = Some(dir.path().join("control.sock"));
        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");
        let missing = ConnectCause::DaemonMissing {
            binary: "true".into(),
        };
        assert_eq!((err.retry, err.cause), (false, missing));
    }

    /// `NotRunning` says that this attempt starts no daemon, which is not known
    /// of one that answered its `ping`: it may be the one just started.
    #[tokio::test]
    async fn a_daemon_gone_after_its_ping_is_a_failed_connection() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let mut spawn = SpawnConfig::new("/nonexistent/datamancerd");
        spawn.log_path = Some(dir.path().join("daemon.log"));
        let mut cfg = EnsureConfig::new(spawn, "app");
        cfg.control_socket = Some(socket.clone());
        tokio::spawn(async move {
            std::fs::remove_file(&socket).unwrap();
            answer_one(&listener, pong(env!("CARGO_PKG_VERSION"))).await;
        });

        let err = Ensure::new(cfg).connect(1).await.expect_err("it is gone");
        assert!(err.retry, "{err:?}");
        assert!(matches!(err.cause, ConnectCause::Transport(_)), "{err:?}");
    }

    /// A daemon that answers the `ping` and then nothing more, `hello`
    /// included, is a failed connection worth another attempt.
    #[tokio::test]
    async fn a_daemon_silent_after_its_ping_is_a_failed_connection() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let mut spawn = SpawnConfig::new("/nonexistent/datamancerd");
        spawn.log_path = Some(dir.path().join("daemon.log"));
        let mut cfg = EnsureConfig::new(spawn, "app");
        cfg.control_socket = Some(socket);
        tokio::spawn(async move {
            answer_one(&listener, pong(env!("CARGO_PKG_VERSION"))).await;
            tokio::time::pause();
            std::future::pending::<()>().await;
            drop(listener);
        });

        let mut ensure = Ensure::new(cfg);
        let limit = std::time::Duration::from_hours(1);
        let err = tokio::time::timeout(limit, ensure.connect(1))
            .await
            .expect("connect has a limit of its own")
            .expect_err("it never answers");
        assert!(err.retry, "{err:?}");
        assert!(matches!(err.cause, ConnectCause::Transport(_)), "{err:?}");
    }

    /// A daemon replaced by one of another version after it answered the
    /// `ping` is the same version skew as one the `ping` reports.
    #[tokio::test]
    async fn a_skew_first_seen_at_hello_is_the_same_error() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(skew_at_hello(listener));
        let mut spawn = SpawnConfig::new("/nonexistent/datamancerd");
        spawn.log_path = Some(dir.path().join("daemon.log"));
        let mut cfg = EnsureConfig::new(spawn, "test-client");
        cfg.control_socket = Some(socket);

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

    /// Each connect says `hello` under a name of its own, so that a link
    /// made while the daemon still holds the last one's session is not
    /// refused as its duplicate.
    #[tokio::test]
    async fn each_connect_names_its_client_by_the_attempt() {
        let dir = tempfile::tempdir().unwrap();
        let socket = dir.path().join("control.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let (said, mut hellos) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            loop {
                answer_one(&listener, pong(env!("CARGO_PKG_VERSION"))).await;
                let welcome = Reply::welcome("999.0.0", Some("dm/1-2/v6/data/0".to_string()));
                if let Request::Hello { client } = answer_one(&listener, welcome).await {
                    let _ = said.send(client);
                }
            }
        });
        let mut spawn = SpawnConfig::new("/nonexistent/datamancerd");
        spawn.log_path = Some(dir.path().join("daemon.log"));
        let mut cfg = EnsureConfig::new(spawn, "test-client");
        cfg.control_socket = Some(socket);
        let mut ensure = Ensure::new(cfg);

        let pid = std::process::id();
        for attempt in [1, 2, 7] {
            let err = ensure.connect(attempt).await.expect_err("a version skew");
            assert!(
                matches!(err.cause, ConnectCause::VersionSkew { .. }),
                "{err:?}"
            );
            assert_eq!(
                hellos.recv().await,
                Some(format!("test-client-{pid}-{attempt}"))
            );
        }
    }

    #[tokio::test]
    async fn a_log_that_cannot_be_opened_is_not_a_missing_binary() {
        let dir = tempfile::tempdir().unwrap();
        let binary = executable(dir.path(), "#!/bin/sh\nexit 0\n");
        let log = dir.path().join("daemon.log");
        std::os::unix::fs::symlink(dir.path().join("gone/away.log"), &log).unwrap();
        let mut spawn = SpawnConfig::new(binary);
        spawn.log_path = Some(log.clone());
        spawn.ready_timeout = std::time::Duration::from_millis(300);
        let mut cfg = EnsureConfig::new(spawn, "log-fault");
        cfg.control_socket = Some(dir.path().join("control.sock"));

        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

        assert!(
            !matches!(err.cause, ConnectCause::DaemonMissing { .. }),
            "binary exists, yet: {err}"
        );
        assert!(!err.retry, "{err:?}");
        assert!(
            matches!(&err.cause, ConnectCause::LogUnusable { path, .. } if *path == log),
            "{err:?}"
        );
    }

    /// Each is a fault of the path itself: under a regular file, at two
    /// depths, and a directory.
    #[tokio::test]
    async fn a_log_path_that_can_hold_no_file_is_not_retried() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("plain");
        std::fs::write(&plain, "not a directory").unwrap();
        for log in [
            plain.join("daemon.log"),
            plain.join("logs/daemon.log"),
            dir.path().to_path_buf(),
        ] {
            let mut spawn = SpawnConfig::new("/nonexistent/datamancerd");
            spawn.log_path = Some(log.clone());
            let mut cfg = EnsureConfig::new(spawn, "log-path");
            cfg.control_socket = Some(dir.path().join("control.sock"));

            let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

            assert!(!err.retry, "{err:?}");
            assert!(
                matches!(&err.cause, ConnectCause::LogUnusable { path, .. } if *path == log),
                "{err:?}"
            );
        }
    }

    /// Apple's file systems take only names that are UTF-8.
    #[cfg(target_vendor = "apple")]
    #[tokio::test]
    async fn a_log_name_the_file_system_cannot_hold_is_not_retried() {
        use std::os::unix::ffi::OsStrExt as _;

        let dir = tempfile::tempdir().unwrap();
        let mut spawn = SpawnConfig::new("/nonexistent/datamancerd");
        spawn.log_path = Some(dir.path().join(std::ffi::OsStr::from_bytes(b"a\xff.log")));
        let mut cfg = EnsureConfig::new(spawn, "log-name");
        cfg.control_socket = Some(dir.path().join("control.sock"));

        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

        assert!(!err.retry, "{err:?}");
        assert!(
            matches!(err.cause, ConnectCause::LogUnusable { .. }),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn a_symlink_loop_is_not_retried_as_the_log_or_as_the_binary() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().unwrap();
        let [one, other] = ["one", "other"].map(|name| dir.path().join(name));
        symlink(&one, &other).unwrap();
        symlink(&other, &one).unwrap();
        let sound_log = dir.path().join("daemon.log");
        for (binary, log) in [
            ("/bin/sh".into(), one.clone()),
            ("/bin/sh".into(), one.join("daemon.log")),
            (one.clone(), sound_log),
        ] {
            let mut spawn = SpawnConfig::new(&binary);
            spawn.log_path = Some(log.clone());
            spawn.ready_timeout = std::time::Duration::from_millis(300);
            let mut cfg = EnsureConfig::new(spawn, "symlink-loop");
            cfg.control_socket = Some(dir.path().join("control.sock"));

            let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

            assert!(
                !err.retry,
                "{} {}: {err:?}",
                binary.display(),
                log.display()
            );
            assert!(err.to_string().contains("one"), "{err:?}");
        }
    }

    #[tokio::test]
    async fn a_binary_that_may_not_be_executed_is_not_retried() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let binary = executable(dir.path(), "#!/bin/sh\nexit 0\n");
        std::fs::set_permissions(&binary, std::fs::Permissions::from_mode(0o644)).unwrap();
        let mut spawn = SpawnConfig::new(&binary);
        spawn.log_path = Some(dir.path().join("daemon.log"));
        let mut cfg = EnsureConfig::new(spawn, "not-executable");
        cfg.control_socket = Some(dir.path().join("control.sock"));

        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

        assert!(!err.retry, "{err:?}");
        assert!(
            matches!(&err.cause, ConnectCause::BinaryUnusable { binary: named, .. }
                if *named == binary),
            "{err:?}"
        );
    }

    /// A binary whose interpreter is missing fails to start as "not found",
    /// with the binary itself in place.
    #[tokio::test]
    async fn a_binary_that_is_there_is_not_reported_missing() {
        let dir = tempfile::tempdir().unwrap();
        let binary = executable(dir.path(), "#!/nonexistent/interpreter\n");
        let mut spawn = SpawnConfig::new(&binary);
        spawn.log_path = Some(dir.path().join("daemon.log"));
        spawn.ready_timeout = std::time::Duration::from_millis(300);
        let mut cfg = EnsureConfig::new(spawn, "no-interpreter");
        cfg.control_socket = Some(dir.path().join("control.sock"));

        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

        assert!(binary.exists());
        assert!(
            !matches!(err.cause, ConnectCause::DaemonMissing { .. }),
            "the binary is there, yet: {err}"
        );
        assert!(!err.retry, "{err:?}");
        assert!(
            matches!(&err.cause, ConnectCause::BinaryUnusable { binary: named, .. }
                if *named == binary),
            "{err:?}"
        );
    }

    /// The longest socket path a daemon can bind: the platform's
    /// `sun_path` less its closing NUL and the 8 bytes the private path the
    /// daemon binds at first is longer by.
    const LONGEST_SOCKET: usize = if cfg!(target_os = "linux") { 99 } else { 95 };

    /// No daemon can bind such a path, so none is started for it.
    #[tokio::test]
    async fn a_socket_path_too_long_to_bind_is_not_retried_and_spawns_nothing() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let marker = dir.path().join("spawned");
        let script = format!("#!/bin/sh\necho x >> {}\nexit 0\n", marker.display());
        let binary = executable(dir.path(), &script);
        let room = |len: usize| len - dir.path().as_os_str().len() - 1;
        let first_too_long = "s".repeat(room(LONGEST_SOCKET + 1));
        let last_address = "s".repeat(room(LONGEST_SOCKET + 8));
        let non_ascii = format!("{}é", "s".repeat(room(LONGEST_SOCKET) - 1));
        let log = dir.path().join("daemon.log");
        for name in [first_too_long, last_address, non_ascii] {
            let socket = dir.path().join(name);
            let mut spawn = SpawnConfig::new(&binary);
            spawn.log_path = Some(log.clone());
            spawn.ready_timeout = std::time::Duration::from_millis(300);
            let mut cfg = EnsureConfig::new(spawn, "long-socket");
            cfg.control_socket = Some(socket.clone());

            let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

            assert!(!log.exists(), "a log was made: {err:?}");
            assert!(!err.retry, "{err:?}");
            assert!(
                matches!(&err.cause, ConnectCause::EndpointUnusable { endpoint, reason }
                    if *endpoint == socket && reason.contains("no daemon can bind it")),
                "{err:?}"
            );
            assert!(!marker.exists(), "a daemon was spawned: {err:?}");
        }
    }

    /// The daemon behind the link has bound a shorter path.
    #[tokio::test]
    async fn a_daemon_that_answers_at_a_path_too_long_to_bind_is_connected_to() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let socket = dir.path().join("real.sock");
        let link = dir
            .path()
            .join("s".repeat(LONGEST_SOCKET - dir.path().as_os_str().len()));
        std::os::unix::fs::symlink(&socket, &link).unwrap();
        let mut spawn = SpawnConfig::new("/nonexistent/datamancerd");
        spawn.log_path = Some(dir.path().join("daemon.log"));
        for cfg in [
            EnsureConfig::new(spawn, "long-link"),
            EnsureConfig::running_only("long-link"),
        ] {
            let _ = std::fs::remove_file(&socket);
            let listener = tokio::net::UnixListener::bind(&socket).unwrap();
            tokio::spawn(skew_at_hello(listener));
            let mut cfg = cfg;
            cfg.control_socket = Some(link.clone());

            let err = Ensure::new(cfg)
                .connect(1)
                .await
                .expect_err("a fake daemon");

            assert!(
                matches!(&err.cause, ConnectCause::VersionSkew { daemon, .. }
                    if daemon == "999.0.0"),
                "the session's own hello is answered: {err:?}"
            );
        }
    }

    /// A daemon started by other means may yet answer there, by a shorter name.
    #[tokio::test]
    async fn with_no_binary_a_path_too_long_to_bind_is_retried() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let socket = dir
            .path()
            .join("s".repeat(LONGEST_SOCKET - dir.path().as_os_str().len()));
        let mut cfg = EnsureConfig::running_only("long-socket");
        cfg.control_socket = Some(socket.clone());

        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

        assert!(err.retry, "{err:?}");
        assert!(
            matches!(&err.cause, ConnectCause::NotRunning { endpoint, .. }
                if *endpoint == socket),
            "{err:?}"
        );
    }

    /// Nothing can answer at such a path either.
    #[tokio::test]
    async fn a_socket_path_that_is_no_address_is_not_retried_with_a_binary_or_without() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("daemon.log");
        let mut spawn = SpawnConfig::new("/nonexistent/datamancerd");
        spawn.log_path = Some(log.clone());
        for socket in [
            dir.path().join("s".repeat(200)),
            dir.path().join("c.sock/"),
            dir.path().join("c.sock/."),
        ] {
            for cfg in [
                EnsureConfig::new(spawn.clone(), "no-address"),
                EnsureConfig::running_only("no-address"),
            ] {
                let mut cfg = cfg;
                cfg.control_socket = Some(socket.clone());

                let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

                assert!(!err.retry, "{err:?}");
                assert!(
                    matches!(&err.cause, ConnectCause::EndpointUnusable { endpoint, .. }
                        if *endpoint == socket),
                    "{err:?}"
                );
                assert!(!log.exists(), "a log was made: {err:?}");
            }
        }
    }

    #[tokio::test]
    async fn the_longest_socket_path_a_daemon_can_bind_is_looked_at() {
        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let name = "s".repeat(LONGEST_SOCKET - dir.path().as_os_str().len() - 1);
        let binary = dir.path().join("no-such-datamancerd");
        let mut spawn = SpawnConfig::new(&binary);
        spawn.log_path = Some(dir.path().join("daemon.log"));
        let mut cfg = EnsureConfig::new(spawn, "longest-socket");
        cfg.control_socket = Some(dir.path().join(name));

        let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

        assert_eq!(
            err,
            ConnectError::fatal(ConnectCause::DaemonMissing { binary })
        );
    }

    /// No daemon can bind a socket whose path ends in no file's name, or leads
    /// through a regular file, round a symlink loop or through a directory that
    /// may not be searched, or replaces what is there and is not a socket, so
    /// none is started for it.
    #[tokio::test]
    async fn a_socket_path_that_leads_nowhere_is_not_retried_and_spawns_nothing() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("spawned");
        let script = format!("#!/bin/sh\necho x >> {}\nexit 0\n", marker.display());
        let binary = executable(dir.path(), &script);
        let around = dir.path().join("around");
        std::os::unix::fs::symlink(&around, &around).unwrap();
        let hidden = dir.path().join("hidden");
        std::fs::create_dir(&hidden).unwrap();
        std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o600)).unwrap();
        for socket in [
            binary.join("c.sock"),
            around.join("c.sock"),
            binary.clone(),
            dir.path().to_path_buf(),
            dir.path().join("c.sock/"),
            dir.path().join("c.sock/."),
            hidden.join("c.sock"),
        ] {
            let mut spawn = SpawnConfig::new(&binary);
            spawn.log_path = Some(dir.path().join("daemon.log"));
            spawn.ready_timeout = std::time::Duration::from_millis(300);
            let mut cfg = EnsureConfig::new(spawn, "socket-nowhere");
            cfg.control_socket = Some(socket.clone());

            let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

            assert!(!err.retry, "{}: {err:?}", socket.display());
            assert!(
                matches!(&err.cause, ConnectCause::EndpointUnusable { endpoint, .. }
                    if *endpoint == socket),
                "{err:?}"
            );
            assert!(!marker.exists(), "a daemon was spawned: {err:?}");
        }
    }

    /// The daemon does not bind a path that is a symlink, whatever it points
    /// to, so none is started for one. The daemon behind it may come back.
    #[tokio::test]
    async fn a_socket_path_that_is_a_symlink_is_retried_and_spawns_nothing() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir_in("/tmp").unwrap();
        let marker = dir.path().join("spawned");
        let script = format!("#!/bin/sh\necho x >> {}\nexit 0\n", marker.display());
        let binary = executable(dir.path(), &script);
        let too_long = "l".repeat(LONGEST_SOCKET - dir.path().as_os_str().len());
        let [stale, dangling, long, socket] =
            ["stale-link", "dangling-link", &too_long, "real.sock"]
                .map(|name| dir.path().join(name));
        drop(std::os::unix::net::UnixListener::bind(&socket).unwrap());
        symlink(&socket, &stale).unwrap();
        symlink(dir.path().join("gone.sock"), &dangling).unwrap();
        symlink(dir.path().join("gone.sock"), &long).unwrap();
        for link in [&stale, &dangling, &long] {
            let mut spawn = SpawnConfig::new(&binary);
            spawn.log_path = Some(dir.path().join("daemon.log"));
            spawn.ready_timeout = std::time::Duration::from_millis(300);
            let mut cfg = EnsureConfig::new(spawn, "linked-socket");
            cfg.control_socket = Some(link.clone());

            let err = Ensure::new(cfg).connect(1).await.expect_err("no daemon");

            assert!(!marker.exists(), "a daemon was spawned: {err:?}");
            assert!(err.retry, "{err:?}");
            assert!(
                matches!(&err.cause, ConnectCause::NotRunning { endpoint, reason }
                    if endpoint == link && reason.contains("symlink")),
                "{err:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_daemon_that_answers_through_a_symlink_is_connected_to() {
        let dir = tempfile::tempdir().unwrap();
        let [socket, link] = ["real.sock", "link.sock"].map(|name| dir.path().join(name));
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        std::os::unix::fs::symlink(&socket, &link).unwrap();
        tokio::spawn(skew_at_hello(listener));
        let mut spawn = SpawnConfig::new("/nonexistent/datamancerd");
        spawn.log_path = Some(dir.path().join("daemon.log"));
        let mut cfg = EnsureConfig::new(spawn, "linked-daemon");
        cfg.control_socket = Some(link);

        let err = Ensure::new(cfg)
            .connect(1)
            .await
            .expect_err("a fake daemon");

        assert!(
            matches!(&err.cause, ConnectCause::VersionSkew { daemon, .. } if daemon == "999.0.0"),
            "the session's own hello is answered: {err:?}"
        );
    }

    /// A name the daemon would refuse a remote client is refused here on every
    /// platform, whatever the length of this process's id and of the attempt.
    #[tokio::test]
    async fn a_client_name_that_could_be_refused_is_not_retried_and_spawns_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("spawned");
        let script = format!("#!/bin/sh\necho x >> {}\nexit 0\n", marker.display());
        let binary = executable(dir.path(), &script);
        let longest = EnsureConfig::MAX_CLIENT_NAME;
        assert_eq!(longest, 106, "the README gives this figure");
        let ensure = |name: String| {
            let mut spawn = SpawnConfig::new(&binary);
            spawn.log_path = Some(dir.path().join("daemon.log"));
            spawn.ready_timeout = std::time::Duration::from_millis(300);
            let mut cfg = EnsureConfig::new(spawn, name);
            cfg.control_socket = Some(dir.path().join("control.sock"));
            Ensure::new(cfg)
        };

        for name in ["n".repeat(longest + 1), "two\nlines".to_owned()] {
            let err = ensure(name).connect(1).await.expect_err("a bad name");
            assert!(!err.retry, "{err:?}");
            assert!(
                matches!(&err.cause, ConnectCause::Refused(refusal)
                    if refusal.code == crate::codes::Code::BadRequest
                        && refusal.message.contains("client_name")
                        && refusal.message.contains(&longest.to_string())),
                "{err:?}"
            );
            assert!(!marker.exists(), "a daemon was spawned");
        }

        let err = ensure("n".repeat(longest)).connect(1).await;
        assert!(err.expect_err("no daemon").retry, "the longest name passes");
        assert!(marker.exists(), "no daemon was spawned");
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
        let mut spawn = SpawnConfig::new(&binary);
        spawn.log_path = Some(dir.path().join("daemon.log"));
        spawn.ready_timeout = std::time::Duration::from_millis(300);
        let mut cfg = EnsureConfig::new(spawn, "refused-ping");
        cfg.control_socket = Some(socket);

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
        // the working directory and is not on PATH; a name no file can have.
        for binary in [
            plain.join("datamancerd"),
            folder,
            "src".into(),
            dir.path().join("d".repeat(300)),
            dir.path().join("datamancerd\0"),
        ] {
            assert!(!binary.is_file());
            let mut spawn = SpawnConfig::new(&binary);
            spawn.log_path = Some(dir.path().join("daemon.log"));
            spawn.ready_timeout = std::time::Duration::from_millis(300);
            let mut cfg = EnsureConfig::new(spawn, "no-file");
            cfg.control_socket = Some(dir.path().join("control.sock"));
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
        let mut spawn = SpawnConfig::new(&binary);
        spawn.log_path = Some(dir.path().join("daemon.log"));
        let mut cfg = EnsureConfig::new(spawn, "test-client");
        cfg.control_socket = Some(socket.clone());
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
