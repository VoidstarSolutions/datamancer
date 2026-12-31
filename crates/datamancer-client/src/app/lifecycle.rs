//! Find-or-spawn-and-await-readiness, as a state machine over two seams so
//! the logic tests against fakes and a Windows port is additive: a
//! [`ControlEndpoint`] (UDS today, named pipe later) and a [`DaemonSpawner`]
//! (detached unix spawn today, `CreateProcess` later).

use std::fs::{File, OpenOptions};
use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt as _, AsyncRead, AsyncWrite, BufReader};
use tokio::time::Instant;

use crate::app::EnsureConfig;
use crate::app::error::{EnsureFailure, Unready};
use crate::codes::Refusal;
use crate::connect::PathSetting;
use crate::iceoryx2::{Iceoryx2ClientError, write_request};
use crate::protocol::control::{Reply, Request, control_line};

/// Interval between readiness probes while awaiting a spawned daemon.
const READY_POLL: Duration = Duration::from_millis(100);
/// Per-probe bound (connect + ping round-trip).
const PROBE_TIMEOUT: Duration = Duration::from_millis(500);

/// A readiness probe that found no ready daemon.
#[derive(Debug, Clone)]
pub(crate) enum PingFailure {
    /// The endpoint answered the `ping` with a refusal: a daemon is running
    /// there and will not serve this client.
    Refused(Refusal),
    /// This process cannot use the endpoint, by the operating system's word
    /// or its own checks, made before anything is sent: the path can hold no
    /// endpoint, or on Windows this process is elevated or another user owns
    /// the pipe. No daemon it starts changes that.
    Barred(String),
    /// Nothing answered, or the answer cannot be read (absent socket,
    /// connection refused, stale socket, no or bad reply). The reason is
    /// diagnostic only: every one means "not ready". Kept as
    /// `Unready::Unresponsive::last_ping_failure`.
    Unanswered(String),
}

impl PingFailure {
    /// Why the endpoint could not be connected to: [`Self::Barred`] for an
    /// [`Iceoryx2ClientError::EndpointUnusable`], and [`Self::Unanswered`]
    /// otherwise.
    pub(crate) fn unconnected(fault: Iceoryx2ClientError) -> Self {
        match fault {
            Iceoryx2ClientError::EndpointUnusable { source, .. } => {
                Self::Barred(source.to_string())
            }
            Iceoryx2ClientError::NotRunning { source, .. } => Self::Unanswered(source.to_string()),
            fault => Self::Unanswered(fault.to_string()),
        }
    }

    /// What a decoded `ping` reply says: the daemon's hello, or the refusal
    /// it carries.
    pub(crate) fn read(reply: Reply) -> Result<DaemonHello, Self> {
        let pong = reply.into_result().map_err(Self::Refused)?;
        match pong.version {
            Some(version) => Ok(DaemonHello { version }),
            None => Err(Self::Unanswered("ping reply missing version".to_string())),
        }
    }
}

/// A `ping` handshake result: the daemon's version.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DaemonHello {
    pub version: String,
}

/// One control-surface probe: ping the socket, return the daemon's hello.
/// A `ping` the endpoint answers with a refusal is
/// [`PingFailure::Refused`], an endpoint this process cannot use is
/// [`PingFailure::Barred`], and every other failure
/// [`PingFailure::Unanswered`].
pub(crate) trait ControlEndpoint {
    async fn ping(&self, socket: &Path, timeout: Duration) -> Result<DaemonHello, PingFailure>;
}

/// Send a `ping` on `stream` and read what it is answered. The refusal of a
/// daemon that closed the connection before the `ping` was written counts.
pub(crate) async fn ping_over(
    stream: impl AsyncRead + AsyncWrite,
) -> Result<DaemonHello, PingFailure> {
    let (read, mut write) = tokio::io::split(stream);
    let line = control_line(&Request::Ping)
        .map_err(|e| PingFailure::Unanswered(format!("encode: {e}")))?;
    let unwritten = |e: std::io::Error| PingFailure::Unanswered(format!("write: {e}"));
    let unsent = write_request(&mut write, &line).await.map_err(unwritten)?;
    let reply_line = match (BufReader::new(read).lines().next_line().await, unsent) {
        (Ok(Some(line)), _) => line,
        (_, Some(e)) => return Err(unwritten(e)),
        (Err(e), None) => return Err(PingFailure::Unanswered(format!("read: {e}"))),
        (Ok(None), None) => return Err(PingFailure::Unanswered("eof before reply".to_string())),
    };
    let reply: Reply = serde_json::from_str(&reply_line)
        .map_err(|e| PingFailure::Unanswered(format!("decode: {e}")))?;
    PingFailure::read(reply)
}

/// A spawned daemon's exit observation (best effort).
#[derive(Debug, Clone)]
pub(crate) struct ExitInfo {
    pub status: Option<i32>,
    /// Tail of the daemon's log/stderr; empty if unavailable.
    pub stderr_tail: String,
}

/// Handle onto a spawned daemon process, for exit polling only — the spawn
/// is detached and deliberately unsupervised.
pub(crate) trait SpawnedDaemon: Send {
    /// `Some` once the process has exited (idempotent thereafter).
    fn poll_exit(&mut self) -> Option<ExitInfo>;
}

/// Why a [`DaemonSpawner`] started no daemon.
#[derive(Debug)]
pub(crate) enum SpawnError {
    /// The log file the daemon's output goes to cannot be prepared. The
    /// binary has not been touched.
    Log {
        path: PathBuf,
        source: std::io::Error,
    },
    /// The binary's path names no file.
    Missing,
    /// The binary is there and cannot be started.
    Start(std::io::Error),
}

impl SpawnError {
    /// Why `binary` did not start, from the fault its spawn gave and a look
    /// at its path, symlinks followed.
    ///
    /// [`Self::Missing`] when the path names no file: something other than a
    /// regular file is there (a directory, say), whatever the fault, or
    /// nothing is there and the fault says so too ("not found", "not a
    /// directory" for a path under a regular file, or a name no file can have).
    /// A dangling symlink has nothing there.
    ///
    /// [`Self::Start`] otherwise: the file is there (a spawn also answers
    /// "not found" for one whose interpreter or loader is not), the path
    /// cannot be looked at (a parent that cannot be searched does not show
    /// the file missing), or nothing is there and the fault is of another
    /// kind.
    pub(crate) fn start(binary: &Path, source: std::io::Error) -> Self {
        use std::io::ErrorKind::{InvalidFilename, InvalidInput, NotADirectory, NotFound};

        let absent = |kind| {
            matches!(
                kind,
                NotFound | NotADirectory | InvalidFilename | InvalidInput
            )
        };
        let names_no_file = match std::fs::metadata(binary) {
            Ok(found) => !found.is_file(),
            Err(look) => absent(look.kind()) && absent(source.kind()),
        };
        if names_no_file {
            Self::Missing
        } else {
            Self::Start(source)
        }
    }
}

/// Open the log file at `path` for appending, creating it and its directory.
pub(crate) fn open_log(path: &Path) -> Result<(File, File), SpawnError> {
    let open = || {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let log = OpenOptions::new().create(true).append(true).open(path)?;
        Ok((log.try_clone()?, log))
    };
    open().map_err(|source| SpawnError::Log {
        path: path.to_path_buf(),
        source,
    })
}

/// Spawns the daemon binary, detached, stdio to the log file at `log_path`.
pub(crate) trait DaemonSpawner {
    type Proc: SpawnedDaemon;
    fn spawn(
        &self,
        binary: &Path,
        config: Option<&Path>,
        log_path: &Path,
    ) -> Result<Self::Proc, SpawnError>;
}

/// Find a ready daemon on `socket` or spawn one and await readiness.
/// Returns the daemon's hello (from `ping`). With no
/// [`EnsureConfig::spawn`] it spawns nothing, and a daemon that does not
/// answer is [`EnsureFailure::NotRunning`]. An empty binary path is
/// [`EnsureFailure::BinaryMissing`]. On unix it spawns nothing for a `socket`
/// that no daemon can bind either: one with no daemon answering is
/// [`EnsureFailure::NotRunning`] if it is a symlink, however long, and otherwise,
/// if its path is too long, [`EnsureFailure::EndpointUnusable`].
///
/// A spawned process exiting is **not** failure while the deadline holds:
/// losing the single-instance race to another app's daemon that then answers
/// is success. The exit is only reported as the diagnosis if no daemon ever
/// answers.
///
/// A `ping` answered with a refusal ends it at once with
/// [`EnsureFailure::Refused`], and an endpoint this process cannot use with
/// [`EnsureFailure::EndpointUnusable`], at the first probe (nothing is spawned)
/// or at one made while waiting for a spawned daemon.
pub(crate) async fn ensure_daemon<E: ControlEndpoint, S: DaemonSpawner>(
    endpoint: &E,
    spawner: &S,
    cfg: &EnsureConfig,
    socket: &Path,
) -> Result<DaemonHello, EnsureFailure> {
    let barred = |reason| EnsureFailure::EndpointUnusable {
        endpoint: socket.to_path_buf(),
        reason,
    };
    let unanswered = match endpoint.ping(socket, PROBE_TIMEOUT).await {
        Ok(hello) => return Ok(hello),
        Err(PingFailure::Refused(refusal)) => return Err(EnsureFailure::Refused(refusal)),
        Err(PingFailure::Barred(reason)) => return Err(barred(reason)),
        Err(PingFailure::Unanswered(reason)) => reason,
    };
    let not_running = |why| EnsureFailure::NotRunning {
        endpoint: socket.to_path_buf(),
        reason: format!("{unanswered}; none is started, since {why}"),
    };
    let Some(spawn) = &cfg.spawn else {
        return Err(not_running("there is no binary to start"));
    };
    if spawn.binary.as_os_str().is_empty() {
        return Err(EnsureFailure::BinaryMissing {
            binary: spawn.binary.clone(),
        });
    }
    #[cfg(unix)]
    if std::fs::symlink_metadata(socket).is_ok_and(|there| there.is_symlink()) {
        return Err(not_running("the path is a symlink, which no daemon binds"));
    }
    #[cfg(unix)]
    if let Err(fault) = crate::paths::control_socket_staging(socket) {
        return Err(barred(format!("no daemon can bind it: {fault}")));
    }
    let log_path = spawn
        .log_path
        .clone()
        .or_else(crate::paths::default_daemon_log)
        .ok_or(EnsureFailure::NoDefaultPath {
            setting: PathSetting::DaemonLog,
        })?;
    // A name alone would be looked for on `PATH`. Joining leaves an absolute
    // path as it is.
    let binary = Path::new(".").join(&spawn.binary);
    let mut proc_ = spawner
        .spawn(&binary, spawn.config_path.as_deref(), &log_path)
        .map_err(|err| match err {
            SpawnError::Log { path, source } => EnsureFailure::LogUnusable { path, source },
            SpawnError::Missing => EnsureFailure::BinaryMissing {
                binary: spawn.binary.clone(),
            },
            SpawnError::Start(source) => EnsureFailure::SpawnFailed {
                binary: spawn.binary.clone(),
                source,
            },
        })?;
    let deadline = Instant::now().checked_add(spawn.ready_timeout);
    let mut observed_exit: Option<ExitInfo> = None;
    let mut last_failure: Option<String>;
    loop {
        match endpoint.ping(socket, PROBE_TIMEOUT).await {
            Ok(hello) => return Ok(hello),
            Err(PingFailure::Refused(refusal)) => return Err(EnsureFailure::Refused(refusal)),
            Err(PingFailure::Barred(reason)) => return Err(barred(reason)),
            Err(PingFailure::Unanswered(reason)) => last_failure = Some(reason),
        }
        if observed_exit.is_none() {
            observed_exit = proc_.poll_exit();
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            let diagnosis = match observed_exit {
                Some(ExitInfo {
                    status,
                    stderr_tail,
                }) => Unready::DaemonExited {
                    status,
                    stderr_tail,
                },
                None => Unready::Unresponsive {
                    last_ping_failure: last_failure.take(),
                },
            };
            return Err(EnsureFailure::ReadyTimeout {
                timeout: spawn.ready_timeout,
                diagnosis,
            });
        }
        tokio::time::sleep(READY_POLL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::{EnsureConfig, SpawnConfig};
    use crate::codes::{Code, Verdict};
    use crate::connect::{ConnectCause, ConnectError};
    use std::path::Path;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::io::AsyncWriteExt as _;

    /// Ping outcomes served in order; the last entry repeats forever.
    struct ScriptedEndpoint {
        script: Vec<Result<DaemonHello, PingFailure>>,
        calls: AtomicUsize,
    }
    impl ScriptedEndpoint {
        fn new(script: Vec<Result<DaemonHello, PingFailure>>) -> Self {
            Self {
                script,
                calls: AtomicUsize::new(0),
            }
        }
    }
    impl ControlEndpoint for ScriptedEndpoint {
        async fn ping(&self, _: &Path, _: Duration) -> Result<DaemonHello, PingFailure> {
            let i = self.calls.fetch_add(1, Ordering::SeqCst);
            self.script[i.min(self.script.len() - 1)].clone()
        }
    }

    fn hello(version: &str) -> DaemonHello {
        DaemonHello {
            version: version.to_string(),
        }
    }

    struct ScriptedProc {
        /// `poll_exit` returns `None` this many times, then `Some(exit)`.
        alive_polls: usize,
        exit: Option<ExitInfo>,
    }
    impl SpawnedDaemon for ScriptedProc {
        fn poll_exit(&mut self) -> Option<ExitInfo> {
            if self.alive_polls > 0 {
                self.alive_polls -= 1;
                return None;
            }
            self.exit.clone()
        }
    }

    struct ScriptedSpawner {
        result: Mutex<Option<Result<ScriptedProc, SpawnError>>>,
        spawned: AtomicUsize,
    }
    impl ScriptedSpawner {
        fn answering(result: Option<Result<ScriptedProc, SpawnError>>) -> Self {
            Self {
                result: Mutex::new(result),
                spawned: AtomicUsize::new(0),
            }
        }
        fn ok(proc_: ScriptedProc) -> Self {
            Self::answering(Some(Ok(proc_)))
        }
        fn fails() -> Self {
            let not_found = std::io::Error::from(std::io::ErrorKind::NotFound);
            Self::answering(Some(Err(SpawnError::Start(not_found))))
        }
        fn has_no_log() -> Self {
            Self::answering(Some(Err(SpawnError::Log {
                path: "/logs/daemon.log".into(),
                source: std::io::Error::from(std::io::ErrorKind::NotFound),
            })))
        }
        /// A spawner the test expects never to be called.
        fn unreachable() -> Self {
            Self::answering(None)
        }
    }
    impl DaemonSpawner for ScriptedSpawner {
        type Proc = ScriptedProc;
        fn spawn(&self, _: &Path, _: Option<&Path>, _: &Path) -> Result<ScriptedProc, SpawnError> {
            self.spawned.fetch_add(1, Ordering::SeqCst);
            self.result
                .lock()
                .unwrap()
                .take()
                .expect("unexpected spawn")
        }
    }

    fn fail() -> Result<DaemonHello, PingFailure> {
        Err(PingFailure::Unanswered("connection refused".to_string()))
    }
    fn spawn() -> SpawnConfig {
        let mut spawn = SpawnConfig::new("/bundle/datamancerd");
        spawn.ready_timeout = Duration::from_millis(300);
        spawn
    }
    fn cfg() -> EnsureConfig {
        EnsureConfig::new(spawn(), "test-app")
    }

    /// A daemon that refuses the connection may close it before the `ping` is
    /// written: its refusal is still there to read.
    #[tokio::test]
    async fn a_refusal_sent_before_the_ping_is_written_is_the_answer() {
        let (ours, mut daemon) = tokio::io::duplex(4096);
        daemon
            .write_all(
                b"{\"ok\":false,\"error\":\"no\",\"code\":\"integrity_rejected\",\
                \"verdict\":\"refused\"}\n",
            )
            .await
            .unwrap();
        drop(daemon);
        match ping_over(ours).await {
            Err(PingFailure::Refused(refusal)) => {
                assert_eq!(refusal.code, Code::IntegrityRejected);
            }
            other => panic!("expected the refusal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_connection_closed_with_nothing_said_is_unanswered() {
        let (ours, daemon) = tokio::io::duplex(4096);
        drop(daemon);
        match ping_over(ours).await {
            Err(PingFailure::Unanswered(reason)) => {
                assert!(reason.starts_with("write: "), "{reason}");
            }
            other => panic!("expected no answer, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn already_running_daemon_is_used_without_spawning() {
        let ep = ScriptedEndpoint::new(vec![Ok(hello("0.1.0"))]);
        let sp = ScriptedSpawner::unreachable();
        let v = ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock"))
            .await
            .unwrap();
        assert_eq!(v.version, "0.1.0");
        assert_eq!(sp.spawned.load(Ordering::SeqCst), 0);
    }

    fn refused() -> Refusal {
        Refusal::new(Code::IntegrityRejected, Verdict::Refused, "not this client")
    }

    #[tokio::test]
    async fn a_refused_first_ping_is_the_failure_and_spawns_nothing() {
        let ep = ScriptedEndpoint::new(vec![Err(PingFailure::Refused(refused()))]);
        let sp = ScriptedSpawner::unreachable();
        match ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock")).await {
            Err(EnsureFailure::Refused(refusal)) => assert_eq!(refusal, refused()),
            other => panic!("expected Refused, got {other:?}"),
        }
        assert_eq!(sp.spawned.load(Ordering::SeqCst), 0);
    }

    fn barred() -> PingFailure {
        PingFailure::Barred("Re-launch without elevation".to_string())
    }

    #[tokio::test]
    async fn an_endpoint_this_process_cannot_use_is_fatal_and_spawns_nothing() {
        let ep = ScriptedEndpoint::new(vec![Err(barred())]);
        let sp = ScriptedSpawner::unreachable();
        let err = ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock"))
            .await
            .expect_err("barred");
        assert_eq!(sp.spawned.load(Ordering::SeqCst), 0);
        let err = ConnectError::from(err);
        assert!(!err.retry, "{err:?}");
        assert!(
            matches!(&err.cause, ConnectCause::EndpointUnusable { endpoint, reason }
                if endpoint == Path::new("/tmp/x.sock")
                    && reason == "Re-launch without elevation"),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn an_endpoint_found_barred_while_waiting_ends_the_wait() {
        let ep = ScriptedEndpoint::new(vec![fail(), fail(), Err(barred())]);
        let sp = ScriptedSpawner::ok(ScriptedProc {
            alive_polls: usize::MAX,
            exit: None,
        });
        let mut spawn = spawn();
        spawn.ready_timeout = Duration::from_mins(1);
        let cfg = EnsureConfig::new(spawn, "test-app");
        let err = ensure_daemon(&ep, &sp, &cfg, Path::new("/tmp/x.sock"))
            .await
            .expect_err("barred");
        assert!(!ConnectError::from(err).retry);
        assert_eq!(ep.calls.load(Ordering::SeqCst), 3);
    }

    /// What a `ping` says of an endpoint that connecting to gives `fault`.
    fn unconnected(fault: std::io::Error) -> PingFailure {
        let endpoint = Path::new("/tmp/x.sock");
        PingFailure::unconnected(Iceoryx2ClientError::unconnected(endpoint, fault))
    }

    #[test]
    fn an_endpoint_that_is_absent_or_busy_is_unanswered() {
        use std::io::ErrorKind::{ConnectionRefused, NotFound, ResourceBusy};
        for kind in [NotFound, ConnectionRefused, ResourceBusy] {
            let failure = unconnected(kind.into());
            assert!(matches!(failure, PingFailure::Unanswered(_)), "{kind:?}");
        }
    }

    /// A unix socket that may not be opened is one a daemon that starts
    /// replaces. A Windows pipe is another user's, or this process is elevated.
    #[test]
    fn an_endpoint_that_no_daemon_can_open_up_is_barred() {
        let nowhere = unconnected(std::io::ErrorKind::NotADirectory.into());
        assert!(matches!(nowhere, PingFailure::Barred(_)), "{nowhere:?}");
        #[cfg(unix)]
        {
            let sandboxed = unconnected(std::io::Error::from_raw_os_error(1));
            assert!(matches!(sandboxed, PingFailure::Barred(_)), "{sandboxed:?}");
        }
        let denied = unconnected(std::io::Error::from_raw_os_error(if cfg!(windows) {
            5
        } else {
            13
        }));
        assert_eq!(
            matches!(denied, PingFailure::Barred(_)),
            cfg!(windows),
            "{denied:?}"
        );
    }

    #[tokio::test]
    async fn a_refusal_while_waiting_for_a_spawned_daemon_ends_the_wait() {
        let ep = ScriptedEndpoint::new(vec![fail(), fail(), Err(PingFailure::Refused(refused()))]);
        let sp = ScriptedSpawner::ok(ScriptedProc {
            alive_polls: usize::MAX,
            exit: None,
        });
        let mut spawn = spawn();
        spawn.ready_timeout = Duration::from_mins(1);
        let cfg = EnsureConfig::new(spawn, "test-app");
        match ensure_daemon(&ep, &sp, &cfg, Path::new("/tmp/x.sock")).await {
            Err(EnsureFailure::Refused(refusal)) => assert_eq!(refusal, refused()),
            other => panic!("expected Refused, got {other:?}"),
        }
        assert_eq!(ep.calls.load(Ordering::SeqCst), 3);
        assert_eq!(sp.spawned.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_ready_timeout_past_what_the_clock_holds_is_no_limit() {
        let ep = ScriptedEndpoint::new(vec![fail(), fail(), Ok(hello("0.1.0"))]);
        let sp = ScriptedSpawner::ok(ScriptedProc {
            alive_polls: usize::MAX,
            exit: None,
        });
        let mut spawn = spawn();
        spawn.ready_timeout = Duration::MAX;
        let cfg = EnsureConfig::new(spawn, "test-app");
        let v = ensure_daemon(&ep, &sp, &cfg, Path::new("/tmp/x.sock"))
            .await
            .unwrap();
        assert_eq!(v.version, "0.1.0");
    }

    #[tokio::test]
    async fn spawns_then_waits_for_readiness() {
        let ep = ScriptedEndpoint::new(vec![fail(), fail(), Ok(hello("0.1.0"))]);
        let sp = ScriptedSpawner::ok(ScriptedProc {
            alive_polls: usize::MAX,
            exit: None,
        });
        let v = ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock"))
            .await
            .unwrap();
        assert_eq!(v.version, "0.1.0");
        assert_eq!(sp.spawned.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn lost_spawn_race_still_succeeds_when_winner_answers() {
        // Our spawn exits immediately (single-instance lock held by the
        // winner), but a later ping answers: SUCCESS per the spec.
        let ep = ScriptedEndpoint::new(vec![fail(), fail(), Ok(hello("0.1.0"))]);
        let sp = ScriptedSpawner::ok(ScriptedProc {
            alive_polls: 0,
            exit: Some(ExitInfo {
                status: Some(1),
                stderr_tail: "already running".into(),
            }),
        });
        let v = ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock"))
            .await
            .unwrap();
        assert_eq!(v.version, "0.1.0");
    }

    #[tokio::test]
    async fn timeout_with_dead_child_diagnoses_daemon_exited() {
        let ep = ScriptedEndpoint::new(vec![fail()]);
        let sp = ScriptedSpawner::ok(ScriptedProc {
            alive_polls: 0,
            exit: Some(ExitInfo {
                status: Some(2),
                stderr_tail: "bad config".into(),
            }),
        });
        match ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock")).await {
            Err(EnsureFailure::ReadyTimeout {
                diagnosis:
                    Unready::DaemonExited {
                        status: Some(2),
                        stderr_tail,
                    },
                ..
            }) => assert_eq!(stderr_tail, "bad config"),
            other => panic!("expected DaemonExited diagnosis, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn timeout_with_live_child_diagnoses_unresponsive() {
        let ep = ScriptedEndpoint::new(vec![fail()]);
        let sp = ScriptedSpawner::ok(ScriptedProc {
            alive_polls: usize::MAX,
            exit: None,
        });
        match ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock")).await {
            Err(EnsureFailure::ReadyTimeout {
                diagnosis: Unready::Unresponsive { .. },
                ..
            }) => {}
            other => panic!("expected Unresponsive diagnosis, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn unresponsive_diagnosis_carries_last_ping_failure() {
        // Endpoint never answers; spawned proc never exits → Unresponsive,
        // and the last probe's reason must surface.
        let ep = ScriptedEndpoint::new(vec![Err(PingFailure::Unanswered(
            "connect refused (test)".into(),
        ))]);
        let sp = ScriptedSpawner::ok(ScriptedProc {
            alive_polls: usize::MAX,
            exit: None,
        });
        let err = ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock"))
            .await
            .unwrap_err();
        let err = ConnectError::from(err);
        // The rendered error message (the surface apps actually log) must
        // carry the reason too.
        assert!(
            err.to_string()
                .contains("daemon unresponsive: connect refused (test)"),
            "rendered error should carry the ping-failure reason: {err}"
        );
    }

    #[tokio::test]
    async fn spawn_io_failure_is_spawn_failed() {
        let ep = ScriptedEndpoint::new(vec![fail()]);
        let sp = ScriptedSpawner::fails();
        match ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock")).await {
            Err(EnsureFailure::SpawnFailed { binary, .. }) => {
                assert_eq!(binary, Path::new("/bundle/datamancerd"));
            }
            other => panic!("expected SpawnFailed, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_binary_the_spawner_finds_missing_is_binary_missing() {
        let ep = ScriptedEndpoint::new(vec![fail()]);
        let sp = ScriptedSpawner::answering(Some(Err(SpawnError::Missing)));
        match ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock")).await {
            Err(EnsureFailure::BinaryMissing { binary }) => {
                assert_eq!(binary, Path::new("/bundle/datamancerd"));
            }
            other => panic!("expected BinaryMissing, got {other:?}"),
        }
    }

    /// The platforms differ in the fault that spawning an empty path gives, so
    /// none is asked for one.
    #[tokio::test]
    async fn an_empty_binary_path_is_missing_and_is_not_spawned() {
        let ep = ScriptedEndpoint::new(vec![fail()]);
        let sp = ScriptedSpawner::answering(Some(Err(SpawnError::Start(
            std::io::ErrorKind::InvalidInput.into(),
        ))));
        let cfg = EnsureConfig::new(SpawnConfig::new(""), "test-app");
        match ensure_daemon(&ep, &sp, &cfg, Path::new("/tmp/x.sock")).await {
            Err(EnsureFailure::BinaryMissing { binary }) => assert_eq!(binary, Path::new("")),
            other => panic!("expected BinaryMissing, got {other:?}"),
        }
        assert_eq!(sp.spawned.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn with_no_binary_a_daemon_that_does_not_answer_is_retried_and_none_is_spawned() {
        let ep = ScriptedEndpoint::new(vec![fail(), Ok(hello("0.1.0"))]);
        let sp = ScriptedSpawner::unreachable();
        let cfg = EnsureConfig::running_only("test-app");
        let socket = Path::new("/tmp/x.sock");
        let err = ensure_daemon(&ep, &sp, &cfg, socket)
            .await
            .expect_err("no daemon");
        assert_eq!(ep.calls.load(Ordering::SeqCst), 1, "one probe an attempt");
        let err = ConnectError::from(err);
        assert!(err.retry, "{err:?}");
        assert!(
            matches!(&err.cause, ConnectCause::NotRunning { endpoint, reason }
                if endpoint == socket
                    && reason.contains("connection refused")
                    && reason.contains("no binary to start")),
            "{err:?}"
        );
        assert!(
            err.to_string()
                .starts_with("no daemon answers at /tmp/x.sock: "),
            "{err}"
        );

        let found = ensure_daemon(&ep, &sp, &cfg, socket).await.expect("found");
        assert_eq!(found.version, "0.1.0");
        assert_eq!(sp.spawned.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_start_fault_is_missing_only_when_the_path_names_no_file() {
        let not_found = || std::io::Error::from(std::io::ErrorKind::NotFound);
        let dir = tempfile::tempdir().unwrap();
        let there = dir.path().join("datamancerd");
        std::fs::write(&there, "").unwrap();

        assert!(matches!(
            SpawnError::start(&dir.path().join("absent"), not_found()),
            SpawnError::Missing
        ));
        assert!(matches!(
            SpawnError::start(&there, not_found()),
            SpawnError::Start(_)
        ));
        let denied = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        assert!(matches!(
            SpawnError::start(&dir.path().join("absent"), denied),
            SpawnError::Start(_)
        ));
    }

    #[tokio::test]
    async fn a_log_that_cannot_be_prepared_is_not_a_failed_spawn() {
        let ep = ScriptedEndpoint::new(vec![fail()]);
        let sp = ScriptedSpawner::has_no_log();
        match ensure_daemon(&ep, &sp, &cfg(), Path::new("/tmp/x.sock")).await {
            Err(EnsureFailure::LogUnusable { path, source }) => {
                assert_eq!(path, Path::new("/logs/daemon.log"));
                assert_eq!(source.kind(), std::io::ErrorKind::NotFound);
            }
            other => panic!("expected LogUnusable, got {other:?}"),
        }
    }
}
