//! Unix implementations of the lifecycle seams: a tokio-UDS
//! [`ControlEndpoint`] and a detached-process [`DaemonSpawner`]. A Windows
//! port replaces this module (named pipe + `CreateProcess`) without touching
//! the state machine.

use std::io::{Read as _, Seek as _, SeekFrom};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use tokio::net::UnixStream;

use crate::app::lifecycle::{
    ControlEndpoint, DaemonHello, DaemonSpawner, ExitInfo, PingFailure, SpawnError, SpawnedDaemon,
    open_log,
};
use crate::protocol::uds::{Reply, Request};

/// How much of the daemon log to quote in an exit diagnosis.
const LOG_TAIL_BYTES: u64 = 2048;

pub(crate) struct TokioEndpoint;

impl ControlEndpoint for TokioEndpoint {
    async fn ping(&self, socket: &Path, timeout: Duration) -> Result<DaemonHello, PingFailure> {
        let attempt = async {
            let stream = UnixStream::connect(socket)
                .await
                .map_err(|e| PingFailure::Unanswered(format!("connect: {e}")))?;
            let (read, mut write) = stream.into_split();
            let mut line = serde_json::to_vec(&Request::Ping)
                .map_err(|e| PingFailure::Unanswered(format!("encode: {e}")))?;
            line.push(b'\n');
            write
                .write_all(&line)
                .await
                .map_err(|e| PingFailure::Unanswered(format!("write: {e}")))?;
            let reply_line = BufReader::new(read)
                .lines()
                .next_line()
                .await
                .map_err(|e| PingFailure::Unanswered(format!("read: {e}")))?
                .ok_or_else(|| PingFailure::Unanswered("eof before reply".to_string()))?;
            let reply: Reply = serde_json::from_str(&reply_line)
                .map_err(|e| PingFailure::Unanswered(format!("decode: {e}")))?;
            PingFailure::read(reply)
        };
        tokio::time::timeout(timeout, attempt)
            .await
            .map_err(|_| PingFailure::Unanswered("probe timed out".to_string()))?
    }
}

/// Spawns the daemon **detached** (its own session via `process_group(0)`),
/// stdio appended to a log file — the daemon is a shared host service that
/// must outlive the spawning app.
pub(crate) struct ProcessSpawner;

pub(crate) struct UnixDaemonProcess {
    /// Held until it is dropped.
    child: Option<Child>,
    log_path: PathBuf,
    exited: Option<ExitInfo>,
}

impl DaemonSpawner for ProcessSpawner {
    type Proc = UnixDaemonProcess;

    fn spawn(
        &self,
        binary: &Path,
        config: Option<&Path>,
        log_path: &Path,
    ) -> Result<UnixDaemonProcess, SpawnError> {
        let (stdout, stderr) = open_log(log_path)?;
        let mut cmd = Command::new(binary);
        if let Some(config) = config {
            cmd.arg("--config").arg(config);
        }
        cmd.stdin(Stdio::null()).stdout(stdout).stderr(stderr);
        #[cfg(unix)]
        {
            use std::os::unix::process::CommandExt as _;
            cmd.process_group(0);
        }
        let child = cmd
            .spawn()
            .map_err(|source| SpawnError::start(binary, source))?;
        Ok(UnixDaemonProcess {
            child: Some(child),
            log_path: log_path.to_path_buf(),
            exited: None,
        })
    }
}

impl SpawnedDaemon for UnixDaemonProcess {
    fn poll_exit(&mut self) -> Option<ExitInfo> {
        if self.exited.is_none()
            && let Some(child) = &mut self.child
            && let Ok(Some(status)) = child.try_wait()
        {
            self.exited = Some(ExitInfo {
                status: status.code(),
                stderr_tail: log_tail(&self.log_path),
            });
        }
        self.exited.clone()
    }
}

impl Drop for UnixDaemonProcess {
    /// Leave the daemon running, and a thread waiting for it: one that exits
    /// stays in the process table until this process has waited for it.
    fn drop(&mut self) {
        if self.exited.is_none()
            && let Some(mut child) = self.child.take()
        {
            let _ = std::thread::Builder::new()
                .name("datamancerd-wait".to_string())
                .spawn(move || child.wait());
        }
    }
}

/// Last [`LOG_TAIL_BYTES`] of the daemon log, best effort (empty on any
/// error). The seek offset can land mid-multibyte UTF-8 character, so the
/// raw bytes are decoded lossily rather than with `read_to_string` (which
/// would error on the truncated char and collapse the whole tail to "" right
/// when a `DaemonExited` diagnosis needs it most).
fn log_tail(path: &Path) -> String {
    let read = || -> std::io::Result<Vec<u8>> {
        let mut f = std::fs::File::open(path)?;
        let len = f.metadata()?.len();
        f.seek(SeekFrom::Start(len.saturating_sub(LOG_TAIL_BYTES)))?;
        let mut buf = Vec::new();
        f.read_to_end(&mut buf)?;
        Ok(buf)
    };
    let bytes = read().unwrap_or_default();
    String::from_utf8_lossy(&bytes).trim().to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::app::lifecycle::{ControlEndpoint, DaemonSpawner, SpawnedDaemon};
    use std::time::Duration;

    fn fake_daemon(reply: &'static str) -> std::path::PathBuf {
        let dir = tempfile::tempdir().unwrap().keep();
        let path = dir.join("control.sock");
        let listener = tokio::net::UnixListener::bind(&path).unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            let _req = lines.next_line().await.unwrap();
            write.write_all(reply.as_bytes()).await.unwrap();
            write.write_all(b"\n").await.unwrap();
        });
        path
    }

    #[tokio::test]
    async fn ping_extracts_version_from_a_live_socket() {
        let path = fake_daemon(r#"{"ok":true,"version":"9.9.9"}"#);
        let hello = TokioEndpoint
            .ping(&path, Duration::from_secs(1))
            .await
            .unwrap();
        assert_eq!(hello.version, "9.9.9");
    }

    #[tokio::test]
    async fn ping_tells_a_refusal_from_no_answer() {
        use crate::codes::{Code, Refusal, Verdict};

        let path = fake_daemon(r#"{"ok":false,"code":"shutting_down","message":"…"}"#);
        match TokioEndpoint.ping(&path, Duration::from_secs(1)).await {
            Err(PingFailure::Refused(refusal)) => assert_eq!(
                refusal,
                Refusal::new(Code::ShuttingDown, Verdict::Refused, "…")
            ),
            other => panic!("expected a refusal, got {other:?}"),
        }
        for unreadable in ["not json", r#"{"ok":true}"#] {
            let path = fake_daemon(unreadable);
            assert!(
                matches!(
                    TokioEndpoint.ping(&path, Duration::from_secs(1)).await,
                    Err(PingFailure::Unanswered(_))
                ),
                "{unreadable}"
            );
        }
        let absent = std::path::Path::new("/nonexistent/never.sock");
        assert!(matches!(
            TokioEndpoint.ping(absent, Duration::from_millis(200)).await,
            Err(PingFailure::Unanswered(_))
        ));
    }

    #[test]
    fn log_tail_returns_trailing_bytes_trimmed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("d.log");
        // Bigger than LOG_TAIL_BYTES so the seek actually truncates.
        let body = "x".repeat(3000);
        std::fs::write(&path, format!("{body}\n")).unwrap();
        let tail = log_tail(&path);
        assert!(!tail.is_empty());
        assert!(u64::try_from(tail.len()).unwrap() <= LOG_TAIL_BYTES);
        assert!(tail.chars().all(|c| c == 'x'));
    }

    #[test]
    fn log_tail_is_lossy_across_a_multibyte_boundary() {
        // '…' is a 3-byte UTF-8 char; 2048 is not a multiple of 3, so a run
        // of them long enough to be truncated always has the cut point land
        // mid-character (proof: for a run of N 3-byte chars the cut's
        // position within the run is `3*N - 2048 (mod 3)` = `-2048 mod 3` =
        // 1, independent of N — never 0, i.e. never a char boundary).
        let content = "…".repeat(2000);
        let cut = content
            .len()
            .saturating_sub(usize::try_from(LOG_TAIL_BYTES).unwrap());
        assert!(
            !content.is_char_boundary(cut),
            "fixture must land mid multibyte char for this test to be meaningful"
        );

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("d.log");
        std::fs::write(&path, &content).unwrap();

        // `read_to_string` would hit InvalidData on the split char and the
        // tail would collapse to "" — assert the lossy decode doesn't.
        let tail = log_tail(&path);
        assert!(
            !tail.is_empty(),
            "lossy decode across a multibyte boundary must not collapse to empty"
        );
    }

    #[tokio::test]
    async fn spawner_detaches_logs_and_reports_exit_tail() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("d.log");
        let spawner = ProcessSpawner;
        // `--config <path>` mirrors the real invocation; sh -c ignores it.
        let mut proc_ = spawner
            .spawn(std::path::Path::new("/bin/sh"), None, &log)
            .unwrap();
        // /bin/sh with no script exits immediately (status 0) — poll until it does.
        let exit = loop {
            if let Some(e) = proc_.poll_exit() {
                break e;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        assert_eq!(exit.status, Some(0));
        assert!(log.exists(), "log file must be created");
    }

    /// A process that has exited keeps its place in the process table until
    /// its parent waits for it.
    #[tokio::test]
    async fn a_daemon_no_longer_watched_leaves_no_process_behind_when_it_exits() {
        let dir = tempfile::tempdir().unwrap();
        let proc_ = ProcessSpawner
            .spawn(Path::new("/bin/sh"), None, &dir.path().join("d.log"))
            .unwrap();
        let pid = proc_.child.as_ref().unwrap().id().to_string();
        drop(proc_);

        let listed = || {
            let ps = Command::new("ps")
                .args(["-o", "stat=", "-p", &pid])
                .output();
            String::from_utf8(ps.unwrap().stdout).unwrap()
        };
        let gone = async {
            while !listed().is_empty() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(5), gone)
            .await
            .unwrap_or_else(|_| panic!("still listed as {}", listed()));
    }
    /// Opening a pipe that nothing writes to any more waits for a writer.
    #[test]
    fn a_daemon_that_exited_is_let_go_without_a_look_at_its_log() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log.fifo");
        let made = Command::new("mkfifo").arg(&log).status().unwrap();
        assert!(made.success());
        let collected = log.clone();
        std::thread::spawn(move || std::fs::read(collected));
        let mut proc_ = ProcessSpawner
            .spawn(Path::new("/bin/sh"), None, &log)
            .unwrap();
        proc_.child.as_mut().unwrap().wait().unwrap();

        let (dropped, seen) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(proc_);
            let _ = dropped.send(());
        });
        seen.recv_timeout(Duration::from_secs(5))
            .expect("the drop waits on the log");
    }
}
