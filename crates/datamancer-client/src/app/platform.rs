//! Unix implementations of the lifecycle seams: a tokio-UDS
//! [`ControlEndpoint`] and a detached-process [`DaemonSpawner`]. A Windows
//! port replaces this module (named pipe + `CreateProcess`) without touching
//! the state machine.

use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use crate::app::lifecycle::{
    ControlEndpoint, DaemonHello, DaemonSpawner, ExitInfo, PingFailure, SpawnError, SpawnedDaemon,
    log_tail, open_log, ping_over,
};
use crate::iceoryx2::connect_socket;

pub(crate) struct TokioEndpoint;

impl ControlEndpoint for TokioEndpoint {
    async fn ping(&self, socket: &Path, timeout: Duration) -> Result<DaemonHello, PingFailure> {
        let attempt = async {
            let stream = connect_socket(socket)
                .await
                .map_err(PingFailure::unconnected)?;
            ping_over(stream).await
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

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};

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
            Err(PingFailure::Absent(_))
        ));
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
}
