//! End-to-end: the app facade against the real binary. `#[ignore]`d — needs
//! a live iceoryx2 runtime; run with
//! `cargo test -p datamancerd --test app_facade_e2e -- --ignored --test-threads=1`.
//! The single-instance lock is per-user host-global: these tests cannot run
//! alongside a real datamancerd or in parallel with `daemon_e2e`.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use datamancer_client::app::{AdminHandle, AppHandle, Ensure, EnsureConfig};
use datamancer_client::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
use datamancer_client::{Attach, Client as _, ClientError, Connect as _, ConnectCause, LinkEnd};

/// Minimal daemon config in a tempdir; socket path returned alongside.
/// Mirrors `daemon_e2e.rs`'s fixture (same provider + `[server]` sections,
/// plus `[diagnostics]`) — overrides `admin_socket` to the tempdir.
fn write_config(dir: &Path) -> (PathBuf, PathBuf) {
    let socket = dir.join("control.sock");
    let config = dir.join("config.toml");
    std::fs::write(
        &config,
        format!(
            r#"
[provider.alpaca_crypto]
account_type = "paper"
venue = "us"

[server]
admin_socket = "{}"
service_prefix = "app-facade-e2e"

[diagnostics]
publish_interval_ms = 200
"#,
            socket.display()
        ),
    )
    .unwrap();
    (config, socket)
}

/// `text` as one POSIX shell word.
fn shell_quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', r"'\''"))
}

/// A launcher for the daemon under test with its credential store pinned to a
/// `credentials.json` in `dir`: the facade spawns with this process's
/// environment, so the pin rides on the binary it is told to run.
fn write_pinned_launcher(dir: &Path) -> PathBuf {
    let launcher = dir.join("datamancerd-pinned");
    std::fs::write(
        &launcher,
        format!(
            "#!/bin/sh\nexport DATAMANCER_CREDENTIALS_FILE={}\nexport DATAMANCER_MODE_FILE={}\nexec {} \"$@\"\n",
            shell_quote(&dir.join("credentials.json").display().to_string()),
            shell_quote(&dir.join("mode.toml").display().to_string()),
            shell_quote(env!("CARGO_BIN_EXE_datamancerd")),
        ),
    )
    .unwrap();
    std::fs::set_permissions(&launcher, std::fs::Permissions::from_mode(0o700)).unwrap();
    launcher
}

fn ensure_cfg(dir: &Path, name: &str) -> EnsureConfig {
    let (config, socket) = write_config(dir);
    let mut cfg = EnsureConfig::new(write_pinned_launcher(dir), name);
    cfg.config_path = Some(config);
    cfg.control_socket = Some(socket);
    cfg.log_path = Some(dir.join("daemon.log"));
    cfg.ready_timeout = Duration::from_secs(15);
    cfg
}

/// Stop the daemon the facade spawned: the `shutdown` op over that test's own
/// control socket, then wait until the instance lock is free, so the next
/// test never starts beside a dying daemon. A free lock means the daemon has
/// exited; its socket closes a few milliseconds before that, so a closed
/// socket proves nothing. It never reads the lock's pid, which may be another
/// daemon's.
async fn stop_daemon(handle: AppHandle) {
    // A transport error can mean the daemon finished stopping before it
    // answered; the wait below tells. Only a refusal fails the test.
    if let Err(e @ ClientError::Refused(_)) = handle.shutdown_daemon().await {
        panic!("shutdown_daemon refused: {e}");
    }
    wait_until_no_daemon().await;
}

/// [`stop_daemon`], asked through a link's admin handle.
async fn stop_daemon_of(admin: &AdminHandle) {
    if let Err(e @ ClientError::Refused(_)) = admin.shutdown_daemon().await {
        panic!("shutdown_daemon refused: {e}");
    }
    wait_until_no_daemon().await;
}

/// Whether a daemon holds the instance lock. It never reads the lock's pid.
fn a_daemon_runs() -> bool {
    let lock = directories::ProjectDirs::from("", "", "datamancer")
        .expect("a home directory")
        .data_dir()
        .join("datamancerd.lock");
    match std::fs::File::open(&lock) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
        Err(e) => panic!("open the instance lock: {e}"),
        // Taken and dropped at once: free means the daemon has exited.
        Ok(file) => match file.try_lock() {
            Ok(()) => false,
            Err(std::fs::TryLockError::WouldBlock) => true,
            Err(std::fs::TryLockError::Error(e)) => panic!("try the instance lock: {e}"),
        },
    }
}

/// Wait until the instance lock is free.
async fn wait_until_no_daemon() {
    let deadline = Instant::now() + Duration::from_secs(15);
    while a_daemon_runs() {
        assert!(
            Instant::now() < deadline,
            "daemon still holds its instance lock after shutdown"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
#[ignore = "needs live iceoryx2 runtime and host-global single-instance lock"]
async fn ensure_spawns_daemon_and_health_reports_version() {
    let dir = tempfile::tempdir().unwrap();
    let (handle, _events) = AppHandle::ensure(ensure_cfg(dir.path(), "e2e-a"))
        .await
        .expect("ensure must spawn and connect");
    assert!(!handle.daemon_version().is_empty());
    let health = handle.health().await.expect("health");
    assert_eq!(
        health.daemon.version.as_deref(),
        Some(handle.daemon_version())
    );
    assert_eq!(health.daemon.credential_backend.as_deref(), Some("file"));
    assert!(
        !health.providers.is_empty(),
        "configured provider must appear"
    );
    stop_daemon(handle).await;
}

#[tokio::test]
#[ignore = "needs live iceoryx2 runtime and host-global single-instance lock"]
async fn concurrent_ensures_share_one_daemon() {
    let dir = tempfile::tempdir().unwrap();
    // Same socket + config: both race to spawn; the lock arbitrates.
    let cfg_a = ensure_cfg(dir.path(), "e2e-race-a");
    let cfg_b = ensure_cfg(dir.path(), "e2e-race-b");
    let (ra, rb) = tokio::join!(AppHandle::ensure(cfg_a), AppHandle::ensure(cfg_b));
    let (a, _ea) = ra.expect("racer A must succeed (spawn or lost-race connect)");
    let (b, _eb) = rb.expect("racer B must succeed (spawn or lost-race connect)");
    assert_eq!(a.daemon_version(), b.daemon_version());
    // Both clients registered on the one daemon.
    let snapshot = a.snapshot().await.expect("snapshot");
    assert!(snapshot.client_sessions.len() >= 2);
    b.close().await;
    stop_daemon(a).await;
}

/// With nothing at the socket, a connect spawns the daemon and its link's
/// client and admin handle both reach it.
#[tokio::test]
#[ignore = "needs live iceoryx2 runtime and host-global single-instance lock"]
async fn ensure_spawns_a_daemon_when_none_answers() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = ensure_cfg(dir.path(), "e2e-ensure");
    assert!(!a_daemon_runs(), "a daemon is already running");

    let link = Ensure::new(cfg)
        .connect(1)
        .await
        .expect("a connect must spawn and connect");

    assert!(a_daemon_runs(), "no daemon holds the instance lock");
    let health = link.admin.health().await.expect("health");
    assert_eq!(
        health.daemon.version.as_deref(),
        Some(link.client.daemon_version())
    );
    let snapshot = link.client.snapshot().await.expect("snapshot");
    assert_eq!(snapshot.client_sessions.len(), 1);
    stop_daemon_of(&link.admin).await;
}

/// `Attach` fails, to be retried, when no daemon answers, and starts none;
/// with a daemon running it connects to that one.
#[tokio::test]
#[ignore = "needs live iceoryx2 runtime and host-global single-instance lock"]
async fn attach_connects_to_a_running_daemon_and_spawns_none() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = ensure_cfg(dir.path(), "e2e-spawner");
    let socket = cfg.control_socket.clone().expect("a socket");
    let mut attach = Attach::<Iceoryx2Client>::new(Iceoryx2Config::new(&socket, "e2e-attach"));

    let Err(err) = attach.connect(1).await else {
        panic!("attached to no daemon");
    };
    assert!(err.retry, "{err:?}");
    assert!(matches!(err.cause, ConnectCause::Transport(_)), "{err:?}");
    assert!(!socket.exists(), "a control socket appeared");
    assert!(!a_daemon_runs(), "a daemon was started");

    let spawned = Ensure::new(cfg).connect(1).await.expect("spawn a daemon");
    let attached = attach.connect(2).await.expect("attach to it");

    let () = attached.admin;
    assert_eq!(
        attached.client.daemon_version(),
        spawned.client.daemon_version()
    );
    // Both sessions are on the one daemon.
    let snapshot = attached.client.snapshot().await.expect("snapshot");
    assert_eq!(snapshot.client_sessions.len(), 2);
    attached.client.close().await;
    stop_daemon_of(&spawned.admin).await;
}

/// Once its link's session is closed an admin handle's calls fail, and open
/// no session in its place.
#[tokio::test]
#[ignore = "needs live iceoryx2 runtime and host-global single-instance lock"]
async fn an_admin_handle_outlives_nothing_but_its_link() {
    let dir = tempfile::tempdir().unwrap();
    let link = Ensure::new(ensure_cfg(dir.path(), "e2e-admin"))
        .connect(1)
        .await
        .expect("spawn and connect");
    let observer = Ensure::new(ensure_cfg(dir.path(), "e2e-observer"))
        .connect(1)
        .await
        .expect("connect beside it");
    let sessions = async || {
        let snapshot = observer.client.snapshot().await.expect("snapshot");
        snapshot.client_sessions.len()
    };
    let admin = link.admin.clone();
    admin.health().await.expect("health on an open link");
    assert_eq!(sessions().await, 2);

    link.client.close().await;
    let end = tokio::time::timeout(Duration::from_secs(10), link.client.link().ended())
        .await
        .expect("the link ends");
    assert_eq!(end, LinkEnd::Closed);
    drop(link);

    for outcome in [
        admin.health().await.map(|_| ()),
        admin.get_config().await.map(|_| ()),
    ] {
        assert!(
            matches!(outcome, Err(ClientError::Ended(LinkEnd::Closed))),
            "{outcome:?}"
        );
    }
    assert_eq!(sessions().await, 1, "an admin call opened a session");
    stop_daemon_of(&observer.admin).await;
}
