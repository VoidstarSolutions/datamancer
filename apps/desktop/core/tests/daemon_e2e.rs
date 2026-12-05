//! The driver against a real daemon: `AppConnector` spawns a `datamancerd`
//! built with the scripted provider, rows arrive over the real transport, and
//! they arrive again after the daemon is stopped and respawned: once stopped
//! with SIGTERM, once killed outright.
//!
//! Ignored by default; build the daemon first and run it alone:
//!
//! ```text
//! cargo build -p datamancerd --features scripted-provider
//! cargo test -p datamancer-desktop-core --test daemon_e2e -- --ignored --test-threads=1
//! ```
//!
//! `DATAMANCER_CREDENTIALS_FILE` must be set in the environment, so the
//! spawned daemon never opens the system keychain.
#![cfg(unix)]

mod common;

use std::io::{BufRead as _, BufReader, Write as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::{Duration, Instant};

use common::{RecordingPaint, write_views};
use datamancer_board::WireState;
use datamancer_core::{AssetClass, Instrument, ProviderId};
use datamancer_desktop_core::daemon::AppConnector;
use datamancer_desktop_core::driver::{DriverConfig, DriverHandle, HEALTH_SILENCE, driver};
use datamancer_desktop_core::status::{ConnectionView, KindView};

const KEY: &str = "scripted|equity|AAPL";

/// Process ids of every `datamancerd` whose command line contains `needle`
/// (`None` for any `datamancerd` at all).
fn daemon_pids(config: Option<&Path>) -> Vec<u32> {
    let mut pgrep = Command::new("pgrep");
    match config {
        Some(path) => pgrep.arg("-f").arg(path),
        None => pgrep.arg("-x").arg("datamancerd"),
    };
    let out = pgrep.output().expect("run pgrep");
    String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .filter_map(|word| word.parse().ok())
        .collect()
}

/// Sends `signal` (`TERM` or `KILL`) to `pid`.
///
/// On SIGTERM the daemon drops its services as it exits, so the client sees
/// its event stream end and the driver shows the loss at once. A daemon
/// killed with SIGKILL leaves its iceoryx2 node behind and ends no stream;
/// the driver sees that loss only when the daemon's health stops, after
/// [`HEALTH_SILENCE`].
fn signal(pid: u32, signal: &str) {
    let status = Command::new("kill")
        .args([&format!("-{signal}"), &pid.to_string()])
        .status()
        .expect("run kill");
    assert!(status.success(), "kill -{signal} {pid} failed");
}

/// Removes the control socket and kills any daemon still running from this
/// test's config, whether the test passed or not.
struct Cleanup {
    config: PathBuf,
    socket: PathBuf,
    /// The default daemon log, when this test's run created it. A log that
    /// existed beforehand is never touched.
    created_log: Option<PathBuf>,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        for pid in daemon_pids(Some(&self.config)) {
            let _ = Command::new("kill").args(["-9", &pid.to_string()]).status();
        }
        let _ = std::fs::remove_file(&self.socket);
        if let Some(log) = &self.created_log {
            let _ = std::fs::remove_file(log);
        }
    }
}

/// Polls `check` every 50 ms until it holds or `budget` passes; returns how
/// long it took.
async fn within(budget: Duration, what: &str, mut check: impl FnMut() -> bool) -> Duration {
    let start = Instant::now();
    while !check() {
        assert!(start.elapsed() < budget, "not within {budget:?}: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    start.elapsed()
}

fn connected(handle: &DriverHandle) -> bool {
    matches!(handle.status().connection, ConnectionView::Connected { .. })
}

/// The index of the first status painted at or after `from` that is flagged
/// as following a loss.
fn loss_index(paint: &RecordingPaint, from: usize) -> Option<usize> {
    paint
        .statuses()
        .iter()
        .enumerate()
        .skip(from)
        .find(|(_, status)| match &status.connection {
            ConnectionView::Connecting { after_loss, .. }
            | ConnectionView::Waiting { after_loss, .. } => *after_loss,
            _ => false,
        })
        .map(|(index, _)| index)
}

/// Whether some delta after the first `from` ones carries the instrument's
/// row in the live state.
fn live_after(paint: &RecordingPaint, from: usize) -> bool {
    paint
        .deltas()
        .iter()
        .skip(from)
        .flat_map(|delta| delta.changed.iter())
        .any(|row| row.key == KEY && row.state == WireState::Live)
}

/// Stops the only daemon running from `config` with `kill_signal`, waits for
/// the driver to show the loss within `loss_budget`, then to be connected to
/// a new daemon within 30 s of the stop and to paint the instrument's row
/// live. Returns the new daemon's process id.
async fn stop_and_recover(
    paint: &RecordingPaint,
    config: &Path,
    kill_signal: &str,
    loss_budget: Duration,
) -> u32 {
    let pids = daemon_pids(Some(config));
    assert_eq!(pids.len(), 1, "one daemon runs from this config: {pids:?}");
    let statuses_before = paint.statuses().len();
    let stopped_at = Instant::now();
    signal(pids[0], kill_signal);

    // Loss shows as a status flagged `after_loss`; recovery is a connected
    // status painted after that one.
    let lost_at = within(loss_budget, "status after a loss", || {
        loss_index(paint, statuses_before).is_some()
    })
    .await;
    eprintln!("SIG{kill_signal}: time to the loss status: {lost_at:?}");
    within(Duration::from_secs(30), "status connected again", || {
        let lost = loss_index(paint, statuses_before).expect("seen above");
        paint
            .statuses()
            .iter()
            .skip(lost)
            .any(|status| matches!(status.connection, ConnectionView::Connected { .. }))
    })
    .await;
    let to_recovered = stopped_at.elapsed();
    // Only rows painted from here on count: the old daemon may have sent
    // live rows in the moments before it died.
    let deltas_before = paint.deltas().len();
    within(
        Duration::from_secs(15),
        "a live row after the restart",
        || live_after(paint, deltas_before),
    )
    .await;
    eprintln!("SIG{kill_signal}: time to connected after the stop: {to_recovered:?}");
    let respawned = daemon_pids(Some(config));
    assert_eq!(respawned.len(), 1, "{respawned:?}");
    assert_ne!(respawned[0], pids[0], "a new daemon process");
    respawned[0]
}

/// Asks the daemon to shut down over its control socket and reads its reply.
fn request_shutdown(socket: &Path) -> String {
    let mut stream = UnixStream::connect(socket).expect("connect to the control socket");
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("set a read timeout");
    stream
        .write_all(b"{\"op\":\"shutdown\"}\n")
        .expect("send the shutdown");
    let mut reply = String::new();
    BufReader::new(stream)
        .read_line(&mut reply)
        .expect("read the reply");
    reply
}

/// What the test writes before it starts the driver.
struct Fixture {
    config_path: PathBuf,
    settings_path: PathBuf,
    views_path: PathBuf,
    socket: PathBuf,
    _cleanup: Cleanup,
}

/// Writes the daemon config (the scripted provider alone, a short control
/// socket under `/tmp` and a prefix of its own), the app settings pointing at
/// the daemon built beside this checkout, and a views file holding one
/// scripted instrument.
fn write_fixture(dir: &Path) -> Fixture {
    let tag = format!("dm-desktop-e2e-{}", std::process::id());
    // Short, because a unix socket path is limited to about 100 bytes.
    let socket = PathBuf::from(format!("/tmp/{tag}.sock"));
    let config_path = dir.join("datamancerd.toml");
    let cleanup = Cleanup {
        config: config_path.clone(),
        socket: socket.clone(),
        // `AppConnector` cannot set the daemon's log path, so the spawned
        // daemon appends to the client's default log.
        created_log: datamancer_client::paths::default_daemon_log().filter(|log| !log.exists()),
    };
    std::fs::write(
        &config_path,
        format!(
            "[provider.scripted]\nlive_interval_ms = 100\n\n[server]\nadmin_socket = \"{}\"\nservice_prefix = \"{tag}\"\n\n[diagnostics]\npublish_interval_ms = 200\n",
            socket.display()
        ),
    )
    .expect("write the daemon config");

    let daemon_binary = PathBuf::from(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../target/debug/datamancerd"
    ));
    let settings_path = dir.join("settings.json");
    std::fs::write(
        &settings_path,
        serde_json::json!({
            "daemonBinary": daemon_binary,
            "configPath": config_path,
            "controlSocket": socket,
            "staleAfterSecs": 30,
        })
        .to_string(),
    )
    .expect("write the settings");

    let views_path = dir.join("views.json");
    write_views(
        &views_path,
        &[Instrument::new(
            ProviderId::new("scripted"),
            AssetClass::Equity,
            "AAPL",
        )],
    );

    Fixture {
        config_path,
        settings_path,
        views_path,
        socket,
        _cleanup: cleanup,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "spawns datamancerd built with --features scripted-provider"]
async fn scripted_rows_arrive_and_survive_a_daemon_restart() {
    assert!(
        daemon_pids(None).is_empty(),
        "a datamancerd is already running; health is host-wide, stop it first"
    );

    assert!(
        std::env::var_os("DATAMANCER_CREDENTIALS_FILE").is_some(),
        "set DATAMANCER_CREDENTIALS_FILE, or the spawned daemon may open the keychain"
    );

    let dir = tempfile::tempdir().expect("tempdir");
    let Fixture {
        config_path,
        settings_path,
        views_path,
        socket,
        _cleanup,
    } = write_fixture(dir.path());

    let paint = RecordingPaint::default();
    let (future, handle): (_, DriverHandle) = driver(
        AppConnector::new(Some(settings_path)),
        paint.clone(),
        DriverConfig::new(Duration::from_secs(30), Some(views_path)),
    );
    let driver_task = tokio::spawn(future);

    let budget = Duration::from_secs(15);
    let to_connected = within(budget, "status connected", || connected(&handle)).await;
    within(budget, "a live row for the instrument", || {
        live_after(&paint, 0)
    })
    .await;
    within(budget, "quote and day unserved", || {
        handle.status().unserved.iter().any(|entry| {
            entry.key == KEY
                && entry.kinds.contains(&KindView::Quote)
                && entry.kinds.contains(&KindView::Day)
        })
    })
    .await;
    let unserved = handle.status().unserved;
    assert_eq!(unserved.len(), 1, "{unserved:?}");
    assert_eq!(
        unserved[0].kinds,
        [KindView::Quote, KindView::Day],
        "{unserved:?}"
    );
    eprintln!("time to connected: {to_connected:?}");

    // Stop the daemon under the driver; the loss is seen at once.
    stop_and_recover(&paint, &config_path, "TERM", budget).await;

    // A healthy daemon keeps reporting health, so the silence watchdog
    // never fires on it.
    let quiet_from = paint.statuses().len();
    tokio::time::sleep(HEALTH_SILENCE + Duration::from_secs(5)).await;
    assert_eq!(
        loss_index(&paint, quiet_from),
        None,
        "a healthy daemon lost"
    );
    assert!(connected(&handle), "{:?}", handle.status().connection);

    // Kill the daemon outright: no stream ends, and the loss is seen when
    // its health stops.
    stop_and_recover(&paint, &config_path, "KILL", Duration::from_secs(20)).await;

    // Stop the driver first, or it would see the shutdown as a loss and
    // spawn another daemon. Then shut the daemon down and wait for it to go.
    drop(handle);
    tokio::time::timeout(Duration::from_secs(15), driver_task)
        .await
        .expect("the driver ends once its handle is dropped")
        .expect("the driver task did not panic");
    let reply = request_shutdown(&socket);
    assert!(reply.contains("\"ok\":true"), "shutdown refused: {reply}");
    within(Duration::from_secs(15), "the daemon exits", || {
        daemon_pids(Some(&config_path)).is_empty()
    })
    .await;
}
