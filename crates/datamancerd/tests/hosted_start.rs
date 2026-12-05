//! `--hosted` refuses: a hosted start is not available yet.
//!
//! The binary is run with its home directory pointed at an empty temporary
//! directory, so the test also proves that a refused start writes nothing:
//! no single-instance lock, no config scaffold, no data directory. Unix only:
//! there the data directory follows `HOME`, so the redirect keeps the run off
//! the real one.
#![cfg(unix)]

use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

/// Long enough for a debug binary to start and refuse; a daemon that did not
/// refuse would run until killed.
const DEADLINE: Duration = Duration::from_secs(30);

/// Run the daemon with `args` and its home directory at `home`, killing it if
/// it is still running at [`DEADLINE`].
fn run_daemon(home: &Path, args: &[&str]) -> Output {
    let mut child = Command::new(env!("CARGO_BIN_EXE_datamancerd"))
        .args(args)
        .env("HOME", home)
        .env_remove("XDG_DATA_HOME")
        .env_remove("XDG_CONFIG_HOME")
        .env_remove("XDG_RUNTIME_DIR")
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn datamancerd");
    let started = Instant::now();
    while child.try_wait().expect("poll datamancerd").is_none() {
        if started.elapsed() > DEADLINE {
            child.kill().expect("kill datamancerd");
            panic!("datamancerd did not exit within {DEADLINE:?}");
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    child
        .wait_with_output()
        .expect("collect datamancerd output")
}

fn entries(dir: &Path) -> Vec<String> {
    std::fs::read_dir(dir)
        .expect("read home")
        .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
        .collect()
}

#[test]
fn hosted_start_is_refused_and_touches_nothing() {
    let home = tempfile::tempdir().expect("tempdir");
    let config = home.path().join("absent.toml");
    let output = run_daemon(
        home.path(),
        &["--hosted", "--config", config.to_str().expect("utf-8 path")],
    );
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !output.status.success(),
        "exit was {:?}: {text}",
        output.status
    );
    assert!(
        text.contains("hosted start is not available yet"),
        "output was: {text}"
    );
    assert!(
        entries(home.path()).is_empty(),
        "a refused start wrote {:?}",
        entries(home.path())
    );
}

#[test]
fn hosted_start_is_refused_without_a_config_argument() {
    let home = tempfile::tempdir().expect("tempdir");
    let output = run_daemon(home.path(), &["--hosted"]);
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        !output.status.success(),
        "exit was {:?}: {text}",
        output.status
    );
    assert!(
        text.contains("hosted start is not available yet"),
        "output was: {text}"
    );
    assert!(
        entries(home.path()).is_empty(),
        "a refused start wrote {:?}",
        entries(home.path())
    );
}
