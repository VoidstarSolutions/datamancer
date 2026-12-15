//! A hosted start (`--hosted`, the launcher's signal) is refused until the
//! launcher's side exists: the daemon says so and exits before it takes the
//! single-instance lock or writes any file. Spawns the binary, which exits
//! at once, so it needs no iceoryx2 runtime and runs by default.

use std::process::Command;

/// With its home and XDG folders pointed at an empty directory and no
/// `--config`, a standalone start would scaffold the default config and take
/// the lock there. A hosted start leaves the directory empty. Unix only: on
/// Windows the default folders do not follow these variables.
#[cfg(unix)]
#[test]
fn a_hosted_start_takes_no_lock_and_writes_no_file() {
    let home = tempfile::tempdir().expect("temp dir");
    let sub = |name: &str| home.path().join(name);
    let out = Command::new(env!("CARGO_BIN_EXE_datamancerd"))
        .arg("--hosted")
        .env("HOME", home.path())
        .env("XDG_CONFIG_HOME", sub("config"))
        .env("XDG_DATA_HOME", sub("data"))
        .env("XDG_CACHE_HOME", sub("cache"))
        .env("XDG_RUNTIME_DIR", sub("runtime"))
        .env("DATAMANCER_CREDENTIALS_FILE", sub("credentials.json"))
        .env("DATAMANCER_MODE_FILE", sub("mode.toml"))
        .output()
        .expect("spawn datamancerd");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success(), "a hosted start succeeded: {stderr}");
    let written: Vec<_> = std::fs::read_dir(home.path())
        .expect("read temp home")
        .map(|e| e.expect("dir entry").file_name())
        .collect();
    assert!(
        written.is_empty(),
        "a refused hosted start wrote {written:?} under its home: {stderr}"
    );
}

/// The refusal reaches stderr whatever logging is set to: `RUST_LOG=off` or
/// a config whose `[log] level` is `off` silence the daemon's log, not its
/// answer to a launcher.
#[test]
fn a_hosted_start_says_why_on_stderr_even_with_logging_off() {
    let dir = tempfile::tempdir().expect("temp dir");
    let config = dir.path().join("config.toml");
    std::fs::write(&config, "[log]\nlevel = \"off\"\n").expect("write config");
    let out = Command::new(env!("CARGO_BIN_EXE_datamancerd"))
        .arg("--hosted")
        .arg("--config")
        .arg(&config)
        .env("RUST_LOG", "off")
        .env(
            "DATAMANCER_CREDENTIALS_FILE",
            dir.path().join("credentials.json"),
        )
        .env("DATAMANCER_MODE_FILE", dir.path().join("mode.toml"))
        .output()
        .expect("spawn datamancerd");
    assert!(!out.status.success(), "a hosted start succeeded");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("hosted start is not available yet"),
        "the refusal is not on stderr: stdout {:?}, stderr {stderr:?}",
        String::from_utf8_lossy(&out.stdout)
    );
}

/// A hosted start reads no file: `--config` names a FIFO with no writer, so
/// any read of it (the `[log]` peek, say) blocks, and the start would hang.
#[cfg(unix)]
#[test]
fn a_hosted_start_reads_not_even_its_config() {
    use std::time::{Duration, Instant};

    let dir = tempfile::tempdir().expect("temp dir");
    let fifo = dir.path().join("config.toml");
    assert!(
        Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .expect("mkfifo")
            .success()
    );
    let mut child = Command::new(env!("CARGO_BIN_EXE_datamancerd"))
        .arg("--hosted")
        .arg("--config")
        .arg(&fifo)
        .env(
            "DATAMANCER_CREDENTIALS_FILE",
            dir.path().join("credentials.json"),
        )
        .env("DATAMANCER_MODE_FILE", dir.path().join("mode.toml"))
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("spawn datamancerd");
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().expect("wait") {
            assert!(!status.success(), "a hosted start succeeded");
            return;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    let _ = child.kill();
    let _ = child.wait();
    panic!("a hosted start opened its --config (blocked on the FIFO)");
}
