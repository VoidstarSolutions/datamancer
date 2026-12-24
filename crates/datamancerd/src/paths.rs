//! Filesystem plumbing for the daemon's config file: the platform-native
//! default location, first-run scaffolding, and atomic writes.
//!
//! Writes are atomic within a filesystem: the new contents land in a sibling
//! temp file which is then renamed over the target, so a reader (including a
//! concurrently-restarting daemon) never observes a torn config.

use std::io::Write as _;
use std::path::{Path, PathBuf};

use crate::config_hub::WriteTurn;
use crate::error::{DaemonError, Result as DaemonResult};
use crate::single_instance::InstanceLock;

/// Atomically replace `path` with `contents`: write a fresh `<path>.tmp` in the
/// same directory (whatever an earlier or crashed write left there is removed
/// first), fsync, rename over `path`, then sync its directory. Two writes at
/// once would share the temp file, so each takes a [`WriteTurn`], which only
/// the config hub's lock mints.
///
/// # Errors
///
/// Propagates I/O errors from create/write/sync/rename. On failure the target
/// file is untouched (the temp file is best-effort removed).
pub(crate) fn atomic_write(path: &Path, contents: &str, _turn: WriteTurn) -> std::io::Result<()> {
    replace(path, contents)
}

/// [`atomic_write`]'s steps, for the one write made before the config hub
/// exists (the first-run config) and for this module's tests.
fn replace(path: &Path, contents: &str) -> std::io::Result<()> {
    let tmp = path.with_added_extension("tmp");
    let result = (|| {
        let mut f = fresh_temp_file(&tmp)?;
        f.write_all(contents.as_bytes())?;
        f.sync_all()?;
        std::fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    result?;
    sync_parent(path);
    Ok(())
}

/// Best effort: sync `path`'s directory so the rename into it survives a
/// power loss. A failure is logged, not returned.
fn sync_parent(path: &Path) {
    #[cfg(unix)]
    {
        let dir = match path.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir,
            _ => Path::new("."),
        };
        if let Err(e) = std::fs::File::open(dir).and_then(|dir| dir.sync_all()) {
            tracing::warn!(path = %path.display(), kind = %e.kind(), "directory sync after write failed");
        }
    }
    #[cfg(not(unix))]
    let _ = path;
}

/// The text of the regular file at `path`, of at most `max_len` bytes, or
/// `None` when nothing is at the path: the reading half of [`atomic_write`],
/// for a small file the owner keeps. A link whose target has gone is
/// something at the path, so it is an error, not `None`. The file is opened
/// without waiting and its own handle is checked, so a FIFO or any other kind
/// of file is refused rather than waited on.
///
/// # Errors
///
/// `InvalidInput` when `path` is not a regular file, `FileTooLarge` past
/// `max_len` bytes, `InvalidData` for text that is not UTF-8, and any I/O
/// error from opening or reading it.
pub fn read_small_file(path: &Path, max_len: u64) -> std::io::Result<Option<String>> {
    use std::io::{Error, ErrorKind, Read};

    match std::fs::symlink_metadata(path) {
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {
            return Ok(None);
        }
        Err(e) => return Err(e),
        Ok(_) => {}
    }

    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(rustix::fs::OFlags::NONBLOCK.bits().cast_signed());
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Err(Error::new(ErrorKind::InvalidInput, "not a regular file"));
    }
    let mut bytes = Vec::new();
    file.take(max_len.saturating_add(1))
        .read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max_len {
        return Err(ErrorKind::FileTooLarge.into());
    }
    String::from_utf8(bytes)
        .map(Some)
        .map_err(|e| Error::new(ErrorKind::InvalidData, e))
}

/// A temp file at `tmp` that this call creates: whatever an earlier write left
/// there (a FIFO, a link) is removed first rather than opened.
fn fresh_temp_file(tmp: &Path) -> std::io::Result<std::fs::File> {
    match std::fs::remove_file(tmp) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(tmp)
}

/// The platform-native default config file:
/// `<config_dir>/config.toml` for the `datamancer` project
/// (macOS: `~/Library/Application Support/datamancer/config.toml`;
/// Linux: `$XDG_CONFIG_HOME/datamancer/config.toml`).
#[must_use]
pub fn default_config_path() -> Option<PathBuf> {
    directories::ProjectDirs::from("", "", "datamancer")
        .map(|dirs| dirs.config_dir().join("config.toml"))
}

/// The platform-native **data** directory, home of the daemon's instance
/// lock, its mode file and its embedded storage (the cache and tap log):
/// `<data_dir>/datamancer`
/// (macOS: `~/Library/Application Support/datamancer`;
/// Linux: `~/.local/share/datamancer`, `$XDG_DATA_HOME` respected).
///
/// This is the data-dir analog of [`default_config_path`]'s config dir — a
/// growing embedded database belongs in the data dir, not the config dir (they
/// coincide on macOS but not on Linux).
#[must_use]
pub fn default_data_dir() -> Option<PathBuf> {
    directories::ProjectDirs::from("", "", "datamancer").map(|dirs| dirs.data_dir().to_path_buf())
}

/// The commented first-run scaffold. The control socket default now lives in
/// the runtime/data dir and needs no root (see [`crate::config`]'s
/// `default_admin_socket`, which resolves
/// `datamancer_client::default_control_socket()`).
#[must_use]
pub fn default_config_toml() -> String {
    // The same-host data plane on Windows is WS-loopback (iceoryx2 shared
    // memory is not viable on Windows — see the native-Windows spec §2.5), so
    // the scaffold enables `[ws]` on loopback by default: it is the *only*
    // data transport there, so a fresh Windows daemon must serve it out of the
    // box (the shipped Windows binary is built `--features ws`). On unix the
    // data plane is iceoryx2 and `[ws]` stays off (omitted here), so the
    // scaffold is unchanged on unix.
    #[cfg(windows)]
    const PLATFORM_DATA_PLANE: &str = r#"
# Windows same-host data plane: WS over loopback (iceoryx2 shared memory is not
# viable on Windows). Enabled by default because it is the only data transport
# on Windows; the app's AppHandle dials ws://127.0.0.1:9001 by convention.
[ws]
enabled = true
bind = "127.0.0.1"
port = 9001
"#;
    #[cfg(not(windows))]
    const PLATFORM_DATA_PLANE: &str = "";

    let base = r#"# datamancerd configuration.
#
# Generated on first run; edit by hand or through the web UI settings page
# (http://127.0.0.1:8080/config). UI saves rewrite this file and drop comments.
# Changes take effect on daemon restart, except to the `[provider.*]` sections,
# which `configure-provider` and `remove-provider` apply to a running daemon.
#
# Credentials are NEVER read from this file or from the environment: the Alpaca
# providers take API keys from the daemon's credential store, which
# `set-credentials` writes (see crates/datamancerd/README.md).

# Compiled-in providers start disabled: the daemon boots with zero providers
# configured and providers are enabled at runtime via `configure-provider`
# (the config-service control op) or by uncommenting a section below and
# restarting. `account_type` selects the paper-trading or the live endpoint.
# [provider.alpaca]
# account_type = "paper"
# history_feed = "iex"            # iex | sip; omit to follow the stream feed

# Uncomment for the crypto provider (venues: "us", "us_kraken", "eu_kraken").
# [provider.alpaca_crypto]
# account_type = "paper"
# venue = "us"

# Historical read-through cache; required by cache-using persistence presets.
# `path` is optional for embedded: it defaults to the platform data dir
# (macOS ~/Library/Application Support/datamancer/cache.db, Linux
# ~/.local/share/datamancer/cache.db) and is created on first use.
# [cache]
# backend = "embedded"
# path = "/path/to/cache.db"

# Live tap-log write-through; required by tap-writing persistence presets.
# `path` is optional for embedded (defaults to <data dir>/taplog.db).
# [tap_log]
# backend = "embedded"
# path = "/path/to/taplog.db"

[server]
# UDS control socket (same-host operator surface). It is owner-only (0600);
# its directory is yours to keep (README, "Control transport"). Defaults to the
# datamancer-owned well-known path ($XDG_RUNTIME_DIR/datamancer/control.sock on
# Linux, ~/Library/Application Support/datamancer/control.sock on macOS) that
# consumers resolve by convention. Uncomment only to override.
# admin_socket = "/path/to/control.sock"

# Read-mostly operator UI + JSON API + the config settings page. Loopback only.
# `bind` picks ONE address family. Reach the UI at the literal http://<bind>:<port>
# (e.g. http://127.0.0.1:8080), not http://localhost — on a dual-stack host
# `localhost` also resolves to IPv6 ::1, and a browser preferring that family can
# land on an unrelated service sharing the port. If :8080 collides with another
# app, change `port` here.
[web_ui]
enabled = true
bind = "127.0.0.1"
port = 8080

# Boot-time session anchors. None by default: a fresh daemon connects to
# nothing until a client subscribes or an anchor is added.
# [[startup_session]]
# provider = "alpaca-crypto"
# symbol = "BTC/USD"
# kind = "trade"
# always_on = true

# Structured logging. The subscriber installs from a best-effort peek of this
# section before the rest of config is even resolved, so RUST_LOG always
# overrides `level` if set. Uncomment only to override the defaults below.
# [log]
# level = "info"
# format = "text"
"#;
    format!("{base}{PLATFORM_DATA_PLANE}")
}

/// Resolve which config file the daemon should load.
///
/// - `Some(path)`: used verbatim; a missing file is the caller's error to
///   surface (no scaffolding of explicit paths).
/// - `None`: the platform default path; when the file does not exist, its
///   directory is created and a commented default is scaffolded.
///
/// The scaffold is written without a [`WriteTurn`]: `_lock`, the daemon's
/// instance lock, held before any config hub exists, is what keeps every
/// other writer away.
///
/// # Errors
///
/// [`DaemonError::ConfigInvalid`] when no home directory exists to derive the
/// default path; I/O errors from scaffolding.
pub fn resolve_config_path(
    explicit: Option<PathBuf>,
    _lock: &InstanceLock,
) -> DaemonResult<PathBuf> {
    if let Some(path) = explicit {
        Ok(path)
    } else {
        let default = default_config_path().ok_or_else(|| {
            DaemonError::ConfigInvalid(
                "no home directory found to derive the default config path; pass --config"
                    .to_string(),
            )
        })?;
        resolve_in(None, default)
    }
}

/// Testable core of [`resolve_config_path`]: `default` is injected so tests
/// never touch the real home directory.
fn resolve_in(explicit: Option<PathBuf>, default: PathBuf) -> DaemonResult<PathBuf> {
    if let Some(path) = explicit {
        return Ok(path);
    }
    if !default.exists() {
        let dir = default
            .parent()
            .ok_or_else(|| {
                DaemonError::ConfigInvalid(format!(
                    "default config path {} has no parent directory",
                    default.display()
                ))
            })?
            .to_path_buf();
        std::fs::create_dir_all(&dir)?;
        replace(&default, &default_config_toml())?;
        tracing::info!(path = %default.display(), "no config found; wrote default config");
    }
    Ok(default)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    /// What a crashed write left at the temp path is taken over by the next
    /// write, not left beside the target.
    #[test]
    fn a_write_reclaims_a_crashed_writes_temp_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        fs::write(dir.path().join("config.toml.tmp"), "half a wri").unwrap();
        replace(&path, "a = 1\n").unwrap();
        let names: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, ["config.toml"], "only the target is left");
    }

    /// A path that runs through a regular file holds nothing, like a path in
    /// a directory that does not exist.
    #[test]
    fn nothing_is_read_under_a_regular_file() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("plain");
        fs::write(&plain, "x").unwrap();
        assert_eq!(
            read_small_file(&plain.join("absent.toml"), 64).unwrap(),
            None
        );
    }

    /// A file past the limit is too large even when the limit falls inside a
    /// character, not text that is not UTF-8.
    #[test]
    fn read_small_file_too_large_when_the_limit_splits_a_character() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("big.toml");
        fs::write(&path, "aaaa\u{e9}b").unwrap();
        let err = read_small_file(&path, 4).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::FileTooLarge, "{err}");
    }

    /// Nothing at the path is `None`; a link whose target has gone is
    /// something there, and an error.
    #[cfg(unix)]
    #[test]
    fn read_small_file_is_none_only_when_nothing_is_there() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("absent.toml");
        assert!(read_small_file(&path, 64).unwrap().is_none());
        std::os::unix::fs::symlink(dir.path().join("gone"), &path).unwrap();
        assert_eq!(
            read_small_file(&path, 64).unwrap_err().kind(),
            std::io::ErrorKind::NotFound
        );
    }

    /// The largest limit reads the whole file rather than overflowing.
    #[test]
    fn read_small_file_takes_the_largest_limit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("small.toml");
        fs::write(&path, "mode = \"live\"\n").unwrap();
        assert_eq!(
            read_small_file(&path, u64::MAX).unwrap().unwrap(),
            "mode = \"live\"\n"
        );
    }

    #[test]
    fn atomic_write_creates_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("test.toml");
        let content = "test content\n";
        replace(&path, content).expect("atomic_write");
        let read = fs::read_to_string(&path).expect("read");
        assert_eq!(read, content);
    }

    #[test]
    fn atomic_write_replaces_existing_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("test.toml");
        fs::write(&path, "old content").expect("write old");
        replace(&path, "new content").expect("atomic_write");
        let read = fs::read_to_string(&path).expect("read");
        assert_eq!(read, "new content");
    }

    #[test]
    fn atomic_write_cleans_up_temp_on_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("subdir").join("test.toml");
        // Ensure parent doesn't exist to cause write failure.
        let result = replace(&path, "content");
        assert!(result.is_err(), "write should fail due to missing parent");
        // Verify no .tmp file was left behind (best-effort cleanup).
        let entries: Vec<_> = fs::read_dir(dir.path())
            .expect("read_dir")
            .collect::<Result<Vec<_>, _>>()
            .expect("entries");
        for entry in entries {
            let name = entry.file_name();
            assert!(
                !name.to_string_lossy().ends_with(".tmp"),
                "temp file left behind: {name:?}"
            );
        }
    }

    #[test]
    fn atomic_write_appends_tmp_extension() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.yml");
        replace(&path, "a = 1\n").expect("atomic_write");
        // Verify the target file exists.
        assert!(path.exists(), "target file should exist");
        // Verify no other .tmp files are left.
        let entries: Vec<_> = fs::read_dir(dir.path())
            .expect("read_dir")
            .collect::<Result<Vec<_>, _>>()
            .expect("entries");
        for entry in entries {
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            assert!(
                !name_str.ends_with(".tmp"),
                "temp file left behind: {name:?}"
            );
        }
    }

    /// A FIFO left at a temp path is removed rather than opened, so the
    /// write never waits on it.
    #[cfg(unix)]
    #[test]
    fn fresh_temp_file_replaces_a_fifo_without_waiting() {
        let dir = tempfile::tempdir().unwrap();
        let tmp = dir.path().join("config.toml.tmp");
        let made = std::process::Command::new("mkfifo").arg(&tmp).status();
        assert!(made.unwrap().success());
        let (tx, rx) = std::sync::mpsc::channel();
        let opening = tmp.clone();
        std::thread::spawn(move || {
            let _ = tx.send(fresh_temp_file(&opening).is_ok());
        });
        let got = rx.recv_timeout(std::time::Duration::from_secs(3));
        if got.is_err() {
            // A writer is stuck opening the FIFO: open its read end so it ends.
            let mut reader = fs::File::open(&tmp).unwrap();
            let _ = std::io::Read::read_to_end(&mut reader, &mut Vec::new());
        }
        assert_eq!(got.ok(), Some(true));
        assert!(fs::metadata(&tmp).unwrap().is_file());
    }

    #[test]
    fn atomic_write_replaces_contents() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        replace(&path, "a = 1\n").expect("first write");
        replace(&path, "a = 2\n").expect("second write");
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "a = 2\n");
        let names: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name())
            .collect();
        assert_eq!(names, ["config.toml"], "only the target is left");
    }

    #[test]
    fn scaffold_template_parses_and_validates() {
        let text = default_config_toml();
        let config = crate::config::Config::parse(&text).expect("scaffold must parse");
        config.validate().expect("scaffold must validate");
        // Scaffold contract: zero providers configured (cycle 3: providers
        // start disabled), web UI on, published default socket.
        assert!(config.provider.alpaca.is_none());
        assert!(config.provider.alpaca_crypto.is_none());
        let web = config.web_ui.expect("web_ui section");
        assert!(web.enabled);
        assert_eq!(
            config.server.admin_socket,
            datamancer_client::default_control_socket()
                .expect("home/runtime dir exists in test env"),
        );
    }

    #[test]
    fn explicit_path_is_used_verbatim_and_never_scaffolded() {
        let dir = tempfile::tempdir().expect("tempdir");
        let explicit = dir.path().join("missing.toml");
        let default = dir.path().join("default/config.toml");
        let resolved = resolve_in(Some(explicit.clone()), default).expect("resolve");
        assert_eq!(resolved, explicit);
        assert!(!explicit.exists(), "explicit paths are never scaffolded");
    }

    #[test]
    fn default_config_path_matches_documented_location() {
        let path = default_config_path().expect("home dir exists in test env");
        let s = path.to_string_lossy();
        #[cfg(target_os = "macos")]
        assert!(
            s.ends_with("Library/Application Support/datamancer/config.toml"),
            "documented macOS path drifted: {s}"
        );
        #[cfg(target_os = "linux")]
        assert!(s.ends_with("datamancer/config.toml"), "{s}");
        #[cfg(windows)]
        assert!(
            s.replace('\\', "/")
                .ends_with("datamancer/config/config.toml"),
            "documented Windows path drifted: {s}"
        );
    }

    #[test]
    fn missing_default_path_scaffolds_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let default = dir.path().join("nested/config.toml");
        let resolved = resolve_in(None, default.clone()).expect("resolve");
        assert_eq!(resolved, default);
        let first = std::fs::read_to_string(&default).expect("scaffolded file");
        crate::config::Config::parse(&first).expect("scaffold parses");

        // Second resolve must not overwrite an existing file.
        std::fs::write(&default, "[provider.alpaca]\naccount_type = \"live\"\n").unwrap();
        let resolved2 = resolve_in(None, default.clone()).expect("resolve again");
        assert_eq!(resolved2, default);
        let second = std::fs::read_to_string(&default).unwrap();
        assert!(
            second.contains("live"),
            "existing config must not be overwritten"
        );
    }
}
