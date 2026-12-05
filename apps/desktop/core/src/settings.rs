//! The desktop app's settings file: where to find the daemon and how long a
//! row may go without data before it reads as stale.
//!
//! The file is only ever read. A missing file means defaults; a broken file is
//! an error that names it and is left exactly as it is.

use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use directories::ProjectDirs;
use serde::{Deserialize, Serialize};

/// How many seconds a row may go without data before it reads as stale.
const DEFAULT_STALE_AFTER_SECS: u64 = 30;

/// The settings the desktop app reads from `settings.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct Settings {
    /// The daemon executable to start when none is running.
    pub daemon_binary: Option<PathBuf>,
    /// The daemon's configuration file.
    pub config_path: Option<PathBuf>,
    /// The daemon's control socket.
    pub control_socket: Option<PathBuf>,
    /// Seconds without data before a row reads as stale.
    pub stale_after_secs: u64,
}

impl Settings {
    /// The age past which a live row is stale, [`Settings::stale_after_secs`]
    /// as a [`Duration`].
    #[must_use]
    pub fn stale_after(&self) -> Duration {
        Duration::from_secs(self.stale_after_secs)
    }
}

/// The age past which a live row is stale: the loaded settings' own, or the
/// default [`Settings`]' when they could not be loaded.
///
/// # Arguments
///
/// * `loaded` - the outcome of [`load`].
#[must_use]
pub fn stale_after_or_default(loaded: &Result<Settings, SettingsError>) -> Duration {
    loaded
        .as_ref()
        .map_or_else(|_| Settings::default().stale_after(), Settings::stale_after)
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            daemon_binary: None,
            config_path: None,
            control_socket: None,
            stale_after_secs: DEFAULT_STALE_AFTER_SECS,
        }
    }
}

/// Why the settings file could not be used.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SettingsError {
    /// The file exists but could not be read.
    #[error("cannot read the settings file {}: {source}", path.display())]
    Io {
        /// The settings file.
        path: PathBuf,
        /// The underlying error.
        source: io::Error,
    },
    /// The file was read but is not valid settings.
    #[error("the settings file {} is not valid: {message}", path.display())]
    Parse {
        /// The settings file.
        path: PathBuf,
        /// What the parser said.
        message: String,
    },
}

/// Reads the settings at `path`. A missing file gives the defaults; the file is
/// never written.
///
/// # Arguments
///
/// * `path` - the settings file, normally [`settings_path`].
///
/// # Errors
///
/// [`SettingsError::Io`] when the file exists but cannot be read, and
/// [`SettingsError::Parse`] when its contents are not valid settings.
pub fn load(path: &Path) -> Result<Settings, SettingsError> {
    let bytes = match std::fs::read(path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(Settings::default()),
        Err(source) => {
            return Err(SettingsError::Io {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    serde_json::from_slice(&bytes).map_err(|e| SettingsError::Parse {
        path: path.to_path_buf(),
        message: e.to_string(),
    })
}

/// The folder holding the app's own files, under datamancer's data directory.
#[must_use]
pub fn desktop_dir() -> Option<PathBuf> {
    Some(
        ProjectDirs::from("", "", "datamancer")?
            .data_dir()
            .join("desktop"),
    )
}

/// The settings file inside [`desktop_dir`].
#[must_use]
pub fn settings_path() -> Option<PathBuf> {
    Some(desktop_dir()?.join("settings.json"))
}

/// The saved-views file inside [`desktop_dir`].
#[must_use]
pub fn views_path() -> Option<PathBuf> {
    Some(desktop_dir()?.join("views.json"))
}

/// The daemon to start: [`Settings::daemon_binary`] if it is set, else (debug
/// builds only) the daemon built beside this checkout.
///
/// # Arguments
///
/// * `settings` - the loaded [`Settings`].
#[must_use]
pub fn daemon_binary(settings: &Settings) -> Option<PathBuf> {
    if let Some(path) = &settings.daemon_binary {
        return Some(path.clone());
    }
    if cfg!(debug_assertions) {
        return Some(PathBuf::from(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../target/debug/datamancerd"
        )));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_file_gives_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let settings = load(&dir.path().join("absent.json")).unwrap();
        assert_eq!(settings.stale_after_secs, 30);
        assert_eq!(settings.daemon_binary, None);
        assert_eq!(settings.config_path, None);
        assert_eq!(settings.control_socket, None);
    }

    #[test]
    fn camel_case_fields_are_read() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(
            &path,
            r#"{"daemonBinary": "/x/datamancerd", "controlSocket": "/tmp/s.sock", "staleAfterSecs": 5}"#,
        )
        .unwrap();
        let settings = load(&path).unwrap();
        assert_eq!(
            settings.daemon_binary,
            Some(PathBuf::from("/x/datamancerd"))
        );
        assert_eq!(settings.control_socket, Some(PathBuf::from("/tmp/s.sock")));
        assert_eq!(settings.stale_after_secs, 5);
        assert_eq!(settings.config_path, None);
    }

    #[test]
    fn a_broken_file_is_a_parse_error_and_left_as_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(&path, "not json").unwrap();
        match load(&path) {
            Err(SettingsError::Parse { path: named, .. }) => assert_eq!(named, path),
            other => panic!("expected a parse error, got {other:?}"),
        }
        assert_eq!(std::fs::read(&path).unwrap(), b"not json");
    }

    #[test]
    fn an_unknown_field_is_ignored() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("settings.json");
        std::fs::write(&path, r#"{"later": 1}"#).unwrap();
        assert_eq!(load(&path).unwrap(), Settings::default());
    }

    #[test]
    fn the_stale_limit_is_the_settings_own_or_the_default_on_a_failure() {
        let five = Settings {
            stale_after_secs: 5,
            ..Settings::default()
        };
        assert_eq!(stale_after_or_default(&Ok(five)), Duration::from_secs(5));
        let failed = Err(SettingsError::Parse {
            path: PathBuf::from("settings.json"),
            message: "not json".to_owned(),
        });
        assert_eq!(stale_after_or_default(&failed), Duration::from_secs(30));
    }

    #[cfg(unix)]
    #[test]
    fn desktop_dir_ends_in_datamancer_desktop() {
        let dir = desktop_dir().unwrap();
        assert!(dir.ends_with("datamancer/desktop"), "{}", dir.display());
    }
}
