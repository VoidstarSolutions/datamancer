//! The owner's live/paper choice, kept in `mode.toml` in the data directory.
//!
//! The file is one line, `mode = "live"` or `mode = "paper"`. The daemon reads
//! it once at start and writes it, atomically, on every `set-mode` before the
//! new mode applies. A file it cannot read leaves the daemon on paper until the
//! owner chooses again.

use std::path::{Path, PathBuf};

use datamancer_provider::Mode;
use serde::{Deserialize, Serialize};

use crate::config_hub::WriteTurn;

/// Names the mode file in place of `<data dir>/mode.toml`, as
/// `DATAMANCER_CREDENTIALS_FILE` names the credentials file, so a test or a
/// trial run never touches the owner's real choice.
pub(crate) const MODE_FILE_ENV: &str = "DATAMANCER_MODE_FILE";

const FILE_NAME: &str = "mode.toml";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Stored {
    mode: Mode,
}

/// The file the owner's live/paper choice is kept in: `mode.toml` in the
/// directory the daemon's instance lock holds, unless [`MODE_FILE_ENV`] names
/// another.
#[derive(Debug)]
pub(crate) struct ModeFile(PathBuf);

impl ModeFile {
    /// The mode file of the daemon holding `lock`: [`MODE_FILE_ENV`] when set
    /// and not empty, else `mode.toml` in the lock's data directory.
    pub(crate) fn of(lock: &crate::single_instance::InstanceLock) -> Self {
        Self(path_with_lookup(lock.data_dir(), |var| {
            std::env::var_os(var)
        }))
    }

    /// The mode file in `dir` (tests only).
    #[cfg(test)]
    pub(crate) fn in_dir(dir: &Path) -> Self {
        Self(dir.join(FILE_NAME))
    }

    /// The mode file beside the config file at `config` (tests only).
    #[cfg(test)]
    pub(crate) fn beside(config: &Path) -> Self {
        Self(config.with_file_name(FILE_NAME))
    }

    /// The mode this file sets; see [`read`](fn@read).
    pub(crate) fn read(&self) -> ModeState {
        read(&self.0)
    }

    /// Keep `mode` in this file; see [`write`](fn@write).
    ///
    /// # Errors
    ///
    /// The I/O error that stopped the write.
    pub(crate) fn write(&self, mode: Mode, turn: WriteTurn) -> std::io::Result<()> {
        write(&self.0, mode, turn)
    }

    /// The file's path, for a message.
    pub(crate) fn display(&self) -> std::path::Display<'_> {
        self.0.display()
    }
}

fn path_with_lookup(
    data_dir: &Path,
    lookup: impl Fn(&str) -> Option<std::ffi::OsString>,
) -> PathBuf {
    match lookup(MODE_FILE_ENV) {
        Some(named) if !named.is_empty() => PathBuf::from(named),
        _ => data_dir.join(FILE_NAME),
    }
}

/// Who sets the daemon's mode, chosen at start.
#[derive(Debug)]
pub(crate) enum ModeSource {
    /// A standalone daemon: its owner, who keeps the choice in this file.
    Owner(ModeFile),
    /// A daemon started with `--hosted`: its launcher, with `provision`. No
    /// mode file is read or written.
    Launcher,
}

impl From<ModeFile> for ModeSource {
    fn from(file: ModeFile) -> Self {
        Self::Owner(file)
    }
}

/// The daemon's live/paper switch as it stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SwitchState {
    /// The owner's, on a standalone daemon.
    Standalone(ModeState),
    /// A hosted daemon not yet given a mode.
    HostedWaiting,
    /// A hosted daemon in the mode its launcher gave it.
    Hosted(Mode),
}

/// A standalone daemon's live/paper switch, by where its mode came from: the
/// owner's choice, or paper when there is no mode file or it could not be
/// read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ModeState {
    /// The owner chose this mode, and the mode file holds it.
    Chosen(Mode),
    /// There is no mode file.
    Default,
    /// The mode file could not be read; the owner can choose again.
    Unreadable,
}

impl ModeState {
    /// The mode the daemon runs in.
    pub(crate) const fn mode(self) -> Mode {
        match self {
            Self::Chosen(mode) => mode,
            Self::Default | Self::Unreadable => Mode::Paper,
        }
    }
}

/// The mode the file at `path` sets: paper by default when nothing is at the
/// path, the chosen mode when it reads, and paper marked unreadable otherwise,
/// with one warning naming the path and the kind of fault, never the file's
/// text. Anything but a regular file of at most [`MAX_LEN`] bytes (a link whose
/// target has gone included) is unreadable, and is judged so without waiting
/// on it.
fn read(path: &Path) -> ModeState {
    let unreadable = |fault: &dyn std::fmt::Display| {
        tracing::warn!(
            path = %path.display(),
            %fault,
            "mode file unreadable; running paper until a mode is chosen"
        );
        ModeState::Unreadable
    };
    match crate::paths::read_small_file(path, MAX_LEN) {
        Ok(None) => ModeState::Default,
        Err(e) => unreadable(&e.kind()),
        Ok(Some(text)) => match toml::from_str::<Stored>(&text) {
            Ok(stored) => ModeState::Chosen(stored.mode),
            Err(_) => unreadable(&"not a mode file"),
        },
    }
}

/// The most a mode file may hold. One line holds the mode; anything past this
/// is not a mode file.
const MAX_LEN: u64 = 4096;

/// Keep `mode` as the owner's choice, atomically: on failure the file is as it
/// was.
///
/// # Errors
///
/// The I/O error that stopped the write.
fn write(path: &Path, mode: Mode, turn: WriteTurn) -> std::io::Result<()> {
    let text = toml::to_string(&Stored { mode }).map_err(std::io::Error::other)?;
    crate::paths::atomic_write(path, &text, turn)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use datamancer_provider::Mode;

    use super::{MODE_FILE_ENV, ModeState, WriteTurn, path_with_lookup, read, write};

    fn file_holding(text: &str) -> (tempfile::TempDir, std::path::PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mode.toml");
        std::fs::write(&path, text).unwrap();
        (dir, path)
    }

    /// Make a FIFO at `path`.
    #[cfg(unix)]
    fn mkfifo(path: &Path) {
        let made = std::process::Command::new("mkfifo").arg(path).status();
        assert!(made.unwrap().success());
    }

    #[test]
    fn a_mode_file_under_a_regular_file_reads_paper_default() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("plain");
        std::fs::write(&plain, "x").unwrap();
        assert_eq!(read(&plain.join("mode.toml")), ModeState::Default);
    }

    #[test]
    fn no_file_reads_paper_default() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read(&dir.path().join("mode.toml")), ModeState::Default);
    }

    #[test]
    fn a_written_mode_reads_back_chosen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mode.toml");
        for mode in [Mode::Live, Mode::Paper] {
            write(&path, mode, WriteTurn::for_test()).unwrap();
            assert_eq!(read(&path), ModeState::Chosen(mode));
        }
    }

    #[test]
    fn garbage_reads_paper_unreadable() {
        for text in [
            "not toml at all [",
            "",
            "mode = 5",
            "mode = \"live\"\nextra = 1",
        ] {
            let (_dir, path) = file_holding(text);
            assert_eq!(read(&path), ModeState::Unreadable, "{text:?}");
        }
    }

    #[test]
    fn an_unknown_mode_reads_paper_unreadable() {
        let (_dir, path) = file_holding("mode = \"sandbox\"\n");
        assert_eq!(read(&path), ModeState::Unreadable);
    }

    #[test]
    fn a_directory_at_the_path_reads_paper_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(read(dir.path()), ModeState::Unreadable);
    }

    /// A FIFO at the path is not a mode file: it reads unreadable at once
    /// rather than waiting for a writer.
    #[cfg(unix)]
    #[test]
    fn a_fifo_at_the_path_reads_unreadable_without_blocking() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mode.toml");
        mkfifo(&path);
        let (tx, rx) = std::sync::mpsc::channel();
        let reading = path.clone();
        std::thread::spawn(move || {
            let _ = tx.send(read(&reading));
        });
        let got = rx.recv_timeout(std::time::Duration::from_secs(3));
        if got.is_err() {
            // A reader is stuck on the FIFO: open its other end so it ends.
            let _ = std::fs::OpenOptions::new().write(true).open(&path);
        }
        assert_eq!(got.ok(), Some(ModeState::Unreadable));
    }

    /// A file far larger than any mode file is not read whole.
    #[test]
    fn an_oversized_file_reads_unreadable() {
        let (_dir, path) = file_holding(&format!("mode = \"live\"\n#{}\n", "x".repeat(64 * 1024)));
        assert_eq!(read(&path), ModeState::Unreadable);
    }

    /// A link at the path whose target has gone is a lost choice, not a
    /// choice never made.
    #[cfg(unix)]
    #[test]
    fn a_dangling_symlink_reads_unreadable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("mode.toml");
        std::os::unix::fs::symlink(dir.path().join("moved-away.toml"), &path).unwrap();
        assert_eq!(read(&path), ModeState::Unreadable);
    }

    #[test]
    fn a_failed_write_leaves_the_choice() {
        let (_dir, path) = file_holding("mode = \"live\"\n");
        let under_a_file = path.join("mode.toml");
        assert!(write(&under_a_file, Mode::Paper, WriteTurn::for_test()).is_err());
        assert_eq!(read(&path), ModeState::Chosen(Mode::Live));
    }

    #[test]
    fn only_a_chosen_mode_runs_live() {
        assert_eq!(ModeState::Chosen(Mode::Live).mode(), Mode::Live);
        assert_eq!(ModeState::Chosen(Mode::Paper).mode(), Mode::Paper);
        assert_eq!(ModeState::Default.mode(), Mode::Paper);
        assert_eq!(ModeState::Unreadable.mode(), Mode::Paper);
    }

    /// A path the environment names is used whatever its bytes, so a test
    /// naming a non-UTF-8 path never falls back to the owner's real file.
    #[cfg(unix)]
    #[test]
    fn the_env_names_a_non_utf8_file() {
        use std::os::unix::ffi::OsStringExt;
        let odd = std::ffi::OsString::from_vec(b"/x/mode-\xff.toml".to_vec());
        let expected = std::path::PathBuf::from(odd.clone());
        let named = move |var: &str| (var == MODE_FILE_ENV).then(|| odd.clone());
        assert_eq!(path_with_lookup(Path::new("/data"), named), expected);
    }

    #[test]
    fn the_env_names_the_file() {
        let data_dir = Path::new("/data");
        let named = |var: &str| (var == MODE_FILE_ENV).then(|| "/x/mode.toml".into());
        assert_eq!(path_with_lookup(data_dir, named), Path::new("/x/mode.toml"));
        let empty = |var: &str| (var == MODE_FILE_ENV).then(std::ffi::OsString::new);
        let unset = |_: &str| None;
        assert_eq!(
            path_with_lookup(data_dir, empty),
            Path::new("/data/mode.toml")
        );
        assert_eq!(
            path_with_lookup(data_dir, unset),
            Path::new("/data/mode.toml")
        );
    }
}
