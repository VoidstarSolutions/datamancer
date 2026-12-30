//! Well-known, datamancer-owned filesystem conventions shared by every
//! consumer and by `datamancerd` itself.
//!
//! The control socket is a client<->daemon rendezvous, so its default location
//! is owned and published here rather than configured out of band. A daemon
//! that binds the default and a client that resolves it meet with no shared
//! configuration: discovery is by convention, not by guessing.

use std::path::PathBuf;

use directories::ProjectDirs;

/// The well-known per-platform default for datamancerd's control endpoint.
///
/// - **Linux:** `$XDG_RUNTIME_DIR/datamancer/control.sock` (falls back to the
///   data dir when no runtime dir is set).
/// - **macOS:** `~/Library/Application Support/datamancer/control.sock`
///   (there is no runtime dir on macOS, so the data dir is used).
/// - **Windows:** a named pipe `\\.\pipe\datamancer\<user>\control` — the pipe
///   namespace is machine-global, so it is disambiguated per user. This is
///   disambiguation, not access control: the server adds an owner-SID
///   ACL plus client-side server-identity verification (#29).
///
/// Returns `None` when the endpoint can't be resolved — no home/runtime dir on
/// non-Windows, or no resolvable user on Windows.
#[must_use]
pub fn default_control_socket() -> Option<PathBuf> {
    #[cfg(windows)]
    {
        // Fail closed (like the non-Windows arm) rather than invent a shared
        // name if the user can't be resolved. USERNAME is disambiguation, not
        // access control, and is not globally unique; a SID is the robust key
        // (#29).
        let user = std::env::var("USERNAME").ok().filter(|u| !u.is_empty())?;
        Some(PathBuf::from(format!(
            r"\\.\pipe\datamancer\{user}\control"
        )))
    }
    #[cfg(not(windows))]
    {
        let dirs = ProjectDirs::from("", "", "datamancer")?;
        let base = dirs.runtime_dir().unwrap_or_else(|| dirs.data_dir());
        Some(base.join("control.sock"))
    }
}

/// Where `datamancerd` first binds its control socket, before it links the
/// socket into place. Not for other callers.
#[cfg(unix)]
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ControlSocketStaging {
    /// The private directory: `.<name>.bind`, beside the control socket.
    pub dir: PathBuf,
    /// The socket in it: `s`.
    pub socket: PathBuf,
}

/// Where `datamancerd` first binds its control socket for `path`. Not for other
/// callers.
///
/// The staged socket's path is 8 bytes longer than `path`, so a `path` that
/// itself fits a Unix socket address can still be one no daemon can bind.
///
/// # Arguments
///
/// * `path` - the control socket's path, as clients connect to it.
///
/// # Errors
///
/// [`InvalidInput`](std::io::ErrorKind::InvalidInput) when no daemon can bind
/// a socket for `path`: it does not end in a file's name (it ends in `/`, say),
/// or on macOS in one that is not UTF-8, or it or the staged socket's path does
/// not fit a Unix socket address, whose length differs by platform.
#[cfg(unix)]
#[doc(hidden)]
pub fn control_socket_staging(path: &std::path::Path) -> std::io::Result<ControlSocketStaging> {
    use std::io::{Error, ErrorKind};
    use std::os::unix::net::SocketAddr;

    let invalid = |why: String| Error::new(ErrorKind::InvalidInput, why);
    let name = file_name_it_ends_in(path)?;
    if cfg!(target_os = "macos") && name.to_str().is_none() {
        return Err(invalid("its name is not UTF-8".to_string()));
    }
    let mut private = std::ffi::OsString::from(".");
    private.push(name);
    private.push(".bind");
    let dir = path.with_file_name(private);
    let socket = dir.join("s");
    SocketAddr::from_pathname(path)
        .map_err(|e| invalid(format!("it does not fit a socket address: {e}")))?;
    SocketAddr::from_pathname(&socket).map_err(|e| {
        invalid(format!(
            "the private bind path {} does not fit a socket address: {e}",
            socket.display()
        ))
    })?;
    Ok(ControlSocketStaging { dir, socket })
}

/// The file's name `path` ends in, or `InvalidInput` when it ends in none (in
/// `/`, say), which no socket can be at.
#[cfg(unix)]
pub(crate) fn file_name_it_ends_in(path: &std::path::Path) -> std::io::Result<&std::ffi::OsStr> {
    use std::os::unix::ffi::OsStrExt as _;

    path.file_name()
        .filter(|name| path.as_os_str().as_bytes().ends_with(name.as_bytes()))
        .ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "it does not end in a file's name",
            )
        })
}

/// Default destination for a facade-spawned daemon's stdout/stderr:
/// `<data dir>/datamancerd.log` (macOS `~/Library/Application
/// Support/datamancer`, Linux `~/.local/share/datamancer`).
#[must_use]
pub fn default_daemon_log() -> Option<PathBuf> {
    let dirs = ProjectDirs::from("", "", "datamancer")?;
    Some(dirs.data_dir().join("datamancerd.log"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn a_control_socket_is_bound_in_a_private_directory_beside_it() {
        let staging = control_socket_staging("/run/dm/control.sock".as_ref()).unwrap();
        assert_eq!(staging.dir, PathBuf::from("/run/dm/.control.sock.bind"));
        assert_eq!(
            staging.socket,
            PathBuf::from("/run/dm/.control.sock.bind/s")
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_control_socket_that_no_daemon_can_bind_has_no_staging() {
        let slashes = format!("/tmp/x{}", "/".repeat(200));
        for path in [
            "",
            "/",
            "/tmp/..",
            "/tmp/a\0b",
            slashes.as_str(),
            "/tmp/c.sock/",
            "/tmp/c.sock/.",
        ] {
            let err = control_socket_staging(path.as_ref()).expect_err(path);
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{path:?}");
        }
    }

    /// macOS makes no file of such a name.
    #[cfg(target_os = "macos")]
    #[test]
    fn a_control_socket_whose_name_is_not_utf8_has_no_staging() {
        use std::os::unix::ffi::OsStrExt as _;

        let path = std::ffi::OsStr::from_bytes(b"/tmp/a\xff.sock");
        let bound = std::os::unix::net::UnixListener::bind(path);
        assert_eq!(bound.unwrap_err().raw_os_error(), Some(92), "EILSEQ");
        let err = control_socket_staging(path.as_ref()).expect_err("no name");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
    }

    #[test]
    fn default_daemon_log_lives_in_the_data_dir() {
        let path = default_daemon_log().expect("home dir exists in test env");
        // Everywhere: the well-known file name.
        assert_eq!(
            path.file_name().and_then(|n| n.to_str()),
            Some("datamancerd.log")
        );
        // Unix data dirs end in `datamancer/`; Windows nests a `data/` subdir
        // (`…\datamancer\data\`), so pin the documented layout per-OS like the
        // control-socket test above.
        let s = path.to_string_lossy();
        #[cfg(target_os = "macos")]
        assert!(
            s.ends_with("Library/Application Support/datamancer/datamancerd.log"),
            "documented macOS path drifted: {s}"
        );
        #[cfg(target_os = "linux")]
        assert!(
            s.ends_with("datamancer/datamancerd.log"),
            "documented Linux path drifted: {s}"
        );
        #[cfg(windows)]
        assert!(
            s.replace('\\', "/")
                .ends_with("datamancer/data/datamancerd.log"),
            "documented Windows path drifted: {s}"
        );
    }

    #[test]
    fn default_control_socket_matches_documented_location() {
        let path = default_control_socket().expect("home/runtime dir exists in test env");
        let s = path.to_string_lossy();
        #[cfg(target_os = "macos")]
        assert!(
            s.ends_with("Library/Application Support/datamancer/control.sock"),
            "documented macOS path drifted: {s}"
        );
        #[cfg(target_os = "linux")]
        assert!(
            s.ends_with("datamancer/control.sock"),
            "documented Linux path drifted: {s}"
        );
        #[cfg(windows)]
        assert!(
            s.starts_with(r"\\.\pipe\datamancer\") && s.ends_with(r"\control"),
            "documented Windows pipe name drifted: {s}"
        );
    }
}
