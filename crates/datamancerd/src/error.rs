//! Daemon-level error type.
//!
//! `datamancerd` wraps the `datamancer` library; this error covers the binary's
//! own concerns (config loading/validation, control-socket I/O, transport
//! setup) and carries through library [`datamancer::Error`] values where they
//! surface. Control-surface replies map library errors to *stable JSON error
//! codes* separately (see [`crate::control`]).

use std::path::PathBuf;

/// Errors raised by the daemon outside the per-request control path.
#[derive(Debug, thiserror::Error)]
pub enum DaemonError {
    /// A config file could not be read.
    #[error("failed to read config file {path}: {source}")]
    ConfigRead {
        path: PathBuf,
        source: std::io::Error,
    },

    /// A config file could not be parsed. It holds only what kind of fault
    /// and where, never the file's text or toml's message: either can quote
    /// a secret, such as `[ws].auth_token` on the line that failed or a
    /// mistyped value.
    #[error(
        "failed to parse config: the file {fault}{}",
        position.map_or_else(String::new, |p| format!(" at {p}"))
    )]
    ConfigParse {
        /// Whether the file is TOML at all.
        fault: ParseFault,
        /// Where toml failed, when it names a place.
        position: Option<Position>,
    },

    /// A config file parsed but failed validation.
    #[error("invalid config: {0}")]
    ConfigInvalid(String),

    /// A config value could not be serialized to TOML.
    #[error("failed to serialize config: {0}")]
    ConfigSerialize(#[from] toml::ser::Error),

    /// A library operation failed while building or running the daemon.
    #[error(transparent)]
    Library(#[from] datamancer::Error),

    /// An iceoryx2 transport-plane setup error (node/service/publisher).
    /// Unix/macOS only — Windows has no iceoryx2 node to fail (WS-loopback data
    /// plane), so nothing constructs this variant there.
    #[cfg(not(windows))]
    #[error("transport: {0}")]
    Transport(String),

    /// The credential store could not be opened at bootstrap.
    #[error("credential store: {0}")]
    CredentialStore(#[from] datamancer_credentials::CredentialError),

    /// The task writing the config panicked or was cancelled, so whether the
    /// file was written is not known. A write that fails reports its own
    /// error instead, and wrote nothing.
    #[error(
        "the config write ended without a result ({0}): it may or may not have been made; \
         read the config again"
    )]
    ConfigWriteLost(tokio::task::JoinError),

    /// An I/O error on the control socket or elsewhere.
    #[error(transparent)]
    Io(#[from] std::io::Error),

    /// Another `datamancerd` already holds the global single-instance lock.
    #[error(
        "another datamancerd is already running{}; single-instance lock held at {path}",
        pid.map_or_else(String::new, |p| format!(" (pid {p})"))
    )]
    AlreadyRunning { pid: Option<u32>, path: PathBuf },
}

impl DaemonError {
    /// This error's text as a client (the web API or the control socket) may
    /// see it: no variant's text names a secret (`ConfigParse` holds none of
    /// the file; `ConfigInvalid` may name the client's own non-secret values).
    pub(crate) fn client_message(&self) -> String {
        match self {
            Self::ConfigParse { .. }
            | Self::ConfigRead { .. }
            | Self::ConfigInvalid(_)
            | Self::ConfigSerialize(_)
            | Self::Library(_)
            | Self::CredentialStore(_)
            | Self::ConfigWriteLost(_)
            | Self::Io(_)
            | Self::AlreadyRunning { .. } => self.to_string(),
            #[cfg(not(windows))]
            Self::Transport(_) => self.to_string(),
        }
    }
}

/// What is wrong with a config file that did not parse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParseFault {
    /// The file is not TOML.
    Syntax,
    /// The file is TOML, but not a config the daemon takes: a key it does
    /// not know, a key it needs that is missing, or a value of the wrong
    /// type or spelling.
    Schema,
}

impl std::fmt::Display for ParseFault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Syntax => "is not valid TOML",
            Self::Schema => {
                "is TOML but not a daemon config (an unknown key, a missing key, \
                 or a value the daemon does not take)"
            }
        })
    }
}

/// A place in a config file, as toml's own messages give it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    /// The 1-based line.
    pub line: usize,
    /// The 1-based column on that line, as toml counts it (in characters,
    /// or in bytes when the failure falls inside one).
    pub column: usize,
}

impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "line {}, column {}", self.line, self.column)
    }
}

/// Daemon result alias.
pub type Result<T> = std::result::Result<T, DaemonError>;
