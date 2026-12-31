//! Credential storage for datamancer providers (spec 2026-07-05, cycle 2).
//!
//! One store, two consumers: `datamancerd` wraps it with control-surface ops
//! (the broker), and embedders use it in-process (library parity, spec
//! decision 9). The backend is chosen at runtime — OS keychain where
//! available, a permissions-locked file elsewhere — and the choice is always
//! visible (`backend_name`, surfaced through `HealthView`).
//!
//! The API is deliberately **blocking** (OS keychain APIs are); async
//! callers wrap calls in `tokio::task::spawn_blocking`.
//!
//! Testing/ops override: setting [`CREDENTIALS_FILE_ENV`]
//! (`DATAMANCER_CREDENTIALS_FILE`) makes [`CredentialStore::open_default`]
//! use the file backend at that path unconditionally. Not a supported
//! configuration surface.
#![forbid(unsafe_code)]

mod file;
mod keychain;

use std::path::PathBuf;

pub use datamancer_provider::{ProviderCredentials, Secret};
pub use file::FileBackend;
pub use keychain::KeychainBackend;

/// A credential-store failure. Messages never carry secret material.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CredentialError {
    /// The store itself failed (keychain locked, service unavailable…).
    #[error("credential backend: {0}")]
    Backend(String),
    /// A stored payload did not read as credentials: how and where, and none
    /// of its text, which the parser's own message can quote. It is raised
    /// only when a stored payload is read. Writing credentials cannot fail to
    /// encode.
    #[error(
        "credential encoding: {kind} error{}",
        position.map_or_else(String::new, |p| format!(" at {p}"))
    )]
    Parse {
        /// The kind of failure.
        kind: ParseKind,
        /// Where it failed, when the failure has a place in the whole of what
        /// is stored. One entry of the file backend's file that does not read
        /// has none.
        position: Option<Position>,
    },
    /// I/O on storage a backend reads or writes itself, such as the file
    /// backend's file.
    #[error("credential file i/o: {0}")]
    Io(#[from] std::io::Error),
}

/// The [`CredentialError::Parse`] a failure to decode a payload in memory is,
/// keeping none of the parser's message, which can quote the payload.
#[allow(clippy::needless_pass_by_value, reason = "the shape `map_err` takes")]
fn parse_error(error: serde_json::Error) -> CredentialError {
    let kind = match error.classify() {
        // `Io` is a reader's failure, and every payload is decoded from memory.
        serde_json::error::Category::Syntax | serde_json::error::Category::Io => ParseKind::Syntax,
        serde_json::error::Category::Data => ParseKind::Data,
        serde_json::error::Category::Eof => ParseKind::Eof,
    };
    // `serde_json` numbers lines from 1 and says line 0 for "no place". It
    // says column 0 before the first byte of a line, which is column 1 here.
    let position = (error.line() != 0).then(|| Position {
        line: error.line(),
        column: error.column().max(1),
    });
    CredentialError::Parse { kind, position }
}

/// `creds` as compact JSON, for the keychain. It cannot fail:
/// [`ProviderCredentials`] serializes only strings and integers, raising no
/// error of its own, and the output is memory, so no write fails.
fn encode(creds: &ProviderCredentials) -> String {
    serde_json::to_string(creds).expect("credentials always encode as JSON")
}

/// `map` as indented JSON, for the file backend, each entry's text as it is.
/// It cannot fail: its keys are strings and its values are JSON already.
fn encode_pretty(
    map: &std::collections::BTreeMap<String, &serde_json::value::RawValue>,
) -> Vec<u8> {
    serde_json::to_vec_pretty(map).expect("credentials always encode as JSON")
}

/// What kind of failure stopped a stored payload's reading.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ParseKind {
    /// The payload is not JSON.
    Syntax,
    /// The payload is JSON, but not credentials.
    Data,
    /// The payload ended early.
    Eof,
}

impl std::fmt::Display for ParseKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Syntax => "syntax",
            Self::Data => "data",
            Self::Eof => "end-of-file",
        })
    }
}

/// A place in a stored payload's text.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Position {
    /// The 1-based line.
    pub line: usize,
    /// The 1-based column on that line, counted in bytes.
    pub column: usize,
}

impl std::fmt::Display for Position {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "line {} column {}", self.line, self.column)
    }
}

/// One credential storage mechanism. Keyed by provider id; values are the
/// serde form of [`ProviderCredentials`].
pub trait CredentialBackend: Send + Sync {
    /// Stable, human-readable backend name (`"keychain"`, `"secret-service"`,
    /// `"credential-manager"`, `"file"`) — surfaced in health so a surprising
    /// fallback is visible.
    fn name(&self) -> &'static str;
    /// The stored credentials for `provider`, `None` if absent.
    ///
    /// # Errors
    ///
    /// - [`CredentialError::Backend`]: the store itself failed.
    /// - [`CredentialError::Parse`]: what is stored does not read as
    ///   credentials.
    /// - [`CredentialError::Io`]: reading the storage failed with an I/O
    ///   error.
    fn get(&self, provider: &str) -> Result<Option<ProviderCredentials>, CredentialError>;
    /// Store (create or replace) credentials for `provider`.
    ///
    /// # Errors
    ///
    /// - [`CredentialError::Backend`]: the store itself failed.
    /// - [`CredentialError::Parse`]: what is already stored, where it is read
    ///   before it is written, is not a map of entries.
    /// - [`CredentialError::Io`]: reading or writing the storage failed with an
    ///   I/O error.
    fn set(&self, provider: &str, creds: &ProviderCredentials) -> Result<(), CredentialError>;
    /// Remove credentials for `provider`. Removing an absent entry is Ok.
    ///
    /// # Errors
    ///
    /// - [`CredentialError::Backend`]: the store itself failed.
    /// - [`CredentialError::Parse`]: what is already stored, where it is read
    ///   before it is written, is not a map of entries.
    /// - [`CredentialError::Io`]: reading or writing the storage failed with an
    ///   I/O error.
    fn clear(&self, provider: &str) -> Result<(), CredentialError>;
}

/// The store handle both the daemon and embedders hold.
pub struct CredentialStore {
    backend: Box<dyn CredentialBackend>,
}

impl CredentialStore {
    /// A store on an explicit backend (tests, embedders with opinions).
    #[must_use]
    pub fn with_backend(backend: Box<dyn CredentialBackend>) -> Self {
        Self { backend }
    }

    /// The active backend's name.
    #[must_use]
    pub fn backend_name(&self) -> &'static str {
        self.backend.name()
    }

    /// See [`CredentialBackend::get`].
    ///
    /// # Errors
    ///
    /// The backend's error, as it returns it: see
    /// [`CredentialBackend::get`].
    pub fn get(&self, provider: &str) -> Result<Option<ProviderCredentials>, CredentialError> {
        self.backend.get(provider)
    }

    /// See [`CredentialBackend::set`].
    ///
    /// # Errors
    ///
    /// The backend's error, as it returns it: see
    /// [`CredentialBackend::set`].
    pub fn set(&self, provider: &str, creds: &ProviderCredentials) -> Result<(), CredentialError> {
        self.backend.set(provider, creds)
    }

    /// See [`CredentialBackend::clear`].
    ///
    /// # Errors
    ///
    /// The backend's error, as it returns it: see
    /// [`CredentialBackend::clear`].
    pub fn clear(&self, provider: &str) -> Result<(), CredentialError> {
        self.backend.clear(provider)
    }
}

/// Env var honored by [`CredentialStore::open_default`]: when set (and
/// non-empty), the store is unconditionally a [`FileBackend`] at that path
/// (backend name stays `"file"`). A testing/ops escape hatch — e.g. pointing
/// a spawned daemon's broker at a tempdir instead of the developer's real
/// keychain — **not** a supported configuration surface.
pub const CREDENTIALS_FILE_ENV: &str = "DATAMANCER_CREDENTIALS_FILE";

impl CredentialStore {
    /// The platform-default store: OS keychain when it initializes, else the
    /// file backend at [`default_file_path`]. The choice is never silent —
    /// read it back via [`Self::backend_name`].
    ///
    /// Override: when [`CREDENTIALS_FILE_ENV`] (`DATAMANCER_CREDENTIALS_FILE`)
    /// is set and non-empty, the file backend at that path is used
    /// unconditionally (keychain skipped). Testing/ops escape hatch only.
    ///
    /// # Errors
    ///
    /// [`CredentialError::Backend`] when neither backend is possible (no
    /// keychain and no derivable home directory for the file path).
    pub fn open_default() -> Result<Self, CredentialError> {
        Self::open_default_with_lookup(|var| std::env::var_os(var))
    }

    /// [`Self::open_default`] with the env lookup injected — the selection
    /// logic is testable without mutating process environment (which is
    /// `unsafe` and this crate forbids unsafe code).
    fn open_default_with_lookup(
        lookup: impl Fn(&str) -> Option<std::ffi::OsString>,
    ) -> Result<Self, CredentialError> {
        if let Some(path) = lookup(CREDENTIALS_FILE_ENV).filter(|p| !p.is_empty()) {
            return Ok(Self::with_backend(Box::new(FileBackend::new(
                PathBuf::from(path),
            ))));
        }
        if let Ok(backend) = KeychainBackend::new() {
            return Ok(Self::with_backend(Box::new(backend)));
        }
        let path = default_file_path().ok_or_else(|| {
            CredentialError::Backend(
                "no keychain and no home directory for the file fallback".to_string(),
            )
        })?;
        Ok(Self::with_backend(Box::new(FileBackend::new(path))))
    }
}

/// Default file-backend location: `<data dir>/credentials.json` (macOS
/// `~/Library/Application Support/datamancer`, Linux `~/.local/share/datamancer`).
#[must_use]
pub fn default_file_path() -> Option<PathBuf> {
    let dirs = directories::ProjectDirs::from("", "", "datamancer")?;
    Some(dirs.data_dir().join("credentials.json"))
}

/// The behavior every backend must satisfy. `pub` so each backend's test
/// module (including the ignored keychain tests) runs the same suite.
///
/// # Panics
///
/// Panics on any contract violation (it is a test helper).
pub fn contract_tests(backend: &dyn CredentialBackend) {
    let provider = "contract-test-provider";
    // Fresh state: absent reads as None; clearing absent is Ok.
    backend.clear(provider).expect("clear absent is ok");
    assert!(backend.get(provider).expect("get").is_none());
    // Set then get round-trips.
    let creds = ProviderCredentials::ApiKeyPair {
        key_id: "AKID".to_string(),
        secret: Secret::new("s3cret".to_string()),
    };
    backend.set(provider, &creds).expect("set");
    assert_eq!(backend.get(provider).expect("get"), Some(creds));
    // Replace overwrites.
    let rotated = ProviderCredentials::ApiKeyPair {
        key_id: "AKID2".to_string(),
        secret: Secret::new("n3w".to_string()),
    };
    backend.set(provider, &rotated).expect("replace");
    assert_eq!(backend.get(provider).expect("get"), Some(rotated));
    // Distinct providers are independent.
    let other = ProviderCredentials::Gateway {
        host: "127.0.0.1".to_string(),
        port: 4001,
        client_id: 1,
    };
    backend
        .set("contract-test-other", &other)
        .expect("set other");
    assert_eq!(
        backend.get("contract-test-other").expect("get other"),
        Some(other)
    );
    // Clear removes only the named provider.
    backend.clear(provider).expect("clear");
    assert!(backend.get(provider).expect("get after clear").is_none());
    assert!(
        backend
            .get("contract-test-other")
            .expect("other survives")
            .is_some()
    );
    backend.clear("contract-test-other").expect("cleanup");
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The write side's encoding has no error to report: each credential
    /// shape, with awkward text and the widest numbers, encodes both ways
    /// and reads back as itself.
    #[test]
    fn every_credential_shape_encodes_and_reads_back() {
        let shapes = [
            ProviderCredentials::ApiKeyPair {
                key_id: String::new(),
                secret: Secret::new("\"quoted\" \\ \u{0} \u{1F512} \n".to_string()),
            },
            ProviderCredentials::Gateway {
                host: "\u{FEFF}host\t".to_string(),
                port: u16::MAX,
                client_id: u32::MAX,
            },
        ];
        for creds in shapes {
            let compact: ProviderCredentials =
                serde_json::from_str(&encode(&creds)).expect("compact reads back");
            assert_eq!(compact, creds);
            let entry = encode(&creds);
            let raw = serde_json::from_str(&entry).expect("an entry is JSON");
            let map = std::collections::BTreeMap::from([("p\"".to_string(), raw)]);
            let pretty: std::collections::BTreeMap<String, ProviderCredentials> =
                serde_json::from_slice(&encode_pretty(&map)).expect("pretty reads back");
            assert_eq!(pretty, [("p\"".to_string(), creds)].into());
        }
    }

    #[test]
    fn a_store_file_written_today_reads_through_the_one_type() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        std::fs::write(
            &path,
            r#"{"alpaca":{"type":"api_key_pair","key_id":"AKID","secret":"s3cret"},"ibkr":{"type":"gateway","host":"127.0.0.1","port":4001,"client_id":7}}"#,
        )
        .unwrap();
        let backend = FileBackend::new(path);
        assert_eq!(
            backend.get("alpaca").unwrap(),
            Some(ProviderCredentials::ApiKeyPair {
                key_id: "AKID".to_string(),
                secret: Secret::new("s3cret".to_string()),
            })
        );
        assert_eq!(
            backend.get("ibkr").unwrap(),
            Some(ProviderCredentials::Gateway {
                host: "127.0.0.1".to_string(),
                port: 4001,
                client_id: 7,
            })
        );
    }

    #[test]
    fn file_backend_satisfies_the_contract() {
        let dir = tempfile::tempdir().unwrap();
        let backend = FileBackend::new(dir.path().join("credentials.json"));
        contract_tests(&backend);
    }

    #[cfg(unix)]
    #[test]
    fn file_backend_creates_the_file_owner_only() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let backend = FileBackend::new(path.clone());
        backend
            .set(
                "p",
                &ProviderCredentials::ApiKeyPair {
                    key_id: "k".to_string(),
                    secret: Secret::new("s".to_string()),
                },
            )
            .unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "credentials file must be owner-only");
    }

    #[cfg(unix)]
    #[test]
    fn file_backend_reclaims_a_loose_preexisting_tmp_file() {
        // OpenOptions::mode applies only at creation: a stale tmp sibling
        // with loose permissions would otherwise ride the rename into the
        // real credentials file.
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("credentials.json");
        let tmp = path.with_extension("json.tmp");
        std::fs::write(&tmp, b"{}").unwrap();
        std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o644)).unwrap();
        let backend = FileBackend::new(path.clone());
        backend
            .set(
                "p",
                &ProviderCredentials::ApiKeyPair {
                    key_id: "k".to_string(),
                    secret: Secret::new("s".to_string()),
                },
            )
            .unwrap();
        let mode = std::fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(
            mode & 0o777,
            0o600,
            "a pre-existing loose tmp must not leak its mode into the credentials file"
        );
    }

    #[test]
    fn store_reports_backend_name() {
        let dir = tempfile::tempdir().unwrap();
        let store =
            CredentialStore::with_backend(Box::new(FileBackend::new(dir.path().join("c.json"))));
        assert_eq!(store.backend_name(), "file");
    }

    #[test]
    fn open_default_env_override_selects_the_file_backend_and_round_trips() {
        // The DATAMANCER_CREDENTIALS_FILE escape hatch. Injected lookup
        // instead of `std::env::set_var` (unsafe in edition 2024, and this
        // crate forbids unsafe code); the spawned-daemon e2e in datamancerd
        // exercises the real env-var read end-to-end.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("override.json");
        let lookup =
            |var: &str| (var == CREDENTIALS_FILE_ENV).then(|| path.clone().into_os_string());
        let store = CredentialStore::open_default_with_lookup(lookup).expect("override store");
        assert_eq!(store.backend_name(), "file");
        let creds = ProviderCredentials::ApiKeyPair {
            key_id: "k".to_string(),
            secret: Secret::new("s".to_string()),
        };
        store.set("p", &creds).unwrap();
        assert_eq!(store.get("p").unwrap(), Some(creds));
        assert!(path.exists(), "override path must hold the file backend");
        // An empty value does not divert to a file at "".
        let empty = CredentialStore::open_default_with_lookup(|_| Some(std::ffi::OsString::new()));
        if let Ok(s) = empty {
            assert!(
                ["keychain", "secret-service", "credential-manager", "file"]
                    .contains(&s.backend_name())
            );
        }
    }

    /// A path that is not UTF-8 is still the override: the file backend,
    /// never a fall through to the keychain.
    #[cfg(unix)]
    #[test]
    fn open_default_env_override_takes_a_non_utf8_path() {
        use std::os::unix::ffi::OsStringExt;
        let dir = tempfile::tempdir().unwrap();
        let mut path = dir.path().to_path_buf().into_os_string().into_vec();
        path.extend_from_slice(b"/creds-\xff.json");
        let path = std::ffi::OsString::from_vec(path);
        let store = CredentialStore::open_default_with_lookup(|var| {
            (var == CREDENTIALS_FILE_ENV).then(|| path.clone())
        })
        .expect("override store");
        assert_eq!(store.backend_name(), "file");
    }

    #[test]
    fn open_default_always_selects_some_backend() {
        // On any host with a home dir this must succeed — keychain if the
        // platform store is up, else the file fallback. Never silently: the
        // name says which.
        let store = CredentialStore::open_default().expect("some backend");
        assert!(
            ["keychain", "secret-service", "credential-manager", "file"]
                .contains(&store.backend_name())
        );
    }
}
