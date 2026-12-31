//! The fallback backend: one JSON file, owner-only permissions, atomic
//! writes (tmp + rename, the same pattern as datamancerd's config writes).
//! For headless hosts with no keychain — and for CI, where it carries the
//! backend contract tests.

use std::collections::BTreeMap;
use std::io::Write as _;
use std::path::PathBuf;
use std::sync::Mutex;

use datamancer_provider::ProviderCredentials;
use serde_json::value::RawValue;
use zeroize::Zeroizing;

use crate::{CredentialBackend, CredentialError, encode, parse_error};

/// The file's entries, each as its own text: an entry is read only when it
/// is asked for, and written back as it was, so one this version cannot read
/// (a shape a newer one stored) keeps no other from being read or changed.
type Entries<'a> = BTreeMap<String, &'a RawValue>;

/// The entries of a file that holds `bytes`.
fn entries(bytes: &[u8]) -> Result<Entries<'_>, CredentialError> {
    serde_json::from_slice(bytes).map_err(parse_error)
}

/// See module docs. The mutex serializes read-modify-write cycles within
/// this process; cross-process writers are out of scope (the daemon is the
/// only writer in the brokered deployment).
pub struct FileBackend {
    path: PathBuf,
    lock: Mutex<()>,
}

impl FileBackend {
    #[must_use]
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            lock: Mutex::new(()),
        }
    }

    /// What the file holds, or `{}` when there is none. It holds secrets in
    /// clear, so what is read of it is cleared.
    fn load(&self) -> Result<Zeroizing<Vec<u8>>, CredentialError> {
        match std::fs::read(&self.path).map(Zeroizing::new) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                Ok(Zeroizing::new(b"{}".to_vec()))
            }
            read => Ok(read?),
        }
    }

    fn save(&self, map: &Entries<'_>) -> Result<(), CredentialError> {
        if let Some(parent) = self.path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let tmp = self.path.with_extension("json.tmp");
        {
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                opts.mode(0o600);
            }
            let mut f = opts.open(&tmp)?;
            // `mode(0o600)` above applies only when the tmp file is newly
            // created; a pre-existing looser-permissioned tmp survives
            // `truncate(true)` and its mode would ride the rename into the
            // real credentials file. Re-establish owner-only unconditionally.
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt as _;
                f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            }
            f.write_all(&crate::encode_pretty(map))?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path)?;
        Ok(())
    }
}

impl CredentialBackend for FileBackend {
    fn name(&self) -> &'static str {
        "file"
    }

    fn get(&self, provider: &str) -> Result<Option<ProviderCredentials>, CredentialError> {
        let _guard = self.lock.lock().expect("file backend lock poisoned");
        let bytes = self.load()?;
        let Some(entry) = entries(&bytes)?.remove(provider) else {
            return Ok(None);
        };
        // The parser counts from the entry's start, which is no place in the
        // file, so the error says none.
        serde_json::from_str(entry.get())
            .map(Some)
            .map_err(|e| match parse_error(e) {
                CredentialError::Parse { kind, .. } => CredentialError::Parse {
                    kind,
                    position: None,
                },
                other => other,
            })
    }

    fn set(&self, provider: &str, creds: &ProviderCredentials) -> Result<(), CredentialError> {
        let _guard = self.lock.lock().expect("file backend lock poisoned");
        let (bytes, encoded) = (self.load()?, Zeroizing::new(encode(creds)));
        let mut map = entries(&bytes)?;
        map.insert(
            provider.to_string(),
            serde_json::from_str(&encoded).map_err(parse_error)?,
        );
        self.save(&map)
    }

    fn clear(&self, provider: &str) -> Result<(), CredentialError> {
        let _guard = self.lock.lock().expect("file backend lock poisoned");
        let bytes = self.load()?;
        let mut map = entries(&bytes)?;
        if map.remove(provider).is_some() {
            self.save(&map)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::fmt::Write as _;

    use datamancer_provider::Secret;

    use super::*;
    use crate::ParseKind;

    /// The error of reading a credentials file that holds `content`.
    fn read_error(content: &str) -> CredentialError {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.json");
        std::fs::write(&path, content).unwrap();
        FileBackend::new(path).get("alpaca").unwrap_err()
    }

    #[test]
    fn a_single_key_is_stored_beside_a_pair() {
        let dir = tempfile::tempdir().unwrap();
        let backend = FileBackend::new(dir.path().join("c.json"));
        let pair = ProviderCredentials::ApiKeyPair {
            key_id: "AKID".to_owned(),
            secret: Secret::new("s3cret".to_owned()),
        };
        let single = ProviderCredentials::ApiKey {
            key: Secret::new("db-s3cret".to_owned()),
        };
        backend.set("alpaca", &pair).unwrap();
        backend.set("databento", &single).unwrap();
        assert_eq!(backend.get("alpaca").unwrap(), Some(pair));
        assert_eq!(backend.get("databento").unwrap(), Some(single));
    }

    /// An entry of a shape this version does not know, as a newer one may
    /// store, fails only its own reading, quoting nothing: the others are
    /// read, set and cleared around it, it is written back as it was, and it
    /// can be replaced or cleared itself.
    #[test]
    fn an_entry_of_an_unknown_shape_locks_out_no_other() {
        const UNKNOWN: &str = r#"{"type":"from_the_future","token":"sekrit-value","n":1.50}"#;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("c.json");
        std::fs::write(
            &path,
            format!(
                r#"{{"new":{UNKNOWN},"alpaca":{{"type":"api_key_pair","key_id":"AKID","secret":"s3cret"}}}}"#
            ),
        )
        .unwrap();
        let backend = FileBackend::new(path.clone());
        let kept = || std::fs::read_to_string(&path).unwrap().contains(UNKNOWN);
        let single = ProviderCredentials::ApiKey {
            key: Secret::new("db-s3cret".to_owned()),
        };

        let error = backend.get("new").unwrap_err();
        assert!(
            matches!(
                error,
                CredentialError::Parse {
                    kind: ParseKind::Data,
                    position: None
                }
            ),
            "{error:?}"
        );
        assert!(!format!("{error} {error:?}").contains("sekrit-value"));
        assert!(backend.get("alpaca").unwrap().is_some());

        backend.set("databento", &single).unwrap();
        assert!(kept(), "a set keeps the entry");
        backend.clear("alpaca").unwrap();
        assert!(kept(), "a clear of another keeps the entry");
        assert_eq!(backend.get("alpaca").unwrap(), None);
        assert_eq!(backend.get("databento").unwrap(), Some(single.clone()));

        backend.set("new", &single).unwrap();
        assert_eq!(backend.get("new").unwrap(), Some(single));
        std::fs::write(&path, format!(r#"{{"new":{UNKNOWN}}}"#)).unwrap();
        backend.clear("new").unwrap();
        assert_eq!(backend.get("new").unwrap(), None);
        assert!(!kept(), "a clear removes the entry");
    }

    /// A file that is not a map of credentials may hold anything, a key
    /// among it: none of the error's texts quotes it.
    #[test]
    fn a_parse_error_never_quotes_the_file() {
        for content in [r#""sekrit-value""#, r#"["sekrit-value"]"#] {
            let error = read_error(content);
            let mut told = format!("{error}\n{error:?}\n");
            let mut source = std::error::Error::source(&error);
            while let Some(cause) = source {
                writeln!(told, "{cause}\n{cause:?}").unwrap();
                source = cause.source();
            }
            assert!(!told.contains("sekrit-value"), "{content}: {told}");
            assert!(told.contains("data error at line 1"), "{content}: {told}");
            let CredentialError::Parse { kind, position } = error else {
                panic!("{content}: expected a parse failure, got {told}");
            };
            assert_eq!(kind, ParseKind::Data, "{content}");
            assert_eq!(position.map(|p| p.line), Some(1), "{content}");
        }
    }

    /// `Position::column` is 1-based, for a payload that ends at the start of
    /// a line too: an empty file, or one cut off after a newline.
    #[test]
    fn an_empty_file_reports_a_one_based_column() {
        for content in ["", "{\n"] {
            let error = read_error(content);
            let CredentialError::Parse { kind, position } = &error else {
                panic!("{content:?}: expected a parse failure, got {error:?}");
            };
            assert_eq!(*kind, ParseKind::Eof, "{content:?}");
            if let Some(position) = position {
                assert!(
                    position.column >= 1,
                    "{content:?}: column is documented 1-based: {error}"
                );
            }
        }
    }

    /// `serde_json` names no place for a failure outside a text: the error
    /// holds no position and its message claims none.
    #[test]
    fn a_failure_with_no_place_has_no_position() {
        let cause = serde_json::from_value::<u8>(serde_json::Value::Null).unwrap_err();
        let error = parse_error(cause);
        assert_eq!(error.to_string(), "credential encoding: data error");
        assert!(matches!(
            error,
            CredentialError::Parse {
                kind: ParseKind::Data,
                position: None
            }
        ));
    }
}
