//! Injectable credential sources for the Alpaca providers (spec 2026-07-05,
//! cycle 2). This is the hot-apply seam: the daemon (or an embedder) hands a
//! provider a `Watch` source and rotates credentials by sending on the
//! channel — the provider reconnects with the new value. `Env` preserves the
//! legacy env-var path (`ALPACA_{PAPER,LIVE}_API_*`), which is deprecated
//! for daemon use but remains the embedder default.

use datamancer_core::CredentialStanding;
use datamancer_provider::{ProviderCredentials, Secret};
use oxidized_alpaca::{AccountType, ApiKey};

use super::runtime::{WatchRead, Watched, read_watch};

/// The `ALPACA_*` environment pair the legacy [`CredentialsSource::Env`]
/// path reads for an account type — the same names `oxidized_alpaca`'s own
/// env-var constructors use, so `Env` keeps its documented contract.
pub(crate) fn env_var_names(account_type: AccountType) -> (&'static str, &'static str) {
    match account_type {
        AccountType::Paper => ("ALPACA_PAPER_API_KEY_ID", "ALPACA_PAPER_API_SECRET_KEY"),
        AccountType::Live => ("ALPACA_LIVE_API_KEY_ID", "ALPACA_LIVE_API_SECRET_KEY"),
    }
}

/// An Alpaca key-id/secret pair. Two pairs are equal when their ids and
/// secrets are; the secret is a [`Secret`], so `==` compares it in constant
/// time and `Debug` never shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AlpacaCredentials {
    /// The Alpaca API key id (`APCA-API-KEY-ID`).
    pub key_id: String,
    /// The Alpaca API secret key (`APCA-API-SECRET-KEY`).
    pub secret: Secret,
}

impl AlpacaCredentials {
    /// The Alpaca key `credentials` hold, or `None` for a shape Alpaca
    /// cannot use (anything but a [`ProviderCredentials::ApiKeyPair`]).
    ///
    /// # Arguments
    ///
    /// - `credentials`: the credentials to map.
    #[must_use]
    pub fn from_credentials(credentials: &ProviderCredentials) -> Option<Self> {
        match credentials {
            ProviderCredentials::ApiKeyPair { key_id, secret } => Some(Self {
                key_id: key_id.clone(),
                secret: secret.clone(),
            }),
            // `ProviderCredentials` is `#[non_exhaustive]`; no other shape
            // maps onto the Alpaca pair.
            _ => None,
        }
    }

    pub(crate) fn to_api_key(&self) -> ApiKey {
        ApiKey::new(self.key_id.clone(), self.secret.expose().to_owned())
    }

    /// Read the pair from the environment for `account_type` (see
    /// [`env_var_names`]). The streaming path needs the credentials in hand
    /// rather than `oxidized_alpaca`'s env-var constructor, because that
    /// constructor couples the key pair *and* the stream host to one
    /// account type (see `alpaca::STREAM_ACCOUNT_TYPE`). A missing variable
    /// surfaces as the same [`oxidized_alpaca::Error`] the upstream
    /// constructor raises, so callers classify it identically.
    ///
    /// # Errors
    ///
    /// [`oxidized_alpaca::Error::MissingEnvironmentVariable`] naming the first
    /// variable that is unset.
    pub(crate) fn from_env(
        account_type: AccountType,
    ) -> std::result::Result<Self, oxidized_alpaca::Error> {
        let (key_var, secret_var) = env_var_names(account_type);
        let read = |variable: &'static str| {
            std::env::var(variable).map_err(|source| {
                oxidized_alpaca::Error::MissingEnvironmentVariable {
                    variable_name: variable.to_string(),
                    source,
                }
            })
        };
        Ok(Self {
            key_id: read(key_var)?,
            secret: Secret::new(read(secret_var)?),
        })
    }
}

/// Where a provider gets its credentials, resolved fresh at every
/// (re)connect.
#[derive(Clone, Debug, Default)]
pub enum CredentialsSource {
    /// Legacy: `oxidized_alpaca` loads from the `ALPACA_*` env vars selected
    /// by `account_type`. The embedder default; deprecated in `datamancerd`
    /// (the daemon warns and prefers the credential store).
    #[default]
    Env,
    /// Fixed explicit credentials.
    Static(AlpacaCredentials),
    /// Live-updatable source (the daemon's broker path). A key of `None`
    /// means no credentials provisioned yet: REST calls fail unavailable and
    /// the streaming task waits for `Some` instead of hammering bad auth.
    Watch {
        /// The key, as it rotates.
        keys: tokio::sync::watch::Receiver<Option<AlpacaCredentials>>,
        /// Where the provider's stream records each key it refuses, for the
        /// source's owner to read.
        refusals: Refusals,
    },
}

/// When a provider's stream last refused each key since the key was last
/// given or connected, newest first, for up to [`KEPT`](Self::KEPT) keys,
/// shared between the provider, which records them, and the owner of the
/// watched source the keys came from, which reads them. The source giving a
/// key, the same one again included, or a connect with it supersedes its
/// refusal, which the record then drops. A refusal of one key, or giving or
/// connecting with it, never erases another's; past the bound, the
/// oldest key's goes. Cloning shares the record.
#[derive(Clone, Debug, Default)]
pub struct Refusals(std::sync::Arc<std::sync::Mutex<Vec<Refusal>>>);

impl Refusals {
    /// How many keys' refusals a record keeps.
    pub const KEPT: usize = 16;

    /// An empty record.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// When the key of identity `key` was last refused; `None` when the
    /// record holds no refusal of it, or the source has given it or the
    /// stream connected with it since. The record keeps only a refused
    /// key's identity, never its secret.
    #[must_use]
    pub fn refused_at(&self, key: &KeyIdentity) -> Option<datamancer_core::Timestamp> {
        self.book()
            .iter()
            .find(|refusal| refusal.identity == *key)
            .map(|refusal| refusal.at)
    }

    /// Record that the key of identity `identity` was refused at `at`,
    /// replacing that key's earlier refusal; past [`KEPT`](Self::KEPT) keys,
    /// the oldest key's goes. Only a provider's stream writes here; its
    /// owner only reads.
    pub(crate) fn record(&self, identity: KeyIdentity, at: datamancer_core::Timestamp) {
        let mut book = self.book();
        let mut kept: Vec<Refusal> = book
            .iter()
            .filter(|refusal| refusal.identity != identity)
            .take(Self::KEPT - 1)
            .cloned()
            .collect();
        kept.insert(0, Refusal { identity, at });
        *book = kept;
    }

    /// Drop the refusal of the key of identity `identity`, if the record
    /// holds one: the source gave it again or the stream connected with
    /// it, so it no longer stands refused. Only a provider's stream writes
    /// here.
    pub(crate) fn forget(&self, identity: &KeyIdentity) {
        self.book().retain(|refusal| refusal.identity != *identity);
    }

    /// [`record`](Self::record) for a test of the record's owner, which has
    /// no stream to refuse a key. Behind the off-by-default `test-support`
    /// feature, which only test builds turn on.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn record_for_tests(&self, identity: KeyIdentity, at: datamancer_core::Timestamp) {
        self.record(identity, at);
    }

    /// The record. A write replaces it whole, so a panic while it was held
    /// left nothing half-written and a poisoned lock is read through.
    fn book(&self) -> std::sync::MutexGuard<'_, Vec<Refusal>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// Whether a provider's stream holds its key rejected, shared between the
/// stream, which sets it, and the provider, which reports it (see
/// [`Provider::credential_standing`](datamancer_core::Provider::credential_standing)).
/// [`Untracked`](CredentialStanding::Untracked) until the stream reads a
/// watched source, and for good from any other. Cloning shares it.
#[derive(Clone, Debug, Default)]
pub(crate) struct KeyStanding(std::sync::Arc<std::sync::Mutex<CredentialStanding>>);

impl KeyStanding {
    /// The stream's standing.
    pub(crate) fn get(&self) -> CredentialStanding {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Record the stream's standing.
    pub(crate) fn set(&self, standing: CredentialStanding) {
        *self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = standing;
    }
}

/// A key a provider's stream refused, by its identity, and when (wall
/// clock).
#[derive(Clone, Debug)]
struct Refusal {
    identity: KeyIdentity,
    at: datamancer_core::Timestamp,
}

/// Which key a key is, without its secret: a SHA-256 digest of its id and
/// secret, compared in constant time. Two keys have the same identity
/// exactly when their ids and secrets are the same, so a record of keys
/// (a refusal, a check) keeps identities and never a copy of a secret.
/// Shows nothing in `Debug`.
#[derive(Clone, Copy)]
pub struct KeyIdentity([u8; 32]);

impl KeyIdentity {
    /// The identity of `key`.
    #[must_use]
    pub fn of(key: &AlpacaCredentials) -> Self {
        use sha2::Digest as _;
        let mut digest = sha2::Sha256::new();
        // The id's length first, so no other split of the same bytes
        // between id and secret has this identity.
        digest.update((key.key_id.len() as u64).to_le_bytes());
        digest.update(key.key_id.as_bytes());
        digest.update(key.secret.expose().as_bytes());
        Self(digest.finalize().into())
    }
}

impl PartialEq for KeyIdentity {
    fn eq(&self, other: &Self) -> bool {
        use subtle::ConstantTimeEq as _;
        bool::from(self.0.ct_eq(&other.0))
    }
}

impl Eq for KeyIdentity {}

impl std::fmt::Debug for KeyIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("KeyIdentity(..)")
    }
}

/// The credentials a streaming connect is made with. A source with none yet
/// never reaches a connect: the hub parks on the empty read.
pub(crate) enum PresentCredentials {
    /// Read the environment pair for the configured account type.
    Env,
    /// Use these.
    Creds(AlpacaCredentials),
}

/// One resolution of a [`CredentialsSource`].
#[derive(Debug, Clone)]
pub(crate) enum Resolved {
    /// Read the `ALPACA_*` pair for the account type (REST clients through
    /// `oxidized_alpaca`'s env constructors, the stream through
    /// [`AlpacaCredentials::from_env`]).
    Env,
    /// Use `new_with_credentials` with these.
    Creds(AlpacaCredentials),
    /// A `Watch` source with no value yet.
    Missing,
}

impl CredentialsSource {
    /// A [`Watch`](Self::Watch) source over `keys` whose refusals no one
    /// reads.
    #[must_use]
    pub fn watch(keys: tokio::sync::watch::Receiver<Option<AlpacaCredentials>>) -> Self {
        Self::Watch {
            keys,
            refusals: Refusals::new(),
        }
    }

    /// Where a watched source's owner reads the keys the stream refused;
    /// `None` for another source, which no one rotates.
    pub(crate) fn refusals(&self) -> Option<&Refusals> {
        match self {
            Self::Watch { refusals, .. } => Some(refusals),
            Self::Env | Self::Static(_) => None,
        }
    }

    pub(crate) fn current(&self) -> Resolved {
        match self {
            Self::Env => Resolved::Env,
            Self::Static(c) => Resolved::Creds(c.clone()),
            Self::Watch { keys: rx, .. } => match rx.borrow().as_ref() {
                Some(c) => Resolved::Creds(c.clone()),
                None => Resolved::Missing,
            },
        }
    }

    /// Read the source for one connect (see [`WatchRead`]): the credentials
    /// to connect with, or `Empty` while a `Watch` source has none. A `Watch`
    /// source is read as [`read_watch`] says; an `Env` source names the pair
    /// the connect reads from the environment.
    pub(crate) fn read(&self) -> WatchRead<PresentCredentials, AlpacaCredentials> {
        match self {
            Self::Env => WatchRead::Value {
                value: PresentCredentials::Env,
                rx: Watched(None),
            },
            Self::Static(c) => WatchRead::Value {
                value: PresentCredentials::Creds(c.clone()),
                rx: Watched(None),
            },
            Self::Watch { keys: rx, .. } => match read_watch(rx) {
                WatchRead::Value { value, rx } => WatchRead::Value {
                    value: PresentCredentials::Creds(value),
                    rx,
                },
                WatchRead::Empty(rx) => WatchRead::Empty(rx),
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AlpacaCredentials, CredentialsSource, KeyIdentity, PresentCredentials, ProviderCredentials,
        Resolved, Secret, WatchRead, Watched,
    };

    #[test]
    fn a_key_pair_maps_to_the_alpaca_key_and_a_gateway_to_none() {
        let pair = ProviderCredentials::ApiKeyPair {
            key_id: "AKID".to_owned(),
            secret: Secret::new("s3cret".to_owned()),
        };
        let key = AlpacaCredentials::from_credentials(&pair).expect("a key pair maps");
        assert_eq!(key.key_id, "AKID");
        assert_eq!(key.secret.expose(), "s3cret");
        let gateway = ProviderCredentials::Gateway {
            host: "127.0.0.1".to_owned(),
            port: 4001,
            client_id: 7,
        };
        assert!(AlpacaCredentials::from_credentials(&gateway).is_none());
        let shown = format!("{key:?}");
        assert!(
            shown.contains("AKID") && !shown.contains("s3cret"),
            "{shown}"
        );
    }

    #[test]
    fn a_keys_identity_tells_keys_apart_and_shows_nothing() {
        let key = |id: &str, secret: &str| {
            KeyIdentity::of(&AlpacaCredentials {
                key_id: id.into(),
                secret: Secret::new(secret.to_owned()),
            })
        };
        assert_eq!(key("AK1", "s1"), key("AK1", "s1"));
        assert_ne!(key("AK1", "s1"), key("AK1", "s2"));
        assert_ne!(key("AK1", "s1"), key("AK2", "s1"));
        // The same bytes split another way between id and secret.
        assert_ne!(key("AK1", "s1"), key("AK1s", "1"));
        assert_eq!(format!("{:?}", key("AK1", "s3cr3t")), "KeyIdentity(..)");
    }

    #[test]
    fn a_refusal_is_answered_for_the_identity_of_the_key_refused() {
        let refusals = super::Refusals::new();
        let refused = AlpacaCredentials {
            key_id: "AK1".into(),
            secret: Secret::new("s1".to_owned()),
        };
        refusals.record(KeyIdentity::of(&refused), datamancer_core::Timestamp(7));
        assert_eq!(
            refusals.refused_at(&KeyIdentity::of(&refused)),
            Some(datamancer_core::Timestamp(7))
        );
        let other = AlpacaCredentials {
            key_id: "AK1".into(),
            secret: Secret::new("s2".to_owned()),
        };
        assert_eq!(refusals.refused_at(&KeyIdentity::of(&other)), None);
    }

    #[test]
    fn the_record_keeps_each_keys_refusal_up_to_its_bound() {
        let refusals = super::Refusals::new();
        let key = |n: usize| AlpacaCredentials {
            key_id: format!("AK{n}"),
            secret: Secret::new("s".to_owned()),
        };
        for n in 0..=super::Refusals::KEPT {
            let at = i64::try_from(n).expect("small");
            refusals.record(KeyIdentity::of(&key(n)), datamancer_core::Timestamp(at));
        }
        assert_eq!(
            refusals.refused_at(&KeyIdentity::of(&key(0))),
            None,
            "the oldest goes"
        );
        assert_eq!(
            refusals.refused_at(&KeyIdentity::of(&key(1))),
            Some(datamancer_core::Timestamp(1))
        );
        refusals.record(KeyIdentity::of(&key(1)), datamancer_core::Timestamp(99));
        assert_eq!(
            refusals.refused_at(&KeyIdentity::of(&key(1))),
            Some(datamancer_core::Timestamp(99)),
            "a key's newer refusal replaces its older one"
        );
    }

    #[test]
    fn the_same_key_is_the_same_id_and_secret() {
        let key = |id: &str, secret: &str| AlpacaCredentials {
            key_id: id.into(),
            secret: Secret::new(secret.to_owned()),
        };
        assert_eq!(key("AK1", "s1"), key("AK1", "s1"));
        assert_ne!(key("AK1", "s1"), key("AK1", "s2"));
        assert_ne!(key("AK1", "s1"), key("AK2", "s1"));
        assert_ne!(key("AK1", "s1"), key("AK1", "s1x"));
    }

    /// A read of a watched source carries the receiver with its value, and
    /// that receiver reports only a rotation after the read; a source with
    /// no value yet hands over the receiver alone.
    #[test]
    fn a_read_carries_the_receiver_its_value_came_from() {
        let (tx, rx) = tokio::sync::watch::channel(None);
        let source = CredentialsSource::watch(rx);
        let WatchRead::Empty(Watched(Some(missing_rx))) = source.read() else {
            panic!("no credentials yet, with a receiver");
        };
        assert!(!missing_rx.has_changed().unwrap());
        tx.send(Some(creds("k1"))).unwrap();
        assert!(missing_rx.has_changed().unwrap());

        let WatchRead::Value {
            value: PresentCredentials::Creds(c),
            rx: Watched(Some(present_rx)),
        } = source.read()
        else {
            panic!("credentials present, with a receiver");
        };
        assert_eq!(c.key_id, "k1");
        assert!(!present_rx.has_changed().unwrap(), "the read value is seen");
        tx.send(Some(creds("k2"))).unwrap();
        assert!(present_rx.has_changed().unwrap());

        assert!(matches!(
            CredentialsSource::Env.read(),
            WatchRead::Value {
                value: PresentCredentials::Env,
                rx: Watched(None)
            }
        ));

        drop(tx);
        assert!(
            matches!(
                source.read(),
                WatchRead::Value {
                    rx: Watched(None),
                    ..
                }
            ),
            "with the sender gone the value comes with no receiver"
        );
    }

    fn creds(key: &str) -> AlpacaCredentials {
        AlpacaCredentials {
            key_id: key.to_string(),
            secret: Secret::new("s3cret".to_string()),
        }
    }

    #[test]
    fn debug_redacts_the_secret() {
        let debug = format!("{:?}", creds("AKID"));
        assert!(!debug.contains("s3cret"), "secret leaked: {debug}");
        assert!(debug.contains("AKID"));
    }

    #[test]
    fn env_source_resolves_to_env() {
        assert!(matches!(CredentialsSource::Env.current(), Resolved::Env));
    }

    /// The `Env` source's contract is the `ALPACA_{PAPER,LIVE}_API_*` pair
    /// keyed on the account type; the names must stay in lockstep with
    /// `oxidized_alpaca`'s own env constructors.
    #[test]
    fn env_var_names_follow_the_account_type() {
        use oxidized_alpaca::AccountType;
        assert_eq!(
            super::env_var_names(AccountType::Paper),
            ("ALPACA_PAPER_API_KEY_ID", "ALPACA_PAPER_API_SECRET_KEY")
        );
        assert_eq!(
            super::env_var_names(AccountType::Live),
            ("ALPACA_LIVE_API_KEY_ID", "ALPACA_LIVE_API_SECRET_KEY")
        );
    }

    #[test]
    fn static_source_resolves_to_its_credentials() {
        match CredentialsSource::Static(creds("A")).current() {
            Resolved::Creds(c) => assert_eq!(c.key_id, "A"),
            other => panic!("expected Creds, got {other:?}"),
        }
    }

    #[test]
    fn watch_source_tracks_updates_and_none_is_missing() {
        let (tx, rx) = tokio::sync::watch::channel(None);
        let source = CredentialsSource::watch(rx);
        assert!(matches!(source.current(), Resolved::Missing));
        tx.send(Some(creds("B"))).unwrap();
        match source.current() {
            Resolved::Creds(c) => assert_eq!(c.key_id, "B"),
            other => panic!("expected Creds, got {other:?}"),
        }
    }
}
