//! Injectable credential sources for the keyed providers (spec 2026-07-05,
//! cycle 2). This is the hot-apply seam: the daemon (or an embedder) hands a
//! provider a `Watch` source and rotates credentials by sending on the
//! channel — the provider reconnects with the new value. `Env` preserves the
//! legacy env-var path (Alpaca's `ALPACA_{PAPER,LIVE}_API_*`), which the
//! daemon does not use but which remains the embedder default.
//!
//! A provider declares its own credential type once, as a [`ProviderKey`];
//! the source, the identities and the reconnect hub are generic over it.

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

/// The shape of a provider's key: which [`ProviderCredentials`] variant it
/// is read from.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyShape {
    /// A key id and its secret ([`ProviderCredentials::ApiKeyPair`]).
    ApiKeyPair,
    /// One key, all of it secret ([`ProviderCredentials::ApiKey`]).
    ApiKey,
}

impl KeyShape {
    /// The shape of the keys of type `K`.
    #[must_use]
    pub const fn of<K: ProviderKey>() -> Self {
        <K::Shape as Shape>::SHAPE
    }

    /// The shape's name: the `type` its credentials carry on the wire.
    #[must_use]
    pub const fn name(self) -> &'static str {
        match self {
            Self::ApiKeyPair => "api_key_pair",
            Self::ApiKey => "api_key",
        }
    }

    /// What may be told and logged of a provider's own text, `words`, when
    /// its key is of this shape: the text, or datamancer's own sentence for
    /// a key that is all secret. Any text of the provider's may quote the
    /// key cut short, which no masking finds, and no part of such a key is
    /// shown.
    pub(super) fn told(self, words: impl FnOnce() -> String) -> String {
        match self {
            Self::ApiKeyPair => words(),
            Self::ApiKey => {
                "the error's words are not shown, since they may quote the key".to_owned()
            }
        }
    }
}

mod sealed {
    /// Keeps [`Shape`](super::Shape) to the shapes this module knows.
    pub trait Sealed {}
}

/// A [`KeyShape`] as a type, which fixes the parts a key of it has. The
/// shapes are [`ApiKeyPairShape`] and [`ApiKeyShape`]; no other crate adds
/// one.
pub trait Shape: sealed::Sealed + 'static {
    /// The shape as a value.
    const SHAPE: KeyShape;

    /// The parts of a key of this shape.
    type Parts<'a>: Into<KeyParts<'a>>;

    /// The parts `credentials` hold, or `None` when they are of another
    /// shape.
    ///
    /// # Arguments
    ///
    /// - `credentials`: the credentials to read.
    fn read(credentials: &ProviderCredentials) -> Option<Self::Parts<'_>>;
}

/// [`KeyShape::ApiKeyPair`] as a type.
#[derive(Debug)]
pub enum ApiKeyPairShape {}

/// The parts of a [`KeyShape::ApiKeyPair`].
#[derive(Debug, Clone, Copy)]
pub struct PairParts<'a> {
    /// The key id: public, and may be shown.
    pub key_id: &'a str,
    /// The secret.
    pub secret: &'a Secret,
}

impl sealed::Sealed for ApiKeyPairShape {}

impl Shape for ApiKeyPairShape {
    const SHAPE: KeyShape = KeyShape::ApiKeyPair;
    type Parts<'a> = PairParts<'a>;

    fn read(credentials: &ProviderCredentials) -> Option<PairParts<'_>> {
        match credentials {
            ProviderCredentials::ApiKeyPair { key_id, secret } => {
                Some(PairParts { key_id, secret })
            }
            _ => None,
        }
    }
}

/// [`KeyShape::ApiKey`] as a type. Its one part is the key, all of it
/// secret.
#[derive(Debug)]
pub enum ApiKeyShape {}

impl sealed::Sealed for ApiKeyShape {}

impl Shape for ApiKeyShape {
    const SHAPE: KeyShape = KeyShape::ApiKey;
    type Parts<'a> = &'a Secret;

    fn read(credentials: &ProviderCredentials) -> Option<&Secret> {
        match credentials {
            ProviderCredentials::ApiKey { key } => Some(key),
            _ => None,
        }
    }
}

/// The parts of a key of any shape, each secret one marked as such by its
/// type. Everything told of a key without its provider's help is worked out
/// from these: its [`KeyIdentity`], whether it can be sent
/// ([`unsendable`](super::key_check::unsendable)), its public id and what of
/// a refusal is safe to show.
#[non_exhaustive]
#[derive(Debug, Clone, Copy)]
pub enum KeyParts<'a> {
    /// The parts of a [`KeyShape::ApiKeyPair`].
    ApiKeyPair(PairParts<'a>),
    /// The one part of a [`KeyShape::ApiKey`]: the key, all of it secret.
    ApiKey(&'a Secret),
}

impl<'a> From<PairParts<'a>> for KeyParts<'a> {
    fn from(parts: PairParts<'a>) -> Self {
        Self::ApiKeyPair(parts)
    }
}

impl<'a> From<&'a Secret> for KeyParts<'a> {
    fn from(key: &'a Secret) -> Self {
        Self::ApiKey(key)
    }
}

impl<'a> KeyParts<'a> {
    /// The parts of `key`.
    ///
    /// # Arguments
    ///
    /// - `key`: the key to take apart.
    #[must_use]
    pub fn of<K: ProviderKey>(key: &'a K) -> Self {
        key.parts().into()
    }

    /// The shape these are the parts of.
    #[must_use]
    pub const fn shape(self) -> KeyShape {
        match self {
            Self::ApiKeyPair(_) => KeyShape::ApiKeyPair,
            Self::ApiKey(_) => KeyShape::ApiKey,
        }
    }

    /// The key's public name, or `None` for a key that is all secret.
    #[must_use]
    pub const fn key_id(self) -> Option<&'a str> {
        match self {
            Self::ApiKeyPair(pair) => Some(pair.key_id),
            Self::ApiKey(_) => None,
        }
    }

    /// The key's one secret part.
    pub(super) const fn secret(self) -> &'a Secret {
        match self {
            Self::ApiKeyPair(pair) => pair.secret,
            Self::ApiKey(key) => key,
        }
    }

    /// Every part's text, the secret one included.
    pub(super) fn texts(self) -> Vec<&'a str> {
        self.key_id()
            .into_iter()
            .chain([self.secret().expose()])
            .collect()
    }
}

/// The credential type a keyed provider declares, which its
/// [`CredentialsSource`] carries. It names its shape once, as
/// [`Shape`](Self::Shape), and that fixes the credentials it is read from,
/// its parts and what may be shown of it.
pub trait ProviderKey: Clone + Send + Sync + 'static {
    /// The one shape a key of this type has.
    type Shape: Shape;

    /// The key with these parts.
    ///
    /// # Arguments
    ///
    /// - `parts`: the key's parts.
    fn from_parts(parts: <Self::Shape as Shape>::Parts<'_>) -> Self;

    /// The key's parts.
    fn parts(&self) -> <Self::Shape as Shape>::Parts<'_>;

    /// The key `credentials` hold, or `None` when they are of another shape
    /// than [`Shape`](Self::Shape).
    ///
    /// # Arguments
    ///
    /// - `credentials`: the credentials to map.
    #[must_use]
    fn from_credentials(credentials: &ProviderCredentials) -> Option<Self> {
        Self::Shape::read(credentials).map(Self::from_parts)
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

impl ProviderKey for AlpacaCredentials {
    type Shape = ApiKeyPairShape;

    fn from_parts(parts: PairParts<'_>) -> Self {
        Self {
            key_id: parts.key_id.to_owned(),
            secret: parts.secret.clone(),
        }
    }

    fn parts(&self) -> PairParts<'_> {
        PairParts {
            key_id: &self.key_id,
            secret: &self.secret,
        }
    }
}

/// Where a provider gets its credentials, of its own type `K`, resolved
/// fresh at every (re)connect. `Debug` names the source and shows nothing
/// of a key, whatever `K`'s own `Debug` shows.
#[derive(Clone, Default)]
pub enum CredentialsSource<K> {
    /// Legacy: the environment variables the provider's configuration
    /// documents. The embedder default; not used by `datamancerd`, which
    /// reads keys only from its credential store.
    #[default]
    Env,
    /// Fixed explicit credentials.
    Static(K),
    /// Live-updatable source (the daemon's broker path). A key of `None`
    /// means no credentials provisioned yet: REST calls fail unavailable and
    /// the streaming task waits for `Some` instead of hammering bad auth.
    Watch {
        /// The key, as it rotates.
        keys: tokio::sync::watch::Receiver<Option<K>>,
        /// Where the provider's stream records each key it refuses, for the
        /// source's owner to read.
        refusals: Refusals,
    },
}

impl<K> std::fmt::Debug for CredentialsSource<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Env => "Env",
            Self::Static(_) => "Static(..)",
            Self::Watch { .. } => "Watch { .. }",
        })
    }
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

/// Which key a key is, without its secret: a SHA-256 digest of its shape and
/// parts, compared in constant time. Two keys have the same identity
/// exactly when their shapes and parts are the same, so a record of keys
/// (a refusal, a check) keeps identities and never a copy of a secret.
/// Shows nothing in `Debug`.
#[derive(Clone, Copy)]
pub struct KeyIdentity([u8; 32]);

impl KeyIdentity {
    /// The identity of `key`, from its shape and every one of its
    /// [`parts`](ProviderKey::parts).
    #[must_use]
    pub fn of<K: ProviderKey>(key: &K) -> Self {
        let parts = KeyParts::of(key);
        Self::digest(parts.shape(), &parts.texts())
    }

    /// SHA-256 over the shape's name, then each part, each preceded by its
    /// length, so no other shape, and no other split of the same bytes into
    /// parts, has the same identity.
    fn digest(shape: KeyShape, parts: &[&str]) -> Self {
        use sha2::Digest as _;
        let mut digest = sha2::Sha256::new();
        for part in std::iter::once(&shape.name()).chain(parts) {
            digest.update((part.len() as u64).to_le_bytes());
            digest.update(part.as_bytes());
        }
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
pub(crate) enum PresentCredentials<K> {
    /// Read the provider's environment variables.
    Env,
    /// Use these.
    Creds(K),
}

/// One resolution of a [`CredentialsSource`]. `Debug` shows nothing of a
/// key, as the source's does.
#[derive(Clone)]
pub(crate) enum Resolved<K> {
    /// Read the provider's environment variables (for Alpaca, the
    /// `ALPACA_*` pair for the account type: REST clients through
    /// `oxidized_alpaca`'s env constructors, the stream through
    /// [`AlpacaCredentials::from_env`]).
    Env,
    /// Use these.
    Creds(K),
    /// A `Watch` source with no value yet.
    Missing,
}

impl<K> std::fmt::Debug for Resolved<K> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Env => "Env",
            Self::Creds(_) => "Creds(..)",
            Self::Missing => "Missing",
        })
    }
}

impl<K: ProviderKey> CredentialsSource<K> {
    /// A [`Watch`](Self::Watch) source over `keys` whose refusals no one
    /// reads.
    #[must_use]
    pub fn watch(keys: tokio::sync::watch::Receiver<Option<K>>) -> Self {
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

    pub(crate) fn current(&self) -> Resolved<K> {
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
    /// source is read as [`read_watch`] says; an `Env` source leaves the
    /// connect to read the environment.
    pub(crate) fn read(&self) -> WatchRead<PresentCredentials<K>, K> {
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
pub(super) mod tests {
    use super::{
        AlpacaCredentials, ApiKeyShape, CredentialsSource, KeyIdentity, KeyParts, KeyShape,
        PresentCredentials, ProviderCredentials, ProviderKey, Resolved, Secret, WatchRead, Watched,
    };

    /// The credential of a provider keyed by one API key.
    #[derive(Clone, Debug, PartialEq, Eq)]
    pub(in crate::providers) struct SingleKey(Secret);

    impl SingleKey {
        pub(in crate::providers) fn new(key: &str) -> Self {
            Self(Secret::new(key.to_owned()))
        }
    }

    impl ProviderKey for SingleKey {
        type Shape = ApiKeyShape;

        fn from_parts(key: &Secret) -> Self {
            Self(key.clone())
        }

        fn parts(&self) -> &Secret {
            &self.0
        }
    }

    pub(in crate::providers) fn pair(key_id: &str, secret: &str) -> AlpacaCredentials {
        AlpacaCredentials {
            key_id: key_id.to_owned(),
            secret: Secret::new(secret.to_owned()),
        }
    }

    /// Credentials of every shape the wire has.
    fn every_shape() -> [ProviderCredentials; 3] {
        [
            ProviderCredentials::ApiKeyPair {
                key_id: "AKID".to_owned(),
                secret: Secret::new("s3cret".to_owned()),
            },
            ProviderCredentials::ApiKey {
                key: Secret::new("s3cret".to_owned()),
            },
            ProviderCredentials::Gateway {
                host: "127.0.0.1".to_owned(),
                port: 4001,
                client_id: 7,
            },
        ]
    }

    #[test]
    fn identities_differ_across_shapes_and_splits() {
        let identities = [
            KeyIdentity::of(&pair("a", "bc")),
            KeyIdentity::of(&pair("ab", "c")),
            KeyIdentity::of(&SingleKey::new("abc")),
        ];
        for (i, one) in identities.iter().enumerate() {
            for (j, other) in identities.iter().enumerate() {
                assert_eq!(one == other, i == j, "{i} and {j}");
            }
        }
        assert_eq!(
            KeyIdentity::of(&pair("a", "bc")),
            KeyIdentity::of(&pair("a", "bc"))
        );
        assert_eq!(
            KeyIdentity::of(&SingleKey::new("abc")),
            KeyIdentity::of(&SingleKey::new("abc"))
        );
        // The shape alone tells two keys of the same parts apart.
        assert_ne!(
            KeyIdentity::digest(KeyShape::ApiKeyPair, &["abc"]),
            KeyIdentity::digest(KeyShape::ApiKey, &["abc"])
        );
    }

    #[test]
    fn each_type_refuses_the_other_shapes() {
        fn taken<K: ProviderKey>() -> [bool; 3] {
            every_shape().map(|credentials| K::from_credentials(&credentials).is_some())
        }
        assert_eq!(taken::<AlpacaCredentials>(), [true, false, false]);
        assert_eq!(taken::<SingleKey>(), [false, true, false]);
    }

    #[test]
    fn a_shape_is_named_as_the_wire_names_it() {
        for (credentials, shape) in every_shape()
            .iter()
            .zip([KeyShape::ApiKeyPair, KeyShape::ApiKey])
        {
            let wire = serde_json::to_value(credentials).expect("serializes");
            assert_eq!(wire["type"], shape.name());
        }
    }

    #[test]
    fn only_a_pair_has_a_public_id() {
        assert_eq!(KeyParts::of(&pair("AKID", "s3cret")).key_id(), Some("AKID"));
        assert_eq!(KeyParts::of(&SingleKey::new("s3cret")).key_id(), None);
    }

    #[test]
    fn no_debug_shows_a_key() {
        /// A credential type whose own `Debug` shows its key.
        #[derive(Clone)]
        struct Unredacted(Secret);

        impl std::fmt::Debug for Unredacted {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str(self.0.expose())
            }
        }

        impl ProviderKey for Unredacted {
            type Shape = ApiKeyShape;

            fn from_parts(key: &Secret) -> Self {
                Self(key.clone())
            }

            fn parts(&self) -> &Secret {
                &self.0
            }
        }

        fn shown<K: ProviderKey>(key: &K) -> Vec<String> {
            let (_tx, rx) = tokio::sync::watch::channel(Some(key.clone()));
            let fixed = CredentialsSource::Static(key.clone());
            vec![
                format!("{fixed:?}"),
                format!("{:?}", fixed.current()),
                format!("{:?}", CredentialsSource::watch(rx)),
                format!("{:?}", KeyIdentity::of(key)),
            ]
        }

        let single = SingleKey::new("s3cret");
        let alpaca = pair("AKID", "s3cret");
        let mut all = vec![format!("{single:?}"), format!("{alpaca:?}")];
        all.extend(shown(&single));
        let alpaca_shown = shown(&alpaca);
        for debug in &alpaca_shown {
            assert!(!debug.contains("AKID"), "a key id showed: {debug}");
        }
        all.extend(alpaca_shown);
        all.extend(shown(&Unredacted(Secret::new("s3cret".to_owned()))));
        for debug in all {
            assert!(!debug.contains("s3cret"), "a key leaked: {debug}");
        }
    }

    #[test]
    fn the_default_source_is_the_environment_for_any_key() {
        assert!(matches!(
            CredentialsSource::<SingleKey>::default(),
            CredentialsSource::Env
        ));
    }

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
            CredentialsSource::<AlpacaCredentials>::Env.read(),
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
        assert!(matches!(
            CredentialsSource::<AlpacaCredentials>::Env.current(),
            Resolved::Env
        ));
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
