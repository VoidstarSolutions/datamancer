//! The daemon-side credential broker: one store, one key watch per provider,
//! each of its brokerage's own key type, stable-coded replies. Ops run
//! off-actor (blocking store I/O behind `spawn_blocking`) and are peer-cred
//! gated same-uid.

use std::collections::HashMap;
use std::sync::Arc;

use datamancer::providers::credentials::KeyParts;
use datamancer::{CredentialsSource, KeyIdentity, ProviderId, Refusals};
use datamancer_credentials::{CredentialError, CredentialStore};
use datamancer_provider::ProviderCredentials;
use tokio::sync::watch;

use crate::brokerage::{self, Brokerage, BrokerageKey, KeyFault};
use crate::config::ProviderConfig;
use crate::config_hub::hosted;
use crate::control::{Code, Reply, outcome_unknown, refuse};
use crate::error::{DaemonError, Result};
use crate::key_check::KeyChecks;
use crate::provider_entries::{self, SourcedEntries};

/// Who a connection's peer is: the one decision behind the credential,
/// config-mutation and `shutdown` ops, and behind what a remote peer may ask.
/// Its field is private, so every `Peer` comes from a constructor that names
/// the check it ran.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Peer(Standing);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Standing {
    /// The daemon's owner, on this host.
    Owner,
    /// On this host, and not known to be the owner. The Windows pipe admits no
    /// such peer.
    #[cfg(any(unix, test))]
    Local,
    /// On the network, whoever it is.
    Remote,
}

impl Peer {
    /// The peer of a Unix control connection: the owner only when its uid is
    /// the daemon's own. A second check behind the owner-only socket (see
    /// "Control transport" in the crate README).
    /// Unreadable peer credentials are not the owner, never defaulted.
    #[cfg(unix)]
    pub(crate) fn of_uid(peer_uid: Option<u32>, own_euid: u32) -> Self {
        Self(if peer_uid == Some(own_euid) {
            Standing::Owner
        } else {
            Standing::Local
        })
    }

    /// The peer of a Windows control connection: always the owner, since the
    /// owner-only pipe DACL admits no one else at connect (see
    /// `crate::win_control`).
    #[cfg(windows)]
    pub(crate) fn of_owner_only_pipe() -> Self {
        Self(Standing::Owner)
    }

    /// The peer of a connection from the network, which is never the owner: a
    /// token admits it, and no uid vouches for it.
    #[cfg_attr(
        not(any(test, feature = "ws")),
        expect(
            dead_code,
            reason = "without the `ws` surface every connection is from this host"
        )
    )]
    pub(crate) fn remote() -> Self {
        Self(Standing::Remote)
    }

    /// The daemon's owner, for tests that need one without a transport.
    #[cfg(test)]
    pub(crate) fn owner() -> Self {
        Self(Standing::Owner)
    }

    /// A peer other than the owner, for tests.
    #[cfg(test)]
    pub(crate) fn other() -> Self {
        Self(Standing::Local)
    }

    /// Whether the peer is the daemon's owner.
    pub(crate) fn is_owner(self) -> bool {
        self.0 == Standing::Owner
    }

    /// Whether the peer is on the network, and held to what a remote peer may
    /// ask.
    pub(crate) fn is_remote(self) -> bool {
        self.0 == Standing::Remote
    }
}

/// The hub's end of one entry's key watch, whatever its key's type.
pub(crate) trait KeySlot: Send + Sync {
    /// Read `given` as the entry's key, to be put on the watch by the call
    /// returned, which wakes the provider whatever the watch held.
    ///
    /// # Errors
    ///
    /// The [`KeyFault`] that keeps `given` from being the entry's key.
    fn stage(
        &self,
        given: &ProviderCredentials,
    ) -> std::result::Result<Box<dyn FnOnce() + Send + '_>, KeyFault>;

    /// Take the key off the watch, waking the provider whether or not it
    /// held one.
    fn clear(&self);

    /// See [`CredentialHub::give`]. A slot passes over another brokerage's
    /// key.
    fn give(&self, key: &BrokerageKey);

    /// Take the key off the watch, if it holds one.
    fn withdraw(&self);

    /// See [`CredentialHub::held`].
    fn held(&self) -> Option<HeldKey>;

    /// See [`CredentialHub::held_credentials`].
    fn held_credentials(&self) -> Option<BrokerageKey>;

    /// See [`CredentialHub::refusals`].
    fn refusals(&self) -> &Refusals;
}

/// The sender half of the key watch of one of `B`'s entries.
struct Slot<B: Brokerage> {
    tx: watch::Sender<Option<B::Key>>,
    refusals: Refusals,
}

impl<B: Brokerage> KeySlot for Slot<B> {
    fn stage(
        &self,
        given: &ProviderCredentials,
    ) -> std::result::Result<Box<dyn FnOnce() + Send + '_>, KeyFault> {
        let key = brokerage::read::<B>(given)?;
        Ok(Box::new(move || {
            self.tx.send_replace(Some(key));
        }))
    }

    fn clear(&self) {
        self.tx.send_replace(None);
    }

    fn give(&self, key: &BrokerageKey) {
        let Some(key) = key.of::<B>() else {
            return;
        };
        let identity = KeyIdentity::of(key);
        let refused = self.refusals.refused_at(&identity).is_some();
        self.tx.send_if_modified(|held| {
            let same = held.as_ref().map(KeyIdentity::of) == Some(identity);
            if !same {
                *held = Some(key.clone());
            }
            !same || refused
        });
    }

    fn withdraw(&self) {
        self.tx.send_if_modified(|held| held.take().is_some());
    }

    fn held(&self) -> Option<HeldKey> {
        self.tx.borrow().as_ref().map(|key| HeldKey {
            key_id: KeyParts::of(key).key_id().map(str::to_owned),
            identity: KeyIdentity::of(key),
        })
    }

    fn held_credentials(&self) -> Option<BrokerageKey> {
        self.tx.borrow().clone().map(BrokerageKey::taken::<B>)
    }

    fn refusals(&self) -> &Refusals {
        &self.refusals
    }
}

/// Start the key watch of `entry`, one of `B`'s, on the key `stored` holds:
/// the hub's slot and the provider's source. Stored credentials
/// `set-credentials` would refuse start the entry keyless, with a warning
/// naming `entry` and why (never the key), rather than reaching a provider.
pub(crate) fn start<B: Brokerage>(
    entry: &ProviderId,
    stored: Option<&ProviderCredentials>,
) -> (Box<dyn KeySlot>, CredentialsSource<B::Key>) {
    let seed = stored.and_then(|stored| match brokerage::read::<B>(stored) {
        Ok(key) => Some(key),
        Err(KeyFault::WrongShape { .. }) => {
            tracing::warn!(
                provider = %entry,
                "the store holds credentials of another shape for this provider; provider \
                 starts unprovisioned"
            );
            None
        }
        Err(KeyFault::Unsendable { why }) => {
            tracing::warn!(
                provider = %entry,
                cause = %why,
                "a stored key no check would send was left out at start; provider starts \
                 unprovisioned"
            );
            None
        }
    });
    let (tx, keys) = watch::channel(seed);
    let refusals = Refusals::new();
    let source = CredentialsSource::Watch {
        keys,
        refusals: refusals.clone(),
    };
    (Box::new(Slot::<B> { tx, refusals }), source)
}

/// What `store` holds for `provider`; `None`, with a warning, for an entry
/// it cannot read.
fn read_stored(store: &CredentialStore, provider: &ProviderId) -> Option<ProviderCredentials> {
    store.get(provider.as_str()).unwrap_or_else(|e| {
        tracing::warn!(
            provider = %provider,
            error = %e,
            "credential store read failed at bootstrap; provider starts unprovisioned"
        );
        None
    })
}

/// The broker: the daemon-owned [`CredentialStore`] plus one [`KeySlot`] per
/// provider (the hot-apply seam — providers hold the receivers).
pub(crate) struct CredentialHub {
    /// `None` on a hosted daemon, which opens no store: its launcher gives it
    /// its keys, kept on the watches alone.
    store: Option<Arc<CredentialStore>>,
    /// Each provider's slot; `None` for one that takes no key.
    slots: HashMap<ProviderId, Option<Box<dyn KeySlot>>>,
    /// Per-provider op serialization (same keys as `slots`). `set` and
    /// `clear` hold the provider's lock across the store write **and** the
    /// change to the watch, so concurrent mutations for one provider can't
    /// interleave persist and apply (store ending on B while the live watch
    /// ends on A). `get` stays lock-free: it is a single atomic-enough store
    /// read and never touches the watch.
    locks: HashMap<ProviderId, tokio::sync::Mutex<()>>,
    /// Each brokerage's last decisive `check-credentials` check.
    checks: KeyChecks,
}

/// A store failure as a stable-coded reply. `CredentialError` messages carry
/// no secret material (a crate-level contract).
fn backend_error(e: &CredentialError) -> Reply {
    refuse(Code::CredentialBackendUnavailable, e.to_string())
}

/// A key an entry holds, without its secret: its public id, if it has one,
/// and its identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldKey {
    pub(crate) key_id: Option<String>,
    pub(crate) identity: KeyIdentity,
}

impl CredentialHub {
    /// One key watch for each compiled-in provider, seeded from the store:
    /// `Some` when it holds a key a check would send, else `None`, an entry
    /// it cannot read included. Returns the hub and the entries with their
    /// credential sources, for the config hub.
    ///
    /// Store reads here are blocking; this runs at boot (and in tests),
    /// before the async control surface exists.
    pub(crate) fn with_store(store: CredentialStore) -> (Self, SourcedEntries) {
        Self::over(Some(store))
    }

    /// [`with_store`](Self::with_store) with no store, every watch seeded
    /// `None`.
    pub(crate) fn without_store() -> (Self, SourcedEntries) {
        Self::over(None)
    }

    fn over(store: Option<CredentialStore>) -> (Self, SourcedEntries) {
        let mut slots = HashMap::new();
        let mut locks = HashMap::new();
        let mut sourced = Vec::new();
        for entry in provider_entries::entries(&ProviderConfig::default()) {
            let id = entry.id();
            // Nothing is read for an entry that takes no key.
            let stored = store
                .as_ref()
                .filter(|_| entry.brokerage().is_some())
                .and_then(|store| read_stored(store, &id));
            let (slot, entry) = entry.start_key(stored.as_ref());
            slots.insert(id.clone(), slot);
            sourced.push(entry);
            locks.insert(id, tokio::sync::Mutex::new(()));
        }
        (
            Self {
                store: store.map(Arc::new),
                slots,
                locks,
                checks: KeyChecks::default(),
            },
            SourcedEntries(sourced),
        )
    }

    /// Open the platform-default store and seed one watch channel per
    /// **compiled-in** provider, so `set-credentials` works before a
    /// provider is enabled. The store is the only source: a provider with no
    /// usable entry parks until `set-credentials`, and each of the
    /// `configured` ones says in the log which way it started.
    ///
    /// `open` opens the store. A `hosted` daemon never calls it, and starts
    /// every provider without a key.
    ///
    /// # Errors
    ///
    /// [`DaemonError::CredentialStore`] when no backend is available.
    pub(crate) fn bootstrap(
        hosted: bool,
        open: impl FnOnce() -> std::result::Result<CredentialStore, CredentialError>,
        configured: &[ProviderId],
    ) -> Result<(Arc<Self>, SourcedEntries)> {
        if hosted {
            tracing::info!("hosted start: waiting for the launcher's mode and keys");
            let (hub, sourced) = Self::without_store();
            return Ok((Arc::new(hub), sourced));
        }
        let store = open().map_err(DaemonError::CredentialStore)?;
        tracing::info!(backend = store.backend_name(), "credential store opened");
        let (hub, sourced) = Self::with_store(store);
        hub.log_start(configured);
        Ok((Arc::new(hub), sourced))
    }

    /// Say for each `configured` provider whether it starts with a key.
    fn log_start(&self, configured: &[ProviderId]) {
        for id in configured {
            if self.held(id).is_some() {
                tracing::info!(provider = %id, "credentials loaded from the store");
            } else {
                tracing::warn!(
                    provider = %id,
                    "no credentials at start; provider parks until set-credentials, and \
                     subscribes fail until then"
                );
            }
        }
    }

    /// The id and identity of the key `provider`'s watch was last given,
    /// which is the key the provider uses; `None` when it holds none or is
    /// not a provider here. Copies no secret. Never reads the store.
    pub(crate) fn held(&self, provider: &ProviderId) -> Option<HeldKey> {
        self.slot(provider)?.held()
    }

    /// `provider`'s slot; `None` when it takes no key or is not a provider
    /// here.
    fn slot(&self, provider: &ProviderId) -> Option<&dyn KeySlot> {
        self.slots.get(provider)?.as_deref()
    }

    /// The key `provider`'s watch was last given, secret and all, for a
    /// check that sends it; `None` when it holds none or is not a provider
    /// here. Never reads the store.
    pub(crate) fn held_credentials(&self, provider: &ProviderId) -> Option<BrokerageKey> {
        self.slot(provider)?.held_credentials()
    }

    /// The record of when `provider`'s stream last refused each key, shared
    /// with the provider through its credential source; `None` when it takes
    /// no key or is not a provider here.
    pub(crate) fn refusals(&self, provider: &ProviderId) -> Option<&Refusals> {
        Some(self.slot(provider)?.refusals())
    }

    /// Each brokerage's last decisive `check-credentials` check.
    pub(crate) fn key_checks(&self) -> &KeyChecks {
        &self.checks
    }

    /// The active store backend's name (threaded into the actor for `ping`).
    /// `none` on a hosted daemon.
    pub(crate) fn backend_name(&self) -> &'static str {
        self.store.as_ref().map_or("none", |s| s.backend_name())
    }

    /// Put `key` on the watch of each of its brokerage's entries, stored
    /// nowhere. The key an entry already holds is given again only when that
    /// provider's stream refused it, so repeating a key never drops a working
    /// stream.
    pub(crate) fn give(&self, key: &BrokerageKey) {
        for slot in self.slots.values().flatten() {
            slot.give(key);
        }
    }

    /// Take the key off `provider`'s watch, if it holds one.
    pub(crate) fn withdraw(&self, provider: &ProviderId) {
        if let Some(slot) = self.slot(provider) {
            slot.withdraw();
        }
    }

    /// Store (create or rotate) credentials for `provider`, then hot-apply
    /// them on the provider's watch. Persist-then-apply: a store failure
    /// leaves the running provider untouched.
    pub(crate) async fn set(&self, provider: &ProviderId, creds: ProviderCredentials) -> Reply {
        let Some(store) = &self.store else {
            return hosted("set-credentials");
        };
        let Some(slot) = self.slots.get(provider) else {
            return unknown_provider(provider);
        };
        let Some(slot) = slot else {
            return refuse(
                Code::BadRequest,
                format!("provider {:?} takes no credentials", provider.as_str()),
            );
        };
        let apply = match slot.stage(&creds) {
            Ok(apply) => apply,
            Err(KeyFault::WrongShape { takes }) => {
                return refuse(
                    Code::BadRequest,
                    format!(
                        "provider {:?} takes an {} credential",
                        provider.as_str(),
                        takes.name()
                    ),
                );
            }
            Err(KeyFault::Unsendable { why }) => {
                return refuse(Code::KeyUnsendable, why.to_string());
            }
        };
        self.persist_then_apply(
            provider,
            store,
            move |store, id| store.set(id, &creds),
            apply,
            "credentials stored and hot-applied",
        )
        .await
    }

    /// Read the stored credentials for `provider` (from the store — the
    /// single source of truth — never the watch). Deliberately lock-free
    /// (see `locks`): a single store read is atomic enough, and a get racing
    /// a set legitimately observes either side of it.
    pub(crate) async fn get(&self, provider: &ProviderId) -> Reply {
        let Some(store) = &self.store else {
            return hosted("get-credentials");
        };
        if !self.slots.contains_key(provider) {
            return unknown_provider(provider);
        }
        let store = Arc::clone(store);
        let id = provider.clone();
        match tokio::task::spawn_blocking(move || store.get(id.as_str())).await {
            Ok(Ok(Some(creds))) => Reply::from_credentials(creds),
            Ok(Ok(None)) => Reply::ok(),
            Ok(Err(e)) => backend_error(&e),
            Err(e) => refuse(Code::Internal, format!("credential task failed: {e}")),
        }
    }

    /// Remove stored credentials for `provider`, then withdraw them from the
    /// running provider by sending `None` on its watch: its stream ends as
    /// unauthenticated and parks until `set-credentials` delivers a pair.
    /// Persist-then-apply, as `set`: a store failure leaves the running
    /// provider untouched.
    pub(crate) async fn clear(&self, provider: &ProviderId) -> Reply {
        let Some(store) = &self.store else {
            return hosted("clear-credentials");
        };
        let Some(slot) = self.slots.get(provider) else {
            return unknown_provider(provider);
        };
        self.persist_then_apply(
            provider,
            store,
            CredentialStore::clear,
            || {
                if let Some(slot) = slot {
                    slot.clear();
                }
            },
            "stored credentials cleared and withdrawn from the running provider",
        )
        .await
    }

    /// The persist-then-apply step `set` and `clear` share: under the
    /// provider's lock, run `persist` on the store off-actor and, only once
    /// it succeeds, call `apply`, which changes the provider's watch. The lock
    /// spans both halves so concurrent mutations for one provider cannot leave
    /// the store on one value and the live watch on another. When the store's
    /// task ends without a result, whether it wrote is not known: nothing is
    /// sent on the watch, and the refusal is [`outcome_unknown`].
    async fn persist_then_apply(
        &self,
        provider: &ProviderId,
        store: &Arc<CredentialStore>,
        persist: impl FnOnce(&CredentialStore, &str) -> std::result::Result<(), CredentialError>
        + Send
        + 'static,
        apply: impl FnOnce() + Send,
        applied: &'static str,
    ) -> Reply {
        let _op_guard = self.locks[provider].lock().await;
        let store = Arc::clone(store);
        let id = provider.clone();
        match tokio::task::spawn_blocking(move || persist(&store, id.as_str())).await {
            Ok(Ok(())) => {
                apply();
                tracing::info!(%provider, "{applied}");
                Reply::ok()
            }
            Ok(Err(e)) => backend_error(&e),
            Err(e) => outcome_unknown(format!("credential task failed: {e}")),
        }
    }
}

fn unknown_provider(provider: &ProviderId) -> Reply {
    refuse(
        Code::UnknownProvider,
        format!("no configured provider {:?}", provider.as_str()),
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use datamancer::providers::{SettingsSource, alpaca};
    use datamancer_provider::{ProviderCredentials, Secret};

    use crate::brokerage::{self, BrokerageId};
    use crate::provider_entries::AlpacaEntry;
    use crate::solo::{self, SoloEntry, SoloProvider};

    // The peer-cred gate is Unix-only (Windows uses the pipe owner DACL).
    #[cfg(unix)]
    #[test]
    fn gate_requires_exact_uid_match() {
        assert!(Peer::of_uid(Some(501), 501).is_owner());
        assert!(!Peer::of_uid(Some(502), 501).is_owner());
        assert!(!Peer::of_uid(None, 501).is_owner()); // unreadable peer = denied
        assert!(!Peer::of_uid(None, 501).is_remote());
        assert!(Peer::remote().is_remote());
        assert!(!Peer::remote().is_owner());
    }

    /// A hub over a file store in `dir`.
    fn file_hub(dir: &tempfile::TempDir) -> (CredentialHub, SourcedEntries) {
        CredentialHub::with_store(file_store(dir))
    }

    #[tokio::test]
    async fn hub_set_hot_applies_and_get_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let (hub, sources) = file_hub(&dir);
        // Watch seeded None: nothing is stored yet.
        let mut rx = sources.keys::<AlpacaEntry>();
        assert!(rx.borrow().is_none());

        let creds = ProviderCredentials::ApiKeyPair {
            key_id: "AKID".to_string(),
            secret: Secret::new("s".to_string()),
        };
        let reply = hub.set(&alpaca::PROVIDER_ID, creds.clone()).await;
        assert!(reply.is_ok(), "set failed: {reply:?}");
        // Hot-apply: the provider-side watch sees the new value.
        assert_eq!(
            rx.borrow().as_ref().map(|c| c.key_id.clone()),
            Some("AKID".to_string())
        );
        // get round-trips from the STORE (single source of truth).
        let got = hub.get(&alpaca::PROVIDER_ID).await;
        assert_eq!(got.credentials(), Some(&creds));
        // clear: store emptied, and the running provider's watch withdrawn.
        rx.mark_unchanged();
        assert!(hub.clear(&alpaca::PROVIDER_ID).await.is_ok());
        let gone = hub.get(&alpaca::PROVIDER_ID).await;
        assert!(gone.is_ok(), "none stored is an answer: {gone:?}");
        assert_eq!(gone.credentials(), None);
        assert!(
            rx.has_changed().expect("watch open"),
            "clear must notify the running provider"
        );
        assert!(
            rx.borrow().is_none(),
            "clear must withdraw the live credentials"
        );
    }

    /// A store that accepts a pair and cannot clear it.
    struct ClearFails;

    impl datamancer_credentials::CredentialBackend for ClearFails {
        fn name(&self) -> &'static str {
            "clear-fails"
        }

        fn get(
            &self,
            _provider: &str,
        ) -> std::result::Result<Option<ProviderCredentials>, datamancer_credentials::CredentialError>
        {
            Ok(None)
        }

        fn set(
            &self,
            _provider: &str,
            _creds: &ProviderCredentials,
        ) -> std::result::Result<(), datamancer_credentials::CredentialError> {
            Ok(())
        }

        fn clear(
            &self,
            _provider: &str,
        ) -> std::result::Result<(), datamancer_credentials::CredentialError> {
            Err(datamancer_credentials::CredentialError::Backend(
                "cannot clear".to_string(),
            ))
        }
    }

    /// Persist-then-apply holds for clear too: a store that cannot clear
    /// leaves the running provider on its credentials.
    #[tokio::test]
    async fn hub_clear_that_fails_to_persist_leaves_the_watch_alone() {
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(ClearFails));
        let (hub, sources) = CredentialHub::with_store(store);
        let mut rx = sources.keys::<AlpacaEntry>();
        let creds = ProviderCredentials::ApiKeyPair {
            key_id: "AKID".to_string(),
            secret: Secret::new("s".to_string()),
        };
        assert!(hub.set(&alpaca::PROVIDER_ID, creds).await.is_ok());
        rx.mark_unchanged();
        let reply = hub.clear(&alpaca::PROVIDER_ID).await;
        assert_eq!(
            reply.code(),
            Some(Code::CredentialBackendUnavailable),
            "clear should fail: {reply:?}"
        );
        assert!(!rx.has_changed().expect("watch open"));
        assert_eq!(
            rx.borrow().as_ref().map(|c| c.key_id.clone()),
            Some("AKID".to_string())
        );
    }

    /// A key the check would never send (here a secret holding a pasted line
    /// break) is refused as `key_unsendable`, and neither the store nor the
    /// running provider sees it.
    #[tokio::test]
    async fn hub_set_refuses_a_key_no_check_would_send() {
        let dir = tempfile::tempdir().unwrap();
        let (hub, sources) = file_hub(&dir);
        let rx = sources.keys::<AlpacaEntry>();
        let creds = ProviderCredentials::ApiKeyPair {
            key_id: "AKID".to_string(),
            secret: Secret::new("s3cret\n".to_string()),
        };
        let reply = hub.set(&alpaca::PROVIDER_ID, creds).await;
        assert_eq!(reply.code(), Some(Code::KeyUnsendable), "{reply:?}");
        assert!(
            !format!("{reply:?}").contains("s3cret"),
            "the refusal quotes no part of the key: {reply:?}"
        );
        assert!(rx.borrow().is_none(), "the running provider never saw it");
        let stored = hub.get(&alpaca::PROVIDER_ID).await;
        assert_eq!(stored.credentials(), None, "nothing was stored");
    }

    /// A stored key no check would send (from before `set-credentials`
    /// refused one) starts its entry keyless rather than reaching a provider.
    #[test]
    fn a_stored_key_no_check_would_send_seeds_nothing() {
        let dir = tempfile::tempdir().unwrap();
        file_store(&dir)
            .set(
                alpaca::PROVIDER_ID.as_str(),
                &ProviderCredentials::ApiKeyPair {
                    key_id: "AKID".to_string(),
                    secret: Secret::new("s3cret\n".to_string()),
                },
            )
            .unwrap();
        let (_hub, sources) = file_hub(&dir);
        let rx = sources.keys::<AlpacaEntry>();
        assert!(rx.borrow().is_none(), "no provider is given the key");
    }

    /// A subscriber for [`with_captured`](datamancer::test_support::with_captured)
    /// and a reader of what it was given.
    pub(crate) fn log_capture() -> (
        impl tracing::Subscriber + Send + Sync + 'static,
        impl Fn() -> String,
    ) {
        #[derive(Clone, Default)]
        struct Buf(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Buf {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let buf = Buf::default();
        let writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        let logged = move || String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        (subscriber, logged)
    }

    /// With an empty store, a configured provider starts without a key and
    /// the log says so.
    #[test]
    fn an_empty_store_starts_a_configured_provider_unprovisioned() {
        let dir = tempfile::tempdir().unwrap();
        let (subscriber, logged) = log_capture();
        let hub = datamancer::test_support::with_captured(subscriber, || {
            let (hub, _sources) = file_hub(&dir);
            hub.log_start(&[alpaca::PROVIDER_ID]);
            hub
        });
        assert_eq!(hub.held(&alpaca::PROVIDER_ID), None);
        let logs = logged();
        assert!(logs.contains("no credentials at start"), "{logs}");
        assert!(!logs.contains("environment variables"), "{logs}");
    }

    /// An entry the store cannot read yields no credentials, and the warning
    /// names the store's error.
    #[test]
    fn an_unreadable_store_entry_yields_no_credentials() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("c.json"), "not json").unwrap();
        let store_error = file_store(&dir)
            .get(alpaca::PROVIDER_ID.as_str())
            .expect_err("the entry is unreadable")
            .to_string();
        let (subscriber, logged) = log_capture();
        let hub = datamancer::test_support::with_captured(subscriber, || file_hub(&dir).0);
        assert_eq!(hub.held(&alpaca::PROVIDER_ID), None);
        let logs = logged();
        let failed: Vec<_> = logs
            .lines()
            .filter(|line| line.contains("credential store read failed"))
            .filter(|line| line.contains("provider=alpaca "))
            .collect();
        assert_eq!(failed.len(), 1, "{logs}");
        assert!(failed[0].contains("WARN"), "{logs}");
        assert!(failed[0].contains(&store_error), "{logs}");
    }

    /// ADVERSARIAL: a stored entry of a shape alpaca cannot use (Gateway)
    /// leaves the provider unprovisioned; the README promises "The bootstrap
    /// log states clearly which providers started unprovisioned".
    #[test]
    fn a_stored_entry_of_another_shape_is_logged_as_unprovisioned() {
        let (subscriber, logged) = log_capture();
        let dir = tempfile::tempdir().unwrap();
        let store = file_store(&dir);
        store
            .set(
                alpaca::PROVIDER_ID.as_str(),
                &ProviderCredentials::Gateway {
                    host: "127.0.0.1".to_string(),
                    port: 4002,
                    client_id: 1,
                },
            )
            .unwrap();
        let hub = datamancer::test_support::with_captured(subscriber, || {
            let (hub, _sources) = CredentialHub::with_store(store);
            hub.log_start(&[alpaca::PROVIDER_ID]);
            hub
        });
        assert!(hub.held(&alpaca::PROVIDER_ID).is_none());
        let logs = logged();
        assert!(
            logs.contains("unprovisioned") && logs.contains("no credentials at start"),
            "boot left alpaca unprovisioned without saying so; log was: {logs:?}"
        );
    }

    #[tokio::test]
    async fn hub_rejects_unknown_provider_and_wrong_shape() {
        let dir = tempfile::tempdir().unwrap();
        let (hub, _sources) = file_hub(&dir);
        let creds = ProviderCredentials::ApiKeyPair {
            key_id: "k".to_string(),
            secret: Secret::new("s".to_string()),
        };
        assert_eq!(
            hub.set(&ProviderId::from_static("nope"), creds)
                .await
                .code(),
            Some(Code::UnknownProvider)
        );
        let gateway = ProviderCredentials::Gateway {
            host: "h".to_string(),
            port: 1,
            client_id: 1,
        };
        assert_eq!(
            hub.set(&alpaca::PROVIDER_ID, gateway).await.code(),
            Some(Code::BadRequest)
        );
    }

    /// A file store in `dir`.
    pub(crate) fn file_store(dir: &tempfile::TempDir) -> CredentialStore {
        CredentialStore::with_backend(Box::new(datamancer_credentials::FileBackend::new(
            dir.path().join("c.json"),
        )))
    }

    /// The solo provider built on its source in `seeds`.
    fn solo_provider(seeds: &SourcedEntries) -> SoloProvider {
        let settings = SettingsSource::Watch(watch::channel(None).1);
        SoloProvider::new(settings, seeds.source::<SoloEntry>())
    }

    pub(crate) fn single(key: &str) -> ProviderCredentials {
        ProviderCredentials::ApiKey {
            key: Secret::new(key.to_owned()),
        }
    }

    fn pair(key_id: &str) -> ProviderCredentials {
        ProviderCredentials::ApiKeyPair {
            key_id: key_id.to_owned(),
            secret: Secret::new("s3cret".to_owned()),
        }
    }

    #[tokio::test]
    async fn a_single_key_is_seeded_set_rotated_and_cleared() {
        let dir = tempfile::tempdir().unwrap();
        file_store(&dir).set("solo", &single("stored")).unwrap();
        let (hub, seeds) = file_hub(&dir);
        let provider = solo_provider(&seeds);
        assert_eq!(provider.given(), ["stored"]);

        assert!(hub.set(&solo::PROVIDER_ID, single("first")).await.is_ok());
        assert_eq!(provider.given(), ["stored", "first"]);
        let first = hub.held(&solo::PROVIDER_ID).expect("held");
        assert_eq!(first.key_id, None, "no part of it is public");
        assert!(!format!("{first:?}").contains("first"), "{first:?}");

        assert!(hub.set(&solo::PROVIDER_ID, single("second")).await.is_ok());
        let second = hub.held(&solo::PROVIDER_ID).expect("held");
        assert_ne!(first.identity, second.identity);
        assert_eq!(
            hub.get(&solo::PROVIDER_ID).await.credentials(),
            Some(&single("second"))
        );

        assert!(provider.given().ends_with(&["second".to_owned()]));
        assert!(hub.clear(&solo::PROVIDER_ID).await.is_ok());
        assert_eq!(provider.given(), ["stored", "first", "second", ""]);
        assert_eq!(hub.held(&solo::PROVIDER_ID), None);
        assert_eq!(hub.get(&solo::PROVIDER_ID).await.credentials(), None);
        assert_eq!(
            hub.held(&alpaca::PROVIDER_ID),
            None,
            "alpaca saw none of it"
        );
    }

    #[tokio::test]
    async fn a_wrong_shape_is_refused_by_name() {
        let dir = tempfile::tempdir().unwrap();
        let (hub, _seeds) = file_hub(&dir);
        for (entry, given, says) in [
            (
                solo::PROVIDER_ID,
                pair("AK1"),
                r#"provider "solo" takes an api_key credential"#,
            ),
            (
                alpaca::PROVIDER_ID,
                single("s3cret"),
                r#"provider "alpaca" takes an api_key_pair credential"#,
            ),
        ] {
            let reply = hub.set(&entry, given).await;
            assert_eq!(reply.code(), Some(Code::BadRequest));
            assert_eq!(reply.message(), Some(says));
            assert_eq!(hub.held(&entry), None);
            assert_eq!(hub.get(&entry).await.credentials(), None, "stored");
        }
    }

    #[tokio::test]
    async fn an_unsendable_single_key_is_refused_in_its_own_words() {
        let dir = tempfile::tempdir().unwrap();
        let (hub, _seeds) = file_hub(&dir);
        let reply = hub.set(&solo::PROVIDER_ID, single("s3cret\n")).await;
        assert_eq!(reply.code(), Some(Code::KeyUnsendable));
        assert_eq!(
            reply.message(),
            Some("the API key holds a character no provider's key holds, such as a line break")
        );
        assert_eq!(hub.held(&solo::PROVIDER_ID), None);
        assert_eq!(hub.get(&solo::PROVIDER_ID).await.credentials(), None);
    }

    #[test]
    fn a_stored_key_of_another_shape_is_left_out_at_start() {
        for (wrong, right, good) in [
            (alpaca::PROVIDER_ID, solo::PROVIDER_ID, single("s3cret")),
            (solo::PROVIDER_ID, alpaca::PROVIDER_ID, pair("AK1")),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let store = file_store(&dir);
            store.set(wrong.as_str(), &good).unwrap();
            store.set(right.as_str(), &good).unwrap();
            let (subscriber, logged) = log_capture();
            let (hub, _seeds) =
                datamancer::test_support::with_captured(subscriber, || file_hub(&dir));
            assert_eq!(hub.held(&wrong), None, "{wrong}");
            assert!(hub.held(&right).is_some(), "{right}");
            let logs = logged();
            assert!(
                logs.contains("another shape") && logs.contains(wrong.as_str()),
                "{logs}"
            );
            assert!(!logs.contains("s3cret"), "{logs}");
        }
    }

    #[cfg(feature = "scripted-provider")]
    #[tokio::test]
    async fn an_entry_that_takes_no_key_refuses_one() {
        let dir = tempfile::tempdir().unwrap();
        let id = crate::scripted::PROVIDER_ID;
        let (hub, _seeds) = file_hub(&dir);
        for given in [single("s3cret"), pair("AK1")] {
            let reply = hub.set(&id, given).await;
            assert_eq!(reply.code(), Some(Code::BadRequest));
            assert_eq!(
                reply.message(),
                Some(r#"provider "scripted" takes no credentials"#)
            );
        }
        assert_eq!(hub.held(&id), None);
        assert_eq!(hub.get(&id).await.credentials(), None, "stored");
    }

    #[test]
    fn giving_a_refused_single_key_again_wakes_the_provider() {
        let dir = tempfile::tempdir().unwrap();
        let (hub, seeds) = file_hub(&dir);
        let provider = solo_provider(&seeds);
        let key = BrokerageId::from_wire(&solo::PROVIDER_ID)
            .expect("solo")
            .key(&single("s3cret"))
            .expect("a key");
        hub.give(&key);
        assert_eq!(provider.given(), ["", "s3cret"]);
        hub.give(&key);
        assert_eq!(
            provider.given(),
            ["", "s3cret"],
            "a key that works is not given again"
        );
        hub.refusals(&solo::PROVIDER_ID)
            .expect("solo")
            .record_for_tests(key.identity(), datamancer_core::Timestamp(1));
        hub.give(&key);
        assert_eq!(
            provider.given(),
            ["", "s3cret", "s3cret"],
            "a refused key is tried again"
        );
    }

    #[test]
    fn entries_of_one_brokerage_share_its_key_type() {
        let ids = crate::config::compiled_provider_ids();
        for brokerage in brokerage::all() {
            let dir = tempfile::tempdir().unwrap();
            let (hub, _seeds) = file_hub(&dir);
            let key = [pair("AK1"), single("s3cret")]
                .iter()
                .find_map(|given| brokerage.key(given).ok())
                .expect("it takes one of the shapes");
            hub.give(&key);
            for id in &ids {
                assert_eq!(
                    hub.held(id).map(|held| held.identity),
                    brokerage.entries().contains(id).then(|| key.identity()),
                    "{id} given {:?}'s key",
                    brokerage.id()
                );
            }
        }
    }

    #[tokio::test]
    async fn a_seed_reaches_the_provider_built_for_its_entry() {
        let dir = tempfile::tempdir().unwrap();
        let (hub, sourced) = file_hub(&dir);
        let solo = crate::provider_entries::start(sourced, &ProviderConfig::default())
            .1
            .into_iter()
            .find(|seed| seed.id() == solo::PROVIDER_ID)
            .expect("solo's seed")
            .build();
        let instrument = datamancer::Instrument::from_static(solo::PROVIDER_ID, "X");
        let latest = || solo.latest(&instrument, datamancer::EventKind::Trade);
        assert!(latest().await.is_err(), "no key yet");
        assert!(hub.set(&solo::PROVIDER_ID, single("s3cret")).await.is_ok());
        assert!(latest().await.is_ok(), "the built provider was given it");
    }
}
