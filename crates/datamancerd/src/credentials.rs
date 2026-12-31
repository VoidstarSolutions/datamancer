//! The daemon-side credential broker: one store, one watch channel per
//! configured provider, stable-coded replies. Ops run off-actor (blocking
//! store I/O behind `spawn_blocking`) and are peer-cred gated same-uid.

use std::collections::HashMap;
use std::sync::Arc;

use datamancer::ProviderKey as _;
use datamancer::{AlpacaCredentials, CredentialsSource, KeyIdentity, ProviderId, Refusals};
use datamancer_credentials::{CredentialError, CredentialStore};
use datamancer_provider::ProviderCredentials;
use tokio::sync::watch;

use crate::config_hub::hosted;
use crate::control::{Code, Reply, outcome_unknown, refuse};
use crate::error::{DaemonError, Result};
use crate::key_check::KeyChecks;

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

/// Each configured provider's credential source.
type CredentialSources = HashMap<ProviderId, CredentialsSource<AlpacaCredentials>>;

/// The broker: the daemon-owned [`CredentialStore`] plus one watch sender per
/// configured provider (the hot-apply seam — providers hold the receivers).
pub(crate) struct CredentialHub {
    /// `None` on a hosted daemon, which opens no store: its launcher gives it
    /// its keys, kept on the watches alone.
    store: Option<Arc<CredentialStore>>,
    senders: HashMap<ProviderId, watch::Sender<Option<AlpacaCredentials>>>,
    /// Per-provider op serialization (same keys as `senders`). `set` and
    /// `clear` hold the provider's lock across the store write **and** the
    /// watch `send_replace`, so concurrent mutations for one provider can't
    /// interleave persist and apply (store ending on B while the live watch
    /// ends on A). `get` stays lock-free: it is a single atomic-enough store
    /// read and never touches the watch.
    locks: HashMap<ProviderId, tokio::sync::Mutex<()>>,
    /// Each brokerage's last decisive `check-credentials` check.
    checks: KeyChecks,
    /// Each provider's record of when its stream last refused each key, shared
    /// with the provider through its credential source.
    refusals: HashMap<ProviderId, Refusals>,
}

/// A store failure as a stable-coded reply. `CredentialError` messages carry
/// no secret material (a crate-level contract).
fn backend_error(e: &CredentialError) -> Reply {
    refuse(Code::CredentialBackendUnavailable, e.to_string())
}

/// `creds` if a check would send them, else `None` with a warning naming
/// `provider` and why (never the key): a stored key no check would send
/// starts its entry keyless rather than reaching a provider. Boot's own copy
/// of the rule `set-credentials` refuses by.
fn sendable_at_boot(provider: &ProviderId, creds: AlpacaCredentials) -> Option<AlpacaCredentials> {
    match datamancer::providers::key_check::unsendable(&creds) {
        None => Some(creds),
        Some(cause) => {
            tracing::warn!(
                provider = %provider,
                %cause,
                "a stored key no check would send was left out at start; provider starts \
                 unprovisioned"
            );
            None
        }
    }
}

/// A key an entry holds, without its secret: its public id and its
/// identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldKey {
    pub(crate) key_id: String,
    pub(crate) identity: KeyIdentity,
}

impl CredentialHub {
    /// One watch channel per provider id, seeded from the store: `Some` when
    /// it holds a key a check would send, else `None`, an entry it cannot
    /// read included. Returns the hub and the per-provider
    /// [`CredentialsSource`] map for `build_runtime`.
    ///
    /// Store reads here are blocking; this runs at boot (and in tests),
    /// before the async control surface exists.
    pub(crate) fn with_store(
        store: CredentialStore,
        provider_ids: &[ProviderId],
    ) -> (Self, CredentialSources) {
        Self::over(Some(store), provider_ids)
    }

    /// [`with_store`](Self::with_store), or with no store every watch seeded
    /// `None`.
    fn over(
        store: Option<CredentialStore>,
        provider_ids: &[ProviderId],
    ) -> (Self, CredentialSources) {
        let mut senders = HashMap::new();
        let mut locks = HashMap::new();
        let mut sources = HashMap::new();
        let mut refusals = HashMap::new();
        for id in provider_ids {
            locks.insert(id.clone(), tokio::sync::Mutex::new(()));
            let seed = match store.as_ref().map_or(Ok(None), |s| s.get(id.as_str())) {
                Ok(stored) => stored
                    .as_ref()
                    .and_then(|stored| {
                        AlpacaCredentials::from_credentials(stored).or_else(|| {
                            tracing::warn!(
                                provider = %id,
                                "the store holds credentials of another shape for this \
                                 provider; provider starts unprovisioned"
                            );
                            None
                        })
                    })
                    .and_then(|creds| sendable_at_boot(id, creds)),
                Err(e) => {
                    tracing::warn!(
                        provider = %id,
                        error = %e,
                        "credential store read failed at bootstrap; provider starts \
                         unprovisioned"
                    );
                    None
                }
            };
            let (tx, keys) = watch::channel(seed);
            let refused = Refusals::new();
            senders.insert(id.clone(), tx);
            sources.insert(
                id.clone(),
                CredentialsSource::Watch {
                    keys,
                    refusals: refused.clone(),
                },
            );
            refusals.insert(id.clone(), refused);
        }
        (
            Self {
                store: store.map(Arc::new),
                senders,
                locks,
                checks: KeyChecks::default(),
                refusals,
            },
            sources,
        )
    }

    /// Open the platform-default store and seed one watch channel per
    /// **compiled-in** provider (`all_ids`), so `set-credentials` works
    /// before a provider is enabled. The store is the only source: a
    /// provider with no usable entry parks until `set-credentials`, and each
    /// of the `configured` ones says in the log which way it started.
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
        all_ids: &[ProviderId],
        configured: &[ProviderId],
    ) -> Result<(Arc<Self>, CredentialSources)> {
        if hosted {
            tracing::info!("hosted start: waiting for the launcher's mode and keys");
            let (hub, sources) = Self::over(None, all_ids);
            return Ok((Arc::new(hub), sources));
        }
        let store = open().map_err(DaemonError::CredentialStore)?;
        tracing::info!(backend = store.backend_name(), "credential store opened");
        let (hub, sources) = Self::with_store(store, all_ids);
        hub.log_start(configured);
        Ok((Arc::new(hub), sources))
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
        self.senders.get(provider).and_then(|sender| {
            sender.borrow().as_ref().map(|key| HeldKey {
                key_id: key.key_id.clone(),
                identity: KeyIdentity::of(key),
            })
        })
    }

    /// The key `provider`'s watch was last given, secret and all, for a
    /// check that sends it; `None` when it holds none or is not a provider
    /// here. Never reads the store.
    pub(crate) fn held_credentials(&self, provider: &ProviderId) -> Option<AlpacaCredentials> {
        self.senders
            .get(provider)
            .and_then(|sender| sender.borrow().clone())
    }

    /// The record of when `provider`'s stream last refused each key; `None`
    /// when it is not a provider here.
    pub(crate) fn refusals(&self, provider: &ProviderId) -> Option<&Refusals> {
        self.refusals.get(provider)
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

    /// Put `key` on `provider`'s watch, stored nowhere. The key it already
    /// holds is given again only when the provider's stream refused it, so
    /// repeating a key never drops a working stream.
    pub(crate) fn give(&self, provider: &ProviderId, key: &AlpacaCredentials) {
        let identity = KeyIdentity::of(key);
        let refused = self
            .refusals(provider)
            .is_some_and(|refusals| refusals.refused_at(&identity).is_some());
        if let Some(sender) = self.senders.get(provider) {
            sender.send_if_modified(|held| {
                let same = held.as_ref().map(KeyIdentity::of) == Some(identity);
                if !same {
                    *held = Some(key.clone());
                }
                !same || refused
            });
        }
    }

    /// Take the key off `provider`'s watch, if it holds one.
    pub(crate) fn withdraw(&self, provider: &ProviderId) {
        if let Some(sender) = self.senders.get(provider) {
            sender.send_if_modified(|held| held.take().is_some());
        }
    }

    /// Store (create or rotate) credentials for `provider`, then hot-apply
    /// them on the provider's watch. Persist-then-apply: a store failure
    /// leaves the running provider untouched.
    pub(crate) async fn set(&self, provider: &ProviderId, creds: ProviderCredentials) -> Reply {
        let Some(store) = &self.store else {
            return hosted("set-credentials");
        };
        let Some(sender) = self.senders.get(provider) else {
            return unknown_provider(provider);
        };
        let Some(alpaca) = AlpacaCredentials::from_credentials(&creds) else {
            return refuse(
                Code::BadRequest,
                format!(
                    "provider {:?} takes an api_key_pair credential",
                    provider.as_str()
                ),
            );
        };
        if let Some(cause) = datamancer::providers::key_check::unsendable(&alpaca) {
            return refuse(Code::KeyUnsendable, cause.to_string());
        }
        self.persist_then_apply(
            provider,
            store,
            sender,
            move |store, id| store.set(id, &creds),
            Some(alpaca),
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
        if !self.senders.contains_key(provider) {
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
        let Some(sender) = self.senders.get(provider) else {
            return unknown_provider(provider);
        };
        self.persist_then_apply(
            provider,
            store,
            sender,
            CredentialStore::clear,
            None,
            "stored credentials cleared and withdrawn from the running provider",
        )
        .await
    }

    /// The persist-then-apply step `set` and `clear` share: under the
    /// provider's lock, run `persist` on the store off-actor and, only once
    /// it succeeds, send `apply` on the provider's watch. The lock spans both
    /// halves so concurrent mutations for one provider cannot leave the store
    /// on one value and the live watch on another. When the store's task ends
    /// without a result, whether it wrote is not known: nothing is sent on the
    /// watch, and the refusal is [`outcome_unknown`].
    async fn persist_then_apply(
        &self,
        provider: &ProviderId,
        store: &Arc<CredentialStore>,
        sender: &watch::Sender<Option<AlpacaCredentials>>,
        persist: impl FnOnce(&CredentialStore, &str) -> std::result::Result<(), CredentialError>
        + Send
        + 'static,
        apply: Option<AlpacaCredentials>,
        applied: &'static str,
    ) -> Reply {
        let _op_guard = self.locks[provider].lock().await;
        let store = Arc::clone(store);
        let id = provider.clone();
        match tokio::task::spawn_blocking(move || persist(&store, id.as_str())).await {
            Ok(Ok(())) => {
                sender.send_replace(apply);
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
mod tests {
    use super::*;
    use datamancer::providers::alpaca;
    use datamancer_provider::{ProviderCredentials, Secret};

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

    /// A hub for alpaca alone over a file store in `dir`.
    fn file_hub(dir: &tempfile::TempDir) -> (CredentialHub, CredentialSources) {
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.path().join("c.json")),
        ));
        CredentialHub::with_store(store, &[alpaca::PROVIDER_ID])
    }

    #[tokio::test]
    async fn hub_set_hot_applies_and_get_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let (hub, sources) = file_hub(&dir);
        // Watch seeded None: nothing is stored yet.
        let src = sources.get(&alpaca::PROVIDER_ID).unwrap().clone();
        let mut rx = match &src {
            datamancer::CredentialsSource::Watch { keys, .. } => keys.clone(),
            other => panic!("expected Watch source, got {other:?}"),
        };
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
        let (hub, sources) = CredentialHub::with_store(store, &[alpaca::PROVIDER_ID]);
        let datamancer::CredentialsSource::Watch { keys: mut rx, .. } =
            sources[&alpaca::PROVIDER_ID].clone()
        else {
            panic!("expected a Watch source");
        };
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
        let datamancer::CredentialsSource::Watch { keys: rx, .. } =
            sources[&alpaca::PROVIDER_ID].clone()
        else {
            panic!("expected a Watch source");
        };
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
        datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.path().join("c.json")),
        ))
        .set(
            alpaca::PROVIDER_ID.as_str(),
            &ProviderCredentials::ApiKeyPair {
                key_id: "AKID".to_string(),
                secret: Secret::new("s3cret\n".to_string()),
            },
        )
        .unwrap();
        let (_hub, sources) = file_hub(&dir);
        let datamancer::CredentialsSource::Watch { keys: rx, .. } =
            sources[&alpaca::PROVIDER_ID].clone()
        else {
            panic!("expected a Watch source");
        };
        assert!(rx.borrow().is_none(), "no provider is given the key");
    }

    /// A subscriber for [`with_captured`](datamancer::test_support::with_captured)
    /// and a reader of what it was given.
    fn log_capture() -> (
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
        let store_error = datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.path().join("c.json")),
        ))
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
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.path().join("c.json")),
        ));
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
            let (hub, _sources) = CredentialHub::with_store(store, &[alpaca::PROVIDER_ID]);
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
}
