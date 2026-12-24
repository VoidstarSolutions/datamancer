//! The daemon-side credential broker: one store, one watch channel per
//! configured provider, stable-coded replies. Ops run off-actor (blocking
//! store I/O behind `spawn_blocking`) and are peer-cred gated same-uid.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use datamancer::providers::AccountType;
use datamancer::{AlpacaCredentials, CredentialsSource, KeyIdentity, ProviderId, Refusals};
use datamancer_credentials::{CredentialError, CredentialStore};
use datamancer_provider::ProviderCredentials;
use tokio::sync::watch;

use crate::control::{Code, Reply, refuse};
use crate::error::{DaemonError, Result};
use crate::key_check::KeyChecks;

/// Whether a control connection's peer is the daemon's owner: the one
/// decision behind the credential, config-mutation and `shutdown` ops. Its
/// field is private, so every `Peer` comes from a constructor that names the
/// check it ran.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Peer {
    owner: bool,
}

impl Peer {
    /// The peer of a Unix control connection: the owner only when its uid is
    /// the daemon's own. A second check behind the owner-only socket (see
    /// "Control transport" in the crate README).
    /// Unreadable peer credentials are not the owner, never defaulted.
    #[cfg(unix)]
    pub(crate) fn of_uid(peer_uid: Option<u32>, own_euid: u32) -> Self {
        Self {
            owner: peer_uid == Some(own_euid),
        }
    }

    /// The peer of a Windows control connection: always the owner, since the
    /// owner-only pipe DACL admits no one else at connect (see
    /// `crate::win_control`).
    #[cfg(windows)]
    pub(crate) fn of_owner_only_pipe() -> Self {
        Self { owner: true }
    }

    /// The daemon's owner, for tests that need one without a transport.
    #[cfg(test)]
    pub(crate) fn owner() -> Self {
        Self { owner: true }
    }

    /// A peer other than the owner, for tests.
    #[cfg(test)]
    pub(crate) fn other() -> Self {
        Self { owner: false }
    }

    /// Whether the peer is the daemon's owner.
    pub(crate) fn is_owner(self) -> bool {
        self.owner
    }
}

/// The broker: the daemon-owned [`CredentialStore`] plus one watch sender per
/// configured provider (the hot-apply seam — providers hold the receivers).
pub(crate) struct CredentialHub {
    store: Arc<CredentialStore>,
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

/// The deprecated env-var fallback pair for an account type. Reads values;
/// logs only the provider and variable *names*, never values.
fn env_credentials(account_type: AccountType) -> Option<AlpacaCredentials> {
    let (key_var, secret_var) = match account_type {
        AccountType::Paper => ("ALPACA_PAPER_API_KEY_ID", "ALPACA_PAPER_API_SECRET_KEY"),
        AccountType::Live => ("ALPACA_LIVE_API_KEY_ID", "ALPACA_LIVE_API_SECRET_KEY"),
    };
    match (std::env::var(key_var), std::env::var(secret_var)) {
        (Ok(key_id), Ok(secret)) => Some(AlpacaCredentials {
            key_id,
            secret: datamancer_provider::Secret::new(secret),
        }),
        _ => None,
    }
}

/// `creds` if a check would send them, else `None` with a warning naming
/// `provider`, where the key came `from` and why (never the key): a key no
/// check would send starts its entry keyless rather than reaching a
/// provider. Boot's own copy of the rule `set-credentials` refuses by.
fn sendable_at_boot(
    provider: &ProviderId,
    from: &str,
    creds: AlpacaCredentials,
) -> Option<AlpacaCredentials> {
    match datamancer::providers::alpaca::unsendable(&creds) {
        None => Some(creds),
        Some(cause) => {
            tracing::warn!(
                provider = %provider,
                from,
                %cause,
                "a key no check would send was left out at start; provider starts unprovisioned"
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
    /// [`Self::from_store`] without the ids the store held, for tests.
    #[cfg(test)]
    pub(crate) fn with_store(
        store: CredentialStore,
        provider_ids: &[ProviderId],
    ) -> (Self, HashMap<ProviderId, CredentialsSource>) {
        let (hub, sources, _in_store) = Self::from_store(store, provider_ids);
        (hub, sources)
    }

    /// The env-free constructor: one watch channel per provider id, seeded
    /// from the store (`Some` when stored, else `None`). Returns the hub, the
    /// per-provider [`CredentialsSource`] map for `build_runtime`, and the ids
    /// the store held an entry for, whether or not that entry seeded its
    /// watch. An entry the store could not read counts as held: it may be
    /// there.
    ///
    /// Store reads here are blocking; this runs at boot (and in tests),
    /// before the async control surface exists.
    fn from_store(
        store: CredentialStore,
        provider_ids: &[ProviderId],
    ) -> (
        Self,
        HashMap<ProviderId, CredentialsSource>,
        HashSet<ProviderId>,
    ) {
        let mut in_store = HashSet::new();
        let mut senders = HashMap::new();
        let mut locks = HashMap::new();
        let mut sources = HashMap::new();
        let mut refusals = HashMap::new();
        for id in provider_ids {
            locks.insert(id.clone(), tokio::sync::Mutex::new(()));
            let seed = match store.get(id.as_str()) {
                Ok(stored) => stored
                    .inspect(|_| {
                        in_store.insert(id.clone());
                    })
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
                    .and_then(|creds| sendable_at_boot(id, "the store", creds)),
                Err(e) => {
                    in_store.insert(id.clone());
                    tracing::warn!(
                        provider = %id,
                        error = %e,
                        "credential store read failed at bootstrap; provider starts \
                         unprovisioned and the deprecated environment pair is not read in \
                         its place"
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
                store: Arc::new(store),
                senders,
                locks,
                checks: KeyChecks::default(),
                refusals,
            },
            sources,
            in_store,
        )
    }

    /// Open the platform-default store and seed one watch channel per
    /// **compiled-in** provider (`all_ids`) — so `set-credentials` works
    /// before a provider is enabled — then apply the deprecated env-var
    /// fallback only to providers with a config section (`env_fallback`):
    /// stored credentials win, even a key no check would send, which is left
    /// out, and even an entry that cannot be read; else the provider's
    /// env-var pair (deprecated — warns); else `None` (the provider parks
    /// until `set-credentials`).
    ///
    /// # Errors
    ///
    /// [`DaemonError::CredentialStore`] when no backend is available.
    pub(crate) fn bootstrap(
        all_ids: &[ProviderId],
        env_fallback: &[(ProviderId, AccountType)],
    ) -> Result<(Arc<Self>, HashMap<ProviderId, CredentialsSource>)> {
        let store = CredentialStore::open_default().map_err(DaemonError::CredentialStore)?;
        tracing::info!(backend = store.backend_name(), "credential store opened");
        let (hub, sources, in_store) = Self::from_store(store, all_ids);
        hub.fall_back_to_env(&in_store, env_fallback, env_credentials);
        Ok((Arc::new(hub), sources))
    }

    /// The deprecated env-var fallback, for each provider in `env_fallback`
    /// whose entry the store neither held nor failed to read (`in_store`):
    /// the pair `env` reads for its account type, if a check would send it.
    fn fall_back_to_env(
        &self,
        in_store: &HashSet<ProviderId>,
        env_fallback: &[(ProviderId, AccountType)],
        env: impl Fn(AccountType) -> Option<AlpacaCredentials>,
    ) {
        for (id, account_type) in env_fallback {
            let Some(sender) = self.senders.get(id) else {
                continue;
            };
            if in_store.contains(id) {
                if sender.borrow().is_some() {
                    tracing::info!(provider = %id, "credentials loaded from the store");
                }
                continue;
            }
            if let Some(env) = env(*account_type)
                .and_then(|creds| sendable_at_boot(id, "environment variables", creds))
            {
                tracing::warn!(
                    provider = %id,
                    "credentials loaded from environment variables (deprecated); provision via \
                     set-credentials — env fallback will be removed once the broker is proven"
                );
                sender.send_replace(Some(env));
            } else {
                tracing::warn!(
                    provider = %id,
                    "no credentials at start (store empty, env unset or left out); provider parks \
                     until set-credentials — subscribes will fail until then"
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
    pub(crate) fn backend_name(&self) -> &'static str {
        self.store.backend_name()
    }

    /// Store (create or rotate) credentials for `provider`, then hot-apply
    /// them on the provider's watch. Persist-then-apply: a store failure
    /// leaves the running provider untouched.
    pub(crate) async fn set(&self, provider: &ProviderId, creds: ProviderCredentials) -> Reply {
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
        if let Some(cause) = datamancer::providers::alpaca::unsendable(&alpaca) {
            return refuse(Code::KeyUnsendable, cause.to_string());
        }
        self.persist_then_apply(
            provider,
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
        if !self.senders.contains_key(provider) {
            return unknown_provider(provider);
        }
        let store = Arc::clone(&self.store);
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
        let Some(sender) = self.senders.get(provider) else {
            return unknown_provider(provider);
        };
        self.persist_then_apply(
            provider,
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
    /// on one value and the live watch on another.
    async fn persist_then_apply(
        &self,
        provider: &ProviderId,
        sender: &watch::Sender<Option<AlpacaCredentials>>,
        persist: impl FnOnce(&CredentialStore, &str) -> std::result::Result<(), CredentialError>
        + Send
        + 'static,
        apply: Option<AlpacaCredentials>,
        applied: &'static str,
    ) -> Reply {
        let _op_guard = self.locks[provider].lock().await;
        let store = Arc::clone(&self.store);
        let id = provider.clone();
        match tokio::task::spawn_blocking(move || persist(&store, id.as_str())).await {
            Ok(Ok(())) => {
                sender.send_replace(apply);
                tracing::info!(%provider, "{applied}");
                Reply::ok()
            }
            Ok(Err(e)) => backend_error(&e),
            Err(e) => refuse(Code::Internal, format!("credential task failed: {e}")),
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
    }

    /// A hub for alpaca alone over a file store in `dir`.
    fn file_hub(
        dir: &tempfile::TempDir,
    ) -> (CredentialHub, HashMap<ProviderId, CredentialsSource>) {
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.path().join("c.json")),
        ));
        CredentialHub::with_store(store, &[alpaca::PROVIDER_ID])
    }

    #[tokio::test]
    async fn hub_set_hot_applies_and_get_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let (hub, sources) = file_hub(&dir);
        // Watch seeded None (no stored creds; `with_store` never reads env).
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

    /// A stored key no check would send is the store's entry all the same:
    /// the deprecated env pair does not stand in for it.
    #[test]
    fn a_stored_key_no_check_would_send_lets_no_env_pair_in() {
        let dir = tempfile::tempdir().unwrap();
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.path().join("c.json")),
        ));
        store
            .set(
                alpaca::PROVIDER_ID.as_str(),
                &ProviderCredentials::ApiKeyPair {
                    key_id: "AKID".to_string(),
                    secret: Secret::new("s3cret\n".to_string()),
                },
            )
            .unwrap();
        let (hub, _sources, in_store) = CredentialHub::from_store(store, &[alpaca::PROVIDER_ID]);
        hub.fall_back_to_env(
            &in_store,
            &[(alpaca::PROVIDER_ID, AccountType::Paper)],
            |_| {
                Some(AlpacaCredentials {
                    key_id: "ENVKEY".to_string(),
                    secret: Secret::new("envsecret".to_string()),
                })
            },
        );
        assert_eq!(
            hub.held(&alpaca::PROVIDER_ID).map(|key| key.key_id),
            None,
            "the entry starts unprovisioned"
        );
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

    /// An entry the store cannot read may be there: the deprecated env pair
    /// does not stand in for it.
    #[test]
    fn an_unreadable_store_entry_lets_no_env_pair_in() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("c.json"), "not json").unwrap();
        let store = datamancer_credentials::CredentialStore::with_backend(Box::new(
            datamancer_credentials::FileBackend::new(dir.path().join("c.json")),
        ));
        let (subscriber, logged) = log_capture();
        let hub = datamancer::test_support::with_captured(subscriber, || {
            let (hub, _sources, in_store) =
                CredentialHub::from_store(store, &[alpaca::PROVIDER_ID]);
            hub.fall_back_to_env(
                &in_store,
                &[(alpaca::PROVIDER_ID, AccountType::Paper)],
                |_| {
                    Some(AlpacaCredentials {
                        key_id: "ENVKEY".to_string(),
                        secret: Secret::new("envsecret".to_string()),
                    })
                },
            );
            hub
        });
        assert_eq!(hub.held(&alpaca::PROVIDER_ID), None);
        let logs = logged();
        let failed: Vec<_> = logs
            .lines()
            .filter(|line| line.contains("credential store read failed"))
            .collect();
        assert_eq!(failed.len(), 1, "{logs}");
        assert!(failed[0].contains("WARN"), "{logs}");
        assert!(
            !logs.contains("environment variables (deprecated)"),
            "{logs}"
        );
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
            let (hub, _sources, in_store) =
                CredentialHub::from_store(store, &[alpaca::PROVIDER_ID]);
            hub.fall_back_to_env(
                &in_store,
                &[(alpaca::PROVIDER_ID, AccountType::Paper)],
                |_| None,
            );
            hub
        });
        assert!(hub.held(&alpaca::PROVIDER_ID).is_none());
        let logs = logged();
        assert!(
            logs.contains("unprovisioned") || logs.contains("no credentials at start"),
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
