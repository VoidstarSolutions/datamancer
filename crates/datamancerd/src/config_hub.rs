//! The daemon-side config service: the authoritative in-memory [`Config`],
//! the config file, and one settings watch per compiled-in provider.
//! Mutating ops follow the credential hub's discipline — one hub lock
//! serializes validate → **persist** → **apply**, so a store failure leaves
//! the running daemon untouched and concurrent writers can never tear the
//! file or leave the file and the live watches on different values.

use std::path::PathBuf;
use std::sync::Arc;

use datamancer::ProviderId;

use crate::config::Config;
use crate::config_class::restart_divergence;
use crate::control::{Code, Reply, refuse};
use crate::error::Result;
use crate::provider_entries::{ProviderSeeds, SettingsSlot, find, start};

struct HubState {
    /// The authoritative current config (starts as the boot config; every
    /// accepted mutation updates it in the same critical section as the
    /// persist + apply).
    current: Config,
}

pub(crate) struct ConfigHub {
    path: PathBuf,
    /// Boot-applied config: `restart_divergence(&boot, &current)` non-empty ⇒
    /// restart required.
    boot: Config,
    state: tokio::sync::Mutex<HubState>,
    /// One settings watch per compiled-in provider, in list order.
    slots: Vec<Box<dyn SettingsSlot>>,
}

impl ConfigHub {
    /// Seed one settings watch per compiled-in provider from the boot
    /// config (section present => enabled, absent => disabled) and return
    /// the seeds for `build_runtime`.
    pub(crate) fn bootstrap(config: Config, path: PathBuf) -> (Arc<Self>, ProviderSeeds) {
        let (slots, seeds) = start(&config.provider);
        let hub = Self {
            path,
            boot: config.clone(),
            state: tokio::sync::Mutex::new(HubState { current: config }),
            slots,
        };
        (Arc::new(hub), seeds)
    }

    /// The `Debug` of the provider's watch value (tests only).
    #[cfg(test)]
    pub(crate) fn slot_applied(&self, id: &ProviderId) -> Option<String> {
        self.slots
            .iter()
            .find(|s| s.id() == *id)
            .map(|s| s.applied())
    }

    /// Whether the provider's watch woke its receivers since the last call
    /// (tests only). Panics on an id with no slot.
    #[cfg(test)]
    pub(crate) fn slot_woke(&self, id: &ProviderId) -> bool {
        self.slots
            .iter()
            .find(|s| s.id() == *id)
            .unwrap_or_else(|| panic!("no slot for {id}"))
            .woke()
    }

    /// The config file this hub writes.
    #[cfg(feature = "web-ui")]
    pub(crate) fn path(&self) -> &std::path::Path {
        &self.path
    }

    /// The authoritative current config (clones under the lock).
    #[cfg(any(test, feature = "web-ui"))]
    pub(crate) async fn current(&self) -> Config {
        self.state.lock().await.current.clone()
    }

    /// The current config as JSON plus whether it takes a restart to fully
    /// apply: a Cold field differs from boot, or an `always_on` startup
    /// session skipped at boot has its provider enabled and stays unopened.
    ///
    /// `get-config` is deliberately ungated (same posture as `snapshot`), so
    /// the config goes out as a
    /// [`RedactedConfig`](crate::config::RedactedConfig) — this reply must
    /// never let the real token leave the process. Round-trip safety: the only
    /// mutating ops that accept a client-supplied config
    /// (`configure-provider`/`remove-provider`) touch only `provider.*`
    /// sections, so a client that echoes this redacted config back through
    /// those ops can never persist the placeholder in place of the token.
    pub(crate) async fn get_config(&self) -> Reply {
        let state = self.state.lock().await;
        let restart_required = !restart_divergence(&self.boot, &state.current).is_empty();
        state
            .current
            .clone()
            .redacted()
            .into_reply(restart_required)
    }

    /// Run `write`, one of the hub's writes, in a task of its own and await
    /// it. A write holds the hub's lock from its read of `current` to its
    /// apply; were it polled by its caller, dropping the caller (a client that
    /// disconnects) while the file is written would leave the file new and
    /// `current` and the watches old. In its own task it runs to the end.
    ///
    /// # Errors
    ///
    /// The task's [`JoinError`](tokio::task::JoinError) when it panicked.
    async fn to_the_end<T, F>(
        self: &Arc<Self>,
        write: impl FnOnce(Arc<Self>) -> F,
    ) -> std::result::Result<T, tokio::task::JoinError>
    where
        F: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        tokio::spawn(write(Arc::clone(self))).await
    }

    /// Enable or re-configure a provider: validate → persist → apply, run to
    /// the end once started.
    pub(crate) async fn configure_provider(
        self: &Arc<Self>,
        provider: &ProviderId,
        settings: serde_json::Value,
    ) -> Reply {
        let provider = provider.clone();
        self.to_the_end(|hub| async move { hub.configure_now(&provider, settings).await })
            .await
            .unwrap_or_else(|e| write_failed(&e))
    }

    async fn configure_now(&self, provider: &ProviderId, settings: serde_json::Value) -> Reply {
        // An omitted/null settings payload means "defaults".
        let settings = if settings.is_null() {
            serde_json::Value::Object(serde_json::Map::new())
        } else {
            settings
        };
        let mut state = self.state.lock().await;
        let mut candidate = state.current.clone();
        let Some(entry) = find(&candidate.provider, provider) else {
            return unknown_provider(provider);
        };
        if let Err(e) = entry.set_from_json(&mut candidate.provider, settings) {
            return settings_error(&e);
        }
        match self.persist(&mut state, candidate).await {
            Ok(()) => {
                self.apply(&state.current);
                tracing::info!(%provider, "provider configured and hot-applied");
                self.applied(&state.current)
            }
            Err(reply) => reply,
        }
    }

    /// Disable a provider (remove its section; stored credentials are
    /// untouched — re-enabling reuses them), run to the end once started.
    pub(crate) async fn remove_provider(self: &Arc<Self>, provider: &ProviderId) -> Reply {
        let provider = provider.clone();
        self.to_the_end(|hub| async move { hub.remove_now(&provider).await })
            .await
            .unwrap_or_else(|e| write_failed(&e))
    }

    async fn remove_now(&self, provider: &ProviderId) -> Reply {
        let mut state = self.state.lock().await;
        let mut candidate = state.current.clone();
        let Some(entry) = find(&candidate.provider, provider) else {
            return unknown_provider(provider);
        };
        entry.clear(&mut candidate.provider);
        match self.persist(&mut state, candidate).await {
            Ok(()) => {
                self.apply(&state.current);
                tracing::info!(%provider, "provider disabled");
                self.applied(&state.current)
            }
            Err(reply) => reply,
        }
    }

    /// The reply to a provider op that applied `current`: `restart_required`
    /// exactly when `get-config` reports it for `current`, else `live`.
    fn applied(&self, current: &Config) -> Reply {
        if restart_divergence(&self.boot, current).is_empty() {
            Reply::applied_live()
        } else {
            Reply::applied_restart_required()
        }
    }

    /// Replace the whole config (the web UI's PUT path), run to the end once
    /// started. Hot provider changes apply live; returns whether the config
    /// now takes a restart to fully apply, by the rule `get-config` reports.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigInvalid`](crate::error::DaemonError::ConfigInvalid)
    /// for a config that fails validation, else an I/O-shaped
    /// [`DaemonError`](crate::error::DaemonError) (the write's task panicked
    /// among them).
    #[cfg(any(test, feature = "web-ui"))]
    pub(crate) async fn apply_full(self: &Arc<Self>, new: Config) -> Result<bool> {
        self.to_the_end(|hub| async move { hub.apply_full_now(new).await })
            .await
            .map_err(|e| {
                crate::error::DaemonError::Io(std::io::Error::other(format!(
                    "config task failed: {e}"
                )))
            })?
    }

    #[cfg(any(test, feature = "web-ui"))]
    async fn apply_full_now(&self, new: Config) -> Result<bool> {
        let mut state = self.state.lock().await;
        self.save_to_disk(&new).await?;
        state.current = new;
        self.apply(&state.current);
        Ok(!restart_divergence(&self.boot, &state.current).is_empty())
    }

    /// Atomically persist `candidate` to the config file, off the shared
    /// runtime (small-file blocking I/O). Does not touch `state` — callers
    /// commit it themselves once this returns `Ok`. A join failure (the
    /// blocking task panicked or was cancelled) is an I/O-shaped failure of
    /// ours, not a validation rejection of the caller's config, so it maps to
    /// [`DaemonError::Io`](crate::error::DaemonError::Io) rather than
    /// [`DaemonError::ConfigInvalid`](crate::error::DaemonError::ConfigInvalid).
    async fn save_to_disk(&self, candidate: &Config) -> Result<()> {
        let path = self.path.clone();
        let to_write = candidate.clone();
        tokio::task::spawn_blocking(move || to_write.save(&path))
            .await
            .map_err(|e| {
                crate::error::DaemonError::Io(std::io::Error::other(format!(
                    "config task failed: {e}"
                )))
            })?
    }

    /// Validate + atomically persist `candidate`; commit it to `state`
    /// only on success. Persist-then-apply: callers apply after this
    /// returns `Ok`. Maps `Config::save`'s failure kind, not its message
    /// text: a validation failure (`DaemonError::ConfigInvalid`) is the
    /// caller's fault (`BAD_REQUEST`); a serialize/I-O failure is ours
    /// (`INTERNAL`).
    async fn persist(
        &self,
        state: &mut tokio::sync::MutexGuard<'_, HubState>,
        candidate: Config,
    ) -> std::result::Result<(), Reply> {
        match self.save_to_disk(&candidate).await {
            Ok(()) => {
                state.current = candidate;
                Ok(())
            }
            Err(e @ crate::error::DaemonError::ConfigInvalid(_)) => {
                Err(refuse(Code::BadRequest, e.client_message()))
            }
            Err(e) => Err(refuse(
                Code::Internal,
                format!("config persist failed: {}", e.client_message()),
            )),
        }
    }

    /// Push the current provider sections onto the settings watches; each
    /// slot pushes only a changed value (see `SettingsSlot::apply`).
    fn apply(&self, current: &Config) {
        for slot in &self.slots {
            slot.apply(&current.provider);
        }
    }
}

/// Map a settings-payload deserialization failure to a stable code:
/// unknown keys are the operator-contract `unknown_config_field`; anything
/// else (bad enum value, wrong type) is `bad_request`.
fn settings_error(e: &serde_json::Error) -> Reply {
    let msg = e.to_string();
    if msg.contains("unknown field") {
        refuse(Code::UnknownConfigField, msg)
    } else {
        refuse(Code::BadRequest, format!("invalid settings: {msg}"))
    }
}

/// The reply to a provider op whose write task panicked.
fn write_failed(e: &tokio::task::JoinError) -> Reply {
    refuse(Code::Internal, format!("config write failed: {e}"))
}

fn unknown_provider(provider: &ProviderId) -> Reply {
    refuse(
        Code::UnknownProvider,
        format!("no compiled-in provider {:?}", provider.as_str()),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AlpacaSection, Config, REDACTED_SECRET};
    use datamancer::providers::{
        AccountType, AlpacaHistoryFeed, AlpacaSettings, alpaca, alpaca_crypto,
    };
    use datamancer_client::protocol::uds::Applied;

    fn hub_with(toml: &str) -> (std::sync::Arc<ConfigHub>, ProviderSeeds, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let config = Config::parse(toml).expect("parse");
        config.save(&path).expect("seed file");
        let (hub, seeds) = ConfigHub::bootstrap(config, path);
        (hub, seeds, dir)
    }

    /// Provider settings that are a JSON array are not settings: a struct
    /// would take them by position (#237).
    #[tokio::test]
    async fn configure_provider_refuses_settings_that_are_an_array() {
        let (hub, _seeds, dir) = hub_with("[provider]\n");
        for settings in [
            serde_json::json!(["live"]),
            serde_json::json!([]),
            serde_json::json!([{}]),
        ] {
            let reply = hub
                .configure_provider(&alpaca::PROVIDER_ID, settings.clone())
                .await;
            assert_eq!(
                reply.code(),
                Some(Code::BadRequest),
                "{settings}: {reply:?}"
            );
            assert_eq!(alpaca_applied(&hub), "None", "{settings}: must not apply");
            let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
            assert!(
                on_disk.provider.alpaca.is_none(),
                "{settings}: must not persist"
            );
        }
    }

    /// Wait (up to two seconds) for the config file to differ from `before`.
    async fn file_changed_from(path: &std::path::Path, before: &str) -> bool {
        for _ in 0..200 {
            if std::fs::read_to_string(path).unwrap() != before {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        false
    }

    /// A provider op whose caller goes away while the file is being written
    /// still leaves the file and the running config agreeing (#236).
    #[tokio::test]
    async fn a_configure_dropped_mid_write_leaves_file_and_running_config_agreeing() {
        let (hub, _seeds, dir) = hub_with("[provider]\n");
        let path = dir.path().join("config.toml");
        let before = std::fs::read_to_string(&path).unwrap();
        let id = alpaca::PROVIDER_ID;
        let mut op =
            Box::pin(hub.configure_provider(&id, serde_json::json!({"account_type": "live"})));
        // One poll runs the op up to the file write, which it then awaits.
        let first = tokio::time::timeout(std::time::Duration::ZERO, &mut op).await;
        assert!(
            first.is_err(),
            "the op finished in one poll; nothing to drop"
        );
        drop(op);
        assert!(
            file_changed_from(&path, &before).await,
            "the write never landed"
        );
        // Let a committing task (if any) finish.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let on_disk = Config::load(&path).expect("reload");
        assert_eq!(
            hub.current().await,
            on_disk,
            "file and running config differ"
        );
        assert_ne!(
            alpaca_applied(&hub),
            "None",
            "the file's provider is not applied"
        );
    }

    /// The same for a whole-config save (the web path).
    #[tokio::test]
    async fn a_full_save_dropped_mid_write_leaves_file_and_running_config_agreeing() {
        let (hub, _seeds, dir) = hub_with("[provider]\n");
        let path = dir.path().join("config.toml");
        let before = std::fs::read_to_string(&path).unwrap();
        let mut new = hub.current().await;
        new.provider.alpaca = Some(AlpacaSection {
            account_type: crate::config::AccountTypeCfg::Live,
            history_feed: None,
        });
        let mut save = Box::pin(hub.apply_full(new));
        let first = tokio::time::timeout(std::time::Duration::ZERO, &mut save).await;
        assert!(
            first.is_err(),
            "the save finished in one poll; nothing to drop"
        );
        drop(save);
        assert!(
            file_changed_from(&path, &before).await,
            "the write never landed"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let on_disk = Config::load(&path).expect("reload");
        assert_eq!(
            hub.current().await,
            on_disk,
            "file and running config differ"
        );
        assert_ne!(
            alpaca_applied(&hub),
            "None",
            "the file's provider is not applied"
        );
    }

    /// The `Debug` the slot observation reports for these Alpaca settings.
    fn alpaca_shown(account_type: AccountType, history_feed: Option<AlpacaHistoryFeed>) -> String {
        format!(
            "{:?}",
            Some(AlpacaSettings {
                account_type,
                history_feed,
            })
        )
    }

    fn alpaca_applied(hub: &ConfigHub) -> String {
        hub.slot_applied(&alpaca::PROVIDER_ID).unwrap()
    }

    #[tokio::test]
    async fn every_listed_provider_is_reached_by_configure_apply_and_remove() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        for id in crate::config::compiled_provider_ids() {
            assert!(!hub.slot_woke(&id), "{id}: nothing pushed yet");
            let reply = hub.configure_provider(&id, serde_json::Value::Null).await;
            assert!(reply.is_ok(), "{id}: {reply:?}");
            assert!(hub.slot_woke(&id), "{id}: configure must push");
            assert_ne!(hub.slot_applied(&id).as_deref(), Some("None"), "{id}");
            assert!(hub.current().await.provider_ids().contains(&id), "{id}");

            let reply = hub
                .configure_provider(&id, serde_json::json!({"no_such_key": 1}))
                .await;
            assert_eq!(
                reply.code(),
                Some(Code::UnknownConfigField),
                "{id}: {reply:?}"
            );
            assert!(!hub.slot_woke(&id), "{id}: a refused payload must not push");

            let reply = hub.remove_provider(&id).await;
            assert!(reply.is_ok(), "{id}: {reply:?}");
            assert_eq!(hub.slot_applied(&id).as_deref(), Some("None"), "{id}");
            assert!(!hub.current().await.provider_ids().contains(&id), "{id}");
        }
    }

    #[tokio::test]
    async fn boot_seeds_watches_from_sections() {
        let (hub, _seeds, _dir) = hub_with("[provider.alpaca]\naccount_type = \"live\"\n");
        assert_eq!(alpaca_applied(&hub), alpaca_shown(AccountType::Live, None));
        // Unconfigured provider: constructed but disabled.
        assert_eq!(
            hub.slot_applied(&alpaca_crypto::PROVIDER_ID).as_deref(),
            Some("None")
        );
    }

    /// `history_feed` is a `provider.*` field, so it is Hot: `configure-provider`
    /// lands it on the running provider's settings watch without a restart.
    #[tokio::test]
    async fn configure_provider_hot_applies_the_history_feed() {
        let (hub, _seeds, _dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        assert_eq!(alpaca_applied(&hub), alpaca_shown(AccountType::Paper, None));
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper", "history_feed": "iex"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(
            alpaca_applied(&hub),
            alpaca_shown(AccountType::Paper, Some(AlpacaHistoryFeed::Iex))
        );
        // Omitting it again returns to the default rule.
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(alpaca_applied(&hub), alpaca_shown(AccountType::Paper, None));
    }

    #[tokio::test]
    async fn configure_provider_persists_then_applies() {
        let (hub, _seeds, dir) = hub_with("[provider]\n");
        assert_eq!(alpaca_applied(&hub), "None");
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "live"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::Live));
        // Applied live on the watch:
        assert_eq!(alpaca_applied(&hub), alpaca_shown(AccountType::Live, None));
        // Persisted atomically:
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert!(on_disk.provider.alpaca.is_some());
    }

    const SKIPPED_ANCHOR: &str = r#"
[provider]

[[startup_session]]
provider = "alpaca"
symbol = "AAPL"
kind = "trade"
always_on = true
"#;

    #[tokio::test]
    async fn enabling_a_provider_with_a_skipped_anchor_answers_restart_required() {
        let (hub, _seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::RestartRequired));
        assert_ne!(
            alpaca_applied(&hub),
            "None",
            "the provider still applies live"
        );
        assert_eq!(hub.get_config().await.restart_required(), Some(true));
    }

    #[tokio::test]
    async fn a_provider_with_no_skipped_anchor_answers_applied_live() {
        let (hub, _seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        let reply = hub
            .configure_provider(
                &alpaca_crypto::PROVIDER_ID,
                serde_json::json!({"account_type": "paper", "venue": "us"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::Live));
        assert_eq!(hub.get_config().await.restart_required(), Some(false));
    }

    #[tokio::test]
    async fn remove_provider_answers_restart_required_while_a_skipped_anchor_waits() {
        let (hub, _seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        hub.configure_provider(
            &alpaca::PROVIDER_ID,
            serde_json::json!({"account_type": "paper"}),
        )
        .await;
        hub.configure_provider(
            &alpaca_crypto::PROVIDER_ID,
            serde_json::json!({"account_type": "paper", "venue": "us"}),
        )
        .await;
        let reply = hub.remove_provider(&alpaca_crypto::PROVIDER_ID).await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::RestartRequired));
        assert_eq!(hub.get_config().await.restart_required(), Some(true));

        let reply = hub.remove_provider(&alpaca::PROVIDER_ID).await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::Live));
        assert_eq!(hub.get_config().await.restart_required(), Some(false));
    }

    #[tokio::test]
    async fn configure_provider_rejects_unknown_field_without_applying() {
        let (hub, _seeds, dir) = hub_with("[provider]\n");
        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "live", "bogus": 1}),
            )
            .await;
        assert!(!reply.is_ok());
        assert_eq!(reply.code(), Some(Code::UnknownConfigField));
        assert_eq!(alpaca_applied(&hub), "None", "must not apply");
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert!(on_disk.provider.alpaca.is_none(), "must not persist");
    }

    #[tokio::test]
    async fn configure_provider_rejects_unknown_provider() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub
            .configure_provider(&ProviderId::from_static("nope"), serde_json::json!({}))
            .await;
        assert_eq!(reply.code(), Some(Code::UnknownProvider));
    }

    #[tokio::test]
    async fn remove_provider_disables_and_persists() {
        let (hub, _seeds, dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        assert_ne!(alpaca_applied(&hub), "None");
        let reply = hub.remove_provider(&alpaca::PROVIDER_ID).await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.applied(), Some(Applied::Live));
        assert_eq!(alpaca_applied(&hub), "None");
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert!(on_disk.provider.alpaca.is_none());
    }

    #[tokio::test]
    async fn get_config_reports_no_divergence_at_boot_and_after_hot_ops() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub.get_config().await;
        assert!(reply.is_ok());
        assert_eq!(reply.restart_required(), Some(false));
        hub.configure_provider(
            &alpaca::PROVIDER_ID,
            serde_json::json!({"account_type": "paper"}),
        )
        .await;
        let reply = hub.get_config().await;
        assert_eq!(
            reply.restart_required(),
            Some(false),
            "hot ops never require restart"
        );
        assert!(reply.config().unwrap()["provider"]["alpaca"].is_object());
    }

    #[tokio::test]
    async fn configure_provider_persist_failure_leaves_state_and_watch_untouched() {
        // Point the hub's config path at a location that can never be written:
        // its "parent" is actually a file, so `atomic_write`'s temp-file
        // creation fails with an I/O error (not a validation error) every time.
        let dir = tempfile::tempdir().unwrap();
        let blocking_file = dir.path().join("not_a_dir");
        std::fs::write(&blocking_file, b"blocking").unwrap();
        let bad_path = blocking_file.join("config.toml");

        let config = Config::parse("[provider]\n").expect("parse");
        let (hub, _seeds) = ConfigHub::bootstrap(config, bad_path);

        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "live"}),
            )
            .await;
        assert!(
            !reply.is_ok(),
            "persist failure must surface as an error reply"
        );
        assert_eq!(
            reply.code(),
            Some(Code::Internal),
            "an I/O persist failure (not a validation error) must map to internal, not bad_request"
        );

        // The settings watch never observed the candidate: persist failed
        // before `apply` ran.
        assert_eq!(
            alpaca_applied(&hub),
            "None",
            "a failed persist must not hot-apply"
        );

        // `get_config` (backed by the same `state.current`) still lacks the
        // section: the in-memory state was never committed either.
        let get_reply = hub.get_config().await;
        assert!(get_reply.is_ok());
        assert!(
            get_reply.config().unwrap()["provider"]["alpaca"].is_null(),
            "in-memory state must not diverge from what was actually persisted"
        );
    }

    #[tokio::test]
    async fn apply_full_with_cold_and_hot_changes_reports_divergence_applies_and_persists() {
        let (hub, _seeds, dir) = hub_with("[provider]\n");
        assert_eq!(alpaca_applied(&hub), "None");

        let mut new = hub.current().await;
        new.provider.alpaca = Some(AlpacaSection {
            account_type: crate::config::AccountTypeCfg::Live,
            history_feed: None,
        });
        new.session.resume_buffer_events = 42;

        let restart_required = hub.apply_full(new.clone()).await.expect("apply_full");
        assert!(restart_required, "cold field changed vs boot");
        assert_eq!(
            alpaca_applied(&hub),
            alpaca_shown(AccountType::Live, None),
            "hot provider change applied live"
        );
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert_eq!(on_disk, new, "file round-trips the new config");
    }

    #[tokio::test]
    async fn apply_full_with_only_hot_changes_reports_no_divergence() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");

        let mut new = hub.current().await;
        new.provider.alpaca = Some(AlpacaSection {
            account_type: crate::config::AccountTypeCfg::Paper,
            history_feed: None,
        });

        let restart_required = hub.apply_full(new).await.expect("apply_full");
        assert!(!restart_required, "no cold field changed vs boot");
        assert_ne!(alpaca_applied(&hub), "None");
    }

    #[tokio::test]
    async fn reconfiguring_with_identical_settings_does_not_bump_the_watch() {
        let (hub, _seeds, _dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        assert!(!hub.slot_woke(&alpaca::PROVIDER_ID));

        let reply = hub
            .configure_provider(
                &alpaca::PROVIDER_ID,
                serde_json::json!({"account_type": "paper"}),
            )
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert!(
            !hub.slot_woke(&alpaca::PROVIDER_ID),
            "a no-op reconfigure must not bump the watch and force a reconnect"
        );
    }

    #[cfg(feature = "scripted-provider")]
    #[tokio::test]
    async fn get_config_omits_an_absent_scripted_section() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub.get_config().await;
        assert!(reply.is_ok(), "{reply:?}");
        let config = reply.config().expect("config");
        assert_eq!(config["provider"].get("scripted"), None, "{config}");

        let (hub, _seeds, _dir) = hub_with("[provider.scripted]\n");
        let reply = hub.get_config().await;
        let config = reply.config().expect("config");
        assert!(config["provider"]["scripted"].is_object(), "{config}");
    }

    #[tokio::test]
    async fn get_config_redacts_ws_auth_token() {
        let (hub, _seeds, _dir) =
            hub_with("[provider]\n\n[ws]\nenabled = true\nauth_token = \"super-secret-token\"\n");
        let reply = hub.get_config().await;
        assert!(reply.is_ok(), "{reply:?}");
        let text = serde_json::to_string(&reply.config()).expect("serialize reply");
        assert!(
            !text.contains("super-secret-token"),
            "token leaked in get-config reply: {text}"
        );
        assert!(
            text.contains(REDACTED_SECRET),
            "no placeholder in get-config reply: {text}"
        );
    }

    /// The seed the runtime builds a provider from is the receiving end of
    /// the watch the hub pushes to, so configure and remove reach the built
    /// provider itself.
    #[cfg(feature = "scripted-provider")]
    #[tokio::test]
    async fn the_built_provider_follows_the_hub() {
        let (hub, seeds, _dir) = hub_with("[provider]\n");
        let seed = seeds
            .into_iter()
            .find(|s| s.id() == crate::scripted::PROVIDER_ID)
            .expect("scripted seed");
        let provider = seed.build(datamancer::CredentialsSource::default());
        let instrument = datamancer::Instrument::from_static(crate::scripted::PROVIDER_ID, "AAPL");
        let disabled = provider
            .latest(&instrument, datamancer::EventKind::Trade)
            .await;
        assert!(
            matches!(disabled, Err(datamancer::Error::ProviderDisabled { .. })),
            "{disabled:?}"
        );
        let reply = hub
            .configure_provider(&crate::scripted::PROVIDER_ID, serde_json::Value::Null)
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        let enabled = provider
            .latest(&instrument, datamancer::EventKind::Trade)
            .await;
        assert!(
            matches!(enabled, Ok(Some(_))),
            "configure-provider must reach the built provider: {enabled:?}"
        );
        let reply = hub.remove_provider(&crate::scripted::PROVIDER_ID).await;
        assert!(reply.is_ok(), "{reply:?}");
        let removed = provider
            .latest(&instrument, datamancer::EventKind::Trade)
            .await;
        assert!(
            matches!(removed, Err(datamancer::Error::ProviderDisabled { .. })),
            "{removed:?}"
        );
    }
}
