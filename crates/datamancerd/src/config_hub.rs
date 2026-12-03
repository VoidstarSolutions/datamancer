//! The daemon-side config service: the authoritative in-memory [`Config`],
//! the config file, and one settings watch per compiled-in provider.
//! Mutating ops follow the credential hub's discipline — one hub lock
//! serializes validate → **persist** → **apply**, so a store failure leaves
//! the running daemon untouched and concurrent writers can never tear the
//! file or leave the file and the live watches on different values.

use std::path::PathBuf;
use std::sync::Arc;

use crate::config::Config;
use crate::config_class::restart_divergence;
use crate::control::{Reply, codes};
use crate::error::Result;
use crate::provider_entries::{ProviderSeeds, SettingsSlot, find, start};

/// Placeholder emitted in place of a real secret (currently `[ws].auth_token`)
/// wherever a full [`Config`] is handed to a client: the control-socket
/// `get-config` reply (see [`ConfigHub::get_config`]) and the web layer's
/// `GET`/`PUT /api/config` (see `crate::web::config_api`). Defined here
/// rather than in the (feature-gated) web module so both call sites can see
/// it unconditionally. A UI shows this like a masked password field:
/// submitting it back verbatim means "don't touch the secret".
pub(crate) const REDACTED_SECRET: &str = "<redacted>";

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
    pub(crate) fn slot_applied(&self, id: &str) -> Option<String> {
        self.slots
            .iter()
            .find(|s| s.id() == id)
            .map(|s| s.applied())
    }

    /// Whether the provider's watch woke its receivers since the last call
    /// (tests only). Panics on an id with no slot.
    #[cfg(test)]
    pub(crate) fn slot_woke(&self, id: &str) -> bool {
        self.slots
            .iter()
            .find(|s| s.id() == id)
            .unwrap_or_else(|| panic!("no slot for {id}"))
            .woke()
    }

    /// The authoritative current config (clones under the lock).
    pub(crate) async fn current(&self) -> Config {
        self.state.lock().await.current.clone()
    }

    /// The current config as JSON plus whether it takes a restart to fully
    /// apply: a Cold field differs from boot, or an `always_on` startup
    /// session skipped at boot has its provider enabled and stays unopened.
    ///
    /// `get-config` is deliberately ungated (same posture as `snapshot`), so
    /// the one secret-shaped field, `[ws].auth_token`, is replaced with
    /// [`REDACTED_SECRET`] before serialization — this reply must never let
    /// the real token leave the process. Round-trip safety: the only
    /// mutating ops that accept a client-supplied config
    /// (`configure-provider`/`remove-provider`) touch only `provider.*`
    /// sections, so a client that echoes this redacted config back through
    /// those ops can never persist the placeholder in place of the token.
    pub(crate) async fn get_config(&self) -> Reply {
        let state = self.state.lock().await;
        let restart_required = !restart_divergence(&self.boot, &state.current).is_empty();
        let mut redacted = state.current.clone();
        if let Some(ws) = redacted.ws.as_mut()
            && ws.auth_token.is_some()
        {
            ws.auth_token = Some(REDACTED_SECRET.to_string());
        }
        match serde_json::to_value(&redacted) {
            Ok(value) => Reply::config(value, restart_required),
            Err(e) => Reply::error(codes::INTERNAL, format!("config serialize: {e}")),
        }
    }

    /// Enable or re-configure a provider: validate → persist → apply.
    pub(crate) async fn configure_provider(
        &self,
        provider: &str,
        settings: serde_json::Value,
    ) -> Reply {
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
                tracing::info!(provider, "provider configured and hot-applied");
                self.applied(&state.current)
            }
            Err(reply) => reply,
        }
    }

    /// Disable a provider (remove its section; stored credentials are
    /// untouched — re-enabling reuses them).
    pub(crate) async fn remove_provider(&self, provider: &str) -> Reply {
        let mut state = self.state.lock().await;
        let mut candidate = state.current.clone();
        let Some(entry) = find(&candidate.provider, provider) else {
            return unknown_provider(provider);
        };
        entry.clear(&mut candidate.provider);
        match self.persist(&mut state, candidate).await {
            Ok(()) => {
                self.apply(&state.current);
                tracing::info!(provider, "provider disabled");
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

    /// Replace the whole config (the web UI's PUT path). Hot provider
    /// changes apply live; returns whether the config now takes a restart to
    /// fully apply, by the rule `get-config` reports.
    pub(crate) async fn apply_full(&self, new: Config) -> Result<bool> {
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
            Err(crate::error::DaemonError::ConfigInvalid(msg)) => Err(Reply::error(
                codes::BAD_REQUEST,
                format!("config rejected: {msg}"),
            )),
            Err(e) => Err(Reply::error(
                codes::INTERNAL,
                format!("config persist failed: {e}"),
            )),
        }
    }

    /// Push the current provider sections onto the settings watches, but
    /// only when the value actually changed: `watch::Sender::send_replace`
    /// on an unchanged value still wakes receivers, which would force a
    /// needless provider reconnect on a no-op reconfigure.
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
        Reply::error(codes::UNKNOWN_CONFIG_FIELD, msg)
    } else {
        Reply::error(codes::BAD_REQUEST, format!("invalid settings: {msg}"))
    }
}

fn unknown_provider(provider: &str) -> Reply {
    Reply::error(
        codes::UNKNOWN_PROVIDER,
        format!("no compiled-in provider {provider:?}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AlpacaSection, Config};
    use datamancer::providers::{AccountType, AlpacaSettings, alpaca, alpaca_crypto};

    fn hub_with(toml: &str) -> (std::sync::Arc<ConfigHub>, ProviderSeeds, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let config = Config::parse(toml).expect("parse");
        config.save(&path).expect("seed file");
        let (hub, seeds) = ConfigHub::bootstrap(config, path);
        (hub, seeds, dir)
    }

    /// The `Debug` the slot observation reports for `settings`.
    fn shown(settings: &impl std::fmt::Debug) -> String {
        format!("{settings:?}")
    }

    fn alpaca_applied(hub: &ConfigHub) -> String {
        hub.slot_applied(alpaca::PROVIDER_ID).unwrap()
    }

    #[tokio::test]
    async fn every_listed_provider_is_reached_by_configure_apply_and_remove() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        for id in crate::config::compiled_provider_ids() {
            assert!(!hub.slot_woke(id), "{id}: nothing pushed yet");
            let reply = hub.configure_provider(id, serde_json::Value::Null).await;
            assert!(reply.ok, "{id}: {reply:?}");
            assert!(hub.slot_woke(id), "{id}: configure must push");
            assert_ne!(hub.slot_applied(id).as_deref(), Some("None"), "{id}");
            assert!(hub.current().await.provider_ids().contains(&id), "{id}");

            let reply = hub
                .configure_provider(id, serde_json::json!({"no_such_key": 1}))
                .await;
            assert_eq!(
                reply.code.as_deref(),
                Some(codes::UNKNOWN_CONFIG_FIELD),
                "{id}: {reply:?}"
            );
            assert!(!hub.slot_woke(id), "{id}: a refused payload must not push");

            let reply = hub.remove_provider(id).await;
            assert!(reply.ok, "{id}: {reply:?}");
            assert_eq!(hub.slot_applied(id).as_deref(), Some("None"), "{id}");
            assert!(!hub.current().await.provider_ids().contains(&id), "{id}");
        }
    }

    #[tokio::test]
    async fn boot_seeds_watches_from_sections() {
        let (hub, _seeds, _dir) = hub_with("[provider.alpaca]\naccount_type = \"live\"\n");
        assert_eq!(
            alpaca_applied(&hub),
            shown(&Some(AlpacaSettings {
                account_type: AccountType::Live,
                history_feed: None,
            }))
        );
        // Unconfigured provider: constructed but disabled.
        assert_eq!(
            hub.slot_applied(alpaca_crypto::PROVIDER_ID).as_deref(),
            Some("None")
        );
    }

    /// `history_feed` is a `provider.*` field, so it is Hot: `configure-provider`
    /// lands it on the running provider's settings watch without a restart.
    #[tokio::test]
    async fn configure_provider_hot_applies_the_history_feed() {
        let (hub, _seeds, _dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        assert_eq!(
            alpaca_applied(&hub),
            shown(&Some(AlpacaSettings {
                account_type: AccountType::Paper,
                history_feed: None,
            }))
        );
        let reply = hub
            .configure_provider(
                "alpaca",
                serde_json::json!({"account_type": "paper", "history_feed": "iex"}),
            )
            .await;
        assert!(reply.ok, "{reply:?}");
        assert_eq!(
            alpaca_applied(&hub),
            shown(&Some(AlpacaSettings {
                account_type: AccountType::Paper,
                history_feed: Some(datamancer::providers::AlpacaHistoryFeed::Iex),
            }))
        );
        // Omitting it again returns to the default rule.
        let reply = hub
            .configure_provider("alpaca", serde_json::json!({"account_type": "paper"}))
            .await;
        assert!(reply.ok, "{reply:?}");
        assert_eq!(
            alpaca_applied(&hub),
            shown(&Some(AlpacaSettings {
                account_type: AccountType::Paper,
                history_feed: None,
            }))
        );
    }

    #[tokio::test]
    async fn configure_provider_persists_then_applies() {
        let (hub, _seeds, dir) = hub_with("[provider]\n");
        assert_eq!(alpaca_applied(&hub), "None");
        let reply = hub
            .configure_provider("alpaca", serde_json::json!({"account_type": "live"}))
            .await;
        assert!(reply.ok, "{reply:?}");
        assert_eq!(reply.applied.as_deref(), Some("live"));
        // Applied live on the watch:
        assert_eq!(
            alpaca_applied(&hub),
            shown(&Some(AlpacaSettings {
                account_type: AccountType::Live,
                history_feed: None,
            }))
        );
        // Persisted atomically:
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert!(on_disk.provider.alpaca.is_some());
    }

    const SKIPPED_ANCHOR: &str = r#"
[provider]

[[startup_session]]
provider = "alpaca"
asset_class = "equity"
symbol = "AAPL"
kind = "trade"
always_on = true
"#;

    #[tokio::test]
    async fn enabling_a_provider_with_a_skipped_anchor_answers_restart_required() {
        let (hub, _seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        let reply = hub
            .configure_provider("alpaca", serde_json::json!({"account_type": "paper"}))
            .await;
        assert!(reply.ok, "{reply:?}");
        assert_eq!(reply.applied.as_deref(), Some(codes::RESTART_REQUIRED));
        assert_ne!(
            alpaca_applied(&hub),
            "None",
            "the provider still applies live"
        );
        assert_eq!(hub.get_config().await.restart_required, Some(true));
    }

    #[tokio::test]
    async fn a_provider_with_no_skipped_anchor_answers_applied_live() {
        let (hub, _seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        let reply = hub
            .configure_provider(
                alpaca_crypto::PROVIDER_ID,
                serde_json::json!({"account_type": "paper", "venue": "us"}),
            )
            .await;
        assert!(reply.ok, "{reply:?}");
        assert_eq!(reply.applied.as_deref(), Some("live"));
        assert_eq!(hub.get_config().await.restart_required, Some(false));
    }

    #[tokio::test]
    async fn remove_provider_answers_restart_required_while_a_skipped_anchor_waits() {
        let (hub, _seeds, _dir) = hub_with(SKIPPED_ANCHOR);
        hub.configure_provider("alpaca", serde_json::json!({"account_type": "paper"}))
            .await;
        hub.configure_provider(
            alpaca_crypto::PROVIDER_ID,
            serde_json::json!({"account_type": "paper", "venue": "us"}),
        )
        .await;
        let reply = hub.remove_provider(alpaca_crypto::PROVIDER_ID).await;
        assert!(reply.ok, "{reply:?}");
        assert_eq!(reply.applied.as_deref(), Some(codes::RESTART_REQUIRED));
        assert_eq!(hub.get_config().await.restart_required, Some(true));

        let reply = hub.remove_provider("alpaca").await;
        assert!(reply.ok, "{reply:?}");
        assert_eq!(reply.applied.as_deref(), Some("live"));
        assert_eq!(hub.get_config().await.restart_required, Some(false));
    }

    #[tokio::test]
    async fn configure_provider_rejects_unknown_field_without_applying() {
        let (hub, _seeds, dir) = hub_with("[provider]\n");
        let reply = hub
            .configure_provider(
                "alpaca",
                serde_json::json!({"account_type": "live", "bogus": 1}),
            )
            .await;
        assert!(!reply.ok);
        assert_eq!(reply.code.as_deref(), Some("unknown_config_field"));
        assert_eq!(alpaca_applied(&hub), "None", "must not apply");
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert!(on_disk.provider.alpaca.is_none(), "must not persist");
    }

    #[tokio::test]
    async fn configure_provider_rejects_unknown_provider() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub.configure_provider("nope", serde_json::json!({})).await;
        assert_eq!(reply.code.as_deref(), Some("unknown_provider"));
    }

    #[tokio::test]
    async fn remove_provider_disables_and_persists() {
        let (hub, _seeds, dir) = hub_with("[provider.alpaca]\naccount_type = \"paper\"\n");
        assert_ne!(alpaca_applied(&hub), "None");
        let reply = hub.remove_provider("alpaca").await;
        assert!(reply.ok, "{reply:?}");
        assert_eq!(reply.applied.as_deref(), Some("live"));
        assert_eq!(alpaca_applied(&hub), "None");
        let on_disk = Config::load(dir.path().join("config.toml")).expect("reload");
        assert!(on_disk.provider.alpaca.is_none());
    }

    #[tokio::test]
    async fn get_config_reports_no_divergence_at_boot_and_after_hot_ops() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub.get_config().await;
        assert!(reply.ok);
        assert_eq!(reply.restart_required, Some(false));
        hub.configure_provider("alpaca", serde_json::json!({"account_type": "paper"}))
            .await;
        let reply = hub.get_config().await;
        assert_eq!(
            reply.restart_required,
            Some(false),
            "hot ops never require restart"
        );
        assert!(reply.config.unwrap()["provider"]["alpaca"].is_object());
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
            .configure_provider("alpaca", serde_json::json!({"account_type": "live"}))
            .await;
        assert!(!reply.ok, "persist failure must surface as an error reply");
        assert_eq!(
            reply.code.as_deref(),
            Some(codes::INTERNAL),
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
        assert!(get_reply.ok);
        assert!(
            get_reply.config.unwrap()["provider"]["alpaca"].is_null(),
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
            shown(&Some(AlpacaSettings {
                account_type: AccountType::Live,
                history_feed: None,
            })),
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
        assert!(!hub.slot_woke(alpaca::PROVIDER_ID));

        let reply = hub
            .configure_provider("alpaca", serde_json::json!({"account_type": "paper"}))
            .await;
        assert!(reply.ok, "{reply:?}");
        assert!(
            !hub.slot_woke(alpaca::PROVIDER_ID),
            "a no-op reconfigure must not bump the watch and force a reconnect"
        );
    }

    #[cfg(feature = "scripted-provider")]
    #[tokio::test]
    async fn get_config_omits_an_absent_scripted_section() {
        let (hub, _seeds, _dir) = hub_with("[provider]\n");
        let reply = hub.get_config().await;
        assert!(reply.ok, "{reply:?}");
        let config = reply.config.expect("config");
        assert_eq!(config["provider"].get("scripted"), None, "{config}");

        let (hub, _seeds, _dir) = hub_with("[provider.scripted]\n");
        let config = hub.get_config().await.config.expect("config");
        assert!(config["provider"]["scripted"].is_object(), "{config}");
    }

    #[tokio::test]
    async fn get_config_redacts_ws_auth_token() {
        let (hub, _seeds, _dir) =
            hub_with("[provider]\n\n[ws]\nenabled = true\nauth_token = \"super-secret-token\"\n");
        let reply = hub.get_config().await;
        assert!(reply.ok, "{reply:?}");
        let text = serde_json::to_string(&reply.config).expect("serialize reply");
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
        let instrument = datamancer::Instrument::new(
            datamancer::ProviderId::from_static(crate::scripted::PROVIDER_ID),
            datamancer::AssetClass::Equity,
            "AAPL",
        );
        let disabled = provider
            .latest(&instrument, datamancer::EventKind::Trade)
            .await;
        assert!(
            matches!(disabled, Err(datamancer::Error::ProviderDisabled { .. })),
            "{disabled:?}"
        );
        let reply = hub
            .configure_provider(crate::scripted::PROVIDER_ID, serde_json::Value::Null)
            .await;
        assert!(reply.ok, "{reply:?}");
        let enabled = provider
            .latest(&instrument, datamancer::EventKind::Trade)
            .await;
        assert!(
            matches!(enabled, Ok(Some(_))),
            "configure-provider must reach the built provider: {enabled:?}"
        );
        let reply = hub.remove_provider(crate::scripted::PROVIDER_ID).await;
        assert!(reply.ok, "{reply:?}");
        let removed = provider
            .latest(&instrument, datamancer::EventKind::Trade)
            .await;
        assert!(
            matches!(removed, Err(datamancer::Error::ProviderDisabled { .. })),
            "{removed:?}"
        );
    }
}
