//! `provision`: a hosted daemon's mode, keys and options, given by its
//! launcher as one whole and kept in memory only.
//!
//! The request is read in full into a [`Plan`] before anything applies; the
//! config hub then applies the plan in one step under its lock.

use std::collections::BTreeMap;
use std::sync::Arc;

use datamancer::ProviderId;
use datamancer_client::protocol::control::BrokerageProvision;
use datamancer_provider::Mode;

use crate::brokerage::{self, BrokerageId, BrokerageKey, KeyFault};
use crate::config::ProviderConfig;
use crate::config_hub::{ConfigHub, ProvisionKeys};
use crate::control::{Code, Refusal, Reply, refusal};
use crate::credentials::CredentialHub;

/// The brokerages a `provision` lists, by id.
pub(crate) type Brokerages = BTreeMap<ProviderId, BrokerageProvision>;

/// A checked `provision`: the sections to run and each listed brokerage's key.
struct Plan {
    sections: ProviderConfig,
    keys: Vec<(BrokerageId, BrokerageKey)>,
}

/// Answer `provision`: check the whole request, apply it, and answer the
/// switch and the `provider-status` rows as they then stand.
pub(crate) async fn provision(
    mode: Mode,
    brokerages: &Brokerages,
    hub: &Arc<CredentialHub>,
    config_hub: &Arc<ConfigHub>,
    dm: &datamancer::Datamancer,
) -> Reply {
    let applied = match plan(mode, brokerages) {
        // The hub's own refusals come first: what a request lists says nothing
        // to a daemon that would not take any.
        Err(refused) => match config_hub.admits_provision(mode) {
            Ok(()) => Err(refused),
            Err(first) => Err(first),
        },
        Ok(Plan { sections, keys }) => {
            let keys = Keys {
                hub: Arc::clone(hub),
                keys,
            };
            config_hub.provision(mode, sections, keys).await
        }
    };
    if let Err(refused) = applied {
        return Reply::refused(refused);
    }
    tracing::info!(
        mode = mode.as_str(),
        brokerages = ?brokerages.keys().map(ProviderId::as_str).collect::<Vec<_>>(),
        "provisioned by the launcher"
    );
    crate::key_check::provider_status(hub, config_hub, dm).await
}

/// Check `brokerages` and lay out what they ask for in `mode`.
///
/// # Errors
///
/// The refusal of the first part that cannot be applied. None quotes a value
/// the request held.
fn plan(mode: Mode, brokerages: &Brokerages) -> Result<Plan, Refusal> {
    let mut plan = Plan {
        sections: ProviderConfig::default(),
        keys: Vec::new(),
    };
    for (id, given) in brokerages {
        let Some(brokerage) = BrokerageId::from_wire(id) else {
            return Err(refusal(
                Code::UnknownProvider,
                format!("no brokerage {:?}", id.as_str()),
            ));
        };
        let key = brokerage
            .key(&given.credentials)
            .map_err(|fault| match fault {
                KeyFault::WrongShape { takes } => brokerage.wrong_shape(takes),
                KeyFault::Unsendable { why } => refusal(Code::KeyUnsendable, why.to_string()),
            })?;
        brokerage.provision(mode, &given.options, &mut plan.sections)?;
        plan.keys.push((brokerage, key));
    }
    Ok(plan)
}

/// The plan's keys, put on the credential hub's watches.
struct Keys {
    hub: Arc<CredentialHub>,
    keys: Vec<(BrokerageId, BrokerageKey)>,
}

impl ProvisionKeys for Keys {
    fn give(&self) {
        for (_, key) in &self.keys {
            self.hub.give(key);
        }
    }

    fn withdraw_the_rest(&self) {
        for brokerage in brokerage::all() {
            if self.keys.iter().all(|(listed, _)| *listed != brokerage) {
                for entry in brokerage.entries() {
                    self.hub.withdraw(entry);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;

    use datamancer::providers::{AccountType, AlpacaHistoryFeed, alpaca, alpaca_crypto};
    use datamancer::{AlpacaCredentials, KeyIdentity, ProviderKey as _};
    use datamancer_core::Switch;
    use datamancer_provider::{ProviderCredentials, Secret};

    use super::*;
    use crate::config::Config;
    use crate::credentials::tests::file_store;
    use crate::mode_file::{ModeFile, ModeSource};
    use crate::provider_entries::{
        AlpacaCryptoEntry, AlpacaEntry, ProviderSeeds, keys_rx, settings_rx, source_of,
    };
    use crate::solo::{self, SoloEntry, SoloProvider, SoloSection};

    const SECRET: &str = "s3cret-value";

    /// A daemon's hubs with no provider running on them, so no key given
    /// here is ever sent anywhere.
    struct Daemon {
        hub: Arc<CredentialHub>,
        config_hub: Arc<ConfigHub>,
        seeds: ProviderSeeds,
        dm: datamancer::Datamancer,
        dir: tempfile::TempDir,
    }

    impl Daemon {
        /// A hosted daemon whose config file reads `config`.
        fn hosted(config: &str) -> Self {
            let opened = Cell::new(0);
            let daemon = Self::start(true, config, &opened);
            assert_eq!(opened.get(), 0, "a hosted start opened the store");
            daemon
        }

        fn start(hosted: bool, config: &str, opened: &Cell<u32>) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let open = || {
                opened.set(opened.get() + 1);
                Ok(file_store(&dir))
            };
            let (hub, sourced) = CredentialHub::bootstrap(hosted, open, &[]).unwrap();
            let config = Config::parse(config).unwrap();
            let path = dir.path().join("config.toml");
            config.seed(&path).unwrap();
            let mode = if hosted {
                ModeSource::Launcher
            } else {
                ModeFile::in_dir(dir.path()).into()
            };
            let (config_hub, seeds) = ConfigHub::bootstrap(config, path, mode, sourced);
            Self {
                hub,
                config_hub,
                seeds,
                dm: datamancer::Datamancer::builder().build().unwrap(),
                dir,
            }
        }

        async fn provision(&self, mode: Mode, brokerages: Brokerages) -> Reply {
            let reply = provision(mode, &brokerages, &self.hub, &self.config_hub, &self.dm).await;
            let said = format!("{reply:?}{}", serde_json::to_string(&reply).unwrap());
            assert!(!said.contains(SECRET), "a secret in {said}");
            reply
        }

        /// The stock entry's key watch.
        fn stock_keys(&self) -> tokio::sync::watch::Receiver<Option<AlpacaCredentials>> {
            keys_rx::<AlpacaEntry>(&self.seeds)
        }

        fn held(&self, entry: &ProviderId) -> Option<String> {
            self.hub.held(entry).and_then(|key| key.key_id)
        }

        /// The account type and history feed the stock entry runs with.
        fn stocks(&self) -> Option<(AccountType, Option<AlpacaHistoryFeed>)> {
            settings_rx::<AlpacaEntry>(&self.seeds)
                .borrow()
                .as_ref()
                .map(|s| (s.account_type, s.history_feed))
        }

        fn crypto(&self) -> Option<AccountType> {
            settings_rx::<AlpacaCryptoEntry>(&self.seeds)
                .borrow()
                .as_ref()
                .map(|s| s.account_type)
        }

        fn solo(&self) -> Option<SoloSection> {
            settings_rx::<SoloEntry>(&self.seeds).borrow().clone()
        }

        /// Everything a `provision` changes: the running config's provider
        /// sections, the settings each provider's watch holds, the key each
        /// entry holds and the switch.
        async fn state(&self) -> impl PartialEq + std::fmt::Debug + use<> {
            let held = crate::config::compiled_provider_ids()
                .into_iter()
                .map(|entry| self.hub.held(&entry).map(|key| (entry, key.identity)))
                .collect::<Vec<_>>();
            (
                self.config_hub.current().await.provider,
                (self.stocks(), self.crypto(), self.solo()),
                held,
                self.switch(),
            )
        }

        fn switch(&self) -> Switch {
            crate::server::wire_switch(*self.config_hub.switch().borrow())
        }
    }

    fn pair(key_id: &str) -> ProviderCredentials {
        ProviderCredentials::ApiKeyPair {
            key_id: key_id.to_owned(),
            secret: Secret::new(SECRET.to_owned()),
        }
    }

    /// Solo's key; its text holds [`SECRET`].
    fn single(key: &str) -> ProviderCredentials {
        ProviderCredentials::ApiKey {
            key: Secret::new(format!("{SECRET}-{key}")),
        }
    }

    fn alpaca_with(credentials: ProviderCredentials, options: &[(&str, &str)]) -> Brokerages {
        listing(alpaca::PROVIDER_ID, credentials, options)
    }

    fn solo_with(credentials: ProviderCredentials, options: &[(&str, &str)]) -> Brokerages {
        listing(solo::PROVIDER_ID, credentials, options)
    }

    fn listing(
        id: ProviderId,
        credentials: ProviderCredentials,
        options: &[(&str, &str)],
    ) -> Brokerages {
        let options = options
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect();
        [(id, BrokerageProvision::new(credentials, options))].into()
    }

    /// `one`'s brokerages and `other`'s in one request.
    fn both(mut one: Brokerages, other: Brokerages) -> Brokerages {
        one.extend(other);
        one
    }

    #[tokio::test]
    async fn a_standalone_start_opens_the_store_once_and_takes_no_provision() {
        let opened = Cell::new(0);
        let daemon = Daemon::start(false, "", &opened);
        assert_eq!(opened.get(), 1);
        let bogus = alpaca_with(pair("AK1"), &[("bogus", "x")]);
        for brokerages in [Brokerages::new(), bogus] {
            let reply = daemon.provision(Mode::Paper, brokerages).await;
            assert_eq!(reply.code(), Some(Code::NotHosted));
        }
        assert!(matches!(daemon.switch(), Switch::Standalone { .. }));
    }

    #[tokio::test]
    async fn a_hosted_daemon_waits_and_ignores_the_files_keyed_sections() {
        let daemon = Daemon::hosted("[provider.alpaca]\naccount_type = \"live\"\n");
        assert_eq!(daemon.switch(), Switch::HostedWaiting);
        assert_eq!((daemon.stocks(), daemon.crypto()), (None, None));
        assert_eq!(daemon.hub.backend_name(), "none");
        let status =
            crate::key_check::provider_status(&daemon.hub, &daemon.config_hub, &daemon.dm).await;
        assert_eq!(status.switch(), Some(&Switch::HostedWaiting));
        assert_eq!(status.brokerages().unwrap()[0].key_id(), None);
    }

    #[tokio::test]
    async fn one_key_feeds_both_entries_on_the_modes_account() {
        let daemon = Daemon::hosted("");
        let reply = daemon
            .provision(Mode::Live, alpaca_with(pair("AK1"), &[]))
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(reply.switch(), Some(&Switch::hosted("live")));
        let row = &reply.brokerages().unwrap()[0];
        assert_eq!(row.key_id(), Some("AK1"));
        for entry in row.entries() {
            assert_eq!(entry.held().unwrap().environment(), Some("live"));
        }
        assert_eq!(
            daemon.stocks(),
            Some((AccountType::Live, Some(AlpacaHistoryFeed::Iex))),
            "the default plan never asks for SIP"
        );
        assert_eq!(daemon.crypto(), Some(AccountType::Live));
        assert!(!daemon.dir.path().join("mode.toml").exists());
        assert!(!daemon.dir.path().join("c.json").exists());
    }

    #[tokio::test]
    async fn a_refused_provision_changes_nothing() {
        let daemon = Daemon::hosted("");
        let given = alpaca_with(pair("AK1"), &[("data_plan", "algo_trader_plus")]);
        assert!(daemon.provision(Mode::Paper, given).await.is_ok());
        let mut keys = daemon.stock_keys();
        keys.mark_unchanged();
        let entry_id = listing(alpaca_crypto::PROVIDER_ID, pair("AK2"), &[]);
        let beside_a_good_one = both(
            alpaca_with(pair("AK2"), &[]),
            listing(ProviderId::from_static("schwab"), pair("AK2"), &[]),
        );
        let gateway = ProviderCredentials::Gateway {
            host: "127.0.0.1".into(),
            port: 4002,
            client_id: 1,
        };
        for (mode, brokerages, code) in [
            (
                Mode::Live,
                alpaca_with(pair("AK2"), &[]),
                Code::ModeMismatch,
            ),
            (Mode::Live, Brokerages::new(), Code::ModeMismatch),
            (Mode::Paper, entry_id, Code::UnknownProvider),
            (Mode::Paper, beside_a_good_one, Code::UnknownProvider),
            (
                Mode::Paper,
                alpaca_with(pair("AK2"), &[("bogus", "x")]),
                Code::UnknownConfigField,
            ),
            (
                Mode::Paper,
                alpaca_with(pair("AK2"), &[("data_plan", SECRET)]),
                Code::BadRequest,
            ),
            (Mode::Paper, alpaca_with(gateway, &[]), Code::BadRequest),
            (
                Mode::Paper,
                alpaca_with(pair("AK2\n"), &[]),
                Code::KeyUnsendable,
            ),
        ] {
            let reply = daemon.provision(mode, brokerages).await;
            assert_eq!(reply.code(), Some(code), "{reply:?}");
            assert!(!keys.has_changed().unwrap(), "{code}: a key was given");
            assert_eq!(daemon.held(&alpaca::PROVIDER_ID).as_deref(), Some("AK1"));
            assert_eq!(
                daemon.stocks(),
                Some((AccountType::Paper, Some(AlpacaHistoryFeed::Sip)))
            );
            assert_eq!(daemon.switch(), Switch::hosted("paper"));
        }
    }

    #[tokio::test]
    async fn a_repeated_key_is_given_again_only_once_refused() {
        let daemon = Daemon::hosted("");
        let given = || alpaca_with(pair("AK1"), &[]);
        assert!(daemon.provision(Mode::Paper, given()).await.is_ok());
        let mut keys = daemon.stock_keys();
        keys.mark_unchanged();
        assert!(daemon.provision(Mode::Paper, given()).await.is_ok());
        assert!(!keys.has_changed().unwrap(), "a working stream was dropped");

        let key = AlpacaCredentials::from_credentials(&pair("AK1")).unwrap();
        daemon
            .hub
            .refusals(&alpaca::PROVIDER_ID)
            .unwrap()
            .record_for_tests(KeyIdentity::of(&key), datamancer_core::Timestamp(1));
        assert!(daemon.provision(Mode::Paper, given()).await.is_ok());
        assert!(keys.has_changed().unwrap(), "a refused key is tried again");

        keys.mark_unchanged();
        let other = alpaca_with(pair("AK2"), &[]);
        assert!(daemon.provision(Mode::Paper, other).await.is_ok());
        assert!(keys.has_changed().unwrap());
        assert_eq!(
            daemon.held(&alpaca_crypto::PROVIDER_ID).as_deref(),
            Some("AK2")
        );
    }

    #[tokio::test]
    async fn a_brokerage_left_out_is_disabled_and_its_key_dropped() {
        let daemon = Daemon::hosted("");
        let given = alpaca_with(pair("AK1"), &[]);
        assert!(daemon.provision(Mode::Paper, given).await.is_ok());
        let reply = daemon.provision(Mode::Paper, Brokerages::new()).await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!((daemon.stocks(), daemon.crypto()), (None, None));
        for entry in [alpaca::PROVIDER_ID, alpaca_crypto::PROVIDER_ID] {
            assert_eq!(daemon.held(&entry), None);
        }
        assert_eq!(daemon.switch(), Switch::hosted("paper"));
    }

    #[tokio::test]
    async fn both_brokerages_are_provisioned_together() {
        let daemon = Daemon::hosted("");
        let source = source_of::<SoloEntry>(&daemon.seeds);
        let settings =
            datamancer::providers::SettingsSource::Watch(settings_rx::<SoloEntry>(&daemon.seeds));
        let provider = SoloProvider::new(settings, source);
        let given = both(alpaca_with(pair("AK1"), &[]), solo_with(single("one"), &[]));
        let reply = daemon.provision(Mode::Live, given).await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(
            serde_json::to_value(reply.brokerages()).unwrap(),
            serde_json::json!([
                {"brokerage":"alpaca","keys":"unchecked","key_id":"AK1","entries":[
                    {"entry":"alpaca","held":{"key_id":"AK1","environment":"live"},"state":"disabled","detail":null,"judged":true},
                    {"entry":"alpaca-crypto","held":{"key_id":"AK1","environment":"live"},"state":"disabled","detail":null,"judged":true}]},
                {"brokerage":"solo","keys":"unchecked","entries":[
                    {"entry":"solo","held":{},"state":"disabled","detail":null,"judged":true}]}
            ])
        );
        let key = format!("{SECRET}-one");
        assert_eq!(provider.given(), ["", key.as_str()]);
        assert_eq!(daemon.solo(), Some(SoloSection {}));
        assert!(daemon.stocks().is_some() && daemon.crypto().is_some());

        let mut stock_keys = daemon.stock_keys();
        stock_keys.mark_unchanged();
        let reply = daemon
            .provision(Mode::Live, alpaca_with(pair("AK1"), &[]))
            .await;
        assert!(reply.is_ok(), "{reply:?}");
        assert_eq!(provider.given(), ["", key.as_str(), ""], "withdrawn");
        assert_eq!(daemon.hub.held(&solo::PROVIDER_ID), None);
        assert_eq!(daemon.solo(), None);
        assert!(!stock_keys.has_changed().unwrap(), "alpaca's key stands");
        assert_eq!(daemon.held(&alpaca::PROVIDER_ID).as_deref(), Some("AK1"));
    }

    #[tokio::test]
    async fn one_bad_brokerage_changes_nothing() {
        let good_alpaca = || alpaca_with(pair("AK2"), &[]);
        let good_solo = || solo_with(single("two"), &[]);
        // `alpaca` is read before `solo`, so each is the bad one in turn: a
        // bad `solo` follows a good brokerage and a bad `alpaca` leads one.
        let refused = || {
            [
                (
                    both(alpaca_with(single("two"), &[]), good_solo()),
                    Code::BadRequest,
                    "alpaca takes an api_key_pair",
                ),
                (
                    both(good_alpaca(), solo_with(pair("AK2"), &[])),
                    Code::BadRequest,
                    "solo takes an api_key",
                ),
                (
                    both(alpaca_with(pair("AK2\n"), &[]), good_solo()),
                    Code::KeyUnsendable,
                    "the key holds a character no brokerage's key holds, such as a line break",
                ),
                (
                    both(good_alpaca(), solo_with(single("two\n"), &[])),
                    Code::KeyUnsendable,
                    "the API key holds a character no provider's key holds, such as a line break",
                ),
                (
                    both(alpaca_with(pair("AK2"), &[("bogus", "x")]), good_solo()),
                    Code::UnknownConfigField,
                    r#"alpaca has no option "bogus""#,
                ),
                (
                    both(good_alpaca(), solo_with(single("two"), &[("bogus", "x")])),
                    Code::UnknownConfigField,
                    r#"solo has no option "bogus""#,
                ),
            ]
        };

        let waiting = Daemon::hosted("");
        let running = Daemon::hosted("");
        let first = both(
            alpaca_with(pair("AK1"), &[("data_plan", "algo_trader_plus")]),
            solo_with(single("one"), &[]),
        );
        assert!(running.provision(Mode::Paper, first).await.is_ok());

        for daemon in [waiting, running] {
            let before = daemon.state().await;
            for (brokerages, code, says) in refused() {
                let reply = daemon.provision(Mode::Paper, brokerages).await;
                assert_eq!(reply.code(), Some(code), "{reply:?}");
                assert_eq!(reply.message(), Some(says));
                assert_eq!(daemon.state().await, before, "{says}");
            }
        }
    }

    #[tokio::test]
    async fn the_owners_ops_are_refused_when_hosted() {
        let daemon = Daemon::hosted("");
        let given = alpaca_with(pair("AK1"), &[]);
        assert!(daemon.provision(Mode::Paper, given).await.is_ok());
        let id = alpaca::PROVIDER_ID;
        let set_mode = daemon.config_hub.set_mode(Mode::Live).await;
        for reply in [
            daemon.hub.set(&id, pair("AK2")).await,
            daemon.hub.get(&id).await,
            daemon.hub.clear(&id).await,
            daemon
                .config_hub
                .configure_provider(&id, serde_json::json!({"account_type": "live"}))
                .await,
            daemon.config_hub.remove_provider(&id).await,
            set_mode.expect_err("refused").into_reply(),
        ] {
            assert_eq!(reply.code(), Some(Code::Hosted), "{reply:?}");
            assert_eq!(reply.credentials(), None);
        }
        assert_eq!(daemon.held(&id).as_deref(), Some("AK1"));
        assert_eq!(daemon.switch(), Switch::hosted("paper"));
    }

    #[cfg(feature = "web-ui")]
    #[tokio::test]
    async fn a_web_save_keeps_the_launchers_providers_running_and_out_of_the_file() {
        use crate::config_hub::{NotReplaced, Precondition};

        let anchored = "[provider.alpaca]\naccount_type = \"live\"\n\n[tap_log]\nbackend = \"memory\"\n\n\
                        [[startup_session]]\nprovider = \"alpaca\"\nsymbol = \"AAPL\"\nkind = \"trade\"\nalways_on = true\n";
        let daemon = Daemon::hosted(anchored);
        let given = alpaca_with(pair("AK1"), &[]);
        assert!(daemon.provision(Mode::Paper, given).await.is_ok());
        let read = daemon.config_hub.read_file().await.unwrap();
        assert!(
            !read.restart_required,
            "no restart keeps what a launcher gives"
        );

        let echo = |config: &Config| {
            serde_json::from_value(serde_json::to_value(config).unwrap()).unwrap()
        };
        let mut config = read.config.clone();
        config.provider.alpaca = None;
        let refused = daemon
            .config_hub
            .replace(echo(&config), Precondition::Any)
            .await;
        assert!(matches!(refused, Err(NotReplaced::Hosted)), "{refused:?}");

        let mut config = read.config.clone();
        config.session.max_backfill_days = 3;
        let saved = daemon
            .config_hub
            .replace(echo(&config), Precondition::Any)
            .await
            .unwrap();
        assert!(saved.restart_required);
        assert_eq!(
            daemon.config_hub.read_file().await.unwrap().config,
            config,
            "the file keeps its own providers"
        );
        assert_eq!(
            daemon.stocks(),
            Some((AccountType::Paper, Some(AlpacaHistoryFeed::Iex)))
        );
    }
}
