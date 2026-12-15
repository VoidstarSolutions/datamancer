//! The one list of compiled-in provider entries.
//!
//! Every per-provider fact the config layer needs (its id, whether its
//! section is present, whether the legacy `ALPACA_*` env fallback applies,
//! and its section validation) lives on a [`DaemonProvider`] impl, and
//! [`entries`] is the single list that config validation and the id
//! accessors walk. The config hub (bootstrap, configure, remove, apply)
//! and runtime construction (`Config::build_runtime`, through the seeds)
//! walk it too.

use std::marker::PhantomData;

use datamancer::providers::{
    AccountType, AlpacaCryptoProvider, AlpacaCryptoProviderConfig, AlpacaCryptoSettings,
    AlpacaProvider, AlpacaProviderConfig, AlpacaSettings, SettingsSource, alpaca, alpaca_crypto,
};
use datamancer::{CredentialsSource, ProviderId};
use datamancer_provider::Mode;
use tokio::sync::watch;

use crate::config::{AlpacaCryptoSection, AlpacaSection, ProviderConfig};
use crate::error::Result;

/// One compiled-in provider, described at the type level.
pub(crate) trait DaemonProvider: 'static {
    /// The id the provider registers via `Provider::id()`.
    const ID: ProviderId;
    /// The brokerage whose key this entry holds, or `None` (the default)
    /// for an entry that takes no brokerage's key.
    const BROKERAGE: Option<ProviderId> = None;
    /// The provider's `[provider.*]` config section.
    type Section: serde::de::DeserializeOwned + serde::Serialize;
    /// The runtime settings the provider is built from.
    type Settings: Clone + PartialEq + std::fmt::Debug + Send + Sync + 'static;

    /// This provider's section within the provider block.
    fn section(p: &ProviderConfig) -> Option<&Self::Section>;

    /// This provider's section within the provider block, mutably.
    fn section_mut(p: &mut ProviderConfig) -> &mut Option<Self::Section>;

    /// The account type the legacy `ALPACA_*` env fallback applies to, or
    /// `None` (the default) when that fallback does not apply to this
    /// provider.
    fn env_fallback_account(_section: &Self::Section) -> Option<AccountType> {
        None
    }

    /// The environment, paper or live, the section names for the entry's
    /// key, or `None` (the default) when it names none.
    fn environment(_section: &Self::Section) -> Option<Mode> {
        None
    }

    /// Provider-specific section validation.
    ///
    /// # Errors
    ///
    /// [`crate::error::DaemonError::ConfigInvalid`]
    /// when the section is not usable.
    fn validate(_section: &Self::Section) -> Result<()> {
        Ok(())
    }

    /// Convert the config section to the runtime settings.
    fn settings(section: &Self::Section) -> Self::Settings;

    /// Construct the provider, wired to its settings and credential sources.
    fn build(
        settings: SettingsSource<Self::Settings>,
        credentials: CredentialsSource,
    ) -> Box<dyn datamancer::Provider>;
}

/// Object-safe view of a [`DaemonProvider`] for the entry list.
pub(crate) trait ProviderEntry: Send + Sync {
    /// The provider id.
    fn id(&self) -> ProviderId;
    /// The brokerage whose key the entry holds, if it takes one.
    fn brokerage(&self) -> Option<ProviderId>;
    /// The environment the entry's section names for its key, when the
    /// section is present and names one.
    fn environment(&self, p: &ProviderConfig) -> Option<Mode>;
    /// Whether the provider's section is present.
    fn enabled(&self, p: &ProviderConfig) -> bool;
    /// The env-fallback account type, when the section is present and the
    /// fallback applies.
    fn env_fallback_account(&self, p: &ProviderConfig) -> Option<AccountType>;
    /// Validate the provider's section; `Ok` when it is absent.
    ///
    /// # Errors
    ///
    /// The provider's own validation error.
    fn validate(&self, p: &ProviderConfig) -> Result<()>;
    /// Replace the provider's section with one deserialized from `settings`.
    ///
    /// # Errors
    ///
    /// The deserialization error when `settings` is not a valid section.
    fn set_from_json(
        &self,
        p: &mut ProviderConfig,
        settings: serde_json::Value,
    ) -> std::result::Result<(), serde_json::Error>;
    /// Remove the provider's section.
    fn clear(&self, p: &mut ProviderConfig);
    /// Create the provider's settings watch, seeded from `p`: the slot the
    /// hub keeps and the seed the runtime builds the provider from.
    fn start(&self, p: &ProviderConfig) -> (Box<dyn SettingsSlot>, Box<dyn ProviderSeed>);
}

/// The hub's end of one provider's settings watch.
pub(crate) trait SettingsSlot: Send + Sync {
    /// The provider id (the hub looks slots up by it in tests).
    #[cfg(test)]
    fn id(&self) -> ProviderId;
    /// Push the provider's settings from `p` (or `None` when its section is
    /// absent) when they differ from the watch's value; an equal value wakes
    /// no receiver.
    fn apply(&self, p: &ProviderConfig);
    /// The watch's current value, `Debug`-formatted.
    #[cfg(test)]
    fn applied(&self) -> String;
    /// Whether the watch woke its receivers since the last call, as a
    /// receiver of its own sees it.
    #[cfg(test)]
    fn woke(&self) -> bool;
}

/// The runtime's end of one provider's settings watch, consumed to build it.
pub(crate) trait ProviderSeed: Send {
    /// The provider id.
    fn id(&self) -> ProviderId;
    /// Build the provider on its watch and `credentials`.
    fn build(self: Box<Self>, credentials: CredentialsSource) -> Box<dyn datamancer::Provider>;
}

/// The seeds for every compiled-in provider, in list order. Built only by
/// [`start`].
pub(crate) struct ProviderSeeds(Vec<Box<dyn ProviderSeed>>);

impl IntoIterator for ProviderSeeds {
    type Item = Box<dyn ProviderSeed>;
    type IntoIter = std::vec::IntoIter<Box<dyn ProviderSeed>>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

/// Start every compiled-in provider's settings watch from `p`: the hub's
/// slots and the runtime's seeds, one each per entry, in list order.
pub(crate) fn start(p: &ProviderConfig) -> (Vec<Box<dyn SettingsSlot>>, ProviderSeeds) {
    let (slots, seeds) = entries(p).iter().map(|e| e.start(p)).unzip();
    (slots, ProviderSeeds(seeds))
}

/// Alpaca equities.
pub(crate) struct AlpacaEntry;

impl DaemonProvider for AlpacaEntry {
    const ID: ProviderId = alpaca::PROVIDER_ID;
    const BROKERAGE: Option<ProviderId> = Some(alpaca::PROVIDER_ID);
    type Section = AlpacaSection;
    type Settings = AlpacaSettings;

    fn section(p: &ProviderConfig) -> Option<&AlpacaSection> {
        p.alpaca.as_ref()
    }

    fn section_mut(p: &mut ProviderConfig) -> &mut Option<AlpacaSection> {
        &mut p.alpaca
    }

    fn env_fallback_account(section: &AlpacaSection) -> Option<AccountType> {
        Some(section.account_type.into())
    }

    fn environment(section: &AlpacaSection) -> Option<Mode> {
        Some(section.account_type.into())
    }

    fn settings(section: &AlpacaSection) -> AlpacaSettings {
        AlpacaSettings {
            account_type: section.account_type.into(),
            history_feed: section.history_feed.map(Into::into),
        }
    }

    fn build(
        settings: SettingsSource<AlpacaSettings>,
        credentials: CredentialsSource,
    ) -> Box<dyn datamancer::Provider> {
        Box::new(AlpacaProvider::new(AlpacaProviderConfig {
            settings,
            credentials,
            ..Default::default()
        }))
    }
}

/// Alpaca crypto.
pub(crate) struct AlpacaCryptoEntry;

impl DaemonProvider for AlpacaCryptoEntry {
    const ID: ProviderId = alpaca_crypto::PROVIDER_ID;
    const BROKERAGE: Option<ProviderId> = Some(alpaca::PROVIDER_ID);
    type Section = AlpacaCryptoSection;
    type Settings = AlpacaCryptoSettings;

    fn section(p: &ProviderConfig) -> Option<&AlpacaCryptoSection> {
        p.alpaca_crypto.as_ref()
    }

    fn section_mut(p: &mut ProviderConfig) -> &mut Option<AlpacaCryptoSection> {
        &mut p.alpaca_crypto
    }

    fn env_fallback_account(section: &AlpacaCryptoSection) -> Option<AccountType> {
        Some(section.account_type.into())
    }

    fn environment(section: &AlpacaCryptoSection) -> Option<Mode> {
        Some(section.account_type.into())
    }

    fn settings(section: &AlpacaCryptoSection) -> AlpacaCryptoSettings {
        AlpacaCryptoSettings {
            account_type: section.account_type.into(),
            venue: section.venue.into(),
        }
    }

    fn build(
        settings: SettingsSource<AlpacaCryptoSettings>,
        credentials: CredentialsSource,
    ) -> Box<dyn datamancer::Provider> {
        Box::new(AlpacaCryptoProvider::new(AlpacaCryptoProviderConfig {
            settings,
            credentials,
            ..Default::default()
        }))
    }
}

/// Adapter from a [`DaemonProvider`] to the object-safe [`ProviderEntry`].
struct Entry<P>(PhantomData<fn() -> P>);

impl<P: DaemonProvider> ProviderEntry for Entry<P> {
    fn id(&self) -> ProviderId {
        P::ID
    }

    fn brokerage(&self) -> Option<ProviderId> {
        P::BROKERAGE
    }

    fn environment(&self, p: &ProviderConfig) -> Option<Mode> {
        P::section(p).and_then(P::environment)
    }

    fn enabled(&self, p: &ProviderConfig) -> bool {
        P::section(p).is_some()
    }

    fn env_fallback_account(&self, p: &ProviderConfig) -> Option<AccountType> {
        P::section(p).and_then(P::env_fallback_account)
    }

    fn validate(&self, p: &ProviderConfig) -> Result<()> {
        P::section(p).map_or(Ok(()), P::validate)
    }

    fn set_from_json(
        &self,
        p: &mut ProviderConfig,
        settings: serde_json::Value,
    ) -> std::result::Result<(), serde_json::Error> {
        *P::section_mut(p) = Some(crate::config::from_json_object(&settings)?);
        Ok(())
    }

    fn clear(&self, p: &mut ProviderConfig) {
        *P::section_mut(p) = None;
    }

    fn start(&self, p: &ProviderConfig) -> (Box<dyn SettingsSlot>, Box<dyn ProviderSeed>) {
        let (tx, rx) = watch::channel(P::section(p).map(P::settings));
        (
            Box::new(Slot::<P> {
                #[cfg(test)]
                observer: std::sync::Mutex::new(tx.subscribe()),
                tx,
            }),
            Box::new(Seed::<P> { rx }),
        )
    }
}

/// The sender half of a provider's settings watch.
struct Slot<P: DaemonProvider> {
    tx: watch::Sender<Option<P::Settings>>,
    #[cfg(test)]
    observer: std::sync::Mutex<watch::Receiver<Option<P::Settings>>>,
}

impl<P: DaemonProvider> SettingsSlot for Slot<P> {
    #[cfg(test)]
    fn id(&self) -> ProviderId {
        P::ID
    }

    fn apply(&self, p: &ProviderConfig) {
        let next = P::section(p).map(P::settings);
        self.tx.send_if_modified(|current| {
            let changed = *current != next;
            if changed {
                *current = next;
            }
            changed
        });
    }

    #[cfg(test)]
    fn applied(&self) -> String {
        format!("{:?}", *self.tx.borrow())
    }

    #[cfg(test)]
    fn woke(&self) -> bool {
        let mut observer = self.observer.lock().expect("observer lock");
        let woke = observer.has_changed().expect("the slot holds the sender");
        observer.mark_unchanged();
        woke
    }
}

/// The receiver half of a provider's settings watch.
struct Seed<P: DaemonProvider> {
    rx: watch::Receiver<Option<P::Settings>>,
}

impl<P: DaemonProvider> ProviderSeed for Seed<P> {
    fn id(&self) -> ProviderId {
        P::ID
    }

    fn build(self: Box<Self>, credentials: CredentialsSource) -> Box<dyn datamancer::Provider> {
        P::build(SettingsSource::Watch(self.rx), credentials)
    }
}

/// The entry for provider `id`, if one is compiled in.
pub(crate) fn find(p: &ProviderConfig, id: &ProviderId) -> Option<Box<dyn ProviderEntry>> {
    entries(p).into_iter().find(|e| e.id() == *id)
}

/// Tie one list element to its field's type.
fn entry<P: DaemonProvider>(_section: Option<&P::Section>) -> Box<dyn ProviderEntry> {
    Box::new(Entry::<P>(PhantomData))
}

/// Every compiled-in provider, in registration order. The destructure names
/// every field, so a new provider section cannot be added without a new
/// entry here.
pub(crate) fn entries(p: &ProviderConfig) -> Vec<Box<dyn ProviderEntry>> {
    let ProviderConfig {
        alpaca,
        alpaca_crypto,
        #[cfg(feature = "scripted-provider")]
        scripted,
    } = p;
    vec![
        entry::<AlpacaEntry>(alpaca.as_ref()),
        entry::<AlpacaCryptoEntry>(alpaca_crypto.as_ref()),
        #[cfg(feature = "scripted-provider")]
        entry::<crate::scripted::ScriptedEntry>(scripted.as_ref()),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;

    #[test]
    fn entries_list_every_compiled_provider_in_registration_order() {
        let ids: Vec<_> = entries(&ProviderConfig::default())
            .iter()
            .map(|e| e.id())
            .collect();
        let expected = vec![
            alpaca::PROVIDER_ID,
            alpaca_crypto::PROVIDER_ID,
            #[cfg(feature = "scripted-provider")]
            crate::scripted::PROVIDER_ID,
        ];
        assert_eq!(ids, expected);
        assert_eq!(crate::config::compiled_provider_ids(), expected);
    }

    #[test]
    fn provider_ids_and_env_fallback_follow_the_sections() {
        let cfg = Config::parse("[provider.alpaca_crypto]\naccount_type = \"live\"\n").unwrap();
        assert_eq!(cfg.provider_ids(), vec![alpaca_crypto::PROVIDER_ID]);
        assert_eq!(
            cfg.configured_providers(),
            vec![(alpaca_crypto::PROVIDER_ID, AccountType::Live)]
        );
    }

    #[cfg(feature = "scripted-provider")]
    #[test]
    fn scripted_is_enabled_but_takes_no_env_fallback() {
        let cfg = Config::parse("[provider.alpaca]\n\n[provider.scripted]\n").unwrap();
        assert_eq!(
            cfg.provider_ids(),
            vec![alpaca::PROVIDER_ID, crate::scripted::PROVIDER_ID]
        );
        assert_eq!(
            cfg.configured_providers(),
            vec![(alpaca::PROVIDER_ID, AccountType::Paper)]
        );
    }

    #[cfg(feature = "scripted-provider")]
    #[test]
    fn scripted_validation_keeps_its_message_and_its_place() {
        let err = Config::parse(
            "[provider.scripted]\nlive_interval_ms = 0\n\n[session]\nmax_backfill_days = 0\n",
        )
        .unwrap()
        .validate()
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("[provider.scripted].live_interval_ms must be greater than 0"),
            "{err}"
        );
    }
}
