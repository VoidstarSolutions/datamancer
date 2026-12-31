//! The one list of compiled-in provider entries.
//!
//! Every per-provider fact the config layer needs (its id, whether its
//! section is present, the brokerage whose key it takes, and its section
//! validation) lives on a [`DaemonProvider`] impl, and
//! [`entries`] is the single list that config validation and the id
//! accessors walk. The config hub (bootstrap, configure, remove, apply)
//! and runtime construction (`Config::build_runtime`, through the seeds)
//! walk it too.

use std::any::Any;
use std::marker::PhantomData;

use datamancer::providers::{
    AlpacaCryptoProvider, AlpacaCryptoProviderConfig, AlpacaCryptoSettings, AlpacaProvider,
    AlpacaProviderConfig, AlpacaSettings, SettingsSource, alpaca, alpaca_crypto,
};
use datamancer::{AlpacaCredentials, CredentialsSource, ProviderId};
use datamancer_provider::{Mode, ProviderCredentials};
use tokio::sync::watch;

use crate::brokerage::{AlpacaBrokerage, AnyBrokerage, Keyed};
use crate::config::{AlpacaCryptoSection, AlpacaSection, ProviderConfig};
use crate::credentials::KeySlot;
use crate::error::Result;

/// One compiled-in provider, described at the type level.
pub(crate) trait DaemonProvider: 'static {
    /// The id the provider registers via `Provider::id()`.
    const ID: ProviderId;
    /// The [`Brokerage`](crate::brokerage::Brokerage) whose key this entry
    /// holds, or `Keyless` for an entry that takes no key.
    type Keyed: Keyed;
    /// The provider's `[provider.*]` config section.
    type Section: Clone + serde::de::DeserializeOwned + serde::Serialize;
    /// The runtime settings the provider is built from.
    type Settings: Clone + PartialEq + std::fmt::Debug + Send + Sync + 'static;

    /// This provider's section within the provider block.
    fn section(p: &ProviderConfig) -> Option<&Self::Section>;

    /// This provider's section within the provider block, mutably.
    fn section_mut(p: &mut ProviderConfig) -> &mut Option<Self::Section>;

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
        credentials: CredentialsSource<KeyOf<Self>>,
    ) -> Box<dyn datamancer::Provider>;
}

/// The key type entry `P`'s provider reads.
pub(crate) type KeyOf<P> = <<P as DaemonProvider>::Keyed as Keyed>::Key;

/// Object-safe view of a [`DaemonProvider`] for the entry list.
pub(crate) trait ProviderEntry: Send + Sync {
    /// The provider id.
    fn id(&self) -> ProviderId;
    /// The brokerage whose key the entry holds, if it takes one.
    fn brokerage(&self) -> Option<&'static dyn AnyBrokerage>;
    /// The environment the entry's section names for its key, when the
    /// section is present and names one.
    fn environment(&self, p: &ProviderConfig) -> Option<Mode>;
    /// Whether the provider's section is present.
    fn enabled(&self, p: &ProviderConfig) -> bool;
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
    /// Make the provider's section in `to` what it is in `from`, absent
    /// included.
    fn copy(&self, from: &ProviderConfig, to: &mut ProviderConfig);
    /// Create the entry's key watch from what the store holds for it: the
    /// slot the credential hub keeps, `None` for an entry that takes no key,
    /// and the entry with its credential source.
    fn start_key(
        &self,
        stored: Option<&ProviderCredentials>,
    ) -> (Option<Box<dyn KeySlot>>, Box<dyn SourcedEntry>);
}

/// An entry whose credential source is made and whose settings watch is not.
pub(crate) trait SourcedEntry: Any + Send {
    /// Create the provider's settings watch, seeded from `p`: the slot the
    /// config hub keeps and the seed the runtime builds the provider from.
    fn start(self: Box<Self>, p: &ProviderConfig)
    -> (Box<dyn SettingsSlot>, Box<dyn ProviderSeed>);
}

/// Every compiled-in entry with its credential source, in list order. Built
/// only by the credential hub, for the config hub to [`start`].
pub(crate) struct SourcedEntries(pub(crate) Vec<Box<dyn SourcedEntry>>);

/// The hub's end of one provider's settings watch.
pub(crate) trait SettingsSlot: Send + Sync {
    /// Push the provider's settings from `p` (or `None` when its section is
    /// absent) when they differ from the watch's value; an equal value wakes
    /// no receiver.
    fn apply(&self, p: &ProviderConfig);
}

/// The runtime's end of one provider's settings and key watches, consumed to
/// build it.
pub(crate) trait ProviderSeed: Any + Send {
    /// The provider id, for a test that picks one seed.
    #[cfg(test)]
    fn id(&self) -> ProviderId;
    /// Build the provider on its two watches.
    fn build(self: Box<Self>) -> Box<dyn datamancer::Provider>;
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

/// Start the settings watch of each of `sourced` from `p`: the hub's slots
/// and the runtime's seeds, one each per entry, in list order.
pub(crate) fn start(
    sourced: SourcedEntries,
    p: &ProviderConfig,
) -> (Vec<Box<dyn SettingsSlot>>, ProviderSeeds) {
    let (slots, seeds) = sourced.0.into_iter().map(|e| e.start(p)).unzip();
    (slots, ProviderSeeds(seeds))
}

/// The receiving end of `P`'s settings watch, as the provider built from its
/// seed reads it.
#[cfg(test)]
pub(crate) fn settings_rx<P: DaemonProvider>(
    seeds: &ProviderSeeds,
) -> watch::Receiver<Option<P::Settings>> {
    seed_of::<P>(seeds).rx.clone()
}

/// The key watch the provider built from `P`'s seed reads.
#[cfg(test)]
pub(crate) fn keys_rx<P: DaemonProvider>(
    seeds: &ProviderSeeds,
) -> watch::Receiver<Option<KeyOf<P>>> {
    keys_of(&source_of::<P>(seeds))
}

/// The credential source the provider built from `P`'s seed is given.
#[cfg(test)]
pub(crate) fn source_of<P: DaemonProvider>(seeds: &ProviderSeeds) -> CredentialsSource<KeyOf<P>> {
    seed_of::<P>(seeds).source.clone()
}

#[cfg(test)]
fn seed_of<P: DaemonProvider>(seeds: &ProviderSeeds) -> &Seed<P> {
    let seed = seeds
        .0
        .iter()
        .find(|s| s.id() == P::ID)
        .unwrap_or_else(|| panic!("no seed for {}", P::ID));
    let seed: &dyn Any = seed.as_ref();
    seed.downcast_ref().expect("the seed of its id")
}

/// The watch `source` reads.
#[cfg(test)]
fn keys_of<K: Clone>(source: &CredentialsSource<K>) -> watch::Receiver<Option<K>> {
    match source {
        CredentialsSource::Watch { keys, .. } => keys.clone(),
        other => panic!("the daemon gives a watch: {other:?}"),
    }
}

#[cfg(test)]
impl SourcedEntries {
    /// Every entry, none of which is ever given a key.
    pub(crate) fn unkeyed() -> Self {
        crate::credentials::CredentialHub::without_store().1
    }

    /// Entry `P`'s credential source.
    pub(crate) fn source<P: DaemonProvider>(&self) -> CredentialsSource<KeyOf<P>> {
        self.0
            .iter()
            .find_map(|entry| {
                let entry: &dyn Any = entry.as_ref();
                entry.downcast_ref::<Sourced<P>>()
            })
            .unwrap_or_else(|| panic!("no entry {}", P::ID))
            .source
            .clone()
    }

    /// The key watch entry `P`'s source reads.
    pub(crate) fn keys<P: DaemonProvider>(&self) -> watch::Receiver<Option<KeyOf<P>>> {
        keys_of(&self.source::<P>())
    }
}

/// Alpaca equities.
pub(crate) struct AlpacaEntry;

impl DaemonProvider for AlpacaEntry {
    const ID: ProviderId = alpaca::PROVIDER_ID;
    type Keyed = AlpacaBrokerage;
    type Section = AlpacaSection;
    type Settings = AlpacaSettings;

    fn section(p: &ProviderConfig) -> Option<&AlpacaSection> {
        p.alpaca.as_ref()
    }

    fn section_mut(p: &mut ProviderConfig) -> &mut Option<AlpacaSection> {
        &mut p.alpaca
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
        credentials: CredentialsSource<AlpacaCredentials>,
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
    type Keyed = AlpacaBrokerage;
    type Section = AlpacaCryptoSection;
    type Settings = AlpacaCryptoSettings;

    fn section(p: &ProviderConfig) -> Option<&AlpacaCryptoSection> {
        p.alpaca_crypto.as_ref()
    }

    fn section_mut(p: &mut ProviderConfig) -> &mut Option<AlpacaCryptoSection> {
        &mut p.alpaca_crypto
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
        credentials: CredentialsSource<AlpacaCredentials>,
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

    fn brokerage(&self) -> Option<&'static dyn AnyBrokerage> {
        P::Keyed::brokerage()
    }

    fn environment(&self, p: &ProviderConfig) -> Option<Mode> {
        P::section(p).and_then(P::environment)
    }

    fn enabled(&self, p: &ProviderConfig) -> bool {
        P::section(p).is_some()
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

    fn copy(&self, from: &ProviderConfig, to: &mut ProviderConfig) {
        *P::section_mut(to) = P::section(from).cloned();
    }

    fn start_key(
        &self,
        stored: Option<&ProviderCredentials>,
    ) -> (Option<Box<dyn KeySlot>>, Box<dyn SourcedEntry>) {
        let (slot, source) = P::Keyed::start(&P::ID, stored);
        (slot, Box::new(Sourced::<P> { source }))
    }
}

/// `P` with its credential source.
struct Sourced<P: DaemonProvider> {
    source: CredentialsSource<KeyOf<P>>,
}

impl<P: DaemonProvider> SourcedEntry for Sourced<P> {
    fn start(
        self: Box<Self>,
        p: &ProviderConfig,
    ) -> (Box<dyn SettingsSlot>, Box<dyn ProviderSeed>) {
        let (tx, rx) = watch::channel(P::section(p).map(P::settings));
        let source = self.source;
        (
            Box::new(Slot::<P> { tx }),
            Box::new(Seed::<P> { rx, source }),
        )
    }
}

/// The sender half of a provider's settings watch.
struct Slot<P: DaemonProvider> {
    tx: watch::Sender<Option<P::Settings>>,
}

impl<P: DaemonProvider> SettingsSlot for Slot<P> {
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
}

/// The receiver half of a provider's settings watch, and its credential
/// source.
struct Seed<P: DaemonProvider> {
    rx: watch::Receiver<Option<P::Settings>>,
    source: CredentialsSource<KeyOf<P>>,
}

impl<P: DaemonProvider> ProviderSeed for Seed<P> {
    #[cfg(test)]
    fn id(&self) -> ProviderId {
        P::ID
    }

    fn build(self: Box<Self>) -> Box<dyn datamancer::Provider> {
        P::build(SettingsSource::Watch(self.rx), self.source)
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
        #[cfg(test)]
        solo,
    } = p;
    vec![
        entry::<AlpacaEntry>(alpaca.as_ref()),
        entry::<AlpacaCryptoEntry>(alpaca_crypto.as_ref()),
        #[cfg(feature = "scripted-provider")]
        entry::<crate::scripted::ScriptedEntry>(scripted.as_ref()),
        #[cfg(test)]
        entry::<crate::solo::SoloEntry>(solo.as_ref()),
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
            crate::solo::PROVIDER_ID,
        ];
        assert_eq!(ids, expected);
        assert_eq!(crate::config::compiled_provider_ids(), expected);
    }

    #[test]
    fn provider_ids_and_keyed_providers_follow_the_sections() {
        let cfg = Config::parse("[provider.alpaca_crypto]\naccount_type = \"live\"\n").unwrap();
        assert_eq!(cfg.provider_ids(), vec![alpaca_crypto::PROVIDER_ID]);
        assert_eq!(cfg.keyed_providers(), vec![alpaca_crypto::PROVIDER_ID]);
    }

    #[cfg(feature = "scripted-provider")]
    #[test]
    fn scripted_is_enabled_but_takes_no_key() {
        let cfg = Config::parse("[provider.alpaca]\n\n[provider.scripted]\n").unwrap();
        assert_eq!(
            cfg.provider_ids(),
            vec![alpaca::PROVIDER_ID, crate::scripted::PROVIDER_ID]
        );
        assert_eq!(cfg.keyed_providers(), vec![alpaca::PROVIDER_ID]);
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
