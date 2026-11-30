//! The one list of compiled-in provider entries.
//!
//! Every per-provider fact the config layer needs (its id, whether its
//! section is present, whether the legacy `ALPACA_*` env fallback applies,
//! and its section validation) lives on a [`DaemonProvider`] impl, and
//! [`entries`] is the single list that config validation and the id
//! accessors walk.

use std::marker::PhantomData;

use datamancer::providers::{
    AccountType, AlpacaCryptoSettings, AlpacaSettings, alpaca, alpaca_crypto,
};

use crate::config::{AlpacaCryptoSection, AlpacaSection, ProviderConfig};
use crate::error::Result;

/// One compiled-in provider, described at the type level.
pub(crate) trait DaemonProvider: 'static {
    /// The id the provider registers via `Provider::id()`.
    const ID: &'static str;
    /// The provider's `[provider.*]` config section.
    type Section: Clone
        + PartialEq
        + serde::Serialize
        + serde::de::DeserializeOwned
        + Send
        + Sync
        + 'static;
    /// The runtime settings the provider is built from.
    type Settings: Clone + PartialEq + std::fmt::Debug + Send + Sync + 'static;

    /// This provider's section within the provider block.
    fn section(p: &ProviderConfig) -> Option<&Self::Section>;

    /// The account type the legacy `ALPACA_*` env fallback applies to, or
    /// `None` when that fallback does not apply to this provider.
    fn env_fallback_account(section: &Self::Section) -> Option<AccountType>;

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
}

/// Object-safe view of a [`DaemonProvider`] for the entry list.
pub(crate) trait ProviderEntry: Send + Sync {
    /// The provider id.
    fn id(&self) -> &'static str;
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
}

/// Alpaca equities.
pub(crate) struct AlpacaEntry;

impl DaemonProvider for AlpacaEntry {
    const ID: &'static str = alpaca::PROVIDER_ID;
    type Section = AlpacaSection;
    type Settings = AlpacaSettings;

    fn section(p: &ProviderConfig) -> Option<&AlpacaSection> {
        p.alpaca.as_ref()
    }

    fn env_fallback_account(section: &AlpacaSection) -> Option<AccountType> {
        Some(section.account_type.into())
    }

    fn settings(section: &AlpacaSection) -> AlpacaSettings {
        AlpacaSettings {
            account_type: section.account_type.into(),
            history_feed: section.history_feed.map(Into::into),
        }
    }
}

/// Alpaca crypto.
pub(crate) struct AlpacaCryptoEntry;

impl DaemonProvider for AlpacaCryptoEntry {
    const ID: &'static str = alpaca_crypto::PROVIDER_ID;
    type Section = AlpacaCryptoSection;
    type Settings = AlpacaCryptoSettings;

    fn section(p: &ProviderConfig) -> Option<&AlpacaCryptoSection> {
        p.alpaca_crypto.as_ref()
    }

    fn env_fallback_account(section: &AlpacaCryptoSection) -> Option<AccountType> {
        Some(section.account_type.into())
    }

    fn settings(section: &AlpacaCryptoSection) -> AlpacaCryptoSettings {
        AlpacaCryptoSettings {
            account_type: section.account_type.into(),
            venue: section.venue.into(),
        }
    }
}

/// Adapter from a [`DaemonProvider`] to the object-safe [`ProviderEntry`].
struct Entry<P>(PhantomData<fn() -> P>);

impl<P: DaemonProvider> ProviderEntry for Entry<P> {
    fn id(&self) -> &'static str {
        P::ID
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
