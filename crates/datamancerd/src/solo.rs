//! A test-only brokerage keyed by one API key, with one entry of the same id.
//! It keeps the daemon's key code from assuming Alpaca's shape. Compiled into
//! unit tests alone, so no built daemon knows it.
//!
//! What its check answers is written in the key: one starting `reject-` is
//! refused, any other sendable key is accepted.

use std::collections::BTreeMap;
use std::sync::{Mutex, PoisonError};

use async_trait::async_trait;
use datamancer::CredentialsSource;
use datamancer::providers::SettingsSource;
use datamancer::providers::credentials::{ApiKeyShape, ProviderKey};
use datamancer::providers::key_check::{KeyCheck, ShownReason};
use datamancer_core::{
    Error, EventKind, HistoryRequest, Instrument, LiveHandle, Provider, ProviderData,
    ProviderEvent, ProviderId, Result, StartError, Surface,
};
use datamancer_provider::{Mode, Secret};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;

use crate::brokerage::Brokerage;
use crate::config::ProviderConfig;
use crate::control::{Code, Refusal, refusal};
use crate::provider_entries::DaemonProvider;

/// The id of the brokerage and of its one entry.
pub(crate) const PROVIDER_ID: ProviderId = ProviderId::from_static("solo");

/// Solo's one API key.
#[derive(Debug, Clone)]
pub(crate) struct SoloKey(Secret);

impl ProviderKey for SoloKey {
    type Shape = ApiKeyShape;

    fn from_parts(key: &Secret) -> Self {
        Self(key.clone())
    }

    fn parts(&self) -> &Secret {
        &self.0
    }
}

/// The brokerage.
pub(crate) struct SoloBrokerage;

impl Brokerage for SoloBrokerage {
    const ID: ProviderId = PROVIDER_ID;
    type Key = SoloKey;

    async fn check(_mode: Mode, key: SoloKey) -> KeyCheck {
        if key.0.expose().starts_with("reject-") {
            KeyCheck::Rejected {
                reason: ShownReason::for_tests("no such key"),
            }
        } else {
            KeyCheck::Accepted
        }
    }

    fn provision(
        _mode: Mode,
        options: &BTreeMap<String, String>,
        to: &mut ProviderConfig,
    ) -> std::result::Result<(), Refusal> {
        if let Some(unknown) = options.keys().next() {
            return Err(refusal(
                Code::UnknownConfigField,
                format!("solo has no option {unknown:?}"),
            ));
        }
        to.solo = Some(SoloSection {});
        Ok(())
    }
}

/// The `[provider.solo]` section, which has no settings.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SoloSection {}

/// The entry.
pub(crate) struct SoloEntry;

impl DaemonProvider for SoloEntry {
    const ID: ProviderId = PROVIDER_ID;
    type Keyed = SoloBrokerage;
    type Section = SoloSection;
    type Settings = SoloSection;

    fn section(p: &ProviderConfig) -> Option<&SoloSection> {
        p.solo.as_ref()
    }

    fn section_mut(p: &mut ProviderConfig) -> &mut Option<SoloSection> {
        &mut p.solo
    }

    fn settings(section: &SoloSection) -> SoloSection {
        section.clone()
    }

    fn build(
        settings: SettingsSource<SoloSection>,
        credentials: CredentialsSource<SoloKey>,
    ) -> Box<dyn Provider> {
        Box::new(SoloProvider::new(settings, credentials))
    }
}

/// A provider that serves nothing and records what its source gives.
pub(crate) struct SoloProvider {
    settings: SettingsSource<SoloSection>,
    given: Mutex<Given>,
}

struct Given {
    source: CredentialsSource<SoloKey>,
    keys: Vec<String>,
}

impl SoloProvider {
    /// A provider on `source`, having read the key it holds now.
    pub(crate) fn new(
        settings: SettingsSource<SoloSection>,
        source: CredentialsSource<SoloKey>,
    ) -> Self {
        let CredentialsSource::Watch { keys, .. } = &source else {
            panic!("the daemon gives a watch: {source:?}");
        };
        let first = text(keys.borrow().as_ref());
        Self {
            settings,
            given: Mutex::new(Given {
                source,
                keys: vec![first],
            }),
        }
    }

    /// Every key the source gave, oldest first, and an empty text for
    /// each time it gave none. The source is read here, so of several given
    /// since the last call only the latest shows.
    pub(crate) fn given(&self) -> Vec<String> {
        let mut given = self.given.lock().unwrap_or_else(PoisonError::into_inner);
        let Given { source, keys: seen } = &mut *given;
        let CredentialsSource::Watch { keys, .. } = source else {
            unreachable!("`new` took a watch");
        };
        if keys.has_changed().unwrap_or(false) {
            seen.push(text(keys.borrow_and_update().as_ref()));
        }
        seen.clone()
    }
}

fn text(key: Option<&SoloKey>) -> String {
    key.map_or_else(String::new, |key| key.0.expose().to_owned())
}

#[async_trait]
impl Provider for SoloProvider {
    fn id(&self) -> ProviderId {
        PROVIDER_ID
    }

    fn enabled(&self) -> bool {
        self.settings.current().is_some()
    }

    fn supports(&self, _: &Instrument, _: EventKind, _: Surface) -> bool {
        false
    }

    async fn start_live(
        &self,
        _sink: mpsc::Sender<ProviderEvent>,
    ) -> std::result::Result<Box<dyn LiveHandle>, StartError> {
        Err(StartError::ProviderDisabled)
    }

    async fn fetch_history(
        &self,
        _request: HistoryRequest,
        _sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        Ok(())
    }

    /// No data, or `Unauthenticated` while the source holds no key.
    async fn latest(&self, _: &Instrument, _: EventKind) -> Result<Option<ProviderData>> {
        match self.given().last() {
            Some(key) if !key.is_empty() => Ok(None),
            _ => Err(Error::Unauthenticated {
                provider: PROVIDER_ID,
                message: "no key".to_owned(),
            }),
        }
    }
}
