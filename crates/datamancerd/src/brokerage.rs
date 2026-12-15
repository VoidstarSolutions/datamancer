//! The brokerages this daemon serves, and which of its entries each one's
//! key reaches.
//!
//! A brokerage is what a key belongs to; an entry is a datamancer provider.
//! Each entry names its brokerage ([`DaemonProvider::BROKERAGE`]), so the
//! table is read from the entry list: one Alpaca key pair serves both Alpaca
//! entries, `alpaca` -> `alpaca`, `alpaca-crypto`. The ops that name a
//! brokerage (`check-credentials`, `provider-status`) take it in a field
//! called `brokerage` and parse it into a [`BrokerageId`] here, apart from
//! the other ops' `provider` entry id.
//!
//! [`DaemonProvider::BROKERAGE`]: crate::provider_entries::DaemonProvider::BROKERAGE

use datamancer_core::ProviderId;

use crate::config::ProviderConfig;
use crate::provider_entries;

/// A brokerage some entry names, with its entries in registration order,
/// the order `provider-status` lists them. Only
/// [`from_wire`](Self::from_wire) and [`all`] make one, so holding one means
/// the daemon serves it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct BrokerageId {
    id: ProviderId,
    entries: Vec<ProviderId>,
}

impl BrokerageId {
    /// The brokerage a wire id names, or `None` when the daemon does not
    /// serve one by that id (an entry id such as `alpaca-crypto` included).
    pub(crate) fn from_wire(id: &ProviderId) -> Option<Self> {
        all().find(|brokerage| brokerage.id == *id)
    }

    /// The brokerage's id, as the wire writes it.
    pub(crate) fn id(&self) -> &ProviderId {
        &self.id
    }

    /// The entries the brokerage's key reaches.
    pub(crate) fn entries(&self) -> &[ProviderId] {
        &self.entries
    }

    /// The brokerage's key, as `held` reads each entry's: the key the first
    /// of its entries holding one holds. A held-key check sends this key and
    /// `provider-status` judges it, each through here, so the two never pick
    /// apart.
    pub(crate) fn key_of<T>(&self, held: impl FnMut(&ProviderId) -> Option<T>) -> Option<T> {
        self.entries.iter().find_map(held)
    }
}

/// Every brokerage, in the order its first entry registers.
pub(crate) fn all() -> impl Iterator<Item = BrokerageId> {
    let mut brokerages: Vec<BrokerageId> = Vec::new();
    for entry in provider_entries::entries(&ProviderConfig::default()) {
        let Some(id) = entry.brokerage() else {
            continue;
        };
        match brokerages.iter_mut().find(|brokerage| brokerage.id == id) {
            Some(brokerage) => brokerage.entries.push(entry.id()),
            None => brokerages.push(BrokerageId {
                id,
                entries: vec![entry.id()],
            }),
        }
    }
    brokerages.into_iter()
}

#[cfg(test)]
mod tests {
    use datamancer_core::ProviderId;

    use super::{BrokerageId, all};

    #[test]
    fn alpaca_holds_both_entries() {
        let alpaca =
            BrokerageId::from_wire(&ProviderId::from_static("alpaca")).expect("in the table");
        assert_eq!(alpaca.id(), &ProviderId::from_static("alpaca"));
        assert_eq!(
            alpaca.entries(),
            [
                ProviderId::from_static("alpaca"),
                ProviderId::from_static("alpaca-crypto")
            ]
        );
        assert_eq!(all().collect::<Vec<_>>(), [alpaca]);
    }

    #[test]
    fn the_brokerages_key_is_the_first_holding_entrys() {
        let alpaca = BrokerageId::from_wire(&ProviderId::from_static("alpaca")).expect("alpaca");
        let held = |entry: &ProviderId| (entry.as_str() == "alpaca-crypto").then_some("crypto's");
        assert_eq!(
            alpaca.key_of(held),
            Some("crypto's"),
            "an entry holding none is passed"
        );
        let both = |entry: &ProviderId| Some(entry.as_str().to_owned());
        assert_eq!(
            alpaca.key_of(both).as_deref(),
            Some("alpaca"),
            "the first entry wins"
        );
        assert_eq!(alpaca.key_of(|_| None::<()>), None);
    }

    #[test]
    fn an_entry_id_that_is_not_a_brokerage_is_none() {
        for id in ["alpaca-crypto", "scripted", "yahoo"] {
            assert!(
                BrokerageId::from_wire(&ProviderId::from_static(id)).is_none(),
                "{id}"
            );
        }
    }
}
