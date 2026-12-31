//! The brokerages this daemon serves: what each one's key is, and which of
//! the daemon's entries it reaches.
//!
//! A brokerage is what a key belongs to; an entry is a datamancer provider.
//! Everything the daemon knows of a brokerage's key is on its [`Brokerage`]
//! impl. Each entry names its brokerage by type ([`DaemonProvider::Keyed`]),
//! so the table is read from the entry list: one Alpaca key pair serves both
//! Alpaca entries, `alpaca` -> `alpaca`, `alpaca-crypto`. The ops that name a
//! brokerage (`check-credentials`, `provider-status`) take it in a field
//! called `brokerage` and parse it into a [`BrokerageId`] here, apart from
//! the other ops' `provider` entry id.
//!
//! [`DaemonProvider::Keyed`]: crate::provider_entries::DaemonProvider::Keyed

use std::any::Any;
use std::collections::BTreeMap;
use std::fmt;
use std::marker::PhantomData;
use std::sync::Arc;

use datamancer::providers::credentials::{KeyParts, KeyShape, ProviderKey};
use datamancer::providers::key_check::{KeyCheck, Unsendable, unsendable};
use datamancer::providers::{AccountType, alpaca};
use datamancer::{AlpacaCredentials, CredentialsSource, KeyIdentity};
use datamancer_core::ProviderId;
use datamancer_provider::{Mode, ProviderCredentials};
use futures::future::BoxFuture;

use crate::config::{AlpacaCryptoSection, AlpacaSection, HistoryFeedCfg, ProviderConfig};
use crate::control::{Code, Refusal, refusal};
use crate::credentials::{self, KeySlot};
use crate::provider_entries;

/// Everything the daemon knows about one brokerage's key.
pub(crate) trait Brokerage: 'static {
    /// The brokerage's id, as the wire writes it.
    const ID: ProviderId;
    /// The key its entries take.
    type Key: ProviderKey;

    /// Ask the brokerage whether it takes `key` in `mode`, with one
    /// read-only request.
    fn check(mode: Mode, key: Self::Key) -> impl Future<Output = KeyCheck> + Send;

    /// Write the sections `options` ask for in `mode`.
    ///
    /// # Errors
    ///
    /// The refusal of the first option that cannot be applied. It quotes no
    /// option's value.
    fn provision(
        mode: Mode,
        options: &BTreeMap<String, String>,
        to: &mut ProviderConfig,
    ) -> Result<(), Refusal>;
}

/// What an entry is keyed by: a [`Brokerage`], or `Keyless`.
pub(crate) trait Keyed: 'static {
    /// The key the entry's provider reads.
    type Key: Clone + Send + Sync + 'static;

    /// The brokerage whose key the entry takes, if it takes one.
    fn brokerage() -> Option<&'static dyn AnyBrokerage>;

    /// Start `entry`'s key watch from what the store holds for it: the slot
    /// the hub keeps, `None` for an entry that takes no key, and the source
    /// the provider is built from.
    fn start(
        entry: &ProviderId,
        stored: Option<&ProviderCredentials>,
    ) -> (Option<Box<dyn KeySlot>>, CredentialsSource<Self::Key>);
}

impl<B: Brokerage> Keyed for B {
    type Key = B::Key;

    fn brokerage() -> Option<&'static dyn AnyBrokerage> {
        Some(const { &Erased::<B>(PhantomData) })
    }

    fn start(
        entry: &ProviderId,
        stored: Option<&ProviderCredentials>,
    ) -> (Option<Box<dyn KeySlot>>, CredentialsSource<B::Key>) {
        let (slot, source) = credentials::start::<B>(entry, stored);
        (Some(slot), source)
    }
}

/// An entry that takes no key.
#[cfg(feature = "scripted-provider")]
pub(crate) struct Keyless;

/// The key of a [`Keyless`] entry: there is none.
#[cfg(feature = "scripted-provider")]
#[derive(Clone)]
pub(crate) enum NoKey {}

#[cfg(feature = "scripted-provider")]
impl Keyed for Keyless {
    type Key = NoKey;

    fn brokerage() -> Option<&'static dyn AnyBrokerage> {
        None
    }

    fn start(
        _entry: &ProviderId,
        _stored: Option<&ProviderCredentials>,
    ) -> (Option<Box<dyn KeySlot>>, CredentialsSource<NoKey>) {
        let never = CredentialsSource::Watch {
            keys: tokio::sync::watch::channel(None).1,
            refusals: datamancer::Refusals::new(),
        };
        (None, never)
    }
}

/// Object-safe view of a [`Brokerage`].
pub(crate) trait AnyBrokerage: Send + Sync {
    /// [`Brokerage::ID`].
    fn id(&self) -> ProviderId;
    /// [`BrokerageId::key`].
    fn key(&self, given: &ProviderCredentials) -> Result<BrokerageKey, KeyFault>;
    /// [`Brokerage::provision`].
    fn provision(
        &self,
        mode: Mode,
        options: &BTreeMap<String, String>,
        to: &mut ProviderConfig,
    ) -> Result<(), Refusal>;
}

/// Adapter from a [`Brokerage`] to [`AnyBrokerage`].
struct Erased<B>(PhantomData<fn() -> B>);

impl<B: Brokerage> AnyBrokerage for Erased<B> {
    fn id(&self) -> ProviderId {
        B::ID
    }

    fn key(&self, given: &ProviderCredentials) -> Result<BrokerageKey, KeyFault> {
        read::<B>(given).map(BrokerageKey::taken::<B>)
    }

    fn provision(
        &self,
        mode: Mode,
        options: &BTreeMap<String, String>,
        to: &mut ProviderConfig,
    ) -> Result<(), Refusal> {
        B::provision(mode, options, to)
    }
}

/// The key `given` holds for `B`: the one place credentials become a
/// brokerage's key.
///
/// # Errors
///
/// The [`KeyFault`] that keeps it from being one.
pub(crate) fn read<B: Brokerage>(given: &ProviderCredentials) -> Result<B::Key, KeyFault> {
    let key = B::Key::from_credentials(given).ok_or(KeyFault::WrongShape {
        takes: KeyShape::of::<B::Key>(),
    })?;
    match unsendable(&key) {
        None => Ok(key),
        Some(why) => Err(KeyFault::Unsendable { why }),
    }
}

/// Why credentials are not a brokerage's key. Names no part of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum KeyFault {
    /// They are of another shape than the one the brokerage takes.
    WrongShape {
        /// The shape it takes.
        takes: KeyShape,
    },
    /// They hold a key no check would send.
    Unsendable {
        /// Why.
        why: Unsendable,
    },
}

/// A key some brokerage took: its shape is right and it can be sent. It
/// stays that brokerage's, whose entries alone take it
/// ([`of`](Self::of)). `Debug` shows nothing of it.
#[derive(Clone)]
pub(crate) struct BrokerageKey(Arc<dyn AnyKey>);

impl BrokerageKey {
    /// `key`, which [`read`] gave for `B`.
    pub(crate) fn taken<B: Brokerage>(key: B::Key) -> Self {
        Self(Arc::new(Typed::<B>(key)))
    }

    /// The key as `B`'s own type, or `None` when it is another brokerage's,
    /// one with the same key type included.
    pub(crate) fn of<B: Brokerage>(&self) -> Option<&B::Key> {
        let key: &dyn Any = &*self.0;
        key.downcast_ref::<Typed<B>>().map(|typed| &typed.0)
    }

    /// Which key this is, without its secret.
    pub(crate) fn identity(&self) -> KeyIdentity {
        self.0.identity()
    }

    /// The key's public id, if it has one.
    pub(crate) fn key_id(&self) -> Option<&str> {
        self.0.key_id()
    }

    /// [`Brokerage::check`] this key in `mode`.
    pub(crate) fn check(&self, mode: Mode) -> BoxFuture<'static, KeyCheck> {
        self.0.check(mode)
    }
}

impl fmt::Debug for BrokerageKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BrokerageKey(..)")
    }
}

/// Object-safe view of a [`Typed`] key.
trait AnyKey: Any + Send + Sync {
    fn identity(&self) -> KeyIdentity;
    fn key_id(&self) -> Option<&str>;
    fn check(&self, mode: Mode) -> BoxFuture<'static, KeyCheck>;
}

/// `B`'s key, told apart by type from another brokerage's.
struct Typed<B: Brokerage>(B::Key);

impl<B: Brokerage> AnyKey for Typed<B> {
    fn identity(&self) -> KeyIdentity {
        KeyIdentity::of(&self.0)
    }

    fn key_id(&self) -> Option<&str> {
        KeyParts::of(&self.0).key_id()
    }

    fn check(&self, mode: Mode) -> BoxFuture<'static, KeyCheck> {
        Box::pin(B::check(mode, self.0.clone()))
    }
}

/// Alpaca: one key pair for its stock and crypto entries.
pub(crate) struct AlpacaBrokerage;

/// Alpaca's one option, and its values.
const DATA_PLAN: &str = "data_plan";
const BASIC: &str = "basic";
const ALGO_TRADER_PLUS: &str = "algo_trader_plus";

impl Brokerage for AlpacaBrokerage {
    const ID: ProviderId = alpaca::PROVIDER_ID;
    type Key = AlpacaCredentials;

    async fn check(mode: Mode, key: AlpacaCredentials) -> KeyCheck {
        let account_type = match mode {
            Mode::Paper => AccountType::Paper,
            Mode::Live => AccountType::Live,
        };
        alpaca::check_key(account_type, &key).await
    }

    fn provision(
        mode: Mode,
        options: &BTreeMap<String, String>,
        to: &mut ProviderConfig,
    ) -> Result<(), Refusal> {
        to.alpaca = Some(AlpacaSection {
            account_type: mode.into(),
            history_feed: Some(history_feed(options)?),
        });
        to.alpaca_crypto = Some(AlpacaCryptoSection {
            account_type: mode.into(),
            venue: crate::config::CryptoVenueCfg::default(),
        });
        Ok(())
    }
}

/// The history feed Alpaca's `options` choose: always named, so `basic` never
/// asks for SIP.
fn history_feed(options: &BTreeMap<String, String>) -> Result<HistoryFeedCfg, Refusal> {
    if let Some(unknown) = options.keys().find(|name| *name != DATA_PLAN) {
        return Err(refusal(
            Code::UnknownConfigField,
            format!("alpaca has no option {unknown:?}"),
        ));
    }
    match options.get(DATA_PLAN).map(String::as_str) {
        None | Some(BASIC) => Ok(HistoryFeedCfg::Iex),
        Some(ALGO_TRADER_PLUS) => Ok(HistoryFeedCfg::Sip),
        Some(_) => Err(refusal(
            Code::BadRequest,
            format!("{DATA_PLAN} is {BASIC} or {ALGO_TRADER_PLUS}"),
        )),
    }
}

/// A brokerage some entry names, with its entries in registration order,
/// the order `provider-status` lists them. Only
/// [`from_wire`](Self::from_wire) and [`all`] make one, so holding one means
/// the daemon serves it. Two are equal when their ids are.
#[derive(Clone)]
pub(crate) struct BrokerageId {
    id: ProviderId,
    brokerage: &'static dyn AnyBrokerage,
    entries: Vec<ProviderId>,
}

impl PartialEq for BrokerageId {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl Eq for BrokerageId {}

impl fmt::Debug for BrokerageId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BrokerageId")
            .field("id", &self.id)
            .field("entries", &self.entries)
            .finish_non_exhaustive()
    }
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

    /// The key `given` holds for this brokerage.
    ///
    /// # Errors
    ///
    /// The [`KeyFault`] that keeps it from being one.
    pub(crate) fn key(&self, given: &ProviderCredentials) -> Result<BrokerageKey, KeyFault> {
        self.brokerage.key(given)
    }

    /// The refusal of credentials of another shape than `takes`, the one
    /// this brokerage takes, for the ops that name a brokerage.
    pub(crate) fn wrong_shape(&self, takes: KeyShape) -> Refusal {
        refusal(
            Code::BadRequest,
            format!("{} takes an {}", self.id.as_str(), takes.name()),
        )
    }

    /// [`Brokerage::provision`].
    ///
    /// # Errors
    ///
    /// The refusal of the first option that cannot be applied.
    pub(crate) fn provision(
        &self,
        mode: Mode,
        options: &BTreeMap<String, String>,
        to: &mut ProviderConfig,
    ) -> Result<(), Refusal> {
        self.brokerage.provision(mode, options, to)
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
        let Some(described) = entry.brokerage() else {
            continue;
        };
        let id = described.id();
        match brokerages.iter_mut().find(|brokerage| brokerage.id == id) {
            Some(brokerage) => brokerage.entries.push(entry.id()),
            None => brokerages.push(BrokerageId {
                id,
                brokerage: described,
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
        let solo = BrokerageId::from_wire(&crate::solo::PROVIDER_ID).expect("in the table");
        assert_eq!(all().collect::<Vec<_>>(), [alpaca, solo]);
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
