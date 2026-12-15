//! Sink-local symbol interning.
//!
//! The data plane carries a compact [`SymbolId`] instead of the heap-backed
//! [`Instrument`]. A [`SymbolTable`] interns `Instrument -> SymbolId` at the
//! source (per client service) and produces [`SymbolAnnouncement`]s that the
//! announcement service publishes so a subscriber can rebuild the reverse
//! `SymbolId -> Instrument` mapping in a [`SymbolResolver`].
//!
//! `SymbolId` is **not** a global identity — it is a per-service compaction
//! handle. Two independent tables may assign the same id to different
//! instruments. Cross-client `seq` agreement does not depend on the id: `seq`
//! is carried verbatim from the source-stamped event.

use std::collections::HashMap;

use datamancer_core::{Instrument, ParseInstrumentError, ProviderId};
use iceoryx2::prelude::ZeroCopySend;

/// The most bytes an [`Instrument::key`] has, and so the room a
/// [`SymbolAnnouncement`] holds: the longest provider id, the `:`, and the
/// longest symbol. Every instrument's key fits.
pub const INSTRUMENT_KEY_CAPACITY: usize = ProviderId::MAX_LEN + 1 + Instrument::MAX_SYMBOL_LEN;

/// A per-service compaction handle for an [`Instrument`] on the wire.
///
/// `#[repr(C)]` `Copy` POD (`ZeroCopySend` requires `repr(C)`) so it embeds in
/// the zero-copy payloads.
/// Real instruments are interned densely from `0`; [`SymbolId::CONNECTION`] is
/// reserved for connection-scoped controls and is never assigned to a real
/// instrument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, ZeroCopySend)]
#[repr(C)]
pub struct SymbolId(pub u32);

impl SymbolId {
    /// Reserved id for connection-scoped controls (`SessionClosing`). Never
    /// assigned to a real instrument, so subscribers can route it distinctly.
    pub const CONNECTION: SymbolId = SymbolId(u32::MAX);
}

/// Why an announcement's bytes, written by another process, are not an
/// instrument key.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum SymbolDecodeError {
    /// The announcement claims more key bytes than its buffer holds.
    ClaimedLengthOverCapacity {
        /// The length the announcement claims.
        len: usize,
    },
    /// The bytes are not UTF-8.
    InvalidUtf8(std::str::Utf8Error),
    /// The text is not an [`Instrument::key`].
    InvalidKey(ParseInstrumentError),
}

impl std::fmt::Display for SymbolDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ClaimedLengthOverCapacity { len } => write!(
                f,
                "announcement claims {len} key bytes, over its {INSTRUMENT_KEY_CAPACITY}-byte buffer"
            ),
            Self::InvalidUtf8(_) => f.write_str("announced instrument key is not utf-8"),
            Self::InvalidKey(_) => f.write_str("announced text is not an instrument key"),
        }
    }
}

impl std::error::Error for SymbolDecodeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ClaimedLengthOverCapacity { .. } => None,
            Self::InvalidUtf8(e) => Some(e),
            Self::InvalidKey(e) => Some(e),
        }
    }
}

/// A POD announcement mapping a [`SymbolId`] to its instrument, carried as
/// the UTF-8 bytes of [`Instrument::key`].
///
/// Published on the low-rate announcement service so subscribers (including
/// late joiners draining history) can resolve `SymbolId -> Instrument`.
/// Treated as an idempotent upsert keyed by `id`.
///
/// The key sits in a fixed byte array with its length beside it, rather
/// than in a container whose slice view trusts its stored length: the
/// length comes from another process, so decoding checks it.
#[derive(Clone, Copy, ZeroCopySend)]
#[repr(C)]
pub struct SymbolAnnouncement {
    pub id: SymbolId,
    len: u16,
    key: [u8; INSTRUMENT_KEY_CAPACITY],
}

// The length field holds every key length.
const _: () = assert!(INSTRUMENT_KEY_CAPACITY <= u16::MAX as usize);

impl SymbolAnnouncement {
    /// The announcement of `instrument` under `id`.
    fn new(id: SymbolId, instrument: &Instrument) -> Self {
        Self::from_raw(id, instrument.key().as_bytes())
    }

    /// An announcement of `bytes`, unchecked beyond their length.
    ///
    /// Panics if `bytes` exceed [`INSTRUMENT_KEY_CAPACITY`]; no key does.
    pub(crate) fn from_raw(id: SymbolId, bytes: &[u8]) -> Self {
        let mut key = [0; INSTRUMENT_KEY_CAPACITY];
        key[..bytes.len()].copy_from_slice(bytes);
        Self {
            id,
            len: u16::try_from(bytes.len()).expect("the capacity fits a u16"),
            key,
        }
    }

    /// The announced key's bytes, if the claimed length fits.
    fn key_bytes(&self) -> Result<&[u8], SymbolDecodeError> {
        let len = usize::from(self.len);
        self.key
            .get(..len)
            .ok_or(SymbolDecodeError::ClaimedLengthOverCapacity { len })
    }

    /// Decode the announced instrument.
    ///
    /// # Errors
    ///
    /// [`SymbolDecodeError`] if the bytes are not an [`Instrument::key`],
    /// which only an announcement no sink of this build sent can be.
    pub fn instrument(&self) -> Result<Instrument, SymbolDecodeError> {
        let text =
            std::str::from_utf8(self.key_bytes()?).map_err(SymbolDecodeError::InvalidUtf8)?;
        Instrument::from_key(text).map_err(SymbolDecodeError::InvalidKey)
    }
}

impl std::fmt::Debug for SymbolAnnouncement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let key = self
            .key_bytes()
            .map(String::from_utf8_lossy)
            .unwrap_or_default();
        f.debug_struct("SymbolAnnouncement")
            .field("id", &self.id)
            .field("len", &self.len)
            .field("key", &key)
            .finish()
    }
}

#[cfg(test)]
impl SymbolAnnouncement {
    /// An announcement claiming `len` key bytes, whatever it holds: how a
    /// test builds one no sink would send.
    pub(crate) fn with_claimed_len(mut self, len: u16) -> Self {
        self.len = len;
        self
    }
}

/// Source-side interner. Owned by the per-client sink instance.
#[derive(Debug, Default)]
pub struct SymbolTable {
    forward: HashMap<Instrument, SymbolId>,
    reverse: Vec<Instrument>,
}

impl SymbolTable {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Intern an instrument, returning its dense [`SymbolId`] (first-seen
    /// order). Idempotent: a repeated instrument returns the same id. Every
    /// instrument can be interned: its key fits an announcement.
    ///
    /// # Panics
    ///
    /// Panics if more than `u32::MAX` distinct instruments are interned — the
    /// `SymbolId` space (minus the reserved [`SymbolId::CONNECTION`]) is
    /// exhausted. Unreachable for any realistic subscription count.
    pub fn intern(&mut self, instrument: &Instrument) -> SymbolId {
        if let Some(id) = self.forward.get(instrument) {
            return *id;
        }
        let next = u32::try_from(self.reverse.len()).expect("symbol-id space exhausted");
        assert_ne!(next, SymbolId::CONNECTION.0, "symbol-id space exhausted");
        let id = SymbolId(next);
        self.forward.insert(instrument.clone(), id);
        self.reverse.push(instrument.clone());
        id
    }

    /// Build the announcement for an interned id, or `None` if `id` is not a
    /// real interned instrument (e.g. [`SymbolId::CONNECTION`]).
    #[must_use]
    pub fn announcement(&self, id: SymbolId) -> Option<SymbolAnnouncement> {
        let instrument = self.reverse.get(id.0 as usize)?;
        Some(SymbolAnnouncement::new(id, instrument))
    }

    /// Announcements for every interned instrument, for full-table republish.
    /// Ids are dense and bounded by the `intern` cap, so no conversion can fail.
    pub fn announcements(&self) -> impl Iterator<Item = SymbolAnnouncement> + '_ {
        self.reverse.iter().enumerate().filter_map(|(i, _)| {
            let id = SymbolId(u32::try_from(i).ok()?);
            self.announcement(id)
        })
    }
}

/// Subscriber-side reverse map, fed by the announcement stream.
#[derive(Debug, Default)]
pub struct SymbolResolver {
    map: HashMap<u32, Instrument>,
}

impl SymbolResolver {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Apply one announcement as an idempotent upsert keyed by `SymbolId`.
    ///
    /// # Errors
    ///
    /// Returns [`SymbolDecodeError`] if the announcement is not an instrument
    /// key.
    pub fn apply(&mut self, announcement: &SymbolAnnouncement) -> Result<(), SymbolDecodeError> {
        let instrument = announcement.instrument()?;
        self.map.insert(announcement.id.0, instrument);
        Ok(())
    }

    /// Insert a known mapping directly (test/helper convenience).
    pub fn insert(&mut self, id: SymbolId, instrument: Instrument) {
        self.map.insert(id.0, instrument);
    }

    /// Resolve a [`SymbolId`] to its [`Instrument`], or `None` if no
    /// announcement for it has been seen yet (the subscriber must hold the
    /// affected data sample until it resolves).
    #[must_use]
    pub fn resolve(&self, id: SymbolId) -> Option<&Instrument> {
        self.map.get(&id.0)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        INSTRUMENT_KEY_CAPACITY, SymbolAnnouncement, SymbolDecodeError, SymbolId, SymbolResolver,
        SymbolTable,
    };
    use datamancer_core::{Instrument, InvalidSymbol, ParseInstrumentError, ProviderId};

    fn inst(symbol: &str) -> Instrument {
        Instrument::new(ProviderId::from_static("alpaca"), symbol).unwrap()
    }

    /// Intern `instrument` in a fresh table and decode its announcement.
    fn round_trip(instrument: &Instrument) -> Instrument {
        let mut table = SymbolTable::new();
        let id = table.intern(instrument);
        let mut resolver = SymbolResolver::new();
        resolver.apply(&table.announcement(id).unwrap()).unwrap();
        resolver.resolve(id).unwrap().clone()
    }

    #[test]
    fn the_capacity_is_the_longest_key() {
        assert_eq!(INSTRUMENT_KEY_CAPACITY, 32 + 1 + 128);
    }

    #[test]
    fn the_longest_key_round_trips() {
        let provider: ProviderId = "a".repeat(ProviderId::MAX_LEN).parse().unwrap();
        let symbol = "\u{c4}".repeat(Instrument::MAX_SYMBOL_LEN / 2);
        let longest = Instrument::new(provider, symbol).unwrap();
        assert_eq!(longest.key().len(), INSTRUMENT_KEY_CAPACITY);
        assert_eq!(round_trip(&longest), longest);
    }

    #[test]
    fn a_non_ascii_symbol_round_trips() {
        let non_ascii = inst("\u{c4}APL");
        assert_eq!(round_trip(&non_ascii), non_ascii);
    }

    #[test]
    fn the_announcement_carries_the_instrument_key() {
        let mut table = SymbolTable::new();
        let id = table.intern(&inst("AAPL"));
        let announcement = table.announcement(id).unwrap();
        assert_eq!(announcement.key_bytes().unwrap(), b"alpaca:AAPL");
    }

    #[test]
    fn a_futures_contract_round_trips() {
        for symbol in ["ESZ6", "CL F7", "6E.Z6", "XNAS.ITCH:SPY"] {
            let i = Instrument::new(ProviderId::from_static("ibkr"), symbol).unwrap();
            assert_eq!(round_trip(&i), i);
        }
    }

    #[test]
    fn an_announcement_that_is_not_a_key_is_refused() {
        let decode = |bytes: &[u8]| SymbolAnnouncement::from_raw(SymbolId(0), bytes).instrument();
        assert_eq!(
            decode(b"alpaca\x1fAAPL"),
            Err(SymbolDecodeError::InvalidKey(
                ParseInstrumentError::MissingSeparator
            )),
            "the v5 draft's separator is not a key"
        );
        assert!(matches!(
            decode(b"Alpaca:AAPL"),
            Err(SymbolDecodeError::InvalidKey(
                ParseInstrumentError::Provider(_)
            ))
        ));
        assert_eq!(
            decode(b"alpaca: AAPL"),
            Err(SymbolDecodeError::InvalidKey(ParseInstrumentError::Symbol(
                InvalidSymbol::Malformed
            )))
        );
        let err = decode(b"alpaca:\xff").unwrap_err();
        assert!(matches!(err, SymbolDecodeError::InvalidUtf8(_)), "{err:?}");
        assert!(std::error::Error::source(&err).is_some());
    }

    #[test]
    fn a_decode_error_leaves_its_cause_to_source() {
        use std::error::Error as _;

        let decode = |bytes: &[u8]| SymbolAnnouncement::from_raw(SymbolId(0), bytes).instrument();
        for bytes in [&b"Alpaca:AAPL"[..], b"alpaca:\xff"] {
            let err = decode(bytes).unwrap_err();
            let cause = err.source().expect("the cause is the source");
            assert!(
                !err.to_string().contains(&cause.to_string()),
                "{err} repeats its source"
            );
        }
    }

    #[test]
    fn an_announcement_claiming_more_than_it_holds_is_refused() {
        let over = u16::try_from(INSTRUMENT_KEY_CAPACITY + 1).unwrap();
        let announcement =
            SymbolAnnouncement::from_raw(SymbolId(0), b"alpaca:AAPL").with_claimed_len(over);
        assert_eq!(
            announcement.instrument(),
            Err(SymbolDecodeError::ClaimedLengthOverCapacity {
                len: INSTRUMENT_KEY_CAPACITY + 1
            })
        );
    }

    #[test]
    fn intern_is_dense_and_idempotent() {
        let mut t = SymbolTable::new();
        let a = t.intern(&inst("BTC/USD"));
        let b = t.intern(&inst("ETH/USD"));
        let a2 = t.intern(&inst("BTC/USD"));
        assert_eq!(a, SymbolId(0));
        assert_eq!(b, SymbolId(1));
        assert_eq!(a, a2);
    }

    #[test]
    fn connection_id_is_never_assigned() {
        let mut t = SymbolTable::new();
        for i in 0..100 {
            let id = t.intern(&inst(&format!("S{i}")));
            assert_ne!(id, SymbolId::CONNECTION);
        }
    }

    #[test]
    fn symbol_table_round_trip() {
        let instrument = inst("BTC/USD");
        assert_eq!(round_trip(&instrument), instrument);
    }

    #[test]
    fn symbol_id_is_not_global_identity() {
        let mut a = SymbolTable::new();
        let mut b = SymbolTable::new();
        let id_a = a.intern(&inst("BTC/USD"));
        let id_b = b.intern(&inst("ETH/USD"));
        // Two independent tables assign the same id to different instruments.
        assert_eq!(id_a, id_b);
        assert_eq!(id_a, SymbolId(0));
    }

    #[test]
    fn announcements_iter_covers_all() {
        let mut t = SymbolTable::new();
        t.intern(&inst("BTC/USD"));
        t.intern(&inst("ETH/USD"));
        let mut resolver = SymbolResolver::new();
        for a in t.announcements() {
            resolver.apply(&a).unwrap();
        }
        assert_eq!(resolver.resolve(SymbolId(0)), Some(&inst("BTC/USD")));
        assert_eq!(resolver.resolve(SymbolId(1)), Some(&inst("ETH/USD")));
    }
}
