//! Instrument identity.
//!
//! An `Instrument` is `(provider, symbol)`: the provider's canonical symbol,
//! qualified by the provider that serves it. Symbol grammar is
//! provider-specific (`"AAPL"` on Alpaca equities, `"BTC/USD"` on Alpaca
//! crypto), so the provider is what makes the identifier unique across the
//! union of all sources. Asset class is catalog metadata
//! ([`InstrumentMetadata::asset_class`]), not identity.
//!
//! One text form, [`Instrument::key`], is `"{provider}:{symbol}"`;
//! [`Instrument::from_key`] reads it back, splitting at the first `:` (a
//! provider id never holds one).
//!
//! An `Instrument` is valid by construction: [`Instrument::new`] checks the
//! symbol, [`Instrument::from_static`] panics on a malformed literal, and
//! [`Instrument::from_key`] and deserializing check the same rule (see
//! [`InvalidSymbol`]). Code that holds one never re-checks it.

use std::borrow::Cow;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::wire::code_in;
use crate::{EventKind, Surface};

/// Stable identifier for a market-data provider.
///
/// Matches the value returned by [`crate::Provider::id`]. The `Cow`
/// representation keeps the common case — a static provider constant such as
/// `"alpaca"` — zero-allocation while still supporting runtime-read ids.
///
/// A provider id is 1 to [`ProviderId::MAX_LEN`] lowercase ASCII letters,
/// ASCII digits or `-`, neither starting nor ending with `-`. Every way in
/// checks that form: [`FromStr`] and [`TryFrom<String>`] return an error,
/// deserializing fails, and [`ProviderId::from_static`] panics, at compile
/// time when called in a `const`. So a value of this type is proof of the
/// form, and its text never holds a `:`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct ProviderId(Cow<'static, str>);

impl ProviderId {
    /// The most bytes a provider id has.
    pub const MAX_LEN: usize = 32;

    /// Whether `id` has the form every provider id has.
    const fn well_formed(id: &str) -> bool {
        let bytes = id.as_bytes();
        if bytes.is_empty() || bytes.len() > Self::MAX_LEN {
            return false;
        }
        if bytes[0] == b'-' || bytes[bytes.len() - 1] == b'-' {
            return false;
        }
        let mut i = 0;
        while i < bytes.len() {
            let b = bytes[i];
            if !(b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-') {
                return false;
            }
            i += 1;
        }
        true
    }

    /// Construct from a `'static` string, such as a provider's constant.
    ///
    /// # Panics
    ///
    /// When `id` does not have the form [`ProviderId`] states; in a `const`
    /// that is a compile error.
    #[must_use]
    pub const fn from_static(id: &'static str) -> Self {
        assert!(
            Self::well_formed(id),
            "a provider id is 1 to 32 lowercase ASCII letters, digits or '-', \
             and neither starts nor ends with '-'"
        );
        Self(Cow::Borrowed(id))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// Writes the id's text. Format flags apply as they do to a `str`.
impl fmt::Display for ProviderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(&self.0)
    }
}

/// The text is not a well-formed provider id: see [`ProviderId`].
/// It does not carry the text it refused, as [`std::num::ParseIntError`] does
/// not: report it beside the input.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "a provider id is 1 to 32 lowercase ASCII letters, digits or '-', \
     and neither starts nor ends with '-'"
)]
pub struct InvalidProviderId;

/// Reads a provider id, checking its form. The id holds its own copy of the
/// text.
///
/// # Errors
///
/// [`InvalidProviderId`] if the text does not have the form [`ProviderId`]
/// states.
impl FromStr for ProviderId {
    type Err = InvalidProviderId;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.to_owned().try_into()
    }
}

/// Takes the text as the id, checking its form.
///
/// # Errors
///
/// [`InvalidProviderId`] if the text does not have the form [`ProviderId`]
/// states.
impl TryFrom<String> for ProviderId {
    type Error = InvalidProviderId;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        if Self::well_formed(&s) {
            Ok(Self(Cow::Owned(s)))
        } else {
            Err(InvalidProviderId)
        }
    }
}

/// Reads the text and checks its form; a malformed id fails to deserialize.
impl<'de> Deserialize<'de> for ProviderId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::try_from(text.clone()).map_err(|e| {
            serde::de::Error::custom(format_args!("invalid provider id `{text}`: {e}"))
        })
    }
}

/// Broad classification of what an instrument trades.
///
/// Its text, written by [`Display`](fmt::Display) and read by [`FromStr`],
/// is `equity`, `etf`, `crypto` or `future`, and serde writes and reads the
/// same text.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum AssetClass {
    Equity,
    Etf,
    Crypto,
    /// An exchange-listed futures contract, named explicitly, e.g. `ESZ6`;
    /// no roll or continuous contract.
    Future,
}

impl AssetClass {
    const ALL: [AssetClass; 4] = [
        AssetClass::Equity,
        AssetClass::Etf,
        AssetClass::Crypto,
        AssetClass::Future,
    ];

    /// Every asset class this build knows.
    pub fn enumerate() -> impl Iterator<Item = AssetClass> {
        Self::ALL.into_iter()
    }

    /// The class's text, as the type's doc gives it. Each arm also looks its
    /// class up in [`ALL`](Self::ALL) at build time, so a class the table
    /// lacks stops the build.
    const fn text(self) -> &'static str {
        match self {
            Self::Equity => {
                const {
                    let _ = code_in!(Self::ALL, Self::Equity);
                    "equity"
                }
            }
            Self::Etf => {
                const {
                    let _ = code_in!(Self::ALL, Self::Etf);
                    "etf"
                }
            }
            Self::Crypto => {
                const {
                    let _ = code_in!(Self::ALL, Self::Crypto);
                    "crypto"
                }
            }
            Self::Future => {
                const {
                    let _ = code_in!(Self::ALL, Self::Future);
                    "future"
                }
            }
        }
    }
}

/// Writes the class's text. Format flags apply as they do to a `str`.
impl fmt::Display for AssetClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.text())
    }
}

/// The text names no [`AssetClass`].
/// It does not carry the text it refused, as [`std::num::ParseIntError`] does
/// not: report it beside the input.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown asset class")]
pub struct UnknownAssetClass;

crate::text_serde::serde_as_text!(AssetClass, "asset class");

/// Reads an asset class from its text; see [`AssetClass`]. The match is
/// exact: case matters and nothing is trimmed.
///
/// # Errors
///
/// [`UnknownAssetClass`] for any other text.
impl FromStr for AssetClass {
    type Err = UnknownAssetClass;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::enumerate()
            .find(|class| class.text() == s)
            .ok_or(UnknownAssetClass)
    }
}

/// Identifies one instrument as `(provider, symbol)`.
///
/// The symbol is the provider's canonical symbol, and the provider qualifies
/// it: the same `symbol` can appear under different providers (the same
/// crypto pair on multiple venues), and engine code that holds an
/// `Instrument` can round-trip back to the right provider without an
/// external lookup. A provider's symbol is unique within that provider, so
/// the asset class is not part of identity; the catalog carries it as
/// metadata ([`InstrumentMetadata::asset_class`]).
///
/// Every way to build one checks the symbol ([`Instrument::new`],
/// [`Instrument::from_static`], [`Instrument::from_key`], deserializing), so
/// a value of this type is proof its symbol is well formed (see
/// [`InvalidSymbol`]).
///
/// Serializes as `{"provider":"alpaca","symbol":"AAPL"}`; its one text form
/// is [`Instrument::key`]. Deserializing it on its own refuses any other
/// key; flattened into a larger value, it takes its own two keys and the
/// larger value's type decides what the rest mean.
///
/// Clones share one copy of the pair, so cloning is cheap and never
/// allocates. Equality, ordering and hashing compare the pair, provider
/// first, never whether two values share it.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct Instrument(Arc<shared::Instrument>);

/// Deserializing checks the symbol as [`Instrument::new`] does, so an
/// instrument read from any wire or file has a [`key`](Instrument::key) that
/// [`Instrument::from_key`] reads back.
impl<'de> Deserialize<'de> for Instrument {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let shared = shared::Instrument::deserialize(deserializer)?;
        check_symbol(&shared.symbol).map_err(|e| {
            serde::de::Error::custom(format_args!("invalid symbol `{}`: {e}", shared.symbol))
        })?;
        Ok(Self(Arc::new(shared)))
    }
}

/// The one symbol rule every way of building an instrument checks: not
/// empty, at most [`Instrument::MAX_SYMBOL_LEN`] bytes, no control character,
/// no leading or trailing whitespace.
fn check_symbol(symbol: &str) -> Result<(), InvalidSymbol> {
    if symbol.is_empty() {
        return Err(InvalidSymbol::Empty);
    }
    if symbol.len() > Instrument::MAX_SYMBOL_LEN {
        return Err(InvalidSymbol::TooLong { len: symbol.len() });
    }
    if symbol.trim() != symbol || symbol.chars().any(char::is_control) {
        return Err(InvalidSymbol::Malformed);
    }
    Ok(())
}

/// The shared tuple. It carries the public type's name because serde's
/// derived error messages and the derived `Debug` name the struct.
mod shared {
    use serde::{Deserialize, Serialize};

    use super::ProviderId;

    #[derive(Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct Instrument {
        pub(super) provider: ProviderId,
        pub(super) symbol: String,
    }
}

impl Instrument {
    /// The most bytes a symbol has, counted in its UTF-8 text.
    /// [`Instrument::new`] and deserializing refuse a longer symbol.
    pub const MAX_SYMBOL_LEN: usize = 128;

    /// The instrument `symbol` as served by `provider`, with the symbol
    /// checked. This is the one way to build an instrument from text (a
    /// provider's listing or feed, a config file, a client request); reading
    /// one back with [`Instrument::from_key`] or serde checks the same rule.
    /// So a value of this type always has a [`key`](Instrument::key) that
    /// [`Instrument::from_key`] reads back.
    ///
    /// # Arguments
    ///
    /// * `provider` - the provider that serves the instrument.
    /// * `symbol` - the provider's canonical symbol.
    ///
    /// # Errors
    ///
    /// [`InvalidSymbol::Empty`] for an empty symbol;
    /// [`InvalidSymbol::TooLong`] for one longer than
    /// [`Instrument::MAX_SYMBOL_LEN`] bytes; [`InvalidSymbol::Malformed`] for
    /// one that holds a control character or has leading or trailing
    /// whitespace.
    pub fn new(provider: ProviderId, symbol: impl Into<String>) -> Result<Self, InvalidSymbol> {
        let symbol = symbol.into();
        check_symbol(&symbol)?;
        Ok(Self(Arc::new(shared::Instrument { provider, symbol })))
    }

    /// The instrument `symbol` as served by `provider`, from a `'static`
    /// string such as a provider's starter list or a test's literal.
    ///
    /// # Panics
    ///
    /// When `symbol` is one [`Instrument::new`] refuses (see
    /// [`InvalidSymbol`]).
    #[must_use]
    pub fn from_static(provider: ProviderId, symbol: &'static str) -> Self {
        match Self::new(provider, symbol) {
            Ok(instrument) => instrument,
            Err(e) => panic!("the symbol {symbol:?} is refused: {e}"),
        }
    }

    /// The instrument's one text form, `"{provider}:{symbol}"`, such as
    /// `"alpaca:AAPL"`. [`Instrument::from_key`] reads it back.
    #[must_use]
    pub fn key(&self) -> String {
        self.to_string()
    }

    /// Reads an instrument from its [`key`](Instrument::key) text.
    ///
    /// Splits at the first `:`, since a provider id never holds one; the rest
    /// is the symbol, which may hold further `:`s (`"databento:XNAS.ITCH:SPY"`).
    ///
    /// # Errors
    ///
    /// [`ParseInstrumentError::MissingSeparator`] when there is no `:`;
    /// [`ParseInstrumentError::Provider`] when the text before it is not a
    /// well-formed [`ProviderId`]; [`ParseInstrumentError::Symbol`] when the
    /// rest is not a symbol [`Instrument::new`] accepts.
    pub fn from_key(key: &str) -> Result<Self, ParseInstrumentError> {
        let (provider, symbol) = key
            .split_once(':')
            .ok_or(ParseInstrumentError::MissingSeparator)?;
        let provider = provider
            .parse::<ProviderId>()
            .map_err(ParseInstrumentError::Provider)?;
        Self::new(provider, symbol).map_err(ParseInstrumentError::Symbol)
    }

    /// The provider that serves this instrument. Stable for the lifetime of
    /// the value; matches the `id()` of some registered [`crate::Provider`].
    #[must_use]
    pub fn provider(&self) -> &ProviderId {
        &self.0.provider
    }

    /// The provider-specific symbol string.
    #[must_use]
    pub fn symbol(&self) -> &str {
        &self.0.symbol
    }
}

impl fmt::Debug for Instrument {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Display for Instrument {
    /// The instrument's one text form, its [`key`](Instrument::key)
    /// (`"alpaca:AAPL"`), which [`Instrument::from_key`] reads back.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.provider(), self.symbol())
    }
}

/// Reads an instrument from its [`key`](Instrument::key) text, as
/// [`Instrument::from_key`] does; so `s.parse::<Instrument>()` reads back what
/// [`Display`](fmt::Display) writes.
///
/// # Errors
///
/// [`ParseInstrumentError::MissingSeparator`] when there is no `:`;
/// [`ParseInstrumentError::Provider`] when the text before it is not a
/// well-formed [`ProviderId`]; [`ParseInstrumentError::Symbol`] when the
/// rest is not a symbol [`Instrument::new`] accepts.
impl FromStr for Instrument {
    type Err = ParseInstrumentError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::from_key(s)
    }
}

/// Why a symbol cannot name an [`Instrument`]: what
/// [`Instrument::new`] refuses.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum InvalidSymbol {
    /// The symbol is empty.
    #[error("an instrument's symbol is empty")]
    Empty,
    /// The symbol is longer than [`Instrument::MAX_SYMBOL_LEN`] bytes.
    #[error(
        "an instrument's symbol is {len} bytes, over the most, {}",
        Instrument::MAX_SYMBOL_LEN
    )]
    TooLong {
        /// The symbol's length in bytes of UTF-8.
        len: usize,
    },
    /// The symbol holds a control character, or leading or trailing
    /// whitespace.
    #[error("an instrument's symbol holds a control character or surrounding whitespace")]
    Malformed,
}

/// Why a text is not an [`Instrument::key`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ParseInstrumentError {
    /// The text holds no `:` between provider and symbol.
    #[error("an instrument key is `provider:symbol`, and this one has no `:`")]
    MissingSeparator,
    /// The text before the first `:` is not a well-formed provider id.
    #[error("invalid provider in instrument key")]
    Provider(#[source] InvalidProviderId),
    /// The text after the first `:` is not a symbol [`Instrument::new`]
    /// accepts.
    #[error("invalid symbol in instrument key")]
    Symbol(#[source] InvalidSymbol),
}

/// One catalog row: an instrument a provider can serve, with the event kinds
/// it supports. Produced by capability discovery
/// (`Provider::list_instruments` + `supports` probed over
/// [`EventKind::enumerate`]); carried on the daemon's `instruments` control
/// op.
///
/// `#[non_exhaustive]` (like its sibling [`InstrumentEntry`]): construct via
/// [`InstrumentInfo::new`] and set the public fields you need, so adding a
/// future row field is a non-breaking change for downstream constructors.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentInfo {
    /// The provider's listing of the instrument: the instrument, its asset
    /// class and any capabilities filled inline. Flattened, so its fields
    /// sit beside `live_kinds` and `history_kinds` in the serialized row.
    #[serde(flatten)]
    pub entry: InstrumentEntry,
    /// Kinds this provider streams for this instrument, in
    /// [`EventKind::enumerate`] order.
    pub live_kinds: Vec<EventKind>,
    /// Kinds this provider can backfill for this instrument, in
    /// [`EventKind::enumerate`] order.
    ///
    /// Not a subset or superset of `live_kinds` — the two are independent. A
    /// provider may stream minute bars it cannot backfill, or backfill
    /// five-minute bars it never streams (Alpaca equities do the latter). There
    /// is deliberately no combined `kinds` field: a union is what let a consumer
    /// read "Quote is supported" and conclude it could backfill quotes, which is
    /// the bug this split exists to fix. Callers wanting the union compute it
    /// from these two.
    pub history_kinds: Vec<EventKind>,
}

/// How a provider's data for one kind and surface (and optionally one asset
/// class) differs from the shared meaning of that kind, in words for the
/// person using the product.
///
/// A provider states its notes once, in [`ProviderNotes`], rather than on
/// every catalog row: the note depends on the provider's configuration and on
/// the asset class, never on the symbol.
///
/// `#[non_exhaustive]`: construct via [`DataNote::new`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataNote {
    /// The asset class the note describes, matched against a catalog row's
    /// [`InstrumentMetadata::asset_class`]; `None` applies to every instrument of
    /// the provider. Omitted from the serialized note when `None`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset_class: Option<AssetClass>,
    /// The kind the note describes.
    pub kind: EventKind,
    /// The surface the note describes.
    pub surface: Surface,
    /// The disclosure, as a short sentence.
    pub text: String,
}

impl DataNote {
    /// A note on `kind` for `asset_class` as served on `surface`.
    ///
    /// # Arguments
    ///
    /// * `asset_class` - the asset class the note describes, or `None` for
    ///   every instrument of the provider.
    /// * `kind` - the event kind the note describes.
    /// * `surface` - the surface the note describes.
    /// * `text` - the disclosure, as a short sentence.
    #[must_use]
    pub fn new(
        asset_class: Option<AssetClass>,
        kind: EventKind,
        surface: Surface,
        text: impl Into<String>,
    ) -> Self {
        Self {
            asset_class,
            kind,
            surface,
            text: text.into(),
        }
    }
}

/// One provider's [`DataNote`]s: the small table a consumer looks a catalog
/// row up in, by the row's asset class, a kind and a surface.
///
/// `#[non_exhaustive]`: construct via [`ProviderNotes::new`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderNotes {
    /// The provider that states the notes.
    pub provider: ProviderId,
    /// The notes, in the order the provider lists them.
    pub notes: Vec<DataNote>,
}

impl ProviderNotes {
    /// `provider`'s table of `notes`.
    ///
    /// # Arguments
    ///
    /// * `provider` - the provider that states the notes.
    /// * `notes` - its notes, one per asset class, kind and surface.
    #[must_use]
    pub fn new(provider: ProviderId, notes: Vec<DataNote>) -> Self {
        Self { provider, notes }
    }
}

/// The instrument catalog: the rows, and each asked provider's notes.
///
/// `#[non_exhaustive]`: construct via [`InstrumentCatalog::new`].
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentCatalog {
    /// One row per instrument a provider serves.
    pub instruments: Vec<InstrumentInfo>,
    /// One table per asked provider that has something to disclose; a
    /// provider with nothing to disclose has no table. Omitted from the
    /// serialized catalog when empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<ProviderNotes>,
}

impl InstrumentCatalog {
    /// A catalog of `instruments` with the providers' `notes`.
    ///
    /// # Arguments
    ///
    /// * `instruments` - the rows.
    /// * `notes` - one table per provider with something to disclose.
    #[must_use]
    pub fn new(instruments: Vec<InstrumentInfo>, notes: Vec<ProviderNotes>) -> Self {
        Self { instruments, notes }
    }

    /// The row for `instrument`, if the catalog has one: what a consumer
    /// holding an instrument from the event stream passes to
    /// [`note`](Self::note).
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument whose row to find.
    #[must_use]
    pub fn row(&self, instrument: &Instrument) -> Option<&InstrumentInfo> {
        self.instruments
            .iter()
            .find(|info| info.entry.instrument == *instrument)
    }

    /// The disclosure for `kind` on `surface` that applies to the row
    /// `info`, if its provider has one: a note with no asset class applies to
    /// every row of the provider, and one with a class applies to rows whose
    /// [`InstrumentMetadata::asset_class`] is that class. A note for the row's
    /// class wins over one with no class, whatever their order.
    ///
    /// # Arguments
    ///
    /// * `info` - a catalog row; its instrument's provider and its asset
    ///   class choose the note.
    /// * `kind` - the event kind to look up.
    /// * `surface` - the surface to look up.
    #[must_use]
    pub fn note(&self, info: &InstrumentInfo, kind: EventKind, surface: Surface) -> Option<&str> {
        let matching = || {
            self.notes
                .iter()
                .filter(|table| table.provider == *info.entry.instrument.provider())
                .flat_map(|table| &table.notes)
                .filter(move |n| n.kind == kind && n.surface == surface)
        };
        matching()
            .find(|n| n.asset_class.is_some() && n.asset_class == info.entry.metadata.asset_class)
            .or_else(|| matching().find(|n| n.asset_class.is_none()))
            .map(|n| n.text.as_str())
    }
}

impl InstrumentInfo {
    /// The catalog row for `entry`, serving `live_kinds` on the streaming
    /// surface and `history_kinds` on the backfill surface. The row carries
    /// the entry's instrument and metadata (its asset class and any
    /// capabilities the provider filled inline).
    ///
    /// # Arguments
    ///
    /// * `entry` - the provider's listing of the instrument.
    /// * `live_kinds` - the kinds it serves on [`Surface::Live`].
    /// * `history_kinds` - the kinds it serves on [`Surface::History`].
    #[must_use]
    pub fn new(
        entry: InstrumentEntry,
        live_kinds: Vec<EventKind>,
        history_kinds: Vec<EventKind>,
    ) -> Self {
        Self {
            entry,
            live_kinds,
            history_kinds,
        }
    }
}

/// What a provider knows about one instrument: its asset class and any
/// capabilities. Carries no instrument of its own: the caller pairs it with
/// the instrument it asked about ([`InstrumentEntry::new`]), so a provider's
/// reply cannot name a different instrument than the one asked.
///
/// The on-demand result of `Provider::capabilities`, and the metadata of each
/// symbol `Provider::list_instruments` lists. Absence of a field means
/// unknown, never unsupported.
///
/// An [`InstrumentEntry`] holds it flattened, so its keys sit beside the
/// entry's `instrument`; each is omitted when `None`.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentMetadata {
    /// The instrument's broad asset class, when the provider knows it.
    /// Metadata, not identity: on a catalog row it chooses which [`DataNote`]
    /// applies ([`InstrumentCatalog::note`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub asset_class: Option<AssetClass>,
    /// Order/fractional capabilities, when the provider knows any. On a
    /// listing row, `None` means not populated inline (the on-demand
    /// `Provider::capabilities` path may still supply them). Absence of an
    /// inner field means unknown, never unsupported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<crate::InstrumentCapabilities>,
}

impl InstrumentMetadata {
    /// This metadata, carrying `asset_class`.
    ///
    /// # Arguments
    ///
    /// * `asset_class` - the instrument's broad asset class.
    #[must_use]
    pub fn with_asset_class(mut self, asset_class: AssetClass) -> Self {
        self.asset_class = Some(asset_class);
        self
    }

    /// This metadata, carrying `capabilities`.
    ///
    /// # Arguments
    ///
    /// * `capabilities` - the instrument's order/fractional capabilities.
    #[must_use]
    pub fn with_capabilities(mut self, capabilities: crate::InstrumentCapabilities) -> Self {
        self.capabilities = Some(capabilities);
        self
    }
}

/// One instrument and its metadata, built by the library from a provider's
/// [`InstrumentMetadata`]: a catalog row's entry, built from the listing
/// provider's id and a symbol of its bulk listing (with any capabilities the
/// provider could populate *cheaply* during the listing); the on-demand
/// enrichment result, built from the asked instrument; and the
/// `capabilities` control-op reply element.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentEntry {
    /// The listed instrument.
    pub instrument: Instrument,
    /// What the provider knows about it, flattened: `asset_class` and
    /// `capabilities` sit beside `instrument`.
    #[serde(flatten)]
    pub metadata: InstrumentMetadata,
}

impl InstrumentEntry {
    /// The entry pairing `instrument` with `metadata`.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument the metadata describes.
    /// * `metadata` - what the provider knows about it.
    #[must_use]
    pub fn new(instrument: Instrument, metadata: InstrumentMetadata) -> Self {
        Self {
            instrument,
            metadata,
        }
    }

    /// An entry with no asset class and no capabilities populated.
    #[must_use]
    pub fn bare(instrument: Instrument) -> Self {
        Self::new(instrument, InstrumentMetadata::default())
    }
}

#[cfg(test)]
mod tests {
    mod key {
        use crate::{
            AssetClass, EventKind, Instrument, InstrumentCatalog, InstrumentEntry, InstrumentInfo,
        };
        use crate::{
            DataNote, InstrumentMetadata, InvalidSymbol, ParseInstrumentError, ProviderId,
            ProviderNotes, Surface,
        };

        use super::row;

        #[test]
        fn an_asset_class_parses_from_its_display_text() {
            for class in AssetClass::enumerate() {
                assert_eq!(class.to_string().parse(), Ok(class));
            }
        }

        #[test]
        fn a_key_round_trips() {
            for key in [
                "alpaca:AAPL",
                "alpaca-crypto:BTC/USD",
                "databento:XNAS.ITCH:SPY",
            ] {
                assert_eq!(Instrument::from_key(key).expect(key).key(), key);
            }
            let spy = Instrument::from_key("databento:XNAS.ITCH:SPY").unwrap();
            assert_eq!(spy.provider().as_str(), "databento");
            assert_eq!(spy.symbol(), "XNAS.ITCH:SPY");
        }

        #[test]
        fn from_str_reads_what_display_writes() {
            use std::str::FromStr as _;

            for key in [
                "alpaca:AAPL",
                "alpaca-crypto:BTC/USD",
                "databento:XNAS.ITCH:SPY",
            ] {
                let i = Instrument::from_key(key).expect(key);
                assert_eq!(Instrument::from_str(&i.to_string()), Ok(i.clone()));
                assert_eq!(key.parse::<Instrument>(), Ok(i));
            }
            assert_eq!(
                "AAPL".parse::<Instrument>(),
                Err(ParseInstrumentError::MissingSeparator)
            );
        }

        #[test]
        fn from_key_refuses_bad_keys() {
            assert!(matches!(
                Instrument::from_key("AAPL"),
                Err(ParseInstrumentError::MissingSeparator)
            ));
            for key in [":AAPL", "Alpaca:AAPL"] {
                assert!(
                    matches!(
                        Instrument::from_key(key),
                        Err(ParseInstrumentError::Provider(_))
                    ),
                    "{key}"
                );
            }
            assert!(matches!(
                Instrument::from_key("alpaca:"),
                Err(ParseInstrumentError::Symbol(InvalidSymbol::Empty))
            ));
            for key in ["alpaca: AAPL", "alpaca:AAPL ", "alpaca:AA\u{7}PL"] {
                assert!(
                    matches!(
                        Instrument::from_key(key),
                        Err(ParseInstrumentError::Symbol(InvalidSymbol::Malformed))
                    ),
                    "{key:?}"
                );
            }
        }

        #[test]
        fn a_key_error_names_its_level_and_leaves_the_cause_to_source() {
            use std::error::Error as _;

            for key in ["Alpaca:AAPL", "alpaca:"] {
                let err = Instrument::from_key(key).unwrap_err();
                let cause = err.source().expect("the part's error is the source");
                let shown = err.to_string();
                assert!(
                    !shown.contains(&cause.to_string()),
                    "{key:?}: {shown:?} repeats its source"
                );
            }
            assert!(Instrument::from_key("AAPL").unwrap_err().source().is_none());
        }

        #[test]
        fn a_symbol_from_key_refuses_fails_to_deserialize_and_to_build() {
            let long = "A".repeat(Instrument::MAX_SYMBOL_LEN + 1);
            for (symbol, want) in [
                ("", InvalidSymbol::Empty),
                ("AAPL ", InvalidSymbol::Malformed),
                (" AAPL", InvalidSymbol::Malformed),
                ("AA\u{7}PL", InvalidSymbol::Malformed),
                (long.as_str(), InvalidSymbol::TooLong { len: 129 }),
            ] {
                let json = serde_json::json!({ "provider": "alpaca", "symbol": symbol });
                assert!(
                    serde_json::from_value::<Instrument>(json).is_err(),
                    "{symbol:?} deserialized"
                );
                assert_eq!(
                    Instrument::new(ProviderId::from_static("alpaca"), symbol),
                    Err(want),
                    "{symbol:?}"
                );
            }
            let spaced = Instrument::new(ProviderId::from_static("ibkr"), "CL F7").unwrap();
            assert_eq!(Instrument::from_key(&spaced.key()).unwrap(), spaced);
        }

        #[test]
        fn a_symbol_of_the_most_bytes_is_accepted_and_one_more_is_refused() {
            assert_eq!(Instrument::MAX_SYMBOL_LEN, 128);
            // Two-byte characters: the limit counts UTF-8 bytes, not chars.
            let at_limit = "\u{c4}".repeat(Instrument::MAX_SYMBOL_LEN / 2);
            assert_eq!(at_limit.len(), Instrument::MAX_SYMBOL_LEN);
            let over = format!("{at_limit}A");

            let built = Instrument::new(ProviderId::from_static("alpaca"), at_limit.as_str())
                .expect("128 bytes is accepted");
            assert_eq!(built.symbol(), at_limit);
            let err = Instrument::new(ProviderId::from_static("alpaca"), over.as_str())
                .expect_err("129 bytes is refused");
            assert_eq!(err, InvalidSymbol::TooLong { len: 129 });
            assert_eq!(
                err.to_string(),
                "an instrument's symbol is 129 bytes, over the most, 128"
            );

            assert_eq!(
                Instrument::from_key(&format!("alpaca:{at_limit}")).unwrap(),
                built
            );
            assert!(matches!(
                Instrument::from_key(&format!("alpaca:{over}")),
                Err(ParseInstrumentError::Symbol(InvalidSymbol::TooLong {
                    len: 129
                }))
            ));

            let json = |symbol: &str| serde_json::json!({ "provider": "alpaca", "symbol": symbol });
            assert_eq!(
                serde_json::from_value::<Instrument>(json(&at_limit)).unwrap(),
                built
            );
            assert!(serde_json::from_value::<Instrument>(json(&over)).is_err());
        }

        #[test]
        fn from_static_builds_a_well_formed_literal() {
            assert_eq!(
                Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL"),
                Instrument::new(ProviderId::from_static("alpaca"), "AAPL").unwrap()
            );
        }

        #[test]
        #[should_panic(expected = "symbol")]
        fn from_static_panics_on_a_malformed_literal() {
            let _ = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL ");
        }

        #[test]
        fn an_instrument_serializes_as_provider_and_symbol() {
            let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
            let json = r#"{"provider":"alpaca","symbol":"AAPL"}"#;
            assert_eq!(serde_json::to_string(&aapl).unwrap(), json);
            assert_eq!(serde_json::from_str::<Instrument>(json).unwrap(), aapl);
            assert!(
                serde_json::from_str::<Instrument>(
                    r#"{"provider":"alpaca","asset_class":"equity","symbol":"AAPL"}"#
                )
                .is_err(),
                "the old three-field shape is refused"
            );
            assert_eq!(aapl.to_string(), "alpaca:AAPL");
            assert_eq!(Instrument::from_key(&aapl.to_string()).unwrap(), aapl);
        }

        #[test]
        fn catalog_note_reaches_rows_by_catalog_class() {
            let iex = "IEX only";
            let alpaca = ProviderId::from_static("alpaca");
            let equity = row(
                Instrument::from_static(alpaca.clone(), "AAPL"),
                Some(AssetClass::Equity),
            );
            let crypto = row(
                Instrument::from_static(ProviderId::from_static("alpaca-crypto"), "BTC/USD"),
                None,
            );
            let catalog = InstrumentCatalog::new(
                vec![equity.clone(), crypto.clone()],
                vec![ProviderNotes::new(
                    alpaca,
                    vec![DataNote::new(
                        Some(AssetClass::Equity),
                        EventKind::Trade,
                        Surface::Live,
                        iex,
                    )],
                )],
            );
            assert_eq!(
                catalog.note(&equity, EventKind::Trade, Surface::Live),
                Some(iex)
            );
            assert_eq!(catalog.note(&crypto, EventKind::Trade, Surface::Live), None);
        }

        #[test]
        fn a_row_carries_its_entry_metadata() {
            let mut entry = InstrumentEntry::new(
                Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL"),
                InstrumentMetadata::default().with_asset_class(AssetClass::Equity),
            );
            entry.metadata.capabilities = Some(crate::InstrumentCapabilities::default());
            let row = InstrumentInfo::new(entry.clone(), vec![EventKind::Trade], vec![]);
            assert_eq!(row.entry, entry);
            assert_eq!(row.live_kinds, vec![EventKind::Trade]);
        }

        #[test]
        fn the_catalog_finds_an_instruments_row() {
            let alpaca = ProviderId::from_static("alpaca");
            let equity = row(
                Instrument::from_static(alpaca.clone(), "AAPL"),
                Some(AssetClass::Equity),
            );
            let catalog = InstrumentCatalog::new(vec![equity.clone()], Vec::new());
            assert_eq!(
                catalog.row(&Instrument::from_static(alpaca.clone(), "AAPL")),
                Some(&equity)
            );
            assert_eq!(catalog.row(&Instrument::from_static(alpaca, "MSFT")), None);
        }

        #[test]
        fn a_class_note_wins_over_a_classless_note_whatever_the_order() {
            let alpaca = ProviderId::from_static("alpaca");
            let equity = row(
                Instrument::from_static(alpaca.clone(), "AAPL"),
                Some(AssetClass::Equity),
            );
            let crypto = row(
                Instrument::from_static(alpaca.clone(), "BTC/USD"),
                Some(AssetClass::Crypto),
            );
            let general = DataNote::new(None, EventKind::Trade, Surface::Live, "general");
            let specific = DataNote::new(
                Some(AssetClass::Equity),
                EventKind::Trade,
                Surface::Live,
                "equity",
            );
            for notes in [
                vec![general.clone(), specific.clone()],
                vec![specific.clone(), general.clone()],
            ] {
                let catalog = InstrumentCatalog::new(
                    vec![equity.clone(), crypto.clone()],
                    vec![ProviderNotes::new(alpaca.clone(), notes)],
                );
                assert_eq!(
                    catalog.note(&equity, EventKind::Trade, Surface::Live),
                    Some("equity")
                );
                assert_eq!(
                    catalog.note(&crypto, EventKind::Trade, Surface::Live),
                    Some("general")
                );
            }
        }
    }

    #[test]
    fn a_provider_id_with_uppercase_fails_to_deserialize() {
        use super::ProviderId;
        assert!(serde_json::from_str::<ProviderId>("\"Alpaca\"").is_err());
        assert_eq!(
            serde_json::from_str::<ProviderId>("\"alpaca\"").unwrap(),
            ProviderId::from_static("alpaca")
        );
    }

    #[test]
    #[should_panic(expected = "provider id")]
    fn from_static_refuses_a_malformed_id() {
        let _ = super::ProviderId::from_static("Alpaca");
    }

    #[test]
    fn asset_class_serializes_as_its_text() {
        use super::AssetClass;
        assert_eq!(serde_json::to_string(&AssetClass::Etf).unwrap(), "\"etf\"");
        assert_eq!(
            serde_json::from_str::<AssetClass>("\"etf\"").unwrap(),
            AssetClass::Etf
        );
        assert!(serde_json::from_str::<AssetClass>("\"Etf\"").is_err());
    }

    use super::{
        AssetClass, DataNote, Instrument, InstrumentCatalog, InstrumentEntry, InstrumentInfo,
        ProviderId, ProviderNotes, Surface,
    };
    use crate::{BarInterval, EventKind, InstrumentMetadata, InvalidProviderId, UnknownAssetClass};

    #[test]
    fn an_asset_class_and_a_provider_id_pad_to_a_format_width() {
        assert_eq!(format!("[{:>8}]", AssetClass::Crypto), "[  crypto]");
        assert_eq!(
            format!("[{:<8}]", ProviderId::from_static("alpaca")),
            "[alpaca  ]"
        );
    }

    #[test]
    fn an_instrument_serializes_in_its_wire_form() {
        let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
        let json = r#"{"provider":"alpaca","symbol":"AAPL"}"#;
        assert_eq!(serde_json::to_string(&aapl).unwrap(), json);
        assert_eq!(serde_json::from_str::<Instrument>(json).unwrap(), aapl);
    }

    #[test]
    fn a_malformed_instrument_is_refused_under_its_own_name() {
        for (input, want) in [
            (
                "null",
                "invalid type: null, expected struct Instrument at line 1 column 4",
            ),
            (
                r#"["alpaca"]"#,
                "invalid length 1, expected struct Instrument with 2 elements at line 1 column 10",
            ),
        ] {
            let error = serde_json::from_str::<Instrument>(input)
                .expect_err("malformed")
                .to_string();
            assert_eq!(error, want, "{input}");
        }
    }

    #[test]
    fn a_clone_shares_the_tuple() {
        let aapl = alpaca();
        let clone = aapl.clone();
        assert!(std::ptr::eq(aapl.symbol(), clone.symbol()));
    }

    #[test]
    fn instruments_compare_by_provider_then_symbol() {
        let id = |p: &'static str, s: &'static str| {
            Instrument::from_static(ProviderId::from_static(p), s)
        };
        let mut sorted = vec![id("b", "A"), id("a", "B"), id("a", "A")];
        sorted.sort();
        assert_eq!(sorted, vec![id("a", "A"), id("a", "B"), id("b", "A")]);
        assert_eq!(id("a", "A"), id("a", "A"));
    }

    #[test]
    fn an_instrument_debugs_as_its_fields() {
        assert_eq!(
            format!("{:?}", alpaca()),
            r#"Instrument { provider: ProviderId("alpaca"), symbol: "AAPL" }"#
        );
    }

    #[test]
    fn an_instrument_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Instrument>();
    }

    #[test]
    fn future_displays_as_future() {
        assert_eq!(AssetClass::Future.to_string(), "future");
    }

    #[test]
    fn instrument_info_serde_round_trips() {
        let info = InstrumentInfo::new(
            InstrumentEntry::new(
                Instrument::from_static(ProviderId::from_static("alpaca-crypto"), "BTC/USD"),
                InstrumentMetadata::default().with_asset_class(AssetClass::Crypto),
            ),
            vec![
                EventKind::Trade,
                EventKind::Quote,
                EventKind::Bar(BarInterval::OneDay),
            ],
            vec![EventKind::Bar(BarInterval::OneDay)],
        );
        let json = serde_json::to_string(&info).unwrap();
        let back: InstrumentInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(info, back);
    }

    /// An entry's wire shape (the `capabilities` reply element): its
    /// metadata's keys sit beside `instrument`, with no `metadata` key, and
    /// each is left out when unset.
    #[test]
    fn instrument_entry_json_shape_is_pinned() {
        let instrument = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
        let entry = InstrumentEntry::new(
            instrument.clone(),
            InstrumentMetadata::default()
                .with_asset_class(AssetClass::Equity)
                .with_capabilities(info_capabilities()),
        );
        let expected = serde_json::json!({
            "instrument": { "provider": "alpaca", "symbol": "AAPL" },
            "asset_class": "equity",
            "capabilities": serde_json::to_value(info_capabilities()).unwrap(),
        });
        assert_eq!(serde_json::to_value(&entry).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<InstrumentEntry>(expected).unwrap(),
            entry
        );
        let bare = serde_json::json!({ "instrument": { "provider": "alpaca", "symbol": "AAPL" } });
        assert_eq!(
            serde_json::to_value(InstrumentEntry::bare(instrument.clone())).unwrap(),
            bare
        );
        assert_eq!(
            serde_json::from_value::<InstrumentEntry>(bare).unwrap(),
            InstrumentEntry::bare(instrument)
        );
    }

    /// The catalog row's wire shape: the entry's fields sit beside the row's
    /// own kinds at the top level, with no `entry` key, and the optional
    /// fields are left out when unset.
    #[test]
    fn instrument_info_json_shape_is_pinned() {
        let mut entry = InstrumentEntry::new(
            Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL"),
            InstrumentMetadata::default().with_asset_class(AssetClass::Equity),
        );
        entry.metadata.capabilities = Some(info_capabilities());
        let info = InstrumentInfo::new(entry, vec![EventKind::Trade], vec![]);
        let expected = serde_json::json!({
            "instrument": { "provider": "alpaca", "symbol": "AAPL" },
            "asset_class": "equity",
            "capabilities": serde_json::to_value(info_capabilities()).unwrap(),
            "live_kinds": ["trade"],
            "history_kinds": [],
        });
        assert_eq!(serde_json::to_value(&info).unwrap(), expected);
        assert_eq!(
            serde_json::from_value::<InstrumentInfo>(expected).unwrap(),
            info
        );

        let bare = InstrumentInfo::new(
            InstrumentEntry::bare(Instrument::from_static(
                ProviderId::from_static("alpaca"),
                "AAPL",
            )),
            vec![],
            vec![EventKind::Trade],
        );
        assert_eq!(
            serde_json::to_value(&bare).unwrap(),
            serde_json::json!({
                "instrument": { "provider": "alpaca", "symbol": "AAPL" },
                "live_kinds": [],
                "history_kinds": ["trade"],
            })
        );
    }

    fn info_capabilities() -> crate::InstrumentCapabilities {
        crate::InstrumentCapabilities {
            fractionable: Some(true),
            ..Default::default()
        }
    }

    /// The two lists are independent: neither is derivable from the other, and
    /// a row where they differ must survive the wire intact.
    #[test]
    fn instrument_info_keeps_surfaces_distinct() {
        let info = InstrumentInfo::new(
            InstrumentEntry::bare(Instrument::from_static(
                ProviderId::from_static("alpaca"),
                "AAPL",
            )),
            vec![EventKind::Bar(BarInterval::OneMinute)],
            vec![
                EventKind::Bar(BarInterval::OneMinute),
                EventKind::Bar(BarInterval::FiveMinute),
            ],
        );
        let back: InstrumentInfo =
            serde_json::from_str(&serde_json::to_string(&info).unwrap()).unwrap();
        assert_eq!(
            back.live_kinds,
            vec![EventKind::Bar(BarInterval::OneMinute)]
        );
        assert_eq!(
            back.history_kinds,
            vec![
                EventKind::Bar(BarInterval::OneMinute),
                EventKind::Bar(BarInterval::FiveMinute)
            ]
        );
    }

    /// The pre-split single `kinds` field is a hard break, not a silent
    /// migration. Neither new field carries a serde default: defaulting to an
    /// empty list would make an old peer look like a provider that supports
    /// nothing, and defaulting to the union would resurrect the ambiguity the
    /// split removes. An old peer must fail loudly and be upgraded.
    #[test]
    fn instrument_info_rejects_pre_split_kinds_field() {
        let legacy = r#"{"instrument":{"provider":"alpaca","symbol":"AAPL"},"kinds":["trade"]}"#;
        assert!(serde_json::from_str::<InstrumentInfo>(legacy).is_err());
    }

    #[test]
    fn instrument_info_carries_capabilities() {
        use crate::InstrumentCapabilities;
        let inst = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
        let mut entry = InstrumentEntry::bare(inst.clone());
        entry.metadata.capabilities = Some(InstrumentCapabilities {
            fractionable: Some(true),
            ..Default::default()
        });
        let info = InstrumentInfo::new(entry, vec![EventKind::Trade], vec![EventKind::Trade]);
        let back: InstrumentInfo =
            serde_json::from_str(&serde_json::to_string(&info).unwrap()).unwrap();
        assert_eq!(info, back);

        // JSON without the optional capabilities key still deserializes.
        let bare = r#"{"instrument":{"provider":"alpaca","symbol":"AAPL"},"live_kinds":["trade"],"history_kinds":[]}"#;
        let parsed: InstrumentInfo = serde_json::from_str(bare).unwrap();
        assert!(parsed.entry.metadata.capabilities.is_none());
        assert!(parsed.entry.metadata.asset_class.is_none());

        // InstrumentEntry::bare has no capabilities.
        let entry = InstrumentEntry::bare(inst);
        assert!(entry.metadata.capabilities.is_none());
        assert!(entry.metadata.asset_class.is_none());
        assert_eq!(entry.metadata, InstrumentMetadata::default());
    }

    fn catalog() -> InstrumentCatalog {
        let iex = "IEX feed: covers a small share of total US volume.";
        InstrumentCatalog::new(
            Vec::new(),
            vec![
                ProviderNotes::new(
                    ProviderId::from_static("other"),
                    vec![DataNote::new(
                        None,
                        EventKind::Trade,
                        Surface::Live,
                        "another provider's note",
                    )],
                ),
                ProviderNotes::new(
                    ProviderId::from_static("alpaca"),
                    vec![
                        DataNote::new(
                            Some(AssetClass::Equity),
                            EventKind::Trade,
                            Surface::Live,
                            iex,
                        ),
                        DataNote::new(
                            Some(AssetClass::Etf),
                            EventKind::Trade,
                            Surface::History,
                            iex,
                        ),
                    ],
                ),
            ],
        )
    }

    fn alpaca() -> Instrument {
        Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL")
    }

    fn row(instrument: Instrument, class: Option<AssetClass>) -> InstrumentInfo {
        let mut info = InstrumentInfo::new(InstrumentEntry::bare(instrument), vec![], vec![]);
        info.entry.metadata.asset_class = class;
        info
    }

    #[test]
    fn a_note_is_found_by_asset_class_kind_and_surface() {
        let catalog = catalog();
        let equity = row(alpaca(), Some(AssetClass::Equity));
        let etf = row(alpaca(), Some(AssetClass::Etf));
        assert_eq!(
            catalog.note(&equity, EventKind::Trade, Surface::Live),
            Some("IEX feed: covers a small share of total US volume.")
        );
        assert_eq!(catalog.note(&equity, EventKind::Quote, Surface::Live), None);
        assert_eq!(
            catalog.note(&equity, EventKind::Trade, Surface::History),
            None
        );
        assert_eq!(
            catalog.note(&etf, EventKind::Trade, Surface::History),
            Some("IEX feed: covers a small share of total US volume.")
        );
        assert_eq!(catalog.note(&etf, EventKind::Trade, Surface::Live), None);
        assert_eq!(
            catalog.note(&row(alpaca(), None), EventKind::Trade, Surface::Live),
            None,
            "a classed note does not reach a row of unknown class"
        );
    }

    #[test]
    fn a_note_comes_from_the_rows_own_provider() {
        let catalog = catalog();
        let other = row(
            Instrument::from_static(ProviderId::from_static("other"), "AAPL"),
            Some(AssetClass::Crypto),
        );
        assert_eq!(
            catalog.note(&other, EventKind::Trade, Surface::Live),
            Some("another provider's note"),
            "a note with no class reaches every row of its provider"
        );
        let unlisted = row(
            Instrument::from_static(ProviderId::from_static("unlisted"), "AAPL"),
            None,
        );
        assert_eq!(
            catalog.note(&unlisted, EventKind::Trade, Surface::Live),
            None
        );
    }

    #[test]
    fn provider_notes_serialize_in_their_wire_form() {
        let table = ProviderNotes::new(
            ProviderId::from_static("alpaca"),
            vec![DataNote::new(
                Some(AssetClass::Equity),
                EventKind::Bar(BarInterval::OneDay),
                Surface::History,
                "history note",
            )],
        );
        let value = serde_json::to_value(&table).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "provider": "alpaca",
                "notes": [{
                    "asset_class": "equity",
                    "kind": "bar1d",
                    "surface": "history",
                    "text": "history note",
                }],
            })
        );
        let back: ProviderNotes = serde_json::from_value(value).unwrap();
        assert_eq!(table, back);
    }

    /// The catalog crosses a serde boundary, as the rows it replaced did,
    /// in the same form the replies use: `instruments`, then `notes` only
    /// when a provider has something to disclose.
    #[test]
    fn the_catalog_serde_round_trips() {
        let noted = catalog();
        let back: InstrumentCatalog =
            serde_json::from_str(&serde_json::to_string(&noted).unwrap()).unwrap();
        assert_eq!(noted, back);
        let bare = InstrumentCatalog::new(
            vec![InstrumentInfo::new(
                InstrumentEntry::bare(alpaca()),
                vec![],
                vec![],
            )],
            Vec::new(),
        );
        let value = serde_json::to_value(&bare).unwrap();
        assert!(value.get("notes").is_none(), "{value}");
        assert_eq!(
            serde_json::from_value::<InstrumentCatalog>(value).unwrap(),
            bare
        );
    }

    #[test]
    fn a_row_carries_no_notes() {
        let info = InstrumentInfo::new(
            InstrumentEntry::bare(alpaca()),
            vec![EventKind::Trade],
            vec![],
        );
        let value = serde_json::to_value(&info).unwrap();
        assert!(value.get("notes").is_none(), "{value}");
    }

    #[test]
    fn an_asset_class_parses_from_its_display_text() {
        for (class, text) in [
            (AssetClass::Equity, "equity"),
            (AssetClass::Etf, "etf"),
            (AssetClass::Crypto, "crypto"),
            (AssetClass::Future, "future"),
        ] {
            assert_eq!(class.to_string().parse(), Ok(class));
            assert_eq!(text.parse(), Ok(class));
        }
    }

    #[test]
    fn other_text_is_an_unknown_asset_class() {
        for text in [
            "", "Equity", "EQUITY", " equity", "equity ", "equities", "stock",
        ] {
            assert_eq!(
                text.parse::<AssetClass>(),
                Err(UnknownAssetClass),
                "{text:?}"
            );
        }
        assert_eq!(UnknownAssetClass.to_string(), "unknown asset class");
    }

    #[test]
    fn a_well_formed_provider_id_parses() {
        let longest = "a".repeat(32);
        for text in [
            "alpaca",
            "alpaca-crypto",
            "a",
            "0",
            "a--b",
            "ib-2",
            &longest,
        ] {
            let id: ProviderId = text.parse().unwrap();
            assert_eq!(id.as_str(), text);
            assert_eq!(id, ProviderId::try_from(text.to_string()).unwrap());
        }
    }

    #[test]
    fn an_ill_formed_provider_id_is_refused() {
        let too_long = "a".repeat(33);
        for text in [
            "",
            "Alpaca",
            "alpaca_crypto",
            "alpaca crypto",
            " alpaca",
            "alpaca/equity",
            "alpaca.crypto",
            "é",
            "ａ",
            "-",
            "--",
            "-alpaca",
            "alpaca-",
            &too_long,
        ] {
            assert_eq!(
                text.parse::<ProviderId>(),
                Err(InvalidProviderId),
                "{text:?}"
            );
        }
        assert_eq!(
            InvalidProviderId.to_string(),
            "a provider id is 1 to 32 lowercase ASCII letters, digits or '-', \
             and neither starts nor ends with '-'"
        );
    }
}
