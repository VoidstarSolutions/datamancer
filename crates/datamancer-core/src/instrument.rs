//! Instrument identity.
//!
//! An `Instrument` is the qualifying tuple `(provider, asset_class, symbol)`.
//! Symbol grammar is provider-specific (`"AAPL"` on Alpaca equities,
//! `"BTC/USD"` on Alpaca crypto), so the provider and asset class are needed
//! to make the identifier unique across the union of all sources.

use std::borrow::Cow;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::{EventKind, Surface};

/// Stable identifier for a market-data provider.
///
/// Matches the value returned by [`crate::Provider::id`]. The `Cow`
/// representation keeps the common case — a static provider constant such as
/// `"alpaca"` — zero-allocation while still supporting runtime-read ids.
///
/// A provider id is 1 to 32 lowercase ASCII letters, ASCII digits or `-`,
/// neither starting nor ending with `-`. Every way in checks that form:
/// [`FromStr`] and [`TryFrom<String>`] return an error, deserializing fails,
/// and [`ProviderId::from_static`] (and `From<&'static str>`, which calls it)
/// panics, at compile time when called in a `const`. So a value of this type
/// is proof of the form, and its text never holds a `:`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize)]
#[serde(transparent)]
pub struct ProviderId(Cow<'static, str>);

impl ProviderId {
    /// The most bytes a provider id has.
    const MAX_LEN: usize = 32;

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

/// Calls [`ProviderId::from_static`].
///
/// # Panics
///
/// When the text does not have the form [`ProviderId`] states.
impl From<&'static str> for ProviderId {
    fn from(s: &'static str) -> Self {
        Self::from_static(s)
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

/// Writes the class's text. Format flags apply as they do to a `str`.
impl fmt::Display for AssetClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(match self {
            Self::Equity => "equity",
            Self::Etf => "etf",
            Self::Crypto => "crypto",
            Self::Future => "future",
        })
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
        match s {
            "equity" => Ok(Self::Equity),
            "etf" => Ok(Self::Etf),
            "crypto" => Ok(Self::Crypto),
            "future" => Ok(Self::Future),
            _ => Err(UnknownAssetClass),
        }
    }
}

/// Identifies one instrument as `(provider, asset_class, symbol)`.
///
/// The qualifying tuple is what makes the id unique: the same `symbol` can
/// appear under different providers or asset classes (an equity and an ETF
/// that share a ticker; the same crypto pair on multiple venues), and engine
/// code that holds an `Instrument` should be able to round-trip back to the
/// right provider without an external lookup.
///
/// Clones share one copy of the tuple, so cloning is cheap and never
/// allocates. Equality, ordering and hashing compare the tuple, field by
/// field in the order above, never whether two values share it.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Instrument(Arc<shared::Instrument>);

/// The shared tuple. It carries the public type's name because serde's
/// derived error messages and the derived `Debug` name the struct.
mod shared {
    use serde::{Deserialize, Serialize};

    use super::{AssetClass, ProviderId};

    #[derive(Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
    pub(super) struct Instrument {
        pub(super) provider: ProviderId,
        pub(super) asset_class: AssetClass,
        pub(super) symbol: String,
    }
}

impl Instrument {
    /// Construct from the qualifying tuple.
    pub fn new(
        provider: impl Into<ProviderId>,
        asset_class: AssetClass,
        symbol: impl Into<String>,
    ) -> Self {
        Self(Arc::new(shared::Instrument {
            provider: provider.into(),
            asset_class,
            symbol: symbol.into(),
        }))
    }

    /// The provider that serves this instrument. Stable for the lifetime of
    /// the value; matches the `id()` of some registered [`crate::Provider`].
    #[must_use]
    pub fn provider(&self) -> &ProviderId {
        &self.0.provider
    }

    /// The instrument's broad asset class.
    #[must_use]
    pub fn asset_class(&self) -> AssetClass {
        self.0.asset_class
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
    /// `"AAPL (alpaca/equity)"` — symbol-first for log readability, with the
    /// qualifying tuple in parentheses so collisions are visible at a glance.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} ({}/{})",
            self.symbol(),
            self.provider(),
            self.asset_class()
        )
    }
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
    pub instrument: Instrument,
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
    /// Order/fractional capabilities the provider could populate cheaply while
    /// listing this instrument. `None` = not populated inline (the on-demand
    /// `Provider::capabilities` path may still supply them). Absence of an
    /// inner field means unknown, never unsupported.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<crate::InstrumentCapabilities>,
}

/// How a provider's data for one asset class, kind and surface differs from
/// the shared meaning of that kind, in words for the person using the product.
///
/// A provider states its notes once, in [`ProviderNotes`], rather than on
/// every catalog row: the note depends on the provider's configuration and on
/// the asset class, never on the symbol.
///
/// `#[non_exhaustive]`: construct via [`DataNote::new`].
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DataNote {
    /// The asset class the note describes.
    pub asset_class: AssetClass,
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
    /// * `asset_class` - the asset class the note describes.
    /// * `kind` - the event kind the note describes.
    /// * `surface` - the surface the note describes.
    /// * `text` - the disclosure, as a short sentence.
    #[must_use]
    pub fn new(
        asset_class: AssetClass,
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

    /// The disclosure for `kind` on `surface` that applies to `instrument`,
    /// if its provider has one for the instrument's asset class.
    ///
    /// # Arguments
    ///
    /// * `instrument` - a catalog row's instrument; its provider and asset
    ///   class choose the note.
    /// * `kind` - the event kind to look up.
    /// * `surface` - the surface to look up.
    #[must_use]
    pub fn note(&self, instrument: &Instrument, kind: EventKind, surface: Surface) -> Option<&str> {
        self.notes
            .iter()
            .filter(|table| table.provider == *instrument.provider())
            .flat_map(|table| &table.notes)
            .find(|n| {
                n.asset_class == instrument.asset_class() && n.kind == kind && n.surface == surface
            })
            .map(|n| n.text.as_str())
    }
}

impl InstrumentInfo {
    /// A catalog row for `instrument` serving `live_kinds` on the streaming
    /// surface and `history_kinds` on the backfill surface, with no capabilities
    /// populated. Set the public `capabilities` field afterwards if the provider
    /// filled them inline.
    #[must_use]
    pub fn new(
        instrument: Instrument,
        live_kinds: Vec<EventKind>,
        history_kinds: Vec<EventKind>,
    ) -> Self {
        Self {
            instrument,
            live_kinds,
            history_kinds,
            capabilities: None,
        }
    }
}

/// One row of a provider's bulk instrument listing: the instrument plus any
/// capabilities the provider could populate *cheaply* during the listing.
/// Reused as the on-demand enrichment result and the `capabilities` control-op
/// reply element.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstrumentEntry {
    pub instrument: Instrument,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<crate::InstrumentCapabilities>,
}

impl InstrumentEntry {
    /// An entry with no capabilities populated.
    #[must_use]
    pub fn bare(instrument: Instrument) -> Self {
        Self {
            instrument,
            capabilities: None,
        }
    }
}

#[cfg(test)]
mod tests {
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
        AssetClass, DataNote, Instrument, InstrumentCatalog, InstrumentInfo, ProviderId,
        ProviderNotes, Surface,
    };
    use crate::{BarInterval, EventKind, InvalidProviderId, UnknownAssetClass};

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
        let aapl = Instrument::new(
            ProviderId::from_static("alpaca"),
            AssetClass::Equity,
            "AAPL",
        );
        let json = r#"{"provider":"alpaca","asset_class":"equity","symbol":"AAPL"}"#;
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
                r#"["alpaca","equity"]"#,
                "invalid length 2, expected struct Instrument with 3 elements at line 1 column 19",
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
        let aapl = alpaca(AssetClass::Equity);
        let clone = aapl.clone();
        assert!(std::ptr::eq(aapl.symbol(), clone.symbol()));
    }

    #[test]
    fn instruments_compare_by_provider_then_asset_class_then_symbol() {
        let id =
            |p: &'static str, c, s: &'static str| Instrument::new(ProviderId::from_static(p), c, s);
        let mut sorted = vec![
            id("b", AssetClass::Equity, "A"),
            id("a", AssetClass::Crypto, "A"),
            id("a", AssetClass::Equity, "B"),
            id("a", AssetClass::Equity, "A"),
        ];
        sorted.sort();
        assert_eq!(
            sorted,
            vec![
                id("a", AssetClass::Equity, "A"),
                id("a", AssetClass::Equity, "B"),
                id("a", AssetClass::Crypto, "A"),
                id("b", AssetClass::Equity, "A"),
            ]
        );
        assert_eq!(
            id("a", AssetClass::Equity, "A"),
            id("a", AssetClass::Equity, "A")
        );
    }

    #[test]
    fn an_instrument_debugs_as_its_fields() {
        assert_eq!(
            format!("{:?}", alpaca(AssetClass::Equity)),
            r#"Instrument { provider: ProviderId("alpaca"), asset_class: Equity, symbol: "AAPL" }"#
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
        let info = InstrumentInfo {
            instrument: Instrument::new(
                ProviderId::from_static("alpaca-crypto"),
                AssetClass::Crypto,
                "BTC/USD",
            ),
            live_kinds: vec![
                EventKind::Trade,
                EventKind::Quote,
                EventKind::Bar(BarInterval::OneDay),
            ],
            history_kinds: vec![EventKind::Bar(BarInterval::OneDay)],
            capabilities: None,
        };
        let json = serde_json::to_string(&info).unwrap();
        let back: InstrumentInfo = serde_json::from_str(&json).unwrap();
        assert_eq!(info, back);
    }

    /// The two lists are independent: neither is derivable from the other, and
    /// a row where they differ must survive the wire intact.
    #[test]
    fn instrument_info_keeps_surfaces_distinct() {
        let info = InstrumentInfo::new(
            Instrument::new(
                ProviderId::from_static("alpaca"),
                AssetClass::Equity,
                "AAPL",
            ),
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
        let legacy = r#"{"instrument":{"provider":"alpaca","asset_class":"equity","symbol":"AAPL"},"kinds":["trade"]}"#;
        assert!(serde_json::from_str::<InstrumentInfo>(legacy).is_err());
    }

    #[test]
    fn instrument_info_carries_capabilities() {
        use crate::{InstrumentCapabilities, InstrumentEntry};
        let inst = Instrument::new(
            ProviderId::from_static("alpaca"),
            AssetClass::Equity,
            "AAPL",
        );
        let info = InstrumentInfo {
            instrument: inst.clone(),
            live_kinds: vec![EventKind::Trade],
            history_kinds: vec![EventKind::Trade],
            capabilities: Some(InstrumentCapabilities {
                fractionable: Some(true),
                ..Default::default()
            }),
        };
        let back: InstrumentInfo =
            serde_json::from_str(&serde_json::to_string(&info).unwrap()).unwrap();
        assert_eq!(info, back);

        // JSON without the optional capabilities key still deserializes.
        let bare = r#"{"instrument":{"provider":"alpaca","asset_class":"equity","symbol":"AAPL"},"live_kinds":["trade"],"history_kinds":[]}"#;
        let parsed: InstrumentInfo = serde_json::from_str(bare).unwrap();
        assert!(parsed.capabilities.is_none());

        // InstrumentEntry::bare has no capabilities.
        let entry = InstrumentEntry::bare(inst);
        assert!(entry.capabilities.is_none());
    }

    fn catalog() -> InstrumentCatalog {
        let iex = "IEX feed: covers a small share of total US volume.";
        InstrumentCatalog::new(
            Vec::new(),
            vec![
                ProviderNotes::new(
                    ProviderId::from_static("other"),
                    vec![DataNote::new(
                        AssetClass::Equity,
                        EventKind::Trade,
                        Surface::Live,
                        "another provider's note",
                    )],
                ),
                ProviderNotes::new(
                    ProviderId::from_static("alpaca"),
                    vec![
                        DataNote::new(AssetClass::Equity, EventKind::Trade, Surface::Live, iex),
                        DataNote::new(AssetClass::Etf, EventKind::Trade, Surface::History, iex),
                    ],
                ),
            ],
        )
    }

    fn alpaca(class: AssetClass) -> Instrument {
        Instrument::new(ProviderId::from_static("alpaca"), class, "AAPL")
    }

    #[test]
    fn a_note_is_found_by_asset_class_kind_and_surface() {
        let catalog = catalog();
        let equity = alpaca(AssetClass::Equity);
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
            catalog.note(&alpaca(AssetClass::Etf), EventKind::Trade, Surface::History),
            Some("IEX feed: covers a small share of total US volume.")
        );
        assert_eq!(
            catalog.note(&alpaca(AssetClass::Etf), EventKind::Trade, Surface::Live),
            None
        );
    }

    #[test]
    fn a_note_comes_from_the_rows_own_provider() {
        let catalog = catalog();
        let other = Instrument::new(ProviderId::from_static("other"), AssetClass::Equity, "AAPL");
        assert_eq!(
            catalog.note(&other, EventKind::Trade, Surface::Live),
            Some("another provider's note")
        );
        let unlisted = Instrument::new(
            ProviderId::from_static("unlisted"),
            AssetClass::Equity,
            "AAPL",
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
                AssetClass::Equity,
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
                alpaca(AssetClass::Equity),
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
        let info = InstrumentInfo::new(alpaca(AssetClass::Equity), vec![EventKind::Trade], vec![]);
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
