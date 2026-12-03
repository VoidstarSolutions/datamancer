//! Instrument identity.
//!
//! An `Instrument` is the qualifying tuple `(provider, asset_class, symbol)`.
//! Symbol grammar is provider-specific (`"AAPL"` on Alpaca equities,
//! `"BTC/USD"` on Alpaca crypto), so the provider and asset class are needed
//! to make the identifier unique across the union of all sources.

use std::borrow::Cow;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::EventKind;

/// Stable identifier for a market-data provider.
///
/// Matches the value returned by [`crate::Provider::id`]. The `Cow`
/// representation keeps the common case — a static provider constant such as
/// `"alpaca"` — zero-allocation while still supporting runtime-constructed
/// ids for multi-tenant deployments and test fakes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ProviderId(Cow<'static, str>);

impl ProviderId {
    /// Construct from a `'static` string. `const`-callable for top-level
    /// provider constants.
    #[must_use]
    pub const fn from_static(id: &'static str) -> Self {
        Self(Cow::Borrowed(id))
    }

    /// Construct from an owned string. Use this for ids produced at runtime
    /// (e.g. parsed configuration).
    pub fn new(id: impl Into<String>) -> Self {
        Self(Cow::Owned(id.into()))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ProviderId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&'static str> for ProviderId {
    fn from(s: &'static str) -> Self {
        Self::from_static(s)
    }
}

impl From<String> for ProviderId {
    fn from(s: String) -> Self {
        Self::new(s)
    }
}

/// Broad classification of what an instrument trades.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum AssetClass {
    Equity,
    Etf,
    Crypto,
    /// An exchange-listed futures contract, named explicitly, e.g. `ESZ6`;
    /// no roll or continuous contract.
    Future,
}

impl fmt::Display for AssetClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Equity => f.write_str("equity"),
            Self::Etf => f.write_str("etf"),
            Self::Crypto => f.write_str("crypto"),
            Self::Future => f.write_str("future"),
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
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Instrument {
    provider: ProviderId,
    asset_class: AssetClass,
    symbol: String,
}

impl Instrument {
    /// Construct from the qualifying tuple.
    pub fn new(
        provider: impl Into<ProviderId>,
        asset_class: AssetClass,
        symbol: impl Into<String>,
    ) -> Self {
        Self {
            provider: provider.into(),
            asset_class,
            symbol: symbol.into(),
        }
    }

    /// The provider that serves this instrument. Stable for the lifetime of
    /// the value; matches the `id()` of some registered [`crate::Provider`].
    #[must_use]
    pub fn provider(&self) -> &ProviderId {
        &self.provider
    }

    /// The instrument's broad asset class.
    #[must_use]
    pub fn asset_class(&self) -> AssetClass {
        self.asset_class
    }

    /// The provider-specific symbol string.
    #[must_use]
    pub fn symbol(&self) -> &str {
        &self.symbol
    }
}

impl fmt::Display for Instrument {
    /// `"AAPL (alpaca/equity)"` — symbol-first for log readability, with the
    /// qualifying tuple in parentheses so collisions are visible at a glance.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} ({}/{})",
            self.symbol, self.provider, self.asset_class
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
    use super::{AssetClass, Instrument, InstrumentInfo, ProviderId};
    use crate::{BarInterval, EventKind};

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
        let legacy = r#"{"instrument":{"provider":"alpaca","asset_class":"Equity","symbol":"AAPL"},"kinds":["Trade"]}"#;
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
        let bare = r#"{"instrument":{"provider":"alpaca","asset_class":"Equity","symbol":"AAPL"},"live_kinds":["Trade"],"history_kinds":[]}"#;
        let parsed: InstrumentInfo = serde_json::from_str(bare).unwrap();
        assert!(parsed.capabilities.is_none());

        // InstrumentEntry::bare has no capabilities.
        let entry = InstrumentEntry::bare(inst);
        assert!(entry.capabilities.is_none());
    }
}
