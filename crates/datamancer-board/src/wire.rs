//! Serialisable shapes of rows and deltas for the page.
//!
//! Every price, size and volume is an exact decimal string and every
//! timestamp is a decimal integer string, because neither an `i64` nor a
//! 1e-9 fixed-point value fits a JavaScript number.

use datamancer_core::{DisconnectCause, Instrument, MarketDataState, Price, Quantity, Timestamp};
use serde::{Serialize, Serializer};

use crate::compute::ChangeUnavailable;
use crate::delta::BoardDelta;
use crate::row::{DataKind, PriorClose, Row, RowState};

const SCALE: u128 = 1_000_000_000;

/// Renders a 1e-9 fixed-point integer as a plain decimal.
///
/// Trailing fractional zeros are trimmed, so `231_400_000_000` is `"231.4"`,
/// `20_000_000` is `"0.02"`, `-1_000_000_000` is `"-1"` and `0` is `"0"`.
#[must_use]
pub fn decimal(raw: i128) -> String {
    let magnitude = raw.unsigned_abs();
    let whole = magnitude / SCALE;
    let frac = magnitude % SCALE;
    let sign = if raw < 0 { "-" } else { "" };
    if frac == 0 {
        return format!("{sign}{whole}");
    }
    let frac = format!("{frac:09}");
    format!("{sign}{whole}.{}", frac.trim_end_matches('0'))
}

/// The row key for an instrument: `"<provider>|<asset class>|<symbol>"`.
///
/// Within each part, `\` is written as `\\` and `|` as `\|`, so an
/// unescaped `|` only ever separates parts and two different instruments
/// never share a key. A part with neither character is written as it is, so
/// an ordinary instrument's key is, for example, `"alpaca|equity|AAPL"`.
#[must_use]
pub fn row_key(instrument: &Instrument) -> String {
    let mut key = String::new();
    push_escaped(&mut key, instrument.provider().as_str());
    key.push('|');
    push_escaped(&mut key, &instrument.asset_class().to_string());
    key.push('|');
    push_escaped(&mut key, instrument.symbol());
    key
}

fn push_escaped(key: &mut String, part: &str) {
    for c in part.chars() {
        if c == '\\' || c == '|' {
            key.push('\\');
        }
        key.push(c);
    }
}

/// A row's state as the page receives it, serialised as the `snake_case`
/// variant name (for example `"awaiting_data"`).
///
/// It follows [`RowState`], except that a [`RowState::Live`] row reads
/// [`WireState::Stale`] when its `stale` flag is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum WireState {
    /// [`RowState::AwaitingData`].
    AwaitingData,
    /// [`RowState::Live`] and not stale.
    Live,
    /// [`RowState::Live`] and stale.
    Stale,
    /// [`RowState::Gapped`].
    Gapped,
    /// [`RowState::Disconnected`]; the cause is in `state_detail`.
    Disconnected,
    /// [`RowState::Refused`]; the message is in `state_detail`.
    Refused,
}

/// One row as the page receives it (camelCase JSON).
///
/// Prices, sizes and volume are decimal strings (see [`decimal`]);
/// timestamps are `source_ts` nanoseconds as decimal integer strings. A value
/// the row does not have is `null`.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WireRow {
    /// The row's key, in the format [`row_key`] defines.
    pub key: String,
    /// The provider the row's values came from.
    pub provider: String,
    /// The asset class in its lowercase text form.
    pub asset_class: String,
    /// The instrument's symbol.
    pub symbol: String,
    /// Last trade price.
    pub last: Option<String>,
    /// Last trade size.
    pub last_size: Option<String>,
    /// Best bid price.
    pub bid: Option<String>,
    /// Size at the best bid.
    pub bid_size: Option<String>,
    /// Best ask price.
    pub ask: Option<String>,
    /// Size at the best ask.
    pub ask_size: Option<String>,
    /// The day's open.
    pub open: Option<String>,
    /// The day's high.
    pub high: Option<String>,
    /// The day's low.
    pub low: Option<String>,
    /// The day bar's latest price.
    pub close: Option<String>,
    /// The day's volume.
    pub volume: Option<String>,
    /// The previous session's close.
    pub prior_close: Option<String>,
    /// Ask minus bid.
    pub spread: Option<String>,
    /// Midpoint of bid and ask.
    pub mid: Option<String>,
    /// Last price minus prior close.
    pub change: Option<String>,
    /// Change as a percentage of the prior close.
    pub change_pct: Option<String>,
    /// The day's high minus low.
    pub day_range: Option<String>,
    /// The adjustment of `prior_close`, as
    /// [`Adjustment::as_str`](datamancer_core::Adjustment::as_str) spells it;
    /// present whenever `prior_close` is.
    pub prior_close_adjustment: Option<&'static str>,
    /// Why no change can be shown; see [`ChangeUnavailable`].
    pub change_unavailable: Option<ChangeUnavailable>,
    /// Source time of the last trade.
    pub last_ts: Option<String>,
    /// Source time of the quote.
    pub quote_ts: Option<String>,
    /// Source time of the day bar.
    pub day_ts: Option<String>,
    /// The trades' data state ([`Row::data_state`] for [`DataKind::Trade`],
    /// whose rustdoc says when it can be trusted), serialised as the
    /// [`MarketDataState`] variant's `snake_case` name (for example
    /// `"delayed_frozen"`).
    #[serde(serialize_with = "data_state_name")]
    pub trade_data_state: MarketDataState,
    /// The quotes' data state, serialised as `trade_data_state` is.
    #[serde(serialize_with = "data_state_name")]
    pub quote_data_state: MarketDataState,
    /// The day bars' data state, serialised as `trade_data_state` is.
    #[serde(serialize_with = "data_state_name")]
    pub day_data_state: MarketDataState,
    /// The row's state as the page shows it; see [`WireState`].
    pub state: WireState,
    /// The refusal message, or the disconnect cause's `snake_case` name.
    pub state_detail: Option<String>,
}

/// A board delta as the page receives it (camelCase JSON).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WireDelta {
    /// Rows touched since the last delta.
    pub changed: Vec<WireRow>,
    /// Keys of the rows removed since the last delta; see [`row_key`].
    pub removed: Vec<String>,
    /// Whether a notice was added or cleared.
    pub notices_changed: bool,
}

fn price(p: Price) -> String {
    decimal(i128::from(p.raw()))
}

fn quantity(q: Quantity) -> String {
    decimal(i128::from(q.raw()))
}

fn ts(t: Timestamp) -> String {
    t.0.to_string()
}

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "serialize_with passes the field by reference"
)]
fn data_state_name<S: Serializer>(state: &MarketDataState, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(match state {
        MarketDataState::Realtime => "realtime",
        MarketDataState::Delayed => "delayed",
        MarketDataState::Frozen => "frozen",
        MarketDataState::DelayedFrozen => "delayed_frozen",
        MarketDataState::Unknown => "unknown",
    })
}

fn cause_name(cause: DisconnectCause) -> &'static str {
    match cause {
        DisconnectCause::Error => "error",
        DisconnectCause::Unauthenticated => "unauthenticated",
        DisconnectCause::CompanionUnreachable => "companion_unreachable",
        DisconnectCause::Disabled => "disabled",
        _ => "unknown",
    }
}

/// Converts a row for the page. Reads no clock and mutates nothing.
///
/// `state` is [`WireState::Stale`] instead of [`WireState::Live`] exactly
/// when the row's state is [`RowState::Live`] with `stale` set.
///
/// # Arguments
///
/// * `row` - the [`Row`] to convert, as a look
///   ([`Board::take_delta`](crate::Board::take_delta) or
///   [`Board::snapshot`](crate::Board::snapshot)) left it.
#[must_use]
pub fn wire_row(row: &Row) -> WireRow {
    let last = row.last.as_ref();
    let quote = row.quote.as_ref();
    let day = row.day.as_ref();

    let (prior_close, prior_close_adjustment, change_unavailable) = match &row.prior_close {
        PriorClose::Known {
            close, adjustment, ..
        } => (Some(price(*close)), Some(adjustment.as_str()), None),
        PriorClose::Unavailable(reason) => (None, None, Some(*reason)),
        PriorClose::Unknown => (None, None, None),
    };

    let (state, state_detail) = match &row.state {
        RowState::AwaitingData => (WireState::AwaitingData, None),
        RowState::Live { stale: false } => (WireState::Live, None),
        RowState::Live { stale: true } => (WireState::Stale, None),
        RowState::Gapped => (WireState::Gapped, None),
        RowState::Disconnected { cause } => {
            (WireState::Disconnected, Some(cause_name(*cause).to_owned()))
        }
        RowState::Refused { message, .. } => (WireState::Refused, Some(message.clone())),
    };

    WireRow {
        key: row_key(&row.instrument),
        provider: row.instrument.provider().as_str().to_owned(),
        asset_class: row.instrument.asset_class().to_string(),
        symbol: row.instrument.symbol().to_owned(),
        last: last.map(|s| price(s.value.price)),
        last_size: last.map(|s| quantity(s.value.size)),
        bid: quote.map(|s| price(s.value.bid)),
        bid_size: quote.map(|s| quantity(s.value.bid_size)),
        ask: quote.map(|s| price(s.value.ask)),
        ask_size: quote.map(|s| quantity(s.value.ask_size)),
        open: day.map(|s| price(s.value.open)),
        high: day.map(|s| price(s.value.high)),
        low: day.map(|s| price(s.value.low)),
        close: day.map(|s| price(s.value.close)),
        volume: day.map(|s| quantity(s.value.volume)),
        prior_close,
        spread: row.spread().map(price),
        mid: row.mid().map(price),
        change: row.change().map(price),
        change_pct: row.change_pct().map(|p| decimal(i128::from(p.0))),
        day_range: row.day_range().map(price),
        prior_close_adjustment,
        change_unavailable,
        last_ts: last.map(|s| ts(s.source_ts)),
        quote_ts: quote.map(|s| ts(s.source_ts)),
        day_ts: day.map(|s| ts(s.source_ts)),
        trade_data_state: row.data_state(DataKind::Trade),
        quote_data_state: row.data_state(DataKind::Quote),
        day_data_state: row.data_state(DataKind::DayBar),
        state,
        state_detail,
    }
}

/// Converts a board delta for the page; each changed row goes through
/// [`wire_row`].
///
/// # Arguments
///
/// * `delta` - a [`BoardDelta`] from
///   [`Board::take_delta`](crate::Board::take_delta).
#[must_use]
pub fn wire_delta(delta: &BoardDelta) -> WireDelta {
    WireDelta {
        changed: delta.changed.iter().map(wire_row).collect(),
        removed: delta.removed.iter().map(row_key).collect(),
        notices_changed: delta.notices_changed,
    }
}
