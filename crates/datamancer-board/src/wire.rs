//! Serialisable shapes of rows, deltas and provider health for the page.
//!
//! Every price, size and volume is core's exact decimal text and every
//! timestamp is a decimal integer string, because neither an `i64` nor a
//! 1e-9 fixed-point value fits a JavaScript number.

use datamancer_core::{
    AssetClass, DisconnectCause, DownCause, Instrument, ProviderHealth, ProviderState,
    SubscriptionState, Timestamp,
};
use serde::Serialize;

use crate::compute::ChangeUnavailable;
use crate::delta::BoardDelta;
use crate::row::{DataKind, PriorClose, Row};
use crate::state::RowState;

/// A row's state, or one kind's reading, as the page receives it, serialised
/// as the `snake_case` variant name (for example `"awaiting_data"`).
///
/// It follows [`RowState`], except that a [`RowState::Live`] row reads
/// [`WireState::Stale`] when its `stale` flag is set. A kind's reading is
/// never `Stale`.
///
/// The set is closed: a new state is a breaking change, so that a page fails to
/// compile rather than miss it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum WireState {
    /// [`RowState::AwaitingData`].
    AwaitingData,
    /// [`RowState::Live`] and not stale.
    Live,
    /// [`RowState::Live`] and stale.
    Stale,
    /// [`RowState::Gapped`].
    Gapped,
    /// [`RowState::Down`]; why is in `state_detail`.
    Down,
    /// [`RowState::Ended`].
    Ended,
}

/// One row as the page receives it (camelCase JSON).
///
/// Prices, sizes and volume are the decimal text their
/// [`Price`](datamancer_core::Price) or
/// [`Quantity`](datamancer_core::Quantity) displays as, for example
/// `"231.4"`; timestamps are `source_ts` nanoseconds as decimal integer
/// strings. A value the row does not have is `null`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WireRow {
    /// The row's key, its instrument's [`Instrument::key`]
    /// (`"provider:symbol"`), which [`Instrument::from_key`] reads back.
    pub key: String,
    /// The provider the row's values came from.
    pub provider: String,
    /// The asset class in core's serde form, for example `"equity"`; `null`
    /// when the catalog entry named none.
    pub asset_class: Option<AssetClass>,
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
    /// Ask minus bid; see [`Row::spread`].
    pub spread: Option<String>,
    /// Midpoint of bid and ask; see [`Row::mid`].
    pub mid: Option<String>,
    /// Last price minus prior close; see [`Row::change`].
    pub change: Option<String>,
    /// Change as a percentage of the prior close; see [`Row::change_pct`].
    pub change_pct: Option<String>,
    /// The day's high minus low; see [`Row::day_range`].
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
    /// The trades' [`Row::subscription`] state in core's serde form, for
    /// example `"pending"` or `{"up":{"data":"realtime"}}`; `null` when never
    /// told.
    pub trade_state: Option<SubscriptionState>,
    /// The quotes' state, as `trade_state` is.
    pub quote_state: Option<SubscriptionState>,
    /// The day bars' state, as `trade_state` is.
    pub day_state: Option<SubscriptionState>,
    /// The trades' [`Row::gapped`] flag, whatever the row's `state`.
    pub trade_gapped: bool,
    /// The quotes' flag, as `trade_gapped` is.
    pub quote_gapped: bool,
    /// The day bars' flag, as `trade_gapped` is.
    pub day_gapped: bool,
    /// How the trades read on their own ([`Row::kind_state`]), in the same
    /// names as `state`; `null` when never told a state. Never `"stale"`: a
    /// kind has no staleness of its own, so it can be `"live"` in a `stale`
    /// row. Why a `down` kind is down is in `trade_state`, and a refusal's
    /// text in `trade_refusal`.
    pub trade_reading: Option<WireState>,
    /// The quotes' reading, as `trade_reading` is.
    pub quote_reading: Option<WireState>,
    /// The day bars' reading, as `trade_reading` is.
    pub day_reading: Option<WireState>,
    /// The trades' [`Row::refusal`] text; `null` unless the host's refusal is
    /// what holds the kind down.
    pub trade_refusal: Option<String>,
    /// The quotes' refusal text, as `trade_refusal` is.
    pub quote_refusal: Option<String>,
    /// The day bars' refusal text, as `trade_refusal` is.
    pub day_refusal: Option<String>,
    /// The row's state as the page shows it; see [`WireState`].
    pub state: WireState,
    /// For a `down` row, the text [`Board::refuse`](crate::Board::refuse)
    /// gave for the kind that is down, else the name of its [`DownCause`].
    /// The names are flat, not core's serde form: a
    /// [`DownCause::Provider`] is named by its [`DisconnectCause`] alone
    /// (`error`, `unauthenticated`, `companion_unreachable` or `disabled`),
    /// and the others are `link` and `refused`. `null` in every other state.
    pub state_detail: Option<String>,
}

/// One of a provider's recent errors as the page receives it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WireNotice {
    /// When the error was last reported, in nanoseconds as a decimal integer
    /// string.
    pub at: String,
    /// The error's text.
    pub text: String,
}

/// One provider's health as the page receives it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WireProvider {
    /// The provider's id.
    pub provider: String,
    /// The connection state in core's serde form, for example
    /// `"disconnected"`.
    pub state: ProviderState,
    /// The provider's last error, if it still stands.
    pub detail: Option<String>,
    /// The provider's recent errors, oldest first.
    pub notices: Vec<WireNotice>,
}

/// A board delta as the page receives it (camelCase JSON).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WireDelta {
    /// Rows touched since the last delta.
    pub changed: Vec<WireRow>,
    /// Keys of the rows removed since the last delta, as [`WireRow::key`]
    /// writes them.
    pub removed: Vec<String>,
    /// Providers whose health changed since the last delta.
    pub providers: Vec<WireProvider>,
}

fn ts(t: Timestamp) -> String {
    t.0.to_string()
}

fn cause_name(cause: DownCause) -> &'static str {
    match cause {
        DownCause::Provider(DisconnectCause::Error) => "error",
        DownCause::Provider(DisconnectCause::Unauthenticated) => "unauthenticated",
        DownCause::Provider(DisconnectCause::CompanionUnreachable) => "companion_unreachable",
        DownCause::Provider(DisconnectCause::Disabled) => "disabled",
        DownCause::Link => "link",
        DownCause::Refused => "refused",
    }
}

/// The name the page reads for `state`.
fn wire_state(state: RowState) -> WireState {
    match state {
        RowState::AwaitingData => WireState::AwaitingData,
        RowState::Live { stale: false } => WireState::Live,
        RowState::Live { stale: true } => WireState::Stale,
        RowState::Gapped => WireState::Gapped,
        RowState::Down { .. } => WireState::Down,
        RowState::Ended => WireState::Ended,
    }
}

/// The row's `state_detail`.
fn state_detail_of(row: &Row) -> Option<String> {
    let RowState::Down { cause, kind } = row.state else {
        return None;
    };
    let detail = row.refusal(kind).unwrap_or_else(|| cause_name(cause));
    Some(detail.to_owned())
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
        } => (Some(close.to_string()), Some(adjustment.as_str()), None),
        PriorClose::Unavailable(reason) => (None, None, Some(*reason)),
        PriorClose::Unknown => (None, None, None),
    };
    let reading = |kind| row.kind_state(kind).map(wire_state);
    let refusal = |kind| row.refusal(kind).map(str::to_owned);

    WireRow {
        key: row.instrument.key(),
        provider: row.instrument.provider().as_str().to_owned(),
        asset_class: row.asset_class,
        symbol: row.instrument.symbol().to_owned(),
        last: last.map(|s| s.value.price.to_string()),
        last_size: last.map(|s| s.value.size.to_string()),
        bid: quote.map(|s| s.value.bid.to_string()),
        bid_size: quote.map(|s| s.value.bid_size.to_string()),
        ask: quote.map(|s| s.value.ask.to_string()),
        ask_size: quote.map(|s| s.value.ask_size.to_string()),
        open: day.map(|s| s.value.open.to_string()),
        high: day.map(|s| s.value.high.to_string()),
        low: day.map(|s| s.value.low.to_string()),
        close: day.map(|s| s.value.close.to_string()),
        volume: day.map(|s| s.value.volume.to_string()),
        prior_close,
        spread: row.spread().map(|p| p.to_string()),
        mid: row.mid().map(|p| p.to_string()),
        change: row.change().map(|p| p.to_string()),
        change_pct: row.change_pct().map(|p| p.to_string()),
        day_range: row.day_range().map(|p| p.to_string()),
        prior_close_adjustment,
        change_unavailable,
        last_ts: last.map(|s| ts(s.source_ts)),
        quote_ts: quote.map(|s| ts(s.source_ts)),
        day_ts: day.map(|s| ts(s.source_ts)),
        trade_state: row.subscription(DataKind::Trade),
        quote_state: row.subscription(DataKind::Quote),
        day_state: row.subscription(DataKind::DayBar),
        trade_gapped: row.gapped(DataKind::Trade),
        quote_gapped: row.gapped(DataKind::Quote),
        day_gapped: row.gapped(DataKind::DayBar),
        trade_reading: reading(DataKind::Trade),
        quote_reading: reading(DataKind::Quote),
        day_reading: reading(DataKind::DayBar),
        trade_refusal: refusal(DataKind::Trade),
        quote_refusal: refusal(DataKind::Quote),
        day_refusal: refusal(DataKind::DayBar),
        state: wire_state(row.state),
        state_detail: state_detail_of(row),
    }
}

/// Converts one provider's health for the page. Its `surfaces` are not sent.
///
/// # Arguments
///
/// * `health` - a [`ProviderHealth`], as
///   [`Board::providers`](crate::Board::providers) or a [`BoardDelta`] holds
///   it.
#[must_use]
pub fn wire_provider(health: &ProviderHealth) -> WireProvider {
    WireProvider {
        provider: health.provider.as_str().to_owned(),
        state: health.state,
        detail: health.detail.clone(),
        notices: health
            .notices
            .iter()
            .map(|n| WireNotice {
                at: ts(n.at),
                text: n.text.clone(),
            })
            .collect(),
    }
}

/// Converts a board delta for the page; each changed row goes through
/// [`wire_row`] and each provider through [`wire_provider`].
///
/// # Arguments
///
/// * `delta` - a [`BoardDelta`] from
///   [`Board::take_delta`](crate::Board::take_delta).
#[must_use]
pub fn wire_delta(delta: &BoardDelta) -> WireDelta {
    WireDelta {
        changed: delta.changed.iter().map(wire_row).collect(),
        removed: delta.removed.iter().map(Instrument::key).collect(),
        providers: delta.providers.iter().map(wire_provider).collect(),
    }
}
