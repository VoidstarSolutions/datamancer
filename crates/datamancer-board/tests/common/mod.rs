//! Builders shared by the integration tests.
// Each test binary compiles this module and uses only some of it.
#![allow(dead_code)]

use datamancer_core::{
    AssetClass, Bar, BarInterval, Control, ControlKind, DownCause, EventKind, Instrument,
    InstrumentEntry, InstrumentMetadata, MarketDataState, MarketEvent, Price, ProviderHealth,
    ProviderId, ProviderState, Quantity, Quote, Seq, SubscriptionRef, SubscriptionState, Timestamp,
    Trade,
};
use serde_json::json;

fn instrument(provider: &'static str, symbol: &'static str) -> Instrument {
    Instrument::from_static(ProviderId::from_static(provider), symbol)
}

fn classed(provider: &'static str, symbol: &'static str, class: AssetClass) -> InstrumentEntry {
    InstrumentEntry::new(
        instrument(provider, symbol),
        InstrumentMetadata::default().with_asset_class(class),
    )
}

/// The catalog entry of `provider`'s `symbol` with no metadata.
pub fn entry(provider: &'static str, symbol: &'static str) -> InstrumentEntry {
    InstrumentEntry::bare(instrument(provider, symbol))
}

/// The entry of a crypto instrument.
pub fn crypto(provider: &'static str, symbol: &'static str) -> InstrumentEntry {
    classed(provider, symbol, AssetClass::Crypto)
}

/// The entry of an equity.
pub fn equity(provider: &'static str, symbol: &'static str) -> InstrumentEntry {
    classed(provider, symbol, AssetClass::Equity)
}

/// A trade of `i` of 100 units at `px` units, stamped `seq` and at time
/// `seq`.
pub fn trade(i: &Instrument, seq: u64, px: i64) -> MarketEvent {
    MarketEvent::Trade(Trade {
        price: Price::from_units(px),
        size: Quantity::from_units(100),
        seq: Seq(seq),
        source_ts: Timestamp(seq.cast_signed()),
        rx_ts: Timestamp(seq.cast_signed()),
        instrument: i.clone(),
    })
}

/// A quote of `i` bid at `bid` units for 10 units and asked one unit higher
/// for 20 units, stamped `seq` and at time `seq`.
pub fn quote(i: &Instrument, seq: u64, bid: i64) -> MarketEvent {
    MarketEvent::Quote(Quote {
        bid: Price::from_units(bid),
        bid_size: Quantity::from_units(10),
        ask: Price::from_units(bid + 1),
        ask_size: Quantity::from_units(20),
        seq: Seq(seq),
        source_ts: Timestamp(seq.cast_signed()),
        rx_ts: Timestamp(seq.cast_signed()),
        instrument: i.clone(),
    })
}

/// A bar of `i` closing at `close` units, opened one unit lower, with a high
/// two units above the close, a low three units below it and a volume of
/// 61,400 units, so that no two of its values are equal.
fn bar_at(i: &Instrument, interval: BarInterval, seq: u64, close: i64) -> MarketEvent {
    MarketEvent::Bar(Bar {
        instrument: i.clone(),
        interval,
        source_ts: Timestamp(seq.cast_signed()),
        rx_ts: Timestamp(seq.cast_signed()),
        seq: Seq(seq),
        open: Price::from_units(close - 1),
        high: Price::from_units(close + 2),
        low: Price::from_units(close - 3),
        close: Price::from_units(close),
        volume: Quantity::from_units(61_400),
    })
}

/// A one-day bar of `i` closing at `close` units, its other values as
/// [`bar_at`] sets them.
pub fn day_bar(i: &Instrument, seq: u64, close: i64) -> MarketEvent {
    bar_at(i, BarInterval::OneDay, seq, close)
}

/// A bar of `i` of any interval, closing at ten units.
pub fn bar(i: &Instrument, interval: BarInterval, seq: u64) -> MarketEvent {
    bar_at(i, interval, seq, 10)
}

/// A control event of `kind` raised at time `at`.
pub fn control(kind: ControlKind, at: i64) -> MarketEvent {
    MarketEvent::Control(Control {
        at: Timestamp(at),
        kind,
    })
}

/// The `Stream` control telling `i`'s subscription of `kind` its `state`.
pub fn stream(i: &Instrument, kind: EventKind, state: SubscriptionState) -> MarketEvent {
    control(
        ControlKind::Stream {
            subscription: SubscriptionRef {
                instrument: i.clone(),
                kind,
            },
            state,
        },
        0,
    )
}

/// A `Gap` of unknown span for `i`'s subscription of `kind`.
pub fn gap(i: &Instrument, kind: EventKind) -> MarketEvent {
    control(
        ControlKind::Gap {
            subscription: SubscriptionRef {
                instrument: i.clone(),
                kind,
            },
            span: None,
        },
        0,
    )
}

/// The up state with data as `data`.
pub fn up(data: MarketDataState) -> SubscriptionState {
    SubscriptionState::Up { data }
}

/// The down state for `cause`.
pub fn down(cause: DownCause) -> SubscriptionState {
    SubscriptionState::Down { cause }
}

/// The health of `provider`, with `notices` as `(at, text)`, oldest first.
/// Deserialized, as core offers no constructor.
pub fn health(
    provider: &str,
    state: ProviderState,
    detail: Option<&str>,
    notices: &[(i64, &str)],
) -> ProviderHealth {
    let notices: Vec<_> = notices
        .iter()
        .map(|(at, text)| json!({ "at": at, "text": text }))
        .collect();
    serde_json::from_value(json!({
        "provider": provider,
        "state": state,
        "detail": detail,
        "notices": notices,
    }))
    .expect("a provider health")
}
