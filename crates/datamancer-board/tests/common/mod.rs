//! Event builders shared by the integration tests.
// Each test binary compiles this module and uses only some of it.
#![allow(dead_code)]

use datamancer_core::{
    Control, ControlKind, Instrument, MarketEvent, Price, Quantity, Quote, Seq, Timestamp, Trade,
};

/// A trade of `i` at `px` units, stamped `seq` and at time `seq`.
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

/// A quote of `i` bid at `bid` units and asked one unit higher, stamped
/// `seq` and at time `seq`.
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

/// A control event of `kind` at time `ts`.
pub fn control(kind: ControlKind, ts: i64) -> MarketEvent {
    MarketEvent::Control(Control {
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        seq: Seq(1),
        kind,
    })
}
