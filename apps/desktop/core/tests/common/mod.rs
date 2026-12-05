//! Instruments, event builders and fakes shared by the integration tests.
// Each test binary compiles this module and uses only some of it.
#![allow(dead_code)]

use datamancer_board::DataKind;
use datamancer_core::{
    AssetClass, Control, ControlKind, HealthView, Instrument, MarketDataState, MarketEvent, Price,
    ProviderId, Quantity, Quote, Seq, Timestamp, Trade,
};
use datamancer_desktop_core::status::ConnectionView;

/// The version every fake daemon reports.
pub const DAEMON_VERSION: &str = "0.11.0";

/// The connection painted while a fake daemon is connected.
pub fn connected() -> ConnectionView {
    ConnectionView::Connected {
        daemon_version: DAEMON_VERSION.into(),
    }
}

/// An Alpaca equity.
pub fn equity(symbol: &str) -> Instrument {
    Instrument::new(ProviderId::new("alpaca"), AssetClass::Equity, symbol)
}

/// An Alpaca crypto pair.
pub fn crypto(symbol: &str) -> Instrument {
    Instrument::new(ProviderId::new("alpaca"), AssetClass::Crypto, symbol)
}

/// A trade of `instrument` at `raw_price` (the price's raw fixed-point
/// value), of one unit, stamped `seq` and at time `ts`.
pub fn trade(instrument: &Instrument, seq: u64, raw_price: i64, ts: i64) -> MarketEvent {
    MarketEvent::Trade(Trade {
        price: Price::from_raw(raw_price),
        size: Quantity::from_units(1),
        seq: Seq(seq),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        instrument: instrument.clone(),
    })
}

/// A quote of `instrument` with the given raw bid and ask prices, sizes of
/// ten and twenty units, stamped `seq` and at time `ts`.
pub fn quote(
    instrument: &Instrument,
    seq: u64,
    raw_bid: i64,
    raw_ask: i64,
    ts: i64,
) -> MarketEvent {
    MarketEvent::Quote(Quote {
        bid: Price::from_raw(raw_bid),
        bid_size: Quantity::from_units(10),
        ask: Price::from_raw(raw_ask),
        ask_size: Quantity::from_units(20),
        seq: Seq(seq),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        instrument: instrument.clone(),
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

/// A market data state control for one instrument and kind at time `ts`.
pub fn data_state(
    instrument: &Instrument,
    kind: DataKind,
    state: MarketDataState,
    ts: i64,
) -> MarketEvent {
    control(
        ControlKind::MarketDataState {
            instrument: instrument.clone(),
            kind: kind.into(),
            state,
        },
        ts,
    )
}

/// A health view as a daemon pushes it, captured at `captured_at`, with the
/// given providers and streams in their JSON shape.
pub fn health_with(
    captured_at: Timestamp,
    providers: &serde_json::Value,
    streams: &serde_json::Value,
) -> HealthView {
    serde_json::from_value(serde_json::json!({
        "schema_version": 3,
        "daemon": {
            "version": "0.11.0",
            "credential_backend": "file",
            "captured_at": captured_at.0,
        },
        "providers": providers,
        "streams": streams,
    }))
    .unwrap()
}

/// A health view naming one connected provider and no streams, captured at
/// `captured_at`.
pub fn health_view(captured_at: Timestamp) -> HealthView {
    health_with(
        captured_at,
        &serde_json::json!([{
            "provider": "alpaca",
            "state": "connected",
            "detail": null,
        }]),
        &serde_json::json!([]),
    )
}

/// The time the test clock reads at the start of a test, in nanoseconds.
pub const EPOCH: i64 = 1_700_000_000_000_000_000;
