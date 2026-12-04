//! A table of latest values per instrument, folded from the market event
//! stream.
//!
//! [`Board::apply`] is a synchronous fold over
//! [`datamancer_core::MarketEvent`]. The only I/O is the view file ([`load`]
//! and [`save`]); the crate never reads a clock, and uses only the fixed-point
//! `Price` and `Quantity` types. A [`Row`] belongs to one
//! [`datamancer_core::Instrument`], which carries its provider; no value is
//! ever filled from another provider's instrument.
#![forbid(unsafe_code)]

mod board;
mod compute;
mod delta;
mod row;
mod view;
mod wire;

pub use board::{Board, MAX_NOTICES};
pub use compute::{ChangeUnavailable, HistoryClose, PercentNanos};
pub use delta::BoardDelta;
pub use row::{
    BrokerageNotice, DataKind, DayValue, PriorClose, QuoteValue, Row, RowState, Stamped,
    TradeValue, UnshownKind,
};
pub use view::{
    BrokerageFilter, ColumnSpec, Filter, FilterOp, SortKey, SymbolChange, VIEW_FILE_VERSION, View,
    ViewError, ViewFile, load, save, symbol_change,
};
pub use wire::{WireDelta, WireRow, WireState, decimal, row_key, wire_delta, wire_row};
