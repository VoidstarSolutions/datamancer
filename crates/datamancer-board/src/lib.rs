//! A table of latest values per instrument, folded from the market event
//! stream.
//!
//! [`Board::apply`] is a synchronous fold over
//! [`datamancer_core::MarketEvent`]. The crate never reads a clock, and uses
//! only the fixed-point `Price` and `Quantity` types. A [`Row`] belongs to one
//! [`datamancer_core::Instrument`], which carries its provider; no value is
//! ever filled from another provider's instrument. Each row's [`RowState`]
//! folds the state and the gaps the stream tells each of the row's
//! subscriptions. Each provider's health, given to [`Board::provider`], is
//! held beside the rows and changes none of them. A row's computed values,
//! such as [`Row::spread`] and [`Row::change`], are plain arithmetic on its
//! own numbers. A named arrangement of the board, a [`View`], is kept in one
//! versioned file through [`ViewFile::load`] and [`ViewFile::save`], the only
//! I/O in the crate.
//! [`wire_row`], [`wire_delta`] and [`wire_provider`] give the JSON shapes a
//! page reads.
//!
//! # Examples
//!
//! ```
//! use std::time::Duration;
//!
//! use datamancer_board::{Board, wire_delta};
//! use datamancer_core::{Instrument, InstrumentEntry, ProviderId, Timestamp};
//!
//! let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
//! let mut board = Board::new(Duration::from_secs(5));
//! board.add(&InstrumentEntry::bare(aapl));
//!
//! let json = serde_json::to_value(wire_delta(&board.take_delta(Timestamp(0))))?;
//! assert_eq!(json["changed"][0]["key"], "alpaca:AAPL");
//! assert_eq!(json["changed"][0]["state"], "awaiting_data");
//! # Ok::<(), serde_json::Error>(())
//! ```
#![forbid(unsafe_code)]

mod board;
mod compute;
mod delta;
mod row;
mod state;
mod view;
mod wire;

pub use board::Board;
pub use compute::{ChangeUnavailable, HistoryClose, PercentNanos};
pub use delta::BoardDelta;
pub use row::{DataKind, DayValue, PriorClose, QuoteValue, Row, Stamped, TradeValue, UnshownKind};
pub use state::RowState;
pub use view::{
    ColumnSpec, Filter, FilterOp, InvalidReason, ProviderFilter, SortKey, SymbolChange,
    VIEW_FILE_VERSION, View, ViewError, ViewFile,
};
pub use wire::{
    WireDelta, WireNotice, WireProvider, WireRow, WireState, wire_delta, wire_provider, wire_row,
};
