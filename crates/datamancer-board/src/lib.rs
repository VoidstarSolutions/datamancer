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
//! held beside the rows and changes none of them.
#![forbid(unsafe_code)]

mod board;
mod delta;
mod row;
mod state;

pub use board::Board;
pub use delta::BoardDelta;
pub use row::{DataKind, DayValue, QuoteValue, Row, Stamped, TradeValue, UnshownKind};
pub use state::RowState;
