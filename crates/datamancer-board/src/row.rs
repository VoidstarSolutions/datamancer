//! Row types.

use datamancer_core::{
    Adjustment, BarInterval, DisconnectCause, EventKind, Instrument, MarketDataState, Price,
    Quantity, Seq, Timestamp,
};

use crate::compute::ChangeUnavailable;

/// The kinds of data a row shows: its last trade ([`Row::last`]), quote
/// ([`Row::quote`]) and one-day bar ([`Row::day`]).
///
/// A [`RowState::Refused`] names one of these, so only data the board folds
/// can clear it. Converts from [`EventKind`] with [`TryFrom`] (any bar interval
/// but one day is an [`UnshownKind`]) and into it with [`From`].
///
/// # Examples
///
/// ```
/// use datamancer_board::{DataKind, UnshownKind};
/// use datamancer_core::{BarInterval, EventKind};
///
/// assert_eq!(
///     DataKind::try_from(EventKind::Bar(BarInterval::OneDay)),
///     Ok(DataKind::DayBar)
/// );
/// assert_eq!(
///     DataKind::try_from(EventKind::Bar(BarInterval::OneMinute)),
///     Err(UnshownKind)
/// );
/// assert_eq!(EventKind::from(DataKind::Quote), EventKind::Quote);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DataKind {
    /// Trades, [`EventKind::Trade`].
    Trade,
    /// Quotes, [`EventKind::Quote`].
    Quote,
    /// One-day bars, `EventKind::Bar(BarInterval::OneDay)`.
    DayBar,
}

/// The error of converting an [`EventKind`] the board does not show into a
/// [`DataKind`]: a bar of any interval but one day.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the board shows no bars of this interval")]
pub struct UnshownKind;

impl TryFrom<EventKind> for DataKind {
    type Error = UnshownKind;

    /// The [`DataKind`] of `kind`.
    ///
    /// # Errors
    ///
    /// [`UnshownKind`] for a bar of any interval but
    /// [`BarInterval::OneDay`].
    fn try_from(kind: EventKind) -> Result<Self, Self::Error> {
        match kind {
            EventKind::Trade => Ok(Self::Trade),
            EventKind::Quote => Ok(Self::Quote),
            EventKind::Bar(BarInterval::OneDay) => Ok(Self::DayBar),
            EventKind::Bar(_) => Err(UnshownKind),
        }
    }
}

impl From<DataKind> for EventKind {
    fn from(kind: DataKind) -> Self {
        match kind {
            DataKind::Trade => Self::Trade,
            DataKind::Quote => Self::Quote,
            DataKind::DayBar => Self::Bar(BarInterval::OneDay),
        }
    }
}

/// A value together with the source timestamp and sequence of the event that
/// produced it.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Stamped<T> {
    /// The value.
    pub value: T,
    /// The provider-reported time of the producing event.
    pub source_ts: Timestamp,
    /// The per-`(instrument, kind)` sequence of the producing event.
    pub seq: Seq,
}

/// The latest trade's price and size.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct TradeValue {
    /// Trade price.
    pub price: Price,
    /// Trade size.
    pub size: Quantity,
}

/// The latest quote's two sides.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct QuoteValue {
    /// Best bid price.
    pub bid: Price,
    /// Size at the best bid.
    pub bid_size: Quantity,
    /// Best ask price.
    pub ask: Price,
    /// Size at the best ask.
    pub ask_size: Quantity,
}

/// The current day's bar values.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct DayValue {
    /// First price of the day.
    pub open: Price,
    /// Highest price of the day.
    pub high: Price,
    /// Lowest price of the day.
    pub low: Price,
    /// Latest price of the day.
    pub close: Price,
    /// Volume traded during the day.
    pub volume: Quantity,
}

/// The previous session's closing price, when known.
///
/// A row's prior close leaves [`PriorClose::Unknown`] only through
/// [`Board::set_prior_close`], which checks the prior-close policy against the
/// row's own instrument, so a known prior close has always passed it. Outside
/// this crate [`PriorClose::Known`] can be read and matched with `..` but not
/// constructed:
///
/// ```compile_fail
/// use datamancer_board::PriorClose;
/// use datamancer_core::{Adjustment, Price, Timestamp};
///
/// let _ = PriorClose::Known {
///     close: Price::from_units(1),
///     bar_ts: Timestamp(0),
///     adjustment: Adjustment::Raw,
/// };
/// ```
///
/// [`Board::set_prior_close`]: crate::Board::set_prior_close
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum PriorClose {
    /// No prior close has been established.
    Unknown,
    /// The previous session's close, from [`Board::set_prior_close`].
    ///
    /// [`Board::set_prior_close`]: crate::Board::set_prior_close
    #[non_exhaustive]
    Known {
        /// The closing price.
        close: Price,
        /// The source timestamp of the bar the close came from.
        bar_ts: Timestamp,
        /// How the historical price is adjusted.
        adjustment: Adjustment,
    },
    /// No meaningful prior close exists, for the stated reason.
    Unavailable(ChangeUnavailable),
}

/// Where a row is in its life.
///
/// A new row is `AwaitingData`. Values are kept in every state. Each cause
/// moves the row as follows, where a cause not listed for a state leaves it
/// as it is:
///
/// | Cause | Effect |
/// | --- | --- |
/// | An applied data event | `AwaitingData`, `Gapped`: becomes `Live` with `stale` false. `Live`: stays, `stale` kept until the next look. `Disconnected`: stays, values updated. `Refused`: becomes `Live` with `stale` false only if the event's [`DataKind`] is the refused kind, else stays. |
/// | A gap for the instrument | `AwaitingData` or `Live`: becomes `Gapped`. `Gapped`, `Disconnected`, `Refused`: unchanged. |
/// | A refusal ([`Board::refuse`], or a subscription error for the row) | `Disconnected`: ignored. Any other state: becomes `Refused`, a later refusal replacing the message and kind of an earlier one. |
/// | A disconnect of the row's provider | Any state: becomes `Disconnected`; a disconnect with a different cause replaces the cause. |
/// | A reconnect of the row's provider | `Disconnected`: becomes `AwaitingData`, so a refusal that a disconnect replaced is forgotten. Any other state: unchanged. |
/// | A look ([`Board::take_delta`] or [`Board::snapshot`]) | `Live`: `stale` set from the row's [`Row::age`] at that time. Any other state: unchanged. |
///
/// A [`Board`] applies these causes; see [`Board::apply`] for what counts as
/// an applied data event.
///
/// [`Board`]: crate::Board
/// [`Board::refuse`]: crate::Board::refuse
/// [`Board::apply`]: crate::Board::apply
/// [`Board::take_delta`]: crate::Board::take_delta
/// [`Board::snapshot`]: crate::Board::snapshot
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum RowState {
    /// The row exists but no data event has arrived for it.
    AwaitingData,
    /// At least one data event has arrived for the row, and nothing since has
    /// marked it otherwise.
    Live {
        /// True while the row's [`Row::age`] at the board's last look
        /// ([`Board::take_delta`] or [`Board::snapshot`]) exceeded the limit
        /// given to [`Board::new`]; false when the row has entered `Live` since
        /// that look.
        ///
        /// [`Board::take_delta`]: crate::Board::take_delta
        /// [`Board::snapshot`]: crate::Board::snapshot
        /// [`Board::new`]: crate::Board::new
        stale: bool,
    },
    /// The stream reported a gap for the instrument.
    Gapped,
    /// The instrument's provider connection is down.
    Disconnected {
        /// Why the connection is down.
        cause: DisconnectCause,
    },
    /// The provider or daemon refused the subscription of `kind`.
    Refused {
        /// The refusal text, exactly as received.
        message: String,
        /// The kind of the refused subscription; only data of this kind
        /// clears the refusal.
        kind: DataKind,
    },
}

/// A provider-level message that belongs to no one row.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct BrokerageNotice {
    /// The provider that sent the message.
    pub provider: String,
    /// The message text, exactly as received.
    pub message: String,
    /// The source timestamp of the control event that carried it.
    pub at: Timestamp,
}

/// One instrument's latest values.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Row {
    /// The instrument this row belongs to.
    pub instrument: Instrument,
    /// The latest trade.
    pub last: Option<Stamped<TradeValue>>,
    /// The latest quote.
    pub quote: Option<Stamped<QuoteValue>>,
    /// The current day's values.
    pub day: Option<Stamped<DayValue>>,
    /// The previous session's close.
    pub prior_close: PriorClose,
    /// The row's state, including whether a `Live` row is stale.
    pub state: RowState,
    /// The last [`MarketDataState`] told for each [`DataKind`], at its
    /// [`data_state_slot`].
    data_states: [MarketDataState; 3],
}

/// Where `kind`'s state sits in a row's data states.
fn data_state_slot(kind: DataKind) -> usize {
    match kind {
        DataKind::Trade => 0,
        DataKind::Quote => 1,
        DataKind::DayBar => 2,
    }
}

impl Row {
    pub(crate) fn new(instrument: Instrument) -> Self {
        Self {
            instrument,
            last: None,
            quote: None,
            day: None,
            prior_close: PriorClose::Unknown,
            state: RowState::AwaitingData,
            data_states: Default::default(),
        }
    }

    /// Whether the data of `kind` is current: the last
    /// [`ControlKind::MarketDataState`] the stream told for this row's
    /// instrument and that kind, held exactly as told. Only a later state for
    /// the pair, or [`Board::remove`], ends it.
    ///
    /// - **None yet.** A kind told no state since the row was added reads
    ///   [`MarketDataState::Unknown`], which is not to be read as real-time.
    ///   The stream tells a pair's state when it is first known on a
    ///   connection and when it changes, and the board ignores a state for an
    ///   instrument without a row, so a row added after its pair was told
    ///   reads `Unknown` until the pair is next told a state, changed or
    ///   not (hence [`Board::add`]'s order).
    /// - **Apart from the row state.** A data state changes no [`RowState`],
    ///   and a `Live` row can hold delayed or frozen data.
    /// - **When it is out of date.** A [`RowState::Disconnected`] row keeps
    ///   the last state until the stream tells `Unknown`, and a state lost
    ///   with an unread stream is not told again. The board holds no
    ///   subscription state, so a host that ends a pair's subscription while
    ///   keeping its row is the one that knows that kind's state is no longer
    ///   current; the row still reads it, whatever its [`Row::state`].
    ///
    /// # Arguments
    ///
    /// * `kind` - the [`DataKind`] whose state to read.
    ///
    /// [`ControlKind::MarketDataState`]: datamancer_core::ControlKind::MarketDataState
    /// [`Board::remove`]: crate::Board::remove
    /// [`Board::add`]: crate::Board::add
    #[must_use]
    pub fn data_state(&self, kind: DataKind) -> MarketDataState {
        self.data_states[data_state_slot(kind)]
    }

    /// Holds `state` for `kind`; returns whether it differs from the state
    /// held before.
    pub(crate) fn set_data_state(&mut self, kind: DataKind, state: MarketDataState) -> bool {
        std::mem::replace(&mut self.data_states[data_state_slot(kind)], state) != state
    }

    pub(crate) fn on_data(&mut self, kind: DataKind) {
        match &self.state {
            RowState::Live { .. } | RowState::Disconnected { .. } => {}
            RowState::Refused { kind: refused, .. } if *refused != kind => {}
            _ => self.state = RowState::Live { stale: false },
        }
    }
}
