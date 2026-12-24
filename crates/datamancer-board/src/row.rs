//! Row types.

use datamancer_core::{
    Adjustment, AssetClass, BarInterval, EventKind, Instrument, InstrumentEntry, Price, Quantity,
    Timestamp,
};

use crate::compute::ChangeUnavailable;
use crate::state::{KindSlots, RowState};

/// The kinds of data a row shows: its last trade ([`Row::last`]), quote
/// ([`Row::quote`]) and one-day bar ([`Row::day`]).
///
/// Converts from [`EventKind`] with [`TryFrom`] (any bar interval but one day
/// is an [`UnshownKind`]) and into it with [`From`].
///
/// The set is closed: a new kind is a breaking change, so that a page fails to
/// compile rather than miss it.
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

impl DataKind {
    /// Every kind the board shows, in the order trade, quote, day bar, for a
    /// host subscribing them all.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_board::DataKind;
    /// use datamancer_core::{BarInterval, EventKind};
    ///
    /// assert_eq!(
    ///     DataKind::ALL.map(EventKind::from),
    ///     [
    ///         EventKind::Trade,
    ///         EventKind::Quote,
    ///         EventKind::Bar(BarInterval::OneDay),
    ///     ]
    /// );
    /// ```
    pub const ALL: [Self; 3] = [Self::Trade, Self::Quote, Self::DayBar];
}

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

/// A value together with the source timestamp of the event that produced it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct Stamped<T> {
    /// The value.
    pub value: T,
    /// The provider-reported time of the producing event.
    pub source_ts: Timestamp,
}

/// The latest trade's price and size.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct TradeValue {
    /// Trade price.
    pub price: Price,
    /// Trade size.
    pub size: Quantity,
}

/// The latest quote's two sides.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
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
/// A new row's prior close is [`PriorClose::Unavailable`] where its asset
/// class alone rules one out (see [`Board::add`]), and otherwise
/// [`PriorClose::Unknown`] until [`Board::set_prior_close`]. That method
/// checks the prior-close policy against the row's own asset class, so a known
/// prior close has always passed it. Outside this crate [`PriorClose::Known`]
/// can be read and matched with `..` but not constructed:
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
/// [`Board::add`]: crate::Board::add
/// [`Board::set_prior_close`]: crate::Board::set_prior_close
///
/// The set is closed: a new variant is a breaking change, so that a page fails
/// to compile rather than miss it.
#[derive(Debug, Clone, PartialEq, Eq)]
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

/// One instrument's latest values.
///
/// A row is read through its methods and only the board changes it, so what
/// it holds stays consistent in every copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row {
    pub(crate) instrument: Instrument,
    pub(crate) asset_class: Option<AssetClass>,
    pub(crate) last: Option<Stamped<TradeValue>>,
    pub(crate) quote: Option<Stamped<QuoteValue>>,
    pub(crate) day: Option<Stamped<DayValue>>,
    pub(crate) prior_close: PriorClose,
    pub(crate) state: RowState,
    /// What the stream told each kind.
    pub(crate) kinds: KindSlots,
}

impl Row {
    pub(crate) fn new(entry: &InstrumentEntry) -> Self {
        Self {
            instrument: entry.instrument.clone(),
            asset_class: entry.metadata.asset_class,
            last: None,
            quote: None,
            day: None,
            prior_close: PriorClose::of_new_row(entry.metadata.asset_class),
            state: RowState::AwaitingData,
            kinds: KindSlots::default(),
        }
    }

    /// The instrument this row belongs to.
    #[must_use]
    pub fn instrument(&self) -> &Instrument {
        &self.instrument
    }

    /// The instrument's asset class as the catalog entry given to
    /// [`Board::add`] held it; `None` when the entry named none.
    ///
    /// [`Board::add`]: crate::Board::add
    #[must_use]
    pub fn asset_class(&self) -> Option<AssetClass> {
        self.asset_class
    }

    /// The latest trade.
    #[must_use]
    pub fn last(&self) -> Option<&Stamped<TradeValue>> {
        self.last.as_ref()
    }

    /// The latest quote.
    #[must_use]
    pub fn quote(&self) -> Option<&Stamped<QuoteValue>> {
        self.quote.as_ref()
    }

    /// The current day's values.
    #[must_use]
    pub fn day(&self) -> Option<&Stamped<DayValue>> {
        self.day.as_ref()
    }

    /// The previous session's close.
    #[must_use]
    pub fn prior_close(&self) -> &PriorClose {
        &self.prior_close
    }

    /// The row's state, folded from what the stream told each kind,
    /// including whether a `Live` row is stale.
    #[must_use]
    pub fn state(&self) -> RowState {
        self.state
    }
}
