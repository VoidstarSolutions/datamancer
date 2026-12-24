//! A row's state, folded from the state and the gaps of each subscription of
//! the row's instrument.

use std::cmp::Reverse;
use std::time::Duration;

use datamancer_core::{DownCause, SubscriptionState, Timestamp};

use crate::row::{DataKind, Row};

/// Where a row is, folded from what the stream told each of its kinds.
///
/// Each [`DataKind`] the row shows is one subscription, with its own
/// [`SubscriptionState`] and its own gaps. A kind told no state since the row
/// was added takes no part. Each told kind reads as follows:
///
/// | The kind's last told state | The kind reads |
/// | --- | --- |
/// | `Down { cause }` | `Down` |
/// | `Ended` | `Ended` |
/// | `Pending` | `AwaitingData`, whatever data arrived before |
/// | `Up`, a [`Gap`] told since its last data | `Gapped` |
/// | `Up`, data arrived since it came up | `Live` |
/// | `Up`, no data since it came up | `AwaitingData` |
///
/// The row takes the highest ranked of its told kinds, ranked `Down`, `Live`,
/// `Gapped`, `AwaitingData`, `Ended`; of two `Down` kinds it names the first
/// in the order trade, quote, day bar. A row with no told kind is
/// `AwaitingData`, and one whose told kinds have all ended is `Ended`. So one
/// kind that is up with data and not gapped keeps the row `Live` beside kinds
/// that are gapped, pending, silent or ended, and the row is `Gapped` only
/// when a kind is gapped and none is `Live` or `Down`.
///
/// A [`Gap`] marks its kind until that kind's own next data, or its `Ended`
/// (an `Ended` told again after a gap clears it too); any other state told
/// again, equal to the one held, does not clear it, and neither does another
/// kind's data. Which kinds are gapped is read from
/// [`Row::gapped`], whatever the row's state.
///
/// Data never changes a kind's state: data arriving under `Down` updates the
/// row's values and leaves it `Down`. A kind's data and gaps belong to the
/// lifetime they arrived in: moving into or out of `Up` forgets that data
/// arrived (a change of the data state inside `Up` keeps it), and `Ended`
/// forgets both. Values are kept in every state.
///
/// The set is closed: a new state is a breaking change, so that a page fails to
/// compile rather than miss it.
///
/// [`Gap`]: datamancer_core::ControlKind::Gap
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowState {
    /// No told kind reads live, gapped or down.
    AwaitingData,
    /// A told kind is up with data and not gapped, and no kind is down.
    Live {
        /// True while the row's [`Row::age`] at the board's last look
        /// ([`Board::take_delta`] or [`Board::snapshot`]) exceeded the limit
        /// given to [`Board::new`]; false when the row has entered `Live`
        /// since that look. Always false for a row live only by its day bar,
        /// which has no age.
        ///
        /// [`Board::take_delta`]: crate::Board::take_delta
        /// [`Board::snapshot`]: crate::Board::snapshot
        /// [`Board::new`]: crate::Board::new
        stale: bool,
    },
    /// An up kind was told a gap and has shown no data since, and no kind is
    /// down or up with data and not gapped.
    Gapped,
    /// A told kind is down.
    Down {
        /// Why it is down.
        cause: DownCause,
        /// The kind that is down.
        kind: DataKind,
    },
    /// Every told kind has ended.
    Ended,
}

impl RowState {
    /// Where the state sits in the fold's order; the row takes the highest.
    fn rank(self) -> u8 {
        match self {
            Self::Ended => 0,
            Self::AwaitingData => 1,
            Self::Gapped => 2,
            Self::Live { .. } => 3,
            Self::Down { .. } => 4,
        }
    }
}

/// What has arrived for a kind since its current lifetime began.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Arrived {
    /// Neither data nor a gap.
    #[default]
    Nothing,
    /// Data, arrived since the slot moved into its current state's variant.
    Data,
    /// A gap, with no data since.
    Gap,
}

/// What a kind was last told.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Told {
    /// A state the stream told.
    Stream(SubscriptionState),
    /// The host's refusal, with its text.
    Refused(String),
}

impl Told {
    /// The subscription state this leaves the kind in.
    fn state(&self) -> SubscriptionState {
        match self {
            Self::Stream(state) => *state,
            Self::Refused(_) => SubscriptionState::Down {
                cause: DownCause::Refused,
            },
        }
    }
}

/// What a kind of a row was told and shown, in its current lifetime.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct KindSlot {
    /// The last state told; `None` when none was told on this board.
    told: Option<Told>,
    /// The latest of data or a gap.
    arrived: Arrived,
}

impl KindSlot {
    /// Records a data event of the kind. Returns whether the slot changed.
    pub(crate) fn on_data(&mut self) -> bool {
        std::mem::replace(&mut self.arrived, Arrived::Data) != Arrived::Data
    }

    /// Records a gap of the kind. Returns whether the slot changed.
    pub(crate) fn on_gap(&mut self) -> bool {
        std::mem::replace(&mut self.arrived, Arrived::Gap) != Arrived::Gap
    }

    /// Records a `Stream` state for the kind. Returns whether the slot
    /// changed.
    pub(crate) fn on_stream(&mut self, state: SubscriptionState) -> bool {
        self.tell(Told::Stream(state))
    }

    /// Records the host's refusal of the kind. Returns whether the slot
    /// changed.
    pub(crate) fn refuse(&mut self, message: String) -> bool {
        self.tell(Told::Refused(message))
    }

    /// Holds `told`, forgetting what its lifetime ends. Returns whether the slot changed.
    fn tell(&mut self, told: Told) -> bool {
        let state = told.state();
        let forgets = match (self.state(), state) {
            (_, SubscriptionState::Ended) => self.arrived != Arrived::Nothing,
            (Some(SubscriptionState::Up { .. }), SubscriptionState::Up { .. }) => false,
            (held, _) => held != Some(state) && self.arrived == Arrived::Data,
        };
        if forgets {
            self.arrived = Arrived::Nothing;
        }
        let replaced = self.told.as_ref() != Some(&told);
        self.told = Some(told);
        replaced || forgets
    }

    /// The subscription state held, a refusal's included.
    fn state(&self) -> Option<SubscriptionState> {
        self.told.as_ref().map(Told::state)
    }

    /// How the kind reads, or `None` when it was never told a state.
    fn view(&self, kind: DataKind) -> Option<RowState> {
        Some(match self.state()? {
            SubscriptionState::Down { cause } => RowState::Down { cause, kind },
            SubscriptionState::Ended => RowState::Ended,
            SubscriptionState::Pending => RowState::AwaitingData,
            SubscriptionState::Up { .. } => match self.arrived {
                Arrived::Nothing => RowState::AwaitingData,
                Arrived::Data => RowState::Live { stale: false },
                Arrived::Gap => RowState::Gapped,
            },
        })
    }
}

/// A row's slot for each [`DataKind`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct KindSlots {
    trade: KindSlot,
    quote: KindSlot,
    day_bar: KindSlot,
}

impl KindSlots {
    fn get(&self, kind: DataKind) -> &KindSlot {
        match kind {
            DataKind::Trade => &self.trade,
            DataKind::Quote => &self.quote,
            DataKind::DayBar => &self.day_bar,
        }
    }

    fn get_mut(&mut self, kind: DataKind) -> &mut KindSlot {
        match kind {
            DataKind::Trade => &mut self.trade,
            DataKind::Quote => &mut self.quote,
            DataKind::DayBar => &mut self.day_bar,
        }
    }

    /// Every slot with its kind, in trade, quote, day bar order.
    fn each(&self) -> [(DataKind, &KindSlot); 3] {
        let Self {
            trade,
            quote,
            day_bar,
        } = self;
        [
            (DataKind::Trade, trade),
            (DataKind::Quote, quote),
            (DataKind::DayBar, day_bar),
        ]
    }
}

impl Row {
    /// The last [`SubscriptionState`] the stream told for this row's
    /// subscription of `kind`, or set by [`Board::refuse`]; `None` when none
    /// was told since the row was added.
    ///
    /// [`Board::refuse`]: crate::Board::refuse
    ///
    /// # Arguments
    ///
    /// * `kind` - the subscription's [`DataKind`].
    #[must_use]
    pub fn subscription(&self, kind: DataKind) -> Option<SubscriptionState> {
        self.kinds.get(kind).state()
    }

    /// How `kind` reads on its own, by the table on [`RowState`], its gap
    /// applied; `None` when the kind was never told a state. A `Down` names
    /// `kind` itself, and a `Live` is never stale: staleness belongs to the
    /// row.
    ///
    /// [`Row::state`] is the highest ranked of these, by the order on
    /// [`RowState`].
    ///
    /// # Arguments
    ///
    /// * `kind` - the [`DataKind`] to read.
    #[must_use]
    pub fn kind_state(&self, kind: DataKind) -> Option<RowState> {
        self.kinds.get(kind).view(kind)
    }

    /// Whether a gap was told for `kind` in its current lifetime with no
    /// data of the kind since. The flag can be set while the kind does not
    /// read `Gapped`: while it is pending, down or ended, or was never told a
    /// state.
    ///
    /// # Arguments
    ///
    /// * `kind` - the [`DataKind`] to ask about.
    #[must_use]
    pub fn gapped(&self, kind: DataKind) -> bool {
        self.kinds.get(kind).arrived == Arrived::Gap
    }

    /// The message [`Board::refuse`] gave for `kind`, until the stream next
    /// tells the kind a state.
    ///
    /// [`Board::refuse`]: crate::Board::refuse
    ///
    /// # Arguments
    ///
    /// * `kind` - the [`DataKind`] that was refused.
    #[must_use]
    pub fn refusal(&self, kind: DataKind) -> Option<&str> {
        match &self.kinds.get(kind).told {
            Some(Told::Refused(message)) => Some(message),
            Some(Told::Stream(_)) | None => None,
        }
    }

    /// The time from the newest `source_ts` among the row's last trade and
    /// quote, counting only a value whose kind reads `Live` (up, with data
    /// and not gapped; see [`RowState`]), to `now`. Zero when `now` is earlier
    /// than that newest value, and at most [`i64::MAX`] nanoseconds.
    ///
    /// `None` when neither the trades nor the quotes read `Live`. The day bar
    /// never counts: its `source_ts` is the start of its period, which every
    /// update within the period carries. So a row live only by its day bar
    /// has no age and is never stale.
    ///
    /// # Arguments
    ///
    /// * `now` - the host's current time, on the same clock as the events'
    ///   `source_ts`.
    #[must_use]
    pub fn age(&self, now: Timestamp) -> Option<Duration> {
        let newest = self.aging_stamps().max()?;
        let nanos = u64::try_from(now.0.saturating_sub(newest.0)).unwrap_or(0);
        Some(Duration::from_nanos(nanos))
    }

    /// Applies `change` to `kind`'s slot and refolds the row if the slot
    /// changed. Returns whether it changed.
    pub(crate) fn change_slot(
        &mut self,
        kind: DataKind,
        change: impl FnOnce(&mut KindSlot) -> bool,
    ) -> bool {
        let changed = change(self.kinds.get_mut(kind));
        if changed {
            self.refold();
        }
        changed
    }

    /// The source times that age the row: the trade and the quote, each only
    /// while its kind reads live.
    fn aging_stamps(&self) -> impl Iterator<Item = Timestamp> + '_ {
        let live = |kind| matches!(self.kind_state(kind), Some(RowState::Live { .. }));
        [
            self.last
                .as_ref()
                .filter(|_| live(DataKind::Trade))
                .map(|s| s.source_ts),
            self.quote
                .as_ref()
                .filter(|_| live(DataKind::Quote))
                .map(|s| s.source_ts),
        ]
        .into_iter()
        .flatten()
    }

    /// Recomputes [`Row::state`] from the slots. A row that was `Live` and
    /// stays `Live` keeps its `stale` flag; one entering `Live` reads fresh.
    /// Returns whether the state changed.
    pub(crate) fn refold(&mut self) -> bool {
        let mut state = self
            .kinds
            .each()
            .into_iter()
            .enumerate()
            .filter_map(|(at, (kind, held))| Some((at, held.view(kind)?)))
            .max_by_key(|&(at, view)| (view.rank(), Reverse(at)))
            .map_or(RowState::AwaitingData, |(_, view)| view);
        if let (RowState::Live { stale }, RowState::Live { stale: held }) =
            (&mut state, &self.state)
        {
            // A row with nothing left to age it cannot stay stale.
            *stale = *held && self.aging_stamps().next().is_some();
        }
        if state == self.state {
            return false;
        }
        self.state = state;
        true
    }
}
