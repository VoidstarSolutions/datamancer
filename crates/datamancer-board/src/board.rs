//! The board: rows keyed by instrument.

use std::collections::HashMap;
use std::time::Duration;

use datamancer_core::{BarInterval, ControlKind, Instrument, MarketEvent, Seq, Timestamp};

use crate::compute::HistoryClose;

use crate::delta::{BoardDelta, Dirty};
use crate::row::{
    BrokerageNotice, DataKind, DayValue, PriorClose, QuoteValue, Row, RowState, Stamped, TradeValue,
};

/// Rows of latest values, one per added instrument, in insertion order, and
/// the age limit past which a `Live` row is stale.
#[derive(Debug)]
pub struct Board {
    rows: Vec<Row>,
    index: HashMap<Instrument, usize>,
    stale_after: Duration,
    notices: Vec<BrokerageNotice>,
    dirty: Dirty,
}

/// The most notices [`Board::notices`] holds; when one more arrives, the
/// oldest is dropped.
pub const MAX_NOTICES: usize = 50;

impl Board {
    /// An empty board whose `Live` rows are stale once their age exceeds
    /// `stale_after`.
    ///
    /// A row's age never exceeds `i64::MAX` nanoseconds, so with a longer
    /// limit no row ever goes stale. With a zero duration a `Live` row is
    /// stale as soon as its age is above zero.
    /// Staleness is decided at each look, [`Board::take_delta`] or
    /// [`Board::snapshot`], and recorded in [`RowState::Live`].
    ///
    /// # Arguments
    ///
    /// * `stale_after` - the [`Row::age`] past which a `Live` row is stale.
    #[must_use]
    pub fn new(stale_after: Duration) -> Self {
        Self {
            rows: Vec::new(),
            index: HashMap::new(),
            stale_after,
            notices: Vec::new(),
            dirty: Dirty::default(),
        }
    }

    /// Adds a row for `instrument`. Returns `false`, changing nothing, if the
    /// row already exists.
    ///
    /// Add the row before subscribing its instrument: the board ignores a
    /// data state told for an instrument without a row, and the stream may
    /// not tell it again soon (see [`Row::data_state`]).
    pub fn add(&mut self, instrument: Instrument) -> bool {
        if self.index.contains_key(&instrument) {
            return false;
        }
        self.index.insert(instrument.clone(), self.rows.len());
        self.dirty.added(&instrument);
        self.rows.push(Row::new(instrument));
        true
    }

    /// Removes the row for `instrument`, keeping the order of the others.
    /// Returns `false` if there was no such row. Costs O(n) in the row count.
    pub fn remove(&mut self, instrument: &Instrument) -> bool {
        let Some(at) = self.index.remove(instrument) else {
            return false;
        };
        self.rows.remove(at);
        for (i, row) in self.rows.iter().enumerate().skip(at) {
            self.index.insert(row.instrument.clone(), i);
        }
        self.dirty.removed(instrument);
        true
    }

    /// Folds one event into the board. An event for an instrument without a row
    /// changes nothing.
    ///
    /// Events are folded in arrival order. A data event of a [`DataKind`] for
    /// a row on the board replaces the row's value of that kind
    /// ([`Row::last`], [`Row::quote`] or [`Row::day`]) whatever its `seq`, and
    /// marks the row for the next delta; [`Stamped::seq`] records the event's
    /// `seq`. The board relies on the stream's per-`(instrument, kind)` order
    /// (see [`Seq`]) and does not re-order or de-duplicate. A bar of an
    /// interval that is not a [`DataKind`] changes nothing. A data event whose
    /// `seq` is [`Seq::SYNTHETIC`] is ignored entirely: no value or state
    /// changes and the row is not marked for the next delta.
    ///
    /// An applied data event moves the row's state as [`RowState`] describes,
    /// its kind being the [`DataKind`] it carries.
    ///
    /// Control events set row state and notices, as [`RowState`] describes.
    /// A subscription error refuses its row as [`Board::refuse`] does, with
    /// the subscription's kind as a [`DataKind`]; one whose kind is not a
    /// [`DataKind`] (a bar interval the board does not fold) is ignored, like
    /// one for an instrument not on the board. A `ProviderError`'s `origin` is
    /// not read.
    ///
    /// A [`ControlKind::MarketDataState`] for a row and a [`DataKind`] is held
    /// as that kind's [`Row::data_state`], replacing the one before, and marks
    /// the row only when it differs; one for any other kind is ignored. A
    /// provider's disconnect leaves the data states as they are, and a data
    /// state never changes a [`RowState`]; [`Row::data_state`] says when a
    /// held state is out of date.
    ///
    /// # Arguments
    ///
    /// * `event` - any [`MarketEvent`], in the order the stream delivered it.
    pub fn apply(&mut self, event: &MarketEvent) {
        match event {
            MarketEvent::Trade(t) => {
                if let Some(row) = self.admit(&t.instrument, t.seq) {
                    row.last = Some(Stamped {
                        value: TradeValue {
                            price: t.price,
                            size: t.size,
                        },
                        source_ts: t.source_ts,
                        seq: t.seq,
                    });
                    row.on_data(DataKind::Trade);
                }
            }
            MarketEvent::Quote(q) => {
                if let Some(row) = self.admit(&q.instrument, q.seq) {
                    row.quote = Some(Stamped {
                        value: QuoteValue {
                            bid: q.bid,
                            bid_size: q.bid_size,
                            ask: q.ask,
                            ask_size: q.ask_size,
                        },
                        source_ts: q.source_ts,
                        seq: q.seq,
                    });
                    row.on_data(DataKind::Quote);
                }
            }
            MarketEvent::Bar(b) if b.interval == BarInterval::OneDay => {
                if let Some(row) = self.admit(&b.instrument, b.seq) {
                    row.day = Some(Stamped {
                        value: DayValue {
                            open: b.open,
                            high: b.high,
                            low: b.low,
                            close: b.close,
                            volume: b.volume,
                        },
                        source_ts: b.source_ts,
                        seq: b.seq,
                    });
                    row.on_data(DataKind::DayBar);
                }
            }
            MarketEvent::Control(c) => self.apply_control(&c.kind, c.source_ts),
            _ => {}
        }
    }

    /// The row for `instrument`, marked for the next delta, unless `seq` is
    /// [`Seq::SYNTHETIC`].
    fn admit(&mut self, instrument: &Instrument, seq: Seq) -> Option<&mut Row> {
        if seq == Seq::SYNTHETIC {
            return None;
        }
        let i = *self.index.get(instrument)?;
        self.dirty.touch(instrument);
        Some(&mut self.rows[i])
    }

    fn apply_control(&mut self, kind: &ControlKind, at: Timestamp) {
        match kind {
            ControlKind::Gap { instrument, .. } => {
                if let Some(row) = self.row_mut(instrument)
                    && !matches!(
                        row.state,
                        RowState::Disconnected { .. } | RowState::Refused { .. } | RowState::Gapped
                    )
                {
                    row.state = RowState::Gapped;
                    self.dirty.touch(instrument);
                }
            }
            ControlKind::ProviderDisconnected {
                provider, cause, ..
            } => {
                let new = RowState::Disconnected { cause: *cause };
                self.restate_provider(provider, |state| (*state != new).then(|| new.clone()));
            }
            ControlKind::ProviderConnected { provider } => {
                self.restate_provider(provider, |state| {
                    matches!(state, RowState::Disconnected { .. }).then_some(RowState::AwaitingData)
                });
            }
            ControlKind::ProviderError {
                provider,
                message,
                subscription,
                ..
            } => {
                if let Some(s) = subscription {
                    if let Ok(kind) = DataKind::try_from(s.kind) {
                        self.refuse(&s.instrument, kind, message.clone());
                    }
                } else {
                    if self.notices.len() == MAX_NOTICES {
                        self.notices.remove(0);
                    }
                    self.notices.push(BrokerageNotice {
                        provider: provider.clone(),
                        message: message.clone(),
                        at,
                    });
                    self.dirty.notices_changed = true;
                }
            }
            ControlKind::MarketDataState {
                instrument,
                kind,
                state,
            } => {
                if let Ok(kind) = DataKind::try_from(*kind)
                    && let Some(row) = self.row_mut(instrument)
                    && row.set_data_state(kind, *state)
                {
                    self.dirty.touch(instrument);
                }
            }
            ControlKind::SubscriptionChanged { .. } | ControlKind::SessionClosing => {}
        }
    }

    /// Gives each of `provider`'s rows the state `next` returns for its
    /// current one, marking the rows it changes; `None` leaves a row as it is.
    fn restate_provider(&mut self, provider: &str, next: impl Fn(&RowState) -> Option<RowState>) {
        for row in self
            .rows
            .iter_mut()
            .filter(|r| r.instrument.provider().as_str() == provider)
        {
            if let Some(state) = next(&row.state) {
                row.state = state;
                self.dirty.touch(&row.instrument);
            }
        }
    }

    /// Provider-level messages from the stream, oldest first; see
    /// [`MAX_NOTICES`] for the bound.
    #[must_use]
    pub fn notices(&self) -> &[BrokerageNotice] {
        &self.notices
    }

    /// Removes every notice from `provider`.
    pub fn clear_notices(&mut self, provider: &str) {
        let before = self.notices.len();
        self.notices.retain(|n| n.provider != provider);
        if self.notices.len() != before {
            self.dirty.notices_changed = true;
        }
    }

    /// Marks `instrument`'s row `Refused` with `message` for a subscription of
    /// `kind`, for a subscribe the daemon rejected on the call itself, which
    /// never reaches the stream.
    ///
    /// Returns `false`, changing nothing, when there is no such row or the row
    /// is `Disconnected`; otherwise `true`, the row now holding this refusal.
    /// The row is marked for the next delta only when the refusal changes it:
    /// repeating the refusal it already holds, same message and kind, changes
    /// nothing. How the refusal is later replaced or cleared is described on
    /// [`RowState`].
    ///
    /// # Arguments
    ///
    /// * `instrument` - the row to refuse; an [`Instrument`] not on the board
    ///   changes nothing.
    /// * `kind` - the [`DataKind`] of the refused subscription; only data of
    ///   this kind clears the refusal.
    /// * `message` - the refusal text, kept exactly as given (see
    ///   [`RowState::Refused`]).
    pub fn refuse(&mut self, instrument: &Instrument, kind: DataKind, message: String) -> bool {
        let Some(row) = self.row_mut(instrument) else {
            return false;
        };
        if matches!(row.state, RowState::Disconnected { .. }) {
            return false;
        }
        let new = RowState::Refused { message, kind };
        if row.state != new {
            row.state = new;
            self.dirty.touch(instrument);
        }
        true
    }

    /// Sets the prior close of `instrument`'s row, replacing any earlier one,
    /// by the prior-close policy checked against the row's own
    /// [`AssetClass`]: a change from the prior close may be computed only
    /// against a close from the same feed as the live prices, for an asset
    /// class that has a session close.
    ///
    /// The checks run in this order and the first that applies decides:
    /// [`AssetClass::Crypto`] gives [`ChangeUnavailable::NoSessionClose`]
    /// (whatever `history` holds, since no history could help); no `history`
    /// gives [`ChangeUnavailable::NoHistory`]; a `history` whose feed differs
    /// from `live_feed` gives [`ChangeUnavailable::FeedMismatch`]. Otherwise
    /// the row holds [`PriorClose::Known`] with the history's close, bar time
    /// and adjustment. This is the only way a row's prior close leaves
    /// [`PriorClose::Unknown`].
    ///
    /// Returns `false`, changing nothing, if there is no such row; otherwise
    /// `true`. The row is marked for the next delta only when the prior close
    /// it now holds differs from the one it held. It does not make an
    /// `AwaitingData` row `Live`.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the row to set; an [`Instrument`] not on the board
    ///   changes nothing.
    /// * `live_feed` - the name of the feed the row's live prices come from;
    ///   compared exactly with [`HistoryClose::feed`].
    /// * `history` - the previous session's close as fetched, or `None` when
    ///   the fetch returned none.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use datamancer_board::{Board, ChangeUnavailable, HistoryClose, PriorClose};
    /// use datamancer_core::{Adjustment, AssetClass, Instrument, Price, ProviderId, Timestamp};
    ///
    /// let close = |feed: &str| HistoryClose {
    ///     close: Price::from_units(200),
    ///     bar_ts: Timestamp(0),
    ///     adjustment: Adjustment::Raw,
    ///     feed: feed.to_owned(),
    /// };
    /// let aapl = Instrument::new(ProviderId::from_static("alpaca"), AssetClass::Equity, "AAPL");
    /// let mut board = Board::new(Duration::from_secs(5));
    /// board.add(aapl.clone());
    ///
    /// assert!(board.set_prior_close(&aapl, "iex", Some(close("iex"))));
    /// let prior = &board.row(&aapl).unwrap().prior_close;
    /// assert!(matches!(prior, PriorClose::Known { .. }));
    ///
    /// assert!(board.set_prior_close(&aapl, "iex", Some(close("sip"))));
    /// assert_eq!(
    ///     board.row(&aapl).unwrap().prior_close,
    ///     PriorClose::Unavailable(ChangeUnavailable::FeedMismatch)
    /// );
    /// ```
    ///
    /// [`AssetClass`]: datamancer_core::AssetClass
    /// [`AssetClass::Crypto`]: datamancer_core::AssetClass::Crypto
    /// [`ChangeUnavailable::NoSessionClose`]: crate::ChangeUnavailable::NoSessionClose
    /// [`ChangeUnavailable::NoHistory`]: crate::ChangeUnavailable::NoHistory
    /// [`ChangeUnavailable::FeedMismatch`]: crate::ChangeUnavailable::FeedMismatch
    pub fn set_prior_close(
        &mut self,
        instrument: &Instrument,
        live_feed: &str,
        history: Option<HistoryClose>,
    ) -> bool {
        let Some(row) = self.row_mut(instrument) else {
            return false;
        };
        let prior = PriorClose::resolve(row.instrument.asset_class(), live_feed, history);
        if row.prior_close != prior {
            row.prior_close = prior;
            self.dirty.touch(instrument);
        }
        true
    }

    /// Every row, in insertion order, cloned, with the staleness of each
    /// [`RowState::Live`] row decided at `now`.
    ///
    /// Like [`Board::take_delta`], it first looks at every row at `now`,
    /// marking for the next delta each row whose staleness changes; unlike
    /// it, it clears nothing, so those rows still come in the next delta.
    ///
    /// # Arguments
    ///
    /// * `now` - the host's current time, on the same clock as the events'
    ///   `source_ts` (see [`Row::age`]).
    #[must_use]
    pub fn snapshot(&mut self, now: Timestamp) -> Vec<Row> {
        self.look(now);
        self.rows().cloned().collect()
    }

    /// The rows touched and the instruments removed since the last call, then
    /// the board is clean.
    ///
    /// It first looks at every row at `now`: the `stale` flag of each
    /// [`RowState::Live`] row is set from its [`Row::age`] against the limit
    /// given to [`Board::new`], and a row whose flag changes is touched. Staleness moves
    /// with time rather than with events, so this look is what shows a row
    /// going stale with no event for it.
    ///
    /// A row is touched by anything that changes what it shows: an applied
    /// data event, a state change, a data state change ([`Row::data_state`]),
    /// [`Board::add`], a refusal
    /// ([`Board::refuse`]) or prior close ([`Board::set_prior_close`]) that
    /// changes the row, and a look (this one or [`Board::snapshot`]) that
    /// changes its staleness. A call that changes nothing does not touch it.
    /// Rows come in the order first touched, each once, with their current
    /// values. See [`BoardDelta`] for `removed`, `notices_changed` and what a
    /// removed-then-re-added row does.
    ///
    /// # Arguments
    ///
    /// * `now` - the host's current time, on the same clock as the events'
    ///   `source_ts` (see [`Row::age`]); the crate reads no clock.
    ///
    /// # Examples
    ///
    /// The delta loop of a host: take the delta at the current time, then
    /// convert it for the page.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use datamancer_board::{Board, WireState, wire_delta};
    /// use datamancer_core::{
    ///     AssetClass, Instrument, MarketEvent, Price, ProviderId, Quantity, Seq, Timestamp, Trade,
    /// };
    ///
    /// let aapl = Instrument::new(ProviderId::from_static("alpaca"), AssetClass::Equity, "AAPL");
    /// let mut board = Board::new(Duration::from_nanos(10));
    /// board.add(aapl.clone());
    /// board.apply(&MarketEvent::Trade(Trade {
    ///     price: Price::from_units(100),
    ///     size: Quantity::from_units(1),
    ///     seq: Seq(1),
    ///     source_ts: Timestamp(10),
    ///     rx_ts: Timestamp(10),
    ///     instrument: aapl,
    /// }));
    /// let delta = wire_delta(&board.take_delta(Timestamp(10)));
    /// assert_eq!(delta.changed[0].state, WireState::Live);
    ///
    /// // No event since, and the row is now older than the limit.
    /// let delta = wire_delta(&board.take_delta(Timestamp(100)));
    /// assert_eq!(delta.changed[0].state, WireState::Stale);
    /// ```
    #[must_use = "the board is already clean; a dropped delta is lost"]
    pub fn take_delta(&mut self, now: Timestamp) -> BoardDelta {
        self.look(now);
        let (touched, removed, notices_changed) = self.dirty.take();
        let changed = touched
            .iter()
            .filter_map(|i| self.row(i).cloned())
            .collect();
        BoardDelta {
            changed,
            removed,
            notices_changed,
        }
    }

    /// The row for `instrument`, if present.
    ///
    /// A [`RowState::Live`] row's `stale` flag is as of the board's last look,
    /// [`Board::take_delta`] or [`Board::snapshot`].
    #[must_use]
    pub fn row(&self, instrument: &Instrument) -> Option<&Row> {
        self.index.get(instrument).map(|&i| &self.rows[i])
    }

    /// All rows in insertion order.
    ///
    /// Each [`RowState::Live`] row's `stale` flag is as of the board's last
    /// look, [`Board::take_delta`] or [`Board::snapshot`].
    pub fn rows(&self) -> impl Iterator<Item = &Row> {
        self.rows.iter()
    }

    /// Sets the `stale` flag of each `Live` row as of `now`, touching each
    /// row whose flag changes.
    fn look(&mut self, now: Timestamp) {
        for row in &mut self.rows {
            let aged = row.age(now).is_some_and(|age| age > self.stale_after);
            if let RowState::Live { stale } = &mut row.state
                && *stale != aged
            {
                *stale = aged;
                self.dirty.touch(&row.instrument);
            }
        }
    }

    fn row_mut(&mut self, instrument: &Instrument) -> Option<&mut Row> {
        let i = *self.index.get(instrument)?;
        self.rows.get_mut(i)
    }
}
