//! The board: rows keyed by instrument.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use datamancer_core::{
    BarInterval, ControlKind, Instrument, InstrumentEntry, InstrumentMetadata, MarketEvent,
    ProviderHealth, SubscriptionRef, Timestamp,
};

use crate::compute::HistoryClose;
use crate::delta::{BoardDelta, Dirty};
use crate::row::{DataKind, DayValue, PriorClose, QuoteValue, Row, Stamped, TradeValue};
use crate::state::{KindSlot, RowState};
use crate::view::SymbolChange;

/// Rows of latest values, one per added instrument, in insertion order, the
/// age limit past which a `Live` row is stale, and beside the rows each
/// provider's health.
#[derive(Debug)]
pub struct Board {
    rows: Vec<Row>,
    index: HashMap<Instrument, usize>,
    stale_after: Duration,
    providers: Vec<ProviderHealth>,
    dirty: Dirty,
}

impl Board {
    /// An empty board whose `Live` rows are stale once their age exceeds
    /// `stale_after`.
    ///
    /// A limit longer than the cap on [`Row::age`] means no row ever goes
    /// stale. With a zero duration a `Live` row is stale as soon as its age is
    /// above zero. Staleness is decided at each look, [`Board::take_delta`] or
    /// [`Board::snapshot`], and recorded in [`RowState::Live`].
    ///
    /// The age counts trades and quotes only, of the kinds that read `Live`
    /// (see [`Row::age`]): a row live only by its day bar is never stale,
    /// however long its day bar stops updating.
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
            providers: Vec::new(),
            dirty: Dirty::default(),
        }
    }

    /// Adds a row for `entry`'s instrument, holding the entry's asset class.
    ///
    /// Returns whether the board changed: `false` if the row already exists.
    ///
    /// Where the asset class alone rules out a prior close, the new row
    /// already holds [`PriorClose::Unavailable`] with the reason, by the
    /// policy [`Board::set_prior_close`] documents, and needs no call to it:
    /// [`ChangeUnavailable::NoAssetClass`] with no asset class,
    /// [`ChangeUnavailable::NoSessionClose`] for [`AssetClass::Crypto`]. Any
    /// other row holds [`PriorClose::Unknown`].
    ///
    /// Add the row before subscribing its instrument. The board takes each
    /// kind's state only from the stream, ignores a state told for an
    /// instrument without a row, and the stream tells a state again only
    /// when it changes; so a row added after its subscriptions opened reads
    /// [`RowState::AwaitingData`] until a state changes, and a row removed
    /// and added again needs its instrument subscribed again.
    ///
    /// Take the stream before or while subscribing: a session's buffer can
    /// overflow before the first read, and the loss arrives as gaps.
    ///
    /// # Arguments
    ///
    /// * `entry` - the instrument's catalog entry, or
    ///   [`InstrumentEntry::bare`] when the host has none.
    ///
    /// [`AssetClass::Crypto`]: datamancer_core::AssetClass::Crypto
    /// [`ChangeUnavailable::NoAssetClass`]: crate::ChangeUnavailable::NoAssetClass
    /// [`ChangeUnavailable::NoSessionClose`]: crate::ChangeUnavailable::NoSessionClose
    pub fn add(&mut self, entry: &InstrumentEntry) -> bool {
        let instrument = &entry.instrument;
        if self.index.contains_key(instrument) {
            return false;
        }
        self.index.insert(instrument.clone(), self.rows.len());
        self.dirty.added(instrument);
        self.rows.push(Row::new(entry));
        true
    }

    /// Makes the rows those of the `next` instruments, such as a
    /// [`View::instruments`](crate::View::instruments), and returns the
    /// [`SymbolChange`] to apply to the stream. This is the call for a view
    /// switch.
    ///
    /// A row whose instrument is in `next` is kept as it is: its place, its
    /// state, its values and the asset class of the entry it was added with.
    /// Every other row is removed, as by [`Board::remove`], and a row is
    /// added, as by [`Board::add`], for each instrument not yet on the board,
    /// after the rows that stay and in `next` order. An instrument listed
    /// twice counts once. An added row's prior close starts as
    /// [`Board::add`] gives it, unavailable already where its asset class
    /// rules one out.
    ///
    /// `lookup` is called once for each row added, in that order, and never
    /// for a row that is kept.
    ///
    /// Subscribe [`SymbolChange::subscribe`], unsubscribe
    /// [`SymbolChange::unsubscribe`], and leave the subscriptions of the rows
    /// that stay alone. The rows are already added on return, so subscribing
    /// afterwards keeps [`Board::add`]'s order. Do not switch views by
    /// removing rows and adding them again: [`Board::remove`] then
    /// [`Board::add`] of the same instrument needs a fresh subscribe, without
    /// which the row reads [`RowState::AwaitingData`] until the stream next
    /// tells a state.
    ///
    /// Costs O(n * m) for `n` rows and `m` removed.
    ///
    /// # Arguments
    ///
    /// * `next` - every instrument to have on the board afterwards.
    /// * `lookup` - the catalog metadata of an instrument, or
    ///   [`InstrumentMetadata::default`] when the host has none.
    #[must_use = "the stream still has to be told of the change"]
    pub fn watch(
        &mut self,
        next: &[Instrument],
        mut lookup: impl FnMut(&Instrument) -> InstrumentMetadata,
    ) -> SymbolChange {
        let wanted: HashSet<&Instrument> = next.iter().collect();
        let unsubscribe: Vec<Instrument> = self
            .rows()
            .map(|row| &row.instrument)
            .filter(|instrument| !wanted.contains(instrument))
            .cloned()
            .collect();
        for instrument in &unsubscribe {
            self.remove(instrument);
        }
        let mut subscribe = Vec::new();
        for instrument in next {
            if !self.index.contains_key(instrument) {
                let metadata = lookup(instrument);
                self.add(&InstrumentEntry::new(instrument.clone(), metadata));
                subscribe.push(instrument.clone());
            }
        }
        SymbolChange {
            subscribe,
            unsubscribe,
        }
    }

    /// Removes the row for `instrument`, keeping the order of the others.
    /// Costs O(n) in the row count. To switch to another set of instruments
    /// use [`Board::watch`], which keeps the rows that stay.
    ///
    /// Returns whether the board changed: `false` if there was no such row.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument whose row to remove.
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
    /// Events are folded in arrival order. A trade, quote or one-day bar for a
    /// row on the board replaces the row's value of that kind ([`Row::last`],
    /// [`Row::quote`] or [`Row::day`]) whatever its `seq`, and marks the row
    /// for the next delta. The board relies on the stream's per-subscription
    /// order and does not re-order or de-duplicate.
    ///
    /// A [`ControlKind::Stream`] or [`ControlKind::Gap`] for one of a row's
    /// kinds feeds the row's [`RowState`], and marks the row only when it
    /// changes what the row holds for that kind: a state equal to the one
    /// held, or a second gap with no data between, marks nothing, except an
    /// `Ended` told again over a gap, which clears the gap. Data of a kind
    /// clears its gap. Controls for bars of other intervals, bars of
    /// other intervals themselves and [`ControlKind::SessionClosing`] change
    /// nothing.
    ///
    /// # Arguments
    ///
    /// * `event` - any [`MarketEvent`], in the order the stream delivered it.
    pub fn apply(&mut self, event: &MarketEvent) {
        match event {
            MarketEvent::Trade(t) => {
                if let Some(row) = self.admit(&t.instrument, DataKind::Trade) {
                    row.last = Some(Stamped {
                        value: TradeValue {
                            price: t.price,
                            size: t.size,
                        },
                        source_ts: t.source_ts,
                    });
                }
            }
            MarketEvent::Quote(q) => {
                if let Some(row) = self.admit(&q.instrument, DataKind::Quote) {
                    row.quote = Some(Stamped {
                        value: QuoteValue {
                            bid: q.bid,
                            bid_size: q.bid_size,
                            ask: q.ask,
                            ask_size: q.ask_size,
                        },
                        source_ts: q.source_ts,
                    });
                }
            }
            MarketEvent::Bar(b) if b.interval == BarInterval::OneDay => {
                if let Some(row) = self.admit(&b.instrument, DataKind::DayBar) {
                    row.day = Some(Stamped {
                        value: DayValue {
                            open: b.open,
                            high: b.high,
                            low: b.low,
                            close: b.close,
                            volume: b.volume,
                        },
                        source_ts: b.source_ts,
                    });
                }
            }
            MarketEvent::Control(c) => self.apply_control(&c.kind),
            _ => {}
        }
    }

    /// The row for `instrument`, its `kind` slot told that data arrived and
    /// the row marked for the next delta.
    fn admit(&mut self, instrument: &Instrument, kind: DataKind) -> Option<&mut Row> {
        let i = *self.index.get(instrument)?;
        self.dirty.touch(instrument);
        let row = &mut self.rows[i];
        row.change_slot(kind, KindSlot::on_data);
        Some(row)
    }

    /// Folds a control into the slot it names.
    fn apply_control(&mut self, control: &ControlKind) {
        match control {
            ControlKind::Stream {
                subscription,
                state,
            } => {
                self.change_slot(subscription, |slot| slot.on_stream(*state));
            }
            ControlKind::Gap { subscription, .. } => {
                self.change_slot(subscription, KindSlot::on_gap);
            }
            ControlKind::SessionClosing => {}
        }
    }

    /// Applies `change` to the slot of `subscription`'s row and kind, marking
    /// the row if the slot changed. Changes nothing when the board has no
    /// such row or does not show the kind.
    fn change_slot(
        &mut self,
        subscription: &SubscriptionRef,
        change: impl FnOnce(&mut KindSlot) -> bool,
    ) {
        if let Ok(kind) = DataKind::try_from(subscription.kind) {
            self.change_row_slot(&subscription.instrument, kind, change);
        }
    }

    /// As [`Board::change_slot`], by instrument and kind. Returns whether the
    /// slot changed: `false` when there is no such row.
    fn change_row_slot(
        &mut self,
        instrument: &Instrument,
        kind: DataKind,
        change: impl FnOnce(&mut KindSlot) -> bool,
    ) -> bool {
        let Some(&i) = self.index.get(instrument) else {
            return false;
        };
        let changed = self.rows[i].change_slot(kind, change);
        if changed {
            self.dirty.touch(instrument);
        }
        changed
    }

    /// Records that the host's subscribe call for `instrument`'s `kind` was
    /// refused before it reached the stream: the kind reads
    /// `Down { cause: Refused }` with `message` as its [`Row::refusal`],
    /// until the stream next tells the kind a state.
    ///
    /// Returns whether the board changed, marking the row for the next delta
    /// if it did: `false` when there is no row for `instrument`, and when the
    /// kind already holds this refusal.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the row's instrument.
    /// * `kind` - the refused subscription's kind.
    /// * `message` - the refusal text, kept exactly as given.
    pub fn refuse(
        &mut self,
        instrument: &Instrument,
        kind: DataKind,
        message: impl Into<String>,
    ) -> bool {
        let message = message.into();
        self.change_row_slot(instrument, kind, |slot| slot.refuse(message))
    }

    /// Sets the prior close of `instrument`'s row, replacing any earlier one,
    /// by the prior-close policy checked against the row's own
    /// [`Row::asset_class`], which is the catalog's
    /// [`InstrumentMetadata::asset_class`] as given to [`Board::add`]: a change
    /// from the prior close may be computed only against a close from the same
    /// feed as the live prices, for an asset class that has a session close.
    ///
    /// The checks run in this order and the first that applies decides: no
    /// asset class gives [`ChangeUnavailable::NoAssetClass`] and
    /// [`AssetClass::Crypto`] gives [`ChangeUnavailable::NoSessionClose`]
    /// (both whatever `history` holds, since no history could help); no
    /// `history` gives [`ChangeUnavailable::NoHistory`]; a `history` whose
    /// feed differs from `live_feed` gives
    /// [`ChangeUnavailable::FeedMismatch`]. Otherwise the row holds
    /// [`PriorClose::Known`] with the history's close, bar time and
    /// adjustment.
    ///
    /// [`Board::add`] has already applied the asset-class checks to a new row,
    /// so this call changes nothing on a row they rule out, and is needed only
    /// for a row of a class with a session close. It is the only way such a
    /// row's prior close leaves [`PriorClose::Unknown`].
    ///
    /// Returns whether the board changed, marking the row for the next delta
    /// if it did: `false` if there is no such row, and when the prior close it
    /// now holds equals the one it held. It never changes the row's
    /// [`RowState`].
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
    /// use datamancer_core::{
    ///     Adjustment, AssetClass, Instrument, InstrumentEntry, InstrumentMetadata, Price,
    ///     ProviderId, Timestamp,
    /// };
    ///
    /// let close =
    ///     |feed: &str| HistoryClose::new(Price::from_units(200), Timestamp(0), Adjustment::Raw, feed);
    /// let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
    /// let mut board = Board::new(Duration::from_secs(5));
    /// board.add(&InstrumentEntry::new(
    ///     aapl.clone(),
    ///     InstrumentMetadata::default().with_asset_class(AssetClass::Equity),
    /// ));
    ///
    /// assert!(board.set_prior_close(&aapl, "iex", Some(close("iex"))));
    /// let prior = board.row(&aapl).unwrap().prior_close();
    /// assert!(matches!(prior, PriorClose::Known { .. }));
    ///
    /// assert!(board.set_prior_close(&aapl, "iex", Some(close("sip"))));
    /// assert_eq!(
    ///     board.row(&aapl).unwrap().prior_close(),
    ///     &PriorClose::Unavailable(ChangeUnavailable::FeedMismatch)
    /// );
    /// ```
    ///
    /// [`InstrumentMetadata::asset_class`]: datamancer_core::InstrumentMetadata::asset_class
    /// [`AssetClass::Crypto`]: datamancer_core::AssetClass::Crypto
    /// [`ChangeUnavailable::NoAssetClass`]: crate::ChangeUnavailable::NoAssetClass
    /// [`ChangeUnavailable::NoSessionClose`]: crate::ChangeUnavailable::NoSessionClose
    /// [`ChangeUnavailable::NoHistory`]: crate::ChangeUnavailable::NoHistory
    /// [`ChangeUnavailable::FeedMismatch`]: crate::ChangeUnavailable::FeedMismatch
    pub fn set_prior_close(
        &mut self,
        instrument: &Instrument,
        live_feed: &str,
        history: Option<HistoryClose>,
    ) -> bool {
        let Some(&i) = self.index.get(instrument) else {
            return false;
        };
        let row = &mut self.rows[i];
        let prior = PriorClose::resolve(row.asset_class, live_feed, history);
        let changed = row.prior_close != prior;
        if changed {
            row.prior_close = prior;
            self.dirty.touch(instrument);
        }
        changed
    }

    /// Holds `health` as its provider's health, replacing what was held for
    /// that provider.
    ///
    /// Returns whether the board changed, marking the provider for the next
    /// delta if it did: `true` when this differs from what was held, the first
    /// health of a provider included.
    ///
    /// A provider's errors come from its health, not from the stream: its
    /// `detail` and its `notices`, at most [`ProviderNotice::KEPT`], repeats
    /// folded before the board sees them. The board holds what it is given
    /// and touches no row, a subscription's state being its stream's. A
    /// provider needs no row on the board, and its health stays held when its
    /// rows are removed.
    ///
    /// # Arguments
    ///
    /// * `health` - one provider's current health, the whole of it.
    ///
    /// [`ProviderNotice::KEPT`]: datamancer_core::ProviderNotice::KEPT
    pub fn provider(&mut self, health: &ProviderHealth) -> bool {
        match self
            .providers
            .iter_mut()
            .find(|held| held.provider == health.provider)
        {
            Some(held) if held == health => return false,
            Some(held) => *held = health.clone(),
            None => self.providers.push(health.clone()),
        }
        self.dirty.provider(&health.provider);
        true
    }

    /// The health held for each provider given to [`Board::provider`], in the
    /// order first given.
    pub fn providers(&self) -> impl Iterator<Item = &ProviderHealth> {
        self.providers.iter()
    }

    /// Every row, in insertion order, cloned, with the staleness of each
    /// [`RowState::Live`] row decided at `now`.
    ///
    /// Like [`Board::take_delta`], it first looks at every row at `now`,
    /// marking for the next delta each row whose staleness changes; unlike
    /// it, it clears nothing, so those rows and every row already marked
    /// still come in the next delta.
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

    /// The rows touched, the instruments removed and the providers whose
    /// health changed since the last call, then the board is clean.
    ///
    /// It first looks at every row at `now`: the `stale` flag of each
    /// [`RowState::Live`] row is set from its [`Row::age`] against the limit
    /// given to [`Board::new`], and a row whose flag changes is touched.
    /// Staleness moves with time rather than with events, so this look is
    /// what shows a row going stale with no event for it.
    ///
    /// A row is touched by an applied data event, by a control or a
    /// [`Board::refuse`] that changes what the row holds for a kind, by a
    /// [`Board::set_prior_close`] that changes its prior close, by
    /// [`Board::add`], and by a look (this one or [`Board::snapshot`]) that
    /// changes its staleness. Rows come in the order first touched, each
    /// once, with their current values. See [`BoardDelta`] for `removed` and
    /// what a removed-then-re-added row does.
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
    ///     Control, ControlKind, EventKind, Instrument, InstrumentEntry, MarketDataState,
    ///     MarketEvent, Price, ProviderId, Quantity, Seq, SubscriptionRef, SubscriptionState,
    ///     Timestamp, Trade,
    /// };
    ///
    /// let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
    /// let mut board = Board::new(Duration::from_nanos(10));
    /// board.add(&InstrumentEntry::bare(aapl.clone()));
    /// board.apply(&MarketEvent::Control(Control {
    ///     at: Timestamp(10),
    ///     kind: ControlKind::Stream {
    ///         subscription: SubscriptionRef {
    ///             instrument: aapl.clone(),
    ///             kind: EventKind::Trade,
    ///         },
    ///         state: SubscriptionState::Up {
    ///             data: MarketDataState::Realtime,
    ///         },
    ///     },
    /// }));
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
        let taken = self.dirty.take();
        let changed = taken
            .touched
            .iter()
            .filter_map(|i| self.row(i).cloned())
            .collect();
        let providers = taken
            .providers
            .iter()
            .filter_map(|p| self.providers.iter().find(|held| held.provider == *p))
            .cloned()
            .collect();
        BoardDelta {
            changed,
            removed: taken.removed,
            providers,
        }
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

    /// The row for `instrument`, if present.
    ///
    /// A [`RowState::Live`] row's `stale` flag is as of the board's last look,
    /// [`Board::take_delta`] or [`Board::snapshot`].
    ///
    /// # Arguments
    ///
    /// * `instrument` - the row's instrument.
    #[must_use]
    pub fn row(&self, instrument: &Instrument) -> Option<&Row> {
        self.index.get(instrument).map(|&i| &self.rows[i])
    }

    /// All rows in insertion order.
    pub fn rows(&self) -> impl Iterator<Item = &Row> {
        self.rows.iter()
    }
}
