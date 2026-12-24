//! The board: rows keyed by instrument.

use std::collections::HashMap;
use std::time::Duration;

use datamancer_core::{BarInterval, Instrument, InstrumentEntry, MarketEvent, Timestamp};

use crate::delta::{BoardDelta, Dirty};
use crate::row::{DayValue, QuoteValue, Row, Stamped, TradeValue};

/// Rows of latest values, one per added instrument, in insertion order.
#[derive(Debug)]
pub struct Board {
    rows: Vec<Row>,
    index: HashMap<Instrument, usize>,
    #[expect(dead_code, reason = "read by the staleness look")]
    stale_after: Duration,
    dirty: Dirty,
}

impl Board {
    /// An empty board.
    ///
    /// # Arguments
    ///
    /// * `stale_after` - the age past which a row's data is stale.
    #[must_use]
    pub fn new(stale_after: Duration) -> Self {
        Self {
            rows: Vec::new(),
            index: HashMap::new(),
            stale_after,
            dirty: Dirty::default(),
        }
    }

    /// Adds a row for `entry`'s instrument, holding the entry's asset class.
    ///
    /// Returns whether the board changed: `false` if the row already exists.
    ///
    /// # Arguments
    ///
    /// * `entry` - the instrument's catalog entry, or
    ///   [`InstrumentEntry::bare`] when the host has none.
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

    /// Removes the row for `instrument`, keeping the order of the others.
    /// Costs O(n) in the row count.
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
    /// order and does not re-order or de-duplicate. Bars of other intervals
    /// and control events change nothing.
    ///
    /// # Arguments
    ///
    /// * `event` - any [`MarketEvent`], in the order the stream delivered it.
    pub fn apply(&mut self, event: &MarketEvent) {
        match event {
            MarketEvent::Trade(t) => {
                if let Some(row) = self.admit(&t.instrument) {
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
                if let Some(row) = self.admit(&q.instrument) {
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
                if let Some(row) = self.admit(&b.instrument) {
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
            _ => {}
        }
    }

    /// The row for `instrument`, marked for the next delta.
    fn admit(&mut self, instrument: &Instrument) -> Option<&mut Row> {
        let i = *self.index.get(instrument)?;
        self.dirty.touch(instrument);
        Some(&mut self.rows[i])
    }

    /// Every row, in insertion order, cloned. Clears nothing, so what is
    /// marked for the next delta still comes in it.
    ///
    /// # Arguments
    ///
    /// * `now` - the host's current time, on the same clock as the events'
    ///   `source_ts`.
    #[must_use]
    pub fn snapshot(&mut self, _now: Timestamp) -> Vec<Row> {
        self.rows().cloned().collect()
    }

    /// The rows touched and the instruments removed since the last call, then
    /// the board is clean.
    ///
    /// A row is touched by an applied data event and by [`Board::add`]. Rows
    /// come in the order first touched, each once, with their current values.
    /// See [`BoardDelta`] for `removed` and what a removed-then-re-added row
    /// does.
    ///
    /// # Arguments
    ///
    /// * `now` - the host's current time, on the same clock as the events'
    ///   `source_ts`; the crate reads no clock.
    #[must_use = "the board is already clean; a dropped delta is lost"]
    pub fn take_delta(&mut self, _now: Timestamp) -> BoardDelta {
        let taken = self.dirty.take();
        let changed = taken
            .touched
            .iter()
            .filter_map(|i| self.row(i).cloned())
            .collect();
        BoardDelta {
            changed,
            removed: taken.removed,
        }
    }

    /// The row for `instrument`, if present.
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
