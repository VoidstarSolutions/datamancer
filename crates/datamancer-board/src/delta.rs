//! Change tracking for [`Board::take_delta`](crate::Board::take_delta).

use std::collections::HashSet;
use std::hash::Hash;

use datamancer_core::{Instrument, ProviderHealth, ProviderId};

use crate::row::Row;

/// What changed on a board since the last [`Board::take_delta`](crate::Board::take_delta).
///
/// A row added and removed between two calls appears in neither list. A row
/// that existed at the previous call, was removed and was added again appears
/// in `changed` with the new row's values, nothing carried over from the old
/// one (it starts as [`Board::add`](crate::Board::add) gives it), and not in
/// `removed`.
/// `providers` is apart from the rows: a change of health lists no row.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct BoardDelta {
    /// Rows touched since the last call, each once, in the order first touched.
    pub changed: Vec<Row>,
    /// Instruments removed since the last call, each once, in removal order.
    pub removed: Vec<Instrument>,
    /// The health of each provider whose held health changed since the last
    /// call, each once, with its current value, in the order first changed.
    pub providers: Vec<ProviderHealth>,
}

impl BoardDelta {
    /// True when nothing changed: no rows, no removals and no provider
    /// health.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.changed.is_empty() && self.removed.is_empty() && self.providers.is_empty()
    }
}

/// Values in the order first inserted, each once.
#[derive(Debug)]
struct OrderedSet<T> {
    order: Vec<T>,
    held: HashSet<T>,
}

impl<T> Default for OrderedSet<T> {
    fn default() -> Self {
        Self {
            order: Vec::new(),
            held: HashSet::new(),
        }
    }
}

impl<T: Clone + Eq + Hash> OrderedSet<T> {
    fn insert(&mut self, value: &T) {
        if !self.held.contains(value) {
            self.held.insert(value.clone());
            self.order.push(value.clone());
        }
    }

    /// Returns whether `value` was held. Costs O(n) when it was.
    fn remove(&mut self, value: &T) -> bool {
        let was_held = self.held.remove(value);
        if was_held {
            self.order.retain(|v| v != value);
        }
        was_held
    }

    /// The values in order, leaving the set empty.
    fn take(&mut self) -> Vec<T> {
        self.held.clear();
        std::mem::take(&mut self.order)
    }
}

/// Bookkeeping of rows keyed by instrument, so a removal that shifts row
/// positions cannot misattribute a touch, and of providers keyed by id.
#[derive(Debug, Default)]
pub(crate) struct Dirty {
    touched: OrderedSet<Instrument>,
    added_since: HashSet<Instrument>,
    removed: OrderedSet<Instrument>,
    providers: OrderedSet<ProviderId>,
}

/// What [`Dirty`] tracked, each list in the order first tracked.
pub(crate) struct Taken {
    pub(crate) touched: Vec<Instrument>,
    pub(crate) removed: Vec<Instrument>,
    pub(crate) providers: Vec<ProviderId>,
}

impl Dirty {
    pub(crate) fn touch(&mut self, instrument: &Instrument) {
        self.touched.insert(instrument);
    }

    pub(crate) fn added(&mut self, instrument: &Instrument) {
        if !self.removed.remove(instrument) {
            self.added_since.insert(instrument.clone());
        }
        self.touch(instrument);
    }

    pub(crate) fn removed(&mut self, instrument: &Instrument) {
        self.touched.remove(instrument);
        if !self.added_since.remove(instrument) {
            self.removed.insert(instrument);
        }
    }

    pub(crate) fn provider(&mut self, provider: &ProviderId) {
        self.providers.insert(provider);
    }

    /// The touched and the removed instruments and the changed providers,
    /// leaving nothing tracked.
    pub(crate) fn take(&mut self) -> Taken {
        self.added_since.clear();
        Taken {
            touched: self.touched.take(),
            removed: self.removed.take(),
            providers: self.providers.take(),
        }
    }
}
