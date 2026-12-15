//! Change tracking for [`Board::take_delta`](crate::Board::take_delta).

use std::collections::HashSet;

use datamancer_core::Instrument;

use crate::row::Row;

/// What changed on a board since the last [`Board::take_delta`](crate::Board::take_delta).
///
/// A row added and removed between two calls appears in neither list. A row
/// that existed at the previous call, was removed and was added again appears
/// in `changed` with its fresh (empty) values and not in `removed`.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct BoardDelta {
    /// Rows touched since the last call, each once, in the order first touched.
    pub changed: Vec<Row>,
    /// Instruments removed since the last call, each once, in removal order.
    pub removed: Vec<Instrument>,
    /// Whether a notice was added or cleared since the last call.
    pub notices_changed: bool,
}

impl BoardDelta {
    /// True when nothing changed: no rows, no removals, no notice change.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.changed.is_empty() && !self.notices_changed && self.removed.is_empty()
    }
}

/// Bookkeeping keyed by instrument, so a removal that shifts row positions
/// cannot misattribute a touch.
#[derive(Debug, Default)]
pub(crate) struct Dirty {
    touched: Vec<Instrument>,
    touched_set: HashSet<Instrument>,
    added_since: HashSet<Instrument>,
    removed: Vec<Instrument>,
    pub(crate) notices_changed: bool,
}

impl Dirty {
    pub(crate) fn touch(&mut self, instrument: &Instrument) {
        if !self.touched_set.contains(instrument) {
            self.touched_set.insert(instrument.clone());
            self.touched.push(instrument.clone());
        }
    }

    pub(crate) fn added(&mut self, instrument: &Instrument) {
        if let Some(at) = self.removed.iter().position(|i| i == instrument) {
            self.removed.remove(at);
        } else {
            self.added_since.insert(instrument.clone());
        }
        self.touch(instrument);
    }

    pub(crate) fn removed(&mut self, instrument: &Instrument) {
        if self.touched_set.remove(instrument) {
            self.touched.retain(|i| i != instrument);
        }
        if !self.added_since.remove(instrument) {
            self.removed.push(instrument.clone());
        }
    }

    pub(crate) fn take(&mut self) -> (Vec<Instrument>, Vec<Instrument>, bool) {
        self.touched_set.clear();
        self.added_since.clear();
        (
            std::mem::take(&mut self.touched),
            std::mem::take(&mut self.removed),
            std::mem::take(&mut self.notices_changed),
        )
    }
}
