mod common;

use std::time::Duration;

use common::{day_bar, equity, quote, trade};
use datamancer_board::{Board, Row};
use datamancer_core::{Instrument, InstrumentEntry, Price, Timestamp};

fn inst(sym: &'static str) -> InstrumentEntry {
    equity("alpaca", sym)
}

fn board() -> Board {
    Board::new(Duration::from_secs(5))
}

/// A board holding `entry`'s row, with nothing left to report.
fn clean(entry: &InstrumentEntry) -> Board {
    let mut b = board();
    b.add(entry);
    let _ = b.take_delta(Timestamp(0));
    b
}

fn last_px(r: &Row) -> Price {
    r.last().unwrap().value.price
}

#[test]
fn three_events_for_one_row_yield_one_changed_row_with_the_last_value() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&trade(&a.instrument, 1, 1));
    b.apply(&trade(&a.instrument, 2, 2));
    b.apply(&trade(&a.instrument, 3, 3));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(last_px(&d.changed[0]), Price::from_units(3));
    assert!(d.removed.is_empty());
}

#[test]
fn a_second_take_with_no_events_is_empty() {
    let mut b = board();
    b.add(&inst("AAPL"));
    assert!(!b.take_delta(Timestamp(0)).is_empty());
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn add_appears_in_the_next_delta() {
    let a = inst("AAPL");
    let mut b = board();
    b.add(&a);
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(*d.changed[0].instrument(), a.instrument);
}

#[test]
fn remove_lists_the_instrument_and_not_the_row() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&trade(&a.instrument, 1, 1));
    assert!(b.remove(&a.instrument));
    let d = b.take_delta(Timestamp(0));
    assert!(d.changed.is_empty());
    assert_eq!(d.removed, vec![a.instrument]);
}

#[test]
fn a_row_added_and_removed_between_calls_appears_nowhere() {
    let a = inst("AAPL");
    let mut b = board();
    b.add(&a);
    b.remove(&a.instrument);
    let d = b.take_delta(Timestamp(0));
    assert!(d.changed.is_empty());
    assert!(d.removed.is_empty());
    assert!(d.is_empty());
}

#[test]
fn a_row_removed_and_added_again_is_changed_and_not_removed() {
    let a = inst("AAPL");
    let mut b = board();
    b.add(&a);
    b.apply(&trade(&a.instrument, 1, 1));
    let _ = b.take_delta(Timestamp(0));
    b.remove(&a.instrument);
    b.add(&a);
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert!(d.changed[0].last().is_none());
    assert!(d.removed.is_empty());
    b.remove(&a.instrument);
    assert_eq!(b.take_delta(Timestamp(0)).removed, vec![a.instrument]);
}

#[test]
fn a_later_event_with_a_lower_seq_marks_the_row() {
    let a = inst("AAPL");
    let mut b = board();
    b.add(&a);
    b.apply(&trade(&a.instrument, 5, 1));
    let _ = b.take_delta(Timestamp(0));
    b.apply(&trade(&a.instrument, 3, 9));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(last_px(&d.changed[0]), Price::from_units(9));
}

#[test]
fn removal_that_shifts_rows_keeps_each_touch_with_its_own_row() {
    let (a, bb, c) = (inst("A"), inst("B"), inst("C"));
    let mut b = board();
    b.add(&a);
    b.add(&bb);
    b.add(&c);
    let _ = b.take_delta(Timestamp(0));
    b.apply(&trade(&a.instrument, 1, 10));
    b.apply(&trade(&bb.instrument, 1, 20));
    b.apply(&trade(&c.instrument, 1, 30));
    b.remove(&bb.instrument);
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 2);
    assert_eq!(*d.changed[0].instrument(), a.instrument);
    assert_eq!(last_px(&d.changed[0]), Price::from_units(10));
    assert_eq!(*d.changed[1].instrument(), c.instrument);
    assert_eq!(last_px(&d.changed[1]), Price::from_units(30));
    assert_eq!(d.removed, vec![bb.instrument]);
}

#[test]
fn snapshot_returns_every_row_and_clears_nothing() {
    let (a, bb) = (inst("A"), inst("B"));
    let mut b = board();
    b.add(&a);
    b.add(&bb);
    let snap = b.snapshot(Timestamp(0));
    assert_eq!(snap.len(), 2);
    assert_eq!(*snap[0].instrument(), a.instrument);
    assert_eq!(*snap[1].instrument(), bb.instrument);
    assert_eq!(b.take_delta(Timestamp(0)).changed, snap);
}

#[test]
fn a_quote_touches_the_row() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&quote(&a.instrument, 1, 1));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
}

#[test]
fn a_day_bar_touches_the_row() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&day_bar(&a.instrument, 1, 2));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
}

#[test]
fn changed_rows_come_in_the_order_first_touched() {
    let (a, bb, c) = (inst("A"), inst("B"), inst("C"));
    let mut b = board();
    for e in [&a, &bb, &c] {
        b.add(e);
    }
    let _ = b.take_delta(Timestamp(0));
    b.apply(&trade(&c.instrument, 1, 1));
    b.apply(&trade(&a.instrument, 1, 1));
    b.apply(&trade(&c.instrument, 2, 2));
    let order: Vec<Instrument> = b
        .take_delta(Timestamp(0))
        .changed
        .into_iter()
        .map(|r| r.instrument().clone())
        .collect();
    assert_eq!(order, vec![c.instrument, a.instrument]);
}
