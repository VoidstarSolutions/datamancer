mod common;

use std::time::Duration;

use common::{day_bar, equity, gap, quote, stream, trade, up};
use datamancer_board::{Board, DataKind, HistoryClose, Row, RowState};
use datamancer_core::{
    Adjustment, EventKind, Instrument, InstrumentEntry, MarketDataState, Price, SubscriptionState,
    Timestamp,
};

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

fn realtime() -> SubscriptionState {
    up(MarketDataState::Realtime)
}

fn is_stale(r: &Row) -> bool {
    matches!(r.state(), RowState::Live { stale: true })
}

/// A board with a 10 ns limit holding `entry`'s row, its trades told up and
/// one trade at time 10 applied.
fn live_at_ten(entry: &InstrumentEntry) -> Board {
    let mut b = Board::new(Duration::from_nanos(10));
    b.add(entry);
    b.apply(&stream(&entry.instrument, EventKind::Trade, realtime()));
    b.apply(&trade(&entry.instrument, 10, 1));
    b
}

#[test]
fn a_state_change_touches_the_row_and_an_equal_repeat_does_not() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&stream(&a.instrument, EventKind::Quote, realtime()));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(d.changed[0].subscription(DataKind::Quote), Some(realtime()));
    b.apply(&stream(&a.instrument, EventKind::Quote, realtime()));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn a_gap_touches_once_and_a_repeat_does_not() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&gap(&a.instrument, EventKind::Trade));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert!(d.changed[0].gapped(DataKind::Trade));
    b.apply(&gap(&a.instrument, EventKind::Trade));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn refuse_touches_the_row_and_an_identical_refusal_does_not() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    assert!(b.refuse(&a.instrument, DataKind::Trade, "no"));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
    assert!(!b.refuse(&a.instrument, DataKind::Trade, "no"));
    assert!(b.take_delta(Timestamp(0)).is_empty());
    assert!(b.refuse(&a.instrument, DataKind::Trade, "still no"));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(d.changed[0].refusal(DataKind::Trade), Some("still no"));
}

#[test]
fn take_delta_marks_a_row_that_goes_stale_and_again_when_it_is_fresh() {
    let a = inst("AAPL");
    let mut b = live_at_ten(&a);
    let _ = b.take_delta(Timestamp(10));

    let d = b.take_delta(Timestamp(100));
    assert_eq!(d.changed.len(), 1);
    assert!(is_stale(&d.changed[0]));

    assert!(b.take_delta(Timestamp(100)).is_empty());

    b.apply(&trade(&a.instrument, 100, 2));
    let d = b.take_delta(Timestamp(100));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(d.changed[0].state(), RowState::Live { stale: false });
}

#[test]
fn a_look_changes_only_the_stale_flag() {
    let a = inst("AAPL");
    let mut b = live_at_ten(&a);
    let before = b.snapshot(Timestamp(10));
    let after = b.take_delta(Timestamp(100)).changed;
    assert_eq!(before[0].state(), RowState::Live { stale: false });
    assert!(is_stale(&after[0]));
    let (old, new) = (&before[0], &after[0]);
    assert_eq!(new.instrument(), old.instrument());
    assert_eq!(new.asset_class(), old.asset_class());
    assert_eq!(new.last(), old.last());
    assert_eq!(new.quote(), old.quote());
    assert_eq!(new.day(), old.day());
    assert_eq!(new.prior_close(), old.prior_close());
    for kind in DataKind::ALL {
        assert_eq!(new.subscription(kind), old.subscription(kind));
        assert_eq!(new.gapped(kind), old.gapped(kind));
        assert_eq!(new.refusal(kind), old.refusal(kind));
    }
}

#[test]
fn snapshot_decides_staleness_and_leaves_the_row_for_the_next_delta() {
    let a = inst("AAPL");
    let mut b = live_at_ten(&a);
    let _ = b.take_delta(Timestamp(10));
    assert!(is_stale(&b.snapshot(Timestamp(100))[0]));
    assert!(is_stale(b.row(&a.instrument).unwrap()));
    let d = b.take_delta(Timestamp(100));
    assert_eq!(d.changed.len(), 1);
    assert!(is_stale(&d.changed[0]));
}

fn history_close() -> HistoryClose {
    HistoryClose::new(Price::from_units(200), Timestamp(0), Adjustment::Raw, "iex")
}

#[test]
fn set_prior_close_marks_the_row_and_a_missing_row_does_not() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    assert!(!b.set_prior_close(&inst("MSFT").instrument, "iex", Some(history_close())));
    assert!(b.take_delta(Timestamp(0)).is_empty());
    assert!(b.set_prior_close(&a.instrument, "iex", Some(history_close())));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(*d.changed[0].instrument(), a.instrument);
}

#[test]
fn an_identical_prior_close_does_not_mark_the_row() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.set_prior_close(&a.instrument, "iex", Some(history_close()));
    let _ = b.take_delta(Timestamp(0));
    assert!(!b.set_prior_close(&a.instrument, "iex", Some(history_close())));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}
