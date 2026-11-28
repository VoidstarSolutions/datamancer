mod common;

use std::time::Duration;

use common::{control, quote, trade};
use datamancer_board::{Board, DataKind};
use datamancer_core::{
    AssetClass, Bar, BarInterval, ControlKind, DisconnectCause, EventKind, GapSpan, Instrument,
    MarketEvent, Price, ProviderId, Quantity, Seq, Timestamp,
};

fn inst(sym: &str) -> Instrument {
    Instrument::new(ProviderId::from_static("alpaca"), AssetClass::Equity, sym)
}

fn last_px(r: &datamancer_board::Row) -> Price {
    r.last.as_ref().unwrap().value.price
}

#[test]
fn three_events_for_one_row_yield_one_changed_row_with_the_last_value() {
    let mut b = Board::new(Duration::from_secs(5));
    let a = inst("AAPL");
    b.add(a.clone());
    let _ = b.take_delta(Timestamp(0));
    b.apply(&trade(&a, 1, 1));
    b.apply(&trade(&a, 2, 2));
    b.apply(&trade(&a, 3, 3));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(last_px(&d.changed[0]), Price::from_units(3));
    assert!(d.removed.is_empty());
}

#[test]
fn a_second_take_with_no_events_is_empty() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(inst("AAPL"));
    assert!(!b.take_delta(Timestamp(0)).is_empty());
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn add_appears_in_the_next_delta() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(inst("AAPL"));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(d.changed[0].instrument, inst("AAPL"));
}

#[test]
fn remove_lists_the_instrument_and_not_the_row() {
    let mut b = Board::new(Duration::from_secs(5));
    let a = inst("AAPL");
    b.add(a.clone());
    let _ = b.take_delta(Timestamp(0));
    b.apply(&trade(&a, 1, 1));
    assert!(b.remove(&a));
    let d = b.take_delta(Timestamp(0));
    assert!(d.changed.is_empty());
    assert_eq!(d.removed, vec![a]);
}

#[test]
fn a_row_added_and_removed_between_calls_appears_nowhere() {
    let mut b = Board::new(Duration::from_secs(5));
    let a = inst("AAPL");
    b.add(a.clone());
    b.remove(&a);
    let d = b.take_delta(Timestamp(0));
    assert!(d.changed.is_empty());
    assert!(d.removed.is_empty());
    assert!(d.is_empty());
}

#[test]
fn a_row_removed_and_added_again_is_changed_and_not_removed() {
    let mut b = Board::new(Duration::from_secs(5));
    let a = inst("AAPL");
    b.add(a.clone());
    b.apply(&trade(&a, 1, 1));
    let _ = b.take_delta(Timestamp(0));
    b.remove(&a);
    b.add(a.clone());
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert!(d.changed[0].last.is_none());
    assert!(d.removed.is_empty());
    b.remove(&a);
    assert_eq!(b.take_delta(Timestamp(0)).removed, vec![a]);
}

#[test]
fn a_later_event_with_a_lower_seq_marks_the_row() {
    let mut b = Board::new(Duration::from_secs(5));
    let a = inst("AAPL");
    b.add(a.clone());
    b.apply(&trade(&a, 5, 1));
    let _ = b.take_delta(Timestamp(0));
    b.apply(&trade(&a, 3, 9));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(last_px(&d.changed[0]), Price::from_units(9));
}

#[test]
fn set_prior_close_marks_the_row_and_a_new_notice_sets_the_flag() {
    let mut b = Board::new(Duration::from_secs(5));
    let a = inst("AAPL");
    b.add(a.clone());
    let _ = b.take_delta(Timestamp(0));
    assert!(b.set_prior_close(&a, "iex", None));
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(d.changed[0].instrument, a);
    assert!(!d.notices_changed);
    assert!(!b.set_prior_close(&inst("MSFT"), "iex", None));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn removal_that_shifts_rows_keeps_each_touch_with_its_own_row() {
    let mut b = Board::new(Duration::from_secs(5));
    let (a, bb, c) = (inst("A"), inst("B"), inst("C"));
    b.add(a.clone());
    b.add(bb.clone());
    b.add(c.clone());
    let _ = b.take_delta(Timestamp(0));
    b.apply(&trade(&a, 1, 10));
    b.apply(&trade(&bb, 1, 20));
    b.apply(&trade(&c, 1, 30));
    b.remove(&bb);
    let d = b.take_delta(Timestamp(0));
    assert_eq!(d.changed.len(), 2);
    assert_eq!(d.changed[0].instrument, a);
    assert_eq!(last_px(&d.changed[0]), Price::from_units(10));
    assert_eq!(d.changed[1].instrument, c);
    assert_eq!(last_px(&d.changed[1]), Price::from_units(30));
    assert_eq!(d.removed, vec![bb]);
}

#[test]
fn snapshot_returns_every_row_and_clears_nothing() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(inst("A"));
    b.add(inst("B"));
    let snap = b.snapshot(Timestamp(0));
    assert_eq!(snap[0].instrument, inst("A"));
    assert_eq!(snap[1].instrument, inst("B"));
    assert_eq!(snap.len(), 2);
    assert_eq!(b.take_delta(Timestamp(0)).changed, snap);
}

fn notice(msg: &str) -> MarketEvent {
    control(ControlKind::fanout_error("alpaca", msg), 1)
}

#[test]
fn notices_changed_follows_new_and_cleared_notices_and_resets() {
    let mut b = Board::new(Duration::from_secs(5));
    b.apply(&notice("limit"));
    let d = b.take_delta(Timestamp(0));
    assert!(d.notices_changed && d.changed.is_empty() && !d.is_empty());
    assert!(!b.take_delta(Timestamp(0)).notices_changed);
    b.clear_notices("ibkr");
    assert!(b.take_delta(Timestamp(0)).is_empty());
    b.clear_notices("alpaca");
    assert!(b.take_delta(Timestamp(0)).notices_changed);
}

fn ctl(kind: ControlKind) -> MarketEvent {
    control(kind, 1)
}

fn gap(i: &Instrument) -> MarketEvent {
    ctl(ControlKind::Gap {
        provider: "alpaca".into(),
        instrument: i.clone(),
        span: GapSpan {
            from_source_ts: Timestamp(1),
            to_source_ts: Timestamp(2),
        },
    })
}

fn disconnected() -> MarketEvent {
    ctl(ControlKind::ProviderDisconnected {
        provider: "alpaca".into(),
        reason: "down".into(),
        cause: DisconnectCause::Error,
    })
}

fn connected() -> MarketEvent {
    ctl(ControlKind::ProviderConnected {
        provider: "alpaca".into(),
    })
}

fn clean(a: &Instrument) -> Board {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(a.clone());
    let _ = b.take_delta(Timestamp(0));
    b
}

#[test]
fn a_quote_touches_the_row() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&quote(&a, 1, 1));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
}

#[test]
fn a_day_bar_touches_the_row() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&MarketEvent::Bar(Bar {
        instrument: a,
        interval: BarInterval::OneDay,
        source_ts: Timestamp(1),
        rx_ts: Timestamp(1),
        seq: Seq(1),
        open: Price::from_units(1),
        high: Price::from_units(2),
        low: Price::from_units(1),
        close: Price::from_units(2),
        volume: Quantity::from_units(1),
    }));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
}

#[test]
fn a_gap_touches_once_and_a_repeat_does_not() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&gap(&a));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
    b.apply(&gap(&a));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn a_disconnect_touches_once_and_an_identical_repeat_does_not() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&disconnected());
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
    b.apply(&disconnected());
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn a_reconnect_touches_only_a_disconnected_row() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&connected());
    assert!(b.take_delta(Timestamp(0)).is_empty());
    b.apply(&disconnected());
    let _ = b.take_delta(Timestamp(0));
    b.apply(&connected());
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
    b.apply(&connected());
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn refuse_touches_the_row_and_an_unknown_instrument_does_not() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    assert!(b.refuse(&a, DataKind::Trade, "no".into()));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
    assert!(!b.refuse(&inst("MSFT"), DataKind::Trade, "no".into()));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn a_subscription_error_touches_the_row() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    let e = ctl(ControlKind::subscription_error(
        "alpaca",
        a.clone(),
        EventKind::Trade,
        "not entitled",
    ));
    b.apply(&e);
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
    b.apply(&ctl(ControlKind::subscription_error(
        "alpaca",
        inst("MSFT"),
        EventKind::Trade,
        "x",
    )));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn changed_rows_come_in_the_order_first_touched() {
    let (a, bb, c) = (inst("A"), inst("B"), inst("C"));
    let mut b = Board::new(Duration::from_secs(5));
    for i in [&a, &bb, &c] {
        b.add(i.clone());
    }
    let _ = b.take_delta(Timestamp(0));
    b.apply(&trade(&c, 1, 1));
    b.apply(&trade(&a, 1, 1));
    b.apply(&trade(&c, 2, 2));
    let order: Vec<_> = b
        .take_delta(Timestamp(0))
        .changed
        .into_iter()
        .map(|r| r.instrument)
        .collect();
    assert_eq!(order, vec![c, a]);
}

#[test]
fn a_gap_on_a_disconnected_row_does_not_mark_it() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    b.apply(&disconnected());
    let _ = b.take_delta(Timestamp(0));
    b.apply(&gap(&a));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn an_identical_refusal_or_prior_close_does_not_mark_the_row() {
    let a = inst("AAPL");
    let mut b = clean(&a);
    assert!(b.refuse(&a, DataKind::Quote, "no".to_owned()));
    assert!(b.set_prior_close(&a, "iex", None));
    let _ = b.take_delta(Timestamp(0));

    assert!(b.refuse(&a, DataKind::Quote, "no".to_owned()));
    assert!(b.set_prior_close(&a, "iex", None));
    let d = b.take_delta(Timestamp(0));
    assert!(
        d.is_empty(),
        "a call that changes nothing touched the row: {d:?}"
    );
}
