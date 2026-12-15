mod common;

use std::time::Duration;

use common::{quote, trade};
use datamancer_board::{Board, RowState};
use datamancer_core::{
    AssetClass, Bar, BarInterval, Instrument, MarketEvent, Price, ProviderId, Quantity, Seq,
    Timestamp,
};

fn aapl() -> Instrument {
    Instrument::new(
        ProviderId::from_static("alpaca"),
        AssetClass::Equity,
        "AAPL",
    )
}

#[test]
fn a_trade_sets_last_and_makes_the_row_live() {
    let mut b = Board::new(Duration::from_secs(5));
    assert!(b.add(aapl()));
    assert_eq!(b.row(&aapl()).unwrap().state, RowState::AwaitingData);
    b.apply(&trade(&aapl(), 1, 231));
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.last.as_ref().unwrap().value.price, Price::from_units(231));
    assert_eq!(r.state, RowState::Live { stale: false });
}

#[test]
fn an_event_for_a_removed_instrument_creates_no_row() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    assert!(b.remove(&aapl()));
    b.apply(&trade(&aapl(), 1, 231));
    assert!(b.row(&aapl()).is_none());
    assert_eq!(b.rows().count(), 0);
}

#[test]
fn the_same_symbol_from_two_providers_is_two_rows() {
    let ibkr = Instrument::new(ProviderId::from_static("ibkr"), AssetClass::Equity, "AAPL");
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.add(ibkr.clone());
    b.apply(&trade(&aapl(), 1, 231));
    assert!(b.row(&ibkr).unwrap().last.is_none());
    assert_eq!(b.rows().count(), 2);
}

#[test]
fn adding_twice_returns_false_and_keeps_the_values() {
    let mut b = Board::new(Duration::from_secs(5));
    assert!(b.add(aapl()));
    b.apply(&trade(&aapl(), 1, 231));
    assert!(!b.add(aapl()));
    assert!(b.row(&aapl()).unwrap().last.is_some());
    assert_eq!(b.rows().count(), 1);
}

#[test]
fn removal_keeps_insertion_order_and_lookups() {
    let sym = |s: &str| Instrument::new(ProviderId::from_static("alpaca"), AssetClass::Equity, s);
    let mut b = Board::new(Duration::from_secs(5));
    for s in ["A", "B", "C"] {
        b.add(sym(s));
    }
    assert!(b.remove(&sym("A")));
    assert!(!b.remove(&sym("A")));
    b.apply(&trade(&sym("C"), 1, 5));
    let order: Vec<_> = b.rows().map(|r| r.instrument.clone()).collect();
    assert_eq!(order, vec![sym("B"), sym("C")]);
    assert!(b.row(&sym("C")).unwrap().last.is_some());
    assert!(b.row(&sym("B")).unwrap().last.is_none());
}

fn day_bar(i: &Instrument, seq: u64, close: i64) -> MarketEvent {
    MarketEvent::Bar(Bar {
        instrument: i.clone(),
        interval: BarInterval::OneDay,
        source_ts: Timestamp(seq.cast_signed()),
        rx_ts: Timestamp(seq.cast_signed()),
        seq: Seq(seq),
        open: Price::from_units(close),
        high: Price::from_units(close),
        low: Price::from_units(close),
        close: Price::from_units(close),
        volume: Quantity::from_units(1),
    })
}

#[test]
fn a_trade_stamped_with_the_synthetic_seq_is_ignored_and_does_not_lock_out_later_trades() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&trade(&aapl(), 5, 100));
    let _ = b.take_delta(Timestamp(0));

    b.apply(&trade(&aapl(), Seq::SYNTHETIC.0, 999));
    assert_eq!(
        b.row(&aapl()).unwrap().last.as_ref().unwrap().value.price,
        Price::from_units(100)
    );
    assert!(b.take_delta(Timestamp(0)).is_empty());

    b.apply(&trade(&aapl(), 6, 101));
    assert_eq!(
        b.row(&aapl()).unwrap().last.as_ref().unwrap().value.price,
        Price::from_units(101)
    );
}

#[test]
fn a_later_trade_with_a_lower_seq_replaces_the_value() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&trade(&aapl(), 5, 231));
    b.apply(&trade(&aapl(), 3, 199));
    let last = b.row(&aapl()).unwrap().last.as_ref().unwrap();
    assert_eq!(last.value.price, Price::from_units(199));
    assert_eq!(last.seq, Seq(3));
}

#[test]
fn a_later_quote_with_a_lower_seq_replaces_the_value() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&quote(&aapl(), 5, 230));
    b.apply(&quote(&aapl(), 3, 198));
    let q = b.row(&aapl()).unwrap().quote.as_ref().unwrap();
    assert_eq!(q.value.bid, Price::from_units(198));
    assert_eq!(q.seq, Seq(3));
}

#[test]
fn a_later_day_bar_with_a_lower_seq_replaces_the_value() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&day_bar(&aapl(), 5, 240));
    b.apply(&day_bar(&aapl(), 3, 100));
    let day = b.row(&aapl()).unwrap().day.as_ref().unwrap();
    assert_eq!(day.value.close, Price::from_units(100));
    assert_eq!(day.seq, Seq(3));
}

#[test]
fn seq_zero_of_a_new_session_applies_with_no_call_needed() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&trade(&aapl(), 900, 231));
    b.apply(&quote(&aapl(), 900, 230));
    b.apply(&day_bar(&aapl(), 900, 240));
    let _ = b.take_delta(Timestamp(0));

    b.apply(&trade(&aapl(), 0, 101));
    b.apply(&quote(&aapl(), 0, 100));
    b.apply(&day_bar(&aapl(), 0, 102));
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.last.as_ref().unwrap().value.price, Price::from_units(101));
    assert_eq!(r.last.as_ref().unwrap().seq, Seq(0));
    assert_eq!(r.quote.as_ref().unwrap().value.bid, Price::from_units(100));
    assert_eq!(r.day.as_ref().unwrap().value.close, Price::from_units(102));
    assert_eq!(r.state, RowState::Live { stale: false });
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
}

#[test]
fn trades_and_quotes_do_not_affect_each_others_values() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&trade(&aapl(), 9, 231));
    b.apply(&quote(&aapl(), 1, 230));
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.last.as_ref().unwrap().value.price, Price::from_units(231));
    assert_eq!(r.last.as_ref().unwrap().seq, Seq(9));
    assert_eq!(r.quote.as_ref().unwrap().value.bid, Price::from_units(230));
    b.apply(&trade(&aapl(), 2, 199));
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.quote.as_ref().unwrap().value.bid, Price::from_units(230));
    assert_eq!(r.quote.as_ref().unwrap().seq, Seq(1));
    assert_eq!(r.last.as_ref().unwrap().value.price, Price::from_units(199));
}
