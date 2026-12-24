mod common;

use std::time::Duration;

use common::{bar, day_bar, entry, equity, quote, trade};
use datamancer_board::Board;
use datamancer_core::{
    AssetClass, BarInterval, Instrument, InstrumentEntry, Price, Quantity, Timestamp,
};

fn aapl() -> InstrumentEntry {
    equity("alpaca", "AAPL")
}

fn board_with(entry: &InstrumentEntry) -> Board {
    let mut b = Board::new(Duration::from_secs(5));
    assert!(b.add(entry));
    b
}

#[test]
fn a_trade_sets_last() {
    let a = aapl();
    let mut b = board_with(&a);
    assert!(b.row(&a.instrument).unwrap().last().is_none());
    b.apply(&trade(&a.instrument, 1, 231));
    let last = b.row(&a.instrument).unwrap().last().unwrap();
    assert_eq!(last.value.price, Price::from_units(231));
    assert_eq!(last.source_ts, Timestamp(1));
}

#[test]
fn an_event_for_a_removed_instrument_creates_no_row() {
    let a = aapl();
    let mut b = board_with(&a);
    assert!(b.remove(&a.instrument));
    b.apply(&trade(&a.instrument, 1, 231));
    assert!(b.row(&a.instrument).is_none());
    assert_eq!(b.rows().count(), 0);
}

#[test]
fn the_same_symbol_from_two_providers_is_two_rows() {
    let ibkr = equity("ibkr", "AAPL");
    let mut b = board_with(&aapl());
    b.add(&ibkr);
    b.apply(&trade(&aapl().instrument, 1, 231));
    assert!(b.row(&ibkr.instrument).unwrap().last().is_none());
    assert_eq!(b.rows().count(), 2);
}

#[test]
fn adding_twice_returns_false_and_keeps_the_values() {
    let a = aapl();
    let mut b = board_with(&a);
    b.apply(&trade(&a.instrument, 1, 231));
    assert!(!b.add(&entry("alpaca", "AAPL")));
    let row = b.row(&a.instrument).unwrap();
    assert!(row.last().is_some());
    assert_eq!(row.asset_class(), Some(AssetClass::Equity));
    assert_eq!(b.rows().count(), 1);
}

#[test]
fn removal_keeps_insertion_order_and_lookups() {
    let sym = |s| equity("alpaca", s).instrument;
    let mut b = Board::new(Duration::from_secs(5));
    for s in ["A", "B", "C"] {
        b.add(&equity("alpaca", s));
    }
    assert!(b.remove(&sym("A")));
    assert!(!b.remove(&sym("A")));
    b.apply(&trade(&sym("C"), 1, 5));
    let order: Vec<Instrument> = b.rows().map(|r| r.instrument().clone()).collect();
    assert_eq!(order, vec![sym("B"), sym("C")]);
    assert!(b.row(&sym("C")).unwrap().last().is_some());
    assert!(b.row(&sym("B")).unwrap().last().is_none());
}

#[test]
fn a_later_trade_with_a_lower_seq_replaces_the_value() {
    let a = aapl();
    let mut b = board_with(&a);
    b.apply(&trade(&a.instrument, 5, 231));
    b.apply(&trade(&a.instrument, 3, 199));
    let last = b.row(&a.instrument).unwrap().last().unwrap();
    assert_eq!(last.value.price, Price::from_units(199));
    assert_eq!(last.source_ts, Timestamp(3));
}

#[test]
fn a_later_quote_with_a_lower_seq_replaces_the_value() {
    let a = aapl();
    let mut b = board_with(&a);
    b.apply(&quote(&a.instrument, 5, 230));
    b.apply(&quote(&a.instrument, 3, 198));
    let q = b.row(&a.instrument).unwrap().quote().unwrap();
    assert_eq!(q.value.bid, Price::from_units(198));
    assert_eq!(q.source_ts, Timestamp(3));
}

#[test]
fn a_later_day_bar_with_a_lower_seq_replaces_the_value() {
    let a = aapl();
    let mut b = board_with(&a);
    b.apply(&day_bar(&a.instrument, 5, 240));
    b.apply(&day_bar(&a.instrument, 3, 100));
    let day = b.row(&a.instrument).unwrap().day().unwrap();
    assert_eq!(day.value.close, Price::from_units(100));
    assert_eq!(day.source_ts, Timestamp(3));
}

#[test]
fn seq_zero_of_a_new_subscription_applies_with_no_call_needed() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&trade(i, 900, 231));
    b.apply(&quote(i, 900, 230));
    b.apply(&day_bar(i, 900, 240));
    let _ = b.take_delta(Timestamp(0));

    b.apply(&trade(i, 0, 101));
    b.apply(&quote(i, 0, 100));
    b.apply(&day_bar(i, 0, 102));
    let r = b.row(i).unwrap();
    assert_eq!(r.last().unwrap().value.price, Price::from_units(101));
    assert_eq!(r.quote().unwrap().value.bid, Price::from_units(100));
    assert_eq!(r.day().unwrap().value.close, Price::from_units(102));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
}

#[test]
fn trades_and_quotes_do_not_affect_each_others_values() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&trade(i, 9, 231));
    b.apply(&quote(i, 1, 230));
    let r = b.row(i).unwrap();
    assert_eq!(r.last().unwrap().value.price, Price::from_units(231));
    assert_eq!(r.last().unwrap().source_ts, Timestamp(9));
    assert_eq!(r.quote().unwrap().value.bid, Price::from_units(230));
    b.apply(&trade(i, 2, 199));
    let r = b.row(i).unwrap();
    assert_eq!(r.quote().unwrap().value.bid, Price::from_units(230));
    assert_eq!(r.quote().unwrap().source_ts, Timestamp(1));
    assert_eq!(r.last().unwrap().value.price, Price::from_units(199));
}

#[test]
fn add_keeps_the_catalog_asset_class() {
    let mut b = Board::new(Duration::from_secs(5));
    let btc = common::crypto("alpaca-crypto", "BTC/USD");
    assert!(b.add(&btc));
    assert_eq!(
        b.row(&btc.instrument).unwrap().asset_class(),
        Some(AssetClass::Crypto)
    );
    let bare = entry("alpaca", "AAPL");
    b.add(&bare);
    assert_eq!(b.row(&bare.instrument).unwrap().asset_class(), None);
}

#[test]
fn a_bar_of_an_unfolded_interval_changes_nothing() {
    let a = aapl();
    let mut b = board_with(&a);
    let _ = b.take_delta(Timestamp(0));
    let before = b.row(&a.instrument).unwrap().clone();
    b.apply(&bar(&a.instrument, BarInterval::OneMinute, 1));
    assert_eq!(b.row(&a.instrument), Some(&before));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn each_value_of_a_trade_a_quote_and_a_day_bar_lands_in_its_own_field() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&trade(i, 1, 231));
    b.apply(&quote(i, 2, 230));
    b.apply(&day_bar(i, 3, 240));
    let row = b.row(i).unwrap();

    let traded = &row.last().unwrap().value;
    assert_eq!(
        (traded.price, traded.size),
        (Price::from_units(231), Quantity::from_units(100))
    );
    let quoted = &row.quote().unwrap().value;
    assert_eq!(
        (quoted.bid, quoted.bid_size, quoted.ask, quoted.ask_size),
        (
            Price::from_units(230),
            Quantity::from_units(10),
            Price::from_units(231),
            Quantity::from_units(20)
        )
    );
    let day = row.day().unwrap();
    assert_eq!(
        (
            day.value.open,
            day.value.high,
            day.value.low,
            day.value.close,
            day.value.volume
        ),
        (
            Price::from_units(239),
            Price::from_units(242),
            Price::from_units(237),
            Price::from_units(240),
            Quantity::from_units(61_400)
        )
    );
    assert_eq!(
        (
            row.last().unwrap().source_ts,
            row.quote().unwrap().source_ts,
            day.source_ts
        ),
        (Timestamp(1), Timestamp(2), Timestamp(3))
    );
}
