mod common;

use std::time::Duration;

use common::{bar, crypto, day_bar, entry, equity, stream, trade, up};
use datamancer_board::{
    Board, ChangeUnavailable, HistoryClose, PercentNanos, PriorClose, Row, RowState,
};
use datamancer_core::{
    Adjustment, BarInterval, EventKind, Instrument, InstrumentEntry, InstrumentMetadata,
    MarketDataState, MarketEvent, Price, Quantity, Quote, Seq, Timestamp, Trade,
};

fn aapl() -> InstrumentEntry {
    equity("alpaca", "AAPL")
}

fn btc() -> InstrumentEntry {
    crypto("alpaca", "BTC/USD")
}

fn px(units: i64) -> Price {
    Price::from_units(units)
}

/// A trade of AAPL at an exact price.
fn trade_at(price: Price) -> MarketEvent {
    MarketEvent::Trade(Trade {
        price,
        size: Quantity::from_units(1),
        seq: Seq(1),
        source_ts: Timestamp(1),
        rx_ts: Timestamp(1),
        instrument: aapl().instrument,
    })
}

/// A quote of AAPL with exact sides.
fn quote_at(bid: Price, ask: Price) -> MarketEvent {
    MarketEvent::Quote(Quote {
        bid,
        bid_size: Quantity::from_units(1),
        ask,
        ask_size: Quantity::from_units(1),
        seq: Seq(1),
        source_ts: Timestamp(1),
        rx_ts: Timestamp(1),
        instrument: aapl().instrument,
    })
}

fn history(close: Price, feed: &str) -> HistoryClose {
    HistoryClose::new(close, Timestamp(0), Adjustment::Raw, feed)
}

/// A history close of `close` on the live feed `"iex"`, which the policy
/// accepts for an equity row.
fn prior(close: Price) -> HistoryClose {
    history(close, "iex")
}

/// A board with an AAPL row that has seen `events`, and, given a history
/// close, a known prior close from it on the live feed `"iex"`.
fn board_with(events: &[MarketEvent], prior_close: Option<HistoryClose>) -> Board {
    let a = aapl();
    let mut b = Board::new(Duration::from_secs(5));
    b.add(&a);
    for e in events {
        b.apply(e);
    }
    if let Some(h) = prior_close {
        assert!(b.set_prior_close(&a.instrument, "iex", Some(h)));
        let p = &b.row(&a.instrument).unwrap().prior_close();
        assert!(matches!(p, PriorClose::Known { .. }), "{p:?}");
    }
    b
}

fn row_of(b: &Board) -> &Row {
    b.row(&aapl().instrument).unwrap()
}

/// The prior close `entry`'s row holds after a call to set one from `history` on
/// `live_feed`.
fn resolved(entry: &InstrumentEntry, live_feed: &str, history: Option<HistoryClose>) -> PriorClose {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(entry);
    b.set_prior_close(&entry.instrument, live_feed, history);
    b.row(&entry.instrument).unwrap().prior_close().clone()
}

#[test]
fn spread_and_mid_of_a_quote() {
    let b = board_with(
        &[quote_at(
            Price::from_raw(231_390_000_000),
            Price::from_raw(231_410_000_000),
        )],
        None,
    );
    let r = row_of(&b);
    assert_eq!(r.spread(), Some(Price::from_raw(20_000_000)));
    assert_eq!(r.mid(), Some(Price::from_raw(231_400_000_000)));
}

#[test]
fn a_zero_side_gives_no_spread_or_mid() {
    for (bid, ask) in [(px(0), px(5)), (px(5), px(0))] {
        let b = board_with(&[quote_at(bid, ask)], None);
        let r = row_of(&b);
        assert_eq!(r.spread(), None);
        assert_eq!(r.mid(), None);
    }
}

#[test]
fn a_crossed_quote_has_a_negative_spread() {
    let b = board_with(&[quote_at(px(10), px(9))], None);
    assert_eq!(row_of(&b).spread(), Some(px(-1)));
}

#[test]
fn mid_of_a_crossed_quote() {
    let b = board_with(&[quote_at(px(10), px(9))], None);
    assert_eq!(row_of(&b).mid(), Some(Price::from_raw(9_500_000_000)));
}

#[test]
fn change_and_change_pct_from_the_prior_close() {
    let b = board_with(&[trade_at(px(210))], Some(prior(px(200))));
    let r = row_of(&b);
    assert_eq!(r.change(), Some(px(10)));
    assert_eq!(r.change_pct().map(PercentNanos::raw), Some(5_000_000_000));

    let b = board_with(&[trade_at(px(190))], Some(prior(px(200))));
    assert_eq!(
        row_of(&b).change_pct().map(PercentNanos::raw),
        Some(-5_000_000_000)
    );
}

#[test]
fn change_pct_truncates_toward_zero() {
    let b = board_with(&[trade_at(px(301))], Some(prior(px(300))));
    assert_eq!(
        row_of(&b).change_pct().map(PercentNanos::raw),
        Some(333_333_333)
    );
}

#[test]
fn a_zero_prior_close_gives_no_percentage() {
    let b = board_with(&[trade_at(px(5))], Some(prior(px(0))));
    let r = row_of(&b);
    assert_eq!(r.change_pct(), None);
    assert_eq!(r.change(), Some(px(5)));
}

#[test]
fn negative_prices_change() {
    let b = board_with(&[trade_at(px(-5))], Some(prior(px(-4))));
    assert_eq!(row_of(&b).change(), Some(px(-1)));
}

#[test]
fn change_pct_has_the_sign_of_change_for_a_negative_prior_close() {
    let b = board_with(&[trade_at(px(-5))], Some(prior(px(-4))));
    assert_eq!(
        row_of(&b).change_pct().map(PercentNanos::raw),
        Some(-25_000_000_000)
    );
}

#[test]
fn a_change_too_small_to_show_as_a_percentage_is_zero() {
    let close = Price::from_raw(1_000_000_000_000);
    let last = Price::from_raw(1_000_000_000_001);
    let b = board_with(&[trade_at(last)], Some(prior(close)));
    let r = row_of(&b);
    assert_eq!(r.change(), Some(Price::from_raw(1)));
    assert_eq!(r.change_pct().map(PercentNanos::raw), Some(0));
}

#[test]
fn change_is_none_when_it_does_not_fit() {
    let b = board_with(
        &[trade_at(Price::from_raw(i64::MAX))],
        Some(prior(Price::from_raw(i64::MIN))),
    );
    let r = row_of(&b);
    assert_eq!(r.change(), None);
    assert_eq!(r.change_pct().map(PercentNanos::raw), Some(199_999_999_999));
}

#[test]
fn an_unknown_or_unavailable_prior_close_gives_no_change() {
    let a = aapl();
    for set in [false, true] {
        let mut b = board_with(&[trade_at(px(210))], None);
        if set {
            assert!(b.set_prior_close(&a.instrument, "iex", None));
        }
        let r = row_of(&b);
        assert_eq!(r.change(), None);
        assert_eq!(r.change_pct(), None);
    }
}

#[test]
fn change_needs_a_last_trade() {
    let b = board_with(&[], Some(prior(px(200))));
    assert_eq!(row_of(&b).change(), None);
}

#[test]
fn only_a_day_bar_sets_the_day_value() {
    let i = aapl().instrument;
    let mut b = board_with(
        &[
            stream(
                &i,
                EventKind::Bar(BarInterval::OneDay),
                up(MarketDataState::Realtime),
            ),
            bar(&i, BarInterval::OneMinute, 1),
        ],
        None,
    );
    let r = row_of(&b);
    assert!(r.day().is_none());
    assert_eq!(r.state(), RowState::AwaitingData);
    assert_eq!(r.day_range(), None);

    b.apply(&day_bar(&i, 2, 233));
    let r = row_of(&b);
    assert_eq!(r.day_range(), Some(px(5)));
    assert_eq!(r.state(), RowState::Live { stale: false });
}

#[test]
fn a_row_whose_class_rules_out_a_prior_close_has_its_reason_once_added() {
    let bare = entry("alpaca", "MSFT");
    let mut added = Board::new(Duration::from_secs(5));
    for e in [aapl(), btc(), bare.clone()] {
        assert!(added.add(&e));
    }

    let mut watched = Board::new(Duration::from_secs(5));
    let next = [aapl().instrument, btc().instrument, bare.instrument.clone()];
    let _ = watched.watch(&next, |i| {
        [aapl(), btc()]
            .into_iter()
            .find(|e| e.instrument == *i)
            .map_or_else(InstrumentMetadata::default, |e| e.metadata)
    });

    for mut b in [added, watched] {
        let priors: Vec<PriorClose> = b
            .snapshot(Timestamp(0))
            .iter()
            .map(|r| r.prior_close().clone())
            .collect();
        assert_eq!(
            priors,
            [
                PriorClose::Unknown,
                PriorClose::Unavailable(ChangeUnavailable::NoSessionClose),
                PriorClose::Unavailable(ChangeUnavailable::NoAssetClass),
            ]
        );
    }
}

#[test]
fn set_prior_close_on_a_missing_row_is_false() {
    let mut b = Board::new(Duration::from_secs(5));
    assert!(!b.set_prior_close(&aapl().instrument, "iex", Some(prior(px(200)))));
}

#[test]
fn set_prior_close_gives_the_history_close_when_the_feeds_match() {
    let h = HistoryClose::new(px(200), Timestamp(42), Adjustment::All, "iex");
    let PriorClose::Known {
        close,
        bar_ts,
        adjustment,
        ..
    } = resolved(&aapl(), "iex", Some(h))
    else {
        panic!("not known");
    };
    assert_eq!(close, px(200));
    assert_eq!(bar_ts, Timestamp(42));
    assert_eq!(adjustment, Adjustment::All);
}

#[test]
fn a_crypto_row_gets_no_session_close_whatever_the_history() {
    for history in [None, Some(history(px(1), "x")), Some(history(px(1), "sip"))] {
        assert_eq!(
            resolved(&btc(), "x", history),
            PriorClose::Unavailable(ChangeUnavailable::NoSessionClose)
        );
    }
}

#[test]
fn a_row_with_no_catalog_asset_class_gets_no_asset_class_whatever_the_history() {
    let bare = entry("alpaca", "AAPL");
    for history in [None, Some(prior(px(200))), Some(history(px(200), "sip"))] {
        assert_eq!(
            resolved(&bare, "iex", history),
            PriorClose::Unavailable(ChangeUnavailable::NoAssetClass)
        );
    }

    let i: &Instrument = &bare.instrument;
    let mut b = Board::new(Duration::from_secs(5));
    b.add(&bare);
    b.apply(&trade(i, 1, 210));
    assert!(!b.set_prior_close(i, "iex", Some(prior(px(200)))));
    assert_eq!(b.row(i).unwrap().change(), None);
}

#[test]
fn set_prior_close_checks_each_row_against_its_own_asset_class() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(&aapl());
    b.add(&btc());
    assert!(b.set_prior_close(&aapl().instrument, "iex", Some(prior(px(200)))));
    assert!(!b.set_prior_close(&btc().instrument, "iex", Some(prior(px(200)))));
    assert!(matches!(row_of(&b).prior_close(), PriorClose::Known { .. }));
    assert_eq!(
        b.row(&btc().instrument).unwrap().prior_close(),
        &PriorClose::Unavailable(ChangeUnavailable::NoSessionClose)
    );
}

#[test]
fn set_prior_close_gives_no_history_without_a_history_close() {
    assert_eq!(
        resolved(&aapl(), "iex", None),
        PriorClose::Unavailable(ChangeUnavailable::NoHistory)
    );
}

#[test]
fn set_prior_close_gives_feed_mismatch_when_the_feeds_differ() {
    for feed in ["sip", "IEX"] {
        assert_eq!(
            resolved(&aapl(), "iex", Some(history(px(1), feed))),
            PriorClose::Unavailable(ChangeUnavailable::FeedMismatch)
        );
    }
}

#[test]
fn set_prior_close_replaces_an_earlier_prior_close() {
    let mut b = board_with(&[trade_at(px(210))], Some(prior(px(200))));
    assert!(b.set_prior_close(&aapl().instrument, "iex", None));
    assert_eq!(
        row_of(&b).prior_close(),
        &PriorClose::Unavailable(ChangeUnavailable::NoHistory)
    );
    assert_eq!(row_of(&b).change(), None);
}

#[test]
fn set_prior_close_leaves_an_awaiting_data_row_awaiting_data() {
    let b = board_with(&[], Some(prior(px(200))));
    assert_eq!(row_of(&b).state(), RowState::AwaitingData);
}

#[test]
fn percent_nanos_displays_as_exact_decimal_text() {
    // A prior close of 100 makes the percentage read as the price change.
    for (last, text) in [
        (px(105), "5"),
        (Price::from_raw(98_765_500_000), "-1.2345"),
        (px(100), "0"),
    ] {
        let b = board_with(&[trade_at(last)], Some(prior(px(100))));
        let pct = row_of(&b).change_pct().unwrap();
        assert_eq!(pct.to_string(), text);
    }
}
