use std::time::Duration;

use datamancer_board::{
    Board, ChangeUnavailable, HistoryClose, PercentNanos, PriorClose, RowState,
};
use datamancer_core::{
    Adjustment, AssetClass, Bar, BarInterval, Instrument, MarketEvent, Price, ProviderId, Quantity,
    Quote, Seq, Timestamp, Trade,
};

fn aapl() -> Instrument {
    Instrument::new(
        ProviderId::from_static("alpaca"),
        AssetClass::Equity,
        "AAPL",
    )
}

fn px(units: i64) -> Price {
    Price::from_units(units)
}

fn trade(seq: u64, price: Price, ts: i64) -> MarketEvent {
    MarketEvent::Trade(Trade {
        price,
        size: Quantity::from_units(1),
        seq: Seq(seq),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        instrument: aapl(),
    })
}

fn quote(bid: Price, ask: Price) -> MarketEvent {
    MarketEvent::Quote(Quote {
        bid,
        bid_size: Quantity::from_units(1),
        ask,
        ask_size: Quantity::from_units(1),
        seq: Seq(1),
        source_ts: Timestamp(1),
        rx_ts: Timestamp(1),
        instrument: aapl(),
    })
}

fn bar(interval: BarInterval, seq: u64, high: Price, low: Price) -> MarketEvent {
    MarketEvent::Bar(Bar {
        instrument: aapl(),
        interval,
        source_ts: Timestamp(seq.cast_signed()),
        rx_ts: Timestamp(seq.cast_signed()),
        seq: Seq(seq),
        open: px(232),
        high,
        low,
        close: px(233),
        volume: Quantity::from_units(1000),
    })
}

fn history(close: Price, feed: &str) -> HistoryClose {
    HistoryClose {
        close,
        bar_ts: Timestamp(0),
        adjustment: Adjustment::Raw,
        feed: feed.to_owned(),
    }
}

fn btc() -> Instrument {
    Instrument::new(
        ProviderId::from_static("alpaca"),
        AssetClass::Crypto,
        "BTC/USD",
    )
}

/// A history close of `close` on the live feed `"iex"`, which the policy
/// accepts for an equity row.
fn prior(close: Price) -> HistoryClose {
    history(close, "iex")
}

/// A board with an AAPL row that has seen `events`, and, given a history
/// close, a known prior close from it on the live feed `"iex"`.
fn board_with(events: &[MarketEvent], prior_close: Option<HistoryClose>) -> Board {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    for e in events {
        b.apply(e);
    }
    if let Some(h) = prior_close {
        assert!(b.set_prior_close(&aapl(), "iex", Some(h)));
        let p = &b.row(&aapl()).unwrap().prior_close;
        assert!(matches!(p, PriorClose::Known { .. }), "{p:?}");
    }
    b
}

/// The prior close `instrument`'s row holds after setting one from
/// `history` on `live_feed`.
fn resolved(instrument: &Instrument, live_feed: &str, history: Option<HistoryClose>) -> PriorClose {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(instrument.clone());
    assert!(b.set_prior_close(instrument, live_feed, history));
    b.row(instrument).unwrap().prior_close.clone()
}

#[test]
fn spread_and_mid_of_a_quote() {
    let b = board_with(
        &[quote(
            Price::from_raw(231_390_000_000),
            Price::from_raw(231_410_000_000),
        )],
        None,
    );
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.spread(), Some(Price::from_raw(20_000_000)));
    assert_eq!(r.mid(), Some(Price::from_raw(231_400_000_000)));
}

#[test]
fn a_zero_side_gives_no_spread_or_mid() {
    for (bid, ask) in [(px(0), px(5)), (px(5), px(0))] {
        let b = board_with(&[quote(bid, ask)], None);
        let r = b.row(&aapl()).unwrap();
        assert_eq!(r.spread(), None);
        assert_eq!(r.mid(), None);
    }
}

#[test]
fn a_crossed_quote_has_a_negative_spread() {
    let b = board_with(&[quote(px(10), px(9))], None);
    assert_eq!(b.row(&aapl()).unwrap().spread(), Some(px(-1)));
}

#[test]
fn change_and_change_pct_from_the_prior_close() {
    let b = board_with(&[trade(1, px(210), 1)], Some(prior(px(200))));
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.change(), Some(px(10)));
    assert_eq!(r.change_pct(), Some(PercentNanos(5_000_000_000)));

    let b = board_with(&[trade(1, px(190), 1)], Some(prior(px(200))));
    assert_eq!(
        b.row(&aapl()).unwrap().change_pct(),
        Some(PercentNanos(-5_000_000_000))
    );
}

#[test]
fn change_pct_truncates_toward_zero() {
    let b = board_with(&[trade(1, px(301), 1)], Some(prior(px(300))));
    assert_eq!(
        b.row(&aapl()).unwrap().change_pct(),
        Some(PercentNanos(333_333_333))
    );
}

#[test]
fn a_zero_prior_close_gives_no_percentage() {
    let b = board_with(&[trade(1, px(5), 1)], Some(prior(px(0))));
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.change_pct(), None);
    assert_eq!(r.change(), Some(px(5)));
}

#[test]
fn negative_prices_change() {
    let b = board_with(&[trade(1, px(-5), 1)], Some(prior(px(-4))));
    assert_eq!(b.row(&aapl()).unwrap().change(), Some(px(-1)));
}

#[test]
fn an_unknown_or_unavailable_prior_close_gives_no_change() {
    for set in [false, true] {
        let mut b = board_with(&[trade(1, px(210), 1)], None);
        if set {
            assert!(b.set_prior_close(&aapl(), "iex", None));
        }
        let r = b.row(&aapl()).unwrap();
        assert_eq!(r.change(), None);
        assert_eq!(r.change_pct(), None);
    }
}

#[test]
fn change_needs_a_last_trade() {
    let b = board_with(&[], Some(prior(px(200))));
    assert_eq!(b.row(&aapl()).unwrap().change(), None);
}

#[test]
fn only_a_day_bar_sets_the_day_value() {
    let mut b = board_with(
        &[bar(
            BarInterval::OneMinute,
            1,
            Price::from_raw(235_600_000_000),
            Price::from_raw(230_850_000_000),
        )],
        None,
    );
    let r = b.row(&aapl()).unwrap();
    assert!(r.day.is_none());
    assert_eq!(r.state, RowState::AwaitingData);
    assert_eq!(r.day_range(), None);

    b.apply(&bar(
        BarInterval::OneDay,
        2,
        Price::from_raw(235_600_000_000),
        Price::from_raw(230_850_000_000),
    ));
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.day_range(), Some(Price::from_raw(4_750_000_000)));
    assert_eq!(r.state, RowState::Live { stale: false });
}

#[test]
fn age_is_never_negative() {
    let b = board_with(&[trade(1, px(1), 100)], None);
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.age(Timestamp(50)), Some(Duration::ZERO));
    assert_eq!(r.age(Timestamp(130)), Some(Duration::from_nanos(30)));
}

#[test]
fn age_saturates_at_the_largest_i64_of_nanoseconds() {
    let b = board_with(&[trade(1, px(1), i64::MIN)], None);
    assert_eq!(
        b.row(&aapl()).unwrap().age(Timestamp(i64::MAX)),
        Some(Duration::from_nanos(i64::MAX.cast_unsigned()))
    );
}

#[test]
fn age_uses_the_newest_source_ts_and_none_without_values() {
    let mut b = board_with(&[], None);
    assert_eq!(b.row(&aapl()).unwrap().age(Timestamp(10)), None);
    b.apply(&trade(1, px(1), 100));
    b.apply(&bar(BarInterval::OneDay, 2, px(2), px(1)));
    assert_eq!(
        b.row(&aapl()).unwrap().age(Timestamp(110)),
        Some(Duration::from_nanos(10))
    );
}

#[test]
fn set_prior_close_on_a_missing_row_is_false() {
    let mut b = Board::new(Duration::from_secs(5));
    assert!(!b.set_prior_close(&aapl(), "iex", Some(prior(px(200)))));
}

#[test]
fn set_prior_close_gives_the_history_close_when_the_feeds_match() {
    let h = HistoryClose {
        close: px(200),
        bar_ts: Timestamp(42),
        adjustment: Adjustment::All,
        feed: "iex".to_owned(),
    };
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
fn set_prior_close_checks_each_row_against_its_own_asset_class() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.add(btc());
    for i in [aapl(), btc()] {
        assert!(b.set_prior_close(&i, "iex", Some(prior(px(200)))));
    }
    assert!(matches!(
        b.row(&aapl()).unwrap().prior_close,
        PriorClose::Known { .. }
    ));
    assert_eq!(
        b.row(&btc()).unwrap().prior_close,
        PriorClose::Unavailable(ChangeUnavailable::NoSessionClose)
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
    assert_eq!(
        resolved(&aapl(), "iex", Some(history(px(1), "sip"))),
        PriorClose::Unavailable(ChangeUnavailable::FeedMismatch)
    );
    assert_eq!(
        resolved(&aapl(), "iex", Some(history(px(1), "IEX"))),
        PriorClose::Unavailable(ChangeUnavailable::FeedMismatch)
    );
}

#[test]
fn set_prior_close_replaces_an_earlier_prior_close() {
    let mut b = board_with(&[trade(1, px(210), 1)], Some(prior(px(200))));
    assert!(b.set_prior_close(&aapl(), "iex", None));
    assert_eq!(
        b.row(&aapl()).unwrap().prior_close,
        PriorClose::Unavailable(ChangeUnavailable::NoHistory)
    );
    assert_eq!(b.row(&aapl()).unwrap().change(), None);
}

#[test]
fn change_pct_has_the_sign_of_change_for_a_negative_prior_close() {
    let b = board_with(&[trade(1, px(-5), 1)], Some(prior(px(-4))));
    assert_eq!(
        b.row(&aapl()).unwrap().change_pct(),
        Some(PercentNanos(-25_000_000_000))
    );
}

#[test]
fn a_change_too_small_to_show_as_a_percentage_is_zero() {
    let close = Price::from_raw(1_000_000_000_000);
    let last = Price::from_raw(1_000_000_000_001);
    let b = board_with(&[trade(1, last, 1)], Some(prior(close)));
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.change(), Some(Price::from_raw(1)));
    assert_eq!(r.change_pct(), Some(PercentNanos(0)));
}

#[test]
fn set_prior_close_leaves_an_awaiting_data_row_awaiting_data() {
    let b = board_with(&[], Some(prior(px(200))));
    assert_eq!(b.row(&aapl()).unwrap().state, RowState::AwaitingData);
}

#[test]
fn mid_of_a_crossed_quote() {
    let b = board_with(&[quote(px(10), px(9))], None);
    assert_eq!(
        b.row(&aapl()).unwrap().mid(),
        Some(Price::from_raw(9_500_000_000))
    );
}

#[test]
fn change_is_none_when_it_does_not_fit() {
    let b = board_with(
        &[trade(1, Price::from_raw(i64::MAX), 1)],
        Some(prior(Price::from_raw(i64::MIN))),
    );
    let r = b.row(&aapl()).unwrap();
    assert_eq!(r.change(), None);
    assert_eq!(r.change_pct(), Some(PercentNanos(199_999_999_999)));
}

#[test]
fn age_with_only_a_quote() {
    let b = board_with(&[quote(px(10), px(11))], None);
    assert_eq!(
        b.row(&aapl()).unwrap().age(Timestamp(11)),
        Some(Duration::from_nanos(10))
    );
}
