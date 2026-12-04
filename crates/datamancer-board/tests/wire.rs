mod common;

use std::time::Duration;

use common::control;
use datamancer_board::{
    Board, ChangeUnavailable, DataKind, HistoryClose, PriorClose, Row, RowState, WireDelta,
    WireState, decimal, row_key, wire_delta, wire_row,
};
use datamancer_core::{
    Adjustment, AssetClass, Bar, BarInterval, Control, ControlKind, DisconnectCause, EventKind,
    GapSpan, Instrument, MarketDataState, MarketEvent, Price, ProviderId, Quantity, Seq, Timestamp,
    Trade,
};
use serde_json::Value;

fn aapl() -> Instrument {
    Instrument::new(
        ProviderId::from_static("alpaca"),
        AssetClass::Equity,
        "AAPL",
    )
}

fn trade(units: i64, ts: i64) -> MarketEvent {
    MarketEvent::Trade(Trade {
        price: Price::from_units(units),
        size: Quantity::from_units(1),
        seq: Seq(1),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        instrument: aapl(),
    })
}

fn day_bar(volume: Quantity) -> MarketEvent {
    MarketEvent::Bar(Bar {
        instrument: aapl(),
        interval: BarInterval::OneDay,
        source_ts: Timestamp(5),
        rx_ts: Timestamp(5),
        seq: Seq(1),
        open: Price::from_units(1),
        high: Price::from_units(2),
        low: Price::from_units(1),
        close: Price::from_units(2),
        volume,
    })
}

/// A board with an AAPL row and a staleness limit of 10ns.
fn board() -> Board {
    let mut b = Board::new(Duration::from_nanos(10));
    b.add(aapl());
    b
}

/// The AAPL row as the page receives it, looked at `now`.
fn json(b: &mut Board, now: i64) -> Value {
    let rows = b.snapshot(Timestamp(now));
    let row = rows.iter().find(|r| r.instrument == aapl()).unwrap();
    serde_json::to_value(wire_row(row)).unwrap()
}

#[test]
fn volume_serialises_as_a_string() {
    let mut b = board();
    b.apply(&day_bar(Quantity::from_units(61_400_000)));
    assert_eq!(json(&mut b, 5)["volume"], Value::String("61400000".into()));
}

#[test]
fn decimal_trims_and_signs() {
    assert_eq!(decimal(231_400_000_000), "231.4");
    assert_eq!(decimal(20_000_000), "0.02");
    assert_eq!(decimal(-1_000_000_000), "-1");
    assert_eq!(decimal(0), "0");
    assert_eq!(decimal(-5), "-0.000000005");
}

#[test]
fn change_pct_is_exact() {
    let mut b = board();
    b.apply(&trade(301, 1));
    assert!(b.set_prior_close(
        &aapl(),
        "sip",
        Some(HistoryClose {
            close: Price::from_units(300),
            bar_ts: Timestamp(0),
            adjustment: Adjustment::All,
            feed: "sip".to_owned(),
        }),
    ));
    let j = json(&mut b, 1);
    assert_eq!(j["changePct"], "0.333333333");
    assert_eq!(j["change"], "1");
    assert_eq!(j["priorClose"], "300");
    assert_eq!(j["priorCloseAdjustment"], "all");
    assert_eq!(j["lastTs"], "1");
}

#[test]
fn old_live_row_is_stale_and_refused_row_carries_its_message() {
    let mut b = board();
    b.apply(&trade(1, 10));
    assert_eq!(json(&mut b, 20)["state"], "live");
    assert_eq!(json(&mut b, 21)["state"], "stale");
    b.refuse(&aapl(), DataKind::Trade, "no entitlement".into());
    let j = json(&mut b, 21);
    assert_eq!(j["state"], "refused");
    assert_eq!(j["stateDetail"], "no entitlement");
}

#[test]
fn a_row_with_no_data_has_every_value_key_as_null() {
    let j = json(&mut board(), 0);
    for k in [
        "last",
        "lastSize",
        "bid",
        "bidSize",
        "ask",
        "askSize",
        "open",
        "high",
        "low",
        "close",
        "volume",
        "priorClose",
        "spread",
        "mid",
        "change",
        "changePct",
        "dayRange",
        "priorCloseAdjustment",
        "changeUnavailable",
        "lastTs",
        "quoteTs",
        "dayTs",
        "stateDetail",
    ] {
        assert_eq!(j.get(k), Some(&Value::Null), "{k}");
    }
    assert_eq!(j["state"], "awaiting_data");
}

#[test]
fn key_names_provider_class_and_symbol() {
    assert_eq!(row_key(&aapl()), "alpaca|equity|AAPL");
    assert_eq!(json(&mut board(), 0)["key"], "alpaca|equity|AAPL");
}

#[test]
fn a_separator_or_escape_in_a_part_never_makes_two_keys_equal() {
    let piped = Instrument::new(
        ProviderId::from_static("a"),
        AssetClass::Equity,
        "b|equity|c",
    );
    let crafted = Instrument::new(
        ProviderId::from_static("a|equity|b"),
        AssetClass::Equity,
        "c",
    );
    assert_ne!(row_key(&piped), row_key(&crafted));
    assert_eq!(row_key(&piped), r"a|equity|b\|equity\|c");
    assert_eq!(row_key(&crafted), r"a\|equity\|b|equity|c");

    let slash = Instrument::new(ProviderId::from_static("a"), AssetClass::Equity, r"x\");
    let slash_pipe = Instrument::new(ProviderId::from_static("a"), AssetClass::Equity, r"x\|");
    let pipe = Instrument::new(ProviderId::from_static("a"), AssetClass::Equity, "x|");
    assert_eq!(row_key(&slash), r"a|equity|x\\");
    assert_eq!(row_key(&slash_pipe), r"a|equity|x\\\|");
    assert_eq!(row_key(&pipe), r"a|equity|x\|");
    assert_ne!(row_key(&slash_pipe), row_key(&pipe));
    assert_ne!(row_key(&slash), row_key(&pipe));
}

#[test]
fn unknown_prior_close_has_no_price_or_adjustment() {
    let j = json(&mut board(), 0);
    assert_eq!(j["priorClose"], Value::Null);
    assert_eq!(j["priorCloseAdjustment"], Value::Null);
}

#[test]
fn wire_delta_carries_changed_rows_and_removed_keys() {
    let mut b = board();
    let msft = Instrument::new(
        ProviderId::from_static("alpaca"),
        AssetClass::Equity,
        "MSFT",
    );
    b.add(msft.clone());
    let _ = b.take_delta(Timestamp(1));
    b.apply(&trade(1, 1));
    b.remove(&msft);
    let d: WireDelta = wire_delta(&b.take_delta(Timestamp(1)));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(d.changed[0].key, "alpaca|equity|AAPL");
    assert_eq!(d.removed, vec!["alpaca|equity|MSFT".to_string()]);
    let j = serde_json::to_value(&d).unwrap();
    assert_eq!(j["noticesChanged"], false);
}

fn trade_seq(seq: u64, ts: i64) -> MarketEvent {
    MarketEvent::Trade(Trade {
        price: Price::from_units(1),
        size: Quantity::from_units(1),
        seq: Seq(seq),
        source_ts: Timestamp(ts),
        rx_ts: Timestamp(ts),
        instrument: aapl(),
    })
}

fn is_stale(r: &Row) -> bool {
    matches!(r.state, RowState::Live { stale: true })
}

fn states(d: &WireDelta) -> Vec<(String, WireState)> {
    d.changed.iter().map(|r| (r.key.clone(), r.state)).collect()
}

#[test]
fn take_delta_marks_a_row_that_goes_stale_and_again_when_it_is_fresh() {
    let key = "alpaca|equity|AAPL".to_string();
    let mut b = board();
    b.apply(&trade_seq(1, 10));
    let _ = b.take_delta(Timestamp(10));

    let d = wire_delta(&b.take_delta(Timestamp(100)));
    assert_eq!(states(&d), vec![(key.clone(), WireState::Stale)]);

    assert!(b.take_delta(Timestamp(100)).is_empty());

    b.apply(&trade_seq(2, 100));
    let d = wire_delta(&b.take_delta(Timestamp(100)));
    assert_eq!(states(&d), vec![(key, WireState::Live)]);
}

#[test]
fn a_look_changes_only_the_stale_flag() {
    let mut b = board();
    b.apply(&trade_seq(1, 10));
    let mut before = b.snapshot(Timestamp(10));
    assert_eq!(before[0].state, RowState::Live { stale: false });
    let after = b.take_delta(Timestamp(100)).changed;
    assert!(is_stale(&after[0]));
    before[0].state = RowState::Live { stale: true };
    assert_eq!(after, before);
}

#[test]
fn snapshot_decides_staleness_and_leaves_the_row_for_the_next_delta() {
    let mut b = board();
    b.apply(&trade_seq(1, 10));
    let _ = b.take_delta(Timestamp(10));
    assert!(is_stale(&b.snapshot(Timestamp(100))[0]));
    assert!(is_stale(b.row(&aapl()).unwrap()));
    let d = b.take_delta(Timestamp(100));
    assert_eq!(d.changed.len(), 1);
    assert!(is_stale(&d.changed[0]));
}

#[test]
fn a_removed_row_leaves_no_stale_record() {
    let mut b = board();
    b.apply(&trade_seq(1, 10));
    let _ = b.take_delta(Timestamp(100));
    b.remove(&aapl());
    b.add(aapl());
    b.apply(&trade_seq(1, 10));
    assert!(!is_stale(b.row(&aapl()).unwrap()));
    let _ = b.take_delta(Timestamp(10));
    let d = wire_delta(&b.take_delta(Timestamp(100)));
    assert_eq!(
        states(&d),
        vec![("alpaca|equity|AAPL".to_string(), WireState::Stale)]
    );
}

#[test]
fn a_zero_limit_makes_a_live_row_stale_once_its_age_is_above_zero() {
    let mut b = Board::new(Duration::ZERO);
    b.add(aapl());
    b.apply(&trade_seq(1, 10));
    assert_eq!(json(&mut b, 10)["state"], "live");
    assert_eq!(json(&mut b, 11)["state"], "stale");
}

#[test]
fn a_limit_too_long_for_nanoseconds_never_goes_stale() {
    let mut b = Board::new(Duration::MAX);
    b.add(aapl());
    b.apply(&trade_seq(1, i64::MIN));
    assert_eq!(json(&mut b, i64::MAX)["state"], "live");
}

fn ctl(kind: ControlKind) -> MarketEvent {
    MarketEvent::Control(Control {
        source_ts: Timestamp(1),
        rx_ts: Timestamp(1),
        seq: Seq(1),
        kind,
    })
}

fn disconnect(cause: DisconnectCause) -> MarketEvent {
    ctl(ControlKind::ProviderDisconnected {
        provider: "alpaca".into(),
        reason: "down".into(),
        cause,
    })
}

/// Every `state` and `stateDetail` value the page can receive. Each row has a
/// trade at time 1 and is read at time 1000 with a limit of 10, so it is old;
/// only the `Live` row reads `"stale"`.
#[test]
fn every_state_and_state_detail() {
    let gap = ctl(ControlKind::Gap {
        provider: "alpaca".into(),
        instrument: aapl(),
        span: GapSpan {
            from_source_ts: Timestamp(1),
            to_source_ts: Timestamp(2),
        },
    });
    let cases: Vec<(Vec<MarketEvent>, &str, Option<&str>)> = vec![
        (vec![], "awaiting_data", None),
        (vec![trade(1, 1)], "stale", None),
        (vec![trade(1, 1), gap], "gapped", None),
        (
            vec![trade(1, 1), disconnect(DisconnectCause::Error)],
            "disconnected",
            Some("error"),
        ),
        (
            vec![trade(1, 1), disconnect(DisconnectCause::Unauthenticated)],
            "disconnected",
            Some("unauthenticated"),
        ),
        (
            vec![
                trade(1, 1),
                disconnect(DisconnectCause::CompanionUnreachable),
            ],
            "disconnected",
            Some("companion_unreachable"),
        ),
        (
            vec![trade(1, 1), disconnect(DisconnectCause::Disabled)],
            "disconnected",
            Some("disabled"),
        ),
        (
            vec![
                trade(1, 1),
                ctl(ControlKind::subscription_error(
                    "alpaca",
                    aapl(),
                    EventKind::Quote,
                    "not entitled",
                )),
            ],
            "refused",
            Some("not entitled"),
        ),
    ];
    for (events, state, detail) in cases {
        let mut b = board();
        for e in &events {
            b.apply(e);
        }
        let j = json(&mut b, 1_000);
        assert_eq!(j["state"], state, "{events:?}");
        assert_eq!(j["stateDetail"].as_str(), detail, "{events:?}");
    }
    let mut b = board();
    b.apply(&trade(1, 1));
    assert_eq!(json(&mut b, 11)["state"], "live");
}

#[test]
fn every_change_unavailable_reason() {
    let btc = Instrument::new(
        ProviderId::from_static("alpaca"),
        AssetClass::Crypto,
        "BTC/USD",
    );
    let history = |feed: &str| {
        Some(HistoryClose {
            close: Price::from_units(1),
            bar_ts: Timestamp(0),
            adjustment: Adjustment::Raw,
            feed: feed.to_owned(),
        })
    };
    for (instrument, history, reason, name) in [
        (
            btc,
            history("sip"),
            ChangeUnavailable::NoSessionClose,
            "no_session_close",
        ),
        (
            aapl(),
            history("iex"),
            ChangeUnavailable::FeedMismatch,
            "feed_mismatch",
        ),
        (aapl(), None, ChangeUnavailable::NoHistory, "no_history"),
    ] {
        let mut b = Board::new(Duration::from_nanos(10));
        b.add(instrument.clone());
        assert!(b.set_prior_close(&instrument, "sip", history));
        let row = b.row(&instrument).unwrap();
        assert_eq!(row.prior_close, PriorClose::Unavailable(reason));
        let j = serde_json::to_value(wire_row(row)).unwrap();
        assert_eq!(j["changeUnavailable"], name);
        assert_eq!(j["priorClose"], Value::Null);
    }
}

#[test]
fn day_bar_fields() {
    let mut b = board();
    b.apply(&day_bar(Quantity::from_raw(1_500_000_000)));
    let j = json(&mut b, 5);
    assert_eq!(j["open"], "1");
    assert_eq!(j["high"], "2");
    assert_eq!(j["low"], "1");
    assert_eq!(j["close"], "2");
    assert_eq!(j["volume"], "1.5");
    assert_eq!(j["dayTs"], "5");
    assert_eq!(j["dayRange"], "1");
}

#[test]
fn notices_changed_is_carried() {
    let mut b = board();
    let _ = b.take_delta(Timestamp(0));
    b.apply(&ctl(ControlKind::fanout_error("alpaca", "limit")));
    let j = serde_json::to_value(wire_delta(&b.take_delta(Timestamp(1)))).unwrap();
    assert_eq!(j["noticesChanged"], true);
    assert_eq!(j["changed"], Value::Array(vec![]));
}

#[test]
fn decimal_at_the_edges() {
    assert_eq!(
        decimal(i128::MIN),
        "-170141183460469231731687303715.884105728"
    );
    assert_eq!(
        decimal(i128::MAX),
        "170141183460469231731687303715.884105727"
    );
    assert_eq!(decimal(123_456_789), "0.123456789");
    assert_eq!(decimal(1_000_000_001), "1.000000001");
    assert_eq!(decimal(-1_500_000_000), "-1.5");
}

fn told(kind: EventKind, state: MarketDataState) -> MarketEvent {
    control(
        ControlKind::MarketDataState {
            instrument: aapl(),
            kind,
            state,
        },
        2,
    )
}

#[test]
fn a_new_row_sends_unknown_data_states() {
    let mut b = board();
    let j = json(&mut b, 0);
    assert_eq!(j["tradeDataState"], "unknown");
    assert_eq!(j["quoteDataState"], "unknown");
    assert_eq!(j["dayDataState"], "unknown");
}

#[test]
fn each_data_state_is_sent_by_its_snake_case_name_on_its_kind() {
    use MarketDataState as S;
    for (state, name) in [
        (S::Realtime, "realtime"),
        (S::Delayed, "delayed"),
        (S::Frozen, "frozen"),
        (S::DelayedFrozen, "delayed_frozen"),
        (S::Unknown, "unknown"),
    ] {
        let mut b = board();
        b.apply(&told(EventKind::Trade, state));
        b.apply(&told(EventKind::Quote, S::Realtime));
        b.apply(&told(EventKind::Bar(BarInterval::OneDay), S::Frozen));
        let j = json(&mut b, 0);
        assert_eq!(j["tradeDataState"], name);
        assert_eq!(j["quoteDataState"], "realtime");
        assert_eq!(j["dayDataState"], "frozen");
    }
}
