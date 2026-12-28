mod common;

use std::time::Duration;

use common::{crypto, day_bar, down, entry, equity, gap, health, quote, stream, trade, up};
use datamancer_board::{
    Board, ChangeUnavailable, DataKind, HistoryClose, PriorClose, WireDelta, wire_delta,
    wire_provider, wire_row,
};
use datamancer_core::{
    Adjustment, DisconnectCause, DownCause, EventKind, Instrument, InstrumentEntry,
    MarketDataState, MarketEvent, Price, ProviderState, Quantity, SubscriptionState, Timestamp,
};
use serde_json::{Value, json};

fn aapl() -> Instrument {
    equity("alpaca", "AAPL").instrument
}

/// A board with a row for `entry` and a staleness limit of 10ns.
fn board_of(entry: &InstrumentEntry) -> Board {
    let mut b = Board::new(Duration::from_nanos(10));
    b.add(entry);
    b
}

/// A board with an AAPL equity row.
fn board() -> Board {
    board_of(&equity("alpaca", "AAPL"))
}

/// The board's first row as the page receives it, looked at `now`.
fn wired(b: &mut Board, now: i64) -> Value {
    serde_json::to_value(wire_row(&b.snapshot(Timestamp(now))[0])).unwrap()
}

/// A trade of AAPL at time 1 at the price `raw`.
fn priced(raw: i64) -> MarketEvent {
    let MarketEvent::Trade(mut t) = trade(&aapl(), 1, 1) else {
        unreachable!("a trade");
    };
    t.price = Price::from_raw(raw);
    MarketEvent::Trade(t)
}

/// A day bar of AAPL at time 5 closing at ten units, with `volume`.
fn bar_of_volume(volume: Quantity) -> MarketEvent {
    let MarketEvent::Bar(mut b) = day_bar(&aapl(), 5, 10) else {
        unreachable!("a bar");
    };
    b.volume = volume;
    MarketEvent::Bar(b)
}

fn history(close: i64, feed: &str) -> HistoryClose {
    HistoryClose::new(
        Price::from_units(close),
        Timestamp(0),
        Adjustment::All,
        feed,
    )
}

#[test]
fn volume_serialises_as_a_string() {
    let mut b = board();
    b.apply(&bar_of_volume(Quantity::from_units(61_400_000)));
    assert_eq!(wired(&mut b, 5)["volume"], "61400000");
    b.apply(&bar_of_volume(Quantity::from_raw(1_500_000_000)));
    assert_eq!(wired(&mut b, 5)["volume"], "1.5");
}

#[test]
fn prices_are_core_decimal_text() {
    for (raw, text) in [
        (231_400_000_000, "231.4"),
        (20_000_000, "0.02"),
        (-1_000_000_000, "-1"),
        (0, "0"),
    ] {
        let mut b = board();
        b.apply(&priced(raw));
        assert_eq!(wired(&mut b, 1)["last"], text, "{raw}");
    }
}

#[test]
fn trade_and_quote_fields() {
    let mut b = board();
    b.apply(&trade(&aapl(), 1, 300));
    b.apply(&quote(&aapl(), 2, 299));
    let j = wired(&mut b, 2);
    for (key, text) in [
        ("provider", "alpaca"),
        ("symbol", "AAPL"),
        ("last", "300"),
        ("lastSize", "100"),
        ("bid", "299"),
        ("bidSize", "10"),
        ("ask", "300"),
        ("askSize", "20"),
        ("spread", "1"),
        ("mid", "299.5"),
        ("lastTs", "1"),
        ("quoteTs", "2"),
    ] {
        assert_eq!(j[key], text, "{key}");
    }
}

#[test]
fn change_pct_is_exact() {
    let mut b = board();
    b.apply(&trade(&aapl(), 1, 301));
    assert!(b.set_prior_close(&aapl(), "sip", Some(history(300, "sip"))));
    let j = wired(&mut b, 1);
    assert_eq!(j["changePct"], "0.333333333");
    assert_eq!(j["change"], "1");
    assert_eq!(j["priorClose"], "300");
    assert_eq!(j["priorCloseAdjustment"], "all");
}

#[test]
fn a_row_with_no_data_has_every_value_key_as_null() {
    let j = wired(&mut board(), 0);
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
        "tradeState",
        "quoteState",
        "dayState",
        "tradeReading",
        "quoteReading",
        "dayReading",
        "tradeRefusal",
        "quoteRefusal",
        "dayRefusal",
        "stateDetail",
    ] {
        assert_eq!(j.get(k), Some(&Value::Null), "{k}");
    }
    assert_eq!(j["state"], "awaiting_data");
}

#[test]
fn unknown_prior_close_has_no_price_or_adjustment() {
    let j = wired(&mut board(), 0);
    assert_eq!(j["priorClose"], Value::Null);
    assert_eq!(j["priorCloseAdjustment"], Value::Null);
}

#[test]
fn the_key_is_the_instrument_key_and_asset_class_is_nullable() {
    let j = wired(&mut board(), 0);
    assert_eq!(j["key"], "alpaca:AAPL");
    assert_eq!(j["assetClass"], "equity");
    let j = wired(&mut board_of(&entry("alpaca", "AAPL")), 0);
    assert_eq!(j["key"], "alpaca:AAPL");
    assert_eq!(j["assetClass"], Value::Null);
}

#[test]
fn a_key_with_a_colon_in_the_symbol_round_trips() {
    let spy = entry("databento", "XNAS.ITCH:SPY");
    let mut b = board_of(&spy);
    let key = wire_delta(&b.take_delta(Timestamp(0))).changed[0]
        .key
        .clone();
    assert_eq!(key, "databento:XNAS.ITCH:SPY");
    assert_eq!(Instrument::from_key(&key).unwrap(), spy.instrument);

    b.remove(&spy.instrument);
    let removed = wire_delta(&b.take_delta(Timestamp(0))).removed;
    assert_eq!(removed, [key]);
    assert_eq!(Instrument::from_key(&removed[0]).unwrap(), spy.instrument);
}

#[test]
fn wire_delta_carries_changed_rows_and_removed_keys() {
    let mut b = board();
    let msft = equity("alpaca", "MSFT");
    b.add(&msft);
    let _ = b.take_delta(Timestamp(1));
    b.apply(&trade(&aapl(), 1, 1));
    b.remove(&msft.instrument);
    let d: WireDelta = wire_delta(&b.take_delta(Timestamp(1)));
    assert_eq!(d.changed.len(), 1);
    assert_eq!(d.changed[0].key, "alpaca:AAPL");
    assert_eq!(d.removed, ["alpaca:MSFT"]);
}

/// Every `state` and `stateDetail` value the page can receive, with a
/// staleness limit of 10 and any trade at time 1.
#[test]
fn every_state_and_state_detail() {
    let i = aapl();
    let told = |state| stream(&i, EventKind::Trade, state);
    let live = || vec![told(up(MarketDataState::Realtime)), trade(&i, 1, 1)];
    let went = |cause| {
        let mut events = live();
        events.push(told(down(cause)));
        events
    };
    let provider = |cause| went(DownCause::Provider(cause));
    let mut gapped = live();
    gapped.push(gap(&i, EventKind::Trade));
    let mut ended = live();
    ended.push(told(SubscriptionState::Ended));

    let cases: [(Vec<MarketEvent>, i64, &str, Option<&str>); 11] = [
        (vec![], 1, "awaiting_data", None),
        (live(), 11, "live", None),
        (live(), 1_000, "stale", None),
        (gapped, 1_000, "gapped", None),
        (
            provider(DisconnectCause::Error),
            1_000,
            "down",
            Some("error"),
        ),
        (
            provider(DisconnectCause::Unauthenticated),
            1_000,
            "down",
            Some("unauthenticated"),
        ),
        (
            provider(DisconnectCause::CompanionUnreachable),
            1_000,
            "down",
            Some("companion_unreachable"),
        ),
        (
            provider(DisconnectCause::Disabled),
            1_000,
            "down",
            Some("disabled"),
        ),
        (went(DownCause::Link), 1_000, "down", Some("link")),
        (went(DownCause::Refused), 1_000, "down", Some("refused")),
        (ended, 1_000, "ended", None),
    ];
    for (events, now, state, detail) in cases {
        let mut b = board();
        for e in &events {
            b.apply(e);
        }
        let j = wired(&mut b, now);
        assert_eq!(j["state"], state, "{events:?}");
        assert_eq!(j["stateDetail"].as_str(), detail, "{events:?}");
    }
}

#[test]
fn a_refusal_text_is_the_detail_of_the_kind_that_is_down() {
    let mut b = board();
    assert!(b.refuse(&aapl(), DataKind::Quote, "no such symbol"));
    let j = wired(&mut b, 0);
    assert_eq!(j["state"], "down");
    assert_eq!(j["stateDetail"], "no such symbol");

    // The row now names the trades, which were not refused.
    b.apply(&stream(&aapl(), EventKind::Trade, down(DownCause::Link)));
    assert_eq!(wired(&mut b, 0)["stateDetail"], "link");
}

/// The page's three refusal texts, in trade, quote, day bar order.
fn refusals(j: &Value) -> [Value; 3] {
    ["tradeRefusal", "quoteRefusal", "dayRefusal"].map(|k| j[k].clone())
}

#[test]
fn each_refused_kind_carries_its_own_text_whatever_the_row_names() {
    let i = aapl();
    let mut b = board();
    b.apply(&stream(
        &i,
        EventKind::Trade,
        down(DownCause::Provider(DisconnectCause::Error)),
    ));
    assert!(b.refuse(&i, DataKind::Quote, "no quote entitlement"));
    let j = wired(&mut b, 0);
    assert_eq!(j["stateDetail"], "error");
    let expected = [Value::Null, json!("no quote entitlement"), Value::Null];
    assert_eq!(refusals(&j), expected);

    assert!(b.refuse(&i, DataKind::Trade, "no such symbol"));
    assert!(b.refuse(&i, DataKind::DayBar, "no daily bars"));
    let expected = ["no such symbol", "no quote entitlement", "no daily bars"].map(Value::from);
    assert_eq!(refusals(&wired(&mut b, 0)), expected);

    // The stream telling the kind a state ends its refusal.
    b.apply(&stream(&i, EventKind::Quote, SubscriptionState::Pending));
    assert_eq!(wired(&mut b, 0)["quoteRefusal"], Value::Null);
}

#[test]
fn each_kind_state_is_core_serde_or_null() {
    let day = EventKind::from(DataKind::DayBar);
    let mut b = board();
    b.apply(&stream(
        &aapl(),
        EventKind::Trade,
        up(MarketDataState::Realtime),
    ));
    let j = wired(&mut b, 0);
    assert_eq!(j["tradeState"], json!({"up": {"data": "realtime"}}));
    assert_eq!(j["quoteState"], Value::Null);
    assert_eq!(j["dayState"], Value::Null);

    b.apply(&stream(
        &aapl(),
        EventKind::Quote,
        down(DownCause::Provider(DisconnectCause::Error)),
    ));
    b.apply(&stream(&aapl(), day, SubscriptionState::Pending));
    let j = wired(&mut b, 0);
    assert_eq!(
        j["quoteState"],
        json!({"down": {"cause": {"provider": "error"}}})
    );
    assert_eq!(j["dayState"], "pending");

    b.apply(&stream(&aapl(), day, SubscriptionState::Ended));
    assert_eq!(wired(&mut b, 0)["dayState"], "ended");
}

#[test]
fn providers_carry_state_detail_and_notices() {
    let mut b = board();
    let _ = b.take_delta(Timestamp(0));
    let alpaca = health(
        "alpaca",
        ProviderState::Disconnected,
        Some("socket closed"),
        &[(5, "HTTP 403")],
    );
    assert!(b.provider(&alpaca));
    let expected = json!({
        "provider": "alpaca",
        "state": "disconnected",
        "detail": "socket closed",
        "notices": [{"at": "5", "text": "HTTP 403"}],
    });
    assert_eq!(
        serde_json::to_value(wire_provider(&alpaca)).unwrap(),
        expected
    );
    let j = serde_json::to_value(wire_delta(&b.take_delta(Timestamp(0)))).unwrap();
    assert_eq!(j["providers"], json!([expected]));
    assert_eq!(j["changed"], json!([]));

    let j = serde_json::to_value(wire_delta(&b.take_delta(Timestamp(0)))).unwrap();
    assert_eq!(j["providers"], json!([]));
}

#[test]
fn a_ruled_out_change_is_on_the_wire_once_the_row_is_added() {
    for (entry, name) in [
        (
            crypto("alpaca-crypto", "BTC/USD"),
            json!("no_session_close"),
        ),
        (entry("alpaca", "AAPL"), json!("no_asset_class")),
        (equity("alpaca", "AAPL"), Value::Null),
    ] {
        let mut b = board_of(&entry);
        let delta = serde_json::to_value(wire_delta(&b.take_delta(Timestamp(0)))).unwrap();
        assert_eq!(delta["changed"][0]["changeUnavailable"], name);
    }
}

#[test]
fn every_change_unavailable_reason() {
    for (entry, history, reason, name) in [
        (
            crypto("alpaca-crypto", "BTC/USD"),
            Some(history(1, "sip")),
            ChangeUnavailable::NoSessionClose,
            "no_session_close",
        ),
        (
            equity("alpaca", "AAPL"),
            Some(history(1, "iex")),
            ChangeUnavailable::FeedMismatch,
            "feed_mismatch",
        ),
        (
            equity("alpaca", "AAPL"),
            None,
            ChangeUnavailable::NoHistory,
            "no_history",
        ),
        (
            entry("alpaca", "AAPL"),
            Some(history(1, "sip")),
            ChangeUnavailable::NoAssetClass,
            "no_asset_class",
        ),
    ] {
        let mut b = board_of(&entry);
        b.set_prior_close(&entry.instrument, "sip", history);
        let row = b.row(&entry.instrument).unwrap();
        assert_eq!(row.prior_close(), &PriorClose::Unavailable(reason));
        let j = serde_json::to_value(wire_row(row)).unwrap();
        assert_eq!(j["changeUnavailable"], name);
        assert_eq!(j["priorClose"], Value::Null);
    }
}

#[test]
fn day_bar_fields() {
    let mut b = board();
    b.apply(&day_bar(&aapl(), 5, 10));
    let j = wired(&mut b, 5);
    for (key, text) in [
        ("open", "9"),
        ("high", "12"),
        ("low", "7"),
        ("close", "10"),
        ("volume", "61400"),
        ("dayTs", "5"),
        ("dayRange", "5"),
    ] {
        assert_eq!(j[key], text, "{key}");
    }
}

#[test]
fn each_kind_gap_is_its_own_flag() {
    let day = EventKind::from(DataKind::DayBar);
    let mut b = board();
    let flags = |b: &mut Board| {
        let j = wired(b, 0);
        ["tradeGapped", "quoteGapped", "dayGapped"].map(|k| j[k].clone())
    };
    assert_eq!(flags(&mut b), [false, false, false].map(Value::from));
    for (kind, expected) in [
        (EventKind::Trade, [true, false, false]),
        (EventKind::Quote, [true, true, false]),
        (day, [true, true, true]),
    ] {
        b.apply(&gap(&aapl(), kind));
        assert_eq!(flags(&mut b), expected.map(Value::from), "{kind:?}");
    }
}

#[test]
fn a_live_row_still_carries_a_gapped_kind() {
    let mut b = board();
    b.apply(&stream(
        &aapl(),
        EventKind::Trade,
        up(MarketDataState::Realtime),
    ));
    b.apply(&stream(
        &aapl(),
        EventKind::Quote,
        up(MarketDataState::Realtime),
    ));
    b.apply(&trade(&aapl(), 1, 1));
    b.apply(&gap(&aapl(), EventKind::Quote));
    let j = wired(&mut b, 1);
    assert_eq!(j["state"], "live");
    assert_eq!(j["quoteGapped"], true);
    assert_eq!(j["tradeGapped"], false);
}

#[test]
fn a_row_live_beside_a_gapped_kind_goes_stale_and_fresh_data_brings_it_back() {
    let i = aapl();
    let mut b = board();
    for kind in [EventKind::Trade, EventKind::Quote] {
        b.apply(&stream(&i, kind, up(MarketDataState::Realtime)));
    }
    b.apply(&trade(&i, 1, 1));
    b.apply(&quote(&i, 20, 1));
    b.apply(&gap(&i, EventKind::Quote));

    let j = wired(&mut b, 25);
    assert_eq!(j["state"], "stale");
    assert_eq!(j["quoteGapped"], true);

    b.apply(&trade(&i, 30, 2));
    let j = wired(&mut b, 35);
    assert_eq!(j["state"], "live");
    assert_eq!(j["quoteGapped"], true);
}

/// The page's three per-kind readings, in trade, quote, day bar order.
fn readings(j: &Value) -> [Value; 3] {
    ["tradeReading", "quoteReading", "dayReading"].map(|k| j[k].clone())
}

#[test]
fn each_kind_reading_is_its_own_state_name_or_null() {
    let i = aapl();
    let day = EventKind::from(DataKind::DayBar);
    let mut b = board();
    b.apply(&stream(&i, EventKind::Trade, up(MarketDataState::Realtime)));
    b.apply(&stream(&i, EventKind::Quote, up(MarketDataState::Realtime)));
    b.apply(&quote(&i, 1, 1));
    let expected = [json!("awaiting_data"), json!("live"), Value::Null];
    assert_eq!(readings(&wired(&mut b, 1)), expected);

    b.apply(&gap(&i, EventKind::Trade));
    b.apply(&stream(&i, day, down(DownCause::Link)));
    let expected = ["gapped", "live", "down"].map(Value::from);
    assert_eq!(readings(&wired(&mut b, 1)), expected);

    b.apply(&stream(&i, day, SubscriptionState::Ended));
    assert_eq!(wired(&mut b, 1)["dayReading"], "ended");
}

#[test]
fn a_kind_reading_of_a_stale_row_stays_live() {
    let i = aapl();
    let mut b = board();
    b.apply(&stream(&i, EventKind::Trade, up(MarketDataState::Realtime)));
    b.apply(&trade(&i, 1, 1));
    let j = wired(&mut b, 1_000);
    assert_eq!(j["state"], "stale");
    assert_eq!(j["tradeReading"], "live");
}
