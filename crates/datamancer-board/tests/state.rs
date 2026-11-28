mod common;

use std::time::Duration;

use common::{control, quote, trade};
use datamancer_board::{Board, DataKind, RowState, UnshownKind};
use datamancer_core::{
    AssetClass, Bar, BarInterval, ControlKind, DisconnectCause, EventKind, GapSpan, Instrument,
    MarketEvent, Price, ProviderId, Quantity, Seq, Timestamp,
};

fn inst(provider: &'static str, symbol: &str) -> Instrument {
    Instrument::new(
        ProviderId::from_static(provider),
        AssetClass::Equity,
        symbol,
    )
}

fn aapl() -> Instrument {
    inst("alpaca", "AAPL")
}

fn gap(i: &Instrument) -> MarketEvent {
    control(
        ControlKind::Gap {
            provider: i.provider().as_str().to_string(),
            instrument: i.clone(),
            span: GapSpan {
                from_source_ts: Timestamp(1),
                to_source_ts: Timestamp(2),
            },
        },
        3,
    )
}

fn bar(i: &Instrument, interval: BarInterval, seq: u64) -> MarketEvent {
    MarketEvent::Bar(Bar {
        instrument: i.clone(),
        interval,
        source_ts: Timestamp(seq.cast_signed()),
        rx_ts: Timestamp(seq.cast_signed()),
        seq: Seq(seq),
        open: Price::from_units(1),
        high: Price::from_units(2),
        low: Price::from_units(1),
        close: Price::from_units(2),
        volume: Quantity::from_units(1),
    })
}

fn refused(message: &str, kind: DataKind) -> RowState {
    RowState::Refused {
        message: message.into(),
        kind,
    }
}

fn disconnected(provider: &str, cause: DisconnectCause) -> MarketEvent {
    control(
        ControlKind::ProviderDisconnected {
            provider: provider.into(),
            reason: "down".into(),
            cause,
        },
        10,
    )
}

fn state(b: &Board, i: &Instrument) -> RowState {
    b.row(i).unwrap().state.clone()
}

#[test]
fn a_gap_marks_the_row_and_the_next_data_event_clears_it() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&trade(&aapl(), 1, 231));
    b.apply(&gap(&aapl()));
    assert_eq!(state(&b, &aapl()), RowState::Gapped);
    b.apply(&trade(&aapl(), 2, 232));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: false });
}

#[test]
fn a_gap_for_an_instrument_not_on_the_board_changes_nothing() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&gap(&inst("alpaca", "MSFT")));
    assert_eq!(state(&b, &aapl()), RowState::AwaitingData);
    assert!(b.row(&inst("alpaca", "MSFT")).is_none());
}

#[test]
fn a_disconnect_marks_only_that_providers_rows_and_keeps_values() {
    let mut b = Board::new(Duration::from_secs(5));
    let ibkr = inst("ibkr", "AAPL");
    b.add(aapl());
    b.add(ibkr.clone());
    b.apply(&trade(&aapl(), 1, 231));
    b.apply(&trade(&ibkr, 1, 230));
    b.apply(&disconnected("alpaca", DisconnectCause::Unauthenticated));
    assert_eq!(
        state(&b, &aapl()),
        RowState::Disconnected {
            cause: DisconnectCause::Unauthenticated
        }
    );
    assert_eq!(state(&b, &ibkr), RowState::Live { stale: false });
    assert_eq!(
        b.row(&aapl()).unwrap().last.as_ref().unwrap().value.price,
        Price::from_units(231)
    );
}

#[test]
fn a_disconnected_row_ignores_data_until_the_provider_reconnects() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&trade(&aapl(), 1, 231));
    b.apply(&disconnected("alpaca", DisconnectCause::Error));
    b.apply(&gap(&aapl()));
    b.apply(&trade(&aapl(), 2, 232));
    assert_eq!(
        state(&b, &aapl()),
        RowState::Disconnected {
            cause: DisconnectCause::Error
        }
    );
    assert_eq!(
        b.row(&aapl()).unwrap().last.as_ref().unwrap().value.price,
        Price::from_units(232)
    );
}

#[test]
fn a_reconnect_sets_that_providers_disconnected_rows_to_awaiting_data() {
    let mut b = Board::new(Duration::from_secs(5));
    let ibkr = inst("ibkr", "AAPL");
    b.add(aapl());
    b.add(ibkr.clone());
    b.apply(&disconnected("alpaca", DisconnectCause::Error));
    b.apply(&disconnected("ibkr", DisconnectCause::Error));
    b.apply(&control(
        ControlKind::ProviderConnected {
            provider: "alpaca".into(),
        },
        11,
    ));
    assert_eq!(state(&b, &aapl()), RowState::AwaitingData);
    assert!(matches!(state(&b, &ibkr), RowState::Disconnected { .. }));
}

#[test]
fn a_reconnect_leaves_rows_that_were_not_disconnected() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&trade(&aapl(), 1, 231));
    b.apply(&control(
        ControlKind::ProviderConnected {
            provider: "alpaca".into(),
        },
        11,
    ));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: false });
}

#[test]
fn a_subscription_error_refuses_the_row_with_the_message_verbatim() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&control(
        ControlKind::subscription_error(
            "alpaca",
            aapl(),
            EventKind::Trade,
            "  Not Entitled: AAPL ",
        ),
        5,
    ));
    assert_eq!(
        state(&b, &aapl()),
        RowState::Refused {
            message: "  Not Entitled: AAPL ".into(),
            kind: DataKind::Trade,
        }
    );
}

#[test]
fn a_fanout_error_changes_no_row_and_adds_a_notice() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&control(
        ControlKind::fanout_error("alpaca", "symbol limit exceeded"),
        7,
    ));
    assert_eq!(state(&b, &aapl()), RowState::AwaitingData);
    let n = b.notices();
    assert_eq!(n.len(), 1);
    assert_eq!(n[0].provider, "alpaca");
    assert_eq!(n[0].message, "symbol limit exceeded");
    assert_eq!(n[0].at, Timestamp(7));
}

#[test]
fn the_fifty_first_notice_drops_the_first() {
    let mut b = Board::new(Duration::from_secs(5));
    for i in 0..51 {
        b.apply(&control(
            ControlKind::fanout_error("alpaca", format!("m{i}")),
            i,
        ));
    }
    let n = b.notices();
    assert_eq!(n.len(), 50);
    assert_eq!(n[0].message, "m1");
    assert_eq!(n[49].message, "m50");
}

#[test]
fn clear_notices_removes_only_that_providers_notices() {
    let mut b = Board::new(Duration::from_secs(5));
    b.apply(&control(ControlKind::fanout_error("alpaca", "a"), 1));
    b.apply(&control(ControlKind::fanout_error("ibkr", "b"), 2));
    b.clear_notices("alpaca");
    assert_eq!(b.notices().len(), 1);
    assert_eq!(b.notices()[0].provider, "ibkr");
}

#[test]
fn session_closing_and_subscription_changed_change_no_row_state() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&trade(&aapl(), 1, 231));
    b.apply(&control(ControlKind::SessionClosing, 8));
    b.apply(&control(
        ControlKind::SubscriptionChanged {
            provider: "alpaca".into(),
            instrument: aapl(),
            kind: EventKind::Trade,
            active: false,
        },
        9,
    ));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: false });
    assert!(b.notices().is_empty());
}

#[test]
fn refuse_sets_the_state_and_a_later_data_event_makes_the_row_live() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    assert!(b.refuse(&aapl(), DataKind::Trade, "symbol limit exceeded".into()));
    assert_eq!(
        state(&b, &aapl()),
        RowState::Refused {
            message: "symbol limit exceeded".into(),
            kind: DataKind::Trade,
        }
    );
    assert!(!b.refuse(&inst("alpaca", "MSFT"), DataKind::Trade, "x".into()));
    b.apply(&trade(&aapl(), 1, 231));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: false });
}

#[test]
fn stale_is_true_only_for_a_live_row_older_than_the_limit() {
    for (limit, stale) in [(100, true), (999, false)] {
        let mut b = Board::new(Duration::from_nanos(limit));
        b.add(aapl());
        b.apply(&trade(&aapl(), 1, 231));
        let now = Timestamp(1_000);
        assert_eq!(
            b.snapshot(now)[0].state,
            RowState::Live { stale },
            "limit {limit}"
        );
        b.apply(&gap(&aapl()));
        assert_eq!(state(&b, &aapl()), RowState::Gapped, "limit {limit}");
        assert_eq!(b.snapshot(now)[0].state, RowState::Gapped, "limit {limit}");
    }
}

#[test]
fn a_data_event_on_a_stale_row_keeps_it_stale_until_the_next_look() {
    let mut b = Board::new(Duration::from_nanos(100));
    b.add(aapl());
    b.apply(&trade(&aapl(), 1, 231));
    let _ = b.snapshot(Timestamp(1_000));
    b.apply(&trade(&aapl(), 1_000, 232));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: true });
    assert_eq!(
        b.snapshot(Timestamp(1_000))[0].state,
        RowState::Live { stale: false }
    );
}

#[test]
fn a_row_that_left_live_while_stale_comes_back_fresh() {
    let mut b = Board::new(Duration::ZERO);
    b.add(aapl());
    b.apply(&trade(&aapl(), 1, 231));
    let _ = b.snapshot(Timestamp(1_000));
    b.apply(&gap(&aapl()));
    b.apply(&trade(&aapl(), 2, 232));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: false });
}

#[test]
fn a_row_that_is_not_live_is_never_stale() {
    let mut b = Board::new(Duration::ZERO);
    b.add(aapl());
    let ibkr = inst("ibkr", "AAPL");
    b.add(ibkr.clone());
    b.apply(&trade(&aapl(), 1, 231));
    b.apply(&trade(&ibkr, 1, 231));
    b.refuse(&ibkr, DataKind::Quote, "no".into());
    b.apply(&disconnected("alpaca", DisconnectCause::Error));
    let rows = b.snapshot(Timestamp(1_000));
    assert!(
        rows.iter()
            .all(|r| !matches!(r.state, RowState::Live { .. })),
        "{rows:?}"
    );
    b.add(inst("alpaca", "MSFT"));
    let rows = b.snapshot(Timestamp(1_000));
    assert!(
        rows.iter()
            .all(|r| !matches!(r.state, RowState::Live { .. })),
        "{rows:?}"
    );
}

#[test]
fn a_disconnected_row_stays_disconnected_through_a_refusal() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&disconnected("alpaca", DisconnectCause::Error));
    let _ = b.take_delta(Timestamp(0));
    assert!(!b.refuse(&aapl(), DataKind::Trade, "no".into()));
    b.apply(&control(
        ControlKind::subscription_error("alpaca", aapl(), EventKind::Quote, "no"),
        5,
    ));
    assert!(matches!(state(&b, &aapl()), RowState::Disconnected { .. }));
    assert!(
        b.take_delta(Timestamp(0))
            .changed
            .iter()
            .all(|r| r.instrument != aapl())
    );
}

#[test]
fn a_quote_does_not_clear_a_trade_refusal() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.refuse(&aapl(), DataKind::Trade, "no trades".into());
    b.apply(&quote(&aapl(), 1, 230));
    assert_eq!(state(&b, &aapl()), refused("no trades", DataKind::Trade));
    assert_eq!(
        b.row(&aapl()).unwrap().quote.as_ref().unwrap().value.bid,
        Price::from_units(230)
    );
}

#[test]
fn a_trade_clears_a_trade_refusal() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.refuse(&aapl(), DataKind::Trade, "no trades".into());
    b.apply(&trade(&aapl(), 1, 231));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: false });
}

#[test]
fn a_day_bar_clears_only_a_day_bar_refusal() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.refuse(&aapl(), DataKind::Trade, "no".into());
    b.apply(&bar(&aapl(), BarInterval::OneDay, 1));
    assert_eq!(state(&b, &aapl()), refused("no", DataKind::Trade));
    b.refuse(&aapl(), DataKind::DayBar, "no".into());
    b.apply(&bar(&aapl(), BarInterval::OneMinute, 2));
    assert_eq!(state(&b, &aapl()), refused("no", DataKind::DayBar));
    b.apply(&bar(&aapl(), BarInterval::OneDay, 3));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: false });
}

#[test]
fn a_gap_leaves_refused_alone() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.refuse(&aapl(), DataKind::Trade, "no".into());
    b.apply(&gap(&aapl()));
    assert_eq!(state(&b, &aapl()), refused("no", DataKind::Trade));
}

#[test]
fn data_kind_from_each_event_kind() {
    assert_eq!(DataKind::try_from(EventKind::Trade), Ok(DataKind::Trade));
    assert_eq!(DataKind::try_from(EventKind::Quote), Ok(DataKind::Quote));
    for interval in BarInterval::ALL {
        let kind = DataKind::try_from(EventKind::Bar(interval));
        if interval == BarInterval::OneDay {
            assert_eq!(kind, Ok(DataKind::DayBar));
        } else {
            assert_eq!(kind, Err(UnshownKind), "{interval:?}");
        }
    }
    for kind in [DataKind::Trade, DataKind::Quote, DataKind::DayBar] {
        assert_eq!(DataKind::try_from(EventKind::from(kind)), Ok(kind));
    }
}

#[test]
fn a_subscription_error_for_a_bar_interval_the_board_does_not_fold_changes_no_row() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&trade(&aapl(), 1, 231));
    let _ = b.take_delta(Timestamp(0));
    b.apply(&control(
        ControlKind::subscription_error(
            "alpaca",
            aapl(),
            EventKind::Bar(BarInterval::OneMinute),
            "no minute bars",
        ),
        5,
    ));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: false });
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn a_subscription_error_for_day_bars_refuses_the_row_until_a_day_bar() {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b.apply(&control(
        ControlKind::subscription_error(
            "alpaca",
            aapl(),
            EventKind::Bar(BarInterval::OneDay),
            "no day bars",
        ),
        5,
    ));
    assert_eq!(state(&b, &aapl()), refused("no day bars", DataKind::DayBar));
    b.apply(&bar(&aapl(), BarInterval::OneDay, 1));
    assert_eq!(state(&b, &aapl()), RowState::Live { stale: false });
}
