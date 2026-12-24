mod common;

use std::time::Duration;

use common::{control, crypto, day_bar, down, equity, gap, quote, stream, trade, up};
use datamancer_board::{Board, DataKind, RowState};
use datamancer_core::{
    BarInterval, ControlKind, DisconnectCause, DownCause, EventKind, Instrument, InstrumentEntry,
    MarketDataState, Price, SubscriptionState, Timestamp,
};

const TRADE: EventKind = EventKind::Trade;
const QUOTE: EventKind = EventKind::Quote;
const DAY: EventKind = EventKind::Bar(BarInterval::OneDay);

fn realtime() -> SubscriptionState {
    up(MarketDataState::Realtime)
}

fn provider_error() -> SubscriptionState {
    down(DownCause::Provider(DisconnectCause::Error))
}

fn aapl() -> InstrumentEntry {
    equity("alpaca", "AAPL")
}

/// A board with a five-second limit holding `entry`'s row.
fn board_with(entry: &InstrumentEntry) -> Board {
    board_limited(entry, Duration::from_secs(5))
}

fn board_limited(entry: &InstrumentEntry, limit: Duration) -> Board {
    let mut b = Board::new(limit);
    assert!(b.add(entry));
    b
}

fn state(b: &Board, i: &Instrument) -> RowState {
    b.row(i).unwrap().state()
}

/// Tells `i`'s trades up in real time and applies a trade at time `ts`.
fn live(b: &mut Board, i: &Instrument, ts: u64) {
    b.apply(&stream(i, TRADE, realtime()));
    b.apply(&trade(i, ts, 231));
}

#[test]
fn a_new_row_awaits_data_and_no_kind_is_told() {
    let a = aapl();
    let b = board_with(&a);
    let r = b.row(&a.instrument).unwrap();
    assert_eq!(r.state(), RowState::AwaitingData);
    for k in DataKind::ALL {
        assert_eq!(r.subscription(k), None, "{k:?}");
        assert!(!r.gapped(k), "{k:?}");
        assert_eq!(r.refusal(k), None, "{k:?}");
    }
}

#[test]
fn up_with_no_data_awaits_data_and_the_first_data_makes_it_live() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&stream(i, TRADE, realtime()));
    assert_eq!(state(&b, i), RowState::AwaitingData);
    assert_eq!(
        b.row(i).unwrap().subscription(DataKind::Trade),
        Some(realtime())
    );
    b.apply(&trade(i, 1, 231));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
}

#[test]
fn pending_awaits_data_whatever_arrived_before() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    assert_eq!(state(&b, i), RowState::Live { stale: false });
    b.apply(&stream(i, TRADE, SubscriptionState::Pending));
    assert_eq!(state(&b, i), RowState::AwaitingData);
}

#[test]
fn a_live_kind_beside_a_pending_kind_reads_live() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&stream(i, DAY, SubscriptionState::Pending));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
    assert_eq!(
        b.row(i).unwrap().subscription(DataKind::DayBar),
        Some(SubscriptionState::Pending)
    );
}

#[test]
fn a_down_kind_wins_over_live_ones_and_names_its_kind_and_cause() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&stream(i, QUOTE, provider_error()));
    assert_eq!(
        state(&b, i),
        RowState::Down {
            cause: DownCause::Provider(DisconnectCause::Error),
            kind: DataKind::Quote,
        }
    );
}

#[test]
fn two_down_kinds_name_the_first_in_kind_order() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&stream(i, QUOTE, down(DownCause::Link)));
    b.apply(&stream(i, TRADE, down(DownCause::Refused)));
    assert_eq!(
        state(&b, i),
        RowState::Down {
            cause: DownCause::Refused,
            kind: DataKind::Trade,
        }
    );
}

#[test]
fn a_gap_marks_its_kind_and_only_that_kinds_next_data_clears_it() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&stream(i, QUOTE, realtime()));
    b.apply(&quote(i, 1, 230));
    b.apply(&gap(i, QUOTE));
    let r = b.row(i).unwrap();
    assert!(r.gapped(DataKind::Quote));
    assert!(!r.gapped(DataKind::Trade));
    b.apply(&trade(i, 2, 232));
    assert!(b.row(i).unwrap().gapped(DataKind::Quote));
    b.apply(&quote(i, 2, 231));
    assert!(!b.row(i).unwrap().gapped(DataKind::Quote));
}

#[test]
fn a_gapped_kind_beside_a_live_one_reads_live_and_keeps_its_gap() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&stream(i, QUOTE, realtime()));
    b.apply(&quote(i, 1, 230));
    b.apply(&gap(i, QUOTE));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
    assert!(b.row(i).unwrap().gapped(DataKind::Quote));
}

#[test]
fn a_pair_with_no_data_given_a_gap_reads_gapped() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&stream(i, TRADE, realtime()));
    b.apply(&stream(i, QUOTE, realtime()));
    b.apply(&gap(i, TRADE));
    assert_eq!(state(&b, i), RowState::Gapped);
}

/// A quiet trade subscription keeps its gap while its quote subscription has
/// ended and its day bar flows.
#[test]
fn a_quiet_gapped_trade_beside_an_ended_quote_and_a_live_day_bar_reads_live() {
    let a = crypto("alpaca-crypto", "ETH/USD");
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&gap(i, TRADE));
    b.apply(&stream(i, QUOTE, SubscriptionState::Ended));
    b.apply(&stream(i, DAY, realtime()));
    b.apply(&day_bar(i, 2, 240));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
    assert!(b.row(i).unwrap().gapped(DataKind::Trade));
    let later = Timestamp(3_600_000_000_000);
    assert_eq!(
        b.snapshot(later)[0].state(),
        RowState::Live { stale: false }
    );
    assert_eq!(b.row(i).unwrap().age(later), None);
    let _ = b.take_delta(later);
    assert_eq!(state(&b, i), RowState::Live { stale: false });
}

#[test]
fn a_row_live_only_by_its_day_bar_has_no_age_and_is_never_stale() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_limited(&a, Duration::ZERO);
    b.apply(&stream(i, DAY, realtime()));
    b.apply(&day_bar(i, 1, 240));
    let later = Timestamp(1_000);
    assert_eq!(b.row(i).unwrap().age(later), None);
    assert_eq!(
        b.snapshot(later)[0].state(),
        RowState::Live { stale: false }
    );
    assert_eq!(
        b.take_delta(later).changed[0].state(),
        RowState::Live { stale: false }
    );
    assert!(b.take_delta(Timestamp(2_000)).is_empty());
}

#[test]
fn a_live_trade_goes_stale_on_its_own_age_whatever_else_holds_newer_values() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_limited(&a, Duration::from_nanos(100));
    live(&mut b, i, 1);
    b.apply(&stream(i, QUOTE, realtime()));
    b.apply(&quote(i, 100, 230));
    b.apply(&stream(i, QUOTE, SubscriptionState::Ended));
    b.apply(&stream(i, DAY, realtime()));
    b.apply(&day_bar(i, 140, 240));
    let now = Timestamp(150);
    assert_eq!(b.row(i).unwrap().age(now), Some(Duration::from_nanos(149)));
    assert_eq!(b.snapshot(now)[0].state(), RowState::Live { stale: true });
}

#[test]
fn after_a_retake_the_row_is_gapped_only_while_no_kind_is_live_and_clean() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&stream(i, QUOTE, realtime()));
    b.apply(&quote(i, 1, 230));
    let _ = b.take_delta(Timestamp(1));

    b.apply(&gap(i, TRADE));
    b.apply(&gap(i, QUOTE));
    assert_eq!(state(&b, i), RowState::Gapped);
    assert_eq!(b.take_delta(Timestamp(1)).changed.len(), 1);
    b.apply(&stream(i, TRADE, realtime()));
    b.apply(&stream(i, QUOTE, realtime()));
    assert_eq!(state(&b, i), RowState::Gapped);
    assert!(b.take_delta(Timestamp(1)).is_empty());

    b.apply(&quote(i, 2, 231));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
    assert!(b.row(i).unwrap().gapped(DataKind::Trade));
    b.apply(&trade(i, 2, 232));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
    assert!(!b.row(i).unwrap().gapped(DataKind::Trade));
}

#[test]
fn a_data_state_change_inside_up_keeps_the_data_flag() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    let delayed = up(MarketDataState::Delayed);
    b.apply(&stream(i, TRADE, delayed));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
    assert_eq!(
        b.row(i).unwrap().subscription(DataKind::Trade),
        Some(delayed)
    );
}

#[test]
fn down_then_up_awaits_data_until_data_arrives() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&stream(i, TRADE, provider_error()));
    b.apply(&stream(i, TRADE, realtime()));
    assert_eq!(state(&b, i), RowState::AwaitingData);
    b.apply(&trade(i, 2, 232));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
}

#[test]
fn data_under_a_held_down_state_updates_the_value_and_not_the_state() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&stream(i, TRADE, provider_error()));
    b.apply(&trade(i, 1, 231));
    let r = b.row(i).unwrap();
    assert_eq!(r.last().unwrap().value.price, Price::from_units(231));
    assert_eq!(
        r.state(),
        RowState::Down {
            cause: DownCause::Provider(DisconnectCause::Error),
            kind: DataKind::Trade,
        }
    );
}

#[test]
fn ended_resets_the_lifetime_so_a_resubscribe_starts_clean() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&gap(i, TRADE));
    b.apply(&stream(i, TRADE, SubscriptionState::Ended));
    assert_eq!(state(&b, i), RowState::Ended);
    b.apply(&stream(i, TRADE, SubscriptionState::Pending));
    assert_eq!(state(&b, i), RowState::AwaitingData);
    assert!(!b.row(i).unwrap().gapped(DataKind::Trade));
    b.apply(&stream(i, TRADE, realtime()));
    assert_eq!(state(&b, i), RowState::AwaitingData);
}

#[test]
fn a_repeated_gap_and_ended_leave_the_next_lifetime_clean() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&gap(i, TRADE));
    b.apply(&stream(i, TRADE, SubscriptionState::Ended));
    // A retaken stream repeats the Gap and the Ended it was sent.
    b.apply(&gap(i, TRADE));
    b.apply(&stream(i, TRADE, SubscriptionState::Ended));
    assert_eq!(state(&b, i), RowState::Ended);
    assert!(!b.row(i).unwrap().gapped(DataKind::Trade));
    b.apply(&stream(i, TRADE, realtime()));
    assert_eq!(state(&b, i), RowState::AwaitingData);
    b.apply(&trade(i, 2, 232));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
}

#[test]
fn every_told_kind_ended_reads_ended_and_one_ended_beside_live_reads_live() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&stream(i, TRADE, SubscriptionState::Ended));
    b.apply(&stream(i, QUOTE, SubscriptionState::Ended));
    assert_eq!(state(&b, i), RowState::Ended);

    let mut b = board_with(&a);
    live(&mut b, i, 1);
    b.apply(&stream(i, QUOTE, SubscriptionState::Ended));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
}

#[test]
fn a_control_for_an_unfolded_kind_or_an_unknown_instrument_changes_nothing() {
    let a = aapl();
    let i = &a.instrument;
    let msft = equity("alpaca", "MSFT").instrument;
    let minute = EventKind::Bar(BarInterval::OneMinute);
    let mut b = board_with(&a);
    let _ = b.take_delta(Timestamp(0));
    let before = b.row(i).unwrap().clone();
    for event in [
        stream(i, minute, provider_error()),
        gap(i, minute),
        stream(&msft, TRADE, provider_error()),
        gap(&msft, TRADE),
    ] {
        b.apply(&event);
    }
    assert_eq!(b.row(i), Some(&before));
    assert!(b.row(&msft).is_none());
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn session_closing_changes_no_row() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    live(&mut b, i, 1);
    let _ = b.take_delta(Timestamp(1));
    let before = b.row(i).unwrap().clone();
    b.apply(&control(ControlKind::SessionClosing, 2));
    assert_eq!(b.row(i), Some(&before));
    assert!(b.take_delta(Timestamp(1)).is_empty());
}

#[test]
fn refuse_downs_the_kind_with_its_message_and_the_next_stream_replaces_it() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    assert!(b.refuse(i, DataKind::Trade, "symbol not found"));
    let r = b.row(i).unwrap();
    assert_eq!(
        r.state(),
        RowState::Down {
            cause: DownCause::Refused,
            kind: DataKind::Trade,
        }
    );
    assert_eq!(r.refusal(DataKind::Trade), Some("symbol not found"));
    assert_eq!(r.refusal(DataKind::Quote), None);
    b.apply(&stream(i, TRADE, SubscriptionState::Pending));
    let r = b.row(i).unwrap();
    assert_eq!(r.state(), RowState::AwaitingData);
    assert_eq!(r.refusal(DataKind::Trade), None);
    let msft = equity("alpaca", "MSFT").instrument;
    assert!(!b.refuse(&msft, DataKind::Trade, "no"));
}

#[test]
fn a_stream_equal_to_a_refusal_still_replaces_its_message() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.refuse(i, DataKind::Quote, "not entitled");
    let _ = b.take_delta(Timestamp(0));
    b.apply(&stream(i, QUOTE, down(DownCause::Refused)));
    let r = b.row(i).unwrap();
    assert_eq!(r.refusal(DataKind::Quote), None);
    assert_eq!(
        r.state(),
        RowState::Down {
            cause: DownCause::Refused,
            kind: DataKind::Quote,
        }
    );
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
}

#[test]
fn stale_is_true_only_for_a_live_row_older_than_the_limit() {
    let a = aapl();
    let i = &a.instrument;
    for (limit, stale) in [(100, true), (999, false)] {
        let mut b = board_limited(&a, Duration::from_nanos(limit));
        live(&mut b, i, 1);
        let now = Timestamp(1_000);
        assert_eq!(
            b.snapshot(now)[0].state(),
            RowState::Live { stale },
            "limit {limit}"
        );
        b.apply(&gap(i, TRADE));
        assert_eq!(state(&b, i), RowState::Gapped, "limit {limit}");
        assert_eq!(
            b.snapshot(now)[0].state(),
            RowState::Gapped,
            "limit {limit}"
        );
    }
}

#[test]
fn a_data_event_on_a_stale_row_keeps_it_stale_until_the_next_look() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_limited(&a, Duration::from_nanos(100));
    live(&mut b, i, 1);
    let _ = b.snapshot(Timestamp(1_000));
    b.apply(&trade(i, 1_000, 232));
    assert_eq!(state(&b, i), RowState::Live { stale: true });
    assert_eq!(
        b.snapshot(Timestamp(1_000))[0].state(),
        RowState::Live { stale: false }
    );
}

#[test]
fn a_row_that_left_live_while_stale_comes_back_fresh() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_limited(&a, Duration::ZERO);
    live(&mut b, i, 1);
    assert_eq!(
        b.snapshot(Timestamp(1_000))[0].state(),
        RowState::Live { stale: true }
    );
    b.apply(&gap(i, TRADE));
    b.apply(&trade(i, 2, 232));
    assert_eq!(state(&b, i), RowState::Live { stale: false });
}

#[test]
fn a_row_that_is_not_live_is_never_stale() {
    let mut b = Board::new(Duration::ZERO);
    let entries = ["NEW", "UP", "GAP", "DOWN", "END", "REF"].map(|s| equity("alpaca", s));
    for e in &entries {
        b.add(e);
    }
    let [new, up_only, gapped, downed, ended, refused] =
        entries.each_ref().map(|e| e.instrument.clone());
    b.apply(&stream(&up_only, TRADE, realtime()));
    live(&mut b, &gapped, 1);
    b.apply(&gap(&gapped, TRADE));
    b.apply(&stream(&downed, TRADE, provider_error()));
    b.apply(&trade(&downed, 1, 231));
    live(&mut b, &ended, 1);
    b.apply(&stream(&ended, TRADE, SubscriptionState::Ended));
    live(&mut b, &refused, 1);
    b.refuse(&refused, DataKind::Trade, "no");
    b.apply(&trade(&new, 1, 231));

    let rows = b.snapshot(Timestamp(1_000));
    let states: Vec<RowState> = rows.into_iter().map(|r| r.state()).collect();
    let refused_down = RowState::Down {
        cause: DownCause::Refused,
        kind: DataKind::Trade,
    };
    assert_eq!(
        states,
        vec![
            RowState::AwaitingData,
            RowState::AwaitingData,
            RowState::Gapped,
            RowState::Down {
                cause: DownCause::Provider(DisconnectCause::Error),
                kind: DataKind::Trade,
            },
            RowState::Ended,
            refused_down,
        ]
    );
}

#[test]
fn a_zero_limit_makes_a_live_row_stale_once_its_age_is_above_zero() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_limited(&a, Duration::ZERO);
    live(&mut b, i, 10);
    assert_eq!(
        b.snapshot(Timestamp(10))[0].state(),
        RowState::Live { stale: false }
    );
    assert_eq!(
        b.snapshot(Timestamp(11))[0].state(),
        RowState::Live { stale: true }
    );
}

#[test]
fn a_limit_too_long_for_nanoseconds_never_goes_stale() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_limited(&a, Duration::MAX);
    live(&mut b, i, i64::MIN.cast_unsigned());
    assert_eq!(
        b.snapshot(Timestamp(i64::MAX))[0].state(),
        RowState::Live { stale: false }
    );
}

#[test]
fn age_is_never_negative_and_saturates_and_uses_the_newest_live_value() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    assert_eq!(b.row(i).unwrap().age(Timestamp(10)), None);

    b.apply(&stream(i, QUOTE, realtime()));
    b.apply(&quote(i, 100, 230));
    assert_eq!(
        b.row(i).unwrap().age(Timestamp(110)),
        Some(Duration::from_nanos(10))
    );
    live(&mut b, i, 120);
    let r = b.row(i).unwrap();
    assert_eq!(r.age(Timestamp(130)), Some(Duration::from_nanos(10)));
    assert_eq!(r.age(Timestamp(50)), Some(Duration::ZERO));
    b.apply(&gap(i, TRADE));
    assert_eq!(
        b.row(i).unwrap().age(Timestamp(130)),
        Some(Duration::from_nanos(30))
    );

    let mut b = board_with(&a);
    live(&mut b, i, i64::MIN.cast_unsigned());
    assert_eq!(
        b.row(i).unwrap().age(Timestamp(i64::MAX)),
        Some(Duration::from_nanos(i64::MAX.cast_unsigned()))
    );
}

/// A row that went stale by its trade and then lost its trade's liveness (a
/// gap) is live by its day bar alone, which has no age, so it is not stale,
/// even before the next look.
#[test]
fn a_row_left_live_only_by_its_day_bar_is_not_stale() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_limited(&a, Duration::from_nanos(100));
    live(&mut b, i, 1);
    b.apply(&stream(i, DAY, realtime()));
    b.apply(&day_bar(i, 2, 240));
    let _ = b.take_delta(Timestamp(1_000));
    assert_eq!(state(&b, i), RowState::Live { stale: true });
    b.apply(&gap(i, TRADE));
    let r = b.row(i).unwrap();
    assert_eq!(r.age(Timestamp(1_000)), None, "no kind with an age is live");
    assert_eq!(
        r.state(),
        RowState::Live { stale: false },
        "live only by its day bar, yet stale"
    );
}

/// The kind states of `i`'s row, in trade, quote, day bar order.
fn kind_states(b: &Board, i: &Instrument) -> [Option<RowState>; 3] {
    DataKind::ALL.map(|k| b.row(i).unwrap().kind_state(k))
}

#[test]
fn a_kind_never_told_has_no_state_of_its_own() {
    let a = aapl();
    let mut b = board_with(&a);
    // Data alone tells no state.
    b.apply(&trade(&a.instrument, 1, 231));
    assert_eq!(kind_states(&b, &a.instrument), [None; 3]);
}

#[test]
fn each_kind_reads_its_own_state_beside_the_others() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&stream(i, TRADE, realtime()));
    b.apply(&stream(i, QUOTE, realtime()));
    b.apply(&quote(i, 1, 230));
    let live = Some(RowState::Live { stale: false });
    assert_eq!(
        kind_states(&b, i),
        [Some(RowState::AwaitingData), live, None]
    );

    b.apply(&gap(i, TRADE));
    assert_eq!(kind_states(&b, i), [Some(RowState::Gapped), live, None]);

    b.apply(&stream(i, TRADE, SubscriptionState::Ended));
    b.apply(&stream(i, DAY, provider_error()));
    let down = RowState::Down {
        cause: DownCause::Provider(DisconnectCause::Error),
        kind: DataKind::DayBar,
    };
    assert_eq!(
        kind_states(&b, i),
        [Some(RowState::Ended), live, Some(down)]
    );
}

/// An `Ended` told again after a gap clears the gap and marks the row, as
/// an `Ended` closes the kind's lifetime whatever it held.
#[test]
fn an_ended_told_again_after_a_gap_clears_the_gap() {
    let a = aapl();
    let i = &a.instrument;
    let mut b = board_with(&a);
    b.apply(&stream(i, TRADE, SubscriptionState::Ended));
    b.apply(&gap(i, TRADE));
    let _ = b.take_delta(Timestamp(0));
    assert!(b.row(i).unwrap().gapped(DataKind::Trade));
    b.apply(&stream(i, TRADE, SubscriptionState::Ended));
    assert!(!b.row(i).unwrap().gapped(DataKind::Trade));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
}
