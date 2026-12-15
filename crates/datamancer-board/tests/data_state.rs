mod common;

use std::time::Duration;

use common::{control, trade};
use datamancer_board::{Board, DataKind, RowState};
use datamancer_core::{
    AssetClass, BarInterval, ControlKind, DisconnectCause, EventKind, Instrument, MarketDataState,
    MarketEvent, ProviderId, Timestamp,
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

fn told(i: &Instrument, kind: EventKind, state: MarketDataState) -> MarketEvent {
    control(
        ControlKind::MarketDataState {
            instrument: i.clone(),
            kind,
            state,
        },
        2,
    )
}

/// AAPL's data state of `kind`.
fn data_state(b: &Board, kind: DataKind) -> MarketDataState {
    b.row(&aapl()).unwrap().data_state(kind)
}

fn board() -> Board {
    let mut b = Board::new(Duration::from_secs(5));
    b.add(aapl());
    b
}

#[test]
fn a_new_row_holds_unknown_for_every_kind() {
    let b = board();
    for kind in [DataKind::Trade, DataKind::Quote, DataKind::DayBar] {
        assert_eq!(data_state(&b, kind), MarketDataState::Unknown);
    }
}

#[test]
fn a_state_control_sets_only_its_kind() {
    let mut b = board();
    b.apply(&told(
        &aapl(),
        EventKind::Bar(BarInterval::OneDay),
        MarketDataState::Delayed,
    ));
    assert_eq!(data_state(&b, DataKind::DayBar), MarketDataState::Delayed);
    assert_eq!(data_state(&b, DataKind::Trade), MarketDataState::Unknown);
    assert_eq!(data_state(&b, DataKind::Quote), MarketDataState::Unknown);
}

#[test]
fn a_later_state_replaces_an_earlier_one() {
    let mut b = board();
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Realtime));
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Frozen));
    assert_eq!(data_state(&b, DataKind::Trade), MarketDataState::Frozen);
}

#[test]
fn a_state_control_does_not_change_the_row_state() {
    let mut b = board();
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Delayed));
    assert_eq!(b.row(&aapl()).unwrap().state, RowState::AwaitingData);
    b.apply(&trade(&aapl(), 3, 231));
    b.apply(&told(
        &aapl(),
        EventKind::Trade,
        MarketDataState::DelayedFrozen,
    ));
    assert_eq!(
        b.row(&aapl()).unwrap().state,
        RowState::Live { stale: false }
    );
}

#[test]
fn a_changed_state_marks_the_row_and_a_repeat_does_not() {
    let mut b = board();
    let _ = b.take_delta(Timestamp(0));
    b.apply(&told(&aapl(), EventKind::Quote, MarketDataState::Delayed));
    assert_eq!(b.take_delta(Timestamp(0)).changed.len(), 1);
    b.apply(&told(&aapl(), EventKind::Quote, MarketDataState::Delayed));
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn a_state_for_a_bar_interval_the_board_does_not_fold_changes_nothing() {
    let mut b = board();
    let _ = b.take_delta(Timestamp(0));
    b.apply(&told(
        &aapl(),
        EventKind::Bar(BarInterval::OneMinute),
        MarketDataState::Delayed,
    ));
    assert!(b.take_delta(Timestamp(0)).is_empty());
    assert_eq!(data_state(&b, DataKind::DayBar), MarketDataState::Unknown);
}

#[test]
fn a_state_for_an_instrument_not_on_the_board_changes_nothing() {
    let mut b = board();
    let _ = b.take_delta(Timestamp(0));
    b.apply(&told(
        &inst("alpaca", "MSFT"),
        EventKind::Trade,
        MarketDataState::Delayed,
    ));
    assert!(b.take_delta(Timestamp(0)).is_empty());
    assert!(b.row(&inst("alpaca", "MSFT")).is_none());
}

#[test]
fn a_disconnect_leaves_the_states_and_the_streams_unknown_clears_each_pair() {
    let mut b = board();
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Realtime));
    b.apply(&told(&aapl(), EventKind::Quote, MarketDataState::Realtime));
    b.apply(&disconnected("alpaca"));
    assert_eq!(data_state(&b, DataKind::Trade), MarketDataState::Realtime);
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Unknown));
    assert_eq!(data_state(&b, DataKind::Trade), MarketDataState::Unknown);
    assert_eq!(data_state(&b, DataKind::Quote), MarketDataState::Realtime);
}

#[test]
fn a_removed_and_re_added_row_starts_unknown() {
    let mut b = board();
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Delayed));
    b.remove(&aapl());
    b.add(aapl());
    assert_eq!(data_state(&b, DataKind::Trade), MarketDataState::Unknown);
}

fn connected(provider: &str) -> MarketEvent {
    control(
        ControlKind::ProviderConnected {
            provider: provider.into(),
        },
        11,
    )
}

fn disconnected(provider: &str) -> MarketEvent {
    control(
        ControlKind::ProviderDisconnected {
            provider: provider.into(),
            reason: "down".into(),
            cause: DisconnectCause::Error,
        },
        10,
    )
}

/// A provider disconnect that arrives after a state was told on the next
/// connection leaves that state alone.
#[test]
fn a_state_told_on_the_new_connection_survives_another_pairs_late_disconnect_copy() {
    let mut b = board();
    let msft = inst("alpaca", "MSFT");
    b.add(msft.clone());
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Realtime));
    b.apply(&told(&msft, EventKind::Trade, MarketDataState::Realtime));
    // AAPL's substream: disconnect, unknown, reconnect, new state.
    b.apply(&disconnected("alpaca"));
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Unknown));
    b.apply(&connected("alpaca"));
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Delayed));
    // MSFT's copy of the same bounce, read after.
    b.apply(&disconnected("alpaca"));
    b.apply(&told(&msft, EventKind::Trade, MarketDataState::Unknown));
    b.apply(&connected("alpaca"));
    b.apply(&told(&msft, EventKind::Trade, MarketDataState::Delayed));
    assert_eq!(data_state(&b, DataKind::Trade), MarketDataState::Delayed);
}

#[test]
fn a_row_added_after_its_pair_was_told_takes_the_next_state_told_even_unchanged() {
    let mut b = Board::new(Duration::from_secs(5));
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Delayed));
    b.add(aapl());
    assert_eq!(data_state(&b, DataKind::Trade), MarketDataState::Unknown);
    b.apply(&told(&aapl(), EventKind::Trade, MarketDataState::Delayed));
    assert_eq!(data_state(&b, DataKind::Trade), MarketDataState::Delayed);
}
