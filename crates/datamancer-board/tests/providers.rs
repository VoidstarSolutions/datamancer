mod common;

use std::time::Duration;

use common::{equity, health, stream, trade, up};
use datamancer_board::{Board, RowState};
use datamancer_core::{EventKind, MarketDataState, ProviderHealth, ProviderState, Timestamp};

fn board() -> Board {
    Board::new(Duration::from_secs(5))
}

fn held(b: &Board) -> Vec<ProviderHealth> {
    b.providers().cloned().collect()
}

fn connected(provider: &str) -> ProviderHealth {
    health(provider, ProviderState::Connected, None, &[])
}

#[test]
fn the_first_health_of_a_provider_is_held_and_in_the_next_delta() {
    let mut b = board();
    let h = connected("alpaca");

    assert!(b.provider(&h));

    assert_eq!(held(&b), std::slice::from_ref(&h));
    let d = b.take_delta(Timestamp(0));
    assert!(!d.is_empty());
    assert_eq!(d.providers, [h]);
    assert!(d.changed.is_empty());
    assert!(d.removed.is_empty());
    assert!(b.take_delta(Timestamp(0)).is_empty());
}

#[test]
fn an_identical_health_changes_nothing_and_makes_no_delta() {
    let mut b = board();
    let h = health(
        "alpaca",
        ProviderState::Disconnected,
        Some("socket closed"),
        &[(1, "socket closed")],
    );
    assert!(b.provider(&h));
    let _ = b.take_delta(Timestamp(0));

    assert!(!b.provider(&h.clone()));

    assert!(b.take_delta(Timestamp(0)).is_empty());
    assert_eq!(held(&b), [h]);
}

#[test]
fn a_new_notice_or_detail_replaces_the_held_health() {
    let mut b = board();
    let first = health(
        "alpaca",
        ProviderState::Connected,
        Some("rate limited"),
        &[(1, "rate limited")],
    );
    b.provider(&first);
    let _ = b.take_delta(Timestamp(0));

    let noticed = health(
        "alpaca",
        ProviderState::Connected,
        Some("rate limited"),
        &[(1, "rate limited"), (2, "bad symbol")],
    );
    assert!(b.provider(&noticed));
    assert_eq!(
        b.take_delta(Timestamp(0)).providers,
        std::slice::from_ref(&noticed)
    );
    assert_eq!(b.providers().next().unwrap().notices, noticed.notices);

    let cleared = health(
        "alpaca",
        ProviderState::Connected,
        None,
        &[(1, "rate limited"), (2, "bad symbol")],
    );
    assert!(b.provider(&cleared));
    assert_eq!(
        b.take_delta(Timestamp(0)).providers,
        std::slice::from_ref(&cleared)
    );
    assert_eq!(b.providers().next().unwrap().detail, None);
    assert_eq!(held(&b), [cleared]);
}

#[test]
fn provider_health_never_changes_a_row() {
    let a = equity("alpaca", "AAPL");
    let mut b = board();
    b.add(&a);
    b.apply(&stream(
        &a.instrument,
        EventKind::Trade,
        up(MarketDataState::Realtime),
    ));
    b.apply(&trade(&a.instrument, 1, 1));
    let _ = b.take_delta(Timestamp(1));
    let before = b.row(&a.instrument).unwrap().clone();
    assert_eq!(before.state(), RowState::Live { stale: false });

    b.provider(&health(
        "alpaca",
        ProviderState::Disconnected,
        Some("socket closed"),
        &[(1, "socket closed")],
    ));

    assert_eq!(b.row(&a.instrument), Some(&before));
    assert!(b.take_delta(Timestamp(1)).changed.is_empty());
}

#[test]
fn providers_keep_first_seen_order_and_a_change_lists_once_per_delta() {
    let mut b = board();
    b.provider(&connected("kraken"));
    b.provider(&connected("alpaca"));
    assert_eq!(
        b.take_delta(Timestamp(0)).providers,
        [connected("kraken"), connected("alpaca")]
    );

    let alpaca = health("alpaca", ProviderState::Disconnected, None, &[]);
    let kraken = health("kraken", ProviderState::Connecting, None, &[]);
    b.provider(&health("alpaca", ProviderState::Connecting, None, &[]));
    b.provider(&kraken);
    b.provider(&alpaca);

    assert_eq!(
        b.take_delta(Timestamp(0)).providers,
        [alpaca.clone(), kraken.clone()]
    );
    assert_eq!(held(&b), [kraken, alpaca]);
}

#[test]
fn health_for_a_provider_with_no_rows_is_still_held() {
    let mut b = board();
    b.add(&equity("alpaca", "AAPL"));
    let h = connected("kraken");

    assert!(b.provider(&h));

    assert_eq!(held(&b), [h]);
}

#[test]
fn health_stays_held_when_the_providers_rows_are_removed() {
    let a = equity("alpaca", "AAPL");
    let mut b = board();
    b.add(&a);
    let h = connected("alpaca");
    b.provider(&h);

    assert!(b.remove(&a.instrument));

    assert_eq!(held(&b), [h]);
}
