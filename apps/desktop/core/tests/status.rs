//! The status view the page receives, and the fixtures that pin its shape.

mod common;

use std::path::PathBuf;
use std::time::Duration;

use common::{control, equity, quote, trade};
use datamancer_board::{Board, BrokerageNotice, ViewFile, wire_row};
use datamancer_core::{ControlKind, HealthView, Timestamp};
use datamancer_desktop_core::machine::Connection;
use datamancer_desktop_core::session::Session;
use datamancer_desktop_core::status::{
    KindView, ModeView, StatusInputs, StatusView, Unserved, mode, status_view,
};
use serde::Serialize;
use serde_json::{Value, json};

fn provider(name: &str, state: &str, detail: Option<&str>) -> Value {
    json!({
        "provider": name,
        "state": state,
        "detail": detail,
    })
}

fn health(providers: &[Value]) -> HealthView {
    common::health_with(
        Timestamp(common::EPOCH),
        &json!(providers),
        &json!([{
            "instrument": equity("AAPL"),
            "kind": "Trade",
            "liveness": "live",
            "last_event_source_ts": null,
            "gap_count": 0,
            "latency": null,
        }]),
    )
}

fn two_providers() -> HealthView {
    health(&[
        provider("alpaca", "connected", None),
        provider("ibkr", "unauthenticated", Some("no credentials")),
    ])
}

fn notices_of(messages: &[(&str, &str, i64)]) -> Vec<BrokerageNotice> {
    let mut board = Board::new(Duration::from_secs(30));
    for (provider, message, at) in messages {
        board.apply(&control(
            ControlKind::fanout_error(*provider, *message),
            *at,
        ));
    }
    board.notices().to_vec()
}

fn empty_session() -> Session {
    Session::open(ViewFile {
        active: None,
        views: vec![],
    })
}

fn connected() -> Connection {
    Connection::Connected {
        daemon_version: "0.9.0".into(),
    }
}

fn status_of(
    connection: &Connection,
    health: Option<&HealthView>,
    notices: &[BrokerageNotice],
    unserved: &Unserved,
) -> Value {
    let session = empty_session();
    let view = status_view(&StatusInputs {
        connection,
        health,
        notices,
        session: &session,
        unserved,
        views_error: None,
        save_error: None,
        action_error: None,
    });
    serde_json::to_value(view).unwrap()
}

#[test]
fn mode_is_not_reported_until_the_daemon_reports_it() {
    assert_eq!(mode(None), ModeView::NotReported);
    assert_eq!(mode(Some(&two_providers())), ModeView::NotReported);
    assert_eq!(
        serde_json::to_value(ModeView::NotReported).unwrap(),
        "not_reported"
    );
    let j = status_of(&connected(), None, &[], &Unserved::default());
    assert_eq!(j["mode"], "not_reported");
}

#[test]
fn connection_maps_to_the_page_shape() {
    let waiting = Connection::Waiting {
        attempt: 3,
        retry_in: Duration::from_secs(4),
        after_loss: true,
        reason: "x".into(),
    };
    let j = status_of(&waiting, None, &[], &Unserved::default());
    assert_eq!(
        j["connection"],
        json!({"state":"waiting","attempt":3,"retryInSecs":4,"afterLoss":true,"reason":"x"})
    );
    assert!(j.get("daemonVersion").is_none());

    let j = status_of(&connected(), None, &[], &Unserved::default());
    assert_eq!(
        j["connection"],
        json!({"state":"connected","daemonVersion":"0.9.0"})
    );

    let connecting = Connection::Connecting {
        attempt: 1,
        after_loss: false,
    };
    let j = status_of(&connecting, None, &[], &Unserved::default());
    assert_eq!(
        j["connection"],
        json!({"state":"connecting","attempt":1,"afterLoss":false})
    );

    let refused = Connection::Refused {
        reason: "bad settings".into(),
        after_loss: false,
    };
    let j = status_of(&refused, None, &[], &Unserved::default());
    assert_eq!(
        j["connection"],
        json!({"state":"refused","reason":"bad settings"})
    );
    assert!(j.get("daemonVersion").is_none());
}

#[test]
fn providers_follow_health_order() {
    let h = health(&[
        provider("ibkr", "unauthenticated", Some("no credentials")),
        provider("alpaca", "connected", None),
    ]);
    let j = status_of(&connected(), Some(&h), &[], &Unserved::default());
    assert_eq!(
        j["providers"],
        json!([
            {"provider":"ibkr","state":"unauthenticated","detail":"no credentials"},
            {"provider":"alpaca","state":"connected","detail":null},
        ])
    );
}

#[test]
fn no_health_means_no_providers() {
    let j = status_of(&connected(), None, &[], &Unserved::default());
    assert_eq!(j["providers"], json!([]));
}

#[test]
fn notices_carry_the_words_exactly() {
    let notices = notices_of(&[("alpaca", "symbol limit exceeded", 1_700_000_000_000_000_001)]);
    let j = status_of(&connected(), None, &notices, &Unserved::default());
    assert_eq!(
        j["notices"],
        json!([{
            "provider": "alpaca",
            "message": "symbol limit exceeded",
            "at": "1700000000000000001",
        }])
    );
    assert_eq!(notices[0].at, Timestamp(1_700_000_000_000_000_001));
}

#[test]
fn unserved_lists_kinds_in_order() {
    let aapl = equity("AAPL");
    let mut unserved = Unserved::default();
    unserved.mark(&aapl, KindView::Day);
    unserved.mark(&aapl, KindView::Trade);
    let j = status_of(&connected(), None, &[], &unserved);
    assert_eq!(
        j["unserved"],
        json!([{"key":"alpaca|equity|AAPL","kinds":["trade","day"]}])
    );

    unserved.mark(&equity("MSFT"), KindView::Quote);
    let keys: Vec<String> = unserved.view().into_iter().map(|u| u.key).collect();
    assert_eq!(keys, ["alpaca|equity|AAPL", "alpaca|equity|MSFT"]);

    unserved.forget(&aapl);
    assert_eq!(unserved.view().len(), 1);
    unserved.clear();
    assert!(unserved.view().is_empty());
}

#[test]
fn errors_and_views_pass_through() {
    let session = empty_session();
    let unserved = Unserved::default();
    let connection = connected();
    let view = status_view(&StatusInputs {
        connection: &connection,
        health: None,
        notices: &[],
        session: &session,
        unserved: &unserved,
        views_error: Some("views file unreadable"),
        save_error: None,
        action_error: Some("There is no view named X"),
    });
    assert_eq!(view.views_error.as_deref(), Some("views file unreadable"));
    assert_eq!(
        view.action_error.as_deref(),
        Some("There is no view named X")
    );
    assert_eq!(view.views.names, ["Main"]);
    assert_eq!(view.views.active, "Main");
}

fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("../src/fixtures/{name}.sample.ts"))
}

fn module<T: Serialize>(type_name: &str, binding: &str, value: &T) -> String {
    let json = serde_json::to_string_pretty(value).unwrap();
    format!(
        "import type {{ {type_name} }} from \"../wire\";\nexport const {binding}: {type_name} = {json};\n"
    )
}

fn check_fixture(name: &str, expected: &str) {
    let path = fixture_path(name);
    if std::env::var_os("UPDATE_FIXTURES").is_some() {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, expected).unwrap();
        return;
    }
    let actual = std::fs::read_to_string(&path).unwrap_or_default();
    assert_eq!(
        actual, expected,
        "{name}.sample.ts is out of date; run with UPDATE_FIXTURES=1"
    );
}

/// The status of an empty session with no health, in `connection`.
fn plain_status(connection: &Connection) -> StatusView {
    status_view(&StatusInputs {
        connection,
        health: None,
        notices: &[],
        session: &empty_session(),
        unserved: &Unserved::default(),
        views_error: None,
        save_error: None,
        action_error: None,
    })
}

#[test]
fn the_waiting_and_refused_samples_match_the_page_fixtures() {
    let waiting = plain_status(&Connection::Waiting {
        attempt: 2,
        retry_in: Duration::from_secs(4),
        after_loss: true,
        reason: "the daemon did not answer".into(),
    });
    let refused = plain_status(&Connection::Refused {
        reason: "No daemon binary is set".into(),
        after_loss: false,
    });
    check_fixture(
        "status.waiting",
        &module("StatusView", "statusWaiting", &waiting),
    );
    check_fixture(
        "status.refused",
        &module("StatusView", "statusRefused", &refused),
    );
}

#[test]
fn the_samples_match_the_page_fixtures() {
    let h = two_providers();
    let notices = notices_of(&[("alpaca", "symbol limit exceeded", 1_700_000_000_000_000_001)]);
    let session = empty_session();
    let mut unserved = Unserved::default();
    unserved.mark(&equity("TSLA"), KindView::Day);
    let connection = connected();
    let status: StatusView = status_view(&StatusInputs {
        connection: &connection,
        health: Some(&h),
        notices: &notices,
        session: &session,
        unserved: &unserved,
        views_error: None,
        save_error: None,
        action_error: None,
    });

    let aapl = equity("AAPL");
    let mut board = Board::new(Duration::from_secs(30));
    assert!(board.add(aapl.clone()));
    let ts = 1_700_000_000_000_000_000;
    board.apply(&trade(&aapl, 1, 97_120_500_000_000, ts));
    board.apply(&quote(&aapl, 2, 97_120_000_000_000, 97_121_000_000_000, ts));
    let rows = board.snapshot(Timestamp(ts));
    let row = wire_row(&rows[0]);

    check_fixture("status", &module("StatusView", "status", &status));
    check_fixture("row", &module("WireRow", "row", &row));
}
