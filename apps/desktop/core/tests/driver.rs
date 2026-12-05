//! The driver: the connection machine, the saved views and the board run
//! together against a fake daemon, on paused tokio time.

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use common::{
    Call, ConnectorLog, FakeConnector, Painted, RecordingPaint, SILENCE, SUBSCRIBE_TIMEOUT, Script,
    TestClock, add, config, connected, control, equity, health_view, settle, take_all, trade,
    write_views,
};
use datamancer_board::{ChangeUnavailable, DataKind, WireRow, WireState};
use datamancer_client::spec::AssetClassCfg;
use datamancer_core::{AssetClass, ControlKind, Instrument, MarketDataState, ProviderId};
use datamancer_desktop_core::daemon::SubscribeRefusal;
use datamancer_desktop_core::driver::{
    Command, DriverHandle, InstrumentArg, InstrumentError, driver,
};
use datamancer_desktop_core::machine::Failure;
use datamancer_desktop_core::status::{ConnectionView, KindView, UnservedView};
use tempfile::TempDir;

const AAPL_KEY: &str = "alpaca|equity|AAPL";
const ALL_KINDS: [DataKind; 3] = [DataKind::Trade, DataKind::Quote, DataKind::DayBar];

/// A driver running on the test's runtime, and what the test watches it by.
struct Run {
    handle: DriverHandle,
    paint: RecordingPaint,
    log: ConnectorLog,
    clock: TestClock,
    path: PathBuf,
    _dir: TempDir,
}

/// Starts a driver over `script`, with its views file at `path` inside a
/// fresh temporary folder (`views.json` when `None`).
fn start_at(script: Vec<Script>, path: Option<&str>, setup: impl FnOnce(&Path)) -> Run {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join(path.unwrap_or("views.json"));
    setup(&path);
    let (connector, log) = FakeConnector::new(script);
    let paint = RecordingPaint::default();
    let clock = TestClock::new();
    let (future, handle) = driver(connector, paint.clone(), config(Some(path.clone()), &clock));
    tokio::spawn(future);
    Run {
        handle,
        paint,
        log,
        clock,
        path,
        _dir: dir,
    }
}

/// Starts a driver over `script` with a view holding `symbols`.
fn start(script: Vec<Script>, symbols: &[Instrument]) -> Run {
    start_at(script, None, |path| {
        if !symbols.is_empty() {
            write_views(path, symbols);
        }
    })
}

/// Waits a little over one tick.
async fn one_tick() {
    tokio::time::sleep(Duration::from_millis(1_010)).await;
}

fn connecting(attempt: u32, after_loss: bool) -> ConnectionView {
    ConnectionView::Connecting {
        attempt,
        after_loss,
    }
}

/// The first back-off after a lost link, before it reconnects.
const LOSS_BACKOFF: Duration = Duration::from_secs(1);

/// The status a lost link shows while it waits out [`LOSS_BACKOFF`].
fn lost() -> ConnectionView {
    ConnectionView::Waiting {
        attempt: 1,
        retry_in_secs: 1,
        after_loss: true,
        reason: "The daemon stopped answering".into(),
    }
}

/// A link whose first subscribe is answered with the link lost.
fn link_lost_on_subscribe() -> Script {
    Script::Link {
        answer: Arc::new(|_, _| Err(SubscribeRefusal::LinkLost)),
        tell_realtime: false,
    }
}

/// Whether `painted` holds the loss, then the reconnect as attempt 2.
fn waited_then_reconnected(painted: &[ConnectionView]) -> bool {
    let Some(lost_at) = painted.iter().position(|c| *c == lost()) else {
        return false;
    };
    painted[lost_at..].contains(&connecting(2, true))
}

/// The last row painted for `key`, from the deltas in order.
fn last_row(paint: &RecordingPaint, key: &str) -> WireRow {
    paint
        .deltas()
        .iter()
        .flat_map(|d| d.changed.iter())
        .rfind(|r| r.key == key)
        .cloned()
        .unwrap_or_else(|| panic!("no row painted for {key}"))
}

fn subscribes_of(calls: &[Call], instrument: &Instrument) -> Vec<DataKind> {
    calls
        .iter()
        .filter_map(|c| match c {
            Call::Subscribe(i, k) if i == instrument => Some(*k),
            _ => None,
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn connects_after_one_retry() {
    let run = start(
        vec![
            Script::Fail(Failure::Retryable("not ready".into())),
            Script::link(),
        ],
        &[],
    );
    settle().await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    let connections: Vec<ConnectionView> = run
        .paint
        .statuses()
        .into_iter()
        .map(|s| s.connection)
        .collect();
    assert_eq!(
        connections,
        vec![
            connecting(1, false),
            ConnectionView::Waiting {
                attempt: 1,
                retry_in_secs: 1,
                after_loss: false,
                reason: "not ready".into(),
            },
            connecting(2, false),
            connected(),
        ]
    );
    assert_eq!(run.log.serials(), vec![1, 2]);
    assert_eq!(run.handle.status(), run.paint.last_status());
}

#[tokio::test(start_paused = true)]
async fn a_trade_reaches_the_page_within_a_second() {
    let aapl = equity("AAPL");
    let run = start(vec![Script::link()], std::slice::from_ref(&aapl));
    settle().await;
    let ts = run.clock.now().0;
    run.log
        .link(0)
        .events
        .unbounded_send(trade(&aapl, 1, 231_400_000_000, ts))
        .unwrap();
    one_tick().await;
    let deltas = run.paint.deltas();
    let last = deltas.last().expect("a delta was painted");
    assert_eq!(last.changed[0].key, AAPL_KEY);
    assert_eq!(last.changed[0].last.as_deref(), Some("231.4"));
    assert_eq!(last.changed[0].state, WireState::Live);

    let rows = run.handle.rows().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].last.as_deref(), Some("231.4"));
}

#[tokio::test(start_paused = true)]
async fn a_data_state_told_at_subscribe_is_kept() {
    let aapl = equity("AAPL");
    let run = start(
        vec![Script::Link {
            answer: take_all(),
            tell_realtime: true,
        }],
        std::slice::from_ref(&aapl),
    );
    one_tick().await;
    let row = last_row(&run.paint, AAPL_KEY);
    assert_eq!(row.trade_data_state, MarketDataState::Realtime);
    assert_eq!(row.quote_data_state, MarketDataState::Realtime);
    assert_eq!(row.day_data_state, MarketDataState::Realtime);
}

#[tokio::test(start_paused = true)]
async fn a_lost_stream_rebuilds_fresh_rows() {
    let aapl = equity("AAPL");
    let run = start(
        vec![Script::link(), Script::link()],
        std::slice::from_ref(&aapl),
    );
    settle().await;
    let first = run.log.link(0);
    let ts = run.clock.now().0;
    first
        .events
        .unbounded_send(trade(&aapl, 1, 231_400_000_000, ts))
        .unwrap();
    first
        .events
        .unbounded_send(control(
            ControlKind::fanout_error("alpaca", "symbol limit exceeded"),
            ts,
        ))
        .unwrap();
    one_tick().await;
    assert_eq!(last_row(&run.paint, AAPL_KEY).state, WireState::Live);
    assert_eq!(run.paint.last_status().notices.len(), 1);

    first.end_events();
    // A tick is a little longer than the back-off, so the reconnect is done.
    one_tick().await;
    let connections: Vec<ConnectionView> = run
        .paint
        .statuses()
        .into_iter()
        .map(|s| s.connection)
        .collect();
    assert!(waited_then_reconnected(&connections), "{connections:?}");
    assert_eq!(run.log.links(), 2);
    let row = last_row(&run.paint, AAPL_KEY);
    assert_eq!(row.state, WireState::AwaitingData);
    assert_eq!(row.trade_data_state, MarketDataState::Unknown);
    assert_eq!(row.last, None);
    let status = run.paint.last_status();
    assert_eq!(status.connection, connected());
    assert!(status.notices.is_empty(), "{:?}", status.notices);
    assert_eq!(subscribes_of(&run.log.link(1).calls(), &aapl), ALL_KINDS);
}

#[tokio::test(start_paused = true)]
async fn unserved_and_refused_kinds() {
    let aapl = equity("AAPL");
    let run = start(
        vec![Script::Link {
            answer: Arc::new(|_, kind| match kind {
                DataKind::Trade => Err(SubscribeRefusal::Unserved),
                DataKind::Quote => Err(SubscribeRefusal::Refused("not entitled".into())),
                _ => Ok(()),
            }),
            tell_realtime: false,
        }],
        std::slice::from_ref(&aapl),
    );
    one_tick().await;
    assert_eq!(
        run.paint.last_status().unserved,
        vec![UnservedView {
            key: AAPL_KEY.into(),
            kinds: vec![KindView::Trade],
        }]
    );
    let row = last_row(&run.paint, AAPL_KEY);
    assert_eq!(row.state, WireState::Refused);
    assert_eq!(row.state_detail.as_deref(), Some("not entitled"));
}

#[tokio::test(start_paused = true)]
async fn adding_saves_the_view_file() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    run.handle.send(add("MSFT"));
    one_tick().await;
    let file = datamancer_board::load(&run.path).unwrap();
    assert_eq!(file.views[0].symbols, vec![equity("MSFT")]);
    assert_eq!(file.active.as_deref(), Some("Main"));

    let msft = equity("MSFT");
    let row = last_row(&run.paint, "alpaca|equity|MSFT");
    assert_eq!(row.change_unavailable, Some(ChangeUnavailable::NoHistory));
    assert_eq!(subscribes_of(&run.log.link(0).calls(), &msft), ALL_KINDS);
    assert_eq!(run.paint.last_status().action_error, None);
}

#[tokio::test(start_paused = true)]
async fn the_views_folder_is_created_on_first_save() {
    let run = start_at(
        vec![Script::link()],
        Some("missing/deeper/views.json"),
        |_| {},
    );
    settle().await;
    assert!(!run.path.exists());
    run.handle.send(add("MSFT"));
    settle().await;
    assert!(run.path.exists());
    let file = datamancer_board::load(&run.path).unwrap();
    assert_eq!(file.views[0].symbols, vec![equity("MSFT")]);
}

#[tokio::test(start_paused = true)]
async fn a_newer_view_file_is_left_alone_and_reported() {
    let newer = br#"{"version": 99, "active": null, "views": []}"#;
    let run = start_at(vec![Script::link()], None, |path| {
        std::fs::write(path, newer).unwrap();
    });
    settle().await;
    let views_error = run.paint.last_status().views_error.expect("views_error");
    assert!(
        views_error.contains(&run.path.display().to_string()),
        "{views_error}"
    );
    run.handle.send(add("MSFT"));
    settle().await;
    assert_eq!(std::fs::read(&run.path).unwrap(), newer);
    let status = run.paint.last_status();
    assert_eq!(status.views_error.as_deref(), Some(views_error.as_str()));
    assert_eq!(status.action_error, None);
}

#[tokio::test(start_paused = true)]
async fn no_views_path_is_reported_and_nothing_is_saved() {
    let (connector, _log) = FakeConnector::new(vec![Script::link()]);
    let paint = RecordingPaint::default();
    let (future, handle) = driver(connector, paint.clone(), config(None, &TestClock::new()));
    tokio::spawn(future);
    settle().await;
    handle.send(add("MSFT"));
    settle().await;
    let status = paint.last_status();
    assert_eq!(
        status.views_error.as_deref(),
        Some("No data directory was found for saved views")
    );
    assert_eq!(status.action_error, None);
    assert_eq!(handle.rows().await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn duplicate_and_empty_adds_are_reported() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    run.handle.send(add("AAPL"));
    run.handle.send(add("AAPL"));
    settle().await;
    let action_error = run.paint.last_status().action_error.expect("action_error");
    assert!(
        action_error.contains("already on this view"),
        "{action_error}"
    );
    assert_eq!(action_error, "AAPL on alpaca is already on this view");

    run.handle.send(add("  "));
    settle().await;
    assert_eq!(
        run.paint.last_status().action_error.as_deref(),
        Some("A symbol is needed")
    );

    run.handle.send(add(" MSFT "));
    settle().await;
    assert_eq!(run.paint.last_status().action_error, None);
    let file = datamancer_board::load(&run.path).unwrap();
    assert_eq!(file.views[0].symbols, vec![equity("AAPL"), equity("MSFT")]);
}

#[tokio::test(start_paused = true)]
async fn a_fatal_failure_paints_refused_and_retry_now_tries_again() {
    let run = start(
        vec![
            Script::Fail(Failure::Fatal("version skew".into())),
            Script::link(),
        ],
        &[],
    );
    settle().await;
    assert_eq!(
        run.paint.last_status().connection,
        ConnectionView::Refused {
            reason: "version skew".into()
        }
    );
    tokio::time::sleep(Duration::from_mins(1)).await;
    assert_eq!(run.log.serials(), vec![1]);

    run.handle.send(Command::RetryNow);
    settle().await;
    assert_eq!(run.log.serials(), vec![1, 2]);
    assert_eq!(run.paint.last_status().connection, connected());
}

#[tokio::test(start_paused = true)]
async fn notices_are_repainted_when_they_change() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    run.log
        .link(0)
        .events
        .unbounded_send(control(
            ControlKind::fanout_error("alpaca", "symbol limit exceeded"),
            run.clock.now().0,
        ))
        .unwrap();
    one_tick().await;
    let notices = run.paint.last_status().notices;
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0].provider, "alpaca");
    assert_eq!(notices[0].message, "symbol limit exceeded");

    run.handle.send(Command::ClearNotices("alpaca".into()));
    settle().await;
    assert!(run.paint.last_status().notices.is_empty());
}

#[tokio::test(start_paused = true)]
async fn removing_unsubscribes_and_saves() {
    let aapl = equity("AAPL");
    let run = start(vec![Script::link()], std::slice::from_ref(&aapl));
    // Let the row reach the page first, so its removal is painted.
    one_tick().await;
    run.handle
        .send(Command::RemoveSymbol("alpaca|equity|NOPE".into()));
    run.handle.send(Command::RemoveSymbol(AAPL_KEY.into()));
    one_tick().await;
    let unsubscribed: Vec<DataKind> = run
        .log
        .link(0)
        .calls()
        .iter()
        .filter_map(|c| match c {
            Call::Unsubscribe(i, k) if *i == aapl => Some(*k),
            _ => None,
        })
        .collect();
    assert_eq!(unsubscribed, ALL_KINDS);
    assert!(run.handle.rows().await.is_empty());
    let file = datamancer_board::load(&run.path).unwrap();
    assert!(file.views[0].symbols.is_empty());
    assert!(
        run.paint
            .deltas()
            .iter()
            .any(|d| d.removed.contains(&AAPL_KEY.to_owned()))
    );
}

#[tokio::test(start_paused = true)]
async fn a_view_switch_subscribes_and_unsubscribes_the_difference() {
    let aapl = equity("AAPL");
    let msft = equity("MSFT");
    let run = start(vec![Script::link()], std::slice::from_ref(&aapl));
    settle().await;
    run.handle.send(Command::CreateView("Second".into()));
    run.handle.send(Command::RemoveSymbol(AAPL_KEY.into()));
    run.handle.send(add("MSFT"));
    run.handle.send(Command::SwitchView("Main".into()));
    run.handle.send(Command::SwitchView("Nowhere".into()));
    one_tick().await;
    let calls = run.log.link(0).calls();
    // AAPL: once at connect, once when Main comes back.
    assert_eq!(subscribes_of(&calls, &aapl).len(), 6);
    // MSFT: once when added to Second; unsubscribed when Main comes back.
    assert_eq!(subscribes_of(&calls, &msft), ALL_KINDS);
    assert_eq!(calls.last(), Some(&Call::Subscribe(aapl, DataKind::DayBar)));
    let status = run.paint.last_status();
    assert_eq!(status.views.active, "Main");
    assert_eq!(status.views.names, vec!["Main", "Second"]);
    assert_eq!(
        status.action_error.as_deref(),
        Some("There is no view named Nowhere")
    );
    let keys: Vec<String> = run.handle.rows().await.into_iter().map(|r| r.key).collect();
    assert_eq!(keys, vec![AAPL_KEY]);
}

/// Every connection state painted, in order.
fn connections(paint: &RecordingPaint) -> Vec<ConnectionView> {
    paint.statuses().into_iter().map(|s| s.connection).collect()
}

#[tokio::test(start_paused = true)]
async fn a_silent_daemon_is_treated_as_lost() {
    // The second connect never finishes, so the loss stays on show.
    let run = start(vec![Script::link()], &[]);
    settle().await;
    run.log
        .link(0)
        .health
        .unbounded_send(health_view(run.clock.now()))
        .unwrap();
    settle().await;
    assert_eq!(run.paint.last_status().providers.len(), 1);

    tokio::time::sleep(Duration::from_secs(9)).await;
    assert_eq!(run.paint.last_status().connection, connected());

    // Lost 10 s after the report, then waiting out the first back-off.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    let status = run.paint.last_status();
    assert_eq!(status.connection, lost());
    assert!(status.providers.is_empty(), "{:?}", status.providers);
    assert_eq!(run.log.serials(), vec![1]);

    tokio::time::sleep(LOSS_BACKOFF).await;
    assert_eq!(run.paint.last_status().connection, connecting(2, true));
    assert_eq!(run.log.serials(), vec![1, 2]);
}

#[tokio::test(start_paused = true)]
async fn health_views_keep_the_link_alive() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    let health = run.log.link(0).health;
    for _ in 0..6 {
        health.unbounded_send(health_view(run.clock.now())).unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
    // A health view repaints the status, so `Connected` may repeat; nothing
    // else may follow it.
    let painted = connections(&run.paint);
    assert_eq!(painted[0], connecting(1, false), "{painted:?}");
    assert!(
        painted[1..].iter().all(|c| *c == connected()),
        "{painted:?}"
    );
    assert_eq!(run.paint.last_status().providers.len(), 1);
    assert_eq!(run.log.serials(), vec![1]);
}

#[tokio::test(start_paused = true)]
async fn a_link_that_never_reported_health_is_not_judged_by_silence() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    tokio::time::sleep(Duration::from_mins(1)).await;
    assert_eq!(
        connections(&run.paint),
        vec![connecting(1, false), connected()]
    );
    assert_eq!(run.log.serials(), vec![1]);
}

#[tokio::test(start_paused = true)]
async fn a_closed_health_stream_after_a_report_still_times_out() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    let health = run.log.link(0).health;
    health.unbounded_send(health_view(run.clock.now())).unwrap();
    settle().await;
    health.close_channel();
    settle().await;
    assert_eq!(run.paint.last_status().connection, connected());

    // Lost 10 s after the report, then waiting out the first back-off.
    tokio::time::sleep(Duration::from_millis(10_500)).await;
    let status = run.paint.last_status();
    assert_eq!(status.connection, lost());
    assert!(status.providers.is_empty(), "{:?}", status.providers);
    assert_eq!(run.log.serials(), vec![1]);

    tokio::time::sleep(LOSS_BACKOFF).await;
    assert_eq!(run.paint.last_status().connection, connecting(2, true));
    assert_eq!(run.log.serials(), vec![1, 2]);
}

#[tokio::test(start_paused = true)]
async fn the_rebuilt_link_starts_unarmed() {
    let aapl = equity("AAPL");
    let run = start(
        vec![Script::link(), Script::link()],
        std::slice::from_ref(&aapl),
    );
    settle().await;
    let first = run.log.link(0);
    first
        .health
        .unbounded_send(health_view(run.clock.now()))
        .unwrap();
    // Lost 10 s after the report, reconnected after the first back-off.
    tokio::time::sleep(Duration::from_secs(12)).await;
    assert!(
        waited_then_reconnected(&connections(&run.paint)),
        "{:?}",
        connections(&run.paint)
    );
    assert_eq!(run.log.links(), 2);
    assert_eq!(subscribes_of(&run.log.link(1).calls(), &aapl), ALL_KINDS);
    // The lost link's streams are gone: nothing it sends can reach the board.
    assert!(
        first
            .health
            .unbounded_send(health_view(run.clock.now()))
            .is_err()
    );
    assert!(
        first
            .events
            .unbounded_send(trade(&aapl, 9, 1, run.clock.now().0))
            .is_err()
    );

    tokio::time::sleep(Duration::from_mins(1)).await;
    assert_eq!(run.paint.last_status().connection, connected());
    assert_eq!(run.log.serials(), vec![1, 2]);
}

/// The position of the first painted status after `from` whose connection
/// is `connection`.
fn first_status_at(log: &[Painted], from: usize, connection: &ConnectionView) -> Option<usize> {
    log.iter()
        .enumerate()
        .skip(from)
        .find(|(_, p)| matches!(p, Painted::Status(s) if s.connection == *connection))
        .map(|(i, _)| i)
}

#[tokio::test(start_paused = true)]
async fn after_a_reconnect_the_reset_rows_are_painted_before_connected() {
    let aapl = equity("AAPL");
    let run = start(
        vec![Script::link(), Script::link()],
        std::slice::from_ref(&aapl),
    );
    settle().await;
    let first = run.log.link(0);
    first
        .events
        .unbounded_send(trade(&aapl, 1, 231_400_000_000, run.clock.now().0))
        .unwrap();
    one_tick().await;
    assert_eq!(last_row(&run.paint, AAPL_KEY).state, WireState::Live);

    first.end_events();
    // The first back-off, then only what the reconnect itself paints.
    settle().await;
    tokio::time::sleep(LOSS_BACKOFF).await;
    let log = run.paint.log();
    let lost_at = first_status_at(&log, 0, &lost()).expect("the loss was painted");
    let reconnect =
        first_status_at(&log, lost_at, &connecting(2, true)).expect("the reconnect was painted");
    let connected = first_status_at(&log, reconnect, &connected()).expect("the reconnect finished");
    let reset = log[reconnect..connected].iter().any(|p| {
        matches!(p, Painted::Rows(d) if d.changed.iter().any(|r| r.key == AAPL_KEY && r.state == WireState::AwaitingData))
    });
    assert!(reset, "{log:?}");
}

#[tokio::test(start_paused = true)]
async fn a_subscribe_that_never_answers_ends_the_link() {
    let aapl = equity("AAPL");
    // The second connect never finishes, so the loss stays on show.
    let run = start(vec![Script::Hung], std::slice::from_ref(&aapl));
    settle().await;
    tokio::time::sleep(SUBSCRIBE_TIMEOUT + Duration::from_millis(10)).await;
    assert_eq!(run.paint.last_status().connection, lost());
    assert_eq!(run.log.serials(), vec![1]);
    tokio::time::sleep(LOSS_BACKOFF).await;
    assert_eq!(run.paint.last_status().connection, connecting(2, true));
    assert_eq!(run.log.serials(), vec![1, 2]);
    // Nothing more was sent down the stuck link.
    assert_eq!(
        run.log.link(0).calls(),
        vec![Call::Subscribe(aapl.clone(), DataKind::Trade)]
    );

    let rows = run.handle.rows().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, WireState::AwaitingData);
    run.handle.send(add("MSFT"));
    settle().await;
    assert_eq!(run.handle.rows().await.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_subscribe_answering_link_lost_ends_the_link_at_once() {
    let aapl = equity("AAPL");
    let run = start(vec![link_lost_on_subscribe()], std::slice::from_ref(&aapl));
    settle().await;
    assert_eq!(run.paint.last_status().connection, lost());
    assert_eq!(run.log.serials(), vec![1]);
    assert_eq!(run.log.link(0).calls().len(), 1);
    tokio::time::sleep(LOSS_BACKOFF).await;
    assert_eq!(run.paint.last_status().connection, connecting(2, true));
    assert_eq!(run.log.serials(), vec![1, 2]);
    let rows = run.handle.rows().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, WireState::AwaitingData);
    run.handle.send(add("MSFT"));
    settle().await;
    assert_eq!(run.handle.rows().await.len(), 2);
}

#[tokio::test(start_paused = true)]
async fn reads_and_commands_are_answered_while_a_connect_never_finishes() {
    let run = start(vec![], &[]);
    settle().await;
    assert!(run.handle.rows().await.is_empty());
    run.handle.send(Command::CreateView("Second".into()));
    settle().await;
    let status = run.paint.last_status();
    assert_eq!(status.connection, connecting(1, false));
    assert_eq!(status.views.names, vec!["Main", "Second"]);
}

#[tokio::test(start_paused = true)]
async fn a_symbol_added_while_disconnected_shows_at_once() {
    let run = start(vec![], &[]);
    settle().await;
    run.handle.send(add("AAPL"));
    settle().await;
    let rows = run.handle.rows().await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].key, AAPL_KEY);
    assert_eq!(rows[0].state, WireState::AwaitingData);
}

#[tokio::test(start_paused = true)]
async fn a_repeated_stale_health_view_does_not_rearm_the_watchdog() {
    let run = start(vec![Script::link(), Script::link()], &[]);
    settle().await;
    let stale = health_view(run.clock.now());
    run.log
        .link(0)
        .health
        .unbounded_send(stale.clone())
        .unwrap();
    // Lost at the silence limit, reconnected after the first back-off.
    tokio::time::sleep(SILENCE + LOSS_BACKOFF + Duration::from_secs(1)).await;
    assert_eq!(run.log.links(), 2);
    assert_eq!(run.paint.last_status().connection, connected());

    // The daemon still serves but publishes no new health: the new link
    // receives the last view again, and nothing after it.
    run.log.link(1).health.unbounded_send(stale).unwrap();
    settle().await;
    assert_eq!(run.paint.last_status().providers.len(), 1);
    tokio::time::sleep(Duration::from_mins(1)).await;
    assert_eq!(run.paint.last_status().connection, connected());
    assert_eq!(run.log.serials(), vec![1, 2]);
}

#[tokio::test(start_paused = true)]
async fn retry_and_clear_keep_an_action_error() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    run.handle.send(add("AAPL"));
    run.handle.send(add("AAPL"));
    run.handle.send(Command::RetryNow);
    run.handle.send(Command::ClearNotices("alpaca".into()));
    settle().await;
    assert_eq!(
        run.paint.last_status().action_error.as_deref(),
        Some("AAPL on alpaca is already on this view")
    );
}

#[tokio::test(start_paused = true)]
async fn a_save_failure_stays_until_a_save_succeeds() {
    let run = start_at(vec![Script::link()], Some("blocker/views.json"), |_| {});
    settle().await;
    // A file where the views folder should be makes every save fail.
    std::fs::write(run.path.parent().unwrap(), b"").unwrap();
    run.handle.send(add("AAPL"));
    settle().await;
    let saved = |run: &Run| run.paint.last_status().save_error;
    let reason = saved(&run).expect("save_error");
    assert!(reason.contains("blocker"), "{reason}");
    assert_eq!(run.paint.last_status().action_error, None);

    run.handle.send(Command::RetryNow);
    run.handle.send(Command::ClearNotices("alpaca".into()));
    settle().await;
    assert!(saved(&run).is_some());

    // A refused action shows beside it, and hides neither.
    run.handle.send(add("AAPL"));
    settle().await;
    assert_eq!(
        run.paint.last_status().action_error.as_deref(),
        Some("AAPL on alpaca is already on this view")
    );
    assert!(saved(&run).is_some());
    run.handle.send(add("MSFT"));
    settle().await;
    assert_eq!(run.paint.last_status().action_error, None);
    assert!(saved(&run).is_some());

    std::fs::remove_file(run.path.parent().unwrap()).unwrap();
    run.handle.send(add("TSLA"));
    settle().await;
    assert_eq!(saved(&run), None);
    let file = datamancer_board::load(&run.path).unwrap();
    assert_eq!(
        file.views[0].symbols,
        vec![equity("AAPL"), equity("MSFT"), equity("TSLA")]
    );
}

#[test]
fn an_empty_or_blank_symbol_names_no_instrument() {
    for symbol in ["", "   "] {
        let arg = InstrumentArg {
            provider: "alpaca".into(),
            asset_class: AssetClassCfg::Equity,
            symbol: symbol.into(),
        };
        assert_eq!(arg.instrument(), Err(InstrumentError::NoSymbol));
    }
    assert_eq!(InstrumentError::NoSymbol.to_string(), "A symbol is needed");
}

#[test]
fn instrument_arg_reads_the_page_shape() {
    let arg: InstrumentArg =
        serde_json::from_str(r#"{"provider":"alpaca","assetClass":"equity","symbol":" AAPL "}"#)
            .unwrap();
    assert_eq!(
        arg.instrument(),
        Ok(Instrument::new(
            ProviderId::new("alpaca"),
            AssetClass::Equity,
            "AAPL"
        ))
    );
    assert!(
        serde_json::from_str::<InstrumentArg>(
            r#"{"provider":"alpaca","assetClass":"Equity","symbol":"AAPL"}"#
        )
        .is_err()
    );
    assert!(
        serde_json::from_str::<InstrumentArg>(
            r#"{"provider":"alpaca","assetClass":"etf","symbol":"AAPL"}"#
        )
        .is_err()
    );
}

#[tokio::test(start_paused = true)]
async fn a_cheap_command_does_not_postpone_the_silence_verdict() {
    let (connector, log) = FakeConnector::new(vec![Script::link()]);
    let paint = RecordingPaint::default();
    let clock = TestClock::new();
    let (future, handle) = driver(connector, paint.clone(), config(None, &clock));
    tokio::spawn(future);
    settle().await;
    log.link(0)
        .health
        .unbounded_send(health_view(clock.now()))
        .unwrap();
    settle().await;
    // Last report at ~t0. A command 9 s later that does no daemon I/O.
    tokio::time::sleep(Duration::from_secs(9)).await;
    handle.send(Command::ClearNotices("nobody".into()));
    settle().await;
    // 11 s after the last report: past the 10 s promise.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_ne!(
        paint.last_status().connection,
        connected(),
        "still Connected 11 s after the last health report"
    );
}

#[tokio::test(start_paused = true)]
async fn a_link_lost_as_soon_as_made_waits_before_each_reconnect() {
    let dir = tempfile::TempDir::new().unwrap();
    let path = dir.path().join("views.json");
    common::write_views(&path, &[equity("AAPL")]);
    let (connector, log) = FakeConnector::new((0..200).map(|_| link_lost_on_subscribe()).collect());
    let paint = RecordingPaint::default();
    let clock = TestClock::new();
    let (future, _handle) = driver(connector, paint.clone(), config(Some(path), &clock));
    tokio::spawn(future);
    let started = tokio::time::Instant::now();
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert!(started.elapsed() <= Duration::from_millis(1));
    let connects = log.serials().len();
    assert!(
        connects < 5,
        "{connects} connects within 1 ms of paused time; no state ever reached Waiting: {:?}",
        paint
            .statuses()
            .iter()
            .filter(|s| matches!(s.connection, ConnectionView::Waiting { .. }))
            .count()
    );
}

#[tokio::test(start_paused = true)]
async fn a_live_daemon_after_a_wall_clock_step_back_is_not_reported_lost() {
    let run = start(vec![Script::link(), Script::link()], &[]);
    settle().await;
    let health = run.log.link(0).health;
    // One report, then the host's wall clock is stepped back 60 s (an NTP
    // step or a manual change). The daemon keeps publishing every second,
    // each view captured at its (now earlier) wall-clock time.
    health.unbounded_send(health_view(run.clock.now())).unwrap();
    settle().await;
    let step_back: i64 = 60_000_000_000;
    for _ in 0..30 {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let wall = datamancer_core::Timestamp(run.clock.now().0 - step_back);
        let _ = health.unbounded_send(health_view(wall));
    }
    settle().await;
    let connections = connections(&run.paint);
    assert!(
        connections[1..].iter().all(|c| *c == connected()),
        "a daemon publishing every second was reported lost: {connections:?}"
    );
    assert_eq!(run.log.serials(), vec![1]);
}

#[tokio::test(start_paused = true)]
async fn a_refused_start_shows_the_saved_views_rows() {
    let run = start(
        vec![Script::Fail(Failure::Fatal("skew".into()))],
        &[equity("AAPL")],
    );
    settle().await;
    assert!(matches!(
        run.paint.last_status().connection,
        ConnectionView::Refused { .. }
    ));
    run.handle.send(add("MSFT"));
    settle().await;
    let keys: Vec<String> = run.handle.rows().await.into_iter().map(|r| r.key).collect();
    assert_eq!(keys, vec!["alpaca|equity|AAPL", "alpaca|equity|MSFT"]);
}

#[tokio::test(start_paused = true)]
async fn a_health_silence_without_end_never_judges_the_link() {
    let (connector, log) = FakeConnector::new(vec![Script::link()]);
    let paint = RecordingPaint::default();
    let clock = TestClock::new();
    let config = config(None, &clock).with_health_silence(Duration::MAX);
    let (future, _handle) = driver(connector, paint.clone(), config);
    let task = tokio::spawn(future);
    settle().await;
    log.link(0)
        .health
        .unbounded_send(health_view(clock.now()))
        .unwrap();
    tokio::time::sleep(Duration::from_hours(1)).await;
    assert!(!task.is_finished());
    assert_eq!(paint.last_status().connection, connected());
}

fn add_from(provider: &str, symbol: &str) -> Command {
    Command::AddSymbol(InstrumentArg {
        provider: provider.into(),
        asset_class: AssetClassCfg::Equity,
        symbol: symbol.into(),
    })
}

#[tokio::test(start_paused = true)]
async fn an_add_without_a_provider_is_refused() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    run.handle.send(add_from("   ", "AAPL"));
    settle().await;
    assert_eq!(
        run.paint.last_status().action_error.as_deref(),
        Some("A provider is needed")
    );
    assert!(run.handle.rows().await.is_empty());
    assert!(run.log.link(0).calls().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_padded_provider_names_the_same_instrument() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    run.handle.send(add("AAPL"));
    run.handle.send(add_from(" alpaca ", " AAPL"));
    settle().await;
    assert_eq!(
        run.paint.last_status().action_error.as_deref(),
        Some("AAPL on alpaca is already on this view")
    );
    assert_eq!(run.handle.rows().await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn removing_a_row_that_is_not_on_the_view_is_reported() {
    let run = start(vec![Script::link()], &[]);
    settle().await;
    run.handle.send(add("AAPL"));
    run.handle.send(add("AAPL"));
    run.handle
        .send(Command::RemoveSymbol("alpaca|equity|GONE".into()));
    settle().await;
    assert_eq!(
        run.paint.last_status().action_error.as_deref(),
        Some("That row is not on this view")
    );
    assert_eq!(run.handle.rows().await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_removal_that_finds_the_connection_cut_loses_the_link() {
    let run = start(vec![Script::link(), Script::link()], &[equity("AAPL")]);
    settle().await;
    assert_eq!(run.paint.last_status().connection, connected());
    // Cut, with both streams left silent and no health seen: nothing but
    // the removal's own unsubscribe can tell.
    run.log.link(0).cut();
    run.handle.send(Command::RemoveSymbol(AAPL_KEY.into()));
    settle().await;
    assert_eq!(run.paint.last_status().connection, lost());
    assert!(run.handle.rows().await.is_empty());
}
