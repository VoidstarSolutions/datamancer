//! End-to-end tests against the scripted provider: the backfill seam over
//! the control socket and iceoryx2, the latest-value seed, the refusals for
//! an unowned and a disabled provider, health while trades flow, a provider's
//! change pushed to a session watching health, a removed
//! and a reconfigured provider reaching open sessions, shutdown with a
//! stalled consumer, a third client backfill waiting under
//! `max_concurrent_backfills`, a stalled query's slot and the daemon
//! answering behind it, the daemon answering while a subscribe waits for a
//! cold provider, a client's stream ending when its daemon is killed or shut
//! down, a client's link ending though a credential call hangs, a shutdown a
//! client asks for on its own connection, a feed that outlives its daemon,
//! one that subscribes a refused pair again when its provider is configured,
//! one whose backfill takes up across a restart where its data stopped and
//! one whose daemon stalls past the feed's unresponsive limit, and, with
//! feature `ws`, the backfill seam over WS, a shutdown that keeps what WS
//! sessions teed, a shutdown with a WS peer that reads nothing, a stream read
//! to its end behind a WS `close` and `capabilities` asked by instrument over
//! both transports. The daemon runs with `[provider.scripted]` as its only
//! provider, a credential store in the test's tempdir, and no `ALPACA_*`
//! variables, so the suite needs no network and no credentials.
//!
//! The daemon tests need a live **iceoryx2 runtime** and are `#[ignore]`d;
//! they share the daemon's single-instance lock, so run them one at a time:
//!
//! ```text
//! cargo test -p datamancerd --all-features --test scripted_e2e -- --ignored --test-threads=1
//! ```

#![cfg(feature = "scripted-provider")]
#![cfg(unix)]
#![forbid(unsafe_code)]

mod common;

use std::path::Path;
use std::time::{Duration, Instant};

use common::{Conn, Daemon, session_as};
use datamancer::transport::{DataServiceName, DataSubscriber, Polled};
use datamancer::{ControlKind, MarketEvent};
use datamancer_client::codes::{Code, Refusal, Verdict};
use datamancer_client::protocol::control::{Push, RequestId};
use iceoryx2::prelude::{Node, NodeBuilder, ipc_threadsafe};

/// Spawn a hermetic daemon whose only provider is the scripted one, with the
/// given `[provider.scripted]` knobs and further config sections.
fn spawn_scripted_daemon(dir: &Path, scripted: &str, sections: &str) -> Daemon {
    common::spawn_daemon(
        dir,
        common::unique_prefix(),
        &format!("[provider.scripted]\n{scripted}"),
        sections,
        common::daemon_command,
    )
}

/// The daemon command pins the credential store beside the config and
/// removes every `ALPACA_*` variable from the daemon's environment.
#[test]
fn a_daemon_command_pins_the_store_and_scrubs_the_env() {
    use std::ffi::OsStr;

    let dir = tempfile::tempdir().expect("tempdir");
    let config_path = dir.path().join("datamancerd.toml");
    let command = common::daemon_command(&config_path);
    let envs: Vec<(&OsStr, Option<&OsStr>)> = command.get_envs().collect();

    let store = dir.path().join("credentials.json");
    assert!(
        envs.contains(&(
            OsStr::new("DATAMANCER_CREDENTIALS_FILE"),
            Some(store.as_os_str())
        )),
        "{envs:?}"
    );
    let mode = dir.path().join("mode.toml");
    assert!(
        envs.contains(&(OsStr::new("DATAMANCER_MODE_FILE"), Some(mode.as_os_str()))),
        "{envs:?}"
    );
    for name in common::ALPACA_ENV {
        assert!(envs.contains(&(OsStr::new(name), None)), "{name}: {envs:?}");
    }
}

/// [`common::daemon_command`] with a paper key pair set in the daemon's
/// environment.
fn command_with_env_keys(config_path: &Path) -> std::process::Command {
    let mut command = common::daemon_command(config_path);
    command
        .env("ALPACA_PAPER_API_KEY_ID", "dummy-key-id")
        .env("ALPACA_PAPER_API_SECRET_KEY", "dummy-secret");
    command
}

/// A key pair in the daemon's environment provisions nothing: the credential
/// store is the only source of keys.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_daemon_given_only_env_keys_holds_none() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = common::spawn_daemon(
        dir.path(),
        common::unique_prefix(),
        "[provider.alpaca]\n",
        "",
        command_with_env_keys,
    );

    let reply = common::round_trip(daemon.socket(), r#"{"op":"provider-status"}"#);
    assert_eq!(reply["ok"], true, "{reply}");
    let brokerage = &reply["brokerages"][0];
    assert_eq!(brokerage["keys"], "none", "{reply}");
    assert_eq!(brokerage["entries"][0]["entry"], "alpaca", "{reply}");
    assert_eq!(
        brokerage["entries"][0]["held"],
        serde_json::Value::Null,
        "{reply}"
    );
}

fn now_nanos() -> i64 {
    i64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos(),
    )
    .expect("fits")
}

/// What one subscriber observed, in delivery order.
#[derive(Debug, Clone, PartialEq)]
enum Seen {
    /// `(price, source_ts, seq)`.
    Trade(f64, i64, u64),
    Gap,
}

impl Seen {
    fn is_gap(&self) -> bool {
        matches!(self, Seen::Gap)
    }
}

/// What one poll of a service that still has its publisher returned.
fn arrived(subscriber: &mut DataSubscriber) -> Vec<MarketEvent> {
    match subscriber.poll().expect("poll") {
        Polled::Events(events) => events,
        Polled::Closed { .. } => panic!("the service closed"),
    }
}

/// Poll until `want` data events (gaps count) have been seen or `budget`
/// elapses.
fn collect(
    subscriber: &mut datamancer::transport::DataSubscriber,
    want: usize,
    budget: Duration,
) -> Vec<Seen> {
    let deadline = Instant::now() + budget;
    let mut seen = Vec::new();
    while seen.len() < want && Instant::now() < deadline {
        for event in arrived(subscriber) {
            match event {
                MarketEvent::Trade(t) => {
                    seen.push(Seen::Trade(t.price.to_f64(), t.source_ts.0, t.seq.0));
                }
                MarketEvent::Control(c) => {
                    if matches!(c.kind, ControlKind::Gap { .. }) {
                        seen.push(Seen::Gap);
                    }
                }
                other => panic!("unexpected event on a trade subscription: {other:?}"),
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    seen
}

/// `subscribe` with `scope: live_backfill` against the scripted provider:
/// the client sees the history, then the live prints that arrived during the
/// backfill in arrival order, then the live tail, with one monotonic `seq`
/// and no `Gap`; the reply carries the backfill scope, and a second client
/// subscribing pure-live to the same pair is told the backfill scope.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    reason = "a handful of scripted prints; the indices are tiny"
)]
fn subscribe_live_backfill_serves_history_then_buffered_prints_then_live() {
    let dir = tempfile::tempdir().expect("tempdir");
    // 5 history prints after a 400 ms wait; a live print every 50 ms, so
    // several land while the backfill is in flight and are buffered.
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "history_prints = 5\nhistory_delay_ms = 400\nlive_interval_ms = 50\n",
        "",
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");

    let mut first = Conn::connect(daemon.socket());
    let mut subscriber = first.open_session("backfill-1", &node);
    let from = now_nanos() - 60_000_000_000;
    let subscribed_at = now_nanos();
    let reply = first.request(&format!(
        r#"{{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade","scope":"live_backfill","backfill_from":{from}}}"#
    ));
    assert_eq!(reply["ok"], true, "subscribe rejected: {reply}");
    assert_eq!(reply["scope"], "live_backfill", "{reply}");
    assert_eq!(reply["backfill_from"], from, "{reply}");
    assert!(
        reply.get("joined").is_none(),
        "the creator is not a joiner: {reply}"
    );
    assert!(
        reply.get("seed").is_none(),
        "a backfill never seeds: {reply}"
    );

    // A second client, pure-live on the same pair, is told the actual scope.
    let mut second = Conn::connect(daemon.socket());
    let _second_subscriber = second.open_session("live-2", &node);
    let reply = second
        .request(r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade"}"#);
    assert_eq!(reply["ok"], true, "second subscribe rejected: {reply}");
    assert_eq!(reply["scope"], "live_backfill", "{reply}");
    assert_eq!(reply["backfill_from"], from, "{reply}");
    assert_eq!(reply["joined"], true, "the joiner is told so: {reply}");

    // 5 history + at least 8 live prints (~400 ms of buffered prints plus a
    // live tail).
    let mut seen = collect(&mut subscriber, 5, Duration::from_secs(10));
    let history_seen_at = now_nanos();
    let rest = 13_usize.saturating_sub(seen.len());
    seen.extend(collect(&mut subscriber, rest, Duration::from_secs(10)));
    assert!(seen.len() >= 13, "too few events: {seen:?}");
    assert!(
        !seen.iter().any(Seen::is_gap),
        "no Gap at a healthy seam: {seen:?}"
    );

    let trades: Vec<(f64, i64, u64)> = seen
        .iter()
        .map(|s| match s {
            Seen::Trade(p, ts, seq) => (*p, *ts, *seq),
            Seen::Gap => unreachable!(),
        })
        .collect();
    // History first: prices 1..=5 at ascending source_ts inside the window
    // (the last one sits at the live edge, past the request time, and every
    // one precedes the first live print).
    let first_live_ts = trades[5].1;
    for (i, (price, ts, seq)) in trades.iter().take(5).enumerate() {
        assert!(
            (price - (1.0 + i as f64)).abs() < 1e-9,
            "history {i}: {trades:?}"
        );
        assert!(
            *ts >= from && *ts < first_live_ts,
            "history {i} ts: {trades:?}"
        );
        // The subscription's states take no seq: data starts at 0.
        assert_eq!(*seq, i as u64, "history seq: {trades:?}");
    }
    // Then the live prints, in arrival order, seq continuing after the
    // history.
    let live = &trades[5..];
    assert!(
        live[0].0 >= 100.0,
        "live tail starts after history: {trades:?}"
    );
    for (i, (price, ts, seq)) in live.iter().enumerate() {
        assert!(
            (price - (100.0 + i as f64)).abs() < 1e-9,
            "live {i}: {trades:?}"
        );
        assert!(
            *ts >= subscribed_at,
            "live {i} ts before subscribe: {trades:?}"
        );
        // The state the acknowledgement brought up takes no seq.
        assert_eq!(*seq, 5 + i as u64, "live seq: {trades:?}");
    }
    assert!(
        live[0].1 < history_seen_at,
        "the first live print should be buffered behind the history: {trades:?}"
    );

    drop((subscriber, second, first, node));
}

/// The seam on a cold provider socket: the scripted provider's
/// `subscribe` returns only after `connect_delay_ms` (the lazy connect, auth
/// and acknowledgement a first subscriber waits for) and emits nothing
/// before then. The daemon's reply waits for that return, the backfill's
/// live edge is fixed after it (the scripted history's last print sits at
/// `edge - 1`, so the edge is readable off the stream), every live print is
/// at or after the edge, `seq` has no trade-free slot, and no `Gap` is
/// emitted: no uncovered window between the history
/// and the first live print.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
#[allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    reason = "a handful of scripted prints; the indices are tiny"
)]
fn subscribe_live_backfill_fixes_its_edge_after_a_cold_socket_connects() {
    const CONNECT_DELAY_NS: i64 = 500_000_000;
    let dir = tempfile::tempdir().expect("tempdir");
    // 3 history prints after a 400 ms wait, a live print every 50 ms, and a
    // 500 ms "connect" before the first subscribe returns.
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "history_prints = 3\nhistory_delay_ms = 400\nlive_interval_ms = 50\nconnect_delay_ms = 500\n",
        "",
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("cold", &node);
    let from = now_nanos() - 60_000_000_000;
    let subscribed_at = now_nanos();
    let reply = conn.request(&format!(
        r#"{{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade","scope":"live_backfill","backfill_from":{from}}}"#
    ));
    let replied_at = now_nanos();
    assert_eq!(reply["ok"], true, "subscribe rejected: {reply}");
    assert_eq!(reply["scope"], "live_backfill", "{reply}");
    // The reply waited for the provider's acknowledgement.
    assert!(
        replied_at - subscribed_at >= CONNECT_DELAY_NS,
        "the subscribe must wait for the cold socket: {subscribed_at} -> {replied_at}"
    );

    // 3 history + at least 4 live prints.
    let seen = collect(&mut subscriber, 7, Duration::from_secs(10));
    assert!(seen.len() >= 7, "too few events: {seen:?}");
    assert!(
        !seen.iter().any(Seen::is_gap),
        "a cold socket is not loss, no Gap: {seen:?}"
    );
    let trades: Vec<(f64, i64, u64)> = seen
        .iter()
        .map(|s| match s {
            Seen::Trade(p, ts, seq) => (*p, *ts, *seq),
            Seen::Gap => unreachable!(),
        })
        .collect();
    for (i, (price, ts, seq)) in trades.iter().take(3).enumerate() {
        assert!(
            (price - (1.0 + i as f64)).abs() < 1e-9,
            "history {i}: {trades:?}"
        );
        assert!(*ts >= from, "history {i} ts: {trades:?}");
        // The subscription's states take no seq: data starts at 0.
        assert_eq!(*seq, i as u64, "history seq: {trades:?}");
    }
    // The live edge, read off the last history print: fixed after the
    // provider acknowledged the pair (at or after request + delay) and
    // before the reply went out.
    let edge = trades[2].1 + 1;
    assert!(
        edge >= subscribed_at + CONNECT_DELAY_NS,
        "the live edge must follow the acknowledgement: edge {edge}, request {subscribed_at}"
    );
    assert!(
        edge <= replied_at,
        "the live edge is fixed before the reply: edge {edge}, reply {replied_at}"
    );
    // Every live print is at or after the edge, in order, its seq right
    // after the history's.
    let live = &trades[3..];
    for (i, (price, ts, seq)) in live.iter().enumerate() {
        assert!(
            (price - (100.0 + i as f64)).abs() < 1e-9,
            "live {i}: {trades:?}"
        );
        assert!(
            *ts >= edge,
            "live {i} ts before the edge {edge}: {trades:?}"
        );
        assert_eq!(*seq, 3 + i as u64, "live seq: {trades:?}");
    }
    drop((subscriber, conn, node));
}

/// `subscribe` pure-live: `latest` seeds the stream with the scripted print
/// ahead of the live tail, and with it off the live tail comes first.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn subscribe_live_seeds_from_the_latest_knob() {
    for (latest, first_price) in [(true, 999.0), (false, 100.0)] {
        let dir = tempfile::tempdir().expect("tempdir");
        let daemon = spawn_scripted_daemon(
            dir.path(),
            &format!("latest = {latest}\nlive_interval_ms = 50\n"),
            "",
        );
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("iceoryx2 node");
        let mut conn = Conn::connect(daemon.socket());
        let mut subscriber = conn.open_session("seeded", &node);
        let reply = conn
            .request(r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade"}"#);
        assert_eq!(reply["ok"], true, "subscribe rejected: {reply}");
        assert_eq!(reply["scope"], "live", "{reply}");

        let seen = collect(&mut subscriber, 1, Duration::from_secs(10));
        assert!(
            matches!(seen.first(), Some(Seen::Trade(price, ..)) if (price - first_price).abs() < 1e-9),
            "latest = {latest}: {seen:?}"
        );
    }
}

/// `seed:false` opens a session with no data event ahead of the first live print,
/// a joiner asking for the seed is told the session's choice, and an explicit
/// `seed:true` on another pair delivers the latest value first.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn subscribe_seed_false_delivers_the_first_live_print_first() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = true\nlive_interval_ms = 300\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");

    let mut unseeded = Conn::connect(daemon.socket());
    let mut unseeded_sub = unseeded.open_session("unseeded", &node);
    let reply = unseeded.request(
        r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade","scope":"live","seed":false}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["scope"], "live", "{reply}");
    assert_eq!(reply["seed"], false, "{reply}");

    let mut joiner = Conn::connect(daemon.socket());
    let _joiner_sub = joiner.open_session("joiner", &node);
    let reply = joiner.request(
        r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade","seed":true}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["joined"], true, "{reply}");
    assert_eq!(reply["seed"], false, "{reply}");

    let seen = collect(&mut unseeded_sub, 1, Duration::from_secs(10));
    assert!(
        matches!(seen.first(), Some(Seen::Trade(price, ..)) if (price - 100.0).abs() < 1e-9),
        "the first event must be the first live print: {seen:?}"
    );

    let mut seeded = Conn::connect(daemon.socket());
    let mut seeded_sub = seeded.open_session("seeded", &node);
    let reply = seeded.request(
        r#"{"op":"subscribe","provider":"scripted","symbol":"MSFT","kind":"trade","seed":true}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(
        reply.get("seed").is_none(),
        "a seeded reply writes no seed: {reply}"
    );
    let seen = collect(&mut seeded_sub, 2, Duration::from_secs(10));
    assert!(seen.len() >= 2, "{seen:?}");
    // Only the order is pinned.
    let Seen::Trade(seed_price, seed_ts, seed_seq) = seen[0] else {
        panic!("seed first: {seen:?}");
    };
    assert!(
        (seed_price - 999.0).abs() < 1e-9 && seed_ts == 1,
        "seed first: {seen:?}"
    );
    assert!(
        matches!(seen[1], Seen::Trade(price, _, seq) if (price - 100.0).abs() < 1e-9 && seq > seed_seq),
        "then live: {seen:?}"
    );
}

/// A `seed:false` client joining an `always_on` seeding anchor before its seed
/// is delivered gets no seed: its first event is a live print.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_seed_false_joiner_of_a_seeding_anchor_starts_at_a_live_print() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "latest = true\nlatest_delay_ms = 5000\nlive_interval_ms = 8000\n",
        "[[startup_session]]\nprovider = \"scripted\"\nsymbol = \"AAPL\"\nkind = \"trade\"\nalways_on = true\n",
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("unseeded", &node);
    let reply = conn.request(
        r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade","seed":false}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["joined"], true, "{reply}");
    assert!(reply.get("seed").is_none(), "the anchor seeds: {reply}");

    let seen = collect(&mut subscriber, 1, Duration::from_secs(20));
    assert!(
        matches!(seen.first(), Some(Seen::Trade(price, ..)) if *price >= 100.0 && (price - 999.0).abs() > 1e-9),
        "the first event must be a live print, not the seed: {seen:?}"
    );
}

/// `subscribe` to an id no provider owns answers `unknown_provider`, and to a
/// compiled-in provider with no config section, `provider_disabled`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn subscribe_refuses_an_unowned_id_and_a_disabled_provider() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("refused", &node);

    for (provider, code) in [
        ("nobody", "unknown_provider"),
        ("alpaca", "provider_disabled"),
    ] {
        let reply = conn.request(&format!(
            r#"{{"op":"subscribe","provider":"{provider}","symbol":"AAPL","kind":"trade"}}"#
        ));
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["code"], code, "{reply}");
        assert_eq!(reply["verdict"], "refused", "{reply}");
    }
}

/// Each refusal says what it calls for. A second `subscribe` of a pair the
/// client holds as asked is `already_so` and says what the held subscription
/// opened; one with another scope is refused as `subscription_differs`; an
/// `unsubscribe` of a pair not held is `already_so`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_repeated_subscribe_is_answered_by_whether_it_asks_for_what_is_held() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("again", &node);

    let first = conn.request(&subscribe_line("AAPL"));
    assert_eq!(first["ok"], true, "{first}");

    let same = conn.request(&subscribe_line("AAPL"));
    assert_eq!(same["ok"], false, "{same}");
    assert_eq!(same["code"], "duplicate_subscription", "{same}");
    assert_eq!(same["verdict"], "already_so", "{same}");
    assert_eq!(first["scope"], "live", "{first}");
    assert_eq!(same["scope"], first["scope"], "{same} against {first}");

    let other = conn.request(
        r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade","seed":false}"#,
    );
    assert_eq!(other["ok"], false, "{other}");
    assert_eq!(other["code"], "subscription_differs", "{other}");
    assert_eq!(other["verdict"], "refused", "{other}");

    let unheld = conn
        .request(r#"{"op":"unsubscribe","provider":"scripted","symbol":"MSFT","kind":"trade"}"#);
    assert_eq!(unheld["ok"], false, "{unheld}");
    assert_eq!(unheld["code"], "not_subscribed", "{unheld}");
    assert_eq!(unheld["verdict"], "already_so", "{unheld}");

    // A held unseeded pair says so when asked again.
    let unseeded =
        r#"{"op":"subscribe","provider":"scripted","symbol":"MSFT","kind":"trade","seed":false}"#;
    let first = conn.request(unseeded);
    assert_eq!(first["ok"], true, "{first}");
    assert_eq!(first["seed"], false, "{first}");
    let same = conn.request(unseeded);
    assert_eq!(same["verdict"], "already_so", "{same}");
    for field in ["scope", "seed"] {
        assert_eq!(same[field], first[field], "{field}: {same} against {first}");
    }
}

/// A `live_backfill` start older than `[session] max_backfill_days` is refused
/// on the wire as `backfill_too_old`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn subscribe_refuses_a_backfill_older_than_the_limit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("aged", &node);

    let reply = conn.request(
        r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade","scope":"live_backfill","backfill_from":1}"#,
    );
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], "backfill_too_old", "{reply}");
}

/// An `open-query` request for `symbol`'s trades over a fixed window.
fn trade_query(symbol: &str) -> String {
    format!(
        r#"{{"op":"open-query","provider":"scripted","symbol":"{symbol}","kind":"trade","from":1000000000,"to":2000000000}}"#
    )
}

/// Open a [`trade_query`] for `symbol`, which the daemon must accept.
fn open_trade_query(conn: &mut Conn, symbol: &str) -> (u64, DataServiceName) {
    let reply = conn.request(&trade_query(symbol));
    assert_eq!(reply["ok"], true, "open-query rejected: {reply}");
    let service = reply["service"].as_str().expect("service name");
    let name = service
        .parse()
        .unwrap_or_else(|e| panic!("not a data-service name: {service}: {e}"));
    (reply["query"].as_u64().expect("query id"), name)
}

/// Every trade price a query delivers, read to the end of its stream, which
/// must arrive within 30 s and follow a terminal `SessionClosing`.
fn drain_trade_query(subscriber: &mut DataSubscriber) -> Vec<f64> {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut prices = Vec::new();
    let mut closing = false;
    loop {
        assert!(
            Instant::now() < deadline,
            "the stream did not end within 30 s, after {} trades",
            prices.len()
        );
        let Polled::Events(events) = subscriber.poll().expect("poll") else {
            break;
        };
        for event in events {
            assert!(!closing, "{event:?} after SessionClosing");
            match event {
                MarketEvent::Trade(t) => prices.push(t.price.to_f64()),
                MarketEvent::Control(c) if c.kind == ControlKind::SessionClosing => closing = true,
                MarketEvent::Control(_) => {}
                other => panic!("unexpected event on a trade query: {other:?}"),
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(closing, "the stream ended without SessionClosing");
    prices
}

/// A query whose fetch fails ends its service with no `SessionClosing`, so its
/// consumer cannot take it for an empty range, and it is reaped. Its session is
/// told the refusal, once.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_failed_query_ends_without_session_closing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "history_delay_ms = 0\nfailing_symbol = \"FAIL\"\n",
        "",
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut conn = session_as(&daemon, "asker");

    let (id, service) = open_trade_query(&mut conn, "FAIL");
    let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Polled::Events(events) = subscriber.poll().expect("poll") {
        assert!(events.is_empty(), "nothing is published: {events:?}");
        assert!(Instant::now() < deadline, "the service never closed");
        std::thread::sleep(Duration::from_millis(5));
    }

    wait_until_reaped(&daemon, id);
    let listed = conn.request(r#"{"op":"list-queries"}"#);
    assert_eq!(listed["queries"], serde_json::json!([]), "{listed}");
    let refusal = Refusal::new(
        Code::Provider,
        Verdict::Later,
        "provider scripted: scripted history failure for FAIL",
    );
    assert_eq!(conn.pushes, [Push::query_end(id, Err(refusal))]);
}

/// A query that delivers its whole range is told ended, once, with no refusal.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_delivered_query_is_told_ok() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_query_daemon(dir.path(), 3);
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut conn = session_as(&daemon, "asker");

    let (id, service) = open_trade_query(&mut conn, "AAPL");
    let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
    assert_eq!(drain_trade_query(&mut subscriber), [1.0, 2.0, 3.0]);

    wait_until_reaped(&daemon, id);
    conn.request(r#"{"op":"ping"}"#);
    assert_eq!(conn.pushes, [Push::query_end(id, Ok(()))]);
}

/// A query nobody attaches to is told ended once its grace is over, with no
/// refusal: its fetch did not fail.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_query_nobody_attaches_to_is_told_ended() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_query_daemon(dir.path(), 3);
    let mut conn = session_as(&daemon, "asker");

    let asked = Instant::now();
    let (id, _) = open_trade_query(&mut conn, "AAPL");
    conn.request(r#"{"op":"ping"}"#);
    assert_eq!(conn.pushes, [], "told ended before its grace was over");

    wait_until_reaped(&daemon, id);
    assert!(asked.elapsed() >= Duration::from_secs(5), "reaped early");
    conn.request(r#"{"op":"ping"}"#);
    assert_eq!(conn.pushes, [Push::query_end(id, Ok(()))]);
}

/// Poll `list-queries` until `id` is gone, within 30 s.
fn wait_until_reaped(daemon: &Daemon, id: u64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while is_listed(daemon, id) {
        assert!(Instant::now() < deadline, "query {id} never self-reaped");
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// A scripted daemon for the query tests: one query slot, a memory cache and
/// no fetch delay.
fn spawn_query_daemon(dir: &Path, prints: u32) -> Daemon {
    spawn_scripted_daemon(
        dir,
        &format!("history_delay_ms = 0\nhistory_prints = {prints}\n"),
        "[iceoryx2]\nmax_queries = 1\n\n[cache]\nbackend = \"memory\"\n",
    )
}

/// The scripted provider's upstream history fetches so far.
fn scripted_history_fetches(daemon: &Daemon) -> u64 {
    let reply = common::round_trip(daemon.socket(), r#"{"op":"snapshot"}"#);
    reply["snapshot"]["providers"]
        .as_array()
        .expect("providers array")
        .iter()
        .find(|provider| provider["provider"] == "scripted")
        .unwrap_or_else(|| panic!("no scripted provider: {reply}"))["history_fetches"]
        .as_u64()
        .expect("history_fetches")
}

/// Warm the cache with a query of `prints` trades, then run it again with the
/// attach delayed well past a cached read's end: every trade still arrives,
/// then `SessionClosing`, then the end of the stream.
fn assert_a_cached_query_survives_a_late_attach(prints: u32) {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_query_daemon(dir.path(), prints);
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut conn = session_as(&daemon, "asker");
    let expected: Vec<f64> = (1..=prints).map(f64::from).collect();

    let (warm, service) = open_trade_query(&mut conn, "AAPL");
    let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
    assert_eq!(drain_trade_query(&mut subscriber), expected);
    wait_until_reaped(&daemon, warm);
    let fetches = scripted_history_fetches(&daemon);
    assert!(fetches > 0, "the first query must reach the provider");

    let (_, service) = open_trade_query(&mut conn, "AAPL");
    std::thread::sleep(Duration::from_millis(300));
    let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
    assert_eq!(drain_trade_query(&mut subscriber), expected);
    assert_eq!(
        scripted_history_fetches(&daemon),
        fetches,
        "the window was not served from the cache"
    );
}

/// More trades than the data service's history and subscriber buffer hold.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_cached_query_is_held_for_a_late_attach() {
    assert_a_cached_query_survives_a_late_attach(100);
}

/// Few enough trades that the whole query fits in one burst.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_short_cached_query_is_held_for_a_late_attach() {
    assert_a_cached_query_survives_a_late_attach(3);
}

/// A query nobody attaches to holds its slot for the grace alone: the cap
/// refuses a second query meanwhile, the first is then reaped on its own with
/// its service gone, so a late attach fails, and the slot serves a new query.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_query_nobody_attaches_to_releases_its_slot() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_query_daemon(dir.path(), 3);
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut conn = session_as(&daemon, "asker");

    let (abandoned, service) = open_trade_query(&mut conn, "AAPL");
    let refused = conn.request(&trade_query("MSFT"));
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(refused["code"], "service_cap_exceeded", "{refused}");

    wait_until_reaped(&daemon, abandoned);
    assert!(
        DataSubscriber::open(&node, &service).is_err(),
        "attaching to a reaped query must fail"
    );

    let (_, service) = open_trade_query(&mut conn, "MSFT");
    let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
    assert_eq!(drain_trade_query(&mut subscriber), [1.0, 2.0, 3.0]);
}

/// A query waiting for its client does not hold up shutdown. The query is
/// still in flight long after its fetch ended, and the daemon then exits well
/// inside what is left of the grace.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn shutdown_does_not_wait_for_a_query_to_be_attached() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = spawn_query_daemon(dir.path(), 3);
    let mut conn = session_as(&daemon, "asker");
    let (id, _) = open_trade_query(&mut conn, "AAPL");
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        is_listed(&daemon, id),
        "the query must be waiting for its client"
    );

    daemon
        .shutdown_within(Duration::from_secs(4))
        .expect("the daemon shuts down cleanly within 4 s");
}

/// More trades than a query service's history and its subscriber's buffer
/// hold, so a subscriber that holds its port and does not read stalls the
/// query's pump in its send.
const STALL_PRINTS: u32 = 500;

/// A scripted daemon for the stalled-query tests: `max_queries` query slots,
/// a memory cache, [`STALL_PRINTS`] trades per query and a 2 s
/// `shutdown_timeout_secs`.
fn spawn_stall_daemon(dir: &Path, max_queries: usize) -> Daemon {
    common::spawn_daemon_with_server(
        dir,
        common::unique_prefix(),
        &format!("[provider.scripted]\nhistory_delay_ms = 0\nhistory_prints = {STALL_PRINTS}\n"),
        "shutdown_timeout_secs = 2",
        &format!("[iceoryx2]\nmax_queries = {max_queries}\n\n[cache]\nbackend = \"memory\"\n"),
        common::daemon_command,
    )
}

/// One request on a connection of its own; `None` if no reply arrives within
/// `timeout`.
fn request_within(socket: &Path, request: &str, timeout: Duration) -> Option<serde_json::Value> {
    use std::io::{BufRead, BufReader, Write};

    let mut stream = std::os::unix::net::UnixStream::connect(socket).expect("connect socket");
    stream
        .set_read_timeout(Some(timeout))
        .expect("read timeout");
    stream.write_all(request.as_bytes()).expect("write");
    stream.write_all(b"\n").expect("write nl");
    let mut reply = String::new();
    match BufReader::new(stream).read_line(&mut reply) {
        Ok(n) if n > 0 => Some(serde_json::from_str(&reply).expect("parse reply")),
        _ => None,
    }
}

/// Whether `list-queries` names `id`.
fn is_listed(daemon: &Daemon, id: u64) -> bool {
    let listed = common::round_trip(daemon.socket(), r#"{"op":"list-queries"}"#);
    listed["queries"]
        .as_array()
        .expect("queries array")
        .contains(&serde_json::json!(id))
}

/// A live count of the publishers on `service`.
fn publisher_count(
    node: &iceoryx2::node::Node<ipc_threadsafe::Service>,
    service: &DataServiceName,
) -> impl Fn() -> usize + use<> {
    let name: iceoryx2::prelude::ServiceName = service
        .to_string()
        .as_str()
        .try_into()
        .expect("service name");
    let data = node
        .service_builder(&name)
        .publish_subscribe::<datamancer::transport::DataPayload>()
        .open()
        .expect("data service");
    move || {
        use iceoryx2::service::port_factory::PortFactory as _;
        data.dynamic_config().number_of_publishers()
    }
}

/// Waits up to 5 s for `publishers` to reach zero.
fn assert_no_publisher_soon(publishers: impl Fn() -> usize) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while publishers() > 0 {
        assert!(
            Instant::now() < deadline,
            "the query's pump still holds its publisher"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A query whose subscriber holds its port and stops reading frees its
/// `max_queries` slot on `cancel-query`: the cancel answers `ok` at once, the
/// query leaves `list-queries`, a second cancel answers `unknown_query`, and
/// a new query opens and is served in full while the stalled subscriber
/// still holds its port.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_cancelled_stalled_query_frees_its_slot_at_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_stall_daemon(dir.path(), 1);
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut conn = session_as(&daemon, "asker");

    let (id, service) = open_trade_query(&mut conn, "AAPL");
    let _stalled = DataSubscriber::open(&node, &service).expect("subscriber");
    let publishers = publisher_count(&node, &service);
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        is_listed(&daemon, id),
        "the stalled query must be in flight"
    );
    assert_eq!(publishers(), 1, "the pump publishes");

    let cancel = format!(r#"{{"op":"cancel-query","query":{id}}}"#);
    let started = Instant::now();
    let cancelled = conn.request(&cancel);
    let took = started.elapsed();
    assert_eq!(cancelled["ok"], true, "{cancelled}");
    assert!(
        took < Duration::from_secs(2),
        "cancel-query answered after {took:?}"
    );
    assert!(!is_listed(&daemon, id), "a cancelled query is still listed");
    let again = conn.request(&cancel);
    assert_eq!(again["code"], "unknown_query", "{again}");
    assert_eq!(again["verdict"], "already_so", "{again}");
    assert_no_publisher_soon(publishers);

    let (_, service) = open_trade_query(&mut conn, "MSFT");
    let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
    assert_eq!(
        drain_trade_query(&mut subscriber).len(),
        STALL_PRINTS as usize
    );
}

/// A query whose subscriber holds its port and stops reading frees its
/// `max_queries` slot when its connection ends: the query leaves
/// `list-queries` and a new one opens.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_stalled_query_frees_its_slot_when_its_connection_ends() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_stall_daemon(dir.path(), 1);
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut opener = session_as(&daemon, "asker");
    let (id, service) = open_trade_query(&mut opener, "AAPL");
    let _stalled = DataSubscriber::open(&node, &service).expect("subscriber");
    let publishers = publisher_count(&node, &service);
    // Nothing reports a pump parked on the full queue; this outlasts filling it.
    std::thread::sleep(Duration::from_millis(500));
    assert!(
        is_listed(&daemon, id),
        "the stalled query must be in flight"
    );
    assert_eq!(publishers(), 1, "the pump publishes");

    drop(opener);
    let deadline = Instant::now() + Duration::from_secs(5);
    while is_listed(&daemon, id) {
        assert!(
            Instant::now() < deadline,
            "a stalled query kept its slot after its connection ended"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    assert_no_publisher_soon(publishers);

    let mut conn = session_as(&daemon, "later");
    open_trade_query(&mut conn, "MSFT");
}

/// With every `max_queries` slot held by a query whose subscriber holds its
/// port and does not read, the daemon still answers `ping`. The queries number
/// the test machine's parallelism plus one, so they outnumber the daemon
/// runtime's workers even if it has fewer than this machine reports.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn ping_answers_with_every_query_stalled() {
    let workers = std::thread::available_parallelism().map_or(4, std::num::NonZeroUsize::get);
    let dir = tempfile::tempdir().expect("tempdir");
    let stalled_queries = workers + 1;
    let daemon = spawn_stall_daemon(dir.path(), stalled_queries);
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut conn = session_as(&daemon, "asker");

    let mut stalled = Vec::new();
    for i in 0..stalled_queries {
        let (_, service) = open_trade_query(&mut conn, &format!("Q{i}"));
        stalled.push(DataSubscriber::open(&node, &service).expect("subscriber"));
    }
    std::thread::sleep(Duration::from_secs(1));

    let ping = request_within(daemon.socket(), r#"{"op":"ping"}"#, Duration::from_secs(5))
        .expect("ping did not answer with every query stalled");
    assert_eq!(ping["ok"], true, "{ping}");
}

/// A query whose subscriber holds its port and stops reading does not keep
/// the daemon from exiting on `shutdown`: `shutdown_timeout_secs` (2 s here)
/// bounds the whole exit, so it is gone within 4 s.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn shutdown_exits_with_a_stalled_query_consumer() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = spawn_stall_daemon(dir.path(), 1);
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut conn = session_as(&daemon, "asker");
    let (id, service) = open_trade_query(&mut conn, "AAPL");
    let _stalled = DataSubscriber::open(&node, &service).expect("subscriber");
    std::thread::sleep(Duration::from_millis(500));
    assert!(is_listed(&daemon, id), "the query must still be in flight");

    daemon
        .shutdown_within(Duration::from_secs(4))
        .expect("the daemon shuts down cleanly within 4 s");
}

/// The next trade on `events`, skipping controls.
#[cfg(feature = "ws")]
async fn next_trade(
    events: &mut (impl futures::Stream<Item = MarketEvent> + Unpin),
) -> datamancer::Trade {
    use futures::StreamExt as _;

    let trade = async {
        loop {
            match events.next().await.expect("stream ended") {
                MarketEvent::Trade(trade) => break trade,
                MarketEvent::Control(_) => {}
                other => panic!("unexpected event on a trade subscription: {other:?}"),
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), trade)
        .await
        .expect("no trade arrived")
}

/// A name no other WS connection of this run says `hello` with.
#[cfg(feature = "ws")]
fn ws_client_name() -> String {
    use std::sync::atomic::{AtomicU32, Ordering};

    static NAMED: AtomicU32 = AtomicU32::new(0);
    format!("ws-{}", NAMED.fetch_add(1, Ordering::Relaxed))
}

/// A typed client connected to the scripted daemon's WS listener, once it is
/// up.
#[cfg(feature = "ws")]
async fn connect_ws(
    port: u16,
) -> (
    datamancer_client::ws::WsClient,
    <datamancer_client::ws::WsClient as datamancer_client::Client>::Events,
) {
    use datamancer_client::Client as _;
    use datamancer_client::ws::{WsClient, WsConfig};

    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let mut config = WsConfig::new(format!("ws://127.0.0.1:{port}/"), ws_client_name());
        config.event_buffer = 256;
        match WsClient::connect(config).await {
            Ok(connected) => return connected,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("ws never became ready: {e}"),
        }
    }
}

/// `subscribe` over WS against the scripted provider: the creator reads the
/// backfill it opened, then its history and a live print under one `seq` whose
/// only hole is the provider's connect control; a pure-live joiner reads the
/// session's scope and receives trades. Dropping the joiner's client ends its
/// session, whose stream ends with its `SessionClosing`.
#[tokio::test]
#[cfg(feature = "ws")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn ws_subscribe_replies_with_the_scope_and_streams_history_then_live() {
    use datamancer::{EventKind, Instrument, LiveScope, ProviderId, Subscribed, Timestamp};
    use datamancer_client::Client as _;
    use datamancer_client::spec::SubscriptionSpec;

    const PORT: u16 = 19023;

    let dir = tempfile::tempdir().expect("tempdir");
    let _daemon = spawn_scripted_daemon(
        dir.path(),
        "history_prints = 3\nhistory_delay_ms = 200\nlive_interval_ms = 50\n",
        &format!("[ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {PORT}\n"),
    );
    let instrument = Instrument::from_static(ProviderId::from_static("scripted"), "AAPL");
    let spec = SubscriptionSpec::new(instrument, EventKind::Trade);
    let from = Timestamp(now_nanos() - 60_000_000_000);
    let backfill = LiveScope::backfill(from);

    let (creator, mut events) = connect_ws(PORT).await;
    let created = creator
        .subscribe(&spec.clone().with_backfill_from(from))
        .await
        .expect("subscribe");
    assert_eq!(created, Subscribed::created(backfill));

    let (joiner, mut joiner_events) = connect_ws(PORT).await;
    assert_eq!(
        joiner.subscribe(&spec).await.expect("join"),
        Subscribed::joined(backfill).with_backfill_in_flight()
    );

    // The subscription's states take no seq.
    for (seq, price) in [(0, 1.0), (1, 2.0), (2, 3.0), (3, 100.0)] {
        let trade = next_trade(&mut events).await;
        assert!((trade.price.to_f64() - price).abs() < 1e-9, "{trade:?}");
        assert_eq!(trade.seq.0, seq, "{trade:?}");
    }
    next_trade(&mut joiner_events).await;

    drop(joiner);
    trades_to_the_closing(joiner_events).await;
}

/// Subscribe `conn`'s session pure-live to scripted `AAPL` trades.
fn subscribe_aapl(conn: &mut Conn) {
    let reply = conn.request(&subscribe_line("AAPL"));
    assert_eq!(reply["ok"], true, "subscribe rejected: {reply}");
}

/// The scripted provider's entry in a `health` reply.
fn scripted_health(conn: &mut Conn) -> serde_json::Value {
    let reply = conn.request(r#"{"op":"health"}"#);
    assert_eq!(reply["ok"], true, "health rejected: {reply}");
    scripted_entry(&reply)
}

/// The scripted provider's entry in the health view `reply` carries.
fn scripted_entry(reply: &serde_json::Value) -> serde_json::Value {
    reply["health"]["providers"]
        .as_array()
        .expect("providers")
        .iter()
        .find(|p| p["provider"] == "scripted")
        .cloned()
        .unwrap_or_else(|| panic!("scripted is not enumerated: {reply}"))
}

/// The `connection` of the one authoritative session in a `snapshot` reply.
fn session_connection(conn: &mut Conn) -> serde_json::Value {
    let reply = conn.request(r#"{"op":"snapshot"}"#);
    assert_eq!(reply["ok"], true, "snapshot rejected: {reply}");
    let sessions = reply["snapshot"]["authoritative_sessions"]
        .as_array()
        .expect("authoritative_sessions");
    assert_eq!(sessions.len(), 1, "{reply}");
    sessions[0]["connection"].clone()
}

/// Trades seen within `window`.
fn trades_within(
    subscriber: &mut datamancer::transport::DataSubscriber,
    window: Duration,
) -> usize {
    collect(subscriber, usize::MAX, window)
        .iter()
        .filter(|s| !s.is_gap())
        .count()
}

/// While scripted trades flow, `health` reads the provider `connected` and
/// the session's connection is up.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn health_reads_connected_while_scripted_trades_flow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 20\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("health", &node);
    subscribe_aapl(&mut conn);

    let seen = collect(&mut subscriber, 3, Duration::from_secs(10));
    assert!(seen.len() >= 3, "trades never flowed: {seen:?}");
    assert_eq!(scripted_health(&mut conn)["state"], "connected");
    assert!(
        session_connection(&mut conn).get("up").is_some(),
        "the session is not up"
    );
}

/// How long apart two `health` replies are asked for to tell whether the
/// provider has settled.
const HEALTH_POLL: Duration = Duration::from_millis(100);

/// The scripted provider's entry once it reads `state` and two consecutive
/// `health` replies agree on it.
fn settled_scripted_health(conn: &mut Conn, state: &str) -> serde_json::Value {
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut last = scripted_health(conn);
    loop {
        std::thread::sleep(HEALTH_POLL);
        let next = scripted_health(conn);
        if next == last && next["state"] == state {
            return next;
        }
        assert!(Instant::now() < deadline, "health never settled: {next}");
        last = next;
    }
}

/// The scripted provider's entry in each health view `conn` has been pushed,
/// in order.
fn pushed_scripted_entries(conn: &Conn) -> Vec<serde_json::Value> {
    let views = conn.pushes.iter().filter_map(|push| match push {
        Push::Health { view, .. } => Some(view),
        _ => None,
    });
    views
        .map(|view| {
            let scripted = view.providers.iter();
            let mut scripted = scripted.filter(|p| p.provider.as_str() == "scripted");
            let entry = scripted.next().expect("scripted is enumerated");
            serde_json::to_value(entry).expect("encodes")
        })
        .collect()
}

/// A session watching health is pushed the view when a provider changes, and
/// nothing while trades flow and only the clock moves.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_provider_change_is_pushed_and_a_clock_tick_is_not() {
    const QUIET: Duration = Duration::from_millis(500);

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 20\n", "");
    let mut conn = session_as(&daemon, "watcher");
    subscribe_aapl(&mut conn);
    // The subscribe's own changes come first.
    let connected = settled_scripted_health(&mut conn, "connected");

    let reply = conn.request(r#"{"op":"watch-health"}"#);
    assert_eq!(reply["ok"], true, "watch-health rejected: {reply}");
    assert_eq!(scripted_entry(&reply), connected);
    std::thread::sleep(QUIET);
    conn.request(r#"{"op":"ping"}"#);
    let none: [serde_json::Value; 0] = [];
    assert_eq!(
        pushed_scripted_entries(&conn),
        none,
        "pushed with no change"
    );

    let mut admin = Conn::connect(daemon.socket());
    let reply = admin.request(r#"{"op":"remove-provider","provider":"scripted"}"#);
    assert_eq!(reply["ok"], true, "remove-provider rejected: {reply}");
    // A tick partway through the removal may push a view before the last one.
    let disabled = settled_scripted_health(&mut conn, "disabled");
    let deadline = Instant::now() + Duration::from_secs(5);
    while pushed_scripted_entries(&conn).last() != Some(&disabled) {
        assert!(Instant::now() < deadline, "the change was never pushed");
        std::thread::sleep(HEALTH_POLL);
        conn.request(r#"{"op":"ping"}"#);
    }
    let pushed = pushed_scripted_entries(&conn);
    std::thread::sleep(QUIET);
    conn.request(r#"{"op":"ping"}"#);
    assert_eq!(pushed_scripted_entries(&conn), pushed, "pushed again");
}

/// Run a query of scripted `AAPL` trades to its end: one successful history
/// fetch.
fn fetch_aapl(daemon: &Daemon, conn: &mut Conn, node: &Node<ipc_threadsafe::Service>) {
    let (id, service) = open_trade_query(conn, "AAPL");
    let mut subscriber = DataSubscriber::open(node, &service).expect("subscriber");
    assert_eq!(drain_trade_query(&mut subscriber), [1.0, 2.0, 3.0]);
    wait_until_reaped(daemon, id);
}

/// A session watching health is pushed nothing for a history fetch that
/// succeeds as the last one did, though `health` shows the later time.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_healthy_fetch_sends_no_health_push() {
    // More than two of the daemon's 200 ms publish intervals.
    const QUIET: Duration = Duration::from_millis(500);

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon =
        spawn_scripted_daemon(dir.path(), "history_delay_ms = 0\nhistory_prints = 3\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut conn = session_as(&daemon, "watcher");
    // The first outcome on the surface is a change, so it comes first.
    fetch_aapl(&daemon, &mut conn, &node);
    let mut last = scripted_health(&mut conn)["surfaces"]["history"].clone();
    assert_eq!(last["state"], "ok", "{last}");
    let reply = conn.request(r#"{"op":"watch-health"}"#);
    assert_eq!(reply["ok"], true, "watch-health rejected: {reply}");

    for _ in 0..2 {
        fetch_aapl(&daemon, &mut conn, &node);
        std::thread::sleep(QUIET);
        let next = scripted_health(&mut conn)["surfaces"]["history"].clone();
        assert_eq!(next["state"], "ok", "{next}");
        assert!(
            next["at"].as_i64() > last["at"].as_i64(),
            "the fetch did not conclude: {next} after {last}"
        );
        last = next;
    }
    let pushed = pushed_scripted_entries(&conn);
    assert!(pushed.is_empty(), "a fetch was pushed: {pushed:?}");
}

/// A session watching health is pushed nothing for a history fetch that fails
/// as the last one did, though `health` shows the later times.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_fetch_failing_as_before_sends_no_health_push() {
    // More than two of the daemon's 200 ms publish intervals.
    const QUIET: Duration = Duration::from_millis(500);

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "history_delay_ms = 0\nhistory_prints = 3\nfailing_symbol = \"FAIL\"\n",
        "",
    );
    let mut conn = session_as(&daemon, "watcher");
    let fail = |conn: &mut Conn| {
        let (id, _service) = open_trade_query(conn, "FAIL");
        wait_until_reaped(&daemon, id);
    };
    // The first outcome on the surface is a change, so it comes first.
    fail(&mut conn);
    let mut last = scripted_health(&mut conn);
    assert_eq!(last["surfaces"]["history"]["state"], "failing", "{last}");
    let reply = conn.request(r#"{"op":"watch-health"}"#);
    assert_eq!(reply["ok"], true, "watch-health rejected: {reply}");

    for _ in 0..2 {
        fail(&mut conn);
        std::thread::sleep(QUIET);
        let next = scripted_health(&mut conn);
        for at in ["/surfaces/history/at", "/notices/0/at"] {
            let time = |entry: &serde_json::Value| entry.pointer(at)?.as_i64();
            let [before, after] = [&last, &next].map(time);
            assert!(after > before, "{at} did not move: {next} after {last}");
        }
        last = next;
    }
    let pushed = pushed_scripted_entries(&conn);
    assert!(pushed.is_empty(), "a repeat was pushed: {pushed:?}");
}

/// `remove-provider scripted` stops an open session's trades, with the
/// session down on a provider disconnect whose cause is `disabled`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn remove_provider_takes_open_sessions_down_as_disabled() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 20\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("removed", &node);
    subscribe_aapl(&mut conn);
    let seen = collect(&mut subscriber, 3, Duration::from_secs(10));
    assert!(seen.len() >= 3, "trades never flowed: {seen:?}");

    let reply = conn.request(r#"{"op":"remove-provider","provider":"scripted"}"#);
    assert_eq!(reply["ok"], true, "remove-provider rejected: {reply}");
    // Drain what was in flight, then expect silence.
    trades_within(&mut subscriber, Duration::from_millis(300));
    let after = trades_within(&mut subscriber, Duration::from_millis(500));
    assert_eq!(after, 0, "trades still flow after remove-provider");

    let connection = session_connection(&mut conn);
    assert_eq!(connection["down"]["cause"], "disabled", "{connection}");
    assert_eq!(scripted_health(&mut conn)["state"], "disabled");
}

/// `configure-provider scripted` after `remove-provider scripted` resumes an
/// open session's trades, and `health` reads the provider connected again.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn configure_after_remove_resumes_open_sessions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 20\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("resumed", &node);
    subscribe_aapl(&mut conn);
    let seen = collect(&mut subscriber, 3, Duration::from_secs(10));
    assert!(seen.len() >= 3, "trades never flowed: {seen:?}");

    let reply = conn.request(r#"{"op":"remove-provider","provider":"scripted"}"#);
    assert_eq!(reply["ok"], true, "remove-provider rejected: {reply}");
    trades_within(&mut subscriber, Duration::from_millis(300));
    assert_eq!(scripted_health(&mut conn)["state"], "disabled");

    let reply = conn.request(
        r#"{"op":"configure-provider","provider":"scripted","settings":{"latest":false,"live_interval_ms":20}}"#,
    );
    assert_eq!(reply["ok"], true, "configure-provider rejected: {reply}");
    let resumed = trades_within(&mut subscriber, Duration::from_secs(1));
    assert!(
        resumed >= 10,
        "a 20 ms interval should resume many trades in 1 s, got {resumed}"
    );
    assert_eq!(scripted_health(&mut conn)["state"], "connected");
    assert!(
        session_connection(&mut conn).get("up").is_some(),
        "the session is not up"
    );
}

/// `configure-provider scripted` with a new `live_interval_ms` reaches a
/// session that is already open.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn configure_provider_reaches_an_open_sessions_live_interval() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 2000\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("reconfigured", &node);
    subscribe_aapl(&mut conn);
    // Let the subscribe land before the change.
    std::thread::sleep(Duration::from_millis(300));

    let reply = conn.request(
        r#"{"op":"configure-provider","provider":"scripted","settings":{"latest":false,"live_interval_ms":20}}"#,
    );
    assert_eq!(reply["ok"], true, "configure-provider rejected: {reply}");
    let seen = trades_within(&mut subscriber, Duration::from_secs(1));
    assert!(
        seen >= 10,
        "a 20 ms interval should give many trades in 1 s, got {seen}"
    );
}

/// A client whose subscriber holds its port and stops reading does not keep
/// the daemon from exiting on `shutdown`: `shutdown_timeout_secs` (2 s here)
/// bounds the whole exit, so it is gone within 4 s.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn shutdown_exits_with_a_stalled_client_consumer() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = common::spawn_daemon_with_server(
        dir.path(),
        common::unique_prefix(),
        "[provider.scripted]\nlatest = false\nlive_interval_ms = 1\n",
        "shutdown_timeout_secs = 2",
        "",
        common::daemon_command,
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _stalled = conn.open_session("stalled", &node);
    subscribe_aapl(&mut conn);
    // Never poll: let every buffer between the provider and the port fill.
    std::thread::sleep(Duration::from_secs(3));

    daemon
        .shutdown_within(Duration::from_secs(4))
        .expect("the daemon shuts down cleanly within 4 s");
}

/// A WebSocket connection to the daemon that is the session `client` and takes
/// little that it has not read.
#[cfg(feature = "ws")]
async fn raw_ws_session(
    port: u16,
    client: &str,
) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
    use futures::{SinkExt as _, StreamExt as _};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let deadline = Instant::now() + Duration::from_secs(10);
    let tcp = loop {
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_recv_buffer_size(2048).expect("receive buffer");
        match socket.connect(addr).await {
            Ok(tcp) => break tcp,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("ws never became ready: {e}"),
        }
    };
    let mut request = format!("ws://{addr}/")
        .into_client_request()
        .expect("request");
    request.headers_mut().insert(
        "sec-websocket-protocol",
        datamancer::transport_ws::WS_SUBPROTOCOL
            .parse()
            .expect("header"),
    );
    let (mut ws, _) = tokio_tungstenite::client_async(request, tcp)
        .await
        .expect("handshake");
    let hello = format!(r#"{{"op":"hello","client":"{client}","id":1}}"#);
    ws.send(Message::text(hello)).await.expect("send");
    let welcome = ws.next().await.expect("open").expect("read");
    let welcome: serde_json::Value =
        serde_json::from_str(welcome.to_text().expect("text")).expect("json");
    assert_eq!(welcome["ok"], true, "{welcome}");
    ws
}

/// Wait until a subscription has lost events its one session had no room for.
#[cfg(feature = "ws")]
fn wait_until_events_are_lost(socket: &Path) {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let reply = common::round_trip(socket, r#"{"op":"snapshot"}"#);
        let lost = &reply["snapshot"]["authoritative_sessions"][0]["fanout_lost"];
        if lost.as_u64().is_some_and(|lost| lost > 0) {
            return;
        }
        assert!(Instant::now() < deadline, "no event was lost: {reply}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// A WS session whose peer has stopped reading, so that its close cannot send
/// the tail of its stream, does not keep the daemon from exiting on `shutdown`:
/// `shutdown_timeout_secs` (4 s here) bounds the whole exit, so it is gone
/// within 5 s.
#[tokio::test(flavor = "multi_thread")]
#[cfg(feature = "ws")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn shutdown_exits_with_a_ws_session_whose_peer_reads_nothing() {
    use futures::SinkExt as _;
    use tokio_tungstenite::tungstenite::Message;

    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19047;
    let mut daemon = common::spawn_daemon_with_server(
        dir.path(),
        common::unique_prefix(),
        "[provider.scripted]\nlatest = false\nlive_interval_ms = 1\n",
        "shutdown_timeout_secs = 4",
        &format!("[ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {port}\nchannel_depth = 1\n"),
        logged_command,
    );
    let mut peer = raw_ws_session(port, "stalled").await;
    for id in 2..18 {
        let subscribe = format!(
            r#"{{"op":"subscribe","provider":"scripted","symbol":"S{id}","kind":"trade","id":{id}}}"#
        );
        peer.send(Message::text(subscribe)).await.expect("send");
    }
    wait_until_events_are_lost(daemon.socket());

    daemon
        .shutdown_within(Duration::from_secs(5))
        .expect("the daemon shuts down cleanly within its budget");
    let log = std::fs::read_to_string(dir.path().join("daemon.log")).expect("daemon log");
    assert!(
        log.contains("client-close-timeout"),
        "the session's stream was not held up: {log}"
    );
}

/// A client whose subscriber holds its port and stops reading leaves no pump
/// behind once it is closed: `close` answers at once, nothing publishes on
/// its data service within 5 s of the reply, and the daemon then closes the
/// connection, round after round.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_closed_client_with_a_stalled_consumer_leaves_no_pump() {
    use iceoryx2::service::port_factory::PortFactory as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    for round in 0..3 {
        let mut conn = Conn::connect(daemon.socket());
        let reply = conn.hello(&format!("stalled-{round}"));
        assert_eq!(reply["ok"], true, "hello rejected: {reply}");
        let service = reply["service"].as_str().expect("service name").to_string();
        let name: datamancer::transport::DataServiceName =
            service.parse().expect("a data-service name");
        let _stalled =
            datamancer::transport::DataSubscriber::open(&node, &name).expect("subscriber");
        subscribe_aapl(&mut conn);
        // Never poll: let the queue fill so the pump waits on it.
        std::thread::sleep(Duration::from_secs(1));

        let service_name: iceoryx2::prelude::ServiceName =
            service.as_str().try_into().expect("service name");
        let data = node
            .service_builder(&service_name)
            .publish_subscribe::<datamancer::transport::DataPayload>()
            .open()
            .expect("data service");
        let publishers = || data.dynamic_config().number_of_publishers();
        assert_eq!(publishers(), 1, "round {round}: the pump publishes");

        close_session(&mut conn);
        // The close gives the stalled reader its 2 s, then aborts the pump.
        let deadline = Instant::now() + Duration::from_secs(5);
        while publishers() > 0 {
            assert!(
                Instant::now() < deadline,
                "round {round}: a publisher outlived its closed client"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(
            conn.is_closed_by_the_daemon(),
            "round {round}: the connection outlived its session"
        );
    }
}

/// How long the scripted provider takes to connect in the cold-subscribe
/// tests.
const COLD_CONNECT: Duration = Duration::from_secs(3);

/// A scripted daemon whose every subscribe waits [`COLD_CONNECT`] for the
/// provider.
fn spawn_cold_daemon(dir: &Path) -> Daemon {
    spawn_scripted_daemon(dir, "connect_delay_ms = 3000\n", "")
}

/// A `subscribe` to scripted `symbol` trades.
fn subscribe_line(symbol: &str) -> String {
    format!(r#"{{"op":"subscribe","provider":"scripted","symbol":"{symbol}","kind":"trade"}}"#)
}

/// An `unsubscribe` from scripted `symbol` trades.
fn unsubscribe_line(symbol: &str) -> String {
    format!(r#"{{"op":"unsubscribe","provider":"scripted","symbol":"{symbol}","kind":"trade"}}"#)
}

/// `close` `conn`'s session, which must answer `ok` within a second.
fn close_session(conn: &mut Conn) {
    let started = Instant::now();
    let reply = conn.request(r#"{"op":"close"}"#);
    let took = started.elapsed();
    assert_eq!(reply["ok"], true, "close rejected: {reply}");
    assert!(
        took < Duration::from_secs(1),
        "close answered after {took:?}"
    );
}

/// Send `request` on `conn` from a thread of its own; the thread returns the
/// reply, or `None` if the connection closed first, and how long it took.
fn request_in_background(
    conn: Conn,
    request: String,
) -> std::thread::JoinHandle<(Option<serde_json::Value>, Duration)> {
    std::thread::spawn(move || {
        let mut conn = conn;
        let started = Instant::now();
        let reply = conn.try_request(&request);
        (reply, started.elapsed())
    })
}

/// What the scripted provider has been asked for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ScriptedCalls {
    /// Subscribes made, each counted before the provider's connect.
    subscribes: u64,
    /// Subscriptions released.
    unsubscribes: u64,
    /// Pairs with a session open on the provider.
    active: u64,
}

impl ScriptedCalls {
    /// Whether every subscribe made has been released, and no pair is open.
    fn none_held(self) -> bool {
        self.subscribes == self.unsubscribes && self.active == 0
    }
}

/// The scripted provider's counts from a `snapshot`, or `None` if the daemon
/// does not answer it within `timeout`.
fn scripted_calls(socket: &Path, timeout: Duration) -> Option<ScriptedCalls> {
    let reply = request_within(socket, r#"{"op":"snapshot"}"#, timeout)?;
    let scripted = reply["snapshot"]["providers"]
        .as_array()
        .expect("providers")
        .iter()
        .find(|p| p["provider"] == "scripted")
        .unwrap_or_else(|| panic!("scripted is not enumerated: {reply}"));
    let count = |field: &str| {
        scripted[field]
            .as_u64()
            .unwrap_or_else(|| panic!("no {field} count: {scripted}"))
    };
    Some(ScriptedCalls {
        subscribes: count("subscribes"),
        unsubscribes: count("unsubscribes"),
        active: count("active_subscriptions"),
    })
}

/// Wait until the scripted provider holds no subscription and has been asked
/// for nothing more for half a second. Returns how many subscribes it was
/// asked for in all.
fn wait_until_none_held(socket: &Path, budget: Duration) -> u64 {
    const QUIET: Duration = Duration::from_millis(500);

    let deadline = Instant::now() + budget;
    let mut last = None;
    let mut since = Instant::now();
    loop {
        let calls = scripted_calls(socket, Duration::from_secs(5)).expect("snapshot");
        if last != Some(calls) {
            last = Some(calls);
            since = Instant::now();
        }
        if calls.none_held() && since.elapsed() >= QUIET {
            return calls.subscribes;
        }
        assert!(
            Instant::now() < deadline,
            "the provider still holds subscriptions: {calls:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// Wait until the scripted provider has been asked for `count` subscribes,
/// which each happen before the provider's connect. Every read is a `snapshot`
/// of its own that must answer within a second, so a daemon that stops
/// answering fails here.
fn wait_for_subscribes(socket: &Path, count: u64) {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        // A snapshot the daemon is slow to answer counts as "not yet".
        if scripted_calls(socket, Duration::from_secs(1))
            .is_some_and(|calls| calls.subscribes >= count)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{count} subscribes never reached the provider"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Poll `subscriber`, at least once, until a `SessionClosing` arrives, or the
/// service closes or `budget` elapses first. Returns whether it arrived.
fn saw_session_closing(subscriber: &mut DataSubscriber, budget: Duration) -> bool {
    let deadline = Instant::now() + budget;
    loop {
        match subscriber.poll().expect("poll") {
            Polled::Events(events) => {
                if events.iter().any(|event| {
                    matches!(event, MarketEvent::Control(c) if matches!(c.kind, ControlKind::SessionClosing))
                }) {
                    return true;
                }
            }
            Polled::Closed { .. } => return false,
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// `ping` answers while another client's first subscribe waits for a cold
/// provider, and that subscribe still answers only once the provider has the
/// pair.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn ping_answers_during_a_cold_subscribe() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("cold", &node);
    let subscribe = request_in_background(conn, subscribe_line("AAPL"));
    wait_for_subscribes(daemon.socket(), 1);

    let ping = request_within(daemon.socket(), r#"{"op":"ping"}"#, Duration::from_secs(1))
        .expect("ping did not answer during a cold subscribe");
    assert_eq!(ping["ok"], true, "{ping}");

    let (reply, took) = subscribe.join().expect("subscribe thread");
    let reply = reply.expect("subscribe reply");
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(
        took >= COLD_CONNECT,
        "the reply must wait for the provider: {took:?}"
    );
}

/// A `health` on a link's admin handle answers while a subscribe on the same
/// link's client waits for a cold provider.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn admin_calls_run_beside_a_subscribe() {
    use datamancer_client::app::{Ensure, EnsureConfig, SpawnConfig};
    use datamancer_client::{Client as _, Connect as _};

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let mut spawn = SpawnConfig::new("/nonexistent");
    spawn.log_path = Some(dir.path().join("ensure.log"));
    let mut cfg = EnsureConfig::new(spawn, "beside");
    cfg.control_socket = Some(daemon.socket().to_owned());
    let link = Ensure::new(cfg).connect(1).await.expect("connect");
    let client = link.client.clone();
    let subscribe = tokio::spawn(async move {
        let spec: datamancer_client::spec::SubscriptionSpec =
            serde_json::from_str(r#"{"provider":"scripted","symbol":"AAPL","kind":"trade"}"#)
                .expect("spec");
        let started = Instant::now();
        let reply = client.subscribe(&spec).await;
        (reply, started.elapsed())
    });
    let socket = daemon.socket().to_owned();
    tokio::task::spawn_blocking(move || wait_for_subscribes(&socket, 1))
        .await
        .expect("the subscribe reaches the provider");

    let health = tokio::time::timeout(Duration::from_secs(1), link.admin.health())
        .await
        .expect("health did not answer during a cold subscribe");
    health.expect("health");
    assert!(!subscribe.is_finished(), "the subscribe did not wait");

    let (reply, took) = subscribe.await.expect("subscribe task");
    reply.expect("subscribe");
    assert!(
        took >= COLD_CONNECT,
        "the reply must wait for the provider: {took:?}"
    );
}

/// A second client's subscribe to another pair, sent while the first
/// client's subscribe waits for a cold provider, waits for its own connect
/// only.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn another_clients_subscribe_is_not_held_by_a_cold_subscribe() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut first = Conn::connect(daemon.socket());
    let _first_subscriber = first.open_session("first", &node);
    let mut second = Conn::connect(daemon.socket());
    let _second_subscriber = second.open_session("second", &node);

    let held = request_in_background(first, subscribe_line("AAPL"));
    wait_for_subscribes(daemon.socket(), 1);
    let started = Instant::now();
    let reply = second.request(&subscribe_line("MSFT"));
    let took = started.elapsed();
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(
        took < COLD_CONNECT + Duration::from_secs(2),
        "the second subscribe waited behind the first: {took:?}"
    );

    let (reply, _) = held.join().expect("subscribe thread");
    assert_eq!(reply.expect("first reply")["ok"], true);
}

/// `shutdown` while a subscribe waits for a cold provider: the daemon exits
/// in bounded time, and the subscribe answers `ok`, `session_closed` or
/// `shutting_down`, or its connection closes with the daemon.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn shutdown_exits_with_a_subscribe_in_flight() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("cold", &node);
    let subscribe = request_in_background(conn, subscribe_line("AAPL"));
    wait_for_subscribes(daemon.socket(), 1);

    daemon
        .shutdown_within(Duration::from_secs(8))
        .expect("the daemon shuts down cleanly within 8 s");
    let (reply, _) = subscribe.join().expect("subscribe thread");
    if let Some(reply) = reply {
        assert!(
            reply["ok"] == true
                || reply["code"] == "session_closed"
                || reply["code"] == "shutting_down",
            "{reply}"
        );
    }
}

/// `close` while the session's subscribe waits for a cold provider answers at
/// once, the subscribe answers `session_closed`, and the daemon then closes
/// the connection.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_client_closed_during_its_subscribe_reports_session_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("closed", &node);
    let subscribe = conn.send(&subscribe_line("AAPL"));
    wait_for_subscribes(daemon.socket(), 1);

    close_session(&mut conn);
    let reply = conn.wait(subscribe).expect("subscribe reply");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], "session_closed", "{reply}");
    assert!(
        conn.is_closed_by_the_daemon(),
        "the connection outlived its session"
    );
}

/// An `unsubscribe` waiting behind its pair's cold subscribe is answered
/// `session_closed` when the client is closed, without waiting for the
/// provider's connect.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_client_closed_behind_a_queued_unsubscribe_reports_session_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("x", &node);
    let subscribe = conn.send(&subscribe_line("AAPL"));
    wait_for_subscribes(daemon.socket(), 1);
    let unsubscribe = conn.send(&unsubscribe_line("AAPL"));

    let started = Instant::now();
    close_session(&mut conn);
    let reply = conn.wait(unsubscribe).expect("unsubscribe reply");
    let took = started.elapsed();
    let first = conn.wait(subscribe).expect("subscribe reply");
    assert_eq!(first["code"], "session_closed", "{first}");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], "session_closed", "{reply}");
    assert!(
        took < Duration::from_secs(2),
        "the answer waited for the provider's connect: {took:?}"
    );
}

/// While a session's subscribe waits for a cold provider, an `unsubscribe` of
/// that pair sent behind it waits for it and then takes the pair down; an
/// `unsubscribe` of another pair, and `ping`, answer at once.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn an_unsubscribe_waits_behind_its_own_pairs_cold_subscribe_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("x", &node);
    let subscribe = conn.send(&subscribe_line("AAPL"));
    wait_for_subscribes(daemon.socket(), 1);
    let queued = Instant::now();
    let unsubscribe = conn.send(&unsubscribe_line("AAPL"));

    let started = Instant::now();
    let other = conn.request(&unsubscribe_line("MSFT"));
    let took = started.elapsed();
    assert_eq!(other["code"], "not_subscribed", "{other}");
    assert!(
        took < Duration::from_secs(1),
        "an unsubscribe of another pair waited behind the subscribe: {took:?}"
    );

    let ping = request_within(daemon.socket(), r#"{"op":"ping"}"#, Duration::from_secs(1))
        .expect("ping did not answer behind a waiting unsubscribe");
    assert_eq!(ping["ok"], true, "{ping}");

    let reply = conn.wait(subscribe).expect("subscribe reply");
    assert_eq!(reply["ok"], true, "{reply}");
    let reply = conn.wait(unsubscribe).expect("unsubscribe reply");
    let took = queued.elapsed();
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(
        took >= Duration::from_secs(1),
        "the unsubscribe must wait behind its pair's subscribe: {took:?}"
    );
    assert_eq!(
        wait_until_none_held(daemon.socket(), Duration::from_secs(5)),
        1
    );
}

/// [`common::daemon_command`] with the daemon's log, at `debug`, written to
/// `daemon.log` beside the config.
fn logged_command(config_path: &Path) -> std::process::Command {
    let log = std::fs::File::create(config_path.with_file_name("daemon.log")).expect("log file");
    let mut command = common::daemon_command(config_path);
    command
        .env("RUST_LOG", "datamancerd=debug")
        .env("NO_COLOR", "1")
        .stdout(log);
    command
}

/// `shutdown` while one client's subscribe waits on a provider whose connect
/// takes a minute, and another client was closed during such a subscribe: no
/// client's close waits for that connect, the tap log is flushed before any
/// client's sink, and the daemon exits inside its 10 s `shutdown_timeout_secs`
/// with the trades of a session that was streaming in the log.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn shutdown_flushes_the_tap_log_with_a_subscribe_in_flight() {
    use datamancer::storage::{TursoTapLog, TursoTapLogConfig};
    use datamancer::{EventKind, Instrument, ProviderId, ReplayRequest, TapLog as _};

    let dir = tempfile::tempdir().expect("tempdir");
    let tap_path = dir.path().join("taplog.db");
    let mut daemon = common::spawn_daemon_with_server(
        dir.path(),
        common::unique_prefix(),
        "[provider.scripted]\nlatest = false\nlive_interval_ms = 20\n",
        "shutdown_timeout_secs = 10",
        &format!(
            "[tap_log]\nbackend = \"embedded\"\npath = \"{}\"\n",
            tap_path.display()
        ),
        logged_command,
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut tapped = conn.open_session("tapped", &node);
    let reply = conn.request(
        r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade","persistence":"tap_only"}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(
        trades_within(&mut tapped, Duration::from_secs(2)) > 0,
        "the tapped session streams nothing"
    );
    let reply = conn.request(
        r#"{"op":"configure-provider","provider":"scripted","settings":{"latest":false,"live_interval_ms":20,"connect_delay_ms":60000}}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    let mut slow = Conn::connect(daemon.socket());
    let _slow_subscriber = slow.open_session("slow", &node);
    slow.send(&subscribe_line("MSFT"));
    let mut closing_conn = Conn::connect(daemon.socket());
    let _closing = closing_conn.open_session("closing", &node);
    closing_conn.send(&subscribe_line("GOOG"));
    wait_for_subscribes(daemon.socket(), 3);
    close_session(&mut closing_conn);

    daemon
        .shutdown_within(Duration::from_secs(9))
        .expect("the daemon shuts down cleanly within 9 s");
    let log = std::fs::read_to_string(dir.path().join("daemon.log")).expect("daemon log");
    let phases = log
        .lines()
        .find(|line| line.contains("drain phases"))
        .unwrap_or_else(|| panic!("no drain phases logged:\n{log}"));
    let first_flush = phases.find("tap-log-flush");
    let sink_flush = phases.find("client-flush:");
    assert!(
        first_flush.is_some() && first_flush < sink_flush,
        "the tap log must be flushed before the clients' sinks: {phases}"
    );
    assert!(phases.contains("client-close:slow"), "{phases}");
    assert!(
        !phases.contains("client-close-timeout"),
        "a close waited for the provider's connect: {phases}"
    );
    assert!(!log.contains("drain exceeded timeout"), "{log}");

    let replayed = tokio::runtime::Runtime::new()
        .expect("runtime")
        .block_on(async {
            use futures::StreamExt as _;

            let log = TursoTapLog::open(TursoTapLogConfig::embedded(&tap_path))
                .await
                .expect("open tap log");
            let mut events = log
                .as_replay_source()
                .open(ReplayRequest {
                    instruments: vec![Instrument::from_static(
                        ProviderId::from_static("scripted"),
                        "AAPL",
                    )],
                    kinds: vec![EventKind::Trade],
                    from: datamancer::Timestamp(0),
                    to: datamancer::Timestamp(i64::MAX),
                })
                .await
                .expect("replay");
            let mut replayed = 0_u64;
            while events.next().await.transpose().expect("replay").is_some() {
                replayed += 1;
            }
            replayed
        });
    assert!(replayed > 0, "the tap log holds no trades");
}

/// A client closed while its subscribe waits on a slow provider frees its
/// `max_clients` slot once its close ends, before the provider's connect
/// returns, and the subscription that connect returns is released: with a cap
/// of 1, the next `hello` is admitted while the connect still runs.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_client_closed_mid_subscribe_frees_its_slot_and_leaves_no_provider_subscription() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = common::spawn_daemon_with_server(
        dir.path(),
        common::unique_prefix(),
        "[provider.scripted]\nconnect_delay_ms = 3000\n",
        "max_clients = 1\n",
        "",
        common::daemon_command,
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("closed", &node);
    let subscribe = conn.send(&subscribe_line("AAPL"));
    wait_for_subscribes(daemon.socket(), 1);
    close_session(&mut conn);
    let reply = conn.wait(subscribe).expect("subscribe reply");
    assert_eq!(reply["code"], "session_closed", "{reply}");

    let mut conn = Conn::connect(daemon.socket());
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let reply = conn.hello("next");
        if reply["ok"] == true {
            break;
        }
        assert_eq!(reply["code"], "service_cap_exceeded", "{reply}");
        assert!(
            Instant::now() < deadline,
            "the closed client held its slot for the provider's connect"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    let made = wait_until_none_held(daemon.socket(), COLD_CONNECT + Duration::from_secs(3));
    assert_eq!(made, 1, "the closed client's subscribe is the only one");
}

/// `close` on an idle session ends its stream with `SessionClosing`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_closed_idle_client_ends_with_session_closing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("idle", &node);
    close_session(&mut conn);
    assert!(
        saw_session_closing(&mut subscriber, Duration::from_secs(5)),
        "no SessionClosing after close"
    );
}

/// `close` during the session's first subscribe, which waits for a cold
/// provider, answers at once, the subscribe answers `session_closed`, and the
/// stream ends with `SessionClosing` before the connect returns.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_session_closed_during_a_cold_subscribe_ends_with_session_closing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("cold", &node);
    let subscribe = conn.send(&subscribe_line("AAPL"));
    wait_for_subscribes(daemon.socket(), 1);

    close_session(&mut conn);
    let reply = conn.wait(subscribe).expect("subscribe reply");
    assert_eq!(reply["code"], "session_closed", "{reply}");
    assert!(
        saw_session_closing(&mut subscriber, Duration::from_secs(2)),
        "no SessionClosing while the provider's connect still runs"
    );
}

/// The client names `list-clients` lists.
fn listed_clients(daemon: &Daemon) -> serde_json::Value {
    common::round_trip(daemon.socket(), r#"{"op":"list-clients"}"#)["clients"].take()
}

/// Wait up to 5 s until `list-clients` lists no client.
fn wait_until_no_client(daemon: &Daemon) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while listed_clients(daemon) != serde_json::json!([]) {
        assert!(Instant::now() < deadline, "a client is still listed");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// A connection's EOF ends its own session, not a later one under the same
/// client name on another connection: with the first still being torn down
/// when its connection ends, the second stays listed and keeps streaming.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_connection_eof_leaves_a_client_reopened_under_its_name() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");

    // Its consumer never reads, so its teardown is still running, and its
    // connection still open, when the connection ends below.
    let mut opener = Conn::connect(daemon.socket());
    let _stalled = opener.open_session("x", &node);
    subscribe_aapl(&mut opener);
    std::thread::sleep(Duration::from_secs(1));
    close_session(&mut opener);
    wait_until_no_client(&daemon);

    let mut reopened = Conn::connect(daemon.socket());
    let mut subscriber = reopened.open_session("x", &node);
    subscribe_aapl(&mut reopened);
    drop(opener);

    // Read past what was buffered before the EOF was handled.
    trades_within(&mut subscriber, Duration::from_millis(500));
    assert_eq!(listed_clients(&daemon), serde_json::json!(["x"]));
    assert!(
        trades_within(&mut subscriber, Duration::from_secs(2)) > 0,
        "the reopened client stopped streaming"
    );
}

/// A name a live session has is refused `later` to another connection, and is
/// free once that session has ended.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_second_hello_under_a_live_name_is_refused_later() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\n", "");
    let first = session_as(&daemon, "twin");

    let mut second = Conn::connect(daemon.socket());
    let refused = second.hello("twin");
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(refused["code"], "duplicate_client", "{refused}");
    assert_eq!(refused["verdict"], "later", "{refused}");
    assert_eq!(listed_clients(&daemon), serde_json::json!(["twin"]));

    drop(first);
    wait_until_no_client(&daemon);
    let accepted = second.hello("twin");
    assert_eq!(accepted["ok"], true, "{accepted}");
}

/// A session's connection ending ends the session and every query opened on
/// it, stalled ones included.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn eof_ends_the_session_and_its_queries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_stall_daemon(dir.path(), 2);
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("x", &node);
    subscribe_aapl(&mut conn);
    let mut stalled = Vec::new();
    for symbol in ["MSFT", "NVDA"] {
        let (id, service) = open_trade_query(&mut conn, symbol);
        let subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
        stalled.push((id, publisher_count(&node, &service), subscriber));
    }
    std::thread::sleep(Duration::from_millis(500));
    for (id, publishers, _) in &stalled {
        assert!(is_listed(&daemon, *id), "query {id} must be in flight");
        assert_eq!(publishers(), 1, "query {id}'s pump publishes");
    }

    drop(conn);
    wait_until_no_client(&daemon);
    for (id, publishers, _subscriber) in stalled {
        assert!(!is_listed(&daemon, id), "query {id} outlived its session");
        assert_no_publisher_soon(publishers);
    }
}

/// On a connection that has not said `hello`, every op that acts on a session
/// is refused and every other op is answered.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_session_call_without_hello_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\n", "");
    for line in [
        subscribe_line("AAPL"),
        unsubscribe_line("AAPL"),
        trade_query("AAPL"),
        r#"{"op":"cancel-query","query":0}"#.to_string(),
        r#"{"op":"close"}"#.to_string(),
    ] {
        let refused = common::round_trip(daemon.socket(), &line);
        assert_eq!(refused["ok"], false, "{line}: {refused}");
        assert_eq!(refused["code"], "bad_request", "{line}: {refused}");
    }
    for line in [
        r#"{"op":"ping"}"#,
        r#"{"op":"health"}"#,
        r#"{"op":"list-clients"}"#,
        r#"{"op":"list-queries"}"#,
        r#"{"op":"snapshot"}"#,
        r#"{"op":"get-config"}"#,
        r#"{"op":"instruments"}"#,
        r#"{"op":"capabilities","instruments":[]}"#,
    ] {
        let reply = common::round_trip(daemon.socket(), line);
        assert_eq!(reply["ok"], true, "{line}: {reply}");
    }
}

/// A WS client subscribed to scripted `symbol` trades that are teed to the tap
/// log, one of which has arrived.
#[cfg(feature = "ws")]
async fn ws_tapped(
    port: u16,
    symbol: &'static str,
) -> (
    datamancer_client::ws::WsClient,
    <datamancer_client::ws::WsClient as datamancer_client::Client>::Events,
) {
    use datamancer_client::Client as _;

    let (client, mut events) = connect_ws(port).await;
    let spec = serde_json::from_value(serde_json::json!({
        "provider": "scripted", "symbol": symbol, "kind": "trade", "persistence": "tap_only",
    }))
    .expect("spec");
    client.subscribe(&spec).await.expect("subscribed");
    next_trade(&mut events).await;
    (client, events)
}

/// The `seq`s of the trades still to come on `events`, which ends with its
/// `SessionClosing`.
#[cfg(feature = "ws")]
async fn trades_to_the_closing(
    events: impl futures::Stream<Item = MarketEvent> + Unpin,
) -> Vec<u64> {
    use futures::StreamExt as _;

    let events: Vec<_> = tokio::time::timeout(Duration::from_secs(5), events.collect())
        .await
        .expect("the stream ends with the daemon");
    assert!(
        matches!(events.last(), Some(MarketEvent::Control(c)) if c.kind == ControlKind::SessionClosing),
        "the stream lost its tail, {:?} came last",
        events.last()
    );
    let trades = events.iter().filter_map(|event| match event {
        MarketEvent::Trade(trade) => Some(trade.seq.0),
        _ => None,
    });
    trades.collect()
}

/// The `seq`s of the scripted `symbol` trades in the tap log at `path`.
#[cfg(feature = "ws")]
async fn tapped_trades(path: &Path, symbol: &'static str) -> std::collections::HashSet<u64> {
    use datamancer::storage::{TursoTapLog, TursoTapLogConfig};
    use datamancer::{EventKind, Instrument, ProviderId, ReplayRequest, TapLog as _, Timestamp};
    use futures::StreamExt as _;

    let log = TursoTapLog::open(TursoTapLogConfig::embedded(path))
        .await
        .expect("open tap log");
    let mut replay = log
        .as_replay_source()
        .open(ReplayRequest {
            instruments: vec![Instrument::from_static(
                ProviderId::from_static("scripted"),
                symbol,
            )],
            kinds: vec![EventKind::Trade],
            from: Timestamp(0),
            to: Timestamp(i64::MAX),
        })
        .await
        .expect("replay");
    let mut seqs = std::collections::HashSet::new();
    while let Some(event) = replay.next().await.transpose().expect("replay") {
        if let MarketEvent::Trade(trade) = event {
            seqs.insert(trade.seq.0);
        }
    }
    seqs
}

/// Shut a daemon down within `shutdown_timeout_secs = budget` while two WS
/// sessions tee trades to the tap log, one of them with a subscribe still
/// waiting on a provider whose connect takes a minute, beside an idle iceoryx2
/// session. Checks that the drain ends every session within the budget, that
/// each WS stream ends with its `SessionClosing` and its link as shut down, and
/// that every trade it gave is in the tap log.
#[cfg(feature = "ws")]
async fn assert_a_shutdown_keeps_what_ws_sessions_teed(port: u16, budget: u64) {
    use datamancer::{EventKind, Instrument, ProviderId};
    use datamancer_client::spec::SubscriptionSpec;
    use datamancer_client::{Client as _, LinkEnd};

    let dir = tempfile::tempdir().expect("tempdir");
    let tap_path = dir.path().join("taplog.db");
    let mut daemon = common::spawn_daemon_with_server(
        dir.path(),
        common::unique_prefix(),
        "[provider.scripted]\nlatest = false\nlive_interval_ms = 20\n",
        &format!("shutdown_timeout_secs = {budget}"),
        &format!(
            "[ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {port}\n\n\
             [tap_log]\nbackend = \"embedded\"\npath = \"{}\"\n",
            tap_path.display()
        ),
        logged_command,
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_session("idle", &node);
    let (streaming, streaming_events) = ws_tapped(port, "AAPL").await;
    let (waiting, waiting_events) = ws_tapped(port, "MSFT").await;
    let reply = conn.request(
        r#"{"op":"configure-provider","provider":"scripted","settings":{"latest":false,"live_interval_ms":20,"connect_delay_ms":60000}}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    // `waiting` is held here too: its session is the daemon's to end.
    let subscribing = tokio::spawn({
        let waiting = waiting.clone();
        async move {
            let instrument = Instrument::from_static(ProviderId::from_static("scripted"), "GOOG");
            let spec = SubscriptionSpec::new(instrument, EventKind::Trade);
            waiting.subscribe(&spec).await
        }
    });
    wait_for_subscribes(daemon.socket(), 3);
    // Some trades of both sessions with that subscribe waiting.
    tokio::time::sleep(Duration::from_millis(300)).await;

    let streams = tokio::spawn(async move {
        tokio::join!(
            trades_to_the_closing(streaming_events),
            trades_to_the_closing(waiting_events)
        )
    });
    daemon
        .shutdown_within(Duration::from_secs(budget))
        .expect("the daemon shuts down cleanly within its budget");
    let log = std::fs::read_to_string(dir.path().join("daemon.log")).expect("daemon log");
    assert!(!log.contains("drain exceeded timeout"), "{log}");
    let phases = log
        .lines()
        .find(|line| line.contains("drain phases"))
        .unwrap_or_else(|| panic!("no drain phases logged:\n{log}"));
    assert_eq!(phases.matches("client-close:").count(), 3, "{phases}");
    assert!(!phases.contains("client-close-timeout"), "{phases}");
    assert!(phases.contains("client-flush:idle"), "{phases}");
    let subscribed = subscribing.await.expect("the subscribe ends");
    subscribed.expect_err("a subscribe its provider never answered");

    let (streamed, waited) = streams.await.expect("both streams end");
    for client in [&streaming, &waiting] {
        assert_eq!(client.link().ended().await, LinkEnd::Shutdown);
    }
    for (symbol, read) in [("AAPL", streamed), ("MSFT", waited)] {
        assert!(!read.is_empty(), "{symbol}: no trade came");
        let tapped = tapped_trades(&tap_path, symbol).await;
        let lost: Vec<_> = read.iter().filter(|seq| !tapped.contains(seq)).collect();
        assert!(lost.is_empty(), "{symbol}: not in the tap log: {lost:?}");
    }
}

/// A shutdown keeps what every WS session teed, a session with a subscribe in
/// flight included.
#[tokio::test(flavor = "multi_thread")]
#[cfg(feature = "ws")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn shutdown_keeps_what_ws_sessions_teed_with_a_subscribe_in_flight() {
    assert_a_shutdown_keeps_what_ws_sessions_teed(19027, 10).await;
}

/// So does one with only 2 s for all of it: neither the WS connections nor the
/// waiting subscribe takes the drain's time.
#[tokio::test(flavor = "multi_thread")]
#[cfg(feature = "ws")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_short_shutdown_keeps_what_ws_sessions_teed() {
    assert_a_shutdown_keeps_what_ws_sessions_teed(19041, 2).await;
}

/// With `[server] max_concurrent_backfills = 2`, a third client backfill is not
/// refused: it waits for one of the first two histories to end, then fetches
/// its own.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_third_backfill_waits_for_one_of_two_to_finish() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = common::spawn_daemon_with_server(
        dir.path(),
        common::unique_prefix(),
        "[provider.scripted]\nhistory_prints = 1\nhistory_delay_ms = 1500\nlive_interval_ms = 1000\n",
        "max_concurrent_backfills = 2",
        "",
        common::daemon_command,
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("capped", &node);
    let from = now_nanos() - 60_000_000_000;
    let started = Instant::now();
    for symbol in ["AAPL", "MSFT", "NVDA"] {
        let reply = conn.request(&format!(
            r#"{{"op":"subscribe","provider":"scripted","symbol":"{symbol}","kind":"trade","scope":"live_backfill","backfill_from":{from}}}"#
        ));
        assert_eq!(reply["ok"], true, "{symbol} refused: {reply}");
    }

    // Each history is one print priced 1.0; the live prints start at 100.
    let mut history_at = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(15);
    while history_at.len() < 3 && Instant::now() < deadline {
        for event in arrived(&mut subscriber) {
            if let MarketEvent::Trade(t) = event
                && t.price.to_f64() < 100.0
            {
                history_at.push(started.elapsed());
            }
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(history_at.len(), 3, "histories seen at {history_at:?}");
    assert!(
        history_at[1].saturating_sub(history_at[0]) < Duration::from_secs(1),
        "two fetch at once: {history_at:?}"
    );
    assert!(
        history_at[2] >= Duration::from_millis(2900),
        "the third waits for a turn: {history_at:?}"
    );
    drop((subscriber, conn, node));
}

/// How many subscribes the scripted provider has been asked for.
fn scripted_subscribes(socket: &Path) -> u64 {
    scripted_calls(socket, Duration::from_secs(5))
        .expect("snapshot")
        .subscribes
}

/// A subscribe its provider refuses is answered `provider_refused` and leaves
/// the session's other subscription held; the session's `close` then releases
/// that one, and the refused one leaves nothing at the provider.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_refused_subscribe_leaves_the_sessions_other_subscription_held() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "failing_live_symbol = \"S1\"\n", "");
    let mut conn = session_as(&daemon, "partly");
    let held = conn.request(&subscribe_line("S0"));
    assert_eq!(held["ok"], true, "{held}");
    let refused = conn.request(&subscribe_line("S1"));
    assert_eq!(refused["ok"], false, "{refused}");
    assert_eq!(refused["code"], "provider_refused", "{refused}");

    let calls = || scripted_calls(daemon.socket(), Duration::from_secs(5)).expect("snapshot");
    let after_the_refusal = ScriptedCalls {
        subscribes: 2,
        unsubscribes: 0,
        active: 1,
    };
    assert_eq!(calls(), after_the_refusal);

    close_session(&mut conn);
    // The refused subscribe left nothing to release.
    let released = ScriptedCalls {
        subscribes: 2,
        unsubscribes: 1,
        active: 0,
    };
    let deadline = Instant::now() + Duration::from_secs(5);
    while calls() != released {
        assert!(Instant::now() < deadline, "still held: {:?}", calls());
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A client closed while several of its subscriptions are being opened, all at
/// once, ends its stream before the provider's connects return, and the
/// subscriptions those connects return are released.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_client_closed_during_several_cold_subscribes_ends_at_once_and_leaves_none() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_session("cold", &node);
    let sent = ["S0", "S1", "S2", "S3"].map(|symbol| conn.send(&subscribe_line(symbol)));
    wait_for_subscribes(daemon.socket(), 4);

    close_session(&mut conn);
    for id in sent {
        let reply = conn.wait(id).expect("subscribe reply");
        assert_eq!(reply["code"], "session_closed", "{reply}");
    }
    assert!(
        saw_session_closing(&mut subscriber, Duration::from_secs(2)),
        "no SessionClosing while the provider's connects still run"
    );
    let made = wait_until_none_held(daemon.socket(), COLD_CONNECT + Duration::from_secs(3));
    assert_eq!(made, 4, "no subscribe is made after the close");
}

/// Closing a client while its `subscribe` waits for its provider answers
/// that subscribe `session_closed`, and no other: two more clients whose
/// subscribes to the same pair are in flight answer `ok`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn closing_a_client_mid_subscribe_does_not_fail_other_clients_subscribes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let mut failures = Vec::new();
    for round in 0..8 {
        let symbol = format!("R{round}");
        let [mut closed, joiners @ ..] =
            ["x", "y", "z"].map(|name| session_as(&daemon, &format!("{name}{round}")));
        let before = scripted_subscribes(daemon.socket());
        let creating = closed.send(&subscribe_line(&symbol));
        wait_for_subscribes(daemon.socket(), before + 1);
        let joining = joiners.map(|mut joiner| {
            let id = joiner.send(&subscribe_line(&symbol));
            (joiner, id)
        });
        // Nothing reports a subscribe waiting behind another's connect.
        std::thread::sleep(Duration::from_millis(300));

        close_session(&mut closed);
        let reply = closed.wait(creating).expect("reply");
        assert_eq!(reply["code"], "session_closed", "{reply}");
        for (i, (mut joiner, id)) in joining.into_iter().enumerate() {
            let reply = joiner.wait(id).expect("a joiner's reply");
            if reply["ok"] != true {
                failures.push(format!("round {round} joiner {i}: {reply}"));
            }
            close_session(&mut joiner);
        }
    }
    assert!(
        failures.is_empty(),
        "{} healthy subscribes were refused: {failures:#?}",
        failures.len()
    );
}

/// Connect the iceoryx2 client as `name`, subscribed pure-live to scripted
/// `AAPL` trades, once the first trade has arrived.
async fn streaming_client(
    daemon: &Daemon,
    name: &str,
) -> (
    datamancer_client::iceoryx2::Iceoryx2Client,
    <datamancer_client::iceoryx2::Iceoryx2Client as datamancer_client::Client>::Events,
) {
    use datamancer_client::Client as _;
    use futures::StreamExt as _;

    let (client, mut events) = datamancer_client::iceoryx2::Iceoryx2Client::connect({
        let mut config = datamancer_client::iceoryx2::Iceoryx2Config::new(daemon.socket(), name);
        config.event_buffer = 256;
        config
    })
    .await
    .expect("connect");
    let spec: datamancer_client::spec::SubscriptionSpec =
        serde_json::from_str(r#"{"provider":"scripted","symbol":"AAPL","kind":"trade"}"#)
            .expect("spec");
    client.subscribe(&spec).await.expect("subscribe");
    loop {
        let event = tokio::time::timeout(Duration::from_secs(10), events.next())
            .await
            .expect("a trade arrives")
            .expect("the stream is open");
        if matches!(event, MarketEvent::Trade(_)) {
            return (client, events);
        }
    }
}

/// A killed daemon ends its client's event stream instead of leaving it open
/// forever. That the tail published before the close is delivered first is
/// shown by the client's own test,
/// `a_closed_connection_delivers_all_then_ends_both_streams`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_killed_daemon_ends_the_client_event_stream() {
    use futures::StreamExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon =
        spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let (_client, mut events) = streaming_client(&daemon, "killed").await;

    daemon.kill_abruptly();

    let ended = tokio::time::timeout(Duration::from_secs(5), async {
        while events.next().await.is_some() {}
    })
    .await;
    assert!(ended.is_ok(), "the stream outlived its killed daemon");
}

/// A client knows its daemon's version, and a killed daemon ends its link as
/// lost.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_killed_daemon_ends_the_link_lost() {
    use datamancer_client::{Client as _, LinkEnd, LinkStatus};

    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon =
        spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let (client, _events) = streaming_client(&daemon, "killed-link").await;
    assert_eq!(client.daemon_version(), env!("CARGO_PKG_VERSION"));
    let link = client.link();
    assert_eq!(link.heartbeat(), Duration::from_secs(1));
    assert_eq!(link.status(), LinkStatus::Up);

    daemon.kill_abruptly();

    let end = tokio::time::timeout(Duration::from_secs(5), link.ended())
        .await
        .expect("the link ends");
    assert!(matches!(end, LinkEnd::Lost { .. }), "{end:?}");
}

/// How long a feed test waits for the feed to tell one thing.
const FEED_WAIT: Duration = Duration::from_secs(15);

/// A feed's handle and events, over an [`Ensure`](datamancer_client::app::Ensure)
/// that finds `daemon` and can start none.
fn open_feed(
    daemon: &Daemon,
    dir: &Path,
    name: &str,
) -> (
    datamancer_client::feed::Feed<datamancer_client::app::Ensure>,
    datamancer_client::feed::FeedEvents,
) {
    use datamancer_client::app::{Ensure, EnsureConfig, SpawnConfig};

    let mut spawn = SpawnConfig::new("/nonexistent");
    spawn.log_path = Some(dir.join("ensure.log"));
    let mut cfg = EnsureConfig::new(spawn, name);
    cfg.control_socket = Some(daemon.socket().to_path_buf());
    datamancer_client::feed::Feed::open(
        Ensure::new(cfg),
        datamancer_client::feed::FeedPolicy::default(),
    )
}

/// The scripted `AAPL` trades pair, and a pure-live spec for it.
fn feed_pair() -> (
    datamancer_core::SubscriptionRef,
    datamancer_client::spec::SubscriptionSpec,
) {
    let instrument: datamancer_core::Instrument = "scripted:AAPL".parse().expect("an instrument");
    let kind = datamancer_core::EventKind::Trade;
    let pair = datamancer_core::SubscriptionRef {
        instrument: instrument.clone(),
        kind,
    };
    (
        pair,
        datamancer_client::spec::SubscriptionSpec::new(instrument, kind),
    )
}

/// Read `events` until one is `wanted`, and give it back. Panics, naming
/// `what`, when the feed tells no such thing within [`FEED_WAIT`] or ends.
async fn feed_tells(
    events: &mut datamancer_client::feed::FeedEvents,
    what: &str,
    mut wanted: impl FnMut(&datamancer_client::feed::FeedEvent) -> bool,
) -> datamancer_client::feed::FeedEvent {
    use futures::StreamExt as _;

    let told = async {
        loop {
            let event = events.next().await;
            let event = event.unwrap_or_else(|| panic!("the feed ended before: {what}"));
            if wanted(&event) {
                return event;
            }
        }
    };
    tokio::time::timeout(FEED_WAIT, told)
        .await
        .unwrap_or_else(|_| panic!("the feed never told: {what}"))
}

/// Whether `event` is `pair`'s state, one that `reads` holds for.
fn is_pair_state(
    event: &datamancer_client::feed::FeedEvent,
    pair: &datamancer_core::SubscriptionRef,
    reads: impl Fn(datamancer_core::SubscriptionState) -> bool,
) -> bool {
    matches!(
        event,
        datamancer_client::feed::FeedEvent::Market(MarketEvent::Control(control))
            if matches!(
                &control.kind,
                ControlKind::Stream { subscription, state } if subscription == pair && reads(*state)
            )
    )
}

/// Whether `event` is a gap of `pair` whose span is not known.
fn is_gap_with_no_span(
    event: &datamancer_client::feed::FeedEvent,
    pair: &datamancer_core::SubscriptionRef,
) -> bool {
    matches!(
        event,
        datamancer_client::feed::FeedEvent::Market(MarketEvent::Control(control))
            if matches!(
                &control.kind,
                ControlKind::Gap { subscription, span: None } if subscription == pair
            )
    )
}

/// Whether `event` is a trade.
fn is_trade(event: &datamancer_client::feed::FeedEvent) -> bool {
    matches!(
        event,
        datamancer_client::feed::FeedEvent::Market(MarketEvent::Trade(_))
    )
}

/// A feed whose daemon is killed tells its pair down for the link, and on
/// the next daemon's link subscribes the pair again by itself: the pair
/// comes up and its trades flow, with no second `subscribe`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_feed_survives_a_daemon_restart() {
    use datamancer_client::ConnectCause;
    use datamancer_client::feed::{FeedEvent, LinkState};
    use datamancer_core::{DownCause, SubscriptionState};

    const SCRIPTED: &str = "latest = false\nlive_interval_ms = 5\n";
    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = spawn_scripted_daemon(dir.path(), SCRIPTED, "");
    let socket = daemon.socket().to_path_buf();
    let (feed, mut events) = open_feed(&daemon, dir.path(), "feed-restart");
    let (pair, spec) = feed_pair();

    let answer = feed.subscribe(spec);
    let subscribed = tokio::time::timeout(FEED_WAIT, answer).await;
    subscribed
        .expect("an answer")
        .expect("the pair is accepted");
    let up = |epoch| move |event: &FeedEvent| matches!(event, FeedEvent::Link(LinkState::Up { epoch: told, .. }) if *told == epoch);
    let is_up = |state| matches!(state, SubscriptionState::Up { .. });
    feed_tells(&mut events, "link 1 up", up(1)).await;
    feed_tells(&mut events, "the pair up", |event| {
        is_pair_state(event, &pair, is_up)
    })
    .await;
    feed_tells(&mut events, "a trade", is_trade).await;

    daemon.kill_abruptly();
    drop(daemon);
    // With no daemon and none to start, the feed waits to be asked. The two
    // come in either order.
    let (mut down, mut failed) = (false, false);
    feed_tells(
        &mut events,
        "the pair down for the link and no daemon",
        |event| {
            let link = SubscriptionState::Down {
                cause: DownCause::Link,
            };
            down |= is_pair_state(event, &pair, |state| state == link);
            failed |= matches!(
                event,
                FeedEvent::Link(LinkState::Failed {
                    cause: ConnectCause::DaemonMissing { .. }
                })
            );
            down && failed
        },
    )
    .await;
    assert!(feed.lookup().is_err(), "a lookup with no link up");

    std::fs::remove_file(&socket).expect("the killed daemon's socket");
    let _daemon = spawn_scripted_daemon(dir.path(), SCRIPTED, "");
    feed.retry();
    feed_tells(&mut events, "link 2 up", up(2)).await;
    feed_tells(&mut events, "the pair up on link 2", |event| {
        is_pair_state(event, &pair, is_up)
    })
    .await;
    feed_tells(&mut events, "a trade on link 2", is_trade).await;

    tokio::time::timeout(FEED_WAIT, feed.close())
        .await
        .expect("the feed closes");
}

/// The `source_ts` of `event`, when it is a trade.
fn trade_source_ts(event: &datamancer_client::feed::FeedEvent) -> Option<i64> {
    match event {
        datamancer_client::feed::FeedEvent::Market(MarketEvent::Trade(trade)) => {
            Some(trade.source_ts.0)
        }
        _ => None,
    }
}

/// Whether `event` tells link `epoch` up and responsive.
fn is_link_up(event: &datamancer_client::feed::FeedEvent, epoch: u32) -> bool {
    use datamancer_client::feed::{FeedEvent, LinkState};

    matches!(
        event,
        FeedEvent::Link(LinkState::Up { epoch: told, responsive: true, .. }) if *told == epoch
    )
}

/// A feed whose pair backfills takes its data up on the next daemon's link
/// where it stopped: the pair is told a gap with no span before any data of
/// the new subscription, and the answer told for the pair says the backfill
/// starts 1 ns after the last trade the feed gave.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_feed_backfills_across_a_restart() {
    use datamancer_client::ConnectCause;
    use datamancer_client::feed::{FeedEvent, LinkState};
    use datamancer_core::Timestamp;

    const SCRIPTED: &str =
        "latest = false\nhistory_prints = 5\nhistory_delay_ms = 50\nlive_interval_ms = 20\n";
    const HISTORY_PRINTS: usize = 5;
    const HOUR: i64 = 3_600_000_000_000;
    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = spawn_scripted_daemon(dir.path(), SCRIPTED, "");
    let socket = daemon.socket().to_path_buf();
    let (feed, mut events) = open_feed(&daemon, dir.path(), "feed-backfill");
    let (pair, spec) = feed_pair();

    let asked = now_nanos();
    let answer = feed.subscribe(spec.with_backfill_from(Timestamp(asked - HOUR)));
    let subscribed = tokio::time::timeout(FEED_WAIT, answer).await;
    subscribed
        .expect("an answer")
        .expect("the pair is accepted");
    // Every trade given moves where the backfill is taken up.
    let mut last = None;
    let mut history = false;
    feed_tells(&mut events, "history, then a live trade", |event| {
        let given = trade_source_ts(event);
        last = given.or(last);
        history |= given.is_some_and(|at| at < asked);
        history && given.is_some_and(|at| at >= asked)
    })
    .await;

    daemon.kill_abruptly();
    drop(daemon);
    // The link's tail is read out before the feed tells that no daemon is
    // there, so `last` is then the last trade given on link 1.
    feed_tells(&mut events, "no daemon", |event| {
        last = trade_source_ts(event).or(last);
        matches!(
            event,
            FeedEvent::Link(LinkState::Failed {
                cause: ConnectCause::DaemonMissing { .. }
            })
        )
    })
    .await;
    let last = last.expect("a trade was given");

    std::fs::remove_file(&socket).expect("the killed daemon's socket");
    let _daemon = spawn_scripted_daemon(dir.path(), SCRIPTED, "");
    feed.retry();
    feed_tells(&mut events, "link 2 up", |event| is_link_up(event, 2)).await;
    // Everything told on link 2, until the pair's answer, a state of it that
    // is not down, the whole replay and as many live trades were told.
    let mut told = Vec::new();
    let (mut answered, mut state, mut replayed, mut live) = (false, false, 0, 0);
    feed_tells(
        &mut events,
        "the replay's answer, state and data",
        |event| {
            match event {
                FeedEvent::Subscription { .. } => answered = true,
                FeedEvent::Market(MarketEvent::Trade(given)) if given.price.to_f64() < 100.0 => {
                    replayed += 1;
                }
                FeedEvent::Market(MarketEvent::Trade(_)) => live += 1,
                _ => state |= is_pair_state(event, &pair, is_not_down),
            }
            told.push(event.clone());
            answered && state && replayed >= HISTORY_PRINTS && live >= HISTORY_PRINTS
        },
    )
    .await;
    assert_replay_after(&told, &pair, last);

    tokio::time::timeout(FEED_WAIT, feed.close())
        .await
        .expect("the feed closes");
}

/// Whether `state` is any but a `Down`.
fn is_not_down(state: datamancer_core::SubscriptionState) -> bool {
    !matches!(state, datamancer_core::SubscriptionState::Down { .. })
}

/// Check what a link `told` of `pair`, whose backfill it took up after the
/// trade at `last`, the last one given before: one answer, of a backfill
/// that starts 1 ns after `last`; one gap for the pair in all of `told`,
/// with no span, before any trade; and the provider's whole replay first,
/// in order, starting where it was asked.
fn assert_replay_after(
    told: &[datamancer_client::feed::FeedEvent],
    pair: &datamancer_core::SubscriptionRef,
    last: i64,
) {
    use datamancer_client::feed::{FeedEvent, Held};
    use datamancer_core::Timestamp;

    let at = |wanted: &dyn Fn(&FeedEvent) -> bool| -> Vec<usize> {
        let found = told.iter().enumerate().filter(|(_, event)| wanted(event));
        found.map(|(at, _)| at).collect()
    };
    let from = told.iter().filter_map(|event| match event {
        FeedEvent::Subscription {
            answer: Ok(Held::Opened(opened)),
            ..
        } => Some(opened.session_scope().backfill_from()),
        FeedEvent::Subscription { answer, .. } => {
            panic!("not a subscribe that opened: {answer:?}")
        }
        _ => None,
    });
    let from: Vec<_> = from.collect();
    let next = Timestamp(last + 1);
    assert_eq!(from, [Some(next)], "1 ns after the last given");

    let is_gap = |event: &FeedEvent| {
        matches!(
            event,
            FeedEvent::Market(MarketEvent::Control(control))
                if matches!(&control.kind, ControlKind::Gap { .. })
        )
    };
    let (gaps, trades) = (at(&is_gap), at(&is_trade));
    assert_eq!(gaps.len(), 1, "one gap for the subscription: {told:#?}");
    assert!(is_gap_with_no_span(&told[gaps[0]], pair), "{told:#?}");
    assert!(
        gaps[0] < trades[0],
        "the gap goes before the data: {told:#?}"
    );
    // The gap follows the state, unless data was read before the answer.
    let states = at(&|event| is_pair_state(event, pair, is_not_down));
    assert!(states[0] < gaps[0] || trades[0] < states[0], "{told:#?}");

    // The provider serves five prints for the range it is asked, priced 1.0
    // to 5.0, the first at the start of the range; its live trades are
    // priced from 100.0.
    let given = told.iter().filter_map(|event| match event {
        FeedEvent::Market(MarketEvent::Trade(given)) => {
            Some((given.source_ts.0, given.price.to_f64()))
        }
        _ => None,
    });
    let given: Vec<(i64, f64)> = given.collect();
    assert_eq!(given[0].0, last + 1, "the replay starts where it was asked");
    let replay: Vec<f64> = given.iter().map(|given| given.1).take(5).collect();
    assert_eq!(
        replay,
        [1.0, 2.0, 3.0, 4.0, 5.0],
        "the whole replay, in order"
    );
    assert!(
        given.windows(2).all(|pair| pair[0].0 < pair[1].0),
        "market time goes on: {given:?}"
    );
}

/// Sends the daemon `SIGCONT` when dropped, so that a test that froze it
/// leaves it running however the test ends.
struct Frozen(rustix::process::Pid);

impl Frozen {
    /// Freeze `daemon`'s process with `SIGSTOP`.
    fn stop(daemon: &Daemon) -> Self {
        let pid = i32::try_from(daemon.pid()).expect("a pid");
        let pid = rustix::process::Pid::from_raw(pid).expect("a pid above zero");
        rustix::process::kill_process(pid, rustix::process::Signal::STOP).expect("SIGSTOP");
        Self(pid)
    }
}

impl Drop for Frozen {
    fn drop(&mut self) {
        let _ = rustix::process::kill_process(self.0, rustix::process::Signal::CONT);
    }
}

/// A daemon frozen past the feed's unresponsive limit is given up on: the
/// feed ends its link and connects again. Once the daemon runs again the
/// feed's next link comes up, and the pair comes up on it within the
/// daemon's limit for a pair's turn at its provider, with no second
/// `subscribe`: its first trade there follows a gap with no span, since the
/// pair was given data on the link before.
///
/// Prints how long the pair took to come up, as the feed's consumer reads
/// it, and how much of that it read `Pending`. Those times are a report and
/// not a check: the test does not show that the daemon still held the last
/// link's session when the next link came up, nor that the pair waited for
/// that session's turn at the provider, nor that it read `Pending` at all.
/// It does not bound the time below the limit either.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_relink_to_a_stalled_daemon_measures_time_in_pending() {
    use datamancer_client::feed::{FeedEvent, LinkState};
    use datamancer_core::SubscriptionState;
    use futures::StreamExt as _;

    const SCRIPTED: &str = "latest = false\nlive_interval_ms = 5\n";
    // The feed gives an unresponsive link up 10 s after it tells it so.
    const PAST_THE_LIMIT: Duration = Duration::from_secs(12);
    // The link given up is read out before the next is told: its stream
    // ends once the daemon runs again and closes its session.
    const RELINKED_WITHIN: Duration = Duration::from_mins(1);
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), SCRIPTED, "");
    let (feed, mut events) = open_feed(&daemon, dir.path(), "feed-stall");
    let (pair, spec) = feed_pair();
    let is_up = |state| matches!(state, SubscriptionState::Up { .. });

    drop(feed.subscribe(spec));
    feed_tells(&mut events, "link 1 up", |event| is_link_up(event, 1)).await;
    feed_tells(&mut events, "the pair up", |event| {
        is_pair_state(event, &pair, is_up)
    })
    .await;
    feed_tells(&mut events, "a trade", is_trade).await;

    // The link's stream does not end while its daemon is frozen, and the
    // feed tells nothing past it until it does: the test waits the limit
    // out by the clock.
    let frozen = Frozen::stop(&daemon);
    feed_tells(&mut events, "the link unresponsive", |event| {
        matches!(
            event,
            FeedEvent::Link(LinkState::Up {
                responsive: false,
                ..
            })
        )
    })
    .await;
    tokio::time::sleep(PAST_THE_LIMIT).await;
    drop(frozen);
    let resumed_at = Instant::now();

    // A connect that found the daemon frozen may have failed for good: the
    // feed is asked to try again whenever it says so.
    let relinked = async {
        loop {
            match events.next().await.expect("the feed goes on") {
                FeedEvent::Link(LinkState::Failed { .. }) => feed.retry(),
                FeedEvent::Link(LinkState::Up { epoch, .. }) if epoch > 1 => return Instant::now(),
                _ => {}
            }
        }
    };
    let up_at = tokio::time::timeout(RELINKED_WITHIN, relinked)
        .await
        .expect("a link comes up once the daemon runs");
    // The last link was read out before this one was told up: every trade
    // from here on is this link's.
    let (mut pending_at, mut gaps, mut early) = (None, 0, false);
    let flowing = async {
        loop {
            let event = events.next().await.expect("the feed goes on");
            if is_pair_state(&event, &pair, |state| state == SubscriptionState::Pending) {
                pending_at = pending_at.or(Some(Instant::now()));
            }
            gaps += u32::from(is_gap_with_no_span(&event, &pair));
            early |= is_trade(&event);
            if is_pair_state(&event, &pair, is_up) {
                return Instant::now();
            }
        }
    };
    let flowing_at = tokio::time::timeout(datamancer::LIVE_TURN_LIMIT, flowing)
        .await
        .expect("the pair leaves Pending within the limit for a pair's turn");
    println!(
        "relink to a stalled daemon: the pair read up {:?} after the new link was told up \
         ({} of it in Pending), {:?} after the daemon ran again",
        flowing_at.duration_since(up_at),
        pending_at.map_or_else(
            || "none".to_owned(),
            |at| format!("{:?}", flowing_at.duration_since(at))
        ),
        flowing_at.duration_since(resumed_at),
    );
    // A trade read before the pair's answer has its gap before it; one that
    // follows the state has the gap between the two.
    assert!(
        !early || gaps > 0,
        "a trade of the link with no gap before it"
    );
    feed_tells(&mut events, "a trade on the next link", |event| {
        if is_trade(event) {
            return true;
        }
        gaps += u32::from(is_gap_with_no_span(event, &pair));
        false
    })
    .await;
    assert!(gaps > 0, "the pair's first trade on the link follows a gap");
    println!("relink to a stalled daemon: {gaps} gap(s) before the first trade");

    tokio::time::timeout(FEED_WAIT, feed.close())
        .await
        .expect("the feed closes");
}

/// A pair the daemon refuses because its provider is disabled is asked for
/// again when the provider's state changes in health: configuring the
/// provider through the feed's admin value brings the pair up, with no
/// second `subscribe`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_feed_resubscribes_after_its_provider_is_configured() {
    use datamancer_client::feed::{FeedEvent, NoAnswer};
    use datamancer_core::{DownCause, ProviderId, ProviderState, SubscriptionState};

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 5\n", "");
    let (feed, mut events) = open_feed(&daemon, dir.path(), "feed-configured");
    let (pair, spec) = feed_pair();
    let scripted = ProviderId::from_static("scripted");
    let provider_is = |state| {
        let scripted = scripted.clone();
        move |event: &FeedEvent| {
            matches!(event, FeedEvent::Provider(health)
                if health.provider == scripted && health.state == state)
        }
    };
    feed_tells(&mut events, "a link up", |event| {
        matches!(event, FeedEvent::Link(_)) && feed.admin().is_ok()
    })
    .await;

    let admin = feed.admin().expect("a link is up");
    let removed = tokio::time::timeout(FEED_WAIT, admin.remove_provider(&scripted)).await;
    removed.expect("an answer").expect("remove-provider");
    feed_tells(
        &mut events,
        "the provider disabled",
        provider_is(ProviderState::Disabled),
    )
    .await;

    let answer = feed.subscribe(spec);
    let refused = tokio::time::timeout(FEED_WAIT, answer).await;
    let Err(NoAnswer::Refused(refusal)) = refused.expect("an answer") else {
        panic!("a disabled provider's pair was accepted");
    };
    assert_eq!(refusal.code, Code::ProviderDisabled, "{refusal:?}");
    assert_eq!(refusal.verdict, Verdict::Refused, "{refusal:?}");
    feed_tells(&mut events, "the refusal", |event| {
        matches!(event, FeedEvent::Subscription { pair: told, answer: Err(reason) }
            if *told == pair && *reason == refusal)
    })
    .await;
    feed_tells(&mut events, "the pair down as refused", |event| {
        is_pair_state(event, &pair, |state| {
            state
                == SubscriptionState::Down {
                    cause: DownCause::Refused,
                }
        })
    })
    .await;

    let settings = serde_json::json!({"latest": false, "live_interval_ms": 5});
    let configured =
        tokio::time::timeout(FEED_WAIT, admin.configure_provider(&scripted, settings)).await;
    configured.expect("an answer").expect("configure-provider");
    drop(admin);
    feed_tells(&mut events, "the pair accepted", |event| {
        matches!(event, FeedEvent::Subscription { pair: told, answer: Ok(_) } if *told == pair)
    })
    .await;
    feed_tells(&mut events, "a trade", is_trade).await;

    tokio::time::timeout(FEED_WAIT, feed.close())
        .await
        .expect("the feed closes");
}

/// A pair its provider refuses for good, the only one asked of that
/// provider, with an open that lasts longer than the daemon's health tick:
/// the provider reads `Connecting` while the open is in flight and `Idle`
/// once it is refused, so each ask of the feed moves the provider's state.
/// The feed asks again for those moves no sooner than the pair's backoff
/// after each refusal, so the opens thin out: about six in the time watched,
/// where one per move is sixteen.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_pair_refused_for_good_is_asked_again_on_its_backoff_by_the_health_its_own_ask_moved() {
    use datamancer_client::feed::{FeedEvent, NoAnswer};
    use datamancer_core::ProviderId;
    use futures::StreamExt as _;

    /// How long the feed is watched after the first refusal.
    const WATCH: Duration = Duration::from_secs(24);
    /// The most opens of the pair in that time, the first included.
    const MOST_OPENS: u64 = 8;
    const SCRIPTED: &str =
        "latest = false\nconnect_delay_ms = 1500\nfailing_live_symbol = \"AAPL\"\n";

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), SCRIPTED, "");
    let (feed, mut events) = open_feed(&daemon, dir.path(), "feed-refused");
    let (_, spec) = feed_pair();
    let scripted = ProviderId::from_static("scripted");

    let answer = feed.subscribe(spec);
    let refused = tokio::time::timeout(FEED_WAIT, answer).await;
    let Err(NoAnswer::Refused(refusal)) = refused.expect("an answer") else {
        panic!("the failing symbol was accepted");
    };
    assert_eq!(refusal.code, Code::ProviderRefused, "{refusal:?}");
    assert_eq!(refusal.verdict, Verdict::Refused, "{refusal:?}");

    // Nothing changes from here on but what the feed's own asks move.
    let mut states = Vec::new();
    let watching = async {
        while let Some(event) = events.next().await {
            if let FeedEvent::Provider(health) = event
                && health.provider == scripted
            {
                states.push(health.state);
            }
        }
    };
    let _ = tokio::time::timeout(WATCH, watching).await;
    let lookup = feed.lookup().expect("a link is up");
    let snapshot = tokio::time::timeout(FEED_WAIT, lookup.snapshot()).await;
    let snapshot = snapshot.expect("an answer").expect("a snapshot");
    let mut providers = snapshot.providers.iter();
    let provider = providers
        .find(|provider| provider.provider == scripted)
        .expect("the scripted provider");
    let opens = provider.live_starts;
    tokio::time::timeout(FEED_WAIT, feed.close())
        .await
        .expect("the feed closes");
    assert!(
        (2..=MOST_OPENS).contains(&opens),
        "a pair refused for good was opened {opens} times in {WATCH:?}; \
         the provider's states told meanwhile: {states:?}"
    );
}

/// A spec for scripted trades of `symbol` over the window of [`trade_query`].
fn trade_query_spec(symbol: &str) -> datamancer_client::spec::QuerySpec {
    datamancer_client::spec::QuerySpec::new(
        datamancer::Instrument::new(datamancer::ProviderId::from_static("scripted"), symbol)
            .expect("instrument"),
        datamancer::EventKind::Trade,
        datamancer::Timestamp(1_000_000_000),
        datamancer::Timestamp(2_000_000_000),
    )
}

/// A client's query whose fetch fails yields the daemon's refusal and ends. The
/// query is over by then, and the link is not.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_failed_query_yields_the_refusal_then_ends() {
    use datamancer_client::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
    use datamancer_client::{Client as _, ClientError, LinkStatus};
    use futures::StreamExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "history_delay_ms = 0\nfailing_symbol = \"FAIL\"\n",
        "",
    );
    let (client, _events) = Iceoryx2Client::connect(Iceoryx2Config::new(daemon.socket(), "asker"))
        .await
        .expect("connect");

    let (_id, stream) = client
        .query(&trade_query_spec("FAIL"))
        .await
        .expect("query accepted");
    let items: Vec<_> = tokio::time::timeout(Duration::from_secs(10), stream.collect())
        .await
        .expect("the query stream ends");

    let [Err(ClientError::Refused(refusal))] = items.as_slice() else {
        panic!("{items:?}");
    };
    assert_eq!(refusal.code, Code::Provider);
    assert_eq!(refusal.verdict, Verdict::Later);
    assert_eq!(client.link().status(), LinkStatus::Up);
    let listed = common::round_trip(daemon.socket(), r#"{"op":"list-queries"}"#);
    assert_eq!(listed["queries"], serde_json::json!([]), "{listed}");
}

/// A client of `daemon`, a [`spawn_stall_daemon`], that has read the first
/// trade of a query and holds it open: the client, its event stream, and the
/// query's id and stream.
async fn hold_query(
    daemon: &Daemon,
) -> (
    datamancer_client::iceoryx2::Iceoryx2Client,
    impl Sized + use<>,
    u64,
    datamancer_client::iceoryx2::QueryStream,
) {
    use datamancer_client::Client as _;
    use datamancer_client::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
    use futures::StreamExt as _;

    let mut config = Iceoryx2Config::new(daemon.socket(), "asker");
    // With so little room, the unread stream holds the query open.
    config.event_buffer = 1;
    let (client, events) = Iceoryx2Client::connect(config).await.expect("connect");
    let (id, mut stream) = client
        .query(&trade_query_spec("AAPL"))
        .await
        .expect("query accepted");
    let first = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("a trade arrives");
    assert!(
        matches!(first, Some(Ok(MarketEvent::Trade(_)))),
        "{first:?}"
    );
    assert!(is_listed(daemon, id), "the query is held open");
    (client, events, id, stream)
}

/// A query still being read when its daemon is killed yields what was
/// published and ends dropped, and the link says that it was lost.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_query_on_a_lost_link_is_dropped() {
    use datamancer_client::{Client as _, ClientError, LinkEnd};
    use futures::StreamExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = spawn_stall_daemon(dir.path(), 1);
    let (client, _events, id, stream) = hold_query(&daemon).await;

    daemon.kill_abruptly();

    let items: Vec<_> = tokio::time::timeout(Duration::from_secs(10), stream.collect())
        .await
        .expect("the query stream ends");
    let (last, before) = items.split_last().expect("a last item");
    assert!(
        matches!(last, Err(ClientError::QueryDropped { query }) if *query == id),
        "{last:?}"
    );
    assert!(before.iter().all(Result::is_ok), "{before:?}");
    let end = client.link().ended().await;
    assert!(matches!(end, LinkEnd::Lost { .. }), "{end:?}");
}

/// A query delivered whole, opened by `block_on` on a runtime that is shut
/// down before its stream is read, while the runtime of `connect` lives on.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_query_opened_on_a_short_lived_runtime_ends_clean() {
    use datamancer_client::Client as _;
    use datamancer_client::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
    use futures::StreamExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "history_delay_ms = 200\n", "");
    let connected = tokio::runtime::Runtime::new().expect("runtime");
    let (client, _events) = connected
        .block_on(Iceoryx2Client::connect(Iceoryx2Config::new(
            daemon.socket(),
            "asker",
        )))
        .expect("connect");

    for round in 0..20 {
        let opened_on = tokio::runtime::Runtime::new().expect("runtime");
        let (_id, stream) = opened_on
            .block_on(client.query(&trade_query_spec("AAPL")))
            .expect("query accepted");
        // The subscriber's thread lives on and forwards the range.
        opened_on.shutdown_background();
        let read = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            connected.block_on(async {
                tokio::time::timeout(Duration::from_secs(10), stream.collect::<Vec<_>>()).await
            })
        }));
        let items = read
            .unwrap_or_else(|_| panic!("reading the stream of query {round} panicked"))
            .expect("the query stream ends");
        assert!(items.iter().all(Result::is_ok), "{items:?}");
    }
}

/// A stream held through its query's cancel yields what was published and ends
/// dropped as soon as the daemon tells the query's end, well before the stream
/// would give up waiting for it. The link stays up.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_stream_held_through_its_querys_cancel_ends_dropped_when_told() {
    use datamancer_client::{Client as _, ClientError, LinkStatus};
    use futures::StreamExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_stall_daemon(dir.path(), 1);
    let (client, _events, id, stream) = hold_query(&daemon).await;

    client.cancel_query(id).await.expect("cancel accepted");

    // Untold, the stream would wait for as long as a call does, 38 s.
    let items: Vec<_> = tokio::time::timeout(Duration::from_secs(10), stream.collect())
        .await
        .expect("the query stream is told its end");
    let (last, before) = items.split_last().expect("a last item");
    assert!(
        matches!(last, Err(ClientError::QueryDropped { query }) if *query == id),
        "{last:?}"
    );
    assert!(before.iter().all(Result::is_ok), "{before:?}");
    assert_eq!(client.link().status(), LinkStatus::Up);
    let listed = common::round_trip(daemon.socket(), r#"{"op":"list-queries"}"#);
    assert_eq!(listed["queries"], serde_json::json!([]), "{listed}");
}

/// A shutdown ends a client's stream, and the stream carries the terminal
/// `SessionClosing` first. The order of the sink's drop and the connection's
/// close inside the drain is checked by the daemon's unit tests.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn shutdown_ends_a_clients_stream_after_its_session_closing() {
    use futures::StreamExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let (_client, mut events) = streaming_client(&daemon, "drained").await;

    let stopped = Conn::connect(daemon.socket()).request(r#"{"op":"shutdown"}"#);
    assert_eq!(stopped["ok"], true, "{stopped}");
    let mut saw_closing = false;
    let ended = tokio::time::timeout(Duration::from_secs(15), async {
        while let Some(event) = events.next().await {
            if let MarketEvent::Control(control) = &event {
                saw_closing |= matches!(control.kind, ControlKind::SessionClosing);
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "the stream outlived the shutdown");
    assert!(saw_closing, "the stream ended without its SessionClosing");
}

/// Read `events`, the stream of a client that was closed or dropped, to its end:
/// the rest of the session with every event in order, and the terminal
/// `SessionClosing` last. The link then ends as closed by the client.
async fn assert_reads_its_tail(
    mut events: impl futures::Stream<Item = MarketEvent> + Unpin,
    link: datamancer_client::LinkWatch,
) {
    use datamancer_client::LinkEnd;
    use futures::StreamExt as _;

    let mut last = None;
    let mut last_seq: Option<u64> = None;
    while let Some(event) = tokio::time::timeout(Duration::from_secs(10), events.next())
        .await
        .expect("the stream ends")
    {
        match &event {
            MarketEvent::Trade(trade) => {
                if let Some(before) = last_seq.replace(trade.seq.0) {
                    assert_eq!(trade.seq.0, before + 1, "a silent loss");
                }
            }
            MarketEvent::Control(control) if matches!(control.kind, ControlKind::Gap { .. }) => {
                last_seq = None;
            }
            _ => {}
        }
        last = Some(event);
    }
    assert!(
        matches!(&last, Some(MarketEvent::Control(c)) if c.kind == ControlKind::SessionClosing),
        "{last:?}"
    );

    let end = tokio::time::timeout(Duration::from_secs(10), link.ended())
        .await
        .expect("the link ends");
    assert_eq!(end, LinkEnd::Closed);
}

/// A closed client reads the rest of its session.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn closing_a_client_delivers_its_session_closing() {
    use datamancer_client::Client as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let (client, events) = streaming_client(&daemon, "closed").await;
    let link = client.link();
    client.close().await;
    assert_reads_its_tail(events, link).await;
}

/// A client whose last clone is dropped leaves a stream that reads the rest of
/// its session.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn dropping_a_client_delivers_its_session_closing() {
    use datamancer_client::Client as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let (client, events) = streaming_client(&daemon, "dropped").await;
    let link = client.link();
    drop(client);
    assert_reads_its_tail(events, link).await;
}

/// Two sessions of `daemon`, each subscribed to scripted trades, with the
/// subscriber to its data service.
fn two_streaming_sessions(
    daemon: &Daemon,
    node: &iceoryx2::node::Node<ipc_threadsafe::Service>,
) -> Vec<(Conn, DataSubscriber)> {
    ["first", "second"]
        .into_iter()
        .map(|name| {
            let mut conn = Conn::connect(daemon.socket());
            let subscriber = conn.open_session(name, node);
            subscribe_aapl(&mut conn);
            (conn, subscriber)
        })
        .collect()
}

/// Check that the connection `ask` hands back, having asked for the shutdown
/// and read its reply, is closed by the daemon, and only once the stream of
/// every other session has delivered `SessionClosing`.
fn assert_asker_closes_after_every_stream(ask: impl FnOnce(&Daemon) -> Conn) {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = spawn_scripted_daemon(dir.path(), "", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut sessions = two_streaming_sessions(&daemon, &node);

    let mut asker = ask(&daemon);
    assert!(asker.is_closed_by_the_daemon(), "a line, or a failed read");

    // Read before anything else can wait for the daemon: what each session
    // will get is already published.
    for (_conn, subscriber) in &mut sessions {
        assert!(
            saw_session_closing(subscriber, Duration::ZERO),
            "the asker's connection closed before a stream's SessionClosing was published"
        );
    }
    daemon
        .exits_cleanly_within(common::GRACEFUL_STOP)
        .expect("clean exit");
}

/// A connection that has no session and asks for the shutdown is closed by the
/// daemon too, once every session's stream has delivered `SessionClosing`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_shutdown_askers_connection_closes_after_every_sessions_stream_ends() {
    assert_asker_closes_after_every_stream(|daemon| {
        let mut asker = Conn::connect(daemon.socket());
        let reply = asker.request(r#"{"op":"shutdown"}"#);
        assert_eq!(reply["ok"], true, "{reply}");
        asker
    });
}

/// So is a connection that closed a session of its own before it asked: the
/// end of that session does not close it ahead of the others' streams.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn an_asker_that_closed_its_session_closes_after_every_sessions_stream_ends() {
    // The session's end races the drain, so one round may show nothing.
    for _ in 0..5 {
        assert_asker_closes_after_every_stream(|daemon| {
            let mut asker = common::session_as(daemon, "asker");
            // One write, so the shutdown is read before the session has ended.
            asker.send_raw("{\"op\":\"close\",\"id\":1}\n{\"op\":\"shutdown\",\"id\":2}");
            let closed = asker.wait(Some(RequestId::new(1))).expect("close's reply");
            assert_eq!(closed["ok"], true, "{closed}");
            let reply = asker
                .wait(Some(RequestId::new(2)))
                .expect("shutdown's reply");
            assert_eq!(reply["ok"], true, "{reply}");
            asker
        });
    }
}

/// `shutdown` writes `closing` to every session, the one that asked for it
/// included, and closes each session's connection only after its data stream
/// has delivered `SessionClosing`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn shutdown_tells_every_session_closing_then_closes_after_the_drain() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = spawn_scripted_daemon(dir.path(), "", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut sessions = two_streaming_sessions(&daemon, &node);

    let asked = sessions[0].0.request(r#"{"op":"shutdown"}"#);
    assert_eq!(asked["ok"], true, "{asked}");

    for (conn, subscriber) in &mut sessions {
        // No request is in flight, so this reads to the connection's end.
        assert!(conn.wait(None).is_none(), "a line that is no push");
        assert!(conn.is_closed_by_the_daemon(), "the read failed instead");
        assert_eq!(conn.pushes, [Push::closing()]);
        // The connection closed, so everything the session will get is
        // already published: no waiting is allowed here.
        assert!(
            saw_session_closing(subscriber, Duration::ZERO),
            "the connection closed before the stream's SessionClosing was published"
        );
    }
    daemon
        .exits_cleanly_within(common::GRACEFUL_STOP)
        .expect("clean exit");
}

/// The longest symbol `Instrument::new` accepts, all of it outside ASCII:
/// `MAX_SYMBOL_LEN` bytes of two-byte characters.
fn longest_non_ascii_symbol() -> String {
    let symbol = "\u{c4}".repeat(datamancer::Instrument::MAX_SYMBOL_LEN / 2);
    assert_eq!(symbol.len(), datamancer::Instrument::MAX_SYMBOL_LEN);
    symbol
}

/// A non-ASCII symbol and a symbol of `Instrument::MAX_SYMBOL_LEN` bytes
/// travel the iceoryx2 plane like any other: the subscriber resolves the
/// instrument and receives its trades, and the client's other subscription
/// keeps flowing beside it.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_non_ascii_or_longest_symbol_is_delivered_beside_other_subscriptions() {
    let longest = longest_non_ascii_symbol();
    for symbol in ["\u{c4}APL", longest.as_str()] {
        let dir = tempfile::tempdir().expect("tempdir");
        let daemon = spawn_scripted_daemon(dir.path(), "live_interval_ms = 20\n", "");
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("iceoryx2 node");
        let mut conn = Conn::connect(daemon.socket());
        let mut subscriber = conn.open_session("probe", &node);
        let reply = conn
            .request(r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade"}"#);
        assert_eq!(reply["ok"], true, "subscribe rejected: {reply}");
        let before = collect(&mut subscriber, 3, Duration::from_secs(10));
        assert!(before.len() >= 3, "AAPL never flowed: {before:?}");

        let reply = conn.request(&format!(
            r#"{{"op":"subscribe","provider":"scripted","symbol":"{symbol}","kind":"trade"}}"#
        ));
        assert_eq!(reply["ok"], true, "{symbol:?}: subscribe rejected: {reply}");
        let deadline = Instant::now() + Duration::from_secs(10);
        let (mut theirs, mut aapl) = (0, 0);
        while (theirs < 3 || aapl < 3) && Instant::now() < deadline {
            for event in arrived(&mut subscriber) {
                let MarketEvent::Trade(trade) = event else {
                    continue;
                };
                assert_eq!(trade.instrument.provider().as_str(), "scripted");
                match trade.instrument.symbol() {
                    "AAPL" => aapl += 1,
                    s if s == symbol => theirs += 1,
                    other => panic!("a trade for an unsubscribed symbol {other:?}"),
                }
            }
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            theirs >= 3,
            "{symbol:?}: {theirs} of its trades arrived in 10s"
        );
        assert!(
            aapl >= 3,
            "{symbol:?}: AAPL stopped beside it: {aapl} trades in 10s"
        );
    }
}

/// A query for a non-ASCII symbol and for a symbol of
/// `Instrument::MAX_SYMBOL_LEN` bytes delivers all its trades, then the
/// `SessionClosing` that says the result is complete.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_query_for_a_non_ascii_or_longest_symbol_delivers_every_trade() {
    let longest = longest_non_ascii_symbol();
    for symbol in ["\u{c4}APL", longest.as_str()] {
        let dir = tempfile::tempdir().expect("tempdir");
        let daemon = spawn_query_daemon(dir.path(), 5);
        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .expect("node");
        let mut conn = session_as(&daemon, "asker");
        let (_, service) = open_trade_query(&mut conn, symbol);
        let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
        assert_eq!(
            drain_trade_query(&mut subscriber),
            vec![1.0, 2.0, 3.0, 4.0, 5.0],
            "{symbol:?}"
        );
    }
}

/// One raw control frame on a WS connection that has said `hello`, and the
/// reply carrying its id.
#[cfg(feature = "ws")]
async fn ws_raw_request(port: u16, id: u64, frame: &str) -> serde_json::Value {
    use futures::{SinkExt as _, StreamExt as _};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

    let mut request = format!("ws://127.0.0.1:{port}/")
        .into_client_request()
        .expect("build request");
    request.headers_mut().insert(
        "sec-websocket-protocol",
        datamancer::transport_ws::WS_SUBPROTOCOL
            .parse()
            .expect("header"),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut ws = loop {
        match tokio_tungstenite::connect_async(request.clone()).await {
            Ok((ws, _)) => break ws,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("ws never became ready: {e}"),
        }
    };
    let hello = serde_json::json!({"op": "hello", "id": 0, "client": ws_client_name()});
    for line in [hello.to_string().as_str(), frame] {
        ws.send(Message::text(line)).await.expect("send");
    }
    loop {
        let message = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("a reply arrives")
            .expect("the socket is open")
            .expect("ws error");
        if let Message::Text(text) = message {
            let value: serde_json::Value = serde_json::from_str(&text).expect("json frame");
            if value["id"] == id {
                return value;
            }
        }
    }
}

/// `capabilities` names its instruments as `{provider, symbol}` objects on
/// both transports: the daemon answers one entry per instrument, in order
/// (the scripted provider has no reference data, so each comes back as
/// asked), and a malformed symbol fails the request's decode, answered
/// `bad_request`.
#[tokio::test(flavor = "multi_thread")]
#[cfg(feature = "ws")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn capabilities_answers_instruments_and_refuses_a_malformed_symbol_on_both_transports() {
    const PORT: u16 = 19043;
    const INSTRUMENTS: &str =
        r#"[{"provider":"scripted","symbol":"AAPL"},{"provider":"scripted","symbol":"MSFT"}]"#;
    const MALFORMED: &str = r#"[{"provider":"scripted","symbol":" AAPL"}]"#;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "",
        &format!("[ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {PORT}\n"),
    );
    let expected: serde_json::Value = serde_json::from_str(INSTRUMENTS).expect("json");
    let entries = |reply: &serde_json::Value| -> Vec<serde_json::Value> {
        reply["capabilities"]
            .as_array()
            .unwrap_or_else(|| panic!("no capabilities: {reply}"))
            .iter()
            .map(|entry| entry["instrument"].clone())
            .collect()
    };

    let uds = common::round_trip(
        daemon.socket(),
        &format!(r#"{{"op":"capabilities","instruments":{INSTRUMENTS}}}"#),
    );
    assert_eq!(uds["ok"], true, "{uds}");
    assert_eq!(serde_json::Value::from(entries(&uds)), expected);

    let ws = ws_raw_request(
        PORT,
        3,
        &format!(r#"{{"id":3,"op":"capabilities","instruments":{INSTRUMENTS}}}"#),
    )
    .await;
    assert_eq!(ws["ok"], true, "{ws}");
    assert_eq!(serde_json::Value::from(entries(&ws)), expected);

    let uds = common::round_trip(
        daemon.socket(),
        &format!(r#"{{"op":"capabilities","instruments":{MALFORMED}}}"#),
    );
    let ws = ws_raw_request(
        PORT,
        4,
        &format!(r#"{{"id":4,"op":"capabilities","instruments":{MALFORMED}}}"#),
    )
    .await;
    for reply in [uds, ws] {
        assert_eq!(reply["ok"], false, "{reply}");
        assert_eq!(reply["code"], "bad_request", "{reply}");
        assert!(
            reply["message"]
                .as_str()
                .is_some_and(|m| m.contains("invalid symbol")),
            "{reply}"
        );
    }
}

/// The typed clients send `capabilities` as instruments on both transports
/// and read one entry per instrument, in order; an instrument of a provider
/// the daemon does not run fails the request with `unknown_provider`.
#[tokio::test(flavor = "multi_thread")]
#[cfg(feature = "ws")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn typed_clients_ask_capabilities_by_instrument_on_both_transports() {
    use datamancer::{Instrument, InstrumentEntry, ProviderId};
    use datamancer_client::{Client as _, ClientError};

    const PORT: u16 = 19044;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "",
        &format!("[ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {PORT}\n"),
    );
    let scripted = ProviderId::from_static("scripted");
    let instruments = [
        Instrument::from_static(scripted.clone(), "MSFT"),
        Instrument::from_static(scripted, "AAPL"),
    ];
    let expected: Vec<InstrumentEntry> = instruments
        .iter()
        .cloned()
        .map(InstrumentEntry::bare)
        .collect();
    let unknown = [
        instruments[0].clone(),
        Instrument::from_static(ProviderId::from_static("nowhere"), "AAPL"),
    ];

    let (uds, _uds_events) = datamancer_client::iceoryx2::Iceoryx2Client::connect(
        datamancer_client::iceoryx2::Iceoryx2Config::new(daemon.socket(), "caps"),
    )
    .await
    .expect("connect");
    assert_eq!(
        uds.capabilities(&instruments).await.expect("capabilities"),
        expected
    );
    match uds.capabilities(&unknown).await {
        Err(ClientError::Refused(refusal)) => {
            assert_eq!(
                refusal.code,
                datamancer_client::codes::Code::UnknownProvider
            );
        }
        other => panic!("expected unknown_provider, got {other:?}"),
    }

    let (ws, _ws_events) = connect_ws(PORT).await;
    assert_eq!(
        ws.capabilities(&instruments).await.expect("capabilities"),
        expected
    );
    match ws.capabilities(&unknown).await {
        Err(ClientError::Refused(refusal)) => {
            assert_eq!(
                refusal.code,
                datamancer_client::codes::Code::UnknownProvider
            );
        }
        other => panic!("expected unknown_provider, got {other:?}"),
    }
}

#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_catalog_request_naming_a_disabled_provider_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "", "");
    let mut conn = Conn::connect(daemon.socket());
    let reply = conn.request(r#"{"op":"remove-provider","provider":"scripted"}"#);
    assert_eq!(reply["ok"], true, "{reply}");
    let listed = conn.request(r#"{"op":"instruments","provider":"scripted"}"#);
    assert_eq!(listed["code"], "provider_disabled", "instruments: {listed}");
}

/// A shutdown asked on a client's own control connection is accepted, and the
/// daemon unlinks its control socket and exits cleanly. The asker, which still
/// holds its handle, reads its own stream to the terminal `SessionClosing`, and
/// its link says that the daemon shut down. How a shutdown drains other clients
/// is checked by `shutdown_ends_a_clients_stream_after_its_session_closing`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_shutdown_on_the_clients_own_connection_is_accepted_and_the_daemon_exits_cleanly() {
    use datamancer_client::app::{Ensure, EnsureConfig, SpawnConfig};
    use datamancer_client::{Client as _, Connect as _, Link};
    use futures::StreamExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon =
        spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let mut spawn = SpawnConfig::new(env!("CARGO_BIN_EXE_datamancerd"));
    spawn.log_path = Some(dir.path().join("ensure.log"));
    let mut cfg = EnsureConfig::new(spawn, "self-stopped");
    cfg.control_socket = Some(daemon.socket().to_path_buf());
    let Link {
        client,
        admin,
        mut events,
    } = Ensure::new(cfg).connect(1).await.expect("ensure");
    let spec: datamancer_client::spec::SubscriptionSpec =
        serde_json::from_str(r#"{"provider":"scripted","symbol":"AAPL","kind":"trade"}"#)
            .expect("spec");
    client.subscribe(&spec).await.expect("subscribe");
    loop {
        let event = tokio::time::timeout(Duration::from_secs(10), events.next())
            .await
            .expect("a trade arrives")
            .expect("the stream is open");
        if matches!(event, MarketEvent::Trade(_)) {
            break;
        }
    }

    let reply = tokio::time::timeout(Duration::from_secs(15), admin.shutdown_daemon())
        .await
        .expect("the shutdown is answered");
    reply.expect("the shutdown is accepted");
    let mut last = None;
    while let Some(event) = tokio::time::timeout(Duration::from_secs(10), events.next())
        .await
        .expect("the asker's stream ends")
    {
        last = Some(event);
    }
    assert!(
        matches!(&last, Some(MarketEvent::Control(c)) if c.kind == datamancer::ControlKind::SessionClosing),
        "{last:?}"
    );
    daemon
        .exits_cleanly_within(common::GRACEFUL_STOP)
        .expect("the daemon exits cleanly after a shutdown its client asked for");
    let mut link = client.link();
    let mut end = None;
    while let Some(status) = tokio::time::timeout(Duration::from_secs(10), link.changed())
        .await
        .expect("the link ends")
    {
        end = Some(status);
    }
    assert_eq!(
        end,
        Some(datamancer_client::LinkStatus::Ended(
            datamancer_client::LinkEnd::Shutdown
        ))
    );
    assert!(
        !daemon.socket().exists(),
        "the daemon exited without unlinking its control socket"
    );
}

/// A WS port already taken refuses boot, as a taken web port does: the
/// daemon exits with an error naming the port, rather than running without WS.
#[cfg(feature = "ws")]
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_ws_port_already_taken_refuses_boot() {
    let taken = std::net::TcpListener::bind("127.0.0.1:0").expect("bind a port");
    let port = taken.local_addr().expect("port").port();
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path = dir.path().join("datamancerd.toml");
    std::fs::write(
        &config_path,
        format!(
            "[provider.scripted]\n\n[server]\nadmin_socket = {}\nservice_prefix = \"{}\"\n\n\
             [ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {port}\n",
            common::toml_path(&dir.path().join("admin.sock")),
            common::unique_prefix(),
        ),
    )
    .expect("write config");
    // Files, not pipes: the daemon's iceoryx2 trace log would fill a pipe no
    // one reads until it exits.
    let out_path = dir.path().join("daemon.out");
    let err_path = dir.path().join("daemon.err");
    let mut child = common::daemon_command(&config_path)
        .stdout(std::fs::File::create(&out_path).expect("stdout file"))
        .stderr(std::fs::File::create(&err_path).expect("stderr file"))
        .spawn()
        .expect("spawn datamancerd");
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait") {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            panic!("the daemon kept running with its WS port taken");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let said = std::fs::read_to_string(&out_path).expect("stdout")
        + &std::fs::read_to_string(&err_path).expect("stderr");
    assert!(!status.success(), "{said}");
    assert!(said.contains(&port.to_string()), "{said}");
    drop(taken);
}

/// The unit tests' own brokerage, `solo`, is in no built daemon: a config
/// naming its section is refused as any unknown key is.
#[test]
#[ignore = "spawns the daemon, which takes the single-instance lock"]
fn a_config_naming_the_unit_tests_brokerage_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let config_path = dir.path().join("datamancerd.toml");
    std::fs::write(
        &config_path,
        format!(
            "[provider.solo]\n\n[server]\nadmin_socket = {}\nservice_prefix = \"{}\"\n",
            common::toml_path(&dir.path().join("admin.sock")),
            common::unique_prefix(),
        ),
    )
    .expect("write config");
    let out_path = dir.path().join("daemon.out");
    let mut child = common::daemon_command(&config_path)
        .stdout(std::fs::File::create(&out_path).expect("stdout file"))
        .spawn()
        .expect("spawn datamancerd");
    let deadline = Instant::now() + Duration::from_secs(20);
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait") {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("the daemon runs with a [provider.solo] section");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    let said = std::fs::read_to_string(&out_path).expect("stdout");
    assert!(!status.success(), "{said}");
    assert!(said.contains("failed to parse config"), "{said}");
    assert!(said.contains("is TOML but not a daemon config"), "{said}");
}

/// The owner's `set-mode` shows on `ping` and in health at once, and a
/// restarted daemon reads it back from the mode file beside its config.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn set_mode_shows_on_ping_and_health_and_survives_a_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let live = serde_json::json!({"state": "standalone", "mode": "live", "from": "chosen"});
    let mut daemon = spawn_scripted_daemon(dir.path(), "", "");
    let mut conn = Conn::connect(daemon.socket());
    let ping = conn.request(r#"{"op":"ping"}"#);
    assert_eq!(
        ping["switch"],
        serde_json::json!({"state": "standalone", "mode": "paper", "from": "default"}),
        "{ping}"
    );
    let set = conn.request(r#"{"op":"set-mode","mode":"live"}"#);
    assert_eq!(set["switch"], live, "{set}");
    let ping = conn.request(r#"{"op":"ping"}"#);
    assert_eq!(ping["switch"], live, "{ping}");
    let health = conn.request(r#"{"op":"health"}"#);
    assert_eq!(health["health"]["daemon"]["switch"], live, "{health}");
    drop(conn);
    daemon
        .shutdown_within(Duration::from_secs(4))
        .expect("the daemon stops");
    // Releases the spawn lock the next daemon takes.
    drop(daemon);

    let restarted = spawn_scripted_daemon(dir.path(), "", "");
    let ping = common::round_trip(restarted.socket(), r#"{"op":"ping"}"#);
    assert_eq!(ping["switch"], live, "{ping}");
}

/// A mode file the daemon cannot read starts it on paper, marked unreadable.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn an_unreadable_mode_file_boots_paper() {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("mode.toml"), "mode = \"sandbox\"\n").expect("seed");
    let daemon = spawn_scripted_daemon(dir.path(), "", "");
    let ping = common::round_trip(daemon.socket(), r#"{"op":"ping"}"#);
    assert_eq!(
        ping["switch"],
        serde_json::json!({"state": "standalone", "mode": "paper", "from": "unreadable"}),
        "{ping}"
    );
}

/// Send requests on `stream` without waiting for their replies until the
/// daemon closes it; every reply. With a `session` name they are a `hello` and
/// that session's calls, without one they are pings.
fn flood_until_closed(
    stream: std::os::unix::net::UnixStream,
    session: Option<String>,
) -> Vec<serde_json::Value> {
    use std::io::{BufRead as _, BufReader, Write as _};

    let mut write = stream.try_clone().expect("clone");
    let writer = std::thread::spawn(move || {
        let call = if let Some(name) = session {
            writeln!(write, r#"{{"op":"hello","client":"{name}"}}"#).expect("hello");
            r#""op":"cancel-query","query":9999"#
        } else {
            r#""op":"ping""#
        };
        for id in 0u64.. {
            if writeln!(write, "{{{call},\"id\":{id}}}").is_err() {
                return;
            }
        }
    });
    let mut read = BufReader::new(stream);
    let mut replies = Vec::new();
    let mut line = String::new();
    // A daemon that exits with lines unread can reset the connection, and can
    // cut its last line short.
    while read.read_line(&mut line).is_ok() && line.ends_with('\n') {
        let reply: serde_json::Value = serde_json::from_str(&line).expect("a json line");
        if reply.get("push").is_none() {
            replies.push(reply);
        }
        line.clear();
    }
    writer.join().expect("writer");
    replies
}

/// Whatever a connection asks while the daemon shuts down, from before the
/// drain until the process ends, is answered as usual or `shutting_down`: a
/// request the daemon did not carry out is never answered `internal`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn no_request_across_a_shutdown_is_answered_internal() {
    use std::os::unix::net::UnixStream;

    let mut refused = 0;
    for round in 0..5 {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut daemon = spawn_scripted_daemon(dir.path(), "", "");
        let mut askers = Vec::new();
        for n in 0..12 {
            let stream = UnixStream::connect(daemon.socket()).expect("connect");
            // Every third connection has no session.
            let session = (n % 3 != 0).then(|| format!("c{n}"));
            askers.push(std::thread::spawn(move || {
                let replies = flood_until_closed(stream, session.clone());
                let first = replies.first().expect("a reply before the shutdown");
                assert_eq!(first["service"].is_string(), session.is_some(), "{first}");
                replies
            }));
        }
        let mut repeats: Vec<Conn> = (0..4).map(|_| Conn::connect(daemon.socket())).collect();
        for conn in &mut repeats {
            assert_eq!(conn.request(r#"{"op":"ping"}"#)["ok"], true);
        }
        std::thread::sleep(Duration::from_millis(200));
        let stopped = Conn::connect(daemon.socket()).request(r#"{"op":"shutdown"}"#);
        assert_eq!(stopped["ok"], true, "{stopped}");
        for mut conn in repeats {
            askers.push(std::thread::spawn(move || {
                std::iter::from_fn(|| conn.try_request(r#"{"op":"shutdown"}"#)).collect()
            }));
        }
        for asker in askers {
            for reply in asker.join().expect("asker") {
                match reply["code"].as_str() {
                    None => assert_eq!(reply["ok"], true, "{reply}"),
                    Some("unknown_query") => {}
                    Some("shutting_down") => {
                        assert_eq!(reply["verdict"], "relink", "{reply}");
                        refused += 1;
                    }
                    Some(_) => panic!("round {round}: {reply}"),
                }
            }
        }
        daemon
            .exits_cleanly_within(common::GRACEFUL_STOP)
            .expect("the daemon shuts down cleanly");
    }
    assert!(refused > 0, "no request met the shutdown");
}

/// Serve `path` as a way through to the daemon's `socket`. Once told on the
/// sender, every connection through it sends the daemon a request line past its
/// bound, for which the daemon ends the session.
fn relay_that_can_spoil(path: &Path, socket: &Path) -> tokio::sync::watch::Sender<()> {
    use datamancer_client::protocol::control::MAX_REQUEST_LINE;
    use tokio::io::AsyncWriteExt as _;
    use tokio::net::{UnixListener, UnixStream};

    let listener = UnixListener::bind(path).expect("bind the relay");
    let socket = socket.to_owned();
    let (spoil, told) = tokio::sync::watch::channel(());
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            let daemon = UnixStream::connect(&socket).await.expect("the daemon");
            let mut told = told.clone();
            let (mut from_client, mut to_client) = client.into_split();
            let (mut from_daemon, mut to_daemon) = daemon.into_split();
            tokio::spawn(async move {
                let up = async {
                    tokio::select! {
                        _ = tokio::io::copy(&mut from_client, &mut to_daemon) => {
                            let _ = to_daemon.shutdown().await;
                        }
                        Ok(()) = told.changed() => {
                            let mut line = vec![b'x'; MAX_REQUEST_LINE + 1];
                            line.push(b'\n');
                            let _ = to_daemon.write_all(&line).await;
                        }
                    }
                };
                let down = async {
                    let _ = tokio::io::copy(&mut from_daemon, &mut to_client).await;
                    let _ = to_client.shutdown().await;
                };
                tokio::join!(up, down);
            });
        }
    });
    spoil
}

/// A session the daemon has ended closes its connection though a credential
/// call hangs, on a keychain prompt nobody answers or, here, a store that is a
/// FIFO: a client whose event stream has ended learns the link's end once that
/// call has had its `timed_out`.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_session_the_daemon_ended_ends_its_link_though_a_credential_call_hangs() {
    use datamancer_client::ClientError;
    use datamancer_client::app::{Ensure, EnsureConfig, SpawnConfig};
    use datamancer_client::codes::Code;
    use datamancer_client::{Client as _, Connect as _, Link};
    use futures::StreamExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = common::spawn_daemon(
        dir.path(),
        common::unique_prefix(),
        "[provider.scripted]\n[provider.alpaca]\n",
        "",
        common::daemon_command,
    );
    let store = dir.path().join("credentials.json");
    let _ = std::fs::remove_file(&store);
    let made = std::process::Command::new("mkfifo").arg(&store).status();
    assert!(made.expect("mkfifo").success());

    let relay = dir.path().join("relay.sock");
    let spoil = relay_that_can_spoil(&relay, daemon.socket());
    let mut spawn = SpawnConfig::new("/nonexistent");
    spawn.log_path = Some(dir.path().join("log"));
    let mut config = EnsureConfig::new(spawn, "hung");
    config.control_socket = Some(relay);
    let Link {
        client,
        admin,
        mut events,
    } = Ensure::new(config).connect(1).await.expect("ensure");
    let link = client.link();
    let alpaca = datamancer::ProviderId::from_static("alpaca");
    let hung = admin.get_credentials(&alpaca);
    let ending = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        spoil.send(()).expect("the relay runs");
        while tokio::time::timeout(Duration::from_secs(10), events.next())
            .await
            .expect("the stream ends")
            .is_some()
        {}
        // Up to the daemon's own bound on the hung call, 35 s, and a margin.
        tokio::time::timeout(Duration::from_secs(40), link.ended()).await
    };
    let (hung, ended) = tokio::join!(hung, ending);
    // Let the store's read go, so that the daemon stops.
    let _ = std::fs::write(&store, "{}");
    assert!(ended.is_ok(), "the link outlives its session");
    assert!(
        matches!(&hung, Err(ClientError::Refused(refusal)) if refusal.code == Code::TimedOut),
        "{:?}",
        hung.map(|_| ())
    );
}

/// What another clone of a WebSocket client does behind its `close`.
#[cfg(feature = "ws")]
#[derive(Debug, Clone, Copy)]
enum Behind {
    Nothing,
    Close,
    Snapshot,
}

/// Close a WebSocket session with its backfill of trades still to be read, and
/// have another clone call `behind` once `pause` has passed. Checks that every
/// call returns, that the link ends and that the stream ends with its
/// `SessionClosing`.
#[cfg(feature = "ws")]
async fn assert_a_close_costs_no_event(port: u16, symbol: &str, behind: Behind, pause: Duration) {
    use datamancer_client::{Client as _, ClientError, LinkEnd};
    use futures::StreamExt as _;

    let (client, mut events) = connect_ws(port).await;
    let spec: datamancer_client::spec::SubscriptionSpec =
        serde_json::from_value(serde_json::json!({
            "provider": "scripted", "symbol": symbol, "kind": "trade",
            "scope": "live_backfill", "backfill_from": now_nanos() - 60_000_000_000_i64,
        }))
        .expect("spec");
    let reading = tokio::spawn(async move {
        let mut read = 0;
        let mut last = None;
        while let Some(event) = events.next().await {
            read += 1;
            last = Some(event);
            // Slower than the daemon sends, so that the tail waits in the sockets.
            if read % 100 == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        last
    });
    client.subscribe(&spec).await.expect("subscribed");
    tokio::time::sleep(Duration::from_millis(300)).await;

    let other = client.clone();
    let second = async {
        tokio::time::sleep(pause).await;
        match behind {
            Behind::Nothing => {}
            Behind::Close => other.close().await,
            Behind::Snapshot => {
                let refused = other.snapshot().await;
                assert!(
                    matches!(refused, Err(ClientError::Ended(LinkEnd::Closed))),
                    "{refused:?}"
                );
            }
        }
    };
    let case = format!("{behind:?} after {pause:?}");
    let link = client.link();
    let all = async { tokio::join!(client.close(), second, reading, link.ended()) };
    let ((), (), last, end) = tokio::time::timeout(Duration::from_secs(15), all)
        .await
        .unwrap_or_else(|_| panic!("{case}: a call, the stream or the link does not end"));
    assert_eq!(end, LinkEnd::Closed, "{case}");
    let last = last.expect("reader");
    assert!(
        matches!(&last, Some(MarketEvent::Control(c)) if c.kind == ControlKind::SessionClosing),
        "{case}: the stream lost its tail, {last:?} came last"
    );
}

/// A WebSocket session closed once, and closed with `behind` called by another
/// clone, over a spread of pauses, against one daemon on `port`.
#[cfg(feature = "ws")]
async fn assert_costs_no_event_behind_a_close(port: u16, behind: Behind) {
    let dir = tempfile::tempdir().expect("tempdir");
    let _daemon = spawn_scripted_daemon(
        dir.path(),
        "history_prints = 20000\nhistory_delay_ms = 1\nlive_interval_ms = 1\n",
        &format!("[ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {port}\n"),
    );
    assert_a_close_costs_no_event(port, "ONCE", Behind::Nothing, Duration::ZERO).await;
    for ms in [0, 1, 3, 10, 30, 100] {
        let symbol = format!("P{ms}");
        assert_a_close_costs_no_event(port, &symbol, behind, Duration::from_millis(ms)).await;
    }
}

/// A second `close` over WebSocket changes nothing: the stream still yields
/// what the daemon sends, its `SessionClosing` last.
#[cfg(feature = "ws")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_second_ws_close_costs_no_event() {
    assert_costs_no_event_behind_a_close(19045, Behind::Close).await;
}

/// Nor does any other call made behind a `close` over WebSocket, which fails
/// with the connection's end.
#[cfg(feature = "ws")]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_call_behind_a_ws_close_costs_no_event() {
    assert_costs_no_event_behind_a_close(19046, Behind::Snapshot).await;
}

/// The daemon command of a hosted start.
fn hosted_command(config_path: &Path) -> std::process::Command {
    let mut command = common::daemon_command(config_path);
    command.arg("--hosted");
    command
}

/// A hosted daemon answers before any `provision`, takes its mode from one,
/// refuses its owner's ops, serves its keyless provider throughout, and
/// neither reads nor writes the credential store or the mode file.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_hosted_daemon_waits_for_its_launcher_and_touches_no_store() {
    let dir = tempfile::tempdir().expect("tempdir");
    let store = dir.path().join("credentials.json");
    let mode_file = dir.path().join("mode.toml");
    // Anything that read these would see keys, and live.
    let planted = r#"{"alpaca":{"type":"api_key_pair","key_id":"PLANTED","secret":"planted"}}"#;
    std::fs::write(&store, planted).expect("plant a store");
    std::fs::write(&mode_file, "mode = \"live\"\n").expect("plant a mode");
    let mut daemon = common::spawn_daemon(
        dir.path(),
        common::unique_prefix(),
        "[provider.alpaca]\naccount_type = \"live\"\n[provider.scripted]\nhistory_prints = 3\n",
        "",
        hosted_command,
    );
    let ask = |line: &str| common::round_trip(daemon.socket(), line);

    let pong = ask(r#"{"op":"ping"}"#);
    assert_eq!(
        pong["switch"],
        serde_json::json!({"state": "hosted_waiting"})
    );
    assert_eq!(pong["credential_backend"], "none");
    let status = ask(r#"{"op":"provider-status"}"#);
    assert_eq!(status["switch"]["state"], "hosted_waiting");
    assert_eq!(status["brokerages"][0]["keys"], "none", "{status}");
    for entry in status["brokerages"][0]["entries"]
        .as_array()
        .expect("entries")
    {
        assert_eq!(entry["state"], "disabled", "{status}");
    }
    // A key that is never sent, so the check needs no network.
    for mode in ["paper", "live"] {
        let checked = ask(&format!(
            r#"{{"op":"check-credentials","brokerage":"alpaca","mode":"{mode}","credentials":{{"type":"api_key_pair","key_id":"AK1","secret":" "}}}}"#
        ));
        assert_eq!(checked["check"]["code"], "key_unsendable", "{checked}");
    }

    let mut conn = session_as(&daemon, "asker");
    let (_, service) = open_trade_query(&mut conn, "AAPL");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("node");
    let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
    assert_eq!(drain_trade_query(&mut subscriber), [1.0, 2.0, 3.0]);

    let given = ask(r#"{"op":"provision","mode":"paper","brokerages":{}}"#);
    assert_eq!(given["ok"], true, "{given}");
    let paper = serde_json::json!({"state": "hosted", "mode": "paper"});
    assert_eq!(given["switch"], paper);
    assert_eq!(ask(r#"{"op":"ping"}"#)["switch"], paper);
    for (line, code) in [
        (
            r#"{"op":"provision","mode":"live","brokerages":{}}"#,
            "mode_mismatch",
        ),
        (r#"{"op":"provision","mode":"paper"}"#, "bad_request"),
        (
            r#"{"op":"provision","mode":"paper","brokerages":{},"bogus":1}"#,
            "bad_request",
        ),
        (r#"{"op":"set-mode","mode":"live"}"#, "hosted"),
        (r#"{"op":"get-credentials","provider":"alpaca"}"#, "hosted"),
        (
            r#"{"op":"clear-credentials","provider":"alpaca"}"#,
            "hosted",
        ),
        (
            r#"{"op":"remove-provider","provider":"scripted"}"#,
            "hosted",
        ),
    ] {
        let refused = ask(line);
        assert_eq!(refused["code"], code, "{line}: {refused}");
    }
    assert_eq!(ask(r#"{"op":"ping"}"#)["switch"], paper);

    assert_eq!(std::fs::read_to_string(&store).expect("store"), planted);
    assert_eq!(
        std::fs::read_to_string(&mode_file).expect("mode"),
        "mode = \"live\"\n"
    );
    daemon
        .shutdown_within(Duration::from_secs(15))
        .expect("clean shutdown");
}
