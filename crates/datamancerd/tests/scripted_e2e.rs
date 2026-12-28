//! End-to-end tests against the scripted provider: the backfill seam over
//! the control socket and iceoryx2, the latest-value seed, the refusals for
//! an unowned and a disabled provider, health while trades flow, a removed
//! and a reconfigured provider reaching open sessions, shutdown with a
//! stalled consumer, a third client backfill waiting under
//! `max_concurrent_backfills`, a stalled query's slot and the daemon
//! answering behind it, the daemon answering while a subscribe waits for a
//! cold provider, a client's stream ending when its daemon is killed or shut
//! down, a shutdown a client asks for on its own connection, and, with
//! feature `ws`, the backfill seam over WS and `capabilities` asked by
//! instrument over both transports. The daemon runs with
//! `[provider.scripted]` as its only provider, a credential store in the
//! test's tempdir, and no `ALPACA_*` variables, so the suite needs no network
//! and no credentials.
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

use common::{Conn, Daemon};
use datamancer::transport::{DataServiceName, DataSubscriber, Polled};
use datamancer::{ControlKind, MarketEvent};
use iceoryx2::prelude::{NodeBuilder, ipc_threadsafe};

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
    let mut subscriber = first.open_client("backfill-1", &node);
    let from = now_nanos() - 60_000_000_000;
    let subscribed_at = now_nanos();
    let reply = first.request(&format!(
        r#"{{"op":"subscribe","client":"backfill-1","provider":"scripted","symbol":"AAPL","kind":"trade","scope":"live_backfill","backfill_from":{from}}}"#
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
    let _second_subscriber = second.open_client("live-2", &node);
    let reply = second.request(
        r#"{"op":"subscribe","client":"live-2","provider":"scripted","symbol":"AAPL","kind":"trade"}"#,
    );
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
    let mut subscriber = conn.open_client("cold", &node);
    let from = now_nanos() - 60_000_000_000;
    let subscribed_at = now_nanos();
    let reply = conn.request(&format!(
        r#"{{"op":"subscribe","client":"cold","provider":"scripted","symbol":"AAPL","kind":"trade","scope":"live_backfill","backfill_from":{from}}}"#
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
        let mut subscriber = conn.open_client("seeded", &node);
        let reply = conn.request(
            r#"{"op":"subscribe","client":"seeded","provider":"scripted","symbol":"AAPL","kind":"trade"}"#,
        );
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
    let mut unseeded_sub = unseeded.open_client("unseeded", &node);
    let reply = unseeded.request(
        r#"{"op":"subscribe","client":"unseeded","provider":"scripted","symbol":"AAPL","kind":"trade","scope":"live","seed":false}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["scope"], "live", "{reply}");
    assert_eq!(reply["seed"], false, "{reply}");

    let mut joiner = Conn::connect(daemon.socket());
    let _joiner_sub = joiner.open_client("joiner", &node);
    let reply = joiner.request(
        r#"{"op":"subscribe","client":"joiner","provider":"scripted","symbol":"AAPL","kind":"trade","seed":true}"#,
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
    let mut seeded_sub = seeded.open_client("seeded", &node);
    let reply = seeded.request(
        r#"{"op":"subscribe","client":"seeded","provider":"scripted","symbol":"MSFT","kind":"trade","seed":true}"#,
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
    let mut subscriber = conn.open_client("unseeded", &node);
    let reply = conn.request(
        r#"{"op":"subscribe","client":"unseeded","provider":"scripted","symbol":"AAPL","kind":"trade","seed":false}"#,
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

/// `seed:false` inside `open-client` reaches the session it creates: the
/// opener's first event is a live print, and a joiner is told the session does
/// not seed.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn open_client_subscriptions_carry_seed_false_to_the_session() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "latest = true\nlatest_delay_ms = 1000\nlive_interval_ms = 3000\n",
        "",
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");

    let mut opener = Conn::connect(daemon.socket());
    let reply = opener.request(
        r#"{"op":"open-client","client":"opener","subscriptions":[{"provider":"scripted","symbol":"AAPL","kind":"trade","seed":false}]}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    let service: datamancer::transport::DataServiceName = reply["service"]
        .as_str()
        .expect("service name")
        .parse()
        .expect("a data-service name");
    let mut opener_sub =
        datamancer::transport::DataSubscriber::open(&node, &service).expect("subscriber");
    let seen = collect(&mut opener_sub, 1, Duration::from_secs(10));
    assert!(
        matches!(seen.first(), Some(Seen::Trade(price, ..)) if *price >= 100.0 && (price - 999.0).abs() > 1e-9),
        "the opener's first event must be a live print, not the seed: {seen:?}"
    );

    let mut joiner = Conn::connect(daemon.socket());
    let _joiner_sub = joiner.open_client("joiner", &node);
    let reply = joiner.request(
        r#"{"op":"subscribe","client":"joiner","provider":"scripted","symbol":"AAPL","kind":"trade"}"#,
    );
    assert_eq!(reply["ok"], true, "{reply}");
    assert_eq!(reply["joined"], true, "{reply}");
    assert_eq!(reply["seed"], false, "{reply}");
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
    let _subscriber = conn.open_client("refused", &node);

    for (provider, code) in [
        ("nobody", "unknown_provider"),
        ("alpaca", "provider_disabled"),
    ] {
        let reply = conn.request(&format!(
            r#"{{"op":"subscribe","client":"refused","provider":"{provider}","symbol":"AAPL","kind":"trade"}}"#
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
    let _subscriber = conn.open_client("again", &node);

    let first = conn.request(&subscribe_line("again", "AAPL"));
    assert_eq!(first["ok"], true, "{first}");

    let same = conn.request(&subscribe_line("again", "AAPL"));
    assert_eq!(same["ok"], false, "{same}");
    assert_eq!(same["code"], "duplicate_subscription", "{same}");
    assert_eq!(same["verdict"], "already_so", "{same}");
    assert_eq!(first["scope"], "live", "{first}");
    assert_eq!(same["scope"], first["scope"], "{same} against {first}");

    let other = conn.request(
        r#"{"op":"subscribe","client":"again","provider":"scripted","symbol":"AAPL","kind":"trade","seed":false}"#,
    );
    assert_eq!(other["ok"], false, "{other}");
    assert_eq!(other["code"], "subscription_differs", "{other}");
    assert_eq!(other["verdict"], "refused", "{other}");

    let unheld = conn.request(
        r#"{"op":"unsubscribe","client":"again","provider":"scripted","symbol":"MSFT","kind":"trade"}"#,
    );
    assert_eq!(unheld["ok"], false, "{unheld}");
    assert_eq!(unheld["code"], "not_subscribed", "{unheld}");
    assert_eq!(unheld["verdict"], "already_so", "{unheld}");

    // A held unseeded pair says so when asked again.
    let unseeded = r#"{"op":"subscribe","client":"again","provider":"scripted","symbol":"MSFT","kind":"trade","seed":false}"#;
    let first = conn.request(unseeded);
    assert_eq!(first["ok"], true, "{first}");
    assert_eq!(first["seed"], false, "{first}");
    let same = conn.request(unseeded);
    assert_eq!(same["verdict"], "already_so", "{same}");
    for field in ["scope", "seed"] {
        assert_eq!(same[field], first[field], "{field}: {same} against {first}");
    }
}

/// An `open-client` that names a pair twice opens no client, so it is not
/// answered "already so": it is a `bad_request`, refused.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn open_client_naming_a_pair_twice_is_a_bad_request() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "", "");
    let mut conn = Conn::connect(daemon.socket());

    let reply = conn.request(
        r#"{"op":"open-client","client":"twice","subscriptions":[{"provider":"scripted","symbol":"AAPL","kind":"trade"},{"provider":"scripted","symbol":"AAPL","kind":"trade"}]}"#,
    );
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], "bad_request", "{reply}");
    assert_eq!(reply["verdict"], "refused", "{reply}");
    assert!(reply.get("scope").is_none(), "{reply}");
    let listed = conn.request(r#"{"op":"list-clients"}"#);
    assert_eq!(listed["clients"], serde_json::json!([]), "{listed}");
}

/// A command for a client whose `open-client` is still making its
/// subscriptions is refused for now: the same command is taken once the open
/// has finished, so its verdict is `later`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_command_for_a_client_still_opening_is_refused_for_now() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    // The opener's connection is kept, so its end does not close the client.
    let mut opener = Conn::connect(daemon.socket());
    let open = std::thread::spawn(move || {
        let reply = opener.request(
            r#"{"op":"open-client","client":"cold","subscriptions":[{"provider":"scripted","symbol":"AAPL","kind":"trade"}]}"#,
        );
        (opener, reply)
    });
    wait_for_subscribes(daemon.socket(), 1);

    let line = subscribe_line("cold", "MSFT");
    let early =
        request_within(daemon.socket(), &line, Duration::from_secs(1)).expect("answered at once");
    assert_eq!(early["code"], "unknown_client", "{early}");
    assert_eq!(early["verdict"], "later", "{early}");

    let (_opener, reply) = open.join().expect("open-client thread");
    assert_eq!(reply["ok"], true, "{reply}");
    let late = request_within(daemon.socket(), &line, Duration::from_secs(10)).expect("answered");
    assert_eq!(late["ok"], true, "{late}");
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
    let _subscriber = conn.open_client("aged", &node);

    let reply = conn.request(
        r#"{"op":"subscribe","client":"aged","provider":"scripted","symbol":"AAPL","kind":"trade","scope":"live_backfill","backfill_from":1}"#,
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
/// consumer cannot take it for an empty range, and it is reaped.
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
    let mut conn = Conn::connect(daemon.socket());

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
    let mut conn = Conn::connect(daemon.socket());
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
    let mut conn = Conn::connect(daemon.socket());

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
    let mut conn = Conn::connect(daemon.socket());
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
) -> impl Fn() -> usize {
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
    let mut conn = Conn::connect(daemon.socket());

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
    let cancelled = request_within(daemon.socket(), &cancel, Duration::from_secs(2))
        .expect("cancel-query did not answer");
    assert_eq!(cancelled["ok"], true, "{cancelled}");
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
    let mut opener = Conn::connect(daemon.socket());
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

    let mut conn = Conn::connect(daemon.socket());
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
    let mut conn = Conn::connect(daemon.socket());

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
    let mut conn = Conn::connect(daemon.socket());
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
        let mut config = WsConfig::new(format!("ws://127.0.0.1:{port}/"));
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
/// session's scope and receives trades.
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

    let (mut creator, mut events) = connect_ws(PORT).await;
    let created = creator
        .subscribe(&spec.clone().with_backfill_from(from))
        .await
        .expect("subscribe");
    assert_eq!(created, Subscribed::created(backfill));

    let (mut joiner, mut joiner_events) = connect_ws(PORT).await;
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
}

/// Subscribe `client` pure-live to scripted `AAPL` trades on `conn`.
fn subscribe_aapl(conn: &mut Conn, client: &str) {
    let reply = conn.request(&format!(
        r#"{{"op":"subscribe","client":"{client}","provider":"scripted","symbol":"AAPL","kind":"trade"}}"#
    ));
    assert_eq!(reply["ok"], true, "subscribe rejected: {reply}");
}

/// The scripted provider's entry in a `health` reply.
fn scripted_health(conn: &mut Conn) -> serde_json::Value {
    let reply = conn.request(r#"{"op":"health"}"#);
    assert_eq!(reply["ok"], true, "health rejected: {reply}");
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
    let mut subscriber = conn.open_client("health", &node);
    subscribe_aapl(&mut conn, "health");

    let seen = collect(&mut subscriber, 3, Duration::from_secs(10));
    assert!(seen.len() >= 3, "trades never flowed: {seen:?}");
    assert_eq!(scripted_health(&mut conn)["state"], "connected");
    assert!(
        session_connection(&mut conn).get("up").is_some(),
        "the session is not up"
    );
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
    let mut subscriber = conn.open_client("removed", &node);
    subscribe_aapl(&mut conn, "removed");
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
    let mut subscriber = conn.open_client("resumed", &node);
    subscribe_aapl(&mut conn, "resumed");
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
    let mut subscriber = conn.open_client("reconfigured", &node);
    subscribe_aapl(&mut conn, "reconfigured");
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
    let _stalled = conn.open_client("stalled", &node);
    subscribe_aapl(&mut conn, "stalled");
    // Never poll: let every buffer between the provider and the port fill.
    std::thread::sleep(Duration::from_secs(3));

    daemon
        .shutdown_within(Duration::from_secs(4))
        .expect("the daemon shuts down cleanly within 4 s");
}

/// A client whose subscriber holds its port and stops reading leaves no pump
/// behind once it is closed: `close-client` answers at once, and nothing
/// publishes on its data service within 5 s of the reply, round after round.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_closed_client_with_a_stalled_consumer_leaves_no_pump() {
    use iceoryx2::service::port_factory::PortFactory as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    for round in 0..3 {
        let client = format!("stalled-{round}");
        let reply = conn.request(&format!(r#"{{"op":"open-client","client":"{client}"}}"#));
        assert_eq!(reply["ok"], true, "open-client rejected: {reply}");
        let service = reply["service"].as_str().expect("service name").to_string();
        let name: datamancer::transport::DataServiceName =
            service.parse().expect("a data-service name");
        let _stalled =
            datamancer::transport::DataSubscriber::open(&node, &name).expect("subscriber");
        subscribe_aapl(&mut conn, &client);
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

        let started = Instant::now();
        let reply = conn.request(&format!(r#"{{"op":"close-client","client":"{client}"}}"#));
        let took = started.elapsed();
        assert_eq!(reply["ok"], true, "close-client rejected: {reply}");
        assert!(
            took < Duration::from_secs(2),
            "round {round}: close-client answered after {took:?}"
        );
        // The close gives the stalled reader its 2 s, then aborts the pump.
        let deadline = Instant::now() + Duration::from_secs(5);
        while publishers() > 0 {
            assert!(
                Instant::now() < deadline,
                "round {round}: a publisher outlived its closed client"
            );
            std::thread::sleep(Duration::from_millis(10));
        }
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

/// A `subscribe` of `client` to scripted `symbol` trades.
fn subscribe_line(client: &str, symbol: &str) -> String {
    format!(
        r#"{{"op":"subscribe","client":"{client}","provider":"scripted","symbol":"{symbol}","kind":"trade"}}"#
    )
}

/// An `unsubscribe` of `client` from scripted `symbol` trades.
fn unsubscribe_line(client: &str, symbol: &str) -> String {
    format!(
        r#"{{"op":"unsubscribe","client":"{client}","provider":"scripted","symbol":"{symbol}","kind":"trade"}}"#
    )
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

/// Poll `subscriber` until a `SessionClosing` arrives, or the service closes
/// or `budget` elapses first. Returns whether it arrived.
fn saw_session_closing(subscriber: &mut DataSubscriber, budget: Duration) -> bool {
    let deadline = Instant::now() + budget;
    while Instant::now() < deadline {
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
        std::thread::sleep(Duration::from_millis(5));
    }
    false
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
    let _subscriber = conn.open_client("cold", &node);
    let subscribe = request_in_background(conn, subscribe_line("cold", "AAPL"));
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
    let _first_subscriber = first.open_client("first", &node);
    let mut second = Conn::connect(daemon.socket());
    let _second_subscriber = second.open_client("second", &node);

    let held = request_in_background(first, subscribe_line("first", "AAPL"));
    wait_for_subscribes(daemon.socket(), 1);
    let started = Instant::now();
    let reply = second.request(&subscribe_line("second", "MSFT"));
    let took = started.elapsed();
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(
        took < COLD_CONNECT + Duration::from_secs(2),
        "the second subscribe waited behind the first: {took:?}"
    );

    let (reply, _) = held.join().expect("subscribe thread");
    assert_eq!(reply.expect("first reply")["ok"], true);
}

/// `open-client` with an initial subscription to a cold provider answers once
/// the provider has the pair, and `ping` answers meanwhile.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn open_client_with_a_cold_subscription_leaves_the_actor_answering() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let conn = Conn::connect(daemon.socket());
    let open = request_in_background(
        conn,
        r#"{"op":"open-client","client":"cold","subscriptions":[{"provider":"scripted","symbol":"AAPL","kind":"trade"}]}"#
            .to_string(),
    );
    wait_for_subscribes(daemon.socket(), 1);

    let ping = request_within(daemon.socket(), r#"{"op":"ping"}"#, Duration::from_secs(1))
        .expect("ping did not answer during a cold open-client");
    assert_eq!(ping["ok"], true, "{ping}");

    let (reply, took) = open.join().expect("open-client thread");
    let reply = reply.expect("open-client reply");
    assert_eq!(reply["ok"], true, "{reply}");
    assert!(reply["service"].is_string(), "{reply}");
    assert!(
        took >= COLD_CONNECT,
        "the reply must wait for the provider: {took:?}"
    );
}

/// A client takes no other command until its `open-client` has answered: a
/// `subscribe` from another connection while the initial subscription waits
/// on a cold provider is refused at once, and cannot get between the open and
/// its subscriptions.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_client_still_opening_takes_no_other_command() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let open = request_in_background(
        Conn::connect(daemon.socket()),
        r#"{"op":"open-client","client":"cold","subscriptions":[{"provider":"scripted","symbol":"AAPL","kind":"trade"}]}"#
            .to_string(),
    );
    wait_for_subscribes(daemon.socket(), 1);

    let early = request_within(
        daemon.socket(),
        &subscribe_line("cold", "AAPL"),
        Duration::from_secs(1),
    )
    .expect("a subscribe to an opening client must be answered at once");
    assert_eq!(early["code"], "unknown_client", "{early}");
    assert!(
        early["message"]
            .as_str()
            .is_some_and(|message| message.contains("still opening")),
        "{early}"
    );

    let (reply, _) = open.join().expect("open-client thread");
    assert_eq!(reply.expect("open-client reply")["ok"], true);
}

/// An `open-client` whose second initial subscription is refused answers
/// that refusal and leaves no client: `list-clients` does not name it and the
/// name opens again.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_refused_initial_subscription_leaves_no_client() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());

    let reply = conn.request(
        r#"{"op":"open-client","client":"refused","subscriptions":[{"provider":"scripted","symbol":"AAPL","kind":"trade"},{"provider":"nobody","symbol":"AAPL","kind":"trade"}]}"#,
    );
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], "unknown_provider", "{reply}");

    let listed = conn.request(r#"{"op":"list-clients"}"#);
    assert_eq!(listed["clients"], serde_json::json!([]), "{listed}");
    let _subscriber = conn.open_client("refused", &node);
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
    let _subscriber = conn.open_client("cold", &node);
    let subscribe = request_in_background(conn, subscribe_line("cold", "AAPL"));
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

/// `close-client` while that client's subscribe waits for a cold provider
/// answers at once, and the subscribe answers `session_closed`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_client_closed_during_its_subscribe_reports_session_closed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_client("closed", &node);
    let subscribe = request_in_background(conn, subscribe_line("closed", "AAPL"));
    wait_for_subscribes(daemon.socket(), 1);

    let closed = request_within(
        daemon.socket(),
        r#"{"op":"close-client","client":"closed"}"#,
        Duration::from_secs(1),
    )
    .expect("close-client did not answer during the subscribe");
    assert_eq!(closed["ok"], true, "{closed}");

    let (reply, _) = subscribe.join().expect("subscribe thread");
    let reply = reply.expect("subscribe reply");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], "session_closed", "{reply}");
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
    let _subscriber = conn.open_client("x", &node);
    let _subscribe = request_in_background(conn, subscribe_line("x", "AAPL"));
    wait_for_subscribes(daemon.socket(), 1);
    let unsubscribe = request_in_background(
        Conn::connect(daemon.socket()),
        unsubscribe_line("x", "AAPL"),
    );
    // Nothing reports an unsubscribe queued behind the subscribe.
    std::thread::sleep(Duration::from_millis(300));

    let closed = request_within(
        daemon.socket(),
        r#"{"op":"close-client","client":"x"}"#,
        Duration::from_secs(1),
    )
    .expect("close-client did not answer during the unsubscribe");
    assert_eq!(closed["ok"], true, "{closed}");

    let (reply, took) = unsubscribe.join().expect("unsubscribe thread");
    let reply = reply.expect("unsubscribe reply");
    assert_eq!(reply["ok"], false, "{reply}");
    assert_eq!(reply["code"], "session_closed", "{reply}");
    assert!(
        took < Duration::from_secs(2),
        "the answer waited for the provider's connect: {took:?}"
    );
}

/// While a client's subscribe waits for a cold provider, an `unsubscribe` of
/// that pair from another connection waits for it and then takes the pair
/// down; an `unsubscribe` of another pair, and `ping`, answer at once.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn an_unsubscribe_waits_behind_its_own_pairs_cold_subscribe_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_client("x", &node);
    let subscribe = request_in_background(conn, subscribe_line("x", "AAPL"));
    wait_for_subscribes(daemon.socket(), 1);
    let unsubscribe = request_in_background(
        Conn::connect(daemon.socket()),
        unsubscribe_line("x", "AAPL"),
    );
    std::thread::sleep(Duration::from_millis(300));

    let other = request_within(
        daemon.socket(),
        &unsubscribe_line("x", "MSFT"),
        Duration::from_secs(1),
    )
    .expect("an unsubscribe of another pair waited behind the subscribe");
    assert_eq!(other["code"], "not_subscribed", "{other}");

    let ping = request_within(daemon.socket(), r#"{"op":"ping"}"#, Duration::from_secs(1))
        .expect("ping did not answer behind a waiting unsubscribe");
    assert_eq!(ping["ok"], true, "{ping}");

    let (reply, _) = subscribe.join().expect("subscribe thread");
    assert_eq!(reply.expect("subscribe reply")["ok"], true);
    let (reply, took) = unsubscribe.join().expect("unsubscribe thread");
    let reply = reply.expect("unsubscribe reply");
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
    let mut tapped = conn.open_client("tapped", &node);
    let reply = conn.request(
        r#"{"op":"subscribe","client":"tapped","provider":"scripted","symbol":"AAPL","kind":"trade","persistence":"tap_only"}"#,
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
    let _subscriber = conn.open_client("slow", &node);
    let _subscribe = request_in_background(conn, subscribe_line("slow", "MSFT"));
    let mut closing_conn = Conn::connect(daemon.socket());
    let _closing = closing_conn.open_client("closing", &node);
    let _closing_subscribe = request_in_background(closing_conn, subscribe_line("closing", "GOOG"));
    wait_for_subscribes(daemon.socket(), 3);
    let reply = request_within(
        daemon.socket(),
        r#"{"op":"close-client","client":"closing"}"#,
        Duration::from_secs(2),
    )
    .expect("close-client did not answer during the subscribe");
    assert_eq!(reply["ok"], true, "{reply}");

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
/// of 1, the next `open-client` is admitted while the connect still runs.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_client_closed_mid_subscribe_frees_its_slot_and_leaves_no_provider_subscription() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "connect_delay_ms = 3000\n",
        "[iceoryx2]\nmax_clients = 1\n",
    );
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_client("closed", &node);
    let subscribe = request_in_background(conn, subscribe_line("closed", "AAPL"));
    wait_for_subscribes(daemon.socket(), 1);
    let closed = round_trip_within(
        daemon.socket(),
        r#"{"op":"close-client","client":"closed"}"#,
    );
    assert_eq!(closed["ok"], true, "{closed}");
    let (reply, _) = subscribe.join().expect("subscribe thread");
    assert_eq!(reply.expect("subscribe reply")["code"], "session_closed");

    let mut conn = Conn::connect(daemon.socket());
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let reply = conn.request(r#"{"op":"open-client","client":"next"}"#);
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

/// `close-client` on an idle client ends its stream with `SessionClosing`.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_closed_idle_client_ends_with_session_closing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(dir.path(), "latest = false\n", "");
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let mut subscriber = conn.open_client("idle", &node);
    let closed = conn.request(r#"{"op":"close-client","client":"idle"}"#);
    assert_eq!(closed["ok"], true, "{closed}");
    assert!(
        saw_session_closing(&mut subscriber, Duration::from_secs(5)),
        "no SessionClosing after close-client"
    );
}

/// The data service of the second client a fresh `daemon` opens, found by
/// opening the first. An opener learns its service only from the reply, which
/// waits on a cold connect; client ids are sequential, so the next one's name
/// is known.
fn second_client_service(daemon: &Daemon) -> DataServiceName {
    let reply = Conn::connect(daemon.socket()).request(r#"{"op":"open-client","client":"namer"}"#);
    let namer = reply["service"].as_str().expect("service name");
    namer
        .rsplit_once('/')
        .map(|(prefix, _)| format!("{prefix}/1"))
        .expect("an id after the last slash")
        .parse()
        .expect("data-service name")
}

/// `close-client` during an `open-client` whose initial subscription waits
/// for a cold provider answers at once, the open answers `session_closed`,
/// and the stream ends with `SessionClosing` before the connect returns.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_client_closed_during_its_cold_open_ends_with_session_closing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let service = second_client_service(&daemon);
    let open = request_in_background(
        Conn::connect(daemon.socket()),
        r#"{"op":"open-client","client":"cold","subscriptions":[{"provider":"scripted","symbol":"AAPL","kind":"trade"}]}"#
            .to_string(),
    );
    wait_for_subscribes(daemon.socket(), 1);
    let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");

    let closed = round_trip_within(daemon.socket(), r#"{"op":"close-client","client":"cold"}"#);
    assert_eq!(closed["ok"], true, "{closed}");
    let (reply, _) = open.join().expect("open-client thread");
    let reply = reply.expect("open-client reply");
    assert_eq!(reply["code"], "session_closed", "{reply}");
    assert!(
        saw_session_closing(&mut subscriber, Duration::from_secs(2)),
        "no SessionClosing while the provider's connect still runs"
    );
}

/// A connection's EOF tears down the client it opened, not one since reopened
/// under that name on another connection: the reopened client stays listed
/// and keeps streaming.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_connection_eof_leaves_a_client_reopened_under_its_name() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_stall_daemon(dir.path(), 2);
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");

    // The opener stays armed for `x` after closing it, and for this query,
    // whose cancel is queued behind the client's teardown.
    let mut opener = Conn::connect(daemon.socket());
    let _first = opener.open_client("x", &node);
    let (query, service) = open_trade_query(&mut opener, "AAPL");
    let _stalled = DataSubscriber::open(&node, &service).expect("subscriber");
    let closed = opener.request(r#"{"op":"close-client","client":"x"}"#);
    assert_eq!(closed["ok"], true, "{closed}");

    let mut reopened = Conn::connect(daemon.socket());
    let mut subscriber = reopened.open_client("x", &node);
    subscribe_aapl(&mut reopened, "x");

    drop(opener);
    let deadline = Instant::now() + Duration::from_secs(5);
    while is_listed(&daemon, query) {
        assert!(
            Instant::now() < deadline,
            "the connection's EOF was never handled"
        );
        std::thread::sleep(Duration::from_millis(10));
    }

    let listed = reopened.request(r#"{"op":"list-clients"}"#);
    assert_eq!(listed["clients"], serde_json::json!(["x"]), "{listed}");
    // Drop what was buffered before the EOF was handled.
    trades_within(&mut subscriber, Duration::from_millis(500));
    assert!(
        trades_within(&mut subscriber, Duration::from_secs(2)) > 0,
        "the reopened client stopped streaming"
    );
}

/// With feature `ws`, a connection still waiting on a provider past the WS
/// step's limit is aborted, and the drain flushes the tap log again after the
/// closes, since that connection may release its session after the first
/// flush.
#[tokio::test(flavor = "multi_thread")]
#[cfg(feature = "ws")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn shutdown_flushes_the_tap_log_again_after_aborting_a_ws_connection() {
    use datamancer::{EventKind, Instrument, ProviderId};
    use datamancer_client::Client as _;
    use datamancer_client::spec::SubscriptionSpec;

    const PORT: u16 = 19027;

    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = common::spawn_daemon_with_server(
        dir.path(),
        common::unique_prefix(),
        "[provider.scripted]\nconnect_delay_ms = 60000\n",
        "shutdown_timeout_secs = 10",
        &format!("[ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {PORT}\n"),
        logged_command,
    );
    let instrument = Instrument::from_static(ProviderId::from_static("scripted"), "AAPL");
    let spec = SubscriptionSpec::new(instrument, EventKind::Trade);
    let (mut client, _events) = connect_ws(PORT).await;
    let _subscribing = tokio::spawn(async move {
        let _ = client.subscribe(&spec).await;
        client
    });
    wait_for_subscribes(daemon.socket(), 1);

    daemon
        .shutdown_within(Duration::from_secs(9))
        .expect("the daemon shuts down cleanly within 9 s");
    let log = std::fs::read_to_string(dir.path().join("daemon.log")).expect("daemon log");
    let phases = log
        .lines()
        .find(|line| line.contains("drain phases"))
        .unwrap_or_else(|| panic!("no drain phases logged:\n{log}"));
    assert_eq!(
        phases.matches("tap-log-flush").count(),
        2,
        "the tap log is flushed again after the aborted connection: {phases}"
    );
}

/// With `shutdown_timeout_secs = 2` the WS step is aborted at 1 s, and the
/// wait for its sessions ends at that same deadline: the drain keeps its
/// half of the budget, closes the open client and flushes the tap log twice.
#[tokio::test(flavor = "multi_thread")]
#[cfg(feature = "ws")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_short_shutdown_still_drains_after_aborting_a_ws_connection() {
    use datamancer::{EventKind, Instrument, ProviderId};
    use datamancer_client::Client as _;
    use datamancer_client::spec::SubscriptionSpec;

    const PORT: u16 = 19041;

    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon = common::spawn_daemon_with_server(
        dir.path(),
        common::unique_prefix(),
        "[provider.scripted]\nconnect_delay_ms = 60000\n",
        "shutdown_timeout_secs = 2",
        &format!("[ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {PORT}\n"),
        logged_command,
    );
    // An idle iceoryx2 client, which the drain has to close and flush.
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let mut conn = Conn::connect(daemon.socket());
    let _subscriber = conn.open_client("idle", &node);

    let instrument = Instrument::from_static(ProviderId::from_static("scripted"), "AAPL");
    let spec = SubscriptionSpec::new(instrument, EventKind::Trade);
    let (mut client, _events) = connect_ws(PORT).await;
    let _subscribing = tokio::spawn(async move {
        let _ = client.subscribe(&spec).await;
        client
    });
    wait_for_subscribes(daemon.socket(), 1);

    daemon
        .shutdown_within(Duration::from_secs(9))
        .expect("the daemon shuts down cleanly within 9 s");
    let log = std::fs::read_to_string(dir.path().join("daemon.log")).expect("daemon log");
    assert!(
        !log.contains("shutdown drain exceeded timeout"),
        "the drain was cut off:\n{log}"
    );
    let phases = log
        .lines()
        .find(|line| line.contains("drain phases"))
        .unwrap_or_else(|| panic!("no drain phases logged:\n{log}"));
    assert_eq!(
        phases.matches("tap-log-flush").count(),
        2,
        "both tap-log flushes ran: {phases}"
    );
    assert!(phases.contains("client-flush:idle"), "{phases}");
}

/// One request on a connection of its own, answered within a second.
fn round_trip_within(socket: &Path, request: &str) -> serde_json::Value {
    request_within(socket, request, Duration::from_secs(1)).expect("no reply within 1 s")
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
    let mut subscriber = conn.open_client("capped", &node);
    let from = now_nanos() - 60_000_000_000;
    let started = Instant::now();
    for symbol in ["AAPL", "MSFT", "NVDA"] {
        let reply = conn.request(&format!(
            r#"{{"op":"subscribe","client":"capped","provider":"scripted","symbol":"{symbol}","kind":"trade","scope":"live_backfill","backfill_from":{from}}}"#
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

/// The most initial subscriptions one `open-client` takes.
const MAX_INITIAL_SUBSCRIPTIONS: usize = 1024;

/// An `open-client` with one initial subscription over the limit is refused
/// at once, without waiting for the provider, and `ping` answers.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn an_open_client_over_the_subscription_limit_is_refused_at_once() {
    let (ping, open) = ping_during_a_wide_cold_open(MAX_INITIAL_SUBSCRIPTIONS + 1);
    assert!(ping, "ping went unanswered behind a refused open-client");
    let open = open.expect("the refusal answers at once");
    assert_eq!(open["code"], "bad_request", "{open}");
}

/// An `open-client` with as many initial subscriptions as the limit allows
/// leaves `ping` answering while it waits for its provider.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn an_open_client_at_the_subscription_limit_leaves_the_actor_answering() {
    let (ping, open) = ping_during_a_wide_cold_open(MAX_INITIAL_SUBSCRIPTIONS);
    assert!(ping, "ping went unanswered during a wide cold open-client");
    assert!(open.is_none(), "the open is still waiting on its provider");
}

/// Send an `open-client` with `count` initial subscriptions to a cold
/// provider. Returns whether a `ping` answered within 2 s meanwhile, and the
/// open's reply if it had one by then.
fn ping_during_a_wide_cold_open(count: usize) -> (bool, Option<serde_json::Value>) {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let open = request_in_background(
        Conn::connect(daemon.socket()),
        format!(
            r#"{{"op":"open-client","client":"wide","subscriptions":[{}]}}"#,
            trade_subscriptions(count)
        ),
    );
    std::thread::sleep(Duration::from_millis(500));

    let ping = request_within(daemon.socket(), r#"{"op":"ping"}"#, Duration::from_secs(2));
    let reply = open
        .is_finished()
        .then(|| open.join().expect("open-client thread").0)
        .flatten();
    (ping.is_some(), reply)
}

/// `count` initial trade subscriptions to scripted symbols `S0`, `S1`, …, as
/// the comma-separated body of an `open-client`'s `subscriptions` array.
fn trade_subscriptions(count: usize) -> String {
    (0..count)
        .map(|i| format!(r#"{{"provider":"scripted","symbol":"S{i}","kind":"trade"}}"#))
        .collect::<Vec<_>>()
        .join(",")
}

/// How many subscribes the scripted provider has been asked for.
fn scripted_subscribes(socket: &Path) -> u64 {
    scripted_calls(socket, Duration::from_secs(5))
        .expect("snapshot")
        .subscribes
}

/// An `open-client` with as many initial subscriptions as the limit allows
/// opens them all.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn an_open_client_at_the_subscription_limit_opens_them_all() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon =
        spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 60000\n", "");
    let mut conn = Conn::connect(daemon.socket());
    let reply = conn.request(&format!(
        r#"{{"op":"open-client","client":"wide","subscriptions":[{}]}}"#,
        trade_subscriptions(MAX_INITIAL_SUBSCRIPTIONS)
    ));
    assert_eq!(reply["ok"], true, "{reply}");
    let calls = scripted_calls(daemon.socket(), Duration::from_secs(5)).expect("snapshot");
    assert_eq!(calls.active, MAX_INITIAL_SUBSCRIPTIONS as u64, "{calls:?}");
}

/// An `open-client` refused for one initial subscription over the limit
/// makes none of them at the provider and takes no `max_clients` slot.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn an_open_client_over_the_subscription_limit_makes_no_provider_subscriptions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "connect_delay_ms = 20\n",
        "[iceoryx2]\nmax_clients = 1\n",
    );
    let mut conn = Conn::connect(daemon.socket());
    let reply = conn.request(&format!(
        r#"{{"op":"open-client","client":"wide","subscriptions":[{}]}}"#,
        trade_subscriptions(MAX_INITIAL_SUBSCRIPTIONS + 1)
    ));
    assert_eq!(reply["code"], "bad_request", "{reply}");
    let listed = conn.request(r#"{"op":"list-clients"}"#);
    assert_eq!(listed["clients"], serde_json::json!([]), "{listed}");

    assert_eq!(
        wait_until_none_held(daemon.socket(), Duration::from_secs(10)),
        0,
        "the refused open-client made subscribes at the provider"
    );
    let reopen = conn.request(r#"{"op":"open-client","client":"next"}"#);
    assert_eq!(reopen["ok"], true, "{reopen}");
}

/// An `open-client` its provider refuses one initial subscription of, once
/// all of them have reached it, leaves the provider holding none of the
/// others.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn an_open_client_refused_by_its_provider_leaves_no_provider_subscriptions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_scripted_daemon(
        dir.path(),
        "connect_delay_ms = 1000\nfailing_live_symbol = \"S1\"\n",
        "",
    );
    let open = request_in_background(
        Conn::connect(daemon.socket()),
        format!(
            r#"{{"op":"open-client","client":"partly","subscriptions":[{}]}}"#,
            trade_subscriptions(4)
        ),
    );
    wait_for_subscribes(daemon.socket(), 4);
    let (reply, _) = open.join().expect("open-client thread");
    let reply = reply.expect("open-client reply");
    assert_eq!(reply["code"], "provider_refused", "{reply}");

    // The refused subscribe left nothing to release.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let calls = scripted_calls(daemon.socket(), Duration::from_secs(5)).expect("snapshot");
        assert_eq!(calls.subscribes, 4, "{calls:?}");
        if calls.unsubscribes == 3 && calls.active == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the refused open-client left subscriptions at the provider: {calls:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
}

/// A client closed while several of its initial subscriptions are being
/// opened, all at once, ends its stream before the provider's connects
/// return, and the subscriptions those connects return are released.
#[test]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
fn a_client_closed_during_several_cold_subscribes_ends_at_once_and_leaves_none() {
    let dir = tempfile::tempdir().expect("tempdir");
    let daemon = spawn_cold_daemon(dir.path());
    let node = NodeBuilder::new()
        .create::<ipc_threadsafe::Service>()
        .expect("iceoryx2 node");
    let service = second_client_service(&daemon);
    let open = request_in_background(
        Conn::connect(daemon.socket()),
        format!(
            r#"{{"op":"open-client","client":"cold","subscriptions":[{}]}}"#,
            trade_subscriptions(4)
        ),
    );
    wait_for_subscribes(daemon.socket(), 4);
    let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");

    let closed = round_trip_within(daemon.socket(), r#"{"op":"close-client","client":"cold"}"#);
    assert_eq!(closed["ok"], true, "{closed}");
    let (reply, _) = open.join().expect("open-client thread");
    assert_eq!(reply.expect("open-client reply")["code"], "session_closed");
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
        let names = ["x", "y", "z"].map(|n| format!("{n}{round}"));
        // Each opener stays connected, so no EOF tears its client down.
        let mut openers = Vec::new();
        for name in &names {
            let mut opener = Conn::connect(daemon.socket());
            let reply = opener.request(&format!(r#"{{"op":"open-client","client":"{name}"}}"#));
            assert_eq!(reply["ok"], true, "{reply}");
            openers.push(opener);
        }
        let before = scripted_subscribes(daemon.socket());
        let creating = request_in_background(
            Conn::connect(daemon.socket()),
            subscribe_line(&names[0], &symbol),
        );
        wait_for_subscribes(daemon.socket(), before + 1);
        let joining = [&names[1], &names[2]].map(|name| {
            request_in_background(
                Conn::connect(daemon.socket()),
                subscribe_line(name, &symbol),
            )
        });
        std::thread::sleep(Duration::from_millis(300));

        let closed = round_trip_within(
            daemon.socket(),
            &format!(r#"{{"op":"close-client","client":"{}"}}"#, names[0]),
        );
        assert_eq!(closed["ok"], true, "{closed}");
        let (reply, _) = creating.join().expect("thread");
        assert_eq!(reply.expect("reply")["code"], "session_closed");
        for (i, join) in joining.into_iter().enumerate() {
            let (reply, took) = join.join().expect("thread");
            let reply = reply.expect("a joiner's reply");
            if reply["ok"] != true {
                failures.push(format!("round {round} joiner {i} after {took:?}: {reply}"));
            }
        }
        for name in &names[1..] {
            common::round_trip(
                daemon.socket(),
                &format!(r#"{{"op":"close-client","client":"{name}"}}"#),
            );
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

    let (mut client, mut events) = datamancer_client::iceoryx2::Iceoryx2Client::connect({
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
        let mut subscriber = conn.open_client("probe", &node);
        let reply = conn.request(
            r#"{"op":"subscribe","client":"probe","provider":"scripted","symbol":"AAPL","kind":"trade"}"#,
        );
        assert_eq!(reply["ok"], true, "subscribe rejected: {reply}");
        let before = collect(&mut subscriber, 3, Duration::from_secs(10));
        assert!(before.len() >= 3, "AAPL never flowed: {before:?}");

        let reply = conn.request(&format!(
            r#"{{"op":"subscribe","client":"probe","provider":"scripted","symbol":"{symbol}","kind":"trade"}}"#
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
        let mut conn = Conn::connect(daemon.socket());
        let (_, service) = open_trade_query(&mut conn, symbol);
        let mut subscriber = DataSubscriber::open(&node, &service).expect("subscriber");
        assert_eq!(
            drain_trade_query(&mut subscriber),
            vec![1.0, 2.0, 3.0, 4.0, 5.0],
            "{symbol:?}"
        );
    }
}

/// One raw control frame over WS, and the reply carrying its id.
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
    ws.send(Message::text(frame)).await.expect("send");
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

    let (mut uds, _uds_events) = datamancer_client::iceoryx2::Iceoryx2Client::connect(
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

    let (mut ws, _ws_events) = connect_ws(PORT).await;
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
/// daemon unlinks its control socket and exits cleanly. How a shutdown drains
/// other clients is checked by
/// `shutdown_ends_a_clients_stream_after_its_session_closing`. The asker's
/// stream is not checked: `shutdown_daemon` consumes the handle, and dropping
/// a client ends its stream at once, so whether the daemon's `SessionClosing`
/// reaches it first depends on timing.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the daemon, needs a live iceoryx2 runtime"]
async fn a_shutdown_on_the_clients_own_connection_is_accepted_and_the_daemon_exits_cleanly() {
    use datamancer_client::app::{AppHandle, EnsureConfig};
    use futures::StreamExt as _;

    let dir = tempfile::tempdir().expect("tempdir");
    let mut daemon =
        spawn_scripted_daemon(dir.path(), "latest = false\nlive_interval_ms = 1\n", "");
    let mut cfg = EnsureConfig::new(env!("CARGO_BIN_EXE_datamancerd"), "self-stopped");
    cfg.control_socket = Some(daemon.socket().to_path_buf());
    cfg.log_path = Some(dir.path().join("ensure.log"));
    let (mut handle, mut events) = AppHandle::ensure(cfg).await.expect("ensure");
    let spec: datamancer_client::spec::SubscriptionSpec =
        serde_json::from_str(r#"{"provider":"scripted","symbol":"AAPL","kind":"trade"}"#)
            .expect("spec");
    handle.subscribe(&spec).await.expect("subscribe");
    loop {
        let event = tokio::time::timeout(Duration::from_secs(10), events.next())
            .await
            .expect("a trade arrives")
            .expect("the stream is open");
        if matches!(event, MarketEvent::Trade(_)) {
            break;
        }
    }

    let reply = tokio::time::timeout(Duration::from_secs(15), handle.shutdown_daemon())
        .await
        .expect("the shutdown is answered");
    reply.expect("the shutdown is accepted");
    daemon
        .exits_cleanly_within(common::GRACEFUL_STOP)
        .expect("the daemon exits cleanly after a shutdown its client asked for");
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
            "[provider.scripted]\n\n[server]\nadmin_socket = \"{}\"\nservice_prefix = \"{}\"\n\n\
             [ws]\nenabled = true\nbind = \"127.0.0.1\"\nport = {port}\n",
            dir.path().join("admin.sock").display(),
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
