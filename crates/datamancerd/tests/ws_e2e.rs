//! End-to-end WS client surface tests. `#[ignore]`d — they bind a socket and
//! spawn the real `datamancerd` binary (which needs a live iceoryx2 runtime);
//! run with:
//!
//! ```text
//! cargo test -p datamancerd --features ws --test ws_e2e -- --ignored
//! ```
//!
//! They exercise wiring (handshake/auth, `hello`, replies under their ids,
//! beats, pushed health, teardown), not live market data. The tests that subscribe
//! need `ALPACA_PAPER_API_KEY_ID` / `ALPACA_PAPER_API_SECRET_KEY` in the
//! environment (each test's `#[ignore]` reason says which, and each checks for
//! the pair before it spawns anything). The spawned daemon is the binary built
//! WITH the `ws` feature, so it runs the ws listener. Every daemon starts from
//! `common::daemon_command` and is owned by a [`common::DaemonGuard`].
//!
//! The tests of a slow call and of pushed health also need the feature
//! `scripted-provider`.
//!
//! **Windows note:** on Windows the daemon boots **WS-only** (no iceoryx2 node),
//! so `windows_ws_only_boot_smoke` needs no iceoryx2 runtime — it is the
//! end-to-end proof that the daemon runs on Windows and serves a WS session.

#![cfg(feature = "ws")]

mod common;

use std::sync::LazyLock;
use std::time::{Duration, Instant};

use common::DaemonGuard;
use futures::{SinkExt as _, StreamExt as _};
use tokio::sync::Mutex;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

/// The host diagnostics plane (`datamancer/diagnostics`) is a single-publisher
/// iceoryx2 service, so only one daemon may run at a time. Serialize the tests
/// (they otherwise run on parallel threads within this one test binary).
static DAEMON_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

// Fixed ports (19011/19012/19013) can collide with anything else already bound
// on the host — acceptable for these `#[ignore]`d, manually-run tests, which are
// also serialized by `DAEMON_LOCK` so they never collide with each other.

/// The Alpaca paper key pair the subscribing tests need. Checked before a
/// daemon is spawned, so a missing pair fails with a message that names it
/// and leaves nothing running, instead of a rejected subscribe failing an
/// assert halfway through the test.
fn require_paper_credentials() {
    for var in ["ALPACA_PAPER_API_KEY_ID", "ALPACA_PAPER_API_SECRET_KEY"] {
        assert!(
            std::env::var_os(var).is_some_and(|v| !v.is_empty()),
            "{var} must be set in the test's own environment: this test subscribes a real \
             alpaca-crypto pair (see the module docs)"
        );
    }
}

/// Spawn the daemon from a written config file. Returns the guard that stops
/// it when the test ends; the caller is responsible for waiting on WS
/// readiness.
fn spawn_daemon(dir: &std::path::Path, port: u16, auth_token: Option<&str>) -> DaemonGuard {
    spawn_daemon_full(dir, port, auth_token, None)
}

/// As `spawn_daemon`, but also lets the caller pin a tiny `[ws] channel_depth`
/// (used by the overrun test to force slow-consumer backpressure quickly).
fn spawn_daemon_full(
    dir: &std::path::Path,
    port: u16,
    auth_token: Option<&str>,
    channel_depth: Option<usize>,
) -> DaemonGuard {
    const CRYPTO: &str = "[provider.alpaca_crypto]\naccount_type = \"paper\"\nvenue = \"us\"\n";
    spawn_daemon_with(dir, port, CRYPTO, auth_token, channel_depth)
}

/// As `spawn_daemon_full`, with `provider` as the config's provider section.
fn spawn_daemon_with(
    dir: &std::path::Path,
    port: u16,
    provider: &str,
    auth_token: Option<&str>,
    channel_depth: Option<usize>,
) -> DaemonGuard {
    let socket = dir.join("admin.sock");
    let config_path = dir.join("datamancerd.toml");
    let auth_line = match auth_token {
        Some(t) => format!("auth_token = \"{t}\"\n"),
        None => String::new(),
    };
    let depth_line = match channel_depth {
        Some(d) => format!("channel_depth = {d}\n"),
        None => String::new(),
    };
    let config = format!(
        r#"
{provider}
[server]
admin_socket = "{socket}"
service_prefix = "datamancerd-ws-e2e-{port}"

[diagnostics]
publish_interval_ms = 200

[ws]
enabled = true
bind = "127.0.0.1"
port = {port}
{auth_line}{depth_line}"#,
        socket = socket.display(),
    );
    std::fs::write(&config_path, config).expect("write config");

    let child = common::daemon_command(&config_path)
        .spawn()
        .expect("spawn datamancerd");
    DaemonGuard::new(child, socket)
}

/// A raw connection to the daemon's WS listener.
type Ws =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Build a client request for the daemon: the wire version rides the handshake
/// as a required subprotocol.
fn ws_request(url: &str) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
    let mut request = url.into_client_request().expect("build request");
    request.headers_mut().insert(
        "sec-websocket-protocol",
        datamancer::transport_ws::WS_SUBPROTOCOL
            .parse()
            .expect("header"),
    );
    request
}

/// Retry `connect_async` until the ws listener is up or the deadline elapses.
async fn connect_when_ready(port: u16) -> Ws {
    let url = format!("ws://127.0.0.1:{port}/");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        match connect_async(ws_request(&url)).await {
            Ok((ws, _resp)) => return ws,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("ws never became ready: {e}"),
        }
    }
}

/// Read text frames until one parses to a JSON object whose `id` equals
/// `want_id`, returning that value. Skips interleaved event frames and pushes.
async fn read_reply<S>(ws: &mut S, want_id: u64) -> serde_json::Value
where
    S: futures::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        let msg = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("reply timed out")
            .expect("stream ended")
            .expect("ws error");
        if let Message::Text(t) = msg {
            let v: serde_json::Value = serde_json::from_str(&t).expect("parse frame");
            if v.get("id").and_then(serde_json::Value::as_u64) == Some(want_id) {
                return v;
            }
        }
    }
    panic!("no reply with id {want_id} arrived");
}

/// Send `frame` as one text frame.
async fn send<S>(ws: &mut S, frame: &str)
where
    S: futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    ws.send(Message::text(frame)).await.expect("send");
}

/// Say `hello` as `client` under id 0; the reply.
async fn say_hello<S>(ws: &mut S, client: &str) -> serde_json::Value
where
    S: futures::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>>
        + futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error>
        + Unpin,
{
    send(
        ws,
        &format!(r#"{{"op":"hello","client":"{client}","id":0}}"#),
    )
    .await;
    read_reply(ws, 0).await
}

/// A connection that is a session named `client`.
async fn session_when_ready(port: u16, client: &str) -> Ws {
    let mut ws = connect_when_ready(port).await;
    let welcome = say_hello(&mut ws, client).await;
    assert_eq!(welcome["ok"], true, "hello refused: {welcome}");
    ws
}

/// Every text frame up to the daemon's Close frame, each read within 10 s.
/// Fails if the connection ends without one.
async fn read_to_close(ws: &mut Ws) -> Vec<serde_json::Value> {
    let mut frames = Vec::new();
    loop {
        let message = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("neither a frame nor a close")
            .expect("ended with no Close frame")
            .expect("ws error");
        match message {
            Message::Text(text) => frames.push(serde_json::from_str(&text).expect("parse frame")),
            Message::Close(_) => return frames,
            _ => {}
        }
    }
}

/// How many of `frames` hold `value` under `key`.
fn count(frames: &[serde_json::Value], key: &str, value: &str) -> usize {
    frames.iter().filter(|frame| frame[key] == value).count()
}

/// A connection that has not said `hello` is refused everything else, stays
/// open, and is a session once it has.
#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime; run with --ignored"]
async fn hello_is_required_first() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19017;
    let _daemon = spawn_daemon(dir.path(), port, None);
    let mut ws = connect_when_ready(port).await;

    for (id, op) in [(1, "snapshot"), (2, "ping"), (3, "close"), (4, "shutdown")] {
        send(&mut ws, &format!(r#"{{"op":"{op}","id":{id}}}"#)).await;
        let refused = read_reply(&mut ws, id).await;
        assert_eq!(refused["ok"], false, "{op}: {refused}");
        assert_eq!(refused["code"], "bad_request", "{op}: {refused}");
    }

    let welcome = say_hello(&mut ws, "late").await;
    assert_eq!(welcome["ok"], true, "{welcome}");
    assert_eq!(welcome["version"], env!("CARGO_PKG_VERSION"), "{welcome}");
    assert!(welcome.get("service").is_none(), "{welcome}");
    send(&mut ws, r#"{"op":"snapshot","id":5}"#).await;
    let snapshot = read_reply(&mut ws, 5).await;
    assert!(snapshot["snapshot"].is_object(), "{snapshot}");
}

/// A session is sent a beat about once a second, told its figures, and has
/// each request answered under its own id.
#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime; run with --ignored"]
async fn a_ws_session_beats_and_answers_with_ids() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19018;
    let _daemon = spawn_daemon(dir.path(), port, None);
    let mut ws = connect_when_ready(port).await;
    let welcome = say_hello(&mut ws, "beats").await;
    assert_eq!(welcome["heartbeat_ms"], 1000, "{welcome}");
    assert!(welcome["answer_within_ms"].is_u64(), "{welcome}");

    for id in [7, 8] {
        send(&mut ws, &format!(r#"{{"op":"ping","id":{id}}}"#)).await;
    }
    let mut beats = 0;
    let mut answered = Vec::new();
    let read = async {
        while beats < 2 || answered.len() < 2 {
            let message = ws.next().await.expect("open").expect("ws error");
            let Message::Text(text) = message else {
                continue;
            };
            let frame: serde_json::Value = serde_json::from_str(&text).expect("parse frame");
            if frame["push"] == "beat" {
                beats += 1;
            } else {
                assert_eq!(frame["ok"], true, "{frame}");
                answered.push(frame["id"].as_u64().expect("an id"));
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(10), read)
        .await
        .expect("two beats and two replies in time");
    answered.sort_unstable();
    assert_eq!(answered, [7, 8]);
}

/// `close` ends the session's stream with its `session_closing` frame, and
/// the connection with a Close frame behind it.
#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime; run with --ignored"]
async fn a_closed_ws_session_ends_with_session_closing_then_the_close_frame() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19019;
    let _daemon = spawn_daemon(dir.path(), port, None);
    let mut ws = session_when_ready(port, "closes").await;

    send(&mut ws, r#"{"op":"close","id":1}"#).await;

    let frames = read_to_close(&mut ws).await;
    assert_eq!(count(&frames, "type", "session_closing"), 1, "{frames:?}");
    let closed = frames.iter().find(|frame| frame["id"] == 1);
    assert_eq!(closed.expect("answered")["ok"], true, "{frames:?}");
    assert_eq!(count(&frames, "push", "closing"), 0, "{frames:?}");
}

/// A `subscribe` waiting on its provider holds up neither a request sent
/// behind it nor the daemon's shutdown, which tells the session `closing`,
/// ends its stream with `session_closing`, and then closes the connection.
#[cfg(all(unix, feature = "scripted-provider"))]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime; run with --ignored"]
async fn a_slow_ws_call_hears_shutdown() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19020;
    let provider = "[provider.scripted]\nconnect_delay_ms = 60000\n";
    let daemon = spawn_daemon_with(dir.path(), port, provider, None, None);
    let mut ws = session_when_ready(port, "slow").await;

    send(
        &mut ws,
        r#"{"op":"subscribe","provider":"scripted","symbol":"AAPL","kind":"trade","id":1}"#,
    )
    .await;
    send(&mut ws, r#"{"op":"instruments","id":2}"#).await;
    // Read past anything but this: the subscribe is not answered before it.
    loop {
        let message = tokio::time::timeout(Duration::from_secs(5), ws.next())
            .await
            .expect("held up by the subscribe")
            .expect("open")
            .expect("ws error");
        let Message::Text(text) = message else {
            continue;
        };
        let frame: serde_json::Value = serde_json::from_str(&text).expect("parse frame");
        assert_ne!(frame["id"], 1, "the subscribe was answered first: {frame}");
        if frame["id"] == 2 {
            assert_eq!(frame["ok"], true, "{frame}");
            break;
        }
    }

    let asked = common::round_trip(daemon.control_endpoint(), r#"{"op":"shutdown"}"#);
    assert_eq!(asked["ok"], true, "{asked}");

    let frames = read_to_close(&mut ws).await;
    assert_eq!(count(&frames, "push", "closing"), 1, "{frames:?}");
    assert_eq!(count(&frames, "type", "session_closing"), 1, "{frames:?}");
    let subscribe = frames.iter().find(|frame| frame["id"] == 1);
    let subscribe = subscribe.expect("the subscribe is answered");
    assert_eq!(subscribe["code"], "session_closed", "{subscribe}");
}

/// The scripted provider's state in the health view `view`.
#[cfg(all(unix, feature = "scripted-provider"))]
fn scripted_state(view: &serde_json::Value) -> &serde_json::Value {
    let providers = view["providers"].as_array().expect("providers");
    let mut scripted = providers.iter().filter(|p| p["provider"] == "scripted");
    &scripted.next().expect("scripted is enumerated")["state"]
}

/// A session watching health is answered the view, and pushed one when a
/// provider changes and not as the daemon's intervals pass.
#[cfg(all(unix, feature = "scripted-provider"))]
#[tokio::test(flavor = "multi_thread")]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime; run with --ignored"]
async fn watch_health_on_a_ws_session_pushes_on_change_only() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19024;
    let daemon = spawn_daemon_with(dir.path(), port, "[provider.scripted]\n", None, None);
    let mut ws = session_when_ready(port, "watcher").await;

    send(&mut ws, r#"{"op":"watch-health","id":1}"#).await;
    let watching = read_reply(&mut ws, 1).await;
    assert_eq!(watching["ok"], true, "{watching}");
    assert_ne!(
        scripted_state(&watching["health"]),
        "disabled",
        "{watching}"
    );

    // Several of the daemon's 200 ms intervals, with nothing changed.
    let quiet = tokio::time::Instant::now() + Duration::from_secs(1);
    while let Ok(message) = tokio::time::timeout_at(quiet, ws.next()).await {
        let text = message.expect("open").expect("ws error");
        let text = text.to_text().expect("text");
        assert!(!text.contains(r#""push":"health""#), "no change: {text}");
    }

    let removed = common::round_trip(
        daemon.control_endpoint(),
        r#"{"op":"remove-provider","provider":"scripted"}"#,
    );
    assert_eq!(removed["ok"], true, "{removed}");
    let pushed = async {
        loop {
            let message = ws.next().await.expect("open").expect("ws error");
            let Message::Text(text) = message else {
                continue;
            };
            let frame: serde_json::Value = serde_json::from_str(&text).expect("parse frame");
            if frame["push"] == "health" && scripted_state(&frame["view"]) == "disabled" {
                return;
            }
        }
    };
    tokio::time::timeout(Duration::from_secs(5), pushed)
        .await
        .expect("the change is pushed");
}

/// A client that offers only the version before this one is refused the
/// handshake with 400.
#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime; run with --ignored"]
async fn an_old_subprotocol_is_refused_at_the_handshake() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19025;
    let _daemon = spawn_daemon(dir.path(), port, None);
    drop(connect_when_ready(port).await);

    let mut request = ws_request(&format!("ws://127.0.0.1:{port}/"));
    request.headers_mut().insert(
        "sec-websocket-protocol",
        "datamancer.v4".parse().expect("header"),
    );
    match connect_async(request).await {
        Err(tokio_tungstenite::tungstenite::Error::Http(response)) => assert_eq!(
            response.status(),
            tokio_tungstenite::tungstenite::http::StatusCode::BAD_REQUEST
        ),
        other => panic!("not refused: {:?}", other.map(|_| ())),
    }
}

#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime and Alpaca paper credentials in the environment; run with --ignored"]
async fn subscribe_reply_echoes_id_and_snapshot_returns() {
    require_paper_credentials();
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19011;
    let _daemon = spawn_daemon(dir.path(), port, None);

    let mut ws = session_when_ready(port, "paper").await;
    common::provision_paper(&dir.path().join("admin.sock"), "alpaca-crypto").await;

    // snapshot -> reply echoes id 7 with a snapshot object.
    ws.send(Message::text(r#"{"id":7,"op":"snapshot"}"#))
        .await
        .expect("send snapshot");
    let snap = read_reply(&mut ws, 7).await;
    assert_eq!(snap["id"], 7);
    assert_eq!(snap["ok"], serde_json::Value::Bool(true));
    assert!(snap["snapshot"].is_object(), "expected snapshot object");

    // subscribe paper crypto BTC/USD trade -> reply echoes id 8, ok.
    ws.send(Message::text(
        r#"{"id":8,"op":"subscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
    ))
    .await
    .expect("send subscribe");
    let sub = read_reply(&mut ws, 8).await;
    assert_eq!(sub["id"], 8);
    assert_eq!(
        sub["ok"],
        serde_json::Value::Bool(true),
        "subscribe reply: {sub}"
    );

    // Close cleanly; the server tears down its side. The guard stops the
    // daemon.
    let _ = ws.close(None).await;
}

/// SIGTERM the daemon while a live WS client is connected and assert the client
/// observes a graceful close (a `Close` frame or a clean end-of-stream) — not a
/// hang: the drain closes the connection's session, and the socket's writer
/// sends the Close frame behind its last event. All reads are bounded so a
/// regression FAILS instead of hanging.
// SIGTERM is a Unix concept; this test drives graceful drain via
// `libc::kill(SIGTERM)`. The Windows graceful-drain equivalent (CTRL_SHUTDOWN /
// the `shutdown` control op) is covered separately, so this one is Unix-only —
// which also keeps the ws_e2e binary compiling on Windows (no `libc::kill`).
#[cfg(unix)]
#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime and Alpaca paper credentials in the environment; run with --ignored"]
async fn graceful_shutdown_closes_live_connection() {
    require_paper_credentials();
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19013;
    let mut daemon = spawn_daemon(dir.path(), port, None);

    let mut ws = session_when_ready(port, "paper").await;
    common::provision_paper(&dir.path().join("admin.sock"), "alpaca-crypto").await;

    // Subscribe so the connection holds a live client session before shutdown.
    ws.send(Message::text(
        r#"{"id":1,"op":"subscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
    ))
    .await
    .expect("send subscribe");
    let sub = read_reply(&mut ws, 1).await;
    assert_eq!(
        sub["ok"],
        serde_json::Value::Bool(true),
        "subscribe reply: {sub}"
    );

    // Graceful termination (NOT SIGKILL): the daemon must tear down live WS
    // connections on its drain path.
    let pid = daemon.id().cast_signed();
    assert_eq!(
        unsafe { libc::kill(pid, libc::SIGTERM) },
        0,
        "SIGTERM failed"
    );

    // The client must observe a graceful close within the shutdown window:
    // either a `Close` frame or a clean end-of-stream (`None`). A regression that
    // leaves the connection blocked would time out here and FAIL the test.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut saw_close = false;
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
            Ok(Some(Ok(Message::Close(_))) | None) => {
                saw_close = true;
                break;
            }
            // Interleaved event/reply frames or a benign error on the closing
            // stream: keep reading until Close/EOF or the deadline.
            Ok(Some(Ok(_))) => {}
            Ok(Some(Err(_))) => {
                // A transport error as the peer goes away still means the server
                // side closed rather than hanging.
                saw_close = true;
                break;
            }
            Err(_) => break, // per-read timeout; fall through to overall deadline
        }
    }
    assert!(
        saw_close,
        "client never observed a graceful close after SIGTERM (connection hung)"
    );

    // The child must exit within the shutdown window (bounded try_wait poll so a
    // wedged daemon fails rather than hanging the test; the guard kills it on
    // the way out).
    let exit_deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        match daemon.try_wait().expect("try_wait") {
            Some(status) => break status,
            None if Instant::now() < exit_deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            None => panic!("daemon did not exit within the shutdown window after SIGTERM"),
        }
    };
    assert!(
        status.success(),
        "daemon exited non-zero after SIGTERM: {status:?}"
    );
}

#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime; run with --ignored"]
async fn missing_bearer_token_is_rejected() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19012;
    let _daemon = spawn_daemon(dir.path(), port, Some("secret"));

    // Wait for the listener to bind: a bare connect (no Authorization header)
    // must be *rejected* with a handshake error once the server is up. Retry
    // until we get a definite rejection (not a connection-refused during boot).
    let url = format!("ws://127.0.0.1:{port}/");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut rejected = false;
    while Instant::now() < deadline {
        match connect_async(&url).await {
            Ok(_) => panic!("handshake succeeded without a bearer token"),
            Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                assert_eq!(
                    resp.status(),
                    tokio_tungstenite::tungstenite::http::StatusCode::UNAUTHORIZED,
                    "expected 401"
                );
                rejected = true;
                break;
            }
            // Connection refused / io error while the daemon is still booting.
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    assert!(
        rejected,
        "server never rejected the unauthenticated handshake"
    );
}

/// A client that does not offer the wire-version subprotocol must be rejected
/// at the handshake with 400: nothing says it reads this version's frames.
#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime; run with --ignored"]
async fn missing_subprotocol_is_rejected() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19016;
    let _daemon = spawn_daemon(dir.path(), port, None);

    let url = format!("ws://127.0.0.1:{port}/");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut rejected = false;
    while Instant::now() < deadline {
        // Bare connect: no `Sec-WebSocket-Protocol` offer.
        match connect_async(&url).await {
            Ok(_) => panic!("handshake succeeded without the wire-version subprotocol"),
            Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => {
                assert_eq!(
                    resp.status(),
                    tokio_tungstenite::tungstenite::http::StatusCode::BAD_REQUEST,
                    "expected 400"
                );
                rejected = true;
                break;
            }
            // Connection refused / io error while the daemon is still booting.
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    assert!(
        rejected,
        "server never rejected the subprotocol-less handshake"
    );
}

/// Happy-path auth: with a configured bearer token AND a correct
/// `Authorization: Bearer secret` header, the upgrade succeeds and a `snapshot`
/// request returns `ok`. Complements `missing_bearer_token_is_rejected` (reject
/// path) by covering the accept path end-to-end.
#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime; run with --ignored"]
async fn correct_bearer_token_is_accepted() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19014;
    let _daemon = spawn_daemon(dir.path(), port, Some("secret"));

    // Retry the authenticated handshake until the listener is up (connection
    // refused during boot is transient); a definite success ends the loop.
    let url = format!("ws://127.0.0.1:{port}/");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut ws = loop {
        let mut request = ws_request(&url);
        request
            .headers_mut()
            .insert("authorization", "Bearer secret".parse().expect("header"));
        match connect_async(request).await {
            Ok((ws, _resp)) => break ws,
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("authenticated handshake never succeeded: {e}"),
        }
    };

    let welcome = say_hello(&mut ws, "authorized").await;
    assert_eq!(welcome["ok"], true, "hello refused: {welcome}");
    // snapshot -> reply echoes id 3 with ok=true and a snapshot object.
    ws.send(Message::text(r#"{"id":3,"op":"snapshot"}"#))
        .await
        .expect("send snapshot");
    let snap = read_reply(&mut ws, 3).await;
    assert_eq!(
        snap["ok"],
        serde_json::Value::Bool(true),
        "snapshot reply: {snap}"
    );
    assert!(snap["snapshot"].is_object(), "expected snapshot object");

    let _ = ws.close(None).await;
}

/// Slow-consumer overrun tears the connection down (I-1). With a tiny
/// `channel_depth = 1`, subscribing to an active symbol and then NOT reading
/// fills the bounded outbound channel; the pump's `Failed`, or the socket
/// writer's end, must end the session and close the socket. The client's
/// read side must observe a Close / EOF / transport error within a bounded
/// window — a regression that silently stalls would time out and FAIL.
///
/// MARKET-ACTIVITY DEPENDENCY (read before relying on this test): the daemon's
/// outbound path is `pump -> bounded mpsc(channel_depth) -> writer -> TCP`. To
/// force `Failed`, the mpsc must stay full, which only happens once the
/// client's TCP receive buffer is also full and back-pressures the writer. We
/// therefore (a) pin `channel_depth = 1` AND (b) connect with a tiny client
/// `SO_RCVBUF` so only a handful of un-read event frames are needed to overrun —
/// but it still requires SOME real Alpaca trades to arrive within the window.
///
/// To avoid a false FAIL on a quiet or light feed, this test first runs a
/// bounded warm-up read phase after subscribing: it reads frames and COUNTS
/// real event frames (an `EventFrame`-tagged object, i.e. one with a `"type"`
/// field such as `"trade"`/`"quote"`/`"bar"` — as opposed to the subscribe's
/// own reply, which has `"id"`/`"ok"` and no `"type"`). A single lone trade
/// is NOT enough: forcing the depth-1 channel + tiny rcvbuf to overrun needs a
/// SUSTAINED burst, so the warm-up must observe at least
/// `MIN_EVENTS_TO_PROVE_FLOW` events before the overrun assertion is trusted.
/// If fewer arrive within the warm-up window, the feed is too light to force an
/// overrun and this test soft-passes (prints an "inconclusive" message and
/// returns) without asserting teardown — that is a market-data gap, not a code
/// defect. Only once the feed is confirmed actively producing does the test
/// stop reading and assert teardown within the bounded window; a regression
/// that lets the connection stall while events are actively flowing now
/// genuinely FAILS the test. The bounded reads guarantee failure-not-hang
/// either way. Net: this test asserts teardown ONLY when market events are
/// confirmed flowing fast enough to overrun; it soft-passes (inconclusive) on a
/// quiet or light feed, so it never false-fails, and fails only if events were
/// actively flowing AND the connection did not tear down.
#[tokio::test]
#[ignore = "spawns the binary; needs a live iceoryx2 runtime, Alpaca paper credentials in the environment and live market activity; run with --ignored"]
async fn slow_consumer_overrun_tears_down_connection() {
    // A single lone trade does NOT prove the feed is producing fast enough to
    // overrun the depth-1 channel + tiny rcvbuf; require a small sustained burst
    // in warm-up before trusting the teardown assertion (else soft-pass).
    const MIN_EVENTS_TO_PROVE_FLOW: usize = 10;

    require_paper_credentials();
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19015;
    // Pin the outbound channel to depth 1 so minimal un-drained events overrun.
    let _daemon = spawn_daemon_full(dir.path(), port, None, Some(1));

    // Connect with a tiny receive buffer so the client's TCP window fills after
    // only a few un-read frames, back-pressuring the writer and overflowing the
    // depth-1 mpsc quickly. Retry until the listener is up.
    let sock_addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().expect("addr");
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut ws = loop {
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        let _ = socket.set_recv_buffer_size(2048); // best-effort; kernel clamps to its min
        match socket.connect(sock_addr).await {
            Ok(tcp) => {
                let request = ws_request(&format!("ws://127.0.0.1:{port}/"));
                match tokio_tungstenite::client_async(request, tcp).await {
                    Ok((ws, _resp)) => break ws,
                    Err(_) if Instant::now() < deadline => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(e) => panic!("ws handshake never succeeded: {e}"),
                }
            }
            Err(_) if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("tcp connect never succeeded: {e}"),
        }
    };

    let welcome = say_hello(&mut ws, "overrun").await;
    assert_eq!(welcome["ok"], true, "hello refused: {welcome}");
    // The listener answered, so the control socket is up too.
    common::provision_paper(&dir.path().join("admin.sock"), "alpaca-crypto").await;

    // Subscribe to an active paper symbol (same as the subscribe test), then stop
    // reading so events queue and overrun the depth-1 channel.
    ws.send(Message::text(
        r#"{"id":1,"op":"subscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
    ))
    .await
    .expect("send subscribe");
    let sub = read_reply(&mut ws, 1).await;
    assert_eq!(
        sub["ok"],
        serde_json::Value::Bool(true),
        "subscribe reply: {sub}"
    );

    // Bounded warm-up: keep reading (draining, so we don't overrun yet) and COUNT
    // real event frames (an `EventFrame`-tagged object, i.e. one with a `"type"`
    // field). The subscribe reply above (and any other control frame) has
    // `"id"`/`"ok"` and no `"type"`, so it does not count. A single lone trade
    // does NOT prove the feed is producing fast enough to overrun the depth-1
    // channel + tiny rcvbuf, so we require a small SUSTAINED burst before trusting
    // the overrun assertion; a quiet or light feed (fewer events) soft-passes
    // rather than false-failing.
    let warmup_deadline = Instant::now() + Duration::from_secs(15);
    let mut events_seen = 0usize;
    while events_seen < MIN_EVENTS_TO_PROVE_FLOW && Instant::now() < warmup_deadline {
        let remaining = warmup_deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(remaining, ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => {
                if let Ok(v) = serde_json::from_str::<serde_json::Value>(&t)
                    && v.get("type").is_some()
                {
                    events_seen += 1;
                }
            }
            Ok(Some(Ok(_))) => {} // other frame kinds (ping/etc.); keep reading
            // Connection ended during warm-up, or the warm-up window elapsed.
            Ok(Some(Err(_)) | None) | Err(_) => break,
        }
    }
    if events_seen < MIN_EVENTS_TO_PROVE_FLOW {
        eprintln!(
            "inconclusive: only {events_seen} market event(s) in warm-up window \
             (need {MIN_EVENTS_TO_PROVE_FLOW} to force overrun); skipping overrun assertion"
        );
        return;
    }

    // Deliberately stop reading past the sink's 30 s wait so the pump fills the
    // depth-1 channel and hits `Failed`, or the socket's writer gives up.
    tokio::time::sleep(Duration::from_mins(1)).await;

    // Now the server should be tearing us down: within ~15s the read side must
    // see a Close frame, EOF (`None`), or a transport error. Each read is bounded
    // so a regression (silent stall) FAILS here instead of hanging.
    let deadline = Instant::now() + Duration::from_secs(15);
    let mut torn_down = false;
    while Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(5), ws.next()).await {
            // Close frame, EOF, or a transport error as the peer goes away all
            // mean the server tore the connection down rather than stalling.
            Ok(Some(Ok(Message::Close(_)) | Err(_)) | None) => {
                torn_down = true;
                break;
            }
            Ok(Some(Ok(_))) => {} // queued event/reply frame draining out; keep reading
            Err(_) => break,      // per-read timeout; fall through to overall deadline
        }
    }
    assert!(
        torn_down,
        "client never observed teardown after slow-consumer overrun (connection stalled)"
    );
}

/// On Windows the daemon boots with no iceoryx2 node and serves its data over
/// the WS surface alone: a session's `snapshot` is answered, and
/// `watch-health` answers the health view. No provider is configured: the
/// point is boot and the session, not market data.
///
/// `#[ignore]`d: it spawns the real binary and binds a loopback port; run with
///   `cargo test -p datamancerd --features ws --test ws_e2e windows_ws_only_boot_smoke -- --ignored`
#[cfg(windows)]
#[tokio::test]
#[ignore = "spawns the binary + binds loopback; run with --ignored"]
async fn windows_ws_only_boot_smoke() {
    let _guard = DAEMON_LOCK.lock().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let port = 19097;
    // Windows control endpoint is a named pipe, not a filesystem socket; use a
    // unique pipe so this never collides with a real daemon's default pipe.
    //
    // `allow_any_integrity = true`: CI runners (GitHub Actions) execute at
    // *elevated* (High) integrity, and the Phase-3 control-pipe gate refuses to
    // boot elevated unless overridden (an elevated daemon's Medium-only pipe
    // would be unreachable by a Medium client). The test client here runs at the
    // same integrity as the daemon, so the override is safe and required for the
    // daemon to boot on CI. Locally (Medium integrity) the daemon boots without it.
    let config = format!(
        r#"
[server]
admin_socket = "\\\\.\\pipe\\datamancerd-winboot-smoke"
service_prefix = "datamancerd-winboot-smoke"
allow_any_integrity = true

[ws]
enabled = true
bind = "127.0.0.1"
port = {port}

[diagnostics]
publish_interval_ms = 200
"#
    );
    let config_path = dir.path().join("datamancerd.toml");
    std::fs::write(&config_path, config).expect("write config");
    let child = common::daemon_command(&config_path)
        .spawn()
        .expect("spawn datamancerd (WS-only boot on Windows)");
    let _daemon = DaemonGuard::new(
        child,
        std::path::PathBuf::from(r"\\.\pipe\datamancerd-winboot-smoke"),
    );

    let mut ws = session_when_ready(port, "smoke").await;

    // (1) Data plane: snapshot returns an ok reply with a snapshot object.
    send(&mut ws, r#"{"id":1,"op":"snapshot"}"#).await;
    let snap = read_reply(&mut ws, 1).await;
    assert_eq!(
        snap["ok"],
        serde_json::Value::Bool(true),
        "snapshot: {snap}"
    );
    assert!(snap["snapshot"].is_object(), "expected snapshot object");

    // (2) Health: watching it answers the view as it stands.
    send(&mut ws, r#"{"id":2,"op":"watch-health"}"#).await;
    let watching = read_reply(&mut ws, 2).await;
    assert_eq!(
        watching["ok"],
        serde_json::Value::Bool(true),
        "watch-health: {watching}"
    );
    assert!(
        watching["health"]["daemon"].is_object(),
        "expected the health view: {watching}"
    );

    let _ = ws.close(None).await;
}
