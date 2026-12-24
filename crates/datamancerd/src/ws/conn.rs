//! One accepted WebSocket connection = one client. Mirrors the UDS-control +
//! iceoryx2-sink pairing in `server.rs`, but over a single socket: inbound
//! control frames drive this connection's `ClientSession`; its multiplexed
//! `EventStream` is pumped to the socket via the crate's `WsDataSink` +
//! single-writer task. Replies and event frames funnel through the one writer.

use datamancer_provider::Secret;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use datamancer::traits::{EventSink, PublishOutcome};
use datamancer::transport_ws::{WS_SUBPROTOCOL, WsDataSink, run_writer};
use datamancer::{ClientSession, Datamancer};
use futures::StreamExt as _;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as HsRequest, Response as HsResponse,
};

use crate::control::{Code, refusal, unsubscribe_refusal};
use crate::server::{REPUBLISH_FIRST_WAIT, REPUBLISH_MAX_WAIT};
use crate::ws::protocol::{ws_reply_from_library_error, ws_subscribe_refused};
use crate::ws::{WsHealthPush, WsReply, WsRequest};

/// Accept the WS handshake (enforcing the bearer token if configured), then run
/// the bridge until the socket closes or the client session ends.
// 9 params: transport + auth + the two health-push inputs + shutdown. Bundling
// them into a struct would add indirection without added clarity.
#[allow(clippy::too_many_arguments)]
pub async fn handle_connection(
    tcp: TcpStream,
    peer: SocketAddr,
    dm: Datamancer,
    auth_token: Option<Arc<Secret>>,
    channel_depth: usize,
    stamp: crate::server::Stamp,
    diag_interval: Duration,
    mut shutdown: tokio::sync::broadcast::Receiver<()>,
    sessions: super::WsSessions,
) {
    let ws = match accept_with_auth(tcp, auth_token).await {
        Ok(ws) => ws,
        Err(e) => {
            tracing::warn!(%peer, error = %e, "ws handshake rejected");
            return;
        }
    };
    tracing::info!(%peer, "ws client connected");

    let (write, mut read) = ws.split();

    // Single writer: both event frames (via the sink) and control replies enqueue
    // strings on this channel; `run_writer` drains it to the socket.
    let (tx, rx) = mpsc::channel::<String>(channel_depth);
    let writer = tokio::spawn(run_writer(rx, write));

    // Open this connection's client and start pumping its stream into the sink.
    let session = dm.client_session();
    let sink: Arc<dyn EventSink> = Arc::new(WsDataSink::new(tx.clone()));
    let stream = match session.take_events().await {
        Ok(stream) => stream,
        Err(e) => {
            // `id:0` is the out-of-band sentinel: this failure precedes any
            // client request, so there is no request id to echo. We skip
            // `session.close()` because the stream was never taken — there is no
            // pump/terminal frame to drain, and the session drops cleanly.
            tracing::warn!(%peer, error = %e, "take_events failed");
            let _ = tx.try_send(
                serde_json::to_string(&ws_reply_from_library_error(0, &e)).unwrap_or_default(),
            );
            return;
        }
    };
    let session_id = session.id();
    sessions.opened(session_id);
    // Per-connection cancel: the pump signals this when a publish fails, so the
    // read loop breaks into the shared teardown path (tearing the socket down)
    // rather than leaving the connection silently stalled. `notify_one` stores a
    // permit, so a `notified()` that races after the signal still completes.
    let cancel = Arc::new(tokio::sync::Notify::new());
    let pump = spawn_pump(stream, sink, Arc::clone(&cancel));

    // Control loop: read frames, dispatch against the session, reply on `tx`.
    // Also select on the daemon-wide shutdown signal so graceful drain triggers
    // this connection's teardown instead of leaving it blocked on the read.
    let mut closed_by_client = false;
    let mut drained = false;
    // Health-push tasks started by `watch-health` subscribes on this connection.
    // Each holds a `tx` clone; teardown aborts them so the writer channel closes.
    let mut health_pushers: Vec<tokio::task::JoinHandle<()>> = Vec::new();
    loop {
        let msg = tokio::select! {
            // Any resolution of `recv` — Ok(()), Lagged, or Closed — means "shut
            // down now": break to the shared teardown path below.
            _ = shutdown.recv() => {
                drained = true;
                break;
            }
            // A publish failed (a consumer that stopped reading, or a writer
            // gone): tear the connection down via the shared teardown path instead of
            // leaving the client silently stalled.
            () = cancel.notified() => {
                tracing::warn!(%peer, "ws publish failed; tearing down");
                break;
            }
            msg = read.next() => match msg {
                Some(msg) => msg,
                None => break,
            },
        };
        let text = match msg {
            Ok(Message::Text(t)) => t.to_string(),
            Ok(Message::Close(_)) | Err(_) => break,
            Ok(Message::Ping(_) | Message::Pong(_) | Message::Binary(_) | Message::Frame(_)) => {
                continue;
            }
        };
        // `dispatch` also reports whether the frame was a `close-client`, so the
        // read loop need not re-parse it to compute `close_after`.
        let (reply, was_close_client, start_health) = dispatch(&session, &dm, &text).await;
        let close_after = was_close_client && reply.ok;
        if let Ok(line) = serde_json::to_string(&reply) {
            // Enqueue the reply, but stay responsive to teardown while doing so.
            // A stalled consumer can fill the shared outbound channel; a bare
            // `tx.send(line).await` would then park here — deaf to both the
            // pump's failure `cancel` and the daemon `shutdown` — until TCP
            // eventually errors. Racing the send against those signals preserves
            // the prompt-teardown guarantee for a client that keeps sending
            // control frames while never draining its reads.
            tokio::select! {
                res = tx.send(line) => {
                    if res.is_err() {
                        break;
                    }
                }
                _ = shutdown.recv() => {
                    drained = true;
                    break;
                }
                () = cancel.notified() => {
                    tracing::warn!(%peer, "ws publish failed while sending reply; tearing down");
                    break;
                }
            }
        }
        // Once the `watch-health` ack is enqueued, start the periodic HealthView
        // push for this connection (aborted on teardown).
        if start_health && reply.ok {
            health_pushers.push(spawn_health_push(
                tx.clone(),
                dm.clone(),
                stamp.clone(),
                diag_interval,
            ));
        }
        if close_after {
            closed_by_client = true;
            break;
        }
    }

    // Teardown (shared by every exit: client Close/EOF/error, close-client, and
    // daemon shutdown): close the session (emits terminal `session_closing` on
    // the stream), let the pump drain under a bound, then drop the writer so
    // `run_writer` emits the clean WS Close frame once the channel empties.
    // Abort health-push tasks first: each holds a `tx` clone, so this lets the
    // writer channel close once the pump and control loop release theirs.
    for task in &health_pushers {
        task.abort();
    }
    let _ = session.close().await;
    sessions.closed(session_id);
    if tokio::time::timeout(Duration::from_secs(2), pump)
        .await
        .is_err()
    {
        tracing::warn!(%peer, "ws pump did not drain in time");
    }
    // Dropping `tx` lets `run_writer` finish once the channel empties.
    drop(tx);
    let _ = tokio::time::timeout(Duration::from_secs(2), writer).await;
    tracing::info!(%peer, closed_by_client, drained, "ws client disconnected");
}

/// Perform the tungstenite server handshake, rejecting the upgrade with 401 if a
/// configured bearer token is missing or wrong, and with 400 if the client does
/// not offer the [`WS_SUBPROTOCOL`] wire-version token — a peer built against a
/// different event-frame version must fail here, before any frame whose fields
/// it would misinterpret crosses the socket.
// The `ErrorResponse` (an `http::Response`) is the callback's imposed return
// type from `accept_hdr_async`; its size is not ours to shrink.
#[allow(clippy::result_large_err)]
async fn accept_with_auth(
    tcp: TcpStream,
    auth_token: Option<Arc<Secret>>,
) -> Result<WebSocketStream<TcpStream>, tokio_tungstenite::tungstenite::Error> {
    tokio_tungstenite::accept_hdr_async(tcp, move |req: &HsRequest, mut resp: HsResponse| {
        if let Some(expected) = auth_token.as_ref() {
            // RFC 7235 auth schemes are case-insensitive, so match "Bearer"
            // ignoring case; the token value itself is compared exactly.
            let presented = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.split_once(' '))
                .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("Bearer"))
                .map(|(_, token)| token);
            if !authorized(presented, expected) {
                let mut err = ErrorResponse::new(Some("missing or invalid bearer token".into()));
                *err.status_mut() = tokio_tungstenite::tungstenite::http::StatusCode::UNAUTHORIZED;
                return Err(err);
            }
        }
        // `Sec-WebSocket-Protocol` is a comma-separated offer list that RFC
        // 7230 also allows split across repeated header lines, so scan every
        // field instance (`get_all`), not just the first. Require our
        // wire-version token among the offers and echo it (RFC 6455 §4.2.2 —
        // the chosen subprotocol must appear in the response). Checked after
        // auth so an unauthenticated peer learns nothing beyond 401.
        let offered = req
            .headers()
            .get_all("sec-websocket-protocol")
            .iter()
            .filter_map(|v| v.to_str().ok())
            .any(|v| v.split(',').any(|p| p.trim() == WS_SUBPROTOCOL));
        if !offered {
            let mut err = ErrorResponse::new(Some(format!(
                "unsupported event-frame wire version: this server speaks \
                 subprotocol {WS_SUBPROTOCOL}"
            )));
            *err.status_mut() = tokio_tungstenite::tungstenite::http::StatusCode::BAD_REQUEST;
            return Err(err);
        }
        resp.headers_mut().insert(
            "sec-websocket-protocol",
            WS_SUBPROTOCOL
                .parse()
                .expect("static token is a valid header value"),
        );
        Ok(resp)
    })
    .await
}

/// Whether the bearer token `presented` at the handshake is the `expected`
/// one, compared as a [`Secret`]. A missing or mis-scheme header refuses at
/// once.
fn authorized(presented: Option<&str>, expected: &Secret) -> bool {
    presented.is_some_and(|token| Secret::new(token.to_owned()) == *expected)
}

/// The `bad_request` answer to a frame that did not parse, under the frame's
/// own `id` when it has one and 0 otherwise.
fn invalid_frame_reply(line: &str, error: &serde_json::Error) -> WsReply {
    #[derive(serde::Deserialize)]
    struct FrameId {
        id: u64,
    }
    let id = serde_json::from_str::<FrameId>(line).map_or(0, |frame| frame.id);
    WsReply::refused(
        id,
        refusal(Code::BadRequest, format!("invalid request: {error}")),
    )
}

/// Parse one control frame, or the `bad_request` answer to it. A frame
/// carrying a key its request does not declare is refused.
fn parse_frame(line: &str) -> Result<WsRequest, Box<WsReply>> {
    let req = serde_json::from_str::<WsRequest>(line)
        .map_err(|e| Box::new(invalid_frame_reply(line, &e)))?;
    // A spec-bearing frame's spec refuses every leftover key while decoding.
    if matches!(
        req,
        WsRequest::Subscribe { .. } | WsRequest::Unsubscribe { .. }
    ) {
        return Ok(req);
    }
    crate::server::reject_keys_not_round_tripped(line, &req).map_err(|detail| {
        Box::new(WsReply::refused(
            req.id(),
            refusal(Code::BadRequest, detail),
        ))
    })?;
    Ok(req)
}

/// Dispatch one parsed control frame against the connection's session. Returns
/// the reply plus whether the frame was a `close-client` (so the caller need not
/// re-parse the line to decide on a graceful close).
async fn dispatch(session: &ClientSession, dm: &Datamancer, line: &str) -> (WsReply, bool, bool) {
    let req = match parse_frame(line) {
        Ok(req) => req,
        Err(reply) => return (*reply, false, false),
    };
    let id = req.id();
    let is_close_client = matches!(req, WsRequest::CloseClient { .. });
    let is_watch_health = matches!(req, WsRequest::WatchHealth { .. });
    let reply = match req {
        WsRequest::Subscribe { spec, .. } => {
            match session
                .subscribe(
                    spec.instrument,
                    spec.kind,
                    spec.scope,
                    crate::config::persistence_options(spec.persistence),
                )
                .await
            {
                Ok(subscribed) => WsReply::from_subscribed(id, subscribed),
                Err(e) => ws_subscribe_refused(id, &e),
            }
        }
        WsRequest::Unsubscribe { spec, .. } => {
            match session.unsubscribe(spec.instrument, spec.kind).await {
                Ok(()) => WsReply::ok(id),
                Err(e) => WsReply::refused(id, unsubscribe_refusal(&e)),
            }
        }
        WsRequest::Snapshot { .. } => match dm.snapshot().await {
            Ok(snapshot) => WsReply::snapshot(id, snapshot),
            Err(e) => ws_reply_from_library_error(id, &e),
        },
        // Both are a bare ack; their effects are driven by the `is_close_client`
        // / `is_watch_health` flags in `handle_connection` (close the connection
        // / start the health push).
        WsRequest::CloseClient { .. } | WsRequest::WatchHealth { .. } => WsReply::ok(id),
        WsRequest::Instruments { provider, .. } => {
            match dm.instrument_catalog(provider.as_ref()).await {
                Ok(catalog) => WsReply::instruments(id, catalog),
                Err(e) => ws_reply_from_library_error(id, &e),
            }
        }
        WsRequest::Capabilities { instruments, .. } => {
            match dm.instrument_capabilities(&instruments).await {
                Ok(entries) => WsReply::capabilities(id, entries),
                Err(e) => ws_reply_from_library_error(id, &e),
            }
        }
    };
    (reply, is_close_client, is_watch_health)
}

/// Pump the client's multiplexed stream into the WS sink, in arrival order,
/// publishing a refused event again after a wait that starts at
/// [`REPUBLISH_FIRST_WAIT`] and doubles up to [`REPUBLISH_MAX_WAIT`]. Stops
/// when the stream ends or a publish fails. On a failure (a consumer that
/// stopped reading among them) it signals `cancel` so the read loop runs the
/// shared teardown path (lossy-on-overrun by disconnection, never silent
/// drop).
fn spawn_pump<S>(
    mut stream: S,
    sink: Arc<dyn EventSink>,
    cancel: Arc<tokio::sync::Notify>,
) -> tokio::task::JoinHandle<()>
where
    S: futures::Stream<Item = datamancer::MarketEvent> + Send + Unpin + 'static,
{
    tokio::spawn(async move {
        'events: while let Some(mut ev) = stream.next().await {
            let mut wait = REPUBLISH_FIRST_WAIT;
            loop {
                match sink.publish(ev).await {
                    PublishOutcome::Delivered => break,
                    PublishOutcome::Rejected(refused) => ev = refused,
                    PublishOutcome::Failed { cause, .. } => {
                        tracing::warn!(%cause, "ws sink failed; stopping pump");
                        cancel.notify_one();
                        break 'events;
                    }
                }
                tokio::time::sleep(wait).await;
                wait = (wait * 2).min(REPUBLISH_MAX_WAIT);
            }
        }
        let _ = sink.flush().await;
    })
}

/// Spawn a task that pushes the stamped `HealthView` onto this connection's
/// writer channel on the daemon's diagnostics cadence, until the connection is
/// torn down (the caller aborts it). Health is a periodic snapshot: `try_send`
/// drops a stale push on a full channel and never applies backpressure to the
/// writer.
fn spawn_health_push(
    tx: mpsc::Sender<String>,
    dm: Datamancer,
    stamp: crate::server::Stamp,
    diag_interval: Duration,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(diag_interval);
        loop {
            ticker.tick().await;
            let view = crate::server::stamped_health_view(&dm.snapshot_live(), &stamp);
            let Ok(line) = serde_json::to_string(&WsHealthPush { view }) else {
                continue;
            };
            // Ok and Full both fall through (drop-on-full); only a closed channel
            // (the connection is gone) ends the loop.
            if let Err(mpsc::error::TrySendError::Closed(_)) = tx.try_send(line) {
                break;
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::{Code, WsReply, WsRequest, authorized, invalid_frame_reply, parse_frame};
    use async_trait::async_trait;
    use datamancer::traits::{EventSink, PublishOutcome};
    use datamancer::{Instrument, MarketEvent, ProviderId};
    use datamancer_core::{Price, Quantity, Seq, Timestamp, Trade};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    /// Refuses the first publish and takes every later one.
    #[derive(Default)]
    struct RefusesOnce {
        publishes: AtomicUsize,
    }

    #[async_trait]
    impl EventSink for RefusesOnce {
        async fn publish(&self, ev: MarketEvent) -> PublishOutcome {
            if self.publishes.fetch_add(1, Ordering::SeqCst) == 0 {
                PublishOutcome::Rejected(ev)
            } else {
                PublishOutcome::Delivered
            }
        }

        async fn flush(&self) -> datamancer::Result<()> {
            Ok(())
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_event_is_published_again() {
        let trade = MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("alpaca"), "BTC/USD"),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(2),
            seq: Seq(1),
            price: Price(42),
            size: Quantity::from_raw(7),
        });
        let sink = Arc::new(RefusesOnce::default());
        let cancel = Arc::new(tokio::sync::Notify::new());
        super::spawn_pump(
            futures::stream::iter([trade]),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            Arc::clone(&cancel),
        )
        .await
        .expect("pump");
        assert_eq!(sink.publishes.load(Ordering::SeqCst), 2);
        assert!(
            tokio::time::timeout(Duration::ZERO, cancel.notified())
                .await
                .is_err(),
            "a refusal must not tear the connection down"
        );
    }

    fn reply_to(line: &str) -> WsReply {
        let error = serde_json::from_str::<WsRequest>(line).expect_err("must not parse");
        invalid_frame_reply(line, &error)
    }

    const SUBSCRIBE: &str =
        r#""op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"trade""#;

    #[test]
    fn a_disagreeing_scope_pair_is_answered_bad_request_under_its_own_id() {
        for (fields, message) in [
            (
                r#""scope":"live_backfill""#,
                "scope live_backfill requires backfill_from",
            ),
            (
                r#""scope":"live","backfill_from":7"#,
                "backfill_from requires scope live_backfill",
            ),
            (
                r#""scope":"live_backfill","backfill_from":7,"seed":false"#,
                "seed requires scope live",
            ),
        ] {
            let line = format!(r#"{{"id":7,{SUBSCRIBE},{fields}}}"#);
            let reply = reply_to(&line);
            assert_eq!(reply.id, 7);
            assert_eq!(reply.code, Some(Code::BadRequest));
            let detail = reply.message.expect("message");
            assert!(detail.contains(message), "{detail}");
        }
    }

    #[test]
    fn an_unknown_key_on_a_ws_subscribe_is_refused() {
        for (extra, ok) in [
            ("", true),
            (r#","seed":true"#, true),
            (r#","seed":false"#, true),
            (r#","backfill_from":null"#, true),
            (r#","sed":false"#, false),
        ] {
            let line = format!(r#"{{"id":7,{SUBSCRIBE}{extra}}}"#);
            match parse_frame(&line) {
                Ok(_) => assert!(ok, "{line} must be refused"),
                Err(reply) => {
                    assert!(!ok, "{line}: {reply:?}");
                    assert_eq!(reply.id, 7);
                    assert_eq!(reply.code, Some(Code::BadRequest));
                }
            }
        }
    }

    #[test]
    fn an_unknown_key_on_any_ws_request_is_refused() {
        let unsubscribe =
            r#""op":"unsubscribe","provider":"alpaca","symbol":"AAPL","kind":"trade""#;
        for (fields, ok) in [
            (unsubscribe.to_string(), true),
            (format!(r#"{unsubscribe},"scope":"live_backfill""#), false),
            (format!(r#"{unsubscribe},"symbl2":"MSFT""#), false),
            (r#""op":"snapshot""#.to_string(), true),
            (r#""op":"snapshot","verbose":true"#.to_string(), false),
            (r#""op":"instruments""#.to_string(), true),
            (
                r#""op":"instruments","provider":"alpaca""#.to_string(),
                true,
            ),
            (r#""op":"capabilities","instruments":[]"#.to_string(), true),
            (
                r#""op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL"}]"#
                    .to_string(),
                true,
            ),
            (
                r#""op":"capabilities","provider":"alpaca","instruments":[]"#.to_string(),
                false,
            ),
            (
                r#""op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL","kind":"trade"}]"#
                    .to_string(),
                false,
            ),
            (r#""op":"watch-health","every":5"#.to_string(), false),
        ] {
            let line = format!(r#"{{"id":7,{fields}}}"#);
            match parse_frame(&line) {
                Ok(_) => assert!(ok, "{line} must be refused"),
                Err(reply) => {
                    assert!(!ok, "{line}: {reply:?}");
                    assert_eq!(reply.id, 7);
                    assert_eq!(reply.code, Some(Code::BadRequest));
                }
            }
        }
    }

    /// A malformed symbol fails the frame's decode: the daemon answers
    /// `bad_request` under the frame's id and never asks a provider.
    #[test]
    fn a_capabilities_frame_with_a_malformed_symbol_is_answered_bad_request() {
        let line = r#"{"id":7,"op":"capabilities","instruments":[{"provider":"alpaca","symbol":" AAPL"}]}"#;
        let reply = parse_frame(line).expect_err("a malformed symbol must be refused");
        assert_eq!(reply.id, 7);
        assert_eq!(reply.code, Some(Code::BadRequest));
        assert!(
            reply
                .message
                .as_deref()
                .is_some_and(|m| m.contains("invalid symbol")),
            "{reply:?}"
        );
    }

    #[test]
    fn a_frame_with_no_readable_id_is_answered_under_id_zero() {
        assert_eq!(reply_to("not json").id, 0);
    }

    #[test]
    fn a_bearer_token_is_authorized_only_when_it_matches() {
        let expected = datamancer_provider::Secret::new("s3cr3t-token".to_owned());
        assert!(authorized(Some("s3cr3t-token"), &expected));
        // Differing content of equal length.
        assert!(!authorized(Some("s3cr3t-toke_"), &expected));
        // Differing lengths (prefix match either way) must not compare equal.
        assert!(!authorized(Some("s3cr3t"), &expected));
        assert!(!authorized(Some("s3cr3t-token-"), &expected));
        // A wrong token that shares no prefix, and none at all.
        assert!(!authorized(Some("battery-staple"), &expected));
        assert!(!authorized(None, &expected));
    }

    /// A client that offers only an older event-frame version, `v3`, is
    /// refused at the handshake with 400; one that offers this version is
    /// accepted, and the version is echoed.
    #[tokio::test]
    async fn the_v3_handshake_is_refused_and_this_versions_is_accepted() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

        for (offer, accepted) in [("datamancer.v3", false), (super::WS_SUBPROTOCOL, true)] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let addr = listener.local_addr().expect("addr");
            let server = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.expect("accept");
                super::accept_with_auth(tcp, None).await.is_ok()
            });
            let mut request = format!("ws://{addr}/")
                .into_client_request()
                .expect("request");
            request
                .headers_mut()
                .insert("sec-websocket-protocol", offer.parse().expect("header"));
            match tokio_tungstenite::connect_async(request).await {
                Ok((_, response)) => {
                    assert!(accepted, "{offer} was accepted");
                    assert_eq!(
                        response
                            .headers()
                            .get("sec-websocket-protocol")
                            .and_then(|v| v.to_str().ok()),
                        Some(super::WS_SUBPROTOCOL)
                    );
                }
                Err(tokio_tungstenite::tungstenite::Error::Http(response)) => {
                    assert!(!accepted, "{offer} was refused");
                    assert_eq!(
                        response.status(),
                        tokio_tungstenite::tungstenite::http::StatusCode::BAD_REQUEST
                    );
                }
                Err(e) => panic!("{offer}: {e}"),
            }
            assert_eq!(server.await.expect("server"), accepted, "{offer}");
        }
    }
}
