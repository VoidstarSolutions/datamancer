//! One accepted WebSocket connection = one client. Mirrors the UDS-control +
//! iceoryx2-sink pairing in `server.rs`, but over a single socket: inbound
//! control frames drive this connection's `ClientSession`; its multiplexed
//! `EventStream` is pumped to the socket via the crate's `WsDataSink` +
//! single-writer task. Replies and event frames funnel through the one writer.

use datamancer_provider::Secret;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use datamancer::traits::{EventSink, SinkFailure};
use datamancer::transport_ws::{
    WIRE_VERSION_REFUSAL, WS_SUBPROTOCOL, WriterEnd, WsDataSink, run_writer,
};
use datamancer::{ClientSession, Datamancer};
use futures::{FutureExt as _, StreamExt as _};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as HsRequest, Response as HsResponse,
};
use tokio_tungstenite::tungstenite::http::HeaderValue;

use crate::control::{Code, refusal, unsubscribe_refusal};
use crate::server::{Held, publish_held};
use crate::ws::protocol::{ws_reply_from_library_error, ws_subscribe_refused};
use crate::ws::{WsHealthPush, WsReply, WsRequest};

/// How long a peer has to complete the WS handshake.
const HANDSHAKE_LIMIT: Duration = Duration::from_secs(5);

/// How long [`finish`] waits on a closed connection's pump or writer before
/// noting, at `debug`, that it is still running.
const DRAIN_NOTICE: Duration = Duration::from_secs(2);

/// Accept the WS handshake (enforcing the bearer token if configured), then run
/// the bridge until the socket closes or the client session ends. Returns only
/// once the connection's writer has ended, so whatever the caller holds for the
/// connection is held as long as its socket is.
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
    let Some(ws) = handshake(tcp, peer, auth_token, &mut shutdown).await else {
        return;
    };
    tracing::info!(%peer, "ws client connected");

    let (write, read) = ws.split();

    // Single writer: both event frames (via the sink) and control replies enqueue
    // strings on this channel; `run_writer` drains it to the socket.
    let (tx, rx) = mpsc::channel::<String>(channel_depth);
    let writer = Unjoined::new(peer, tokio::spawn(run_writer(rx, write)));
    serve(
        peer,
        read,
        Outbound { tx, writer },
        dm,
        stamp,
        diag_interval,
        shutdown,
        sessions,
    )
    .await;
}

/// A connection's way out: the sender of its writer's channel and the
/// writer draining it to the socket.
struct Outbound {
    tx: mpsc::Sender<String>,
    writer: Unjoined,
}

/// Run an accepted connection's client over `read` and `outbound` until the
/// socket closes, the client session ends or the writer gives up on the
/// peer. Returns only once the writer has ended.
// 8 params: the connection's two halves, the client's inputs and the two
// health-push inputs. Bundling them would add indirection without clarity.
#[allow(clippy::too_many_arguments)]
async fn serve<R>(
    peer: SocketAddr,
    mut read: R,
    outbound: Outbound,
    dm: Datamancer,
    stamp: crate::server::Stamp,
    diag_interval: Duration,
    mut shutdown: tokio::sync::broadcast::Receiver<()>,
    sessions: super::WsSessions,
) where
    R: futures::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    let Outbound { tx, writer } = outbound;
    // Open this connection's client and start pumping its stream into the sink.
    let session = dm.client_session();
    let stream = match session.take_events().await {
        Ok(stream) => stream,
        Err(e) => {
            // `id:0` is the out-of-band sentinel: this failure precedes any
            // client request, so there is no request id to echo. We skip
            // `session.close()` because the stream was never taken — there is no
            // pump/terminal frame to drain, and the session drops cleanly.
            tracing::warn!(%peer, error = %e, "take_events failed");
            let line =
                serde_json::to_string(&ws_reply_from_library_error(0, &e)).unwrap_or_default();
            end_unopened(tx, writer, line).await;
            return;
        }
    };
    let sink: Arc<dyn EventSink> = Arc::new(WsDataSink::new(tx.clone()));
    let session_id = session.id();
    sessions.opened(session_id);
    // Per-connection cancel: the pump signals this when a publish fails, so the
    // read loop breaks into the shared teardown path (tearing the socket down)
    // rather than leaving the connection silently stalled. `notify_one` stores a
    // permit, so a `notified()` that races after the signal still completes.
    let cancel = Arc::new(tokio::sync::Notify::new());
    let (closing, closed) = watch::channel(false);
    let pump = spawn_pump(peer, stream, sink, Arc::clone(&cancel), closed);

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
            // leaving the client silently stalled. The pump or the writer's
            // end tells the cause, once.
            () = cancel.notified() => {
                tracing::debug!(%peer, "ws publish failed; tearing down");
                break;
            }
            // The writer ended: nothing more can reach the peer, so free
            // the slot now rather than at the next frame. How it ended is
            // logged once the teardown joins it.
            () = tx.closed() => break,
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
            // pump's failure `cancel` and the daemon `shutdown` — until the
            // writer gives up on the peer. Racing the send against those signals preserves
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
                    tracing::debug!(%peer, "ws publish failed while sending reply; tearing down");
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
    // the stream), let the pump drain, then the writer, which emits the clean
    // WS Close frame once the channel empties.
    // Abort health-push tasks first: each holds a `tx` clone, so this lets the
    // writer channel close once the pump and control loop release theirs.
    for task in &health_pushers {
        task.abort();
    }
    closing.send_replace(true);
    let _ = session.close().await;
    sessions.closed(session_id);
    // Dropping `tx` lets `run_writer` finish once the channel empties.
    drop(tx);
    finish(pump, writer).await;
    tracing::info!(%peer, closed_by_client, drained, "ws client disconnected");
}

/// Wait for a closed connection's pump and writer to end, then log how the
/// writer ended, which is the connection's one warn for a peer that stopped
/// reading, however the connection ended. A peer still reading gets the tail
/// of its stream; one that stopped keeps the writer, and so the connection,
/// until its socket fails or [`run_writer`] gives up on it at its stall
/// limit. A pump or writer still running past [`DRAIN_NOTICE`] is noted at
/// `debug` only: what holds it up is told by the writer's end. If this wait
/// is dropped first (the listener's shutdown drain aborts a connection
/// still running at its bound), `writer`'s guard tells of the peer instead.
async fn finish(mut pump: JoinHandle<()>, writer: Unjoined) {
    let _ = join_noting(writer.peer, "pump", &mut pump).await;
    join_writer(writer).await;
}

/// A connection's writer, held from its spawn until its end is told.
/// Dropped before then (the connection's task aborted), it tells a finished
/// writer's end by [`log_writer_end`]; one still running it stops, warning
/// of the peer, since that writer's end will never be told.
struct Unjoined {
    peer: SocketAddr,
    writer: JoinHandle<WriterEnd>,
    /// [`join_writer`] has told the end, taking it from `writer`.
    told: bool,
}

impl Unjoined {
    fn new(peer: SocketAddr, writer: JoinHandle<WriterEnd>) -> Self {
        Self {
            peer,
            writer,
            told: false,
        }
    }
}

impl Drop for Unjoined {
    fn drop(&mut self) {
        if self.told {
            return;
        }
        if self.writer.is_finished() {
            // Unconstrained: an exhausted cooperative budget would report a
            // finished task as pending.
            if let Some(end) = tokio::task::unconstrained(&mut self.writer).now_or_never() {
                log_writer_end(self.peer, end);
            }
        } else {
            self.writer.abort();
            tracing::warn!(
                peer = %self.peer,
                "ws connection cut off with its writer still running: the peer did not \
                 take the tail of its stream"
            );
        }
    }
}

/// Wait for `writer` to end and log how it ended, once: by
/// [`log_writer_end`], or by [`Unjoined`]'s drop if this wait is dropped
/// first.
async fn join_writer(mut writer: Unjoined) {
    let end = join_noting(writer.peer, "writer", &mut writer.writer).await;
    log_writer_end(writer.peer, end);
    writer.told = true;
}

/// Wait for `task` to end, noting at `debug` once if it runs past
/// [`DRAIN_NOTICE`].
async fn join_noting<T>(
    peer: SocketAddr,
    name: &str,
    task: &mut JoinHandle<T>,
) -> Result<T, tokio::task::JoinError> {
    if let Ok(joined) = tokio::time::timeout(DRAIN_NOTICE, &mut *task).await {
        return joined;
    }
    tracing::debug!(%peer, "ws {name} still draining");
    task.await
}

/// Log, once, how a connection's writer ended, at the level that end
/// deserves: a stall is the peer's fault worth a warn, a failed socket is a
/// peer gone, a drain is the normal end.
fn log_writer_end(peer: SocketAddr, end: Result<WriterEnd, tokio::task::JoinError>) {
    match end {
        Ok(WriterEnd::Drained) => tracing::debug!(%peer, "ws writer drained"),
        Ok(WriterEnd::SendFailed) => tracing::info!(%peer, "ws send failed; writer ended"),
        Ok(WriterEnd::Stalled) => {
            tracing::warn!(%peer, "ws peer stopped reading; writer gave up at the stall limit");
        }
        Ok(end) => tracing::warn!(%peer, ?end, "ws writer ended"),
        Err(error) => tracing::warn!(%peer, %error, "ws writer did not finish"),
    }
}

/// End a connection whose client never opened: send `line`, close the
/// writer's channel, and return once the writer has ended, as
/// [`handle_connection`] promises.
async fn end_unopened(tx: mpsc::Sender<String>, writer: Unjoined, line: String) {
    let _ = tx.try_send(line);
    drop(tx);
    join_writer(writer).await;
}

/// [`accept_with_auth`] within [`HANDSHAKE_LIMIT`], given up at once on
/// `shutdown`. `None`, with the refusal or timeout logged, when there is no
/// connection to serve.
async fn handshake(
    tcp: TcpStream,
    peer: SocketAddr,
    auth_token: Option<Arc<Secret>>,
    shutdown: &mut tokio::sync::broadcast::Receiver<()>,
) -> Option<WebSocketStream<TcpStream>> {
    let accept = tokio::time::timeout(HANDSHAKE_LIMIT, accept_with_auth(tcp, auth_token));
    let accepted = tokio::select! {
        accepted = accept => accepted,
        _ = shutdown.recv() => return None,
    };
    match accepted {
        Ok(Ok(ws)) => Some(ws),
        Ok(Err(e)) => {
            tracing::warn!(%peer, error = %e, "ws handshake rejected");
            None
        }
        Err(_) => {
            tracing::warn!(%peer, "ws handshake timed out");
            None
        }
    }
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
        let spoken = HeaderValue::from_static(WS_SUBPROTOCOL);
        if !offered {
            let mut err = ErrorResponse::new(Some(format!(
                "{WIRE_VERSION_REFUSAL}: this server speaks subprotocol {WS_SUBPROTOCOL}"
            )));
            *err.status_mut() = tokio_tungstenite::tungstenite::http::StatusCode::BAD_REQUEST;
            err.headers_mut().insert("sec-websocket-protocol", spoken);
            return Err(err);
        }
        resp.headers_mut().insert("sec-websocket-protocol", spoken);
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
/// holding a refused event as [`publish_held`] does. Stops
/// when the stream ends or a publish fails. On a failure (a consumer that
/// stopped reading among them) it signals `cancel` so the read loop runs the
/// shared teardown path (lossy-on-overrun by disconnection, never silent
/// drop). The connection `closing` while an event is refused also ends it:
/// nobody is left to take the event.
///
/// A sink that failed because the writer ended or is ending ([`Closed`] or
/// [`Stalled`]) is logged at `debug`: the writer's end, which [`finish`]
/// logs with the peer, is that connection's one warn. Any other failure is
/// warned of here.
///
/// [`Closed`]: SinkFailure::Closed
/// [`Stalled`]: SinkFailure::Stalled
fn spawn_pump<S>(
    peer: SocketAddr,
    mut stream: S,
    sink: Arc<dyn EventSink>,
    cancel: Arc<tokio::sync::Notify>,
    mut closing: watch::Receiver<bool>,
) -> JoinHandle<()>
where
    S: futures::Stream<Item = datamancer::MarketEvent> + Send + Unpin + 'static,
{
    tokio::spawn(async move {
        while let Some(ev) = stream.next().await {
            match publish_held(sink.as_ref(), ev, &mut closing).await {
                Held::Delivered => {}
                Held::Closing => break,
                // The WS sink's channel has one reader, the writer: closed,
                // it has ended; stalled, it has waited on one send at least
                // as long, so its own stall limit ends it now.
                Held::Failed(cause @ (SinkFailure::Closed | SinkFailure::Stalled)) => {
                    tracing::debug!(%peer, %cause, "ws sink failed; stopping pump");
                    cancel.notify_one();
                    break;
                }
                Held::Failed(cause) => {
                    tracing::warn!(%peer, %cause, "ws sink failed; stopping pump");
                    cancel.notify_one();
                    break;
                }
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
    use super::{
        Code, WriterEnd, WsReply, WsRequest, authorized, invalid_frame_reply, parse_frame,
    };
    use async_trait::async_trait;
    use datamancer::traits::{EventSink, PublishOutcome, SinkFailure};
    use datamancer::{Instrument, MarketEvent, ProviderId};
    use datamancer_core::{Price, Quantity, Seq, Timestamp, Trade};
    use std::sync::Arc;
    use std::time::Duration;

    fn trade() -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("alpaca"), "BTC/USD"),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(2),
            seq: Seq(1),
            price: Price(42),
            size: Quantity::from_raw(7),
        })
    }

    /// Refuses its first `refusals` publishes and takes every later one,
    /// noting when each publish came.
    struct RefusesFirst {
        refusals: usize,
        at: std::sync::Mutex<Vec<tokio::time::Instant>>,
    }

    impl RefusesFirst {
        fn new(refusals: usize) -> Arc<Self> {
            Arc::new(Self {
                refusals,
                at: std::sync::Mutex::default(),
            })
        }
    }

    #[async_trait]
    impl EventSink for RefusesFirst {
        async fn publish(&self, ev: MarketEvent) -> PublishOutcome {
            let mut at = self.at.lock().expect("lock");
            at.push(tokio::time::Instant::now());
            if at.len() <= self.refusals {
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
    async fn a_pump_holding_a_refused_event_ends_when_the_connection_closes() {
        let cancel = Arc::new(tokio::sync::Notify::new());
        let (closing, closed) = tokio::sync::watch::channel(false);
        let pump = super::spawn_pump(
            "127.0.0.1:1".parse().expect("addr"),
            futures::stream::iter([trade()]),
            RefusesFirst::new(usize::MAX),
            cancel,
            closed,
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!pump.is_finished(), "gave up on an open connection");
        closing.send_replace(true);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(pump.is_finished(), "still publishing after the close");
    }

    /// Each way a writer ends is logged once, with the peer, at its level:
    /// a stall warns, a failed send informs, a drain is debug.
    #[test]
    fn each_writer_end_is_logged_once_with_its_peer() {
        let peer: std::net::SocketAddr = "192.0.2.7:4242".parse().expect("addr");
        for (end, level) in [
            (WriterEnd::Drained, "DEBUG"),
            (WriterEnd::SendFailed, "INFO"),
            (WriterEnd::Stalled, "WARN"),
        ] {
            let (buf, _guard) = capture_logs(tracing::Level::TRACE);
            super::log_writer_end(peer, Ok(end));
            let lines = buf.lines();
            assert_eq!(lines.len(), 1, "{end:?}: {lines:#?}");
            assert!(lines[0].contains(level), "{end:?}: {lines:#?}");
            assert!(lines[0].contains("192.0.2.7:4242"), "{end:?}: {lines:#?}");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn teardown_outlasts_its_bounds_until_the_writer_ends() {
        let peer = "127.0.0.1:1".parse().expect("addr");
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let writer = tokio::spawn(async move {
            let _ = released.await;
            WriterEnd::Drained
        });
        let writer = super::Unjoined::new(peer, writer);
        let teardown = tokio::spawn(super::finish(tokio::spawn(async {}), writer));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(!teardown.is_finished(), "gave up on a writer still running");
        release.send(()).expect("the writer is waiting");
        teardown.await.expect("teardown");
    }

    #[tokio::test(start_paused = true)]
    async fn teardown_outlasts_its_bounds_until_the_pump_ends() {
        let peer = "127.0.0.1:1".parse().expect("addr");
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let pump = tokio::spawn(async move {
            let _ = released.await;
        });
        let writer = super::Unjoined::new(peer, tokio::spawn(async { WriterEnd::Drained }));
        let teardown = tokio::spawn(super::finish(pump, writer));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(!teardown.is_finished(), "gave up on a pump still running");
        release.send(()).expect("the pump is waiting");
        teardown.await.expect("teardown");
    }

    #[tokio::test(start_paused = true)]
    async fn a_connection_whose_client_never_opened_ends_with_its_writer() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(1);
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let (report, reported) = tokio::sync::oneshot::channel::<Vec<String>>();
        let writer = tokio::spawn(async move {
            let _ = released.await;
            let mut written = Vec::new();
            while let Some(line) = rx.recv().await {
                written.push(line);
            }
            let _ = report.send(written);
            WriterEnd::Drained
        });
        let writer = super::Unjoined::new("127.0.0.1:1".parse().expect("addr"), writer);
        let ended = tokio::spawn(super::end_unopened(tx, writer, "refused".to_owned()));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(!ended.is_finished(), "ended before its writer");
        release.send(()).expect("the writer is waiting");
        tokio::time::timeout(Duration::from_secs(1), ended)
            .await
            .expect("the writer ends once the line is written")
            .expect("ended");
        assert_eq!(reported.await.expect("the writer reports"), ["refused"]);
    }

    /// A socket whose peer has stopped reading: it takes one frame and never
    /// gets it out.
    fn never_flushes()
    -> impl futures::Sink<tokio_tungstenite::tungstenite::Message, Error = std::io::Error> + Unpin
    {
        futures::sink::unfold((), |(), _: tokio_tungstenite::tungstenite::Message| {
            std::future::pending()
        })
    }

    /// A connection whose peer stopped reading with a frame still queued
    /// and whose peer sends nothing: the future serving it, not yet polled,
    /// and the sender that shuts it down.
    async fn stalled_conn() -> (
        impl std::future::Future<Output = ()>,
        tokio::sync::broadcast::Sender<()>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::channel::<String>(4);
        tx.send("stuck".to_owned())
            .await
            .expect("the channel is open");
        let writer = super::Unjoined::new(
            "127.0.0.1:1".parse().expect("addr"),
            tokio::spawn(datamancer::transport_ws::run_writer(rx, never_flushes())),
        );
        let (shutdown, signal) = tokio::sync::broadcast::channel(1);
        let (_, switch) = tokio::sync::watch::channel(crate::mode_file::SwitchState::Standalone(
            crate::mode_file::ModeState::Default,
        ));
        let conn = super::serve(
            "127.0.0.1:1".parse().expect("addr"),
            futures::stream::pending(),
            super::Outbound { tx, writer },
            datamancer::Datamancer::builder().build().expect("build"),
            crate::server::Stamp::new("file", switch),
            Duration::from_secs(1),
            signal,
            crate::ws::WsSessions::default(),
        );
        (conn, shutdown)
    }

    /// A connection whose peer stopped reading with a frame still queued,
    /// whose stream then goes quiet and whose peer sends nothing, ends when
    /// its writer gives up at the stall limit, freeing its slot.
    #[tokio::test(start_paused = true)]
    async fn a_quiet_connection_whose_writer_gave_up_ends_at_the_stall_limit() {
        let limit = datamancer::STALL_LIMIT;
        let (conn, _shutdown) = stalled_conn().await;
        let conn = tokio::spawn(conn);
        let just_under = limit
            .checked_sub(Duration::from_millis(1))
            .expect("the limit is over 1 ms");
        tokio::time::sleep(just_under).await;
        assert!(!conn.is_finished(), "ended before the stall limit");
        tokio::time::timeout(Duration::from_secs(1), conn)
            .await
            .expect("still open past the stall limit")
            .expect("the connection");
    }

    /// Adversarial: a writer that gave up on a stalled peer is the one end
    /// of the connection, and `log_writer_end` promises to tell it once. The
    /// pump, publishing the teardown's `SessionClosing` into the channel the
    /// writer already dropped, must not tell the same end a second time as a
    /// failed sink.
    #[tokio::test(start_paused = true)]
    async fn a_writer_stall_is_told_once() {
        let (buf, _guard) = capture_logs(tracing::Level::WARN);
        let (conn, _shutdown) = stalled_conn().await;
        tokio::time::timeout(datamancer::STALL_LIMIT + Duration::from_secs(5), conn)
            .await
            .expect("ends at the stall limit");
        let warns = buf.lines();
        assert_eq!(
            warns.len(),
            1,
            "the one stall told more than once: {warns:#?}"
        );
    }

    /// A stalled peer is warned of once even when the daemon shuts down (or
    /// the client closes) before the writer's stall limit: the teardown's
    /// wait on the writer adds no warn of its own.
    #[tokio::test(start_paused = true)]
    async fn a_writer_stall_cut_short_by_a_shutdown_is_told_once() {
        let (buf, _guard) = capture_logs(tracing::Level::WARN);
        let (conn, shutdown) = stalled_conn().await;
        let shut = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            let _ = shutdown.send(());
        };
        tokio::time::timeout(datamancer::STALL_LIMIT + Duration::from_secs(5), async {
            tokio::join!(conn, shut)
        })
        .await
        .expect("ends at the stall limit");
        let warns = buf.lines();
        assert_eq!(
            warns.len(),
            1,
            "the one stall told more than once: {warns:#?}"
        );
    }

    /// A peer still stalled when the listener's shutdown drain gives up on
    /// its connection is warned of once: the drain's abort must not leave
    /// the writer's end untold.
    #[tokio::test(start_paused = true)]
    async fn a_peer_still_stalled_when_the_listener_drain_ends_is_warned_of_once() {
        let (buf, _guard) = capture_logs(tracing::Level::WARN);
        let (conn, shutdown) = stalled_conn().await;
        let mut conns = tokio::task::JoinSet::new();
        conns.spawn(conn);
        tokio::time::sleep(Duration::from_secs(5)).await;
        super::super::listener::drain(&shutdown, conns).await;
        tokio::time::sleep(datamancer::STALL_LIMIT + Duration::from_secs(5)).await;
        let warns = buf.lines();
        assert_eq!(
            warns.len(),
            1,
            "a peer stalled at shutdown is warned of once: {warns:#?}"
        );
    }

    /// A connection aborted before its teardown reaches `finish` (by the
    /// listener's supervisor or its shutdown drain) still stops its writer
    /// and warns of the stalled peer, once.
    #[tokio::test(start_paused = true)]
    async fn a_peer_stalled_when_its_connection_is_aborted_before_teardown_is_warned_of() {
        let (buf, _guard) = capture_logs(tracing::Level::WARN);
        let (conn, _shutdown) = stalled_conn().await;
        let conn = tokio::spawn(conn);
        tokio::time::sleep(Duration::from_secs(5)).await;
        // As a JoinSet dropped by an aborted listener does.
        conn.abort();
        let _ = conn.await;
        // Past the writer's own stall limit: nothing tells it later either.
        tokio::time::sleep(datamancer::STALL_LIMIT + Duration::from_secs(5)).await;
        let warns = buf.lines();
        assert_eq!(
            warns.len(),
            1,
            "a peer stalled when its connection is cut off is warned of once: {warns:#?}"
        );
    }

    /// A writer that had already given up on its peer when its connection's
    /// task was aborted, so was never joined, is still warned of, once.
    #[tokio::test(start_paused = true)]
    async fn a_writer_that_stalled_before_an_abort_is_still_warned_of() {
        let (buf, _guard) = capture_logs(tracing::Level::WARN);
        let writer = tokio::spawn(async { WriterEnd::Stalled });
        while !writer.is_finished() {
            tokio::task::yield_now().await;
        }
        drop(super::Unjoined::new(
            "127.0.0.1:1".parse().expect("addr"),
            writer,
        ));
        let warns = buf.lines();
        assert_eq!(warns.len(), 1, "the stall is told once: {warns:#?}");
        assert!(warns[0].contains("stall limit"), "{warns:#?}");
    }

    /// Log lines written on this thread, from [`capture_logs`].
    #[derive(Clone, Default)]
    struct Buf(Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for Buf {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().expect("lock").extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl Buf {
        fn lines(&self) -> Vec<String> {
            let logged = String::from_utf8(self.0.lock().expect("lock").clone()).expect("utf8");
            logged.lines().map(str::to_owned).collect()
        }
    }

    /// Capture this thread's logs at `level` and above until the guard drops.
    fn capture_logs(level: tracing::Level) -> (Buf, tracing::subscriber::DefaultGuard) {
        let buf = Buf::default();
        let sink_buf = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || sink_buf.clone())
            .with_max_level(level)
            .with_ansi(false)
            .finish();
        (buf, datamancer::test_support::capture(subscriber))
    }

    /// Fails every publish with its cause.
    struct Fails(SinkFailure);

    #[async_trait]
    impl EventSink for Fails {
        async fn publish(&self, event: MarketEvent) -> PublishOutcome {
            PublishOutcome::Failed {
                event,
                cause: self.0.clone(),
            }
        }

        async fn flush(&self) -> datamancer::Result<()> {
            Ok(())
        }
    }

    /// A pump whose sink stalled or closed stops and tears the connection
    /// down without a warn: the writer, stalled on the same peer, ends at its
    /// own stall limit and tells it once. Any other failure the pump warns of.
    #[tokio::test]
    async fn a_pump_leaves_a_writer_end_to_the_writer_to_tell() {
        for (cause, told) in [
            (SinkFailure::Stalled, 0),
            (SinkFailure::Closed, 0),
            (
                SinkFailure::Unsupported {
                    detail: "new".to_owned(),
                },
                1,
            ),
        ] {
            let (buf, _guard) = capture_logs(tracing::Level::WARN);
            let cancel = Arc::new(tokio::sync::Notify::new());
            let (_closing, closed) = tokio::sync::watch::channel(false);
            super::spawn_pump(
                "127.0.0.1:1".parse().expect("addr"),
                futures::stream::iter([trade()]),
                Arc::new(Fails(cause.clone())),
                Arc::clone(&cancel),
                closed,
            )
            .await
            .expect("pump");
            assert!(
                tokio::time::timeout(Duration::ZERO, cancel.notified())
                    .await
                    .is_ok(),
                "{cause:?}: the connection was not torn down"
            );
            assert_eq!(buf.lines().len(), told, "{cause:?}: {:#?}", buf.lines());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_event_is_published_again() {
        let sink = RefusesFirst::new(1);
        let cancel = Arc::new(tokio::sync::Notify::new());
        let (_closing, closed) = tokio::sync::watch::channel(false);
        super::spawn_pump(
            "127.0.0.1:1".parse().expect("addr"),
            futures::stream::iter([trade()]),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            Arc::clone(&cancel),
            closed,
        )
        .await
        .expect("pump");
        assert_eq!(sink.at.lock().expect("lock").len(), 2);
        assert!(
            tokio::time::timeout(Duration::ZERO, cancel.notified())
                .await
                .is_err(),
            "a refusal must not tear the connection down"
        );
    }

    /// The wait between two publishes of a refused event doubles from the
    /// first wait and stops growing at the longest.
    #[tokio::test(start_paused = true)]
    async fn a_refused_event_is_published_again_after_doubling_waits_up_to_a_cap() {
        use crate::server::{REPUBLISH_FIRST_WAIT, REPUBLISH_MAX_WAIT};
        let mut expected = vec![REPUBLISH_FIRST_WAIT];
        while expected.len() < 3 || expected[expected.len() - 2] < REPUBLISH_MAX_WAIT {
            let next = (*expected.last().expect("one wait") * 2).min(REPUBLISH_MAX_WAIT);
            expected.push(next);
        }
        let sink = RefusesFirst::new(expected.len());
        let (_closing, closed) = tokio::sync::watch::channel(false);
        super::spawn_pump(
            "127.0.0.1:1".parse().expect("addr"),
            futures::stream::iter([trade()]),
            Arc::clone(&sink) as Arc<dyn EventSink>,
            Arc::new(tokio::sync::Notify::new()),
            closed,
        )
        .await
        .expect("pump");
        let at = sink.at.lock().expect("lock");
        let waits: Vec<Duration> = at.windows(2).map(|w| w[1] - w[0]).collect();
        assert_eq!(waits, expected);
    }

    /// A connection whose peer has connected and sent nothing, with the
    /// daemon's shutdown signal and the peer's end of the socket.
    async fn silent_connection() -> (
        tokio::task::JoinHandle<()>,
        tokio::sync::broadcast::Sender<()>,
        tokio::net::TcpStream,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let client = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let (tcp, peer) = listener.accept().await.expect("accept");
        let (shutdown, signal) = tokio::sync::broadcast::channel(1);
        let (_, switch) = tokio::sync::watch::channel(crate::mode_file::SwitchState::Standalone(
            crate::mode_file::ModeState::Default,
        ));
        let conn = tokio::spawn(super::handle_connection(
            tcp,
            peer,
            datamancer::Datamancer::builder().build().expect("build"),
            None,
            1,
            crate::server::Stamp::new("file", switch),
            Duration::from_secs(1),
            signal,
            crate::ws::WsSessions::default(),
        ));
        (conn, shutdown, client)
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_handshake_is_dropped_at_the_limit() {
        let (conn, _shutdown, _client) = silent_connection().await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(!conn.is_finished(), "dropped before the limit");
        tokio::time::sleep(Duration::from_millis(1001)).await;
        assert!(conn.is_finished(), "still waiting past the limit");
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_handshake_ends_at_shutdown() {
        let (conn, shutdown, _client) = silent_connection().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!conn.is_finished(), "ended before the shutdown");
        shutdown.send(()).expect("the connection listens");
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(conn.is_finished(), "still waiting after the shutdown");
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
                    let stated = response.headers().get("sec-websocket-protocol");
                    assert_eq!(
                        stated.and_then(|v| v.to_str().ok()),
                        Some(super::WS_SUBPROTOCOL)
                    );
                    let body = response.body().as_deref().unwrap_or_default();
                    assert!(body.starts_with(super::WIRE_VERSION_REFUSAL.as_bytes()));
                }
                Err(e) => panic!("{offer}: {e}"),
            }
            assert_eq!(server.await.expect("server"), accepted, "{offer}");
        }
    }
}
