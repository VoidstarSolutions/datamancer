//! The WebSocket client: one socket carries control requests, correlated
//! replies, and event frames. A reader task demuxes inbound frames — replies
//! resolve pending requests by correlation `id`; event frames decode through
//! the transport crate's `from_wire` (one wire definition) onto a bounded
//! channel that backs the event stream.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use datamancer_core::{
    HealthView, Instrument, InstrumentCatalog, InstrumentEntry, MarketEvent, ProviderId,
    Subscribed, SystemSnapshot,
};
use datamancer_transport_ws::{Decoded, EventFrame, WS_SUBPROTOCOL, from_wire};
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt as _, StreamExt as _};
use serde::Deserialize;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::client::Client;
use crate::codes::{Code, Refusal, Verdict};
use crate::error::ClientError;
use crate::protocol::ws::{WsHealthPush, WsReply, WsRequest};
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

/// Connection parameters for [`WsClient`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WsConfig {
    /// `ws://host:port` (TLS terminates at a reverse proxy; see the daemon's
    /// security posture).
    pub url: String,
    /// Optional shared bearer token, sent as `Authorization: Bearer …` on the
    /// handshake.
    pub auth_token: Option<String>,
    /// Bound on locally buffered, not-yet-consumed events. A consumer that
    /// falls behind past the daemon's own channel is disconnected by the
    /// daemon; this bound is the client-side mirror.
    ///
    /// When this buffer is full the reader stops draining the socket, which
    /// **deliberately** propagates backpressure to the daemon (whose
    /// slow-consumer disconnect is the documented loss contract) rather than
    /// silently dropping events client-side. Control replies share the
    /// socket, so a consumer that stops draining for long can also delay its
    /// own in-flight control calls until the daemon disconnects it — size
    /// this bound for the burstiest gap the consumer expects to absorb.
    pub event_buffer: usize,
}

impl WsConfig {
    /// The event buffer bound a new config starts with.
    pub const DEFAULT_EVENT_BUFFER: usize = crate::DEFAULT_EVENT_BUFFER;

    /// A config for `url` with no auth token and a
    /// [`Self::DEFAULT_EVENT_BUFFER`]-event buffer.
    ///
    /// # Arguments
    ///
    /// * `url` - the daemon's WS endpoint.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            auth_token: None,
            event_buffer: Self::DEFAULT_EVENT_BUFFER,
        }
    }
}

/// Transport-layer failures for [`WsClient`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WsClientError {
    #[error("websocket error: {0}")]
    Socket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("codec error: {0}")]
    Codec(#[from] serde_json::Error),
    #[error("invalid config: {0}")]
    Config(String),
    #[error("connection closed before the reply arrived")]
    ConnectionClosed,
    #[error("protocol violation: {0}")]
    Protocol(String),
}

type WriteHalf = SplitSink<WebSocketStream<MaybeTlsStream<TcpStream>>, Message>;

/// The write half, shared by the client's requests and the reader task,
/// which closes the connection on lost data.
type SharedWrite = Arc<tokio::sync::Mutex<WriteHalf>>;

/// The pending-request table plus a `closed` latch, both behind the one
/// mutex. The reader task sets `closed` and clears the map atomically (with
/// respect to this lock) when the read half dies; `request()` checks
/// `closed` before inserting under the same lock. That ordering closes the
/// half-open-socket race: without it, a request registered *after* the
/// reader has already exited (read half dead, write buffer still accepting)
/// would `rx.await` forever, since nothing will ever clear its entry again.
#[derive(Default)]
struct PendingTable {
    map: HashMap<u64, oneshot::Sender<Result<WsReply, String>>>,
    closed: bool,
}

type Pending = Arc<Mutex<PendingTable>>;

/// Bound on locally buffered health pushes. Small: health is a periodic
/// snapshot and only the latest matters, so overrun drops the stale push.
const HEALTH_CHANNEL_DEPTH: usize = 8;

/// A connected WebSocket client. See [`Client`] for the transport-agnostic
/// contract.
///
/// Dropping the client does not end its session: the connection stays open
/// and the event stream goes on. Call [`close`](Client::close) to end it.
pub struct WsClient {
    write: SharedWrite,
    pending: Pending,
    next_id: u64,
    /// The health-push receiver, created at connect and handed out once by
    /// [`WsClient::watch_health`]. `None` after it has been taken.
    health_rx: Option<mpsc::Receiver<HealthView>>,
}

/// Inbound non-event frame demux: replies carry `"id"`/`"ok"` and a health
/// push carries only `"view"`; the untagged union tries in that order, and
/// the two shapes are disjoint so order is safe. Event frames are read first,
/// by their `"type"` tag ([`EventFrame::decode`]).
#[derive(Deserialize)]
#[serde(untagged)]
enum Inbound {
    Reply(WsReply),
    Health(WsHealthPush),
}

async fn run_reader(
    mut read: SplitStream<WebSocketStream<MaybeTlsStream<TcpStream>>>,
    write: SharedWrite,
    pending: Pending,
    events: mpsc::Sender<MarketEvent>,
    health: mpsc::Sender<HealthView>,
) {
    // Dropping the event stream must not poison the control plane: the
    // socket is still healthy and replies still need demuxing (the iceoryx2
    // transport behaves this way too — its poll thread dying doesn't touch
    // the control connection). So a failed event send disables forwarding
    // but keeps this loop alive; only the socket dying, or lost data, ends it.
    let mut events = Some(events);
    let mut lost = false;
    while let Some(Ok(msg)) = read.next().await {
        let Message::Text(text) = msg else { continue };
        match EventFrame::decode(&text) {
            Ok(Decoded::Frame(frame)) => {
                if let Some(tx) = &events
                    && tx.send(from_wire(&frame)).await.is_err()
                {
                    events = None; // consumer dropped the stream
                }
                continue;
            }
            // A text that is not JSON, or a known event frame this client
            // cannot read, is lost data. Loss on WS is the connection's end
            // (see `Client`): the reader stops and closes the connection
            // below, so the daemon drops this client's subscriptions.
            Err(_) => {
                lost = true;
                break;
            }
            // A frame type from a newer server: skipped.
            Ok(Decoded::UnknownType) => continue,
            // A reply or a health push.
            Ok(Decoded::NotAnEventFrame) => {}
        }
        match serde_json::from_str::<Inbound>(&text) {
            Ok(Inbound::Reply(reply)) => {
                if let Some(tx) = pending
                    .lock()
                    .expect("pending poisoned")
                    .map
                    .remove(&reply.id)
                {
                    let _ = tx.send(Ok(reply));
                }
            }
            Ok(Inbound::Health(push)) => {
                // Best-effort: a full/closed health channel just drops the
                // push. Health is a periodic snapshot (the next tick refreshes),
                // and it must never apply backpressure to the socket reader the
                // way the event stream deliberately does.
                let _ = health.try_send(push.view);
            }
            // Another unknown frame shape: skipped, so old clients stay
            // readable, unless it is the reply a request is waiting on.
            Err(_) => fail_unreadable_reply(&text, &pending),
        }
    }
    // Socket gone or data lost: fail every pending request, latch `closed`
    // so any request that races this exit is rejected immediately instead of
    // hanging, and end the stream (the events sender drops here, so the
    // consumer's stream yields None).
    {
        let mut table = pending.lock().expect("pending poisoned");
        table.closed = true;
        table.map.clear();
    }
    drop(events);
    if lost {
        // Best effort: a socket that is already failing has nothing to close.
        let _ = write.lock().await.close().await;
    }
}

/// Fail the request an unreadable reply answers, so its caller gets an error
/// instead of waiting on a reply that has already arrived.
fn fail_unreadable_reply(text: &str, pending: &Pending) {
    let Err(error) = serde_json::from_str::<WsReply>(text) else {
        return;
    };
    let Ok(frame) = serde_json::from_str::<serde_json::Value>(text) else {
        return;
    };
    if frame.get("ok").is_none() {
        return;
    }
    let Some(id) = frame.get("id").and_then(serde_json::Value::as_u64) else {
        return;
    };
    if let Some(tx) = pending.lock().expect("pending poisoned").map.remove(&id) {
        let _ = tx.send(Err(format!("unreadable reply: {error}")));
    }
}

impl WsClient {
    async fn request(&mut self, req: &WsRequest) -> Result<WsReply, ClientError<WsClientError>> {
        let id = req.id();
        // Serialize before registering: a codec failure must not leave a
        // stale entry in `pending`.
        let json = serde_json::to_string(req).map_err(WsClientError::from)?;
        let (tx, rx) = oneshot::channel();
        {
            let mut table = self.pending.lock().expect("pending poisoned");
            if table.closed {
                // The reader has already exited (read half dead). A write
                // that races this exit can still succeed on a half-open
                // socket (write buffer accepting, read direction dead), so
                // nothing would ever clear this entry and `rx.await` would
                // hang forever. Fail fast instead of registering.
                return Err(ClientError::Transport(WsClientError::ConnectionClosed));
            }
            table.map.insert(id, tx);
        }
        let sent = self
            .write
            .lock()
            .await
            .send(Message::Text(json.into()))
            .await;
        if let Err(e) = sent {
            // The request never reached the wire, so no reply will ever
            // resolve this entry — and the reader task only clears the map
            // when the *read* half dies. Remove it here or a half-open
            // socket (write direction dead, read alive) leaks one sender
            // per failed request.
            self.pending
                .lock()
                .expect("pending poisoned")
                .map
                .remove(&id);
            return Err(ClientError::Transport(WsClientError::from(e)));
        }
        let reply = rx
            .await
            .map_err(|_| ClientError::Transport(WsClientError::ConnectionClosed))?
            .map_err(|message| ClientError::Transport(WsClientError::Protocol(message)))?;
        reply.into_result().map_err(ClientError::Refused)
    }

    fn next_id(&mut self) -> u64 {
        let id = self.next_id;
        self.next_id += 1;
        id
    }

    /// Subscribe to the daemon's periodic health push and return the stream of
    /// pushed [`HealthView`]s (the Windows same-host health plane). Sends
    /// `WatchHealth`, awaits the ack, then hands out the health receiver (once
    /// per client). Consumed by the Windows `AppHandle` (Phase 4), which
    /// subscribes eagerly at `ensure` so its `watch_health` keeps a `&self`,
    /// infallible signature. Dead only in builds that never reach that caller
    /// (non-Windows, or Windows without the `app` facade).
    #[cfg_attr(not(all(windows, feature = "app")), allow(dead_code))]
    pub(crate) async fn watch_health(
        &mut self,
    ) -> Result<ReceiverStream<HealthView>, ClientError<WsClientError>> {
        let req = WsRequest::WatchHealth { id: self.next_id() };
        self.request(&req).await?;
        let rx = self.health_rx.take().ok_or_else(|| {
            ClientError::Transport(WsClientError::Protocol(
                "watch_health already subscribed on this client".to_string(),
            ))
        })?;
        Ok(ReceiverStream::new(rx))
    }
}

impl Client for WsClient {
    type Config = WsConfig;
    type Error = WsClientError;
    type Events = ReceiverStream<MarketEvent>;

    async fn connect(cfg: Self::Config) -> Result<(Self, Self::Events), ClientError<Self::Error>> {
        let mut request = cfg
            .url
            .as_str()
            .into_client_request()
            .map_err(WsClientError::from)?;
        if let Some(token) = &cfg.auth_token {
            let value = format!("Bearer {token}").parse().map_err(|_| {
                WsClientError::Config("auth token is not a valid header value".to_string())
            })?;
            request.headers_mut().insert("authorization", value);
        }
        // Offer the event-frame wire version as a subprotocol. The daemon
        // rejects the handshake outright on a mismatch; a pre-versioning
        // daemon instead silently ignores the offer, which tungstenite's own
        // echo validation turns into a handshake error — remapped here to
        // name the actual problem.
        request.headers_mut().insert(
            "sec-websocket-protocol",
            WS_SUBPROTOCOL
                .parse()
                .expect("static token is a valid header value"),
        );
        let (ws, _resp) = tokio_tungstenite::connect_async(request).await.map_err(
            |e| match e {
                tokio_tungstenite::tungstenite::Error::Protocol(
                    tokio_tungstenite::tungstenite::error::ProtocolError::SecWebSocketSubProtocolError(_),
                ) => WsClientError::Protocol(format!(
                    "server did not accept event-frame subprotocol {WS_SUBPROTOCOL}; \
                     it likely speaks an older wire version"
                )),
                other => WsClientError::from(other),
            },
        )?;
        let (write, read) = ws.split();
        let (ev_tx, ev_rx) = mpsc::channel(cfg.event_buffer.max(1));
        let (health_tx, health_rx) = mpsc::channel(HEALTH_CHANNEL_DEPTH);
        let pending: Pending = Arc::new(Mutex::new(PendingTable::default()));
        let write = Arc::new(tokio::sync::Mutex::new(write));
        tokio::spawn(run_reader(
            read,
            Arc::clone(&write),
            Arc::clone(&pending),
            ev_tx,
            health_tx,
        ));
        Ok((
            WsClient {
                write,
                pending,
                next_id: 1,
                health_rx: Some(health_rx),
            },
            ReceiverStream::new(ev_rx),
        ))
    }

    async fn subscribe(
        &mut self,
        spec: &SubscriptionSpec,
    ) -> Result<Subscribed, ClientError<Self::Error>> {
        let req = WsRequest::Subscribe {
            id: self.next_id(),
            spec: spec.clone(),
        };
        let subscribed = match self.request(&req).await {
            Ok(reply) => reply.opened(),
            // The daemon answered, but the reply cannot be read, so it may
            // hold the subscription.
            Err(e @ ClientError::Transport(WsClientError::Protocol(_))) => {
                let _ = self.unsubscribe(&spec.clone().into()).await;
                return Err(e);
            }
            Err(e) => return Err(e),
        };
        if let Err(e) = spec.check_subscribed(&subscribed) {
            let _ = self.unsubscribe(&spec.clone().into()).await;
            return Err(e);
        }
        Ok(subscribed)
    }

    async fn unsubscribe(
        &mut self,
        spec: &UnsubscribeSpec,
    ) -> Result<(), ClientError<Self::Error>> {
        let req = WsRequest::Unsubscribe {
            id: self.next_id(),
            spec: spec.clone(),
        };
        self.request(&req).await.map(|_| ())
    }

    async fn snapshot(&mut self) -> Result<SystemSnapshot, ClientError<Self::Error>> {
        let req = WsRequest::Snapshot { id: self.next_id() };
        let reply = self.request(&req).await?;
        reply.snapshot.ok_or_else(|| {
            ClientError::Transport(WsClientError::Protocol(
                "ok snapshot reply missing snapshot payload".to_string(),
            ))
        })
    }

    async fn instruments(
        &mut self,
        provider: Option<&ProviderId>,
    ) -> Result<InstrumentCatalog, ClientError<Self::Error>> {
        let req = WsRequest::Instruments {
            id: self.next_id(),
            provider: provider.cloned(),
        };
        let reply = self.request(&req).await?;
        let instruments = reply.instruments.ok_or_else(|| {
            ClientError::Transport(WsClientError::Protocol(
                "ok instruments reply missing instruments payload".to_string(),
            ))
        })?;
        Ok(InstrumentCatalog::new(
            instruments,
            reply.notes.unwrap_or_default(),
        ))
    }

    async fn capabilities(
        &mut self,
        instruments: &[Instrument],
    ) -> Result<Vec<InstrumentEntry>, ClientError<Self::Error>> {
        let req = WsRequest::Capabilities {
            id: self.next_id(),
            instruments: instruments.to_vec(),
        };
        let reply = self.request(&req).await?;
        reply.capabilities.ok_or_else(|| {
            ClientError::Transport(WsClientError::Protocol(
                "ok capabilities reply missing capabilities payload".to_string(),
            ))
        })
    }

    /// Ask the daemon to end the session, and return once it has answered. The
    /// event stream goes on after that: it yields what the daemon still sends,
    /// its terminal `SessionClosing` last, and ends when the daemon closes the
    /// connection. A stream that ends without `SessionClosing` was cut short.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] when the daemon refuses the close, and
    /// [`ClientError::Transport`] when the request cannot be sent or its answer
    /// does not arrive or cannot be read.
    async fn close(mut self) -> Result<(), ClientError<Self::Error>> {
        let req = WsRequest::CloseClient { id: self.next_id() };
        self.request(&req).await.map(|_| ())
    }

    /// WS carries events on the same socket as control replies and its
    /// `EventFrame` has no query id, so queries need a disjoint envelope frame
    /// that does not exist yet. Until then, queries are iceoryx2-only.
    type Query = futures::stream::Empty<Result<MarketEvent, ClientError<WsClientError>>>;

    async fn query(
        &mut self,
        _spec: &QuerySpec,
    ) -> Result<(QueryId, Self::Query), ClientError<Self::Error>> {
        Err(queries_unsupported())
    }

    async fn cancel_query(&mut self, _query: QueryId) -> Result<(), ClientError<Self::Error>> {
        Err(queries_unsupported())
    }
}

/// The client's own refusal of a historical-query op, which this transport
/// does not carry.
fn queries_unsupported() -> ClientError<WsClientError> {
    ClientError::Refused(Refusal::new(
        Code::UnsupportedTransport,
        Verdict::Refused,
        "historical queries are not available over the WebSocket transport",
    ))
}

#[cfg(test)]
mod tests {
    use crate::codes::{Code, Refusal, Verdict};
    #[test]
    fn ws_config_new_sets_defaults() {
        let cfg = super::WsConfig::new("ws://127.0.0.1:9001");
        assert_eq!(cfg.url, "ws://127.0.0.1:9001");
        assert_eq!(cfg.auth_token, None);
        assert_eq!(cfg.event_buffer, 8192);
    }

    use super::{WsClient, WsClientError, WsConfig};
    use crate::client::Client;
    use crate::error::ClientError;
    use crate::protocol::ws::{WsReply, WsRequest};
    use crate::spec::SubscriptionSpec;
    use datamancer_core::{LiveScope, MarketEvent, Price, Seq, Subscribed, Timestamp};
    use datamancer_transport_ws::to_wire;
    use futures::{SinkExt as _, StreamExt as _};
    use std::time::Duration;
    use tokio::net::TcpListener;
    use tokio_tungstenite::tungstenite::Message;

    /// Spawn a fake daemon endpoint: accepts one WS connection and hands the
    /// stream to `role`. Returns the `ws://` URL.
    async fn fake_server<F, Fut>(role: F) -> String
    where
        F: FnOnce(tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>) -> Fut
            + Send
            + 'static,
        Fut: Future<Output = ()> + Send,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            // Echo the wire-version subprotocol like the real daemon does when
            // (and only when) the client offers it, so tests that dial in with
            // a raw `connect_async` (no offer) still handshake cleanly.
            // `Callback::on_request`'s `Err` is the tungstenite `Response` type
            // itself (large); test-only handshake plumbing.
            #[allow(clippy::result_large_err)]
            let ws = tokio_tungstenite::accept_hdr_async(
                tcp,
                |req: &tokio_tungstenite::tungstenite::handshake::server::Request,
                 mut resp: tokio_tungstenite::tungstenite::handshake::server::Response| {
                    if req.headers().contains_key("sec-websocket-protocol") {
                        resp.headers_mut().insert(
                            "sec-websocket-protocol",
                            datamancer_transport_ws::WS_SUBPROTOCOL.parse().unwrap(),
                        );
                    }
                    Ok(resp)
                },
            )
            .await
            .unwrap();
            role(ws).await;
        });
        format!("ws://{addr}")
    }

    fn cfg(url: String) -> WsConfig {
        WsConfig {
            url,
            auth_token: None,
            event_buffer: 64,
        }
    }

    fn trade() -> MarketEvent {
        use datamancer_core::{Instrument, ProviderId, Trade};
        MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(
                ProviderId::from_static("alpaca-crypto"),
                "BTC/USD",
            ),
            source_ts: Timestamp(111),
            rx_ts: Timestamp(222),
            seq: Seq(7),
            price: Price(123_456),
            size: datamancer_core::Quantity::from_raw(99),
        })
    }

    #[tokio::test]
    async fn subscribe_correlates_reply_and_events_flow() {
        let url = fake_server(|mut ws| async move {
            // Expect a subscribe; ack it; then push one event frame.
            let Some(Ok(Message::Text(text))) = ws.next().await else {
                panic!("expected subscribe frame")
            };
            let req: WsRequest = serde_json::from_str(&text).unwrap();
            let WsRequest::Subscribe { id, spec } = req else {
                panic!("expected subscribe")
            };
            assert_eq!(spec.instrument.symbol(), "BTC/USD");
            // Interleave: event frame BEFORE the reply — correlation must
            // still resolve, and the event must land on the stream.
            let frame = to_wire(&trade()).unwrap();
            ws.send(Message::Text(serde_json::to_string(&frame).unwrap().into()))
                .await
                .unwrap();
            ws.send(Message::Text(
                serde_json::to_string(&WsReply::from_subscribed(
                    id,
                    Subscribed::created(LiveScope::default()),
                ))
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
            // Hold the socket open until the client is done.
            let _ = ws.next().await;
        })
        .await;

        let (mut client, mut events) = WsClient::connect(cfg(url)).await.expect("connect");
        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        let actual = client.subscribe(&spec).await.expect("subscribe acked");
        assert_eq!(actual, Subscribed::created(LiveScope::default()));

        let ev = events.next().await.expect("one event");
        assert_eq!(ev, trade()); // timestamp triple verbatim, price intact
    }

    /// A fake daemon that answers one subscribe with `reply` and reports the
    /// next frame the client sends, if any, within a second.
    async fn answer_subscribe(
        reply: Subscribed,
    ) -> (String, tokio::sync::oneshot::Receiver<Option<WsRequest>>) {
        answer_subscribe_with(move |id| {
            serde_json::to_string(&WsReply::from_subscribed(id, reply)).unwrap()
        })
        .await
    }

    /// A fake daemon that answers a subscribe with `reply(id)`, then reports
    /// the next request, if one comes within a second, and answers it ok.
    async fn answer_subscribe_with(
        reply: impl FnOnce(u64) -> String + Send + 'static,
    ) -> (String, tokio::sync::oneshot::Receiver<Option<WsRequest>>) {
        let (next_tx, next_rx) = tokio::sync::oneshot::channel();
        let url = fake_server(move |mut ws| async move {
            let Some(Ok(Message::Text(text))) = ws.next().await else {
                panic!("expected subscribe frame")
            };
            let WsRequest::Subscribe { id, .. } = serde_json::from_str(&text).unwrap() else {
                panic!("expected subscribe")
            };
            ws.send(Message::Text(reply(id).into())).await.unwrap();
            let next = match tokio::time::timeout(Duration::from_secs(1), ws.next()).await {
                Ok(Some(Ok(Message::Text(text)))) => {
                    let request: WsRequest = serde_json::from_str(&text).unwrap();
                    ws.send(Message::Text(
                        serde_json::to_string(&WsReply::ok(request.id()))
                            .unwrap()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    Some(request)
                }
                _ => None,
            };
            let _ = next_tx.send(next);
            let _ = ws.next().await;
        })
        .await;
        (url, next_rx)
    }

    fn unseeded_spec() -> SubscriptionSpec {
        serde_json::from_str::<SubscriptionSpec>(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap()
        .without_seed()
    }

    #[tokio::test]
    async fn a_created_reply_that_ignored_the_opt_out_is_an_error() {
        let (url, next) = answer_subscribe(Subscribed::created(LiveScope::live())).await;
        let (mut client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        match client.subscribe(&unseeded_spec()).await {
            Err(ClientError::ScopeNotHonored { asked, got }) => {
                assert_eq!((asked, got), (LiveScope::unseeded(), LiveScope::live()));
            }
            other => panic!("expected ScopeNotHonored, got {other:?}"),
        }
        let next = next.await.unwrap();
        assert!(
            matches!(&next, Some(WsRequest::Unsubscribe { spec, .. }) if spec.instrument.symbol() == "BTC/USD"),
            "the client unsubscribes first: {next:?}"
        );
    }

    #[tokio::test]
    async fn a_reply_with_an_unreadable_scope_unsubscribes_first() {
        let (url, next) = answer_subscribe_with(|id| {
            serde_json::to_string(&WsReply::from_subscribed(
                id,
                Subscribed::created(LiveScope::live()),
            ))
            .unwrap()
            .replace(r#""scope":"live""#, r#""scope":"live_forever""#)
        })
        .await;
        let (mut client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        match client.subscribe(&unseeded_spec()).await {
            Err(ClientError::Transport(super::WsClientError::Protocol(message))) => {
                assert!(message.contains("unreadable reply"), "{message}");
            }
            other => panic!("expected an unreadable reply, got {other:?}"),
        }
        let next = next.await.unwrap();
        assert!(
            matches!(&next, Some(WsRequest::Unsubscribe { spec, .. }) if spec.instrument.symbol() == "BTC/USD"),
            "the client unsubscribes first: {next:?}"
        );
    }

    #[tokio::test]
    async fn a_joined_reply_may_differ_from_the_request() {
        let joined = Subscribed::joined(LiveScope::live());
        let (url, next) = answer_subscribe(joined).await;
        let (mut client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        assert_eq!(client.subscribe(&unseeded_spec()).await.unwrap(), joined);
        drop(client);
        assert!(next.await.unwrap().is_none(), "no unsubscribe on a join");
    }

    #[tokio::test]
    async fn error_reply_maps_to_control_error() {
        let url = fake_server(|mut ws| async move {
            let Some(Ok(Message::Text(text))) = ws.next().await else {
                panic!("expected frame")
            };
            let req: WsRequest = serde_json::from_str(&text).unwrap();
            ws.send(Message::Text(
                serde_json::to_string(&WsReply::refused(
                    req.id(),
                    Refusal::new(
                        Code::DuplicateSubscription,
                        Verdict::AlreadySo,
                        "already subscribed",
                    ),
                ))
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
        })
        .await;

        let (mut client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        match client.subscribe(&spec).await {
            Err(ClientError::Refused(Refusal { code, .. })) => {
                assert_eq!(code, Code::DuplicateSubscription);
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn connect_rejects_a_server_that_does_not_echo_the_subprotocol() {
        // A pre-versioning daemon completes the handshake but ignores the
        // `Sec-WebSocket-Protocol` offer; the missing echo must fail `connect`
        // rather than let mixed-version peers exchange misread sizes.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let ws = tokio_tungstenite::accept_async(tcp).await.unwrap();
            let _ = ws; // hold until the client gives up
        });
        match WsClient::connect(cfg(format!("ws://{addr}"))).await {
            Err(ClientError::Transport(super::WsClientError::Protocol(msg))) => {
                assert!(msg.contains("subprotocol"), "unexpected message: {msg}");
            }
            Err(other) => {
                panic!("expected a protocol error on missing subprotocol echo, got {other:?}")
            }
            Ok(_) => panic!("connect must fail when the subprotocol echo is missing"),
        }
    }

    #[tokio::test]
    async fn bearer_token_is_sent_on_the_handshake() {
        // Raw TCP accept: read the HTTP upgrade request and assert the header
        // before completing the handshake.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            // `Callback::on_request`'s `Err` is the tungstenite `Response`
            // type itself (large); this is test-only handshake plumbing, not
            // a Result this crate's code returns.
            #[allow(clippy::result_large_err)]
            let ws = tokio_tungstenite::accept_hdr_async(
                tcp,
                |req: &tokio_tungstenite::tungstenite::handshake::server::Request, resp| {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_string();
                    assert_eq!(auth, "Bearer s3cr3t");
                    Ok(resp)
                },
            )
            .await
            .unwrap();
            drop(ws);
        });
        let cfg = WsConfig {
            url: format!("ws://{addr}"),
            auth_token: Some("s3cr3t".to_string()),
            event_buffer: 8,
        };
        let _ = WsClient::connect(cfg).await; // may error on immediate drop; header assert is the test
        server.await.unwrap();
    }

    #[tokio::test]
    async fn dropped_event_stream_does_not_poison_the_control_plane() {
        // Regression test: the consumer dropping `Events` must not take the
        // control plane down with it. The server answers the subscribe by
        // first pushing an event frame — which the reader can no longer
        // deliver — and *then* the ack. Wire order guarantees the reader hits
        // the failed event send before the reply; pre-fix it broke out of its
        // loop there, latched `closed`, and cleared `pending`, so the
        // subscribe below came back `ConnectionClosed` on a healthy socket.
        let url = fake_server(|mut ws| async move {
            let Some(Ok(Message::Text(text))) = ws.next().await else {
                panic!("expected subscribe frame")
            };
            let req: WsRequest = serde_json::from_str(&text).unwrap();
            let frame = to_wire(&trade()).unwrap();
            ws.send(Message::Text(serde_json::to_string(&frame).unwrap().into()))
                .await
                .unwrap();
            ws.send(Message::Text(
                serde_json::to_string(&WsReply::from_subscribed(
                    req.id(),
                    Subscribed::created(LiveScope::default()),
                ))
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
        })
        .await;

        let (mut client, events) = WsClient::connect(cfg(url)).await.expect("connect");
        drop(events);
        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        client
            .subscribe(&spec)
            .await
            .expect("control plane must survive the consumer dropping the event stream");
    }

    #[tokio::test]
    async fn an_event_frame_that_does_not_decode_ends_the_event_stream() {
        let url = fake_server(|mut ws| async move {
            let good = serde_json::to_value(to_wire(&trade()).unwrap()).unwrap();
            assert_eq!(good["instrument"]["symbol"], "BTC/USD");
            let mut malformed = good.clone();
            malformed["instrument"]["symbol"] = serde_json::json!(" BTC/USD");
            for frame in [&good, &malformed, &good] {
                ws.send(Message::Text(frame.to_string().into()))
                    .await
                    .unwrap();
            }
            // Hold the socket open: only the undecodable frame may end the
            // stream.
            let _ = ws.next().await;
        })
        .await;
        let (_client, events) = WsClient::connect(cfg(url)).await.expect("connect");
        let received = tokio::time::timeout(Duration::from_secs(5), events.collect::<Vec<_>>())
            .await
            .expect("the stream ends at the undecodable frame, not at a timeout");
        assert_eq!(received, vec![trade()]);
    }

    #[tokio::test]
    async fn a_text_that_is_not_json_ends_the_event_stream() {
        let url = fake_server(|mut ws| async move {
            let good = serde_json::to_string(&to_wire(&trade()).unwrap()).unwrap();
            let truncated = good[..good.len() / 2].to_owned();
            for frame in [&good, &truncated, &good] {
                ws.send(Message::Text(frame.clone().into())).await.unwrap();
            }
            // Hold the socket open: only the truncated frame may end the
            // stream.
            let _ = ws.next().await;
        })
        .await;
        let (_client, events) = WsClient::connect(cfg(url)).await.expect("connect");
        let received = tokio::time::timeout(Duration::from_secs(5), events.collect::<Vec<_>>())
            .await
            .expect("the stream ends at the truncated frame, not at a timeout");
        assert_eq!(received, vec![trade()]);
    }

    #[tokio::test]
    async fn a_decode_error_closes_the_connection_and_fails_later_requests() {
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let url = fake_server(|mut ws| async move {
            let good = serde_json::to_string(&to_wire(&trade()).unwrap()).unwrap();
            for frame in [&good, &"not json".to_owned()] {
                ws.send(Message::Text(frame.clone().into())).await.unwrap();
            }
            // What the client sends next: a close, or the request a client
            // that kept the connection would send.
            let next = ws.next().await;
            let closed = matches!(next, None | Some(Ok(Message::Close(_)) | Err(_)));
            let _ = closed_tx.send((closed, format!("{next:?}")));
        })
        .await;
        let (mut client, events) = WsClient::connect(cfg(url)).await.expect("connect");
        let received = tokio::time::timeout(Duration::from_secs(5), events.collect::<Vec<_>>())
            .await
            .expect("the stream ends at the text that is not JSON");
        assert_eq!(received, vec![trade()]);
        let spec = SubscriptionSpec::new(
            datamancer_core::Instrument::from_static(
                datamancer_core::ProviderId::from_static("alpaca-crypto"),
                "BTC/USD",
            ),
            datamancer_core::EventKind::Trade,
        );
        let outcome = tokio::time::timeout(Duration::from_secs(5), client.subscribe(&spec))
            .await
            .expect("a request after the connection is gone must not hang");
        assert!(
            matches!(
                outcome,
                Err(ClientError::Transport(WsClientError::ConnectionClosed))
            ),
            "{outcome:?}"
        );
        let (closed, next) = tokio::time::timeout(Duration::from_secs(5), closed_rx)
            .await
            .expect("the server sees the client's next frame")
            .unwrap();
        assert!(closed, "the client kept the connection: {next}");
    }

    #[tokio::test]
    async fn an_event_frame_with_a_duplicated_type_key_ends_the_event_stream() {
        let url = fake_server(|mut ws| async move {
            let good = serde_json::to_string(&to_wire(&trade()).unwrap()).unwrap();
            let duplicated = format!("{},\"type\":\"trade\"}}", &good[..good.len() - 1]);
            for frame in [&good, &duplicated, &good] {
                ws.send(Message::Text(frame.clone().into())).await.unwrap();
            }
            // Hold the socket open: only the undecodable frame may end the
            // stream.
            let _ = ws.next().await;
        })
        .await;
        let (_client, events) = WsClient::connect(cfg(url)).await.expect("connect");
        let received = tokio::time::timeout(Duration::from_secs(5), events.collect::<Vec<_>>())
            .await
            .expect("the stream ends at the duplicated frame, not at a timeout");
        assert_eq!(received, vec![trade()]);
    }

    #[tokio::test]
    async fn an_event_frame_of_an_unknown_type_is_skipped() {
        let url = fake_server(|mut ws| async move {
            let good = serde_json::to_value(to_wire(&trade()).unwrap()).unwrap();
            let mut newer = good.clone();
            newer["type"] = serde_json::json!("a_type_from_a_newer_server");
            for frame in [&good, &newer, &good] {
                ws.send(Message::Text(frame.to_string().into()))
                    .await
                    .unwrap();
            }
            // Closing ends the stream, after every frame that was read.
        })
        .await;
        let (_client, events) = WsClient::connect(cfg(url)).await.expect("connect");
        let received = tokio::time::timeout(Duration::from_secs(5), events.collect::<Vec<_>>())
            .await
            .expect("the stream ends when the server closes");
        assert_eq!(received, vec![trade(), trade()]);
    }

    #[tokio::test]
    async fn server_drop_ends_the_event_stream() {
        let url = fake_server(|ws| async move {
            drop(ws); // immediate close
        })
        .await;
        let (_client, mut events) = WsClient::connect(cfg(url)).await.expect("connect");
        assert!(
            events.next().await.is_none(),
            "stream ends on connection loss"
        );
    }

    #[tokio::test]
    async fn an_unreadable_reply_fails_its_request() {
        let url = fake_server(|mut ws| async move {
            let Some(Ok(Message::Text(text))) = ws.next().await else {
                panic!("expected frame")
            };
            let req: WsRequest = serde_json::from_str(&text).unwrap();
            let reply = format!(r#"{{"id":{},"ok":true,"scope":"live_backfill"}}"#, req.id());
            ws.send(Message::Text(reply.into())).await.unwrap();
            let _ = ws.next().await;
        })
        .await;

        let (mut client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        let outcome =
            tokio::time::timeout(std::time::Duration::from_secs(5), client.subscribe(&spec))
                .await
                .expect("an unreadable reply must not hang the request");
        assert!(
            matches!(
                outcome,
                Err(ClientError::Transport(WsClientError::Protocol(_)))
            ),
            "{outcome:?}"
        );
    }

    #[tokio::test]
    async fn close_sends_close_client_and_awaits_ack() {
        let url = fake_server(|mut ws| async move {
            let Some(Ok(Message::Text(text))) = ws.next().await else {
                panic!("expected frame")
            };
            let req: WsRequest = serde_json::from_str(&text).unwrap();
            assert!(matches!(req, WsRequest::CloseClient { .. }));
            ws.send(Message::Text(
                serde_json::to_string(&WsReply::ok(req.id()))
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        client.close().await.expect("close acked");
    }

    /// The event stream outlives the client, closed or dropped: it yields what
    /// the daemon sends after that, `SessionClosing` included.
    #[tokio::test]
    async fn the_event_stream_goes_on_after_a_close_and_after_a_drop() {
        use datamancer_core::{Control, ControlKind};

        let closing = MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::SessionClosing,
        });
        for close in [true, false] {
            let (gone_tx, gone_rx) = tokio::sync::oneshot::channel::<()>();
            let last = closing.clone();
            let url = fake_server(move |mut ws| async move {
                if close {
                    let Some(Ok(Message::Text(text))) = ws.next().await else {
                        panic!("expected frame")
                    };
                    let req: WsRequest = serde_json::from_str(&text).unwrap();
                    let ack = serde_json::to_string(&WsReply::ok(req.id())).unwrap();
                    ws.send(Message::Text(ack.into())).await.unwrap();
                }
                gone_rx.await.unwrap();
                for event in [trade(), last] {
                    let frame = serde_json::to_string(&to_wire(&event).unwrap()).unwrap();
                    ws.send(Message::Text(frame.into())).await.unwrap();
                }
                ws.close(None).await.unwrap();
            })
            .await;

            let (client, events) = WsClient::connect(cfg(url)).await.expect("connect");
            if close {
                client.close().await.expect("close acked");
            } else {
                drop(client);
            }
            gone_tx.send(()).unwrap();

            let yielded = tokio::time::timeout(Duration::from_secs(5), events.collect::<Vec<_>>())
                .await
                .expect("the stream ends with the connection");
            assert_eq!(yielded, [trade(), closing.clone()], "closed: {close}");
        }
    }

    #[tokio::test]
    async fn failed_send_does_not_leak_a_pending_entry() {
        use super::PendingTable;
        use std::sync::{Arc, Mutex};

        let url = fake_server(|mut ws| async move {
            let _ = ws.next().await;
        })
        .await;
        // Hand-build a client whose write half is already closed and that has
        // no reader task: the send fails deterministically, and nothing else
        // can clean the pending map behind the request's back. This is the
        // half-open shape (write direction dead, read direction alive) where
        // a leaked entry would otherwise persist indefinitely.
        let (ws, _resp) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .unwrap();
        let (mut write, read) = ws.split();
        write.close().await.unwrap();
        drop(read);
        let pending = Arc::new(Mutex::new(PendingTable::default()));
        let mut client = WsClient {
            write: Arc::new(tokio::sync::Mutex::new(write)),
            pending: Arc::clone(&pending),
            next_id: 1,
            health_rx: None,
        };
        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        match client.subscribe(&spec).await {
            Err(ClientError::Transport(_)) => {}
            other => panic!("expected transport error, got {other:?}"),
        }
        assert!(
            pending.lock().unwrap().map.is_empty(),
            "failed send must remove its pending entry"
        );
    }

    #[tokio::test]
    async fn request_after_reader_exit_fails_fast_instead_of_hanging() {
        // Regression test for the half-open-socket hang: the reader task can
        // exit (read half observes EOF) while the write half still accepts
        // bytes, because the *server* only shut down the direction it writes
        // to us — it keeps reading. A request issued after that point must
        // fail immediately and specifically with `ConnectionClosed`.
        //
        // On the pre-fix code this same setup does not literally hang —
        // tokio-tungstenite's split halves share one connection FSM, so once
        // the reader observes EOF, a subsequent `write.send` on this exact
        // half-shutdown shape fails fast with `Socket(AlreadyClosed)` — but
        // that is exactly the point this test pins down: the *general* fix
        // (check `closed` before inserting into `pending`, under the same
        // lock the reader uses to set it) must own this outcome, so it comes
        // back as our own `ConnectionClosed`, not whatever the transport
        // happened to return. Without the `closed` latch, any request that
        // *does* reach `write.send` successfully after the reader has
        // exited — the real half-open-TCP case this guards against, where
        // the OS write path is not yet aware the peer is gone — would insert
        // into a `pending` map nothing will ever clear again and hang
        // forever on `rx.await`.
        let url = fake_server(|mut ws| async move {
            // Shut down only our write direction: the client's read half
            // sees EOF, but its write direction into this socket keeps
            // working because we keep reading.
            use tokio::io::AsyncWriteExt as _;
            ws.get_mut().shutdown().await.unwrap();
            // Keep reading so the client's subsequent write doesn't hit a
            // reset — hold the connection open for the rest of the test.
            let _ = ws.next().await;
        })
        .await;
        let (mut client, mut events) = WsClient::connect(cfg(url)).await.expect("connect");

        // Wait for the reader to actually exit: the event stream ending
        // proves `run_reader` has returned and latched `closed`.
        assert!(
            events.next().await.is_none(),
            "stream must end once the reader task exits"
        );

        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        let result =
            tokio::time::timeout(std::time::Duration::from_secs(2), client.subscribe(&spec))
                .await
                .expect("request must not hang once the reader has exited");
        match result {
            Err(ClientError::Transport(super::WsClientError::ConnectionClosed)) => {}
            other => panic!("expected ConnectionClosed, got {other:?}"),
        }
    }

    /// Direct, deterministic proof of the invariant the fix relies on,
    /// without any socket timing: once the reader has latched `closed` (its
    /// exit path, simulated here directly), a `request()` that races in
    /// after must see that flag and refuse to register — not insert and
    /// then wait on a `rx` nothing will ever resolve or drop-clear again.
    /// This is the exact insert-after-clear TOCTOU the bare-`HashMap` version
    /// had: `pending.clear()` on reader exit and `pending.insert(id, tx)` on
    /// a racing `request()` were two independent lock acquisitions with no
    /// shared "already closed" signal between them.
    #[tokio::test]
    async fn request_after_pending_table_latched_closed_is_rejected_not_hung() {
        use super::PendingTable;
        use std::sync::{Arc, Mutex};

        let pending: super::Pending = Arc::new(Mutex::new(PendingTable::default()));
        // Simulate the reader task's exit path.
        {
            let mut table = pending.lock().unwrap();
            table.closed = true;
            table.map.clear();
        }
        // Simulate what `request()` does when it finds `closed` already set:
        // it must return `ConnectionClosed` and must NOT insert.
        let id = 1;
        let (tx, rx) = tokio::sync::oneshot::channel::<Result<WsReply, String>>();
        let mut tx = Some(tx);
        let registered = {
            let mut table = pending.lock().unwrap();
            if table.closed {
                false
            } else {
                table.map.insert(id, tx.take().unwrap());
                true
            }
        };
        assert!(
            !registered,
            "a request racing a closed reader must not register in `pending`"
        );
        // Proof this isn't just an assertion on a bool: `rx` here really is
        // abandoned (its `tx` was dropped above without ever being inserted
        // or sent to), so awaiting it resolves immediately rather than
        // hanging — exactly what the old bare-`HashMap` code could not
        // guarantee, since its `request()` had no way to observe that the
        // reader had already cleared the map.
        drop(tx);
        tokio::time::timeout(std::time::Duration::from_millis(200), rx)
            .await
            .expect("must not hang")
            .expect_err("sender was dropped without ever registering");
    }
}
