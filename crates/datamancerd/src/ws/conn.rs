//! One accepted WebSocket connection: the handshake, and the two adapters that
//! let [`serve_connection`] serve the socket as it serves a control connection.
//! Each text frame a peer sends is one request line, and each line written to
//! it is one text frame. Its session's events go out as event frames through
//! the same single-writer task, by a [`WsDataSink`].

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use datamancer::STALL_LIMIT;
use datamancer::transport_ws::{
    MAX_LINE, Outbound, OutboundLines, PING_EVERY, WIRE_VERSION_REFUSAL, WS_SUBPROTOCOL, WriterEnd,
    WsDataSink, outbound, run_writer,
};
use datamancer_client::protocol::control::MAX_REQUEST_LINE;
use datamancer_provider::Secret;
use futures::{FutureExt as _, Sink, Stream, StreamExt as _};
use tokio::io::{AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _};
use tokio::net::TcpStream;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as HsRequest, Response as HsResponse,
};
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_util::io::{InspectReader, StreamReader};
use tokio_util::sync::{CancellationToken, PollSender};

use crate::control::{Code, refuse};
use crate::credentials::Peer;
use crate::server::{Backends, DataPlane, ServerCommand, recover_id, serve_connection};

/// How long a peer has to complete the WS handshake.
const HANDSHAKE_LIMIT: Duration = Duration::from_secs(5);

/// The longest message taken from a peer, in one frame or in pieces. A request
/// between [`MAX_REQUEST_LINE`] and this is refused under its id; a frame longer
/// than this ends the connection at its header, before it is buffered, and a
/// message in pieces at the piece that takes it past this.
const MAX_MESSAGE: usize = MAX_REQUEST_LINE + 64 * 1024;

/// How long a connection's input may go with not a byte come from the peer, not
/// even a pong's, before it ends: the peer is gone with nothing to tell of it, as
/// when its network drops. A peer may take [`STALL_LIMIT`] over one frame, and
/// the ping behind it is at most [`PING_EVERY`] later.
pub(crate) const SILENCE_LIMIT: Duration = STALL_LIMIT.saturating_add(PING_EVERY);

/// How long [`join_writer`] waits on a served connection's writer before
/// noting, at `debug`, that it is still running.
const DRAIN_NOTICE: Duration = Duration::from_secs(2);

/// When a byte last came from a connection's peer.
struct LastHeard(watch::Receiver<Instant>);

impl LastHeard {
    /// Wait until the peer has been silent for [`SILENCE_LIMIT`], counted from this
    /// call at the earliest: what came before it may be still unread.
    async fn silent(&self) {
        let asked = Instant::now();
        loop {
            let heard = *self.0.borrow();
            let due = heard.max(asked) + SILENCE_LIMIT;
            if due <= Instant::now() {
                return;
            }
            tokio::time::sleep_until(due).await;
        }
    }
}

/// `socket`, and when a byte was last read from it.
fn heard_on<S>(socket: S) -> (InspectReader<S, impl FnMut(&[u8]) + Send>, LastHeard)
where
    S: AsyncRead,
{
    let (last, heard) = watch::channel(Instant::now());
    let note = move |_: &[u8]| {
        last.send_replace(Instant::now());
    };
    (InspectReader::new(socket, note), LastHeard(heard))
}

/// A connection that has finished its handshake.
pub(super) struct Admitted<S> {
    ws: WebSocketStream<S>,
    heard: LastHeard,
    peer: SocketAddr,
    /// Its place of `max_connections`.
    place: OwnedSemaphorePermit,
}

/// Accept the WS handshake (enforcing the bearer token if configured), with one
/// of `places` for the connection. `None`, with the refusal or timeout logged,
/// when there is no connection to serve.
pub(super) async fn admit(
    tcp: TcpStream,
    peer: SocketAddr,
    auth_token: Option<Arc<Secret>>,
    places: Arc<Semaphore>,
    accepting: CancellationToken,
) -> Option<Admitted<impl AsyncRead + AsyncWrite + Send + Unpin + 'static>> {
    let (socket, heard) = heard_on(tcp);
    let (ws, place) = handshake(socket, peer, auth_token, places, &accepting).await?;
    Some(Admitted {
        ws,
        heard,
        peer,
        place,
    })
}

/// Serve an admitted connection as a remote peer's until it ends. Returns only
/// once the connection's writer has ended and its peer has closed or had its time
/// to, so it holds its place as long as its socket is.
pub(super) async fn serve_admitted<S>(
    Admitted {
        ws,
        heard,
        peer,
        place: _place,
    }: Admitted<S>,
    channel_depth: usize,
    serving: CancellationToken,
    cmd_tx: mpsc::Sender<ServerCommand>,
    backends: Backends,
) where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    tracing::info!(%peer, "ws client connected");
    let lines = outbound(channel_depth);
    serve_socket(ws, heard, peer, lines, serving, cmd_tx, backends).await;
    tracing::info!(%peer, "ws client disconnected");
}

/// Serve the connection on `ws`, whose last byte came when `heard` says, sending
/// it what is put in the channel `out`. A writer that sent its Close frame is
/// followed by a wait for the peer to close too: a socket dropped with the peer
/// still sending is reset, and the peer loses what it had yet to read. The wait
/// is over after [`SILENCE_LIMIT`].
async fn serve_socket<S>(
    ws: WebSocketStream<S>,
    heard: LastHeard,
    peer: SocketAddr,
    (out, lines): (Outbound, OutboundLines),
    serving: CancellationToken,
    cmd_tx: mpsc::Sender<ServerCommand>,
    backends: Backends,
) where
    S: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (write, read) = ws.split();
    let writer = Unjoined::spawn(peer, lines, write);
    let closed = AtomicBool::new(false);
    let mut frames = read.inspect(|frame| {
        if matches!(frame, Ok(Message::Close(_))) {
            closed.store(true, Ordering::Relaxed);
        }
    });
    let Some(write) = serve(&mut frames, heard, out, writer, serving, cmd_tx, backends).await
    else {
        return;
    };
    let answered = async {
        while let Some(Ok(_)) = frames.next().await {}
        // Frames that cannot be read end before the peer does, and so does the
        // peer's answer to the Close frame among them.
        if !closed.load(Ordering::Relaxed) {
            let mut ws = frames
                .into_inner()
                .reunite(write)
                .expect("halves of one socket");
            read_out(ws.get_mut()).await;
        }
    };
    let _ = tokio::time::timeout(SILENCE_LIMIT, answered).await;
}

/// Tell the peer that no more comes, then read and drop what it sends until it
/// closes the socket too.
async fn read_out(socket: &mut (impl AsyncRead + AsyncWrite + Unpin)) {
    let _ = socket.shutdown().await;
    let mut unread = [0; 4096];
    while let Ok(1..) = socket.read(&mut unread).await {}
}

/// Serve the connection whose peer's frames come on `frames`, the last byte of
/// them when `heard` says, and whose `writer` sends what is put in `out`, until
/// that writer ends: when the connection and its session have both let go of
/// `out`, or when it gives up on the peer. Returns what [`join_writer`] does.
async fn serve<F, W>(
    frames: F,
    heard: LastHeard,
    out: Outbound,
    writer: Unjoined<W>,
    serving: CancellationToken,
    cmd_tx: mpsc::Sender<ServerCommand>,
    backends: Backends,
) -> Option<W>
where
    F: Stream<Item = Result<Message, tungstenite::Error>> + Unpin,
{
    let lines = out.sender().clone();
    let events = DataPlane::Socket(Arc::new(WsDataSink::new(out)));
    serve_connection(
        request_lines(frames, heard, writer.peer, lines.clone(), serving),
        FrameLines::new(lines),
        Peer::remote(),
        cmd_tx,
        backends,
        events,
    )
    .await;
    join_writer(writer).await
}

/// The peer's text frames as request lines, each frame one line. A frame that
/// holds a newline is refused `bad_request` on `out`, and the input fails
/// there: one frame is one request.
///
/// The input ends at a Close frame, when the socket does, after
/// [`SILENCE_LIMIT`] with nothing from the peer, once `serving` is
/// cancelled, and once the writer of `out` has ended, since nothing more can
/// be answered then.
fn request_lines<F>(
    frames: F,
    heard: LastHeard,
    peer: SocketAddr,
    out: mpsc::Sender<String>,
    serving: CancellationToken,
) -> impl AsyncRead + Unpin
where
    F: Stream<Item = Result<Message, tungstenite::Error>> + Unpin,
{
    let unread = (frames, heard, out, serving);
    let lines = futures::stream::try_unfold(
        unread,
        move |(mut frames, heard, out, serving)| async move {
            let text = tokio::select! {
                text = next_text(&mut frames, &heard, peer) => text,
                () = serving.cancelled() => None,
                () = out.closed() => None,
            };
            let Some(text) = text else {
                return Ok(None);
            };
            if text.contains('\n') {
                refuse_frame(&text, &out).await;
                return Err(io::Error::from(io::ErrorKind::InvalidData));
            }
            let line = io::Cursor::new(format!("{text}\n"));
            Ok(Some((line, (frames, heard, out, serving))))
        },
    );
    StreamReader::new(Box::pin(lines))
}

/// The next text frame's text, or `None` once the peer sends no more. Frames of
/// other kinds are skipped. A message over [`MAX_MESSAGE`] ends them, and
/// is warned of; so does a peer silent for [`SILENCE_LIMIT`].
async fn next_text<F>(
    frames: &mut F,
    heard: &LastHeard,
    peer: SocketAddr,
) -> Option<tungstenite::Utf8Bytes>
where
    F: Stream<Item = Result<Message, tungstenite::Error>> + Unpin,
{
    loop {
        // What has come already is taken first, however late this looks for it.
        let frame = tokio::select! {
            biased;
            frame = frames.next() => frame,
            () = heard.silent() => {
                tracing::warn!(%peer, limit = ?SILENCE_LIMIT, "ws peer is silent; closing");
                return None;
            }
        };
        match frame? {
            Ok(Message::Text(text)) => return Some(text),
            Err(tungstenite::Error::Capacity(_)) => {
                tracing::warn!(%peer, limit = MAX_MESSAGE, "ws message over the size limit; closing");
                return None;
            }
            Ok(Message::Close(_)) | Err(_) => return None,
            Ok(Message::Ping(_) | Message::Pong(_) | Message::Binary(_) | Message::Frame(_)) => {}
        }
    }
}

/// Refuse a frame of more than one line, under the id of the request it starts
/// with if that can be read.
async fn refuse_frame(text: &str, out: &mpsc::Sender<String>) {
    let refusal = refuse(
        Code::BadRequest,
        "a text frame holds one request, with no newline in it",
    );
    if let Ok(line) = serde_json::to_string(&refusal.with_id(recover_id(text.as_bytes()))) {
        // The connection ends whether or not the peer takes this.
        let _ = out.send(line).await;
    }
}

/// Sends each line written to it as one text frame, without its newline, on a
/// connection's frame channel. The write that ends a line is taken once the
/// channel has room for the frame, and fails once its writer has ended.
struct FrameLines {
    out: PollSender<String>,
    /// The part of the next line written so far.
    line: Vec<u8>,
}

impl FrameLines {
    fn new(out: mpsc::Sender<String>) -> Self {
        Self {
            out: PollSender::new(out),
            line: Vec::new(),
        }
    }
}

impl AsyncWrite for FrameLines {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let Some(end) = bytes.iter().position(|byte| *byte == b'\n') else {
            self.line.extend_from_slice(bytes);
            return Poll::Ready(Ok(bytes.len()));
        };
        let writer_gone = |_| io::Error::from(io::ErrorKind::BrokenPipe);
        ready!(self.out.poll_reserve(cx)).map_err(writer_gone)?;
        let mut line = std::mem::take(&mut self.line);
        line.extend_from_slice(&bytes[..end]);
        let frame =
            String::from_utf8(line).map_err(|_| io::Error::from(io::ErrorKind::InvalidData))?;
        self.out.send_item(frame).map_err(writer_gone)?;
        Poll::Ready(Ok(end + 1))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.out.close();
        Poll::Ready(Ok(()))
    }
}

/// A connection's writer, held from its spawn until its end is told.
/// Dropped before then (the connection's task aborted), it tells a finished
/// writer's end by [`log_writer_end`]; one still running it stops, warning
/// of the peer, since that writer's end will never be told.
struct Unjoined<W> {
    peer: SocketAddr,
    /// Hands back, with its end, the half of the socket it wrote to.
    writer: JoinHandle<(WriterEnd, W)>,
    /// [`join_writer`] has told the end, taking it from `writer`.
    told: bool,
}

impl<W> Unjoined<W> {
    /// Start the writer that sends `lines` on `write`.
    fn spawn(peer: SocketAddr, lines: OutboundLines, mut write: W) -> Self
    where
        W: Sink<Message> + Send + Unpin + 'static,
    {
        let writer = async move { (run_writer(lines, &mut write).await, write) };
        Self::new(peer, tokio::spawn(writer))
    }

    fn new(peer: SocketAddr, writer: JoinHandle<(WriterEnd, W)>) -> Self {
        Self {
            peer,
            writer,
            told: false,
        }
    }
}

impl<W> Drop for Unjoined<W> {
    fn drop(&mut self) {
        if self.told {
            return;
        }
        if self.writer.is_finished() {
            // Unconstrained: an exhausted cooperative budget would report a
            // finished task as pending.
            if let Some(end) = tokio::task::unconstrained(&mut self.writer).now_or_never() {
                log_writer_end(self.peer, end.map(|(end, _)| end));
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

/// Wait for a served connection's `writer` to end, and take back what it wrote
/// to if it sent its Close frame. How it ended is logged once: by
/// [`log_writer_end`], or by [`Unjoined`]'s drop if this wait is dropped first.
/// Of a peer that stopped reading, the lines waiting for room and the silence
/// may be warned of too. A peer still reading gets the tail of its stream; one
/// that stopped keeps the writer, and so the connection, until its socket fails
/// or [`run_writer`] gives up on it at its stall limit.
async fn join_writer<W>(mut writer: Unjoined<W>) -> Option<W> {
    let soon = tokio::time::timeout(DRAIN_NOTICE, &mut writer.writer).await;
    let end = if let Ok(end) = soon {
        end
    } else {
        tracing::debug!(peer = %writer.peer, "ws writer still draining");
        (&mut writer.writer).await
    };
    let (end, write) = match end {
        Ok((end, write)) => (Ok(end), Some(write)),
        Err(error) => (Err(error), None),
    };
    let closed = matches!(end, Ok(WriterEnd::Drained | WriterEnd::LineTooLong { .. }));
    log_writer_end(writer.peer, end);
    writer.told = true;
    write.filter(|_| closed)
}

/// Log, once, how a connection's writer ended, at the level that end
/// deserves: a stall is the peer's fault worth a warn, a line too long is the
/// daemon's, a failed socket is a peer gone, a drain is the normal end.
fn log_writer_end(peer: SocketAddr, end: Result<WriterEnd, tokio::task::JoinError>) {
    match end {
        Ok(WriterEnd::Drained) => tracing::debug!(%peer, "ws writer drained"),
        Ok(WriterEnd::SendFailed) => tracing::info!(%peer, "ws send failed; writer ended"),
        Ok(WriterEnd::Stalled) => {
            tracing::warn!(%peer, "ws peer stopped reading; writer gave up at the stall limit");
        }
        Ok(WriterEnd::LineTooLong { length }) => tracing::warn!(
            %peer,
            length,
            limit = MAX_LINE,
            "a line for a ws peer is too long to send; its connection ends"
        ),
        Ok(end) => tracing::warn!(%peer, ?end, "ws writer ended"),
        Err(error) => tracing::warn!(%peer, %error, "ws writer did not finish"),
    }
}

/// [`accept_with_auth`] within [`HANDSHAKE_LIMIT`], given up once `accepting` is
/// cancelled. `None`, with the refusal or timeout logged, when there is no
/// connection to serve.
async fn handshake<S>(
    socket: S,
    peer: SocketAddr,
    auth_token: Option<Arc<Secret>>,
    places: Arc<Semaphore>,
    accepting: &CancellationToken,
) -> Option<(WebSocketStream<S>, OwnedSemaphorePermit)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let accept = accept_with_auth(socket, auth_token, places);
    let accept = tokio::time::timeout(HANDSHAKE_LIMIT, accept);
    let accepted = tokio::select! {
        accepted = accept => accepted,
        () = accepting.cancelled() => return None,
    };
    match accepted {
        Ok(Ok(accepted)) => Some(accepted),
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
/// configured bearer token is missing or wrong, with 403 if it sends an `Origin`
/// (every browser does, and lets a page of any site open a socket to this host),
/// and with 400 if the client does not offer the [`WS_SUBPROTOCOL`] wire-version
/// token — a peer built against a different version must fail here, before any
/// frame it would misread crosses the socket. A peer that passes them all takes
/// one of `places`, or is refused with 503 if none is free. The accepted socket
/// takes messages of up to [`MAX_MESSAGE`].
// The `ErrorResponse` (an `http::Response`) is the callback's imposed return
// type from `accept_hdr_async`; its size is not ours to shrink.
#[allow(clippy::result_large_err)]
async fn accept_with_auth<S>(
    socket: S,
    auth_token: Option<Arc<Secret>>,
    places: Arc<Semaphore>,
) -> Result<(WebSocketStream<S>, OwnedSemaphorePermit), tokio_tungstenite::tungstenite::Error>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut place = None;
    let answer = |req: &HsRequest, mut resp: HsResponse| {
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
                return Err(refused(
                    StatusCode::UNAUTHORIZED,
                    "missing or invalid bearer token".into(),
                ));
            }
        }
        if req.headers().contains_key("origin") {
            return Err(refused(
                StatusCode::FORBIDDEN,
                "this server takes no connection from a web page (the request has an Origin)"
                    .into(),
            ));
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
            let mut refusal = refused(
                StatusCode::BAD_REQUEST,
                format!("{WIRE_VERSION_REFUSAL}: this server speaks subprotocol {WS_SUBPROTOCOL}"),
            );
            refusal
                .headers_mut()
                .insert("sec-websocket-protocol", spoken);
            return Err(refusal);
        }
        let Ok(free) = places.try_acquire_owned() else {
            return Err(refused(
                StatusCode::SERVICE_UNAVAILABLE,
                "every connection place is taken".into(),
            ));
        };
        place = Some(free);
        resp.headers_mut().insert("sec-websocket-protocol", spoken);
        Ok(resp)
    };
    let ws =
        tokio_tungstenite::accept_hdr_async_with_config(socket, answer, Some(limits())).await?;
    Ok((ws, place.expect("an accepted peer took one")))
}

/// The answer that refuses an upgrade with `status`, saying `why`.
fn refused(status: StatusCode, why: String) -> ErrorResponse {
    let mut answer = ErrorResponse::new(Some(why));
    *answer.status_mut() = status;
    answer
}

/// What an accepted socket holds and takes at most. The pongs a peer asks for
/// and does not read count as unsent too; past the limit only the latest is
/// kept.
fn limits() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE))
        .max_frame_size(Some(MAX_MESSAGE))
        .max_write_buffer_size(MAX_LINE)
}

/// Whether the bearer token `presented` at the handshake is the `expected`
/// one, compared as a [`Secret`]. A missing or mis-scheme header refuses at
/// once.
fn authorized(presented: Option<&str>, expected: &Secret) -> bool {
    presented.is_some_and(|token| Secret::new(token.to_owned()) == *expected)
}

#[cfg(test)]
mod tests {
    use super::{
        CancellationToken, FrameLines, MAX_REQUEST_LINE, Message, WebSocketStream, WriterEnd,
        authorized, mpsc, request_lines,
    };
    use crate::server::ServerCommand;
    use crate::server::tests::{assert_live_sessions, backends_in, run_as_actor, test_server};
    use crate::ws::Stop;
    use crate::ws::listener;
    use datamancer::transport_ws::{outbound, to_wire};
    use futures::{FutureExt as _, SinkExt as _, StreamExt as _};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio_tungstenite::tungstenite::protocol::Role;
    use tokio_tungstenite::tungstenite::protocol::frame::Frame;
    use tokio_tungstenite::tungstenite::protocol::frame::coding::{Data, OpCode};

    type Read = Result<Message, super::tungstenite::Error>;

    /// What a connection reads of `frames` and how its input ends, with what
    /// it was sent meanwhile.
    async fn read_all(frames: Vec<Read>) -> (String, std::io::Result<()>, Vec<serde_json::Value>) {
        let (out, mut sent) = mpsc::channel(4);
        let mut lines = request_lines(
            futures::stream::iter(frames),
            super::heard_on(tokio::io::empty()).1,
            addr(),
            out,
            CancellationToken::new(),
        );
        let mut read = Vec::new();
        let end = lines.read_to_end(&mut read).await.map(|_| ());
        drop(lines);
        let mut replies = Vec::new();
        while let Some(line) = sent.recv().await {
            replies.push(serde_json::from_str(&line).expect("json"));
        }
        (String::from_utf8(read).expect("utf-8"), end, replies)
    }

    /// Each text frame is one line, whatever its strings escape; frames of
    /// other kinds are skipped, and nothing is read past a Close frame.
    #[tokio::test]
    async fn each_text_frame_is_one_line() {
        let escaped = r#"{"op":"hello","client":"a\nb"}"#;
        let (read, end, sent) = read_all(vec![
            Ok(Message::text(r#"{"op":"ping","id":1}"#)),
            Ok(Message::Ping("p".into())),
            Ok(Message::Pong("p".into())),
            Ok(Message::binary(b"{}\n".to_vec())),
            Ok(Message::text(escaped)),
            Ok(Message::Close(None)),
            Ok(Message::text("late")),
        ])
        .await;
        assert_eq!(read, format!("{{\"op\":\"ping\",\"id\":1}}\n{escaped}\n"));
        assert!(end.is_ok(), "{end:?}");
        assert!(sent.is_empty(), "{sent:?}");
    }

    /// A frame that is more than one line is refused under the id of the first
    /// request in it, and none of it, nor anything behind it, is read.
    #[tokio::test]
    async fn a_text_frame_with_a_raw_newline_is_refused() {
        let (read, end, sent) = read_all(vec![
            Ok(Message::text(r#"{"op":"ping","id":1}"#)),
            Ok(Message::text(
                "{\"op\":\"ping\",\"id\":2}\n{\"op\":\"ping\",\"id\":3}",
            )),
            Ok(Message::text(r#"{"op":"ping","id":4}"#)),
        ])
        .await;
        assert_eq!(read, "{\"op\":\"ping\",\"id\":1}\n");
        assert!(end.is_err(), "the input ends in an error");
        let [refusal] = sent.as_slice() else {
            panic!("one refusal: {sent:?}");
        };
        assert_eq!(refusal["id"], 2, "{refusal}");
        assert_eq!(refusal["code"], "bad_request", "{refusal}");
    }

    /// Each line written is one text frame without its newline, however the
    /// writes cut it up.
    #[tokio::test]
    async fn each_line_is_one_text_frame_without_its_newline() {
        let (out, mut sent) = mpsc::channel(4);
        let mut lines = FrameLines::new(out);
        for part in ["{\"a\":1}\n{\"b\"", ":2}", "\n"] {
            lines.write_all(part.as_bytes()).await.expect("write");
        }
        lines.shutdown().await.expect("shutdown");
        let mut frames = Vec::new();
        while let Some(frame) = sent.recv().await {
            frames.push(frame);
        }
        assert_eq!(frames, [r#"{"a":1}"#, r#"{"b":2}"#]);
    }

    /// A line is taken once the frame channel has room for it, so a peer that
    /// is not reading holds its writer up; with the socket's writer gone it
    /// fails.
    #[tokio::test(start_paused = true)]
    async fn a_line_waits_for_room_and_fails_without_a_socket_writer() {
        let (out, mut sent) = mpsc::channel(1);
        let mut lines = FrameLines::new(out);
        lines.write_all(b"one\n").await.expect("write");
        let second = tokio::time::timeout(Duration::from_secs(1), lines.write_all(b"two\n"));
        assert!(second.await.is_err(), "taken with no room");
        assert_eq!(sent.recv().await.as_deref(), Some("one"));
        lines.write_all(b"two\n").await.expect("write");
        assert_eq!(sent.recv().await.as_deref(), Some("two"));
        drop(sent);
        assert!(lines.write_all(b"three\n").await.is_err());
    }

    /// The input ends when the daemon stops serving, and when the socket's
    /// writer has ended, though the peer sends nothing.
    #[tokio::test(start_paused = true)]
    async fn a_quiet_peers_input_ends_with_the_serving_and_with_the_writer() {
        for by_writer in [true, false] {
            let (out, sent) = mpsc::channel(1);
            let serving = CancellationToken::new();
            let mut lines = request_lines(
                futures::stream::pending::<Read>(),
                super::heard_on(tokio::io::empty()).1,
                addr(),
                out,
                serving.clone(),
            );
            let mut byte = [0];
            let quiet = tokio::time::timeout(Duration::from_secs(1), lines.read(&mut byte));
            assert!(quiet.await.is_err(), "ended with nothing to end it");
            if by_writer {
                drop(sent);
            } else {
                serving.cancel();
            }
            let end = tokio::time::timeout(Duration::from_secs(1), lines.read(&mut byte));
            assert_eq!(end.await.expect("the input ends").expect("read"), 0);
        }
    }

    /// A session whose peer reads is kept however little the peer has to say;
    /// one whose peer is gone with nothing to tell of it ends, and its name is
    /// free for the client to take up again.
    #[tokio::test(start_paused = true)]
    async fn a_session_whose_peer_is_silent_ends_and_gives_its_name_back() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cmd_tx = run_as_actor(test_server(datamancer(), dir.path()));
        let hello = r#"{"op":"hello","client":"a","id":1}"#;
        let mut reading = serve_to(cmd_tx.clone()).await;
        reading.peer.send(Message::text(hello)).await.expect("send");
        let long = Duration::from_mins(10);
        let kept = tokio::time::timeout(long, async {
            while let Some(Ok(_)) = reading.peer.next().await {}
        });
        assert!(kept.await.is_err(), "a peer that reads was cut off");
        assert!(!reading.conn.is_finished());

        // From here on the peer's end stays open, and nobody reads it.
        tokio::time::sleep(Duration::from_mins(1)).await;
        let mut next = serve_to(cmd_tx).await;
        next.peer.send(Message::text(hello)).await.expect("send");
        let Some(Ok(Message::Text(answer))) = next.peer.next().await else {
            panic!("no answer to the second hello");
        };
        let answer: serde_json::Value = serde_json::from_str(&answer).expect("json");
        assert_eq!(answer["ok"], true, "{answer}");
        let cut = tokio::time::timeout(Duration::from_mins(1), reading.conn);
        cut.await.expect("the connection ends").expect("connection");
    }

    /// A peer is not silent while a request of its own is still coming, however
    /// long that takes.
    #[tokio::test(start_paused = true)]
    async fn a_peer_still_sending_one_long_request_is_not_silent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cmd_tx = run_as_actor(test_server(datamancer(), dir.path()));
        let mut served = serve_to(cmd_tx).await;
        let hello = r#"{"op":"hello","client":"a","id":1}"#;
        served.peer.send(Message::text(hello)).await.expect("send");
        let request = format!(r#"{{"id":2,"op":"ping"}}{}"#, " ".repeat(100_000));
        let mut frame = Frame::message(request, OpCode::Data(Data::Text), true);
        frame.header_mut().mask = Some([0; 4]);
        let mut bytes = Vec::new();
        frame.format(&mut bytes).expect("frame");
        for part in bytes.chunks(1_000) {
            let sent = served.peer.get_mut().write_all(part).await;
            sent.expect("the daemon reads on");
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        let answered = async {
            loop {
                match served.peer.next().await {
                    Some(Ok(Message::Text(line))) if line.contains(r#""id":2"#) => return,
                    Some(Ok(Message::Close(_)) | Err(_)) | None => panic!("cut off"),
                    Some(Ok(_)) => {}
                }
            }
        };
        let limit = Duration::from_secs(5);
        tokio::time::timeout(limit, answered).await.expect("answer");
    }

    /// The peer's end of `socket`, through which `rate` bytes a second come, a
    /// tenth of that at a time, without a pause.
    fn slowed(socket: tokio::io::DuplexStream, rate: usize) -> tokio::io::DuplexStream {
        let (near, far) = tokio::io::duplex(rate / 10);
        let (mut from_daemon, mut to_daemon) = tokio::io::split(socket);
        let (mut from_peer, mut to_peer) = tokio::io::split(far);
        let slowly = async move {
            let mut tick = tokio::time::interval(Duration::from_millis(100));
            let mut part = vec![0; rate / 10];
            while let Ok(read @ 1..) = from_daemon.read(&mut part).await {
                tick.tick().await;
                if to_peer.write_all(&part[..read]).await.is_err() {
                    break;
                }
            }
        };
        tokio::spawn(async move {
            // Either way's end closes both.
            tokio::select! {
                () = slowly => {}
                _ = tokio::io::copy(&mut from_peer, &mut to_daemon) => {}
            }
        });
        near
    }

    /// A peer that never stops reading is not silent, however much is on its
    /// way to it ahead of the ping it is to answer: many lines, long ones, or ones
    /// of which two are more than go between two pings.
    #[tokio::test(start_paused = true)]
    async fn a_peer_reading_slowly_behind_a_backlog_is_not_silent() {
        for (rate, length, minutes) in [
            (10_000, 100, 3),
            (10_000, 4_000_000, 3),
            (3_000, 60_000, 20),
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            let cmd_tx = run_as_actor(test_server(datamancer(), dir.path()));
            let (ours, theirs) = tokio::io::duplex(1 << 20);
            let slow = slowed(theirs, rate);
            let mut peer = WebSocketStream::from_raw_socket(slow, Role::Client, None).await;
            let serving = CancellationToken::new();
            let (conn, events) = serve_on(ours, serving, cmd_tx, dir.path()).await;
            let hello = r#"{"op":"hello","client":"a","id":1}"#;
            peer.send(Message::text(hello)).await.expect("send");
            // It lets go of the channel between events, so it keeps no connection.
            tokio::spawn(async move {
                while let Some(out) = events.upgrade() {
                    let _ = out.send("e".repeat(length)).await;
                }
            });
            let read_on = tokio::time::timeout(Duration::from_mins(minutes), async {
                while let Some(Ok(_)) = peer.next().await {}
            });
            assert!(read_on.await.is_err(), "cut off, with lines of {length}");
            assert!(!conn.is_finished());
        }
    }

    /// Nor is it given up on while one line takes it longer than the stall limit
    /// and the connection's channel is full of what comes behind.
    #[tokio::test(start_paused = true)]
    async fn a_peer_reading_slowly_keeps_its_session_behind_one_long_line() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cmd_tx = run_as_actor(test_server(datamancer(), dir.path()));
        let (ours, theirs) = tokio::io::duplex(1 << 16);
        let slow = slowed(theirs, 20_000);
        let mut peer = WebSocketStream::from_raw_socket(slow, Role::Client, None).await;
        let serving = CancellationToken::new();
        let (conn, events) = serve_on(ours, serving, cmd_tx, dir.path()).await;
        // The refusal quotes the op, and takes 50 s to read.
        let long = format!(r#"{{"id":2,"op":"{}"}}"#, "x".repeat(1_000_000));
        for request in [r#"{"op":"hello","client":"a","id":1}"#.to_owned(), long] {
            peer.send(Message::text(request)).await.expect("send");
        }
        let frame = to_wire(&session_closing()).expect("a control has a frame");
        let frame = serde_json::to_string(&frame).expect("json");
        let publishing = tokio::spawn(async move {
            while let Some(out) = events.upgrade() {
                out.send(frame.clone()).await.expect("the writer runs");
                drop(out);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        let read_on = tokio::time::timeout(Duration::from_mins(3), async {
            while let Some(Ok(_)) = peer.next().await {}
        });
        assert!(read_on.await.is_err(), "cut off");
        assert!(!conn.is_finished() && !publishing.is_finished());
    }

    /// An event of any kind.
    fn session_closing() -> datamancer::MarketEvent {
        datamancer::MarketEvent::Control(datamancer::Control {
            at: datamancer::Timestamp(0),
            kind: datamancer::ControlKind::SessionClosing,
        })
    }

    fn addr() -> std::net::SocketAddr {
        "127.0.0.1:1".parse().expect("addr")
    }

    fn datamancer() -> datamancer::Datamancer {
        datamancer::Datamancer::builder().build().expect("build")
    }

    /// The places of a surface that takes one connection.
    fn one_place() -> Arc<super::Semaphore> {
        Arc::new(super::Semaphore::new(1))
    }

    /// Admit the one connection there is, and serve it.
    async fn handle_connection(
        tcp: tokio::net::TcpStream,
        peer: std::net::SocketAddr,
        channel_depth: usize,
        stop: Stop,
        cmd_tx: mpsc::Sender<ServerCommand>,
        backends: crate::server::Backends,
    ) {
        let admitted = super::admit(tcp, peer, None, one_place(), stop.accepting).await;
        if let Some(admitted) = admitted {
            super::serve_admitted(admitted, channel_depth, stop.serving, cmd_tx, backends).await;
        }
    }

    /// How to hand commands to an actor that has stopped.
    fn stopped_actor() -> mpsc::Sender<ServerCommand> {
        mpsc::channel(1).0
    }

    /// Each way a writer ends is logged once, with the peer, at its level:
    /// a stall and a line too long warn, a failed send informs, a drain is debug.
    #[test]
    fn each_writer_end_is_logged_once_with_its_peer() {
        let peer: std::net::SocketAddr = "192.0.2.7:4242".parse().expect("addr");
        for (end, level) in [
            (WriterEnd::Drained, "DEBUG"),
            (WriterEnd::SendFailed, "INFO"),
            (WriterEnd::Stalled, "WARN"),
            (WriterEnd::LineTooLong { length: 70_000_000 }, "WARN"),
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
    async fn a_writer_is_waited_for_past_the_notice_until_it_ends() {
        let (release, released) = tokio::sync::oneshot::channel::<()>();
        let writer = tokio::spawn(async move {
            let _ = released.await;
            (WriterEnd::Drained, ())
        });
        let joined = tokio::spawn(super::join_writer(super::Unjoined::new(addr(), writer)));
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert!(!joined.is_finished(), "gave up on a writer still running");
        release.send(()).expect("the writer is waiting");
        joined.await.expect("joined");
    }

    /// A served connection, its peer's end of the socket and the daemon's stop.
    struct Served {
        peer: WebSocketStream<tokio::io::DuplexStream>,
        conn: tokio::task::JoinHandle<()>,
        serving: CancellationToken,
        _dir: tempfile::TempDir,
    }

    /// Serve a connection whose session's requests go to the actor `cmd_tx`
    /// leads to.
    async fn serve_to(cmd_tx: mpsc::Sender<ServerCommand>) -> Served {
        let dir = tempfile::tempdir().expect("tempdir");
        let (ours, theirs) = tokio::io::duplex(64 * 1024);
        let peer = WebSocketStream::from_raw_socket(theirs, Role::Client, None).await;
        let serving = CancellationToken::new();
        let (conn, _) = serve_on(ours, serving.clone(), cmd_tx, dir.path()).await;
        Served {
            peer,
            conn,
            serving,
            _dir: dir,
        }
    }

    /// Serve a connection on the daemon's end of a socket, `ours`: its task, and
    /// what its session's events are put in.
    async fn serve_on(
        ours: tokio::io::DuplexStream,
        serving: CancellationToken,
        cmd_tx: mpsc::Sender<ServerCommand>,
        dir: &std::path::Path,
    ) -> (tokio::task::JoinHandle<()>, mpsc::WeakSender<String>) {
        let (ours, heard) = super::heard_on(ours);
        let socket = WebSocketStream::from_raw_socket(ours, Role::Server, None).await;
        let lines = outbound(4);
        let events = lines.0.sender().downgrade();
        let backends = backends_in(datamancer(), dir);
        let conn = super::serve_socket(socket, heard, addr(), lines, serving, cmd_tx, backends);
        (tokio::spawn(conn), events)
    }

    impl Served {
        /// What the peer is [sent up to a Close frame](sent_to_the_close), and
        /// the connection then ends.
        async fn sent_to_the_close(mut self) -> Vec<serde_json::Value> {
            let sent = sent_to_the_close(&mut self.peer).await;
            self.conn.await.expect("the connection ends");
            sent
        }
    }

    /// What `peer` is sent up to a Close frame, beats aside. The peer answers
    /// that frame, which takes reading on.
    async fn sent_to_the_close<S>(peer: &mut WebSocketStream<S>) -> Vec<serde_json::Value>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
    {
        let mut sent = Vec::new();
        loop {
            match peer.next().await.expect("no Close frame").expect("read") {
                Message::Text(text) => {
                    let frame: serde_json::Value = serde_json::from_str(&text).expect("json");
                    if frame["push"] != "beat" {
                        sent.push(frame);
                    }
                }
                Message::Close(_) => break,
                Message::Ping(_) => {}
                other => panic!("neither text nor a close: {other:?}"),
            }
        }
        while let Some(Ok(_)) = peer.next().await {}
        sent
    }

    /// A connection accepted over TCP, and its peer's end of the socket.
    async fn accepted() -> (
        tokio::task::JoinHandle<()>,
        WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    ) {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let conn = tokio::spawn(async move {
            let (tcp, peer) = listener.accept().await.expect("accept");
            let dir = tempfile::tempdir().expect("tempdir");
            handle_connection(
                tcp,
                peer,
                4,
                Stop::default(),
                stopped_actor(),
                backends_in(datamancer(), dir.path()),
            )
            .await;
        });
        let mut request = format!("ws://{addr}/")
            .into_client_request()
            .expect("request");
        request.headers_mut().insert(
            "sec-websocket-protocol",
            super::WS_SUBPROTOCOL.parse().expect("header"),
        );
        let (peer, _) = tokio_tungstenite::connect_async(request)
            .await
            .expect("connect");
        (conn, peer)
    }

    /// A frame as long as the longest request line is answered and the connection
    /// goes on; one a byte longer is refused for its length and ends it.
    #[tokio::test]
    async fn a_frame_at_the_line_bound_is_read_and_one_past_it_is_not() {
        let (conn, mut peer) = accepted().await;
        for (id, length) in [(1, MAX_REQUEST_LINE), (2, MAX_REQUEST_LINE + 1)] {
            let request = format!(r#"{{"id":{id},"op":"ping"}}"#);
            let padded = request.clone() + &" ".repeat(length - request.len());
            peer.send(Message::text(padded)).await.expect("send");
        }
        let sent = sent_to_the_close(&mut peer).await;
        conn.await.expect("the connection ends");
        let [first, second] = sent.as_slice() else {
            panic!("two replies: {sent:?}");
        };
        let said = |reply: &serde_json::Value| reply["message"].as_str().map(str::to_owned);
        assert!(said(first).is_some_and(|m| m.contains("hello")), "{first}");
        assert!(
            said(second).is_some_and(|m| m.contains("1048576")),
            "{second}"
        );
    }

    /// A frame a little past the longest request line is refused under its id,
    /// and ends the connection.
    #[tokio::test]
    async fn a_frame_just_over_the_line_bound_is_refused_and_ends_the_connection() {
        let (conn, mut peer) = accepted().await;
        let pad = "x".repeat(MAX_REQUEST_LINE);
        let long = format!(r#"{{"id":5,"op":"ping","pad":"{pad}"}}"#);
        peer.send(Message::text(long)).await.expect("send");
        let sent = sent_to_the_close(&mut peer).await;
        conn.await.expect("the connection ends");
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(sent[0]["id"], 5, "{sent:?}");
        assert_eq!(sent[0]["code"], "bad_request", "{sent:?}");
    }

    /// A frame far past the longest request line ends the connection at its
    /// header: the daemon waits for none of what the header announces, and warns
    /// of it once.
    #[tokio::test]
    async fn a_frame_far_over_the_line_bound_ends_the_connection_unread() {
        let (logs, _guard) = capture_logs(tracing::Level::WARN);
        let (conn, mut peer) = accepted().await;
        // A whole text frame, masked, of 8 MiB.
        let mut header = vec![0x81, 0x80 | 127];
        header.extend((8_u64 * 1024 * 1024).to_be_bytes());
        header.extend([0; 4]);
        peer.get_mut().write_all(&header).await.expect("send");
        let sent = tokio::time::timeout(Duration::from_secs(5), sent_to_the_close(&mut peer));
        let sent = sent.await.expect("waiting for the rest of the frame");
        drop(peer);
        conn.await.expect("the connection ends");
        assert!(sent.is_empty(), "{sent:?}");
        let warns = logs.lines();
        assert_eq!(warns.len(), 1, "{warns:#?}");
        let limit = format!("limit={}", super::MAX_MESSAGE);
        assert!(warns[0].contains(&limit), "{warns:#?}");
    }

    /// A message sent in pieces is held to the same bound as one frame.
    #[tokio::test]
    async fn a_message_in_pieces_far_over_the_line_bound_ends_the_connection() {
        let (conn, mut peer) = accepted().await;
        for piece in [OpCode::Data(Data::Text), OpCode::Data(Data::Continue)] {
            let half = vec![b'x'; MAX_REQUEST_LINE];
            let piece = Frame::message(half, piece, false);
            peer.send(Message::Frame(piece)).await.expect("send");
        }
        let sent = tokio::time::timeout(Duration::from_secs(5), sent_to_the_close(&mut peer));
        let sent = sent.await.expect("waiting for the rest of the message");
        drop(peer);
        conn.await.expect("the connection ends");
        assert!(sent.is_empty(), "{sent:?}");
    }

    /// A frame of two lines ends its connection with one refusal, a session's
    /// stream closed behind it, and neither of its requests is served.
    #[tokio::test]
    async fn a_frame_of_two_lines_ends_the_connection_and_its_session() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cmd_tx = run_as_actor(test_server(datamancer(), dir.path()));
        let mut served = serve_to(cmd_tx).await;
        for frame in [
            r#"{"op":"hello","client":"a","id":1}"#,
            "{\"op\":\"ping\",\"id\":2}\n{\"op\":\"ping\",\"id\":3}",
        ] {
            served.peer.send(Message::text(frame)).await.expect("send");
        }
        let sent = served.sent_to_the_close().await;
        let ids: Vec<_> = sent
            .iter()
            .filter_map(|frame| frame["id"].as_u64())
            .collect();
        assert_eq!(ids, [1, 2], "{sent:?}");
        assert_eq!(sent[1]["code"], "bad_request", "{sent:?}");
        assert_eq!(sent[2]["type"], "session_closing", "{sent:?}");
    }

    /// The peer of a WS connection is a remote one: with a session it is refused
    /// the daemon owner's ops, and what is told only on the control socket.
    #[tokio::test]
    async fn a_ws_peer_is_refused_the_owners_ops() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cmd_tx = run_as_actor(test_server(datamancer(), dir.path()));
        let mut served = serve_to(cmd_tx).await;
        let hello = r#"{"op":"hello","client":"a","id":0}"#;
        let refused = [
            r#"{"op":"get-credentials","provider":"alpaca","id":1}"#,
            r#"{"op":"clear-credentials","provider":"alpaca","id":2}"#,
            r#"{"op":"set-mode","mode":"live","id":3}"#,
            r#"{"op":"provider-status","id":4}"#,
            r#"{"op":"shutdown","id":5}"#,
            r#"{"op":"get-config","id":6}"#,
        ];
        for line in std::iter::once(hello).chain(refused) {
            served.peer.send(Message::text(line)).await.expect("send");
        }
        let mut codes = std::collections::BTreeMap::new();
        while codes.len() < refused.len() {
            let Some(Ok(Message::Text(text))) = served.peer.next().await else {
                panic!("the connection ended after {codes:?}");
            };
            let frame: serde_json::Value = serde_json::from_str(&text).expect("json");
            if let Some(id) = frame["id"].as_u64().filter(|id| *id > 0) {
                codes.insert(id, frame["code"].as_str().map(str::to_owned));
            }
        }
        for (id, code) in codes {
            assert_eq!(code.as_deref(), Some("permission_denied"), "request {id}");
        }
    }

    /// A connection with no session ends, with a Close frame, once the daemon
    /// stops serving.
    #[tokio::test]
    async fn a_connection_with_no_session_is_closed_when_the_daemon_stops_serving() {
        let served = serve_to(stopped_actor()).await;
        served.serving.cancel();
        let sent = tokio::time::timeout(Duration::from_secs(5), served.sent_to_the_close());
        let sent = sent.await.expect("the connection ends");
        assert!(sent.is_empty(), "{sent:?}");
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

    /// A connection whose peer sends `first` and nothing more, and reads
    /// nothing: the future serving it, not yet polled, and the daemon's stop.
    fn stalled_conn(
        first: &str,
        cmd_tx: mpsc::Sender<ServerCommand>,
        dir: &tempfile::TempDir,
    ) -> (futures::future::BoxFuture<'static, ()>, CancellationToken) {
        let (out, frames) = outbound(1);
        let writer = super::Unjoined::spawn(addr(), frames, never_flushes());
        let serving = CancellationToken::new();
        let conn = super::serve(
            futures::stream::iter([Ok(Message::text(first))]).chain(futures::stream::pending()),
            super::heard_on(tokio::io::empty()).1,
            out,
            writer,
            serving.clone(),
            cmd_tx,
            backends_in(datamancer(), dir.path()),
        );
        (conn.map(drop).boxed(), serving)
    }

    /// [`stalled_conn`] with the reply to a `ping` its peer does not read, and
    /// no session.
    fn stalled_without_a_session(
        dir: &tempfile::TempDir,
    ) -> (futures::future::BoxFuture<'static, ()>, CancellationToken) {
        stalled_conn(r#"{"op":"ping"}"#, stopped_actor(), dir)
    }

    /// A connection whose peer stopped reading, with no session to beat on and
    /// a peer that sends nothing, ends when its writer gives up at the stall
    /// limit, freeing its slot.
    #[tokio::test(start_paused = true)]
    async fn a_quiet_connection_whose_writer_gave_up_ends_at_the_stall_limit() {
        let limit = datamancer::STALL_LIMIT;
        let dir = tempfile::tempdir().expect("tempdir");
        let (conn, _serving) = stalled_without_a_session(&dir);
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

    /// Check that a peer that stopped reading is warned of once.
    #[track_caller]
    fn assert_told_once(logs: &Buf) {
        let warns = logs.lines();
        assert_eq!(warns.len(), 1, "one stalled peer: {warns:#?}");
    }

    /// A peer that stops reading is let go at the stall limit, and its session
    /// with it.
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_stops_reading_loses_its_session_at_the_stall_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cmd_tx = run_as_actor(test_server(datamancer(), dir.path()));
        let hello = r#"{"op":"hello","client":"a","id":1}"#;
        let (conn, _serving) = stalled_conn(hello, cmd_tx.clone(), &dir);
        let conn = tokio::spawn(conn);
        tokio::time::sleep(datamancer::STALL_LIMIT.saturating_sub(Duration::from_secs(1))).await;
        assert_live_sessions(&cmd_tx, &["a"]).await;
        tokio::time::timeout(Duration::from_secs(5), conn)
            .await
            .expect("still open past the stall limit")
            .expect("the connection");
        assert_live_sessions(&cmd_tx, &[]).await;
    }

    /// A writer that gave up on a stalled peer is the one end of the
    /// connection that is warned of, with a session or without: neither the
    /// session's pump nor the connection tells it again.
    #[tokio::test(start_paused = true)]
    async fn a_writer_stall_is_told_once() {
        for has_session in [true, false] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (buf, _guard) = capture_logs(tracing::Level::WARN);
            let (conn, _serving) = if has_session {
                let cmd_tx = run_as_actor(test_server(datamancer(), dir.path()));
                stalled_conn(r#"{"op":"hello","client":"a","id":1}"#, cmd_tx, &dir)
            } else {
                stalled_without_a_session(&dir)
            };
            tokio::time::timeout(datamancer::STALL_LIMIT + Duration::from_secs(5), conn)
                .await
                .expect("ends at the stall limit");
            // The session's teardown goes on past its connection.
            tokio::time::sleep(datamancer::STALL_LIMIT).await;
            assert_told_once(&buf);
        }
    }

    /// A stalled peer is warned of once even when the daemon stops serving
    /// before the writer's stall limit.
    #[tokio::test(start_paused = true)]
    async fn a_writer_stall_cut_short_by_a_shutdown_is_told_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (buf, _guard) = capture_logs(tracing::Level::WARN);
        let (conn, serving) = stalled_without_a_session(&dir);
        let shut = async {
            tokio::time::sleep(Duration::from_secs(5)).await;
            serving.cancel();
        };
        tokio::time::timeout(datamancer::STALL_LIMIT + Duration::from_secs(5), async {
            tokio::join!(conn, shut)
        })
        .await
        .expect("ends at the stall limit");
        assert_told_once(&buf);
    }

    /// A peer still stalled when the listener's shutdown drain gives up on
    /// its connection is warned of once: the drain's abort must not leave
    /// the writer's end untold.
    #[tokio::test(start_paused = true)]
    async fn a_peer_still_stalled_when_the_listener_drain_ends_is_warned_of_once() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (buf, _guard) = capture_logs(tracing::Level::WARN);
        let (conn, serving) = stalled_without_a_session(&dir);
        let mut conns = tokio::task::JoinSet::new();
        conns.spawn(conn);
        tokio::time::sleep(Duration::from_secs(5)).await;
        serving.cancel();
        let from = tokio::time::Instant::now();
        listener::drain(conns).await;
        let took = from.elapsed();
        let late = listener::DRAIN_LIMIT + Duration::from_millis(10);
        assert!((listener::DRAIN_LIMIT..late).contains(&took), "{took:?}");
        tokio::time::sleep(datamancer::STALL_LIMIT + Duration::from_secs(5)).await;
        assert_told_once(&buf);
    }

    /// A connection aborted while it is still served (by the listener's
    /// supervisor) stops its writer and warns of the stalled peer, once.
    #[tokio::test(start_paused = true)]
    async fn a_peer_stalled_when_its_connection_is_aborted_is_warned_of() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (buf, _guard) = capture_logs(tracing::Level::WARN);
        let (conn, _serving) = stalled_without_a_session(&dir);
        let conn = tokio::spawn(conn);
        tokio::time::sleep(Duration::from_secs(5)).await;
        // As a JoinSet dropped by an aborted listener does.
        conn.abort();
        let _ = conn.await;
        // Past the writer's own stall limit: nothing tells it later either.
        tokio::time::sleep(datamancer::STALL_LIMIT + Duration::from_secs(5)).await;
        assert_told_once(&buf);
    }

    /// A writer that had already given up on its peer when its connection's
    /// task was aborted, so was never joined, is still warned of, once.
    #[tokio::test(start_paused = true)]
    async fn a_writer_that_stalled_before_an_abort_is_still_warned_of() {
        let (buf, _guard) = capture_logs(tracing::Level::WARN);
        let writer = tokio::spawn(async { (WriterEnd::Stalled, ()) });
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

    /// A connection whose peer has connected and sent nothing, with the
    /// daemon's stop and the peer's end of the socket.
    async fn silent_connection() -> (tokio::task::JoinHandle<()>, Stop, tokio::net::TcpStream) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let client = tokio::net::TcpStream::connect(addr).await.expect("connect");
        let (tcp, peer) = listener.accept().await.expect("accept");
        let stop = Stop::default();
        let dir = tempfile::tempdir().expect("tempdir");
        let conn = tokio::spawn(handle_connection(
            tcp,
            peer,
            1,
            stop.clone(),
            stopped_actor(),
            backends_in(datamancer(), dir.path()),
        ));
        (conn, stop, client)
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_handshake_is_dropped_at_the_limit() {
        let (conn, _stop, _client) = silent_connection().await;
        tokio::time::sleep(Duration::from_secs(4)).await;
        assert!(!conn.is_finished(), "dropped before the limit");
        tokio::time::sleep(Duration::from_millis(1001)).await;
        assert!(conn.is_finished(), "still waiting past the limit");
    }

    #[tokio::test(start_paused = true)]
    async fn a_silent_handshake_ends_once_no_connection_is_accepted() {
        let (conn, stop, _client) = silent_connection().await;
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!conn.is_finished(), "ended before the shutdown");
        stop.accepting.cancel();
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert!(conn.is_finished(), "still waiting after the shutdown");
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

    /// A client that offers only an older version is refused at the handshake
    /// with 400; one that offers this version is accepted, and the version is
    /// echoed.
    #[tokio::test]
    async fn an_older_versions_handshake_is_refused_and_this_versions_is_accepted() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

        for (offer, accepted) in [
            ("datamancer.v3", false),
            ("datamancer.v4", false),
            (super::WS_SUBPROTOCOL, true),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
                .await
                .expect("bind");
            let addr = listener.local_addr().expect("addr");
            let server = tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.expect("accept");
                let (ws, _) = super::accept_with_auth(tcp, None, one_place()).await.ok()?;
                Some(ws.get_config().max_write_buffer_size)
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
            let unsent = server.await.expect("server");
            assert_eq!(
                unsent,
                accepted.then_some(super::limits().max_write_buffer_size),
                "{offer}"
            );
        }
    }

    /// A peer that goes on sending after the daemon has stopped reading is sent
    /// every line written before that, and the Close frame. Its socket's small
    /// buffer and its slow reads leave most of them with the daemon's kernel
    /// when the writer is done.
    #[tokio::test]
    async fn a_peer_still_sending_is_sent_the_whole_tail_and_the_close() {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let conn = tokio::spawn(async move {
            let (tcp, peer) = listener.accept().await.expect("accept");
            let dir = tempfile::tempdir().expect("tempdir");
            let backends = backends_in(datamancer(), dir.path());
            handle_connection(tcp, peer, 256, Stop::default(), stopped_actor(), backends).await;
        });
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_recv_buffer_size(16 * 1024).expect("buffer");
        let tcp = socket.connect(addr).await.expect("connect");
        let mut request = format!("ws://{addr}/")
            .into_client_request()
            .expect("request");
        let version = super::WS_SUBPROTOCOL.parse().expect("a header");
        request
            .headers_mut()
            .insert("sec-websocket-protocol", version);
        let (mut peer, _) = tokio_tungstenite::client_async(request, tcp)
            .await
            .expect("handshake");
        // Each refusal echoes its op.
        let op = "x".repeat(20_000);
        for id in 1..=30 {
            let request = format!(r#"{{"id":{id},"op":"{op}"}}"#);
            peer.send(Message::text(request)).await.expect("send");
        }
        let two_lines = "{\"id\":31,\"op\":\"ping\"}\n{}";
        peer.send(Message::text(two_lines)).await.expect("send");

        let mut replies = 0;
        loop {
            // Slow, and never stopped.
            tokio::time::sleep(Duration::from_millis(20)).await;
            let _ = peer.send(Message::text(r#"{"id":32,"op":"ping"}"#)).await;
            match peer.next().await.expect("a Close frame").expect("no reset") {
                Message::Text(_) => replies += 1,
                Message::Close(_) => break,
                Message::Ping(_) => {}
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(replies, 31);
        // Reading on answers the Close frame, which ends the daemon's wait.
        while let Some(Ok(_)) = peer.next().await {}
        conn.await.expect("the connection");
    }

    /// What a peer over TCP is sent up to a Close frame, or how the connection
    /// broke before one. It asks for 30 replies of about 20 kB, sends `last`,
    /// and reads all the time, with a pause of `pace` before each message.
    async fn sent_over_tcp(last: String, pace: Duration) -> Result<usize, String> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let listener = listener.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let dir = tempfile::tempdir().expect("tempdir");
        let backends = backends_in(datamancer(), dir.path());
        let conn = tokio::spawn(async move {
            let (tcp, peer) = listener.accept().await.expect("accept");
            let cmd_tx = stopped_actor();
            handle_connection(tcp, peer, 256, Stop::default(), cmd_tx, backends).await;
        });
        let socket = tokio::net::TcpSocket::new_v4().expect("socket");
        socket.set_recv_buffer_size(16 * 1024).expect("buffer");
        let tcp = socket.connect(addr).await.expect("connect");
        let mut request = format!("ws://{addr}/")
            .into_client_request()
            .expect("request");
        request.headers_mut().insert(
            "sec-websocket-protocol",
            super::WS_SUBPROTOCOL.parse().expect("header"),
        );
        let peer = tokio_tungstenite::client_async(request, tcp).await;
        let (mut write, mut read) = peer.expect("handshake").0.split();
        let sender = tokio::spawn(async move {
            let op = "x".repeat(20_000);
            for id in 1..=30 {
                let request = format!(r#"{{"id":{id},"op":"{op}"}}"#);
                write.send(Message::text(request)).await.expect("send");
            }
            // The daemon need not read all of this.
            let _ = write.send(Message::text(last)).await;
            write
        });
        let mut replies = 0;
        let sent = loop {
            tokio::time::sleep(pace).await;
            match read.next().await {
                Some(Ok(Message::Text(_))) => replies += 1,
                Some(Ok(Message::Close(_))) => break Ok(replies),
                Some(Ok(_)) => {}
                other => break Err(format!("after {replies} replies: {other:?}")),
            }
        };
        drop((sender.await, read));
        conn.await.expect("the connection ends");
        sent
    }

    /// A message far over the bound ends the connection with its body unread,
    /// and the peer still gets its replies and the Close frame.
    #[tokio::test]
    async fn a_peer_that_sent_a_message_far_too_long_gets_its_replies_and_the_close() {
        let sent = sent_over_tcp("x".repeat(8 << 20), Duration::from_millis(20)).await;
        assert_eq!(sent, Ok(30));
    }

    /// A peer that takes seconds to read what the sockets hold gets the rest and
    /// the Close frame.
    #[tokio::test]
    async fn a_slow_peer_gets_the_rest_and_the_close() {
        let sent = sent_over_tcp("{}\n{}".into(), Duration::from_millis(250)).await;
        assert_eq!(sent, Ok(31));
    }

    /// However the writer came to its Close frame, the peer has time to answer
    /// it, and no more than that. One reading a backlog over a slow link is as
    /// silent.
    #[tokio::test(start_paused = true)]
    async fn a_silent_peer_is_waited_for_after_the_close_frame_for_a_while() {
        for length in [10, super::MAX_LINE + 1] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (ours, _theirs) = tokio::io::duplex(1 << 20);
            let serving = CancellationToken::new();
            let (conn, events) = serve_on(ours, serving.clone(), stopped_actor(), dir.path()).await;
            let events = events.upgrade().expect("open");
            events.send("x".repeat(length)).await.expect("sent");
            drop(events);
            serving.cancel();
            let second = Duration::from_secs(1);
            tokio::time::sleep(super::SILENCE_LIMIT.saturating_sub(second)).await;
            assert!(!conn.is_finished(), "a line of {length}: not waited for");
            tokio::time::sleep(second * 2).await;
            assert!(conn.is_finished(), "a line of {length}: still waited for");
        }
    }

    /// A peer that sends on and on without answering is not waited for on and on.
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_never_answers_the_close_frame_is_let_go() {
        let served = serve_to(stopped_actor()).await;
        let (mut read, mut write) = tokio::io::split(served.peer.into_inner());
        tokio::spawn(async move { while read.read(&mut [0; 64]).await.is_ok_and(|n| n > 0) {} });
        served.serving.cancel();
        // An empty masked pong each second.
        let sending = async {
            loop {
                let _ = write.write_all(&[0x8a, 0x80, 0, 0, 0, 0]).await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        let within = super::SILENCE_LIMIT + Duration::from_secs(1);
        tokio::select! {
            ended = tokio::time::timeout(within, served.conn) => {
                ended.expect("still waited for").expect("the connection ends");
            }
            () = sending => {}
        }
    }

    /// How a handshake that sends `headers` beside the subprotocol is answered:
    /// `None` when it is accepted, or the status it is refused with.
    async fn refusal(headers: &[(&'static str, &'static str)], token: Option<&str>) -> Option<u16> {
        use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

        let mut request = "ws://daemon/".into_client_request().unwrap();
        let offered = ("sec-websocket-protocol", super::WS_SUBPROTOCOL);
        for (name, value) in headers.iter().chain([&offered]) {
            request.headers_mut().insert(*name, value.parse().unwrap());
        }
        let token = token.map(|token| Arc::new(super::Secret::new(token.to_owned())));
        let (client, server) = tokio::io::duplex(4096);
        let (_accepted, answered) = tokio::join!(
            super::accept_with_auth(server, token, one_place()),
            tokio_tungstenite::client_async(request, client),
        );
        match answered {
            Ok(_) => None,
            Err(super::tungstenite::Error::Http(answer)) => Some(answer.status().as_u16()),
            Err(other) => panic!("not an answer: {other}"),
        }
    }

    /// A browser names the page that opens a socket in `Origin`, and lets a page
    /// of any site open one to this host.
    #[tokio::test]
    async fn a_web_page_is_refused_at_the_handshake() {
        assert_eq!(refusal(&[], None).await, None);
        for page in ["https://example.com", "http://127.0.0.1:8080", "null"] {
            assert_eq!(
                refusal(&[("origin", page)], None).await,
                Some(403),
                "{page}"
            );
        }
    }

    /// A peer without the token learns only that.
    #[tokio::test]
    async fn the_token_is_judged_before_the_origin() {
        let page = ("origin", "https://example.com");
        let token = ("authorization", "Bearer t");
        assert_eq!(refusal(&[page], Some("t")).await, Some(401));
        assert_eq!(refusal(&[page, token], Some("t")).await, Some(403));
        assert_eq!(refusal(&[token], Some("t")).await, None);
    }
}
