//! The same-host iceoryx2 client: bundles the three attaches a consumer
//! needs — the UDS control connection (newline-JSON `hello`/`subscribe`/…),
//! which is the client's session, the shared-memory data + announcement
//! subscriber, and (via the UDS `snapshot` op) diagnostics — behind one
//! [`Client`] handle. The transport crate's `DataSubscriber` and the
//! diagnostics-plane subscriber remain public as lower-level escape hatches.

use std::collections::HashMap;
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use datamancer_core::{
    ControlKind, Instrument, InstrumentCatalog, InstrumentEntry, MarketEvent, ProviderId,
    Subscribed, SystemSnapshot,
};
use datamancer_transport_iceoryx2::{DataServiceName, DataSubscriber, Polled, TransportError};
#[cfg(windows)]
use futures::FutureExt as _;
use futures::Stream;
// `::` prefix: this module is itself named `iceoryx2`, so the extern crate is
// named explicitly (bare paths here happen to resolve to the crate today, but
// only because this module contains no item named `iceoryx2`).
use ::iceoryx2::prelude::{NodeBuilder, ipc_threadsafe};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
#[cfg(windows)]
use tokio::io::{ReadHalf, WriteHalf};
#[cfg(unix)]
use tokio::net::UnixStream;
#[cfg(unix)]
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
#[cfg(windows)]
use tokio::net::windows::named_pipe::NamedPipeClient;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use zeroize::Zeroizing;

use crate::client::Client;
use crate::codes::{Code, Refusal};
use crate::error::ClientError;
use crate::protocol::uds::{Push, Reply, Request, RequestFrame, RequestId, ServerLine};
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

/// Connection parameters for [`Iceoryx2Client`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Iceoryx2Config {
    /// Path to datamancerd's UDS control socket.
    pub control_socket: PathBuf,
    /// The name this client says `hello` with; unique among the daemon's live
    /// sessions.
    pub client_name: String,
    /// Sleep between empty shm polls. The poll loop drains everything
    /// available each pass, so this bounds added latency only when idle.
    pub poll_interval: Duration,
    /// Bound on locally buffered, not-yet-consumed events.
    pub event_buffer: usize,
}

impl Iceoryx2Config {
    /// The sleep between empty shm polls a new config starts with.
    pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(1);

    /// The event buffer bound a new config starts with.
    pub const DEFAULT_EVENT_BUFFER: usize = crate::DEFAULT_EVENT_BUFFER;

    /// A config for `client_name` on `control_socket`, polling every
    /// [`Self::DEFAULT_POLL_INTERVAL`] with a
    /// [`Self::DEFAULT_EVENT_BUFFER`]-event buffer.
    ///
    /// # Arguments
    ///
    /// * `control_socket` - the daemon's control socket.
    /// * `client_name` - the name the daemon knows this client by.
    #[must_use]
    pub fn new(control_socket: impl Into<PathBuf>, client_name: impl Into<String>) -> Self {
        Self {
            control_socket: control_socket.into(),
            client_name: client_name.into(),
            poll_interval: Self::DEFAULT_POLL_INTERVAL,
            event_buffer: Self::DEFAULT_EVENT_BUFFER,
        }
    }
}

/// Transport-layer failures for [`Iceoryx2Client`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Iceoryx2ClientError {
    /// Control socket I/O failure.
    #[error("control socket i/o: {0}")]
    Io(#[from] std::io::Error),
    /// Control-frame codec failure.
    #[error("control codec: {0}")]
    Codec(#[from] serde_json::Error),
    /// The control protocol was violated (unexpected shape/EOF).
    #[error("control protocol: {0}")]
    Protocol(String),
    /// The iceoryx2 transport crate failed.
    #[error("iceoryx2 transport: {0}")]
    Transport(#[from] datamancer_transport_iceoryx2::TransportError),
    /// Creating the iceoryx2 `Node` (the shared-memory attach) failed. This is
    /// distinct from `Transport`: it originates in the `iceoryx2` crate
    /// itself (`NodeCreationFailure`), one layer below the service/port
    /// errors `datamancer-transport-iceoryx2` funnels into `Transport`.
    #[error("iceoryx2 node creation failed: {0}")]
    Node(String),
    /// The daemon answered with a version this client does not talk to: in its
    /// reply to `hello`, or, from a daemon that does not know `hello`, in its
    /// reply to the `ping` [`connect`](Iceoryx2Client::connect) then sends.
    /// Reported only for a version that was read: any other refused `hello` is
    /// [`ClientError::Refused`].
    #[error("daemon version {daemon} is not compatible with client version {client}")]
    VersionSkew {
        /// The version the daemon answered with.
        daemon: String,
        /// This client's version.
        client: String,
    },
}

/// Check that `daemon` is a version this client talks to.
fn check_version(daemon: &str) -> Result<(), Iceoryx2ClientError> {
    let client = env!("CARGO_PKG_VERSION");
    if crate::version::compatible(client, daemon) {
        return Ok(());
    }
    Err(Iceoryx2ClientError::VersionSkew {
        daemon: daemon.to_string(),
        client: client.to_string(),
    })
}

/// Why `connect` fails when the daemon refused its `hello` with `refusal`: the
/// refusal itself, unless the daemon is of a version this client does not talk
/// to. A daemon that does not know `hello` refuses it `bad_request`, so only
/// that code has the version asked for, with a `ping`, which every daemon
/// answers without a session. The `ping` carries no id: a daemon that does not
/// know `hello` refuses a request with one.
async fn hello_refused(
    control: &mut ControlConn,
    refusal: Refusal,
) -> ClientError<Iceoryx2ClientError> {
    if refusal.code == Code::BadRequest
        && let Ok(reply) = control.request(&Request::Ping).await
        && let Ok(pong) = reply.into_result()
        && let Some(daemon) = pong.version()
        && let Err(skew) = check_version(daemon)
    {
        return ClientError::Transport(skew);
    }
    ClientError::Refused(refusal)
}

/// Read the reply to an accepted `hello`: the session's data service, once the
/// daemon's version is one this client talks to.
fn welcomed(reply: &Reply) -> Result<DataServiceName, ClientError<Iceoryx2ClientError>> {
    let missing = |what: &str| {
        ClientError::Transport(Iceoryx2ClientError::Protocol(format!(
            "hello reply missing {what}"
        )))
    };
    let daemon = reply.version().ok_or_else(|| missing("version"))?;
    check_version(daemon).map_err(ClientError::Transport)?;
    let service = reply.service().ok_or_else(|| missing("service name"))?;
    service
        .parse()
        .map_err(|e| ClientError::Transport(Iceoryx2ClientError::Transport(e)))
}

/// The failure of a query's attach: a query whose service is gone, or is
/// being removed by the daemon, was [dropped](ClientError::QueryDropped).
fn attach_error(query: QueryId, error: Iceoryx2ClientError) -> ClientError<Iceoryx2ClientError> {
    match error {
        Iceoryx2ClientError::Transport(
            TransportError::ServiceNotFound(_) | TransportError::StaleService(_),
        ) => ClientError::QueryDropped { query },
        other => ClientError::Transport(other),
    }
}

/// Give up on a query whose attach failed, and say why: cancel it unless the
/// daemon already dropped it.
fn abandon_attach(
    control: &ControlHandle,
    query: QueryId,
    error: Iceoryx2ClientError,
) -> ClientError<Iceoryx2ClientError> {
    let error = attach_error(query, error);
    if !matches!(error, ClientError::QueryDropped { .. }) {
        control.fire(Request::CancelQuery { query });
    }
    error
}

/// How a service's event stream ended on its own.
#[derive(Debug, Clone, PartialEq)]
enum StreamEnd {
    /// The daemon dropped the service after everything it sent was received.
    Closed,
    /// Receiving from the service failed.
    Failed(TransportError),
    /// The control connection closed, and everything published before the
    /// first empty poll begun after that was received. What a daemon still
    /// alive publishes after closing the connection is not read.
    ControlClosed,
}

/// What a service's subscriber thread forwards: an event, or last how the
/// stream ended.
type Forwarded = Result<MarketEvent, StreamEnd>;

impl StreamEnd {
    /// Why the stream ended, for a log line.
    fn why(&self) -> &'static str {
        match self {
            Self::Closed => "a data service closed",
            Self::Failed(_) => "receiving failed",
            Self::ControlClosed => "the control connection closed",
        }
    }
}

/// What [`forward_events`] reads a service's stream from.
trait Feed {
    /// Poll the service once.
    fn poll(&mut self) -> Result<Polled, TransportError>;

    /// How many samples are held: what is lost if the stream ends now.
    fn held(&self) -> usize;
}

impl Feed for DataSubscriber {
    fn poll(&mut self) -> Result<Polled, TransportError> {
        DataSubscriber::poll(self)
    }

    fn held(&self) -> usize {
        self.held_len()
    }
}

/// Warn of the `stranded` samples lost when the stream ended for `why`, if
/// there are any: the loss [`Iceoryx2Client`] states no `Gap` tells.
fn warn_stranded(stranded: usize, why: &str) {
    if stranded > 0 {
        tracing::warn!(
            stranded,
            "the stream ended ({why}) with samples held back, each awaiting a \
             symbol announcement or queued behind one that is; they are lost"
        );
    }
}

/// Forward what `feed` polls into `items` through `wrap`, sleeping
/// `poll_interval` after an empty poll, until `stop` is set, the consumer
/// drops its receiver, or the service's stream ends. Whatever `wrap` maps to
/// `None` is not forwarded. Every poll error ends the stream,
/// [`TransportError::Announcement`] included; a poll that met one has
/// already handed out what it resolved, as [`DataSubscriber::poll`] says.
///
/// What `feed` still holds when the stream ends is lost, as
/// [`Iceoryx2Client`] states, and [`warn_stranded`] logs its count. A close
/// carries that count as [`Polled::Closed`]'s `stranded`; the other ends read
/// [`Feed::held`], which is the same count. How the stream ended is forwarded
/// last. Once `stop` is set neither happens: what the poll under way received
/// is forwarded, and nothing after it.
///
/// A killed daemon never ends its service, so the stream also ends once
/// `control_closed` is set and a poll begun after that comes back empty,
/// having forwarded what was published before that poll. A daemon that
/// closed the connection in a drain that ran to its end, or died, publishes
/// nothing later. A drain cut off at the exit deadline keeps no such order:
/// what it publishes after the connection closes is not read, and neither is
/// what a daemon still alive publishes after closing the connection for
/// another reason (a read error on its side, say).
fn forward_events<T>(
    feed: &mut impl Feed,
    items: &mpsc::Sender<T>,
    wrap: fn(Forwarded) -> Option<T>,
    stop: &AtomicBool,
    control_closed: &AtomicBool,
    poll_interval: Duration,
) {
    let (end, stranded) = loop {
        if stop.load(Ordering::Relaxed) {
            return;
        }
        // Acquire pairs with the control task's Release store, so a poll
        // begun after the close was seen also sees what the close followed.
        let closed_before_this_poll = control_closed.load(Ordering::Acquire);
        match feed.poll() {
            Ok(Polled::Events(polled)) if polled.is_empty() && closed_before_this_poll => {
                break (StreamEnd::ControlClosed, feed.held());
            }
            Ok(Polled::Events(polled)) if polled.is_empty() => {
                // With no events flowing `blocking_send`'s error can never
                // fire, so an idle pass checks for a consumer that vanished
                // without `close()` running (#64's wedge).
                if items.is_closed() {
                    return;
                }
                std::thread::sleep(poll_interval);
            }
            Ok(Polled::Events(polled)) => {
                if !send_events(polled, items, wrap) {
                    return;
                }
            }
            Ok(Polled::Closed { stranded }) => break (StreamEnd::Closed, stranded),
            Err(e) => break (StreamEnd::Failed(e), feed.held()),
        }
    };
    warn_stranded(stranded, end.why());
    if let Some(item) = wrap(Err(end)) {
        let _ = items.blocking_send(item);
    }
}

/// Send `events` into `items` through `wrap`, in order. `false` once the
/// consumer has dropped its receiver.
fn send_events<T>(
    events: Vec<MarketEvent>,
    items: &mpsc::Sender<T>,
    wrap: fn(Forwarded) -> Option<T>,
) -> bool {
    events
        .into_iter()
        .filter_map(|ev| wrap(Ok(ev)))
        .all(|item| items.blocking_send(item).is_ok())
}

/// Map a control [`Reply`] to the two-layer error model.
fn check(reply: Reply) -> Result<Reply, ClientError<Iceoryx2ClientError>> {
    reply.into_result().map_err(ClientError::Refused)
}

/// The most a control connection is read on after a write to it failed. It is
/// far above what a socket's buffer holds, so it cuts off only a daemon that
/// goes on sending.
const READ_OUT_LIMIT: u64 = 4 * 1024 * 1024;

#[cfg(unix)]
type ControlRead = OwnedReadHalf;
#[cfg(windows)]
type ControlRead = ReadHalf<NamedPipeClient>;

#[cfg(unix)]
type ControlWrite = OwnedWriteHalf;
#[cfg(windows)]
type ControlWrite = WriteHalf<NamedPipeClient>;

/// The lines a control connection receives.
struct ControlLines {
    reader: BufReader<ControlRead>,
    /// The part of the next line read so far, which outlives a dropped
    /// [`next`](Self::next).
    partial: Vec<u8>,
}

impl ControlLines {
    fn new(read: ControlRead) -> Self {
        Self {
            reader: BufReader::new(read),
            partial: Vec::new(),
        }
    }

    /// The next line, its ending included, or `None` at the connection's end.
    /// Cancel safe.
    async fn next(&mut self) -> std::io::Result<Option<String>> {
        self.reader.read_until(b'\n', &mut self.partial).await?;
        if self.partial.is_empty() {
            return Ok(None);
        }
        String::from_utf8(std::mem::take(&mut self.partial))
            .map(Some)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
    }

    /// The whole lines received by now, up to [`READ_OUT_LIMIT`] bytes and to
    /// a line that is not UTF-8. Waits for nothing more to arrive, so it needs
    /// no timer.
    fn read_out(mut self) -> Vec<String> {
        let ended = self.take_received();
        self.partial
            .split_inclusive(|byte| *byte == b'\n')
            .filter(|line| ended || line.ends_with(b"\n"))
            .map_while(|line| std::str::from_utf8(line).ok().map(str::to_string))
            .collect()
    }

    /// Add what has been received to `partial`; whether that reaches the
    /// connection's end.
    ///
    /// This asks the socket itself. The runtime's own reads, `try_read`
    /// included, report nothing to read until its I/O driver has seen the
    /// bytes, though the socket holds them.
    #[cfg(unix)]
    fn take_received(&mut self) -> bool {
        use std::io::Read as _;
        use std::os::fd::AsFd as _;

        self.partial.extend_from_slice(self.reader.buffer());
        let half: &UnixStream = self.reader.get_ref().as_ref();
        // The duplicate shares the socket's non-blocking mode.
        let socket = match half.as_fd().try_clone_to_owned() {
            Ok(socket) => std::os::unix::net::UnixStream::from(socket),
            Err(e) => {
                tracing::warn!(error = %e, "control replies already received may be lost");
                return false;
            }
        };
        let mut socket = socket.take(READ_OUT_LIMIT);
        // Where it would wait, this fails and keeps what it has read.
        socket.read_to_end(&mut self.partial).is_ok() && socket.limit() > 0
    }

    /// Add what the runtime has seen received to `partial`; whether that
    /// reaches the connection's end.
    #[cfg(windows)]
    fn take_received(&mut self) -> bool {
        use tokio::io::AsyncReadExt as _;

        let mut pipe = (&mut self.reader).take(READ_OUT_LIMIT);
        let read = pipe.read_to_end(&mut self.partial).now_or_never();
        matches!(read, Some(Ok(_))) && pipe.limit() > 0
    }
}

/// The control connection: a UDS on Unix, a named pipe on Windows — the
/// newline-JSON framing is identical. [`request`](Self::request) uses it one
/// call at a time; a [`ControlHandle`]'s task takes it over from there.
struct ControlConn {
    lines: ControlLines,
    write: ControlWrite,
    /// See [`ControlHandle::closing`].
    closing: Arc<AtomicBool>,
}

impl ControlConn {
    #[cfg(unix)]
    async fn connect(path: &Path) -> Result<Self, Iceoryx2ClientError> {
        let stream = UnixStream::connect(path).await?;
        let (read, write) = stream.into_split();
        Ok(Self {
            lines: ControlLines::new(read),
            write,
            closing: Arc::default(),
        })
    }

    #[cfg(windows)]
    async fn connect(path: &Path) -> Result<Self, Iceoryx2ClientError> {
        // The control-socket `Path` carries the pipe name on Windows
        // (`\\.\pipe\datamancer\<user>\control`; see `crate::paths`).
        // `connect_verified` retries `ERROR_PIPE_BUSY` and — critically —
        // rejects the pipe unless its owner SID is this user's (review B1), so
        // credentials never flow to a foreign-owner endpoint (a pipe owned by
        // a different user).
        let stream = crate::win_pipe::connect_verified(path).await?;
        let (read, write) = tokio::io::split(stream);
        Ok(Self {
            lines: ControlLines::new(read),
            write,
            closing: Arc::default(),
        })
    }

    /// Send `req` with no id and take the next reply as its own.
    async fn request(&mut self, req: &Request) -> Result<Reply, Iceoryx2ClientError> {
        let buf = request_line(req)?;
        self.write.write_all(&buf).await?;
        self.read_reply().await
    }

    /// Read to the next reply. A push may come ahead of it: a `closing` is
    /// recorded, any other skipped.
    async fn read_reply(&mut self) -> Result<Reply, Iceoryx2ClientError> {
        while let Some(line) = self.lines.next().await? {
            match ServerLine::parse(&line).map_err(|unreadable| unreadable.source)? {
                ServerLine::Reply(reply) => return Ok(*reply),
                ServerLine::Push(Push::Closing { .. }) => {
                    self.closing.store(true, Ordering::Release);
                }
                ServerLine::Push(Push::Unknown) => {}
            }
        }
        Err(connection_closed(" mid-request", &self.closing))
    }
}

/// Room for any request line that carries a key of usual length. A line that
/// outgrows it leaves uncleared copies of its bytes in freed memory.
const REQUEST_LINE_ROOM: usize = 4096;

/// `request` as the line sent for it. It may carry credentials, so its memory
/// is cleared when it is dropped.
fn request_line(request: &impl serde::Serialize) -> serde_json::Result<Zeroizing<Vec<u8>>> {
    let mut line = Zeroizing::new(Vec::with_capacity(REQUEST_LINE_ROOM));
    serde_json::to_writer(&mut *line, request)?;
    line.push(b'\n');
    Ok(line)
}

/// Why a request on a connection seen closed has no answer. `when` says what
/// the request was at.
fn connection_closed(when: &str, closing: &AtomicBool) -> Iceoryx2ClientError {
    let why = if closing.load(Ordering::Acquire) {
        ": the daemon is shutting down"
    } else {
        ""
    };
    Iceoryx2ClientError::Protocol(format!("control connection closed{when}{why}"))
}

/// Where one request's reply, or the error that stands for it, is delivered.
type ReplySender = tokio::sync::oneshot::Sender<Result<Reply, Iceoryx2ClientError>>;

/// A command for the control-connection task.
enum ControlCmd {
    /// A round trip whose reply the caller awaits.
    Request {
        /// The request to send.
        request: Request,
        /// Where to deliver the reply (or transport error) once it arrives.
        reply: ReplySender,
    },
    /// Fire-and-forget. Exists so `Drop` — which cannot await — can still send
    /// a `cancel-query`. Used by `QueryStream::drop`.
    Fire(Request),
}

/// What the control task keeps between two turns of its loop.
struct ControlState {
    /// The id the next request is sent with.
    next_id: RequestId,
    /// Who waits for the reply of each id.
    pending: HashMap<RequestId, ReplySender>,
    /// The line of the request taken last, read up to what is written of it.
    unsent: Cursor<Zeroizing<Vec<u8>>>,
    /// See [`ControlHandle::closing`].
    closing: Arc<AtomicBool>,
}

impl ControlState {
    fn new(closing: Arc<AtomicBool>) -> Self {
        Self {
            next_id: RequestId::new(1),
            pending: HashMap::new(),
            unsent: Cursor::default(),
            closing,
        }
    }

    /// Whether the request taken last is written whole, so that another may
    /// be taken.
    fn all_sent(&self) -> bool {
        self.unsent.position() >= self.unsent.get_ref().len() as u64
    }

    /// Queue `cmd`'s request for writing with the next id, keeping the
    /// caller's reply sender, if it has one, under that id. A request that
    /// does not encode is answered to its caller and not sent. Called only
    /// once the request before it is [written whole](Self::all_sent), since
    /// its line takes that one's place.
    fn take(&mut self, cmd: ControlCmd) {
        debug_assert!(self.all_sent(), "a request is still being written");
        let (request, reply) = match cmd {
            ControlCmd::Request { request, reply } => (request, Some(reply)),
            ControlCmd::Fire(request) => (request, None),
        };
        let id = self.next_id;
        self.next_id = RequestId::new(id.get() + 1);
        match request_line(&RequestFrame::new(id, request)) {
            Ok(line) => {
                self.unsent = Cursor::new(line);
                if let Some(reply) = reply {
                    self.pending.insert(id, reply);
                }
            }
            Err(e) => {
                if let Some(reply) = reply {
                    let _ = reply.send(Err(e.into()));
                }
            }
        }
    }

    /// Hand one line from the daemon to whoever waits for it, or record that
    /// the daemon is closing if it says so. A reply nobody waits for is
    /// dropped, and so is a push of a kind this build does not know. A line
    /// that says no id, which may be the refusal a caller waits for, is
    /// dropped with a warning that quotes none of it.
    fn route(&mut self, line: &str) {
        let (id, reply) = match ServerLine::parse(line) {
            Ok(ServerLine::Reply(reply)) => {
                if reply.id().is_none() {
                    tracing::warn!(
                        ok = reply.ok,
                        code = ?reply.code,
                        "dropped a control reply that names no request"
                    );
                }
                (reply.id(), Ok(*reply))
            }
            Ok(ServerLine::Push(Push::Closing { .. })) => {
                self.closing.store(true, Ordering::Release);
                return;
            }
            Ok(ServerLine::Push(Push::Unknown)) => return,
            // A reply that does not decode still says whose it is.
            Err(unreadable) => {
                if unreadable.id.is_none() {
                    tracing::warn!("dropped an unreadable control line that names no request");
                }
                (unreadable.id, Err(unreadable.source.into()))
            }
        };
        if let Some(waiting) = id.and_then(|id| self.pending.remove(&id)) {
            let _ = waiting.send(reply);
        }
    }
}

/// A cloneable handle to the task that owns the control connection.
///
/// Exactly one task owns the connection and callers queue commands. The task
/// reads the connection at all times, while a request waits for its answer or
/// is being written included. Every request carries an id, and a reply goes to
/// the caller whose request has the reply's id; a reply nobody awaits is
/// dropped. Of the lines the daemon sends unasked, the one that says it is
/// closing is recorded and the rest are dropped. A closed connection or a
/// failed read or write ends the task, and every caller still waiting gets
/// [`Iceoryx2ClientError::Protocol`], which names the daemon's shutdown if it
/// announced one. After a failed write the task sends nothing more, but first
/// [reads out](ControlLines::read_out) what the daemon had already sent. Dropping the last
/// handle ends it too, once every request queued before that is written; their
/// replies are not read.
///
/// The channel is **unbounded**: that makes [`ControlHandle::fire`] synchronous
/// and infallible while the task lives, which is what makes drop-cancellation
/// reliable. Volume is bounded in practice by in-flight queries plus concurrent
/// user calls.
#[derive(Clone)]
struct ControlHandle {
    tx: tokio::sync::mpsc::UnboundedSender<ControlCmd>,
    /// Set once the connection is seen closed or broken: the daemon hung up,
    /// died, or a read or write failed. Never set by this side letting go.
    closed: Arc<AtomicBool>,
    /// Set once the daemon has said it is shutting down, which it does before
    /// it closes the connection.
    closing: Arc<AtomicBool>,
}

impl ControlHandle {
    /// Spawn the task that owns `conn` and returns a handle to it. The task
    /// sets `closed` once it sees the connection closed or broken, which it
    /// does at once, whether or not a request is in flight; the caller gives
    /// the flag so that a reader of it can start before the task.
    fn spawn_with(conn: ControlConn, closed: Arc<AtomicBool>) -> Self {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ControlCmd>();
        let seen_closed = Arc::clone(&closed);
        let ControlConn {
            mut lines,
            mut write,
            closing,
        } = conn;
        let mut state = ControlState::new(Arc::clone(&closing));
        tokio::spawn(async move {
            let write_failed = loop {
                tokio::select! {
                    // The connection first, so replies are not held up by
                    // requests. A line already in the socket may still not
                    // be seen here before a write finds the daemon gone.
                    biased;
                    line = lines.next() => match line {
                        Ok(Some(line)) => state.route(&line),
                        // The daemon hung up or died, or sent a line that is
                        // not UTF-8. That line's id cannot be trusted, so it
                        // ends the connection for every caller.
                        Ok(None) | Err(_) => break false,
                    },
                    // Beside the read, never instead of it: the daemon may
                    // take no request until the reply before it is read.
                    written = write.write_buf(&mut state.unsent), if !state.all_sent() => {
                        if !matches!(written, Ok(1..)) {
                            break true;
                        }
                        if state.all_sent() {
                            // Clear and free the buffer: it held a whole
                            // request, which may have been large or carried
                            // credentials.
                            state.unsent = Cursor::default();
                        }
                    }
                    cmd = rx.recv(), if state.all_sent() => {
                        // Every handle is gone: this side let go, the
                        // connection did not close.
                        let Some(cmd) = cmd else { return };
                        state.take(cmd);
                    }
                }
            };
            seen_closed.store(true, Ordering::Release);
            if write_failed {
                // A pipe has no read that asks it directly: let the
                // runtime's I/O driver see what has arrived first.
                #[cfg(windows)]
                tokio::task::yield_now().await;
                for line in lines.read_out() {
                    state.route(&line);
                }
            }
            // The connection is unusable, so every caller gets `Protocol`:
            // one waiting for its reply or already queued from its dropped
            // reply sender, a later one from the closed channel. Closing and
            // then receiving to the end reaches a command sent while the
            // channel closed; dropping the receiver alone could leave one
            // unanswered, its caller waiting for good.
            state.pending.clear();
            rx.close();
            while rx.recv().await.is_some() {}
        });
        Self {
            tx,
            closed,
            closing,
        }
    }

    /// `spawn_with` a flag of the task's own.
    #[cfg(all(test, unix))]
    fn spawn(conn: ControlConn) -> Self {
        Self::spawn_with(conn, Arc::new(AtomicBool::new(false)))
    }

    /// Send `request` to the control task and await its reply.
    async fn request(&self, request: &Request) -> Result<Reply, Iceoryx2ClientError> {
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        self.tx
            .send(ControlCmd::Request {
                request: request.clone(),
                reply: reply_tx,
            })
            .map_err(|_| connection_closed("", &self.closing))?;
        reply_rx
            .await
            .map_err(|_| connection_closed(" mid-request", &self.closing))?
    }

    /// Enqueue a request whose reply is discarded. Synchronous and infallible
    /// while the control task lives — callable from `Drop`. Used by
    /// `QueryStream::drop`.
    fn fire(&self, request: Request) {
        let _ = self.tx.send(ControlCmd::Fire(request));
    }
}

/// Attach to the data service `service` and stream what `wrap` makes of its
/// events and of how its stream ended.
///
/// The attach happens on the blocking task (the `Node` must live on the thread
/// that polls it) and its result is signalled back over a oneshot, so an attach
/// failure surfaces as a `ClientError::Transport` instead of a silently-ended
/// stream. Used for both the client's live stream and each query's stream — a
/// query channel is byte-identical to a client channel, only short-lived.
async fn spawn_subscriber<T: Send + 'static>(
    service: DataServiceName,
    poll_interval: Duration,
    event_buffer: usize,
    stop: Arc<AtomicBool>,
    control_closed: Arc<AtomicBool>,
    wrap: fn(Forwarded) -> Option<T>,
) -> Result<ReceiverStream<T>, Iceoryx2ClientError> {
    let (ev_tx, ev_rx) = mpsc::channel(event_buffer.max(1));
    let (attach_tx, attach_rx) = tokio::sync::oneshot::channel::<Result<(), Iceoryx2ClientError>>();
    tokio::task::spawn_blocking(move || {
        let node = match NodeBuilder::new().create::<ipc_threadsafe::Service>() {
            Ok(node) => node,
            Err(e) => {
                let _ = attach_tx.send(Err(Iceoryx2ClientError::Node(e.to_string())));
                return;
            }
        };
        let mut subscriber = match DataSubscriber::open(&node, &service) {
            Ok(s) => s,
            Err(e) => {
                let _ = attach_tx.send(Err(Iceoryx2ClientError::from(e)));
                return;
            }
        };
        // Attach succeeded: tell the caller it can return `Ok`, then fall
        // through into the poll loop on this same thread/Node.
        if attach_tx.send(Ok(())).is_err() {
            // The caller gave up waiting (e.g. it was cancelled) — nothing
            // else can observe this stream, so there is no point in
            // polling. `subscriber`/`node` drop here, releasing the attach.
            return;
        }
        forward_events(
            &mut subscriber,
            &ev_tx,
            wrap,
            &stop,
            &control_closed,
            poll_interval,
        );
    });

    match attach_rx.await {
        Ok(Ok(())) => Ok(ReceiverStream::new(ev_rx)),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(Iceoryx2ClientError::Node(
            "shm-attach task ended without reporting a result".to_string(),
        )),
    }
}

/// What the daemon is doing with a [`QueryStream`]'s query, as far as the
/// stream has seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueryState {
    /// Nothing says the daemon has finished with it.
    InFlight,
    /// The stream yielded its terminal `SessionClosing`.
    Delivered,
    /// The daemon dropped its service without one.
    Dropped,
}

/// A bounded historical event stream.
///
/// It yields the query's events and ends after its terminal
/// [`ControlKind::SessionClosing`], which means the whole range was delivered.
/// If the query does not get that far, the last item is the error that ended
/// it: [`ClientError::QueryDropped`], which lists why a daemon stops a query
/// early, or [`ClientError::Transport`] when receiving failed or an
/// announcement was malformed ([`TransportError::Announcement`]). A query whose
/// control connection closes, a killed daemon's included, first yields what was
/// already published and then ends the same way: cleanly if that held its
/// terminal event, with [`ClientError::QueryDropped`] if not.
///
/// **Dropping this stream cancels the query** — an abandoned backtest must not
/// keep the daemon fetching. Cancellation is a fire-and-forget `cancel-query`
/// on the control task's unbounded channel, which is why `Drop` can send it
/// without awaiting. A stream that already yielded
/// [`ControlKind::SessionClosing`] or [`ClientError::QueryDropped`] sends
/// nothing: the daemon has already
/// reaped that query, and asking it to cancel an id it no longer has would
/// only produce `unknown_query` and log noise.
pub struct QueryStream {
    inner: ReceiverStream<Forwarded>,
    id: QueryId,
    control: ControlHandle,
    stop: Arc<AtomicBool>,
    state: QueryState,
}

impl Stream for QueryStream {
    type Item = Result<MarketEvent, ClientError<Iceoryx2ClientError>>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        let forwarded = std::task::ready!(std::pin::Pin::new(&mut self.inner).poll_next(cx));
        std::task::Poll::Ready(match forwarded {
            Some(Ok(ev)) => {
                if matches!(&ev, MarketEvent::Control(c) if c.kind == ControlKind::SessionClosing) {
                    self.state = QueryState::Delivered;
                }
                Some(Ok(ev))
            }
            Some(Err(_)) if self.state == QueryState::Delivered => None,
            Some(Err(StreamEnd::Closed | StreamEnd::ControlClosed)) => {
                self.state = QueryState::Dropped;
                Some(Err(ClientError::QueryDropped { query: self.id }))
            }
            Some(Err(StreamEnd::Failed(e))) => Some(Err(ClientError::Transport(e.into()))),
            None => None,
        })
    }
}

impl Drop for QueryStream {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if self.state == QueryState::InFlight {
            self.control.fire(Request::CancelQuery { query: self.id });
        }
    }
}

/// A connected same-host client. See [`Client`] for the transport-agnostic
/// contract; iceoryx2-specific behavior: every loss surfaces **in-band** as
/// `ControlKind::Gap` (the daemon's resume buffer numbers evictions), with
/// five exceptions no `Gap` tells, each at the end of a stream:
///
/// - Samples still held back when a stream ends, however it ends. Those are
///   samples whose instrument was never announced and those queued behind
///   one, a terminal `SessionClosing` included. No `Gap` can name their
///   subscription (their instrument is not known, and its state was never
///   sent), so the client sends none. It logs them at `warn` with their
///   count, the `stranded` of [`Polled::Closed`], unless it stopped the stream
///   itself.
/// - A reader that takes nothing for
///   [`STALL_LIMIT`](datamancer_core::STALL_LIMIT) is given up on, as the
///   WebSocket surface drops a reader that stops: the daemon ends its session,
///   the event it stalled on and everything after it are lost, and its
///   stream ends once it has read what was queued, with no `Gap` and no
///   `SessionClosing`, and the daemon closes the control connection after it.
///   Any other publish that fails ends the session the same way, as does a
///   session that fails inside the daemon: what it had not published is lost.
/// - What this client had not received when it was closed or dropped, which
///   stops its reader first (see [`close`](Client::close)). The daemon's
///   terminal `SessionClosing` is usually among it. A [`QueryStream`] is
///   stopped so only by its own drop.
/// - What this client had not received when a receive failed or an announcement
///   was malformed, either of which ends the stream.
/// - What the daemon had not published when the control connection closed: a
///   killed daemon never publishes it, and what one still running publishes
///   later is not read.
///
/// An event stream that yields `SessionClosing` lost nothing in any of these
/// ways.
///
/// The control connection is the client's session. When the session ends, its
/// queries still running are cancelled and the daemon closes the connection.
/// A call still waiting for its reply then fails with
/// [`Iceoryx2ClientError::Protocol`], and the daemon did not carry it out,
/// unless the daemon's process was ending, or it gave up on the connection
/// because this client's runtime was not driven for
/// [`STALL_LIMIT`](datamancer_core::STALL_LIMIT): the call may then have been
/// carried out.
///
/// The event stream ends in one of four ways, and no item says which:
///
/// - The daemon drops the session's service. What it had published is
///   delivered first.
/// - This client is closed or dropped. What it had already received is
///   delivered first.
/// - A receive fails or an announcement is malformed. Every event the client
///   can resolve is delivered first: what it had received, resolved by
///   announcements received before and after the failing one.
/// - The control connection has closed, and what the daemon had published is
///   delivered, so a killed daemon's stream ends too. The close is seen by a
///   task on the runtime [`connect`](Client::connect) was called on: while
///   that runtime is not being driven (a current-thread runtime between two
///   `block_on` calls), the close is not seen and the streams stay open.
///
/// A [`snapshot`](Client::snapshot) asked while another snapshot request on
/// the daemon's control socket is still being answered gets that request's
/// answer.
pub struct Iceoryx2Client {
    control: ControlHandle,
    stop: Arc<AtomicBool>,
    /// Sleep between empty shm polls; carried past `connect` so a later
    /// [`Client::query`] can spawn its own subscriber with the same cadence.
    poll_interval: Duration,
    /// Bound on locally buffered, not-yet-consumed events for a subscriber
    /// spawned after `connect` (i.e. a query's channel).
    event_buffer: usize,
    /// Set by [`Client::close`] so [`Drop`] does not fire a second `close`.
    closed: bool,
}

/// Dropping a client ends its session, and with it every query of the client
/// still running. As with [`close`](Client::close), the event stream stops
/// receiving first, so it usually ends without the daemon's terminal
/// [`SessionClosing`](ControlKind::SessionClosing).
///
/// The control connection lives in a task behind a cloneable handle, and a
/// [`QueryStream`] holds one of those clones without borrowing the client — so
/// `let (id, s) = client.query(&spec).await?; drop(client);` leaves the socket
/// open for as long as the query stream is held, and no EOF tells the daemon
/// to end the session. The end is asked for explicitly instead: a
/// fire-and-forget `close` on the unbounded channel (synchronous, so it is
/// callable from `Drop`), plus the stop flag for the local poll task.
impl Drop for Iceoryx2Client {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.stop.store(true, Ordering::Relaxed);
        self.control.fire(Request::Close);
    }
}

impl Client for Iceoryx2Client {
    type Config = Iceoryx2Config;
    type Error = Iceoryx2ClientError;
    type Events = ReceiverStream<MarketEvent>;

    /// Connect to the control socket, make the connection this client's
    /// session with `hello`, and attach to the session's data service.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Refused`] when the daemon refuses `hello`, with its
    ///   own code, verdict and message.
    /// - [`ClientError::Transport`] with [`Iceoryx2ClientError::VersionSkew`]
    ///   when the daemon is of a version this client does not talk to. A
    ///   daemon that does not know `hello` refuses it `bad_request`; it is
    ///   then sent a `ping` on the same connection, and the error is the skew
    ///   if that reads an incompatible version, and the refusal otherwise.
    /// - [`ClientError::Transport`] when the socket cannot be reached, the
    ///   connection fails or closes, a reply cannot be used, or the data
    ///   service cannot be attached.
    async fn connect(cfg: Self::Config) -> Result<(Self, Self::Events), ClientError<Self::Error>> {
        let mut control = ControlConn::connect(&cfg.control_socket)
            .await
            .map_err(ClientError::Transport)?;
        let reply = control
            .request(&Request::Hello {
                client: cfg.client_name.clone(),
            })
            .await
            .map_err(ClientError::Transport)?;
        let service = match reply.into_result() {
            Ok(reply) => welcomed(&reply)?,
            Err(refusal) => return Err(hello_refused(&mut control, refusal).await),
        };

        let stop = Arc::new(AtomicBool::new(false));
        // The live stream ends when the control task sees the connection
        // close. The task starts only after the attach, so a failed attach
        // drops `control` here and the connection closes before `connect`
        // returns; the flag is made first for the forwarder to read.
        let control_closed = Arc::new(AtomicBool::new(false));
        // Shm attach (node create + subscriber open) must surface as a
        // `connect` failure, not an eprintln plus a silently-ended stream —
        // the spec's error contract treats it as a `ClientError::Transport`.
        let events = spawn_subscriber(
            service,
            cfg.poll_interval,
            cfg.event_buffer,
            Arc::clone(&stop),
            Arc::clone(&control_closed),
            Result::ok,
        )
        .await
        .map_err(ClientError::Transport)?;

        Ok((
            Iceoryx2Client {
                control: ControlHandle::spawn_with(control, control_closed),
                stop,
                poll_interval: cfg.poll_interval,
                event_buffer: cfg.event_buffer,
                closed: false,
            },
            events,
        ))
    }

    async fn subscribe(
        &mut self,
        spec: &SubscriptionSpec,
    ) -> Result<Subscribed, ClientError<Self::Error>> {
        let reply = match self
            .control
            .request(&Request::Subscribe { spec: spec.clone() })
            .await
        {
            Ok(reply) => reply,
            // The daemon answered, but the reply cannot be read, so it may
            // hold the subscription.
            Err(e @ Iceoryx2ClientError::Codec(_)) => {
                let _ = self.unsubscribe(&spec.clone().into()).await;
                return Err(ClientError::Transport(e));
            }
            Err(e) => return Err(ClientError::Transport(e)),
        };
        let subscribed = check(reply)?.opened();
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
        let reply = self
            .control
            .request(&Request::Unsubscribe { spec: spec.clone() })
            .await
            .map_err(ClientError::Transport)?;
        check(reply).map(|_| ())
    }

    async fn snapshot(&mut self) -> Result<SystemSnapshot, ClientError<Self::Error>> {
        let reply = self
            .control
            .request(&Request::Snapshot)
            .await
            .map_err(ClientError::Transport)?;
        let reply = check(reply)?;
        reply.snapshot.ok_or_else(|| {
            ClientError::Transport(Iceoryx2ClientError::Protocol(
                "ok snapshot reply missing snapshot payload".to_string(),
            ))
        })
    }

    async fn instruments(
        &mut self,
        provider: Option<&ProviderId>,
    ) -> Result<InstrumentCatalog, ClientError<Self::Error>> {
        let reply = self
            .control
            .request(&Request::Instruments {
                provider: provider.cloned(),
            })
            .await
            .map_err(ClientError::Transport)?;
        let reply = check(reply)?;
        let instruments = reply.instruments.ok_or_else(|| {
            ClientError::Transport(Iceoryx2ClientError::Protocol(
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
        let reply = self
            .control
            .request(&Request::Capabilities {
                instruments: instruments.to_vec(),
            })
            .await
            .map_err(ClientError::Transport)?;
        let reply = check(reply)?;
        reply.capabilities.ok_or_else(|| {
            ClientError::Transport(Iceoryx2ClientError::Protocol(
                "ok capabilities reply missing capabilities payload".to_string(),
            ))
        })
    }

    /// End the session, and stop reading its event stream first.
    ///
    /// This client stops receiving before it asks the daemon to end the
    /// session, whatever the daemon then answers. The event stream yields what
    /// this client had already received and ends. Events it had not received
    /// are lost with no `Gap`, and the daemon's terminal
    /// [`SessionClosing`](ControlKind::SessionClosing), published after them,
    /// is usually among them. So after `close`:
    ///
    /// - a stream that ends without `SessionClosing` says nothing of whether
    ///   it was whole, and a reader on another task cannot tell this end from
    ///   a lost connection: tell it that the client was closed;
    /// - a stream that does yield `SessionClosing` is whole.
    ///
    /// Dropping the client does the same. The streams of its queries are not
    /// stopped here: each ends as [`QueryStream`] says.
    ///
    /// # Errors
    ///
    /// [`ClientError::Refused`] when the daemon refuses the close, and
    /// [`ClientError::Transport`] when its answer does not arrive or cannot be
    /// read. The event stream ends either way.
    async fn close(mut self) -> Result<(), ClientError<Self::Error>> {
        // `close` consumes the client, so this is the caller's last chance to
        // signal the poll task. Set the stop flag unconditionally *before* the
        // round-trip: a transport failure below must not leave the
        // spawn_blocking loop (and its Node/DataSubscriber) running forever.
        self.stop.store(true, Ordering::Relaxed);
        // The explicit close owns the teardown from here; `Drop` (which runs
        // when this call returns, on both the ok and error paths) must not
        // repeat the `close`.
        self.closed = true;
        let reply = self
            .control
            .request(&Request::Close)
            .await
            .map_err(ClientError::Transport)?;
        check(reply).map(|_| ())
    }

    type Query = QueryStream;

    /// Open a bounded historical query and attach to its data service.
    ///
    /// # Attach race
    ///
    /// The daemon publishes nothing until this call attaches, and holds the
    /// query for a bounded grace period. Attaching within it delivers the
    /// whole query. Otherwise the daemon has given up on the query and nothing
    /// is delivered: this call fails, or, when the attach coincides with the
    /// daemon giving up, the stream's only item is the same error.
    /// [`QueryStream`] says how the stream ends when the control connection
    /// closes, a killed daemon's included.
    ///
    /// # Errors
    ///
    /// As [`Client::query`]: [`ClientError::QueryDropped`] is the daemon
    /// having given up on the query before this call attached.
    async fn query(
        &mut self,
        spec: &QuerySpec,
    ) -> Result<(QueryId, Self::Query), ClientError<Self::Error>> {
        let reply = self
            .control
            .request(&Request::OpenQuery { spec: spec.clone() })
            .await
            .map_err(ClientError::Transport)?;
        let reply = check(reply)?;
        let id = reply.query.ok_or_else(|| {
            ClientError::Transport(Iceoryx2ClientError::Protocol(
                "open-query reply missing query id".to_string(),
            ))
        })?;
        // The query is already open daemon-side: every failure from here on
        // must cancel it unless the daemon has dropped it, or it holds one of
        // the daemon's few query slots (and keeps paging the provider) until
        // it finishes on its own.
        let Some(service) = reply.service else {
            self.control.fire(Request::CancelQuery { query: id });
            return Err(ClientError::Transport(Iceoryx2ClientError::Protocol(
                "open-query reply missing service name".to_string(),
            )));
        };
        let service = match service.parse::<DataServiceName>() {
            Ok(service) => service,
            Err(e) => {
                self.control.fire(Request::CancelQuery { query: id });
                return Err(ClientError::Transport(Iceoryx2ClientError::Transport(e)));
            }
        };
        let stop = Arc::new(AtomicBool::new(false));
        let events = match spawn_subscriber(
            service,
            self.poll_interval,
            self.event_buffer,
            Arc::clone(&stop),
            Arc::clone(&self.control.closed),
            Some,
        )
        .await
        {
            Ok(events) => events,
            Err(e) => return Err(abandon_attach(&self.control, id, e)),
        };
        Ok((
            id,
            QueryStream {
                inner: events,
                id,
                control: self.control.clone(),
                stop,
                state: QueryState::InFlight,
            },
        ))
    }

    async fn cancel_query(&mut self, query: QueryId) -> Result<(), ClientError<Self::Error>> {
        let reply = self
            .control
            .request(&Request::CancelQuery { query })
            .await
            .map_err(ClientError::Transport)?;
        check(reply).map(|_| ())
    }
}

impl Iceoryx2Client {
    /// Raw control round-trip, `pub(crate)` for the `app` facade's credential
    /// methods (see `crate::app::AppHandle`). Deliberately **not** part of
    /// the `Client` trait: credential ops are same-host/UDS-only and must
    /// not appear on the transport-generic trait the WS client also
    /// implements.
    ///
    /// `#[cfg(not(windows))]`: the Windows hybrid `AppHandle` routes admin ops
    /// through `PipeControlClient` (the owner-DACL pipe), not this client, so
    /// this method has no Windows consumer. Gated on `app` too, its only
    /// caller, so an `iceoryx2`-only build carries no dead code.
    #[cfg(all(feature = "app", not(windows)))]
    pub(crate) async fn control_request(
        &mut self,
        req: &Request,
    ) -> Result<Reply, ClientError<Iceoryx2ClientError>> {
        let reply = self
            .control
            .request(req)
            .await
            .map_err(ClientError::Transport)?;
        check(reply)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn iceoryx2_config_new_sets_defaults() {
        let cfg = super::Iceoryx2Config::new("/tmp/d.sock", "me");
        assert_eq!(cfg.control_socket, std::path::PathBuf::from("/tmp/d.sock"));
        assert_eq!(cfg.client_name, "me");
        assert_eq!(cfg.poll_interval, std::time::Duration::from_millis(1));
        assert_eq!(cfg.event_buffer, 8192);
    }

    #[cfg(unix)]
    use super::Iceoryx2ClientError;
    #[cfg(unix)]
    use super::{
        ControlConn, ControlHandle, Feed, Forwarded, QueryState, QueryStream, StreamEnd,
        abandon_attach, attach_error, forward_events,
    };
    #[cfg(unix)]
    use crate::codes::{Code, Refusal, Verdict};
    #[cfg(unix)]
    use crate::error::ClientError;
    #[cfg(unix)]
    use crate::protocol::uds::{Reply, Request, RequestFrame, RequestId};
    #[cfg(unix)]
    use datamancer_core::{Control, ControlKind, MarketEvent, Seq, Timestamp};
    #[cfg(unix)]
    use datamancer_transport_iceoryx2::{Polled, SymbolDecodeError, TransportError};
    #[cfg(unix)]
    use std::sync::Arc;
    #[cfg(unix)]
    use std::sync::Mutex;
    #[cfg(unix)]
    use std::sync::atomic::{AtomicBool, Ordering};
    #[cfg(unix)]
    use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
    #[cfg(unix)]
    use tokio::net::UnixListener;
    #[cfg(unix)]
    use tokio_stream::wrappers::ReceiverStream;

    /// The id a request line carries.
    #[cfg(unix)]
    fn id_of(line: &str) -> Option<RequestId> {
        serde_json::from_str::<serde_json::Value>(line)
            .ok()?
            .get("id")?
            .as_u64()
            .map(RequestId::new)
    }

    /// The line of `reply`, echoing the id of `request` if it has one.
    #[cfg(unix)]
    fn echoing(request: &str, reply: Reply) -> String {
        serde_json::to_string(&reply.with_id(id_of(request))).unwrap()
    }

    /// The request a recorded line carries.
    #[cfg(unix)]
    fn request_in(line: &str) -> Request {
        serde_json::from_str::<RequestFrame>(line)
            .expect("parse recorded request")
            .request
    }

    /// A `hello` reply of a daemon of this client's version.
    #[cfg(unix)]
    fn welcome(service: impl Into<String>) -> Reply {
        Reply::welcome(env!("CARGO_PKG_VERSION"), 1_000, 35_000, service)
    }

    /// A control socket of its own, for a fake daemon to accept on.
    #[cfg(unix)]
    fn listening() -> (std::path::PathBuf, UnixListener) {
        let path = tempfile::tempdir().unwrap().keep().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        (path, listener)
    }

    /// A control task connected to the fake daemon at `path`.
    #[cfg(unix)]
    async fn handle_to(path: &std::path::Path) -> ControlHandle {
        ControlHandle::spawn(ControlConn::connect(path).await.unwrap())
    }

    /// Scripted fake UDS daemon: reads one request line, sends one reply line.
    /// UDS-only; the Windows named-pipe control path is exercised by the
    /// Phase 3 runtime tests.
    #[cfg(unix)]
    fn fake_uds(replies: Vec<Reply>) -> std::path::PathBuf {
        let (path, listener) = listening();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            for reply in replies {
                let request = lines.next_line().await.unwrap().unwrap_or_default();
                let reply = echoing(&request, reply);
                write
                    .write_all(format!("{reply}\n").as_bytes())
                    .await
                    .unwrap();
            }
        });
        path
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn control_conn_round_trips_a_request() {
        let path = fake_uds(vec![welcome("datamancerd/v4/data/7")]);
        let mut conn = ControlConn::connect(&path).await.unwrap();
        let reply = conn
            .request(&Request::Hello {
                client: "test-client".to_string(),
            })
            .await
            .unwrap();
        assert!(reply.ok);
        assert_eq!(reply.service.as_deref(), Some("datamancerd/v4/data/7"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn control_error_reply_maps_to_control_error() {
        let path = fake_uds(vec![Reply::refused(Refusal::new(
            Code::DuplicateClient,
            Verdict::Later,
            "name in use",
        ))]);
        let mut conn = ControlConn::connect(&path).await.unwrap();
        let reply = conn
            .request(&Request::Hello {
                client: "taken".to_string(),
            })
            .await
            .unwrap();
        match super::check(reply) {
            Err(ClientError::<Iceoryx2ClientError>::Refused(Refusal { code, .. })) => {
                assert_eq!(code, Code::DuplicateClient);
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    /// The error of a `connect` to the fake daemon at `path`.
    #[cfg(unix)]
    async fn connect_error_at(path: &std::path::Path) -> ClientError<Iceoryx2ClientError> {
        use super::{Iceoryx2Client, Iceoryx2Config};
        use crate::client::Client as _;

        let cfg = Iceoryx2Config::new(path, "test-client");
        let connecting = Iceoryx2Client::connect(cfg);
        let connected = tokio::time::timeout(std::time::Duration::from_secs(5), connecting)
            .await
            .expect("connect waits for a reply that does not come");
        match connected {
            Ok(_) => panic!("connected"),
            Err(err) => err,
        }
    }

    /// The error of a `connect` to a daemon that answers `hello` with `reply`
    /// and closes the connection.
    #[cfg(unix)]
    async fn connect_error(reply: Reply) -> ClientError<Iceoryx2ClientError> {
        connect_error_at(&fake_uds(vec![reply])).await
    }

    /// The error of a `connect` to a daemon that answers its requests with
    /// `replies`, in order, and the lines that daemon received.
    #[cfg(unix)]
    async fn connect_error_and_lines(
        replies: Vec<Reply>,
    ) -> (ClientError<Iceoryx2ClientError>, Vec<String>) {
        let (path, seen) = fake_uds_recording(replies);
        let err = connect_error_at(&path).await;
        let lines = seen.lock().unwrap().clone();
        (err, lines)
    }

    /// The refusal of a daemon that does not know `hello`.
    #[cfg(unix)]
    fn hello_unknown() -> Refusal {
        Refusal::new(
            Code::BadRequest,
            Verdict::Refused,
            "invalid request: unknown variant `hello`",
        )
    }

    /// A `ping` reply of a daemon of `version`.
    #[cfg(unix)]
    fn pong(version: &str) -> Reply {
        Reply::pong(version, "file", datamancer_core::Switch::HostedWaiting)
    }

    /// Check that `err` is a skew between a daemon of version `daemon` and
    /// this client.
    #[cfg(unix)]
    #[track_caller]
    fn assert_version_skew(err: ClientError<Iceoryx2ClientError>, daemon: &str) {
        match err {
            ClientError::Transport(Iceoryx2ClientError::VersionSkew {
                daemon: got,
                client,
            }) => {
                assert_eq!(got, daemon);
                assert_eq!(client, env!("CARGO_PKG_VERSION"));
            }
            other => panic!("not a version skew: {other:?}"),
        }
    }

    /// Check that `err` is the daemon's own `refusal`, whole.
    #[cfg(unix)]
    #[track_caller]
    fn assert_refused(err: ClientError<Iceoryx2ClientError>, refusal: &Refusal) {
        match err {
            ClientError::Refused(got) => assert_eq!(got, *refusal),
            other => panic!("not the refusal: {other:?}"),
        }
    }

    /// `connect` refuses a daemon whose version it does not talk to, and names
    /// both versions.
    #[cfg(unix)]
    #[tokio::test]
    async fn connect_refuses_a_daemon_of_another_version() {
        let reply = Reply::welcome("999.0.0", 1_000, 35_000, "dm/1-2/v6/data/0");
        assert_version_skew(connect_error(reply).await, "999.0.0");
    }

    /// A `hello` the daemon refuses is the daemon's own refusal, whole,
    /// whatever its code.
    #[cfg(unix)]
    #[tokio::test]
    async fn connect_reports_a_refused_hello_as_the_daemons_refusal() {
        for refusal in [
            hello_unknown(),
            Refusal::new(Code::DuplicateClient, Verdict::Later, "taken"),
        ] {
            let err = connect_error(Reply::refused(refusal.clone())).await;
            assert_refused(err, &refusal);
        }
    }

    /// A `hello` whose answer the daemon lost is refused with no id, since it
    /// carried none, and that is the daemon's own refusal, not a hang-up.
    #[cfg(unix)]
    #[tokio::test]
    async fn connect_reports_a_hello_whose_answer_was_lost_as_the_daemons_refusal() {
        let lost = Refusal::new(Code::Internal, Verdict::Relink, "no answer");
        let (err, lines) = connect_error_and_lines(vec![Reply::refused(lost.clone())]).await;
        assert_refused(err, &lost);
        assert_eq!(lines.len(), 1, "{lines:?}");
        assert!(matches!(request_in(&lines[0]), Request::Hello { .. }));
        assert_eq!(id_of(&lines[0]), None, "{lines:?}");
    }

    /// A daemon that does not know `hello` is asked its version on the same
    /// connection, with no id, and an incompatible one is a version skew.
    #[cfg(unix)]
    #[tokio::test]
    async fn connect_reads_the_version_of_a_daemon_that_does_not_know_hello() {
        let replies = vec![Reply::refused(hello_unknown()), pong("999.0.0")];
        let (err, lines) = connect_error_and_lines(replies).await;
        assert_version_skew(err, "999.0.0");
        assert_eq!(lines[1..], [r#"{"op":"ping"}"#]);
    }

    /// Without an incompatible version read, a `bad_request` answer to
    /// `hello` stays the daemon's own refusal.
    #[cfg(unix)]
    #[tokio::test]
    async fn connect_keeps_a_bad_request_when_no_incompatible_version_is_read() {
        for answer in [
            pong(env!("CARGO_PKG_VERSION")),
            Reply::ok(),
            Reply::refused(Refusal::new(Code::ShuttingDown, Verdict::Later, "stopping")),
        ] {
            let replies = vec![Reply::refused(hello_unknown()), answer.clone()];
            let (err, lines) = connect_error_and_lines(replies).await;
            assert_refused(err, &hello_unknown());
            assert_eq!(lines.len(), 2, "{answer:?}: {lines:?}");
        }
    }

    /// A `hello` refused for another reason says nothing of the version, so
    /// it is not asked.
    #[cfg(unix)]
    #[tokio::test]
    async fn connect_asks_no_version_when_hello_is_refused_for_another_reason() {
        let taken = Refusal::new(Code::DuplicateClient, Verdict::Later, "taken");
        let replies = vec![Reply::refused(taken.clone()), pong("999.0.0")];
        let (err, lines) = connect_error_and_lines(replies).await;
        assert_refused(err, &taken);
        assert_eq!(lines.len(), 1, "{lines:?}");
    }

    /// An accepted `hello` whose reply names no version is a protocol error:
    /// no version was read to be incompatible.
    #[cfg(unix)]
    #[tokio::test]
    async fn connect_reports_a_hello_reply_without_a_version_as_a_protocol_error() {
        match connect_error(Reply::from_query(0, "dm/1-2/v6/data/0")).await {
            ClientError::Transport(Iceoryx2ClientError::Protocol(message)) => {
                assert_eq!(message, "hello reply missing version");
            }
            other => panic!("not a protocol error: {other:?}"),
        }
    }

    /// A refused subscribe is the refusal, not a created session.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_subscribe_error_reply_is_not_read_as_created() {
        use crate::client::Client as _;
        use crate::spec::SubscriptionSpec;

        let path = fake_uds(vec![Reply::refused(Refusal::new(
            Code::DuplicateClient,
            Verdict::Later,
            "name in use",
        ))]);
        let mut client = client_for_tests(handle_to(&path).await, Arc::new(AtomicBool::new(false)));
        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        match client.subscribe(&spec).await {
            Err(ClientError::Refused(Refusal { code, .. })) => {
                assert_eq!(code, Code::DuplicateClient);
            }
            other => panic!("expected the refusal, got {other:?}"),
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn close_sets_the_stop_flag_even_when_the_transport_fails() {
        use crate::client::Client as _;

        // A fake daemon that accepts and immediately hangs up: the
        // `close` round-trip fails at the transport layer (connection
        // closed before any reply line arrives).
        let path = fake_uds(vec![]);
        let control = ControlConn::connect(&path).await.unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let client = client_for_tests(ControlHandle::spawn(control), Arc::clone(&stop));
        match client.close().await {
            Err(ClientError::Transport(_)) => {}
            other => panic!("expected transport error, got {other:?}"),
        }
        assert!(
            stop.load(Ordering::Relaxed),
            "close() must signal the poll task even when the request fails — \
             it consumes the client, so this is the last chance"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_reply_with_an_unreadable_scope_unsubscribes_first() {
        use crate::client::Client as _;
        use crate::spec::SubscriptionSpec;

        let subscribed = serde_json::to_string(&Reply::from_subscribed(
            datamancer_core::Subscribed::created(datamancer_core::LiveScope::live()),
        ))
        .unwrap()
        .replace(r#""scope":"live""#, r#""scope":"live_forever""#);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&seen);
        let path = fake_uds_answering("", move |nth, line| {
            recorder.lock().unwrap().push(line.to_string());
            if nth == 0 {
                let id = id_of(line).expect("id");
                vec![subscribed.replacen('{', &format!(r#"{{"id":{id},"#), 1)]
            } else {
                vec![echoing(line, Reply::ok())]
            }
        });
        let mut client = client_for_tests(handle_to(&path).await, Arc::new(AtomicBool::new(false)));
        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        match client.subscribe(&spec).await {
            Err(ClientError::Transport(Iceoryx2ClientError::Codec(_))) => {}
            other => panic!("expected an unreadable reply, got {other:?}"),
        }
        let lines = seen.lock().unwrap().clone();
        let sent: Vec<Request> = lines.iter().map(|line| request_in(line)).collect();
        assert!(
            matches!(sent.as_slice(), [Request::Subscribe { .. }, Request::Unsubscribe { spec, .. }] if spec.instrument.symbol() == "BTC/USD"),
            "the client unsubscribes first: {sent:?}"
        );
    }

    /// A fake daemon that writes `unasked` at once, then, for each request
    /// line, whatever `answer` makes of it: the lines to write back.
    #[cfg(unix)]
    fn fake_uds_answering(
        unasked: &'static str,
        mut answer: impl FnMut(usize, &str) -> Vec<String> + Send + 'static,
    ) -> std::path::PathBuf {
        let (path, listener) = listening();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            write.write_all(unasked.as_bytes()).await.unwrap();
            let mut lines = BufReader::new(read).lines();
            let mut nth = 0;
            while let Ok(Some(line)) = lines.next_line().await {
                for out in answer(nth, &line) {
                    if write
                        .write_all(format!("{out}\n").as_bytes())
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
                nth += 1;
            }
        });
        path
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn control_handle_round_trips_and_fires_without_awaiting() {
        let path = fake_uds(vec![Reply::ok(), Reply::ok()]);
        let conn = ControlConn::connect(&path).await.unwrap();
        let handle = ControlHandle::spawn(conn);

        let reply = handle.request(&Request::ListQueries).await.unwrap();
        assert!(reply.ok);

        // `fire` is synchronous: it must not need an await to enqueue.
        handle.fire(Request::CancelQuery { query: 1 });
    }

    /// Scripted fake UDS daemon that additionally records every line it
    /// received into a shared buffer, and keeps reading past the queued
    /// `replies` so a fire-and-forget request with no queued reply is still
    /// recorded.
    #[cfg(unix)]
    fn fake_uds_recording(replies: Vec<Reply>) -> (std::path::PathBuf, Arc<Mutex<Vec<String>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&seen);
        let mut replies = replies.into_iter();
        let path = fake_uds_answering("", move |_, line| {
            recorder.lock().unwrap().push(line.to_string());
            let reply = replies.next().map(|reply| echoing(line, reply));
            reply.into_iter().collect()
        });
        (path, seen)
    }

    #[cfg(unix)]
    fn query_stream_for_tests(
        control: ControlHandle,
        state: QueryState,
    ) -> (QueryStream, tokio::sync::mpsc::Sender<Forwarded>) {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let stream = QueryStream {
            inner: ReceiverStream::new(rx),
            id: 42,
            control,
            stop: Arc::new(AtomicBool::new(false)),
            state,
        };
        (stream, tx)
    }

    /// Everything a query stream yields when its subscriber thread forwards
    /// `forwarded` and ends, the stream itself, and the lines its fake daemon
    /// has received.
    #[cfg(unix)]
    async fn query_stream_fed(
        forwarded: Vec<Forwarded>,
    ) -> (
        Vec<Result<MarketEvent, ClientError<Iceoryx2ClientError>>>,
        QueryStream,
        Arc<Mutex<Vec<String>>>,
    ) {
        use futures::StreamExt as _;
        let (path, seen) = fake_uds_recording(vec![]);
        let control = handle_to(&path).await;
        let (mut stream, tx) = query_stream_for_tests(control, QueryState::InFlight);
        for item in forwarded {
            tx.send(item).await.unwrap();
        }
        drop(tx);
        let mut yielded = Vec::new();
        while let Some(item) = stream.next().await {
            yielded.push(item);
        }
        (yielded, stream, seen)
    }

    /// The first request the fake daemon receives within half a second.
    #[cfg(unix)]
    async fn first_request(seen: &Mutex<Vec<String>>) -> Option<Request> {
        for _ in 0..50 {
            if let Some(line) = seen.lock().unwrap().first() {
                return Some(request_in(line));
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        None
    }

    /// A scripted [`Feed`]: its polls in order, `during_poll` run while each
    /// is under way, and how many samples it holds when the stream ends.
    #[cfg(unix)]
    struct ScriptFeed<P> {
        polls: std::vec::IntoIter<Result<Polled, TransportError>>,
        during_poll: P,
        held: usize,
    }

    #[cfg(unix)]
    impl<P: FnMut()> Feed for ScriptFeed<P> {
        fn poll(&mut self) -> Result<Polled, TransportError> {
            (self.during_poll)();
            self.polls
                .next()
                .expect("the forwarding ends within the script")
        }

        fn held(&self) -> usize {
            self.held
        }
    }

    /// Forward what `polls` yields, in order, through `wrap` into a channel,
    /// with nothing stranded; returns what the channel received.
    #[cfg(unix)]
    fn forward<T>(
        polls: Vec<Result<Polled, TransportError>>,
        wrap: fn(Forwarded) -> Option<T>,
    ) -> Vec<T> {
        forward_while(polls, wrap, &AtomicBool::new(false), 0, || ())
    }

    /// [`forward`], with the control connection's closed flag given, `held`
    /// samples held when the stream ends and `during_poll` run while each
    /// poll is under way.
    #[cfg(unix)]
    fn forward_while<T>(
        polls: Vec<Result<Polled, TransportError>>,
        wrap: fn(Forwarded) -> Option<T>,
        control_closed: &AtomicBool,
        held: usize,
        during_poll: impl FnMut(),
    ) -> Vec<T> {
        forward_feed(
            &mut ScriptFeed {
                polls: polls.into_iter(),
                during_poll,
                held,
            },
            wrap,
            &AtomicBool::new(false),
            control_closed,
        )
    }

    /// Forward what `feed` polls through `wrap` into a channel, until `stop`
    /// is set or the stream ends; returns what the channel received.
    #[cfg(unix)]
    fn forward_feed<T>(
        feed: &mut impl Feed,
        wrap: fn(Forwarded) -> Option<T>,
        stop: &AtomicBool,
        control_closed: &AtomicBool,
    ) -> Vec<T> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        forward_events(
            feed,
            &tx,
            wrap,
            stop,
            control_closed,
            std::time::Duration::ZERO,
        );
        drop(tx);
        let mut received = Vec::new();
        while let Ok(item) = rx.try_recv() {
            received.push(item);
        }
        received
    }

    #[cfg(unix)]
    fn malformed_announcement() -> TransportError {
        TransportError::Announcement(SymbolDecodeError::InvalidKey(
            datamancer_core::Instrument::from_key("no-separator").unwrap_err(),
        ))
    }

    /// However a stream not stopped ends, samples still held are warned of with
    /// their count, and no gap tells them: their instrument was never
    /// announced, so no gap could name their subscription. The end is all that
    /// is forwarded.
    #[cfg(unix)]
    #[test]
    fn every_end_with_samples_held_warns_and_tells_no_gap() {
        let malformed = malformed_announcement();
        let ends = [
            (Ok(Polled::Closed { stranded: 2 }), false, StreamEnd::Closed),
            (
                Ok(Polled::Events(Vec::new())),
                true,
                StreamEnd::ControlClosed,
            ),
            (
                Err(TransportError::Receive("receive failed".to_string())),
                false,
                StreamEnd::Failed(TransportError::Receive("receive failed".to_string())),
            ),
            (Err(malformed.clone()), false, StreamEnd::Failed(malformed)),
        ];
        for (last_poll, control_closed, end) in ends {
            let mut received = Vec::new();
            let log = logged(|| {
                received = forward_while(
                    vec![last_poll],
                    Some,
                    &AtomicBool::new(control_closed),
                    2,
                    || (),
                );
            });
            assert!(
                log.contains("WARN") && log.contains("stranded=2"),
                "{end:?}: no warn with the count: {log:?}"
            );
            assert_eq!(received, vec![Err(end)]);
        }
    }

    /// A client that stops its own reader, as `close` and a drop do, is given
    /// what the poll under way received and nothing after it, a
    /// `SessionClosing` included. What it leaves unread, and what it holds
    /// back, is told by no `Gap`, no `warn` and no last item.
    #[cfg(unix)]
    #[test]
    fn a_stopped_reader_is_not_told_of_the_events_it_leaves_unread() {
        let stop = AtomicBool::new(false);
        let mut feed = ScriptFeed {
            polls: vec![
                Ok(Polled::Events(vec![trade(1)])),
                Ok(Polled::Events(vec![trade(2), session_closing_event()])),
            ]
            .into_iter(),
            during_poll: || stop.store(true, Ordering::Relaxed),
            held: 1,
        };
        let mut received = Vec::new();
        let log = logged(|| {
            received = forward_feed(&mut feed, Some, &stop, &AtomicBool::new(false));
        });

        assert_eq!(
            received,
            vec![Ok(trade(1))],
            "one poll received, nothing after"
        );
        assert_eq!(feed.polls.len(), 1, "the later events are left unread");
        assert!(!log.contains("stranded"), "{log:?}");
    }

    /// The live stream, which carries events only, carries nothing for held
    /// samples; they are warned of.
    #[cfg(unix)]
    #[test]
    fn the_live_stream_carries_no_gap_for_held_samples() {
        let mut received = Vec::new();
        let log = logged(|| {
            received = forward_while(
                vec![Ok(Polled::Closed { stranded: 1 })],
                Result::ok,
                &AtomicBool::new(false),
                1,
                || (),
            );
        });
        assert!(received.is_empty(), "{received:?}");
        assert!(log.contains("stranded=1"), "no warn: {log:?}");
    }

    /// Nothing held is nothing lost: no warn.
    #[cfg(unix)]
    #[test]
    fn an_end_with_nothing_held_warns_of_nothing() {
        let log = logged(|| {
            forward(vec![Ok(Polled::Closed { stranded: 0 })], Some);
        });
        assert!(!log.contains("stranded"), "{log:?}");
    }

    #[cfg(unix)]
    #[test]
    fn a_closed_service_is_forwarded_after_its_events() {
        let received = forward(
            vec![
                Ok(Polled::Events(vec![session_closing_event()])),
                Ok(Polled::Events(Vec::new())),
                Ok(Polled::Closed { stranded: 0 }),
            ],
            Some,
        );
        assert_eq!(
            received,
            vec![Ok(session_closing_event()), Err(StreamEnd::Closed)]
        );
    }

    #[cfg(unix)]
    #[test]
    fn a_close_that_strands_samples_still_ends_the_stream_as_closed() {
        let mut received = Vec::new();
        let log = logged(|| {
            received = forward(vec![Ok(Polled::Closed { stranded: 2 })], Some);
        });
        assert!(
            log.contains("stranded=2"),
            "the close's own count is not warned: {log:?}"
        );
        assert_eq!(received, vec![Err(StreamEnd::Closed)]);
    }

    #[cfg(unix)]
    #[test]
    fn a_receive_failure_is_forwarded_as_a_failure() {
        let failure = TransportError::Receive("receive failed".to_string());
        let received = forward(vec![Err(failure.clone())], Some);
        assert_eq!(received, vec![Err(StreamEnd::Failed(failure))]);
    }

    #[cfg(unix)]
    #[test]
    fn a_malformed_announcement_ends_the_stream_though_poll_could_carry_on() {
        let malformed = malformed_announcement();
        let received = forward(
            vec![
                Err(malformed.clone()),
                Ok(Polled::Events(vec![session_closing_event()])),
            ],
            Some,
        );
        assert_eq!(received, vec![Err(StreamEnd::Failed(malformed))]);
    }

    /// A stream that ends on a failed poll forwards the events the
    /// subscriber handed out before the failure, then its end, and warns
    /// only of the samples still held after them.
    #[cfg(unix)]
    #[test]
    fn a_failed_poll_forwards_what_resolves_before_the_end() {
        let malformed = malformed_announcement();
        let mut received = Vec::new();
        let log = logged(|| {
            received = forward_while(
                vec![Ok(Polled::Events(vec![trade(1)])), Err(malformed.clone())],
                Some,
                &AtomicBool::new(false),
                1,
                || (),
            );
        });
        assert_eq!(
            received,
            vec![Ok(trade(1)), Err(StreamEnd::Failed(malformed))]
        );
        assert!(
            log.contains("WARN") && log.contains("stranded=1"),
            "only the held sample is warned of: {log:?}"
        );
    }

    #[cfg(unix)]
    #[test]
    fn the_live_stream_carries_events_only() {
        let received = forward(
            vec![
                Ok(Polled::Events(vec![session_closing_event()])),
                Ok(Polled::Closed { stranded: 0 }),
            ],
            Result::ok,
        );
        assert_eq!(received, vec![session_closing_event()]);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_closed_after_session_closing_ends_without_an_error() {
        let (yielded, stream, seen) =
            query_stream_fed(vec![Ok(session_closing_event()), Err(StreamEnd::Closed)]).await;
        assert!(matches!(yielded.as_slice(), [Ok(MarketEvent::Control(_))]));

        drop(stream);
        assert_eq!(first_request(&seen).await, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_closed_without_session_closing_ends_with_query_dropped() {
        let (yielded, stream, seen) = query_stream_fed(vec![Err(StreamEnd::Closed)]).await;
        assert!(matches!(
            yielded.as_slice(),
            [Err(ClientError::QueryDropped { query: 42 })]
        ));

        drop(stream);
        assert_eq!(first_request(&seen).await, None, "the daemon dropped it");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_whose_receive_fails_ends_with_the_failure_and_is_cancelled_on_drop() {
        let failure = TransportError::Receive("receive failed".to_string());
        let (yielded, stream, seen) =
            query_stream_fed(vec![Err(StreamEnd::Failed(failure.clone()))]).await;
        assert!(matches!(
            yielded.as_slice(),
            [Err(ClientError::Transport(Iceoryx2ClientError::Transport(e)))] if *e == failure
        ));

        drop(stream);
        assert_eq!(
            first_request(&seen).await,
            Some(Request::CancelQuery { query: 42 })
        );
    }

    #[cfg(unix)]
    #[test]
    fn attaching_to_a_reaped_query_reports_it_dropped() {
        let reaped = Iceoryx2ClientError::Transport(TransportError::ServiceNotFound(
            "p/v4/data/7".to_string(),
        ));
        assert!(matches!(
            attach_error(7, reaped),
            ClientError::QueryDropped { query: 7 }
        ));
        let being_removed =
            Iceoryx2ClientError::Transport(TransportError::StaleService("p/v4/data/7".to_string()));
        assert!(matches!(
            attach_error(7, being_removed),
            ClientError::QueryDropped { query: 7 }
        ));
        let other = Iceoryx2ClientError::Node("no shared memory".to_string());
        assert!(matches!(
            attach_error(7, other),
            ClientError::Transport(Iceoryx2ClientError::Node(_))
        ));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_attach_to_a_reaped_query_sends_no_cancel() {
        let (path, seen) = fake_uds_recording(vec![]);
        let control = handle_to(&path).await;
        let reaped = Iceoryx2ClientError::Transport(TransportError::ServiceNotFound(
            "p/v4/data/42".to_string(),
        ));

        let error = abandon_attach(&control, 42, reaped);

        assert!(matches!(error, ClientError::QueryDropped { query: 42 }));
        assert_eq!(first_request(&seen).await, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_attach_that_fails_otherwise_cancels_the_query() {
        let (path, seen) = fake_uds_recording(vec![]);
        let control = handle_to(&path).await;
        let other = Iceoryx2ClientError::Node("no shared memory".to_string());

        let error = abandon_attach(&control, 42, other);

        assert!(matches!(
            error,
            ClientError::Transport(Iceoryx2ClientError::Node(_))
        ));
        assert_eq!(
            first_request(&seen).await,
            Some(Request::CancelQuery { query: 42 })
        );
    }

    /// A terminal `MarketEvent::Control(SessionClosing)`, built with the same
    /// field shape as the crate's other `SessionClosing` construction sites
    /// (see e.g. `datamancer-transport-iceoryx2/src/payload.rs`).
    #[cfg(unix)]
    fn session_closing_event() -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::SessionClosing,
        })
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_a_query_stream_still_in_flight_cancels_it() {
        let (path, seen) = fake_uds_recording(vec![]);
        let control = handle_to(&path).await;
        let (stream, _tx) = query_stream_for_tests(control, QueryState::InFlight);

        drop(stream);

        assert_eq!(
            first_request(&seen).await,
            Some(Request::CancelQuery { query: 42 })
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_stream_that_yielded_session_closing_sends_nothing_on_drop() {
        use futures::StreamExt as _;

        let (path, seen) = fake_uds_recording(vec![]);
        let control = handle_to(&path).await;
        let (mut stream, tx) = query_stream_for_tests(control, QueryState::InFlight);

        tx.send(Ok(session_closing_event())).await.expect("send");
        let event = stream.next().await.expect("the terminal control");
        assert!(matches!(event, Ok(MarketEvent::Control(_))));

        drop(stream);
        assert_eq!(
            first_request(&seen).await,
            None,
            "a delivered query was already reaped; cancelling it would only log noise"
        );
    }

    #[cfg(unix)]
    fn client_for_tests(control: ControlHandle, stop: Arc<AtomicBool>) -> super::Iceoryx2Client {
        super::Iceoryx2Client {
            control,
            stop,
            poll_interval: std::time::Duration::from_millis(10),
            event_buffer: 16,
            closed: false,
        }
    }

    /// The control connection lives in a task, so dropping the client leaves
    /// the socket open while a `QueryStream` holds a handle clone: the end of
    /// the session has to be asked for.
    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_a_client_without_close_tears_the_session_down() {
        let (path, seen) = fake_uds_recording(vec![]);
        let control = handle_to(&path).await;
        let stop = Arc::new(AtomicBool::new(false));
        // A live query stream keeps a clone of the control handle alive past
        // the client's drop, so no EOF ends the session.
        let (_query, _tx) = query_stream_for_tests(control.clone(), QueryState::Delivered);

        drop(client_for_tests(control, Arc::clone(&stop)));

        for _ in 0..50 {
            if !seen.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let lines = seen.lock().unwrap().clone();
        let sent = request_in(lines.first().expect("a close was sent"));
        assert_eq!(sent, Request::Close);
        assert!(
            stop.load(Ordering::Relaxed),
            "the drop must also stop the local poll task"
        );
    }

    /// `close()` owns the teardown; the `Drop` that runs when it returns must
    /// not send a second `close`.
    #[cfg(unix)]
    #[tokio::test]
    async fn close_does_not_also_fire_a_drop_close() {
        use crate::client::Client as _;

        let (path, seen) = fake_uds_recording(vec![Reply::ok()]);
        let control = handle_to(&path).await;
        let stop = Arc::new(AtomicBool::new(false));
        let client = client_for_tests(control, stop);

        client.close().await.expect("close");

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        let lines = seen.lock().unwrap().clone();
        assert_eq!(lines.len(), 1, "expected exactly one close: {lines:?}");
    }

    /// What the test's thread logs, as text.
    #[cfg(unix)]
    #[derive(Clone, Default)]
    struct Logged(Arc<Mutex<Vec<u8>>>);

    #[cfg(unix)]
    impl std::io::Write for Logged {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Run `f` and return what it logged on this thread.
    #[cfg(unix)]
    fn logged(f: impl FnOnce()) -> String {
        // With one dispatcher alive, tracing judges a callsite by the thread
        // that first reaches it; a second makes every callsite ask each.
        static SECOND: std::sync::OnceLock<tracing::Dispatch> = std::sync::OnceLock::new();
        SECOND.get_or_init(|| tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()));
        let buffer = Logged::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, f);
        let bytes = buffer.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    /// A sink on a service named after `test` and a subscriber to it, with
    /// `events` sent on the sink's data service directly, so no symbol among
    /// them is announced. The subscriber has polled and holds them; the
    /// returned publisher sent them.
    #[cfg(unix)]
    fn subscriber_of_unannounced(
        node: &::iceoryx2::prelude::Node<::iceoryx2::prelude::ipc_threadsafe::Service>,
        test: &str,
        events: &[MarketEvent],
    ) -> (
        datamancer_transport_iceoryx2::Iceoryx2DataSink,
        ::iceoryx2::port::publisher::Publisher<
            ::iceoryx2::prelude::ipc_threadsafe::Service,
            datamancer_transport_iceoryx2::DataPayload,
            (),
        >,
        datamancer_transport_iceoryx2::DataSubscriber,
    ) {
        use datamancer_transport_iceoryx2::{
            DataPayload, DataServiceName, DataSubscriber, Iceoryx2DataSink, ServicePrefix,
            SymbolTable, to_pod,
        };

        let prefix = ServicePrefix::new(test)
            .unwrap()
            .boot_scoped(std::time::SystemTime::UNIX_EPOCH, std::process::id())
            .unwrap();
        let sink = Iceoryx2DataSink::new(node, DataServiceName::new(&prefix, 1)).unwrap();
        let mut subscriber = DataSubscriber::open(node, sink.data_service_name()).unwrap();
        let publisher = node
            .service_builder(
                &sink
                    .data_service_name()
                    .to_string()
                    .as_str()
                    .try_into()
                    .unwrap(),
            )
            .publish_subscribe::<DataPayload>()
            .open()
            .unwrap()
            .publisher_builder()
            .create()
            .unwrap();
        let mut table = SymbolTable::new();
        for event in events {
            publisher
                .loan_uninit()
                .unwrap()
                .write_payload(to_pod(event, &mut table).unwrap())
                .send()
                .unwrap();
        }
        assert_eq!(
            subscriber.poll().unwrap(),
            datamancer_transport_iceoryx2::Polled::Events(Vec::new())
        );
        (sink, publisher, subscriber)
    }

    /// Forward what `subscriber` polls, the control connection closed or
    /// not; return what that logged and forwarded.
    #[cfg(unix)]
    fn logged_forwarding(
        mut subscriber: datamancer_transport_iceoryx2::DataSubscriber,
        control_closed: bool,
    ) -> (String, Vec<Forwarded>) {
        let mut forwarded = Vec::new();
        let log = logged(|| {
            forwarded = forward_feed(
                &mut subscriber,
                Some,
                &AtomicBool::new(false),
                &AtomicBool::new(control_closed),
            );
        });
        (log, forwarded)
    }

    /// A killed daemon never closes its service, so the stream ends on the
    /// control connection; a sample still held then is warned of, with the
    /// count, and no gap tells it. No sink sends an unannounced sample, so the test sends one on
    /// the sink's service directly.
    #[cfg(unix)]
    #[test]
    #[ignore = "needs the iceoryx2 runtime"]
    fn a_stream_ended_by_the_control_connection_warns_of_held_samples() {
        let node = ::iceoryx2::prelude::NodeBuilder::new()
            .create::<::iceoryx2::prelude::ipc_threadsafe::Service>()
            .unwrap();
        let (_sink, _publisher, subscriber) =
            subscriber_of_unannounced(&node, "held-at-control-close", &[trade(0)]);
        assert_eq!(subscriber.held_len(), 1, "the sample was not held");

        let (log, forwarded) = logged_forwarding(subscriber, true);
        assert!(
            log.contains("WARN") && log.contains("stranded=1"),
            "no warn of the held sample: {log:?}"
        );
        assert!(
            matches!(forwarded.as_slice(), [Err(StreamEnd::ControlClosed)]),
            "only the end, no gap: {forwarded:?}"
        );
    }

    /// The count takes in a `SessionClosing` held behind an unannounced
    /// sample, so the warn does not call all it counts samples awaiting an
    /// announcement.
    #[cfg(unix)]
    #[test]
    #[ignore = "needs the iceoryx2 runtime"]
    fn the_stranded_warning_says_what_it_counts() {
        let node = ::iceoryx2::prelude::NodeBuilder::new()
            .create::<::iceoryx2::prelude::ipc_threadsafe::Service>()
            .unwrap();
        let (sink, publisher, subscriber) = subscriber_of_unannounced(
            &node,
            "held-terminal-control",
            &[trade(0), session_closing_event()],
        );
        drop((sink, publisher));

        let (log, forwarded) = logged_forwarding(subscriber, false);
        assert!(log.contains("stranded=2"), "both are counted: {log:?}");
        assert!(
            matches!(forwarded.as_slice(), [Err(StreamEnd::Closed)]),
            "only the end, no gap: {forwarded:?}"
        );
        assert!(
            log.contains("awaiting a symbol announcement or queued behind one"),
            "the warn does not say what it counts: {log:?}"
        );
    }

    /// Once the control connection has closed, what is already in shared
    /// memory is forwarded, and the first empty poll ends the stream.
    #[cfg(unix)]
    #[test]
    fn forwarding_ends_at_the_first_empty_poll_once_the_control_connection_closed() {
        let received = forward_while(
            vec![
                Ok(Polled::Events(vec![session_closing_event()])),
                Ok(Polled::Events(Vec::new())),
            ],
            Some,
            &AtomicBool::new(true),
            0,
            || (),
        );
        assert_eq!(
            received,
            vec![Ok(session_closing_event()), Err(StreamEnd::ControlClosed)]
        );
    }

    /// A poll that began before the connection closed does not end the
    /// stream by coming back empty: what was published between that poll and
    /// the close is still forwarded.
    #[cfg(unix)]
    #[test]
    fn an_empty_poll_begun_before_the_close_does_not_end_the_stream() {
        let closed = AtomicBool::new(false);
        let received = forward_while(
            vec![
                Ok(Polled::Events(Vec::new())),
                Ok(Polled::Events(vec![session_closing_event()])),
                Ok(Polled::Events(Vec::new())),
            ],
            Some,
            &closed,
            0,
            // The connection closes while the first poll is under way.
            || closed.store(true, Ordering::Relaxed),
        );
        assert_eq!(
            received,
            vec![Ok(session_closing_event()), Err(StreamEnd::ControlClosed)]
        );
    }

    /// Whether `handle`'s control connection is seen closed within a second.
    #[cfg(unix)]
    async fn seen_closed(handle: &ControlHandle) -> bool {
        for _ in 0..100 {
            if handle.closed.load(Ordering::Relaxed) {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        false
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn the_control_task_sees_the_daemon_hang_up_while_no_request_is_in_flight() {
        // No replies scripted: the fake accepts and hangs up.
        let path = fake_uds(vec![]);
        let handle = handle_to(&path).await;
        assert!(seen_closed(&handle).await);
        let err = handle.request(&Request::ListQueries).await.unwrap_err();
        assert!(matches!(err, Iceoryx2ClientError::Protocol(_)), "{err:?}");
    }

    /// A fake daemon that accepts, writes `lines` and hangs up.
    #[cfg(unix)]
    fn fake_uds_hanging_up_after(lines: &'static str) -> std::path::PathBuf {
        let (path, listener) = listening();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            stream.write_all(lines.as_bytes()).await.unwrap();
        });
        path
    }

    /// A caller refused by a connection the daemon closed at its shutdown
    /// hears that; one refused by any other hang-up does not.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_request_after_closing_says_the_daemon_is_shutting_down() {
        for (lines, shutting_down) in [("{\"push\":\"closing\"}\n", true), ("", false)] {
            let path = fake_uds_hanging_up_after(lines);
            let handle = handle_to(&path).await;
            assert!(seen_closed(&handle).await);
            let err = handle.request(&Request::ListQueries).await.unwrap_err();
            assert!(matches!(err, Iceoryx2ClientError::Protocol(_)), "{err:?}");
            let text = err.to_string();
            assert_eq!(text.contains("shutting down"), shutting_down, "{text}");
        }
    }

    /// A caller already waiting when the daemon says it is closing and hangs
    /// up hears why too.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_request_in_flight_at_a_shutdown_says_the_daemon_is_shutting_down() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            let mut lines = BufReader::new(read).lines();
            lines.next_line().await.unwrap().expect("the request");
            write.write_all(b"{\"push\":\"closing\"}\n").await.unwrap();
        });
        let handle = handle_to(&path).await;
        let err = handle.request(&Request::ListQueries).await.unwrap_err();
        assert!(matches!(err, Iceoryx2ClientError::Protocol(_)), "{err:?}");
        assert!(err.to_string().contains("shutting down"), "{err}");
    }

    /// A `closing` that arrives ahead of the reply to a connection's first
    /// request is not taken for that reply, and is remembered.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_closing_ahead_of_the_first_reply_is_kept_and_not_taken_for_it() {
        let path = fake_uds_hanging_up_after(
            "{\"push\":\"closing\"}\n{\"push\":\"later-kind\"}\n{\"ok\":true,\"service\":\"svc\"}\n",
        );
        let mut conn = ControlConn::connect(&path).await.unwrap();
        // Read without a write, which could find the fake gone.
        let reply = conn.read_reply().await.expect("the reply");
        assert_eq!(reply.service(), Some("svc"));

        let handle = ControlHandle::spawn(conn);
        assert!(seen_closed(&handle).await);
        let err = handle.request(&Request::ListQueries).await.unwrap_err();
        assert!(err.to_string().contains("shutting down"), "{err}");
    }

    /// A fake daemon that accepts, writes `unasked` at once, then answers
    /// every request line with `ok` until the returned sender drops.
    #[cfg(unix)]
    fn fake_uds_held(
        unasked: &'static str,
    ) -> (std::path::PathBuf, tokio::sync::oneshot::Sender<()>) {
        let (path, listener) = listening();
        let (hold, mut released) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let (read, mut write) = stream.into_split();
            write.write_all(unasked.as_bytes()).await.unwrap();
            let mut lines = BufReader::new(read).lines();
            loop {
                tokio::select! {
                    _ = &mut released => return,
                    line = lines.next_line() => {
                        let Ok(Some(line)) = line else { return };
                        let reply = echoing(&line, Reply::ok());
                        write.write_all(format!("{reply}\n").as_bytes()).await.unwrap();
                    }
                }
            }
        });
        (path, hold)
    }

    /// Pushes, and a reply to an id nobody sent, arriving before and between
    /// two requests answered in reverse, reach neither caller as its reply.
    #[cfg(unix)]
    #[tokio::test]
    async fn an_unasked_line_is_never_taken_for_a_reply() {
        let mut held = None::<String>;
        let path = fake_uds_answering(
            "{\"push\":\"closing\"}\n{\"ok\":false,\"id\":999,\"code\":\"internal\"}\n",
            move |nth, line| {
                if nth == 0 {
                    // Keep the first request; answer it after the second.
                    held = Some(line.to_string());
                    return vec![r#"{"push":"later-kind"}"#.to_string()];
                }
                let first = held.take().expect("first request");
                vec![
                    echoing(line, welcome("second")),
                    r#"{"push":"closing"}"#.to_string(),
                    echoing(&first, welcome("first")),
                ]
            },
        );
        let handle = handle_to(&path).await;
        let (first, second) = both(
            &handle,
            &Request::ListQueries,
            &Request::ListClients,
            "each request is answered",
        )
        .await;
        assert_eq!(first.service.as_deref(), Some("first"));
        assert_eq!(second.service.as_deref(), Some("second"));
        assert!(!handle.closed.load(Ordering::Relaxed));
    }

    /// The replies to `first` and `second`, queued in that order before
    /// either is sent; panics with `expected` when they take too long.
    #[cfg(unix)]
    async fn both(
        handle: &ControlHandle,
        first: &Request,
        second: &Request,
        expected: &str,
    ) -> (Reply, Reply) {
        let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(handle.request(first), handle.request(second))
        })
        .await
        .expect(expected);
        (first.unwrap(), second.unwrap())
    }

    /// The reply to a request nobody waits on is dropped, and the next
    /// caller gets its own.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_reply_nobody_awaits_is_discarded() {
        let path = fake_uds_answering("", |nth, line| {
            vec![echoing(line, welcome(format!("answer-{nth}")))]
        });
        let handle = handle_to(&path).await;
        handle.fire(Request::CancelQuery { query: 1 });
        let reply = handle.request(&Request::ListQueries).await.unwrap();
        assert_eq!(reply.service.as_deref(), Some("answer-1"));
    }

    /// A caller that gives up once its request is sent leaves its reply to
    /// nobody: the late reply is dropped, and the next caller gets its own.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_late_reply_to_a_caller_that_gave_up_is_discarded() {
        let held = Arc::new(Mutex::new(None::<String>));
        let sent = Arc::clone(&held);
        let path = fake_uds_answering("", move |nth, line| {
            if nth == 0 {
                *held.lock().unwrap() = Some(line.to_string());
                return Vec::new();
            }
            let first = held.lock().unwrap().take().expect("first request");
            vec![
                echoing(&first, welcome("late")),
                echoing(line, welcome("own")),
            ]
        });
        let handle = handle_to(&path).await;
        let arrived = async {
            while sent.lock().unwrap().is_none() {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                reply = handle.request(&Request::ListQueries) => panic!("answered: {reply:?}"),
                () = arrived => {}
            }
        })
        .await
        .expect("the first request is sent");

        let next = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            handle.request(&Request::ListClients),
        )
        .await
        .expect("the next request is answered")
        .unwrap();
        assert_eq!(next.service.as_deref(), Some("own"));
        assert!(!handle.closed.load(Ordering::Relaxed));
    }

    /// A daemon that closes while a request is partly written fails that
    /// request and the one queued behind it, and neither is left waiting.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_close_while_a_request_is_being_written_fails_every_caller() {
        use tokio::io::AsyncReadExt as _;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let fake = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Take the start of the first request, then hang up.
            let mut start = [0u8; 1024];
            stream.read_exact(&mut start).await.unwrap();
            assert!(!start.contains(&b'\n'), "the whole request was sent");
        });
        let handle = handle_to(&path).await;
        let large = Request::Hello {
            client: "c".repeat(1024 * 1024),
        };
        let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                handle.request(&large),
                handle.request(&Request::ListQueries)
            )
        })
        .await
        .expect("no caller is left waiting");
        fake.await.unwrap();
        for result in [first, second] {
            assert!(
                matches!(result, Err(Iceoryx2ClientError::Protocol(_))),
                "{result:?}"
            );
        }
        assert!(handle.closed.load(Ordering::Relaxed));
    }

    /// A line that names no request is dropped with a warning that quotes
    /// none of it, and the caller waiting beside it still waits.
    #[cfg(unix)]
    #[test]
    fn a_line_that_names_no_request_is_warned_of_without_its_contents() {
        let mut state = super::ControlState::new(Arc::default());
        let (reply, mut waiting) = tokio::sync::oneshot::channel();
        state.take(super::ControlCmd::Request {
            request: Request::ListQueries,
            reply,
        });
        let refusal = Reply::refused(Refusal::new(
            Code::BadRequest,
            Verdict::Refused,
            "hidden-detail",
        ));
        let log = logged(|| {
            state.route(&serde_json::to_string(&refusal).unwrap());
            state.route(r#"{"hidden-detail":true}"#);
            // A push names no request either, and is no reply gone astray.
            state.route(r#"{"push":"closing"}"#);
        });
        assert_eq!(log.matches("WARN").count(), 2, "{log:?}");
        assert!(log.contains("BadRequest"), "{log:?}");
        assert!(!log.contains("hidden-detail"), "{log:?}");
        assert!(waiting.try_recv().is_err());
        assert_eq!(state.pending.len(), 1);
    }

    /// A reply that does not decode fails the request it answers and leaves
    /// the connection, and every other request, as they were.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_reply_that_does_not_decode_fails_only_its_own_request() {
        let mut held = None::<String>;
        let path = fake_uds_answering("", move |nth, line| {
            if nth == 0 {
                held = Some(line.to_string());
                return Vec::new();
            }
            let first = held.take().expect("first request");
            // The unreadable reply answers the second, while both wait.
            let id = id_of(line).expect("id");
            vec![
                format!(r#"{{"ok":true,"id":{id},"scope":"live_backfill"}}"#),
                echoing(&first, Reply::ok()),
            ]
        });
        let handle = handle_to(&path).await;
        let (first, second) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(
                handle.request(&Request::ListQueries),
                handle.request(&Request::ListClients)
            )
        })
        .await
        .expect("each request is answered");
        assert!(first.unwrap().ok);
        let err = second.unwrap_err();
        assert!(matches!(err, Iceoryx2ClientError::Codec(_)), "{err:?}");
        assert!(!handle.closed.load(Ordering::Relaxed));
    }

    /// Two requests are on the wire together: the second is sent while the
    /// first is unanswered.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_second_request_is_sent_while_the_first_waits() {
        let mut held = None::<String>;
        let path = fake_uds_answering("", move |nth, line| {
            if nth == 0 {
                held = Some(line.to_string());
                return Vec::new();
            }
            let first = held.take().expect("first request");
            vec![echoing(line, Reply::ok()), echoing(&first, Reply::ok())]
        });
        let handle = handle_to(&path).await;
        let (first, second) = both(
            &handle,
            &Request::ListQueries,
            &Request::ListClients,
            "the second request was held behind the first",
        )
        .await;
        assert!(first.ok && second.ok);
    }

    /// A daemon that takes the next request only once its reply is written
    /// gets that reply read while the next request is still being written,
    /// though neither fits the socket's buffer.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_reply_is_read_while_a_request_is_being_written() {
        const LARGE: usize = 1024 * 1024;
        let path = fake_uds_answering("", |_, line| {
            vec![echoing(line, welcome("x".repeat(LARGE)))]
        });
        let handle = handle_to(&path).await;
        let large = Request::Hello {
            client: "c".repeat(LARGE),
        };
        let (first, second) = both(
            &handle,
            &Request::ListQueries,
            &large,
            "the reply and the request waited on each other",
        )
        .await;
        assert!(first.ok && second.ok);
    }

    /// A daemon that dies while a request is in flight is seen closed, as one
    /// that dies between requests is.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_daemon_that_dies_mid_request_is_seen_closed() {
        let (path, listener) = listening();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            // Take the request, then hang up without answering.
            let _ = BufReader::new(stream).lines().next_line().await.unwrap();
        });
        let handle = handle_to(&path).await;
        let err = handle.request(&Request::ListQueries).await.unwrap_err();
        assert!(matches!(err, Iceoryx2ClientError::Protocol(_)), "{err:?}");
        assert!(seen_closed(&handle).await);
    }

    /// A request already queued when the control task sees the daemon gone
    /// is answered with an error, not left waiting.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_request_queued_when_the_daemon_is_seen_gone_gets_an_error() {
        // No replies scripted: the fake accepts and hangs up.
        let path = fake_uds(vec![]);
        let conn = ControlConn::connect(&path).await.unwrap();
        // The hang-up is in the socket before the control task first runs.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let handle = ControlHandle::spawn(conn);
        // Queued at this call's first poll, before the task has run.
        let answered = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            handle.request(&Request::ListQueries),
        )
        .await
        .expect("the queued request is answered");
        let err = answered.unwrap_err();
        assert!(matches!(err, Iceoryx2ClientError::Protocol(_)), "{err:?}");
        assert!(handle.closed.load(Ordering::Relaxed));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_daemon_that_is_silent_but_connected_is_not_seen_as_closed() {
        let (path, _hold) = fake_uds_held("");
        let handle = handle_to(&path).await;
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        assert!(!handle.closed.load(Ordering::Relaxed));
        assert!(handle.request(&Request::ListQueries).await.unwrap().ok);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_line_the_daemon_sends_unasked_is_skipped() {
        let (path, _hold) = fake_uds_held("{\"unasked\":true}\n");
        let handle = handle_to(&path).await;
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!handle.closed.load(Ordering::Relaxed));
        assert!(handle.request(&Request::ListQueries).await.unwrap().ok);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_ended_by_the_control_connection_closing_is_dropped_and_sends_no_cancel() {
        let (yielded, stream, seen) = query_stream_fed(vec![Err(StreamEnd::ControlClosed)]).await;
        assert!(
            matches!(yielded.as_slice(), [Err(ClientError::QueryDropped { .. })]),
            "{yielded:?}"
        );
        drop(stream);
        assert_eq!(first_request(&seen).await, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_whose_terminal_event_arrived_ends_cleanly_when_the_control_connection_closes()
    {
        let (yielded, _stream, _seen) = query_stream_fed(vec![
            Ok(session_closing_event()),
            Err(StreamEnd::ControlClosed),
        ])
        .await;
        assert!(matches!(yielded.as_slice(), [Ok(_)]), "{yielded:?}");
    }

    /// A `connect` whose attach fails closes the control connection before
    /// it returns, so the daemon sees the just-opened client's connection end
    /// even if the caller never drives its runtime again.
    #[cfg(unix)]
    #[test]
    #[ignore = "needs the iceoryx2 runtime"]
    fn a_failed_attach_closes_the_control_connection_before_connect_returns() {
        use super::{Iceoryx2Client, Iceoryx2Config};
        use crate::client::Client as _;
        use std::io::{BufRead as _, Read as _, Write as _};

        let dir = tempfile::tempdir().unwrap().keep();
        let path = dir.join("control.sock");
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        // Well-formed, and served by no publisher.
        let service = format!(
            "datamancerd/v4/data/{}",
            u64::from(std::process::id()) << 20
        );
        let (seen_tx, seen_rx) = std::sync::mpsc::channel();
        let fake = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = std::io::BufReader::new(stream.try_clone().unwrap());
            let mut request = String::new();
            reader.read_line(&mut request).unwrap();
            let mut buf = serde_json::to_vec(&welcome(service)).unwrap();
            buf.push(b'\n');
            (&stream).write_all(&buf).unwrap();
            stream
                .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                .unwrap();
            let mut rest = [0u8; 64];
            seen_tx.send(reader.read(&mut rest)).unwrap();
        });

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let connected = runtime.block_on(Iceoryx2Client::connect(Iceoryx2Config {
            control_socket: path,
            client_name: "unserved".to_string(),
            poll_interval: std::time::Duration::from_millis(1),
            event_buffer: 4,
        }));
        assert!(connected.is_err(), "no publisher serves the service");

        // The runtime is alive and not driven again.
        let seen = seen_rx.recv().unwrap();
        fake.join().unwrap();
        drop(runtime);
        assert!(
            matches!(seen, Ok(0)),
            "the fake daemon saw no end-of-file: {seen:?}"
        );
    }

    /// Requests sent from other tasks while the control task sees the
    /// hang-up are every one of them answered with an error; none waits.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 6)]
    async fn requests_racing_the_daemons_hang_up_are_all_answered() {
        for round in 0..3000u32 {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("control.sock");
            let listener = UnixListener::bind(&path).unwrap();
            let fake = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                for _ in 0..(round % 5) {
                    tokio::task::yield_now().await;
                }
                drop(stream);
            });
            let handle = handle_to(&path).await;
            let mut tasks = Vec::new();
            for i in 0..12u32 {
                let handle = handle.clone();
                tasks.push(tokio::spawn(async move {
                    for _ in 0..(i % 4) {
                        tokio::task::yield_now().await;
                    }
                    let mut errors = 0;
                    for _ in 0..4 {
                        if handle.request(&Request::ListQueries).await.is_err() {
                            errors += 1;
                        }
                    }
                    errors
                }));
            }
            for task in tasks {
                let errors = tokio::time::timeout(std::time::Duration::from_secs(5), task)
                    .await
                    .unwrap_or_else(|_| panic!("round {round}: a request was left waiting"))
                    .unwrap();
                assert_eq!(errors, 4, "round {round}");
            }
            fake.await.unwrap();
            assert!(handle.closed.load(Ordering::Relaxed), "round {round}");
        }
    }

    /// The one instrument the fake daemon of `closed_connection_run` trades.
    #[cfg(unix)]
    fn fake_instrument() -> datamancer_core::Instrument {
        datamancer_core::Instrument::from_static(
            datamancer_core::ProviderId::from_static("fake"),
            "AAPL",
        )
    }

    /// A trade of `fake_instrument`, stamped `seq` in every ordering field.
    #[cfg(unix)]
    fn trade(seq: u64) -> MarketEvent {
        let ts = i64::try_from(seq).unwrap();
        MarketEvent::Trade(datamancer_core::Trade {
            instrument: fake_instrument(),
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(ts),
            seq: Seq(seq),
            price: datamancer_core::Price(100),
            size: datamancer_core::Quantity::from_raw(1),
        })
    }

    /// The fake daemon of `closed_connection_run`: answers the `hello`
    /// with `live`'s service and the query with `query`'s, publishes `count`
    /// trades on each, and hangs up. The publishers live on with the caller.
    #[cfg(unix)]
    async fn open_publish_then_hang_up(
        listener: UnixListener,
        live: Arc<datamancer_transport_iceoryx2::Iceoryx2DataSink>,
        query: Arc<datamancer_transport_iceoryx2::Iceoryx2DataSink>,
        count: u64,
    ) {
        use datamancer_core::{EventSink as _, PublishOutcome};

        let (stream, _) = listener.accept().await.unwrap();
        let (read, mut write) = stream.into_split();
        let mut lines = BufReader::new(read).lines();
        let request = lines.next_line().await.unwrap().unwrap();
        let reply = echoing(&request, welcome(live.data_service_name().to_string()));
        write
            .write_all(format!("{reply}\n").as_bytes())
            .await
            .unwrap();
        let request = lines.next_line().await.unwrap().unwrap();
        let reply = echoing(
            &request,
            Reply::from_query(7, query.data_service_name().to_string()),
        );
        write
            .write_all(format!("{reply}\n").as_bytes())
            .await
            .unwrap();
        assert!(
            query
                .wait_for_subscriber(std::time::Duration::from_secs(5))
                .await
        );
        for seq in 0..count {
            assert!(matches!(
                live.publish(trade(seq)).await,
                PublishOutcome::Delivered
            ));
            assert!(matches!(
                query.publish(trade(seq)).await,
                PublishOutcome::Delivered
            ));
        }
    }

    /// On the real transport: a fake daemon opens a client and a query,
    /// publishes `count` trades on each and hangs up with both publishers
    /// still alive (a killed daemon's stay counted the same way). Returns the
    /// live seqs, the query's items, and the next request's outcome.
    #[cfg(unix)]
    async fn closed_connection_run(
        tag: &str,
        count: u64,
        event_buffer: usize,
        read_after: std::time::Duration,
    ) -> (
        Vec<u64>,
        Vec<Result<u64, String>>,
        Result<(), ClientError<Iceoryx2ClientError>>,
    ) {
        use super::{Iceoryx2Client, Iceoryx2Config};
        use crate::client::Client as _;
        use datamancer_core::EventKind;
        use datamancer_transport_iceoryx2::{DataServiceName, Iceoryx2DataSink, ServicePrefix};
        use futures::StreamExt as _;
        use iceoryx2::prelude::{NodeBuilder, ipc_threadsafe};

        let node = NodeBuilder::new()
            .create::<ipc_threadsafe::Service>()
            .unwrap();
        let prefix = ServicePrefix::new(tag)
            .unwrap()
            .boot_scoped(std::time::SystemTime::UNIX_EPOCH, std::process::id())
            .unwrap();
        let live =
            Arc::new(Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, 1)).unwrap());
        let query =
            Arc::new(Iceoryx2DataSink::new(&node, DataServiceName::new(&prefix, 2)).unwrap());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("control.sock");
        let listener = UnixListener::bind(&path).unwrap();
        let fake = tokio::spawn(open_publish_then_hang_up(
            listener,
            Arc::clone(&live),
            Arc::clone(&query),
            count,
        ));

        let (mut client, mut events) = Iceoryx2Client::connect(Iceoryx2Config {
            control_socket: path,
            client_name: "reader".to_string(),
            poll_interval: std::time::Duration::from_millis(1),
            event_buffer,
        })
        .await
        .expect("connect");
        let spec = crate::spec::QuerySpec::new(
            fake_instrument(),
            EventKind::Trade,
            Timestamp(0),
            Timestamp(1_000),
        );
        let (_id, mut queried) = client.query(&spec).await.expect("query");

        let reading = async {
            let mut live_seqs = Vec::new();
            let mut query_items = Vec::new();
            let (mut live_done, mut query_done) = (false, false);
            while !(live_done && query_done) {
                tokio::select! {
                    ev = events.next(), if !live_done => match ev {
                        Some(MarketEvent::Trade(t)) => live_seqs.push(t.seq.0),
                        Some(_) => {}
                        None => live_done = true,
                    },
                    item = queried.next(), if !query_done => match item {
                        Some(Ok(MarketEvent::Trade(t))) => query_items.push(Ok(t.seq.0)),
                        Some(Ok(_)) => {}
                        Some(Err(e)) => query_items.push(Err(e.to_string())),
                        None => query_done = true,
                    },
                }
            }
            (live_seqs, query_items)
        };
        let (live_seqs, query_items) = if read_after.is_zero() {
            let (read, faked) = tokio::join!(
                tokio::time::timeout(std::time::Duration::from_secs(20), reading),
                fake
            );
            faked.unwrap();
            read.expect("both streams end once the connection has closed")
        } else {
            fake.await.unwrap();
            tokio::time::sleep(read_after).await;
            tokio::time::timeout(std::time::Duration::from_secs(20), reading)
                .await
                .expect("both streams end once the connection has closed")
        };
        let next = client.snapshot().await.map(|_| ());
        drop((live, query, node));
        (live_seqs, query_items, next)
    }

    /// When the control connection closes, the event stream and a query
    /// stream both deliver all that was published and then end, the query
    /// with `QueryDropped`; the next request fails.
    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore = "needs the iceoryx2 runtime"]
    async fn a_closed_connection_delivers_all_then_ends_both_streams() {
        for (round, (count, buffer, wait_ms)) in [
            (500u64, 4usize, 0u64),
            (500, 1, 0),
            (20, 1, 300),
            (20, 256, 300),
            (1, 1, 0),
            (0, 1, 0),
            (31, 1, 100),
        ]
        .into_iter()
        .cycle()
        .take(28)
        .enumerate()
        {
            let (live, query, next) = closed_connection_run(
                &format!("closed-{round}"),
                count,
                buffer,
                std::time::Duration::from_millis(wait_ms),
            )
            .await;
            let all: Vec<u64> = (0..count).collect();
            assert_eq!(
                live, all,
                "round {round}: the live stream lost or repeated events"
            );
            let mut expected: Vec<Result<u64, String>> = all.iter().copied().map(Ok).collect();
            expected.push(Err(
                "the daemon dropped query 7 before delivering all of it".to_string(),
            ));
            assert_eq!(query, expected, "round {round}: the query stream");
            assert!(
                matches!(next, Err(ClientError::Transport(_))),
                "round {round}: the next request: {next:?}"
            );
        }
    }

    /// A daemon on a thread of its own: it takes `requests` lines, then, once
    /// told to, writes `lines` and closes.
    #[cfg(unix)]
    struct ClosingDaemon {
        /// Told once the requests are taken.
        taken: tokio::sync::oneshot::Receiver<()>,
        go: std::sync::mpsc::Sender<()>,
        closed: std::sync::mpsc::Receiver<()>,
    }

    #[cfg(unix)]
    impl ClosingDaemon {
        /// Have it write its lines and close, holding this thread, and so a
        /// one-thread runtime with it, until it has.
        fn finish(self) {
            self.go.send(()).unwrap();
            self.closed.recv().unwrap();
        }
    }

    /// A [`ClosingDaemon`] and the connection to it.
    #[cfg(unix)]
    fn daemon_that_answers_and_closes(
        requests: usize,
        lines: &'static str,
    ) -> (ControlConn, ClosingDaemon) {
        use std::io::{BufRead as _, Write as _};
        let (ours, mut daemon) = std::os::unix::net::UnixStream::pair().unwrap();
        let (go, told) = std::sync::mpsc::channel::<()>();
        let (done, closed) = std::sync::mpsc::channel();
        let (all_taken, taken) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            let mut read = std::io::BufReader::new(daemon.try_clone().unwrap());
            for _ in 0..requests {
                read.read_line(&mut String::new()).unwrap();
            }
            all_taken.send(()).unwrap();
            told.recv().unwrap();
            daemon.write_all(lines.as_bytes()).unwrap();
            drop((read, daemon));
            done.send(()).unwrap();
        });
        (conn_over(ours), ClosingDaemon { taken, go, closed })
    }

    /// The control connection whose socket is `stream`.
    #[cfg(unix)]
    fn conn_over(stream: std::os::unix::net::UnixStream) -> ControlConn {
        stream.set_nonblocking(true).unwrap();
        let (read, write) = super::UnixStream::from_std(stream).unwrap().into_split();
        ControlConn {
            lines: super::ControlLines::new(read),
            write,
            closing: Arc::default(),
        }
    }

    /// A request that cannot be written, because the daemon announced its
    /// shutdown and closed, is failed with that shutdown named.
    ///
    /// The test holds its one-thread runtime while the daemon writes and
    /// closes, so the task's write finds the daemon gone before its read has
    /// been told of the line.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_request_after_an_announced_shutdown_names_it() {
        let (conn, daemon) = daemon_that_answers_and_closes(0, "{\"push\":\"closing\"}\n");
        let handle = ControlHandle::spawn(conn);
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        daemon.finish();
        let err = handle.request(&Request::Ping).await.unwrap_err();
        assert!(err.to_string().contains("shutting down"), "{err}");
    }

    /// A reply that arrived whole before the daemon closed reaches its caller,
    /// though another request then fails to be written.
    ///
    /// The test holds its one-thread runtime while the daemon writes and
    /// closes, so the task's write finds the daemon gone before its read has
    /// been told of the reply.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_reply_received_before_a_failed_write_reaches_its_caller() {
        let (conn, daemon) = daemon_that_answers_and_closes(1, "{\"ok\":true,\"id\":1}\n");
        let handle = ControlHandle::spawn(conn);
        let asking = handle.clone();
        let first = tokio::spawn(async move { asking.request(&Request::Ping).await });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        daemon.finish();
        handle.fire(Request::CancelQuery { query: 3 });
        let reply = first.await.unwrap();
        assert!(reply.is_ok(), "{reply:?}");
    }

    /// A failed write is handled the same on a runtime with I/O enabled and
    /// time not: a caller whose reply had arrived gets it, and the one whose
    /// request could not be written is told of the announced shutdown.
    #[cfg(unix)]
    #[test]
    fn a_failed_write_needs_no_timer() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (conn, mut daemon) = daemon_that_answers_and_closes(
                1,
                "{\"ok\":true,\"id\":1}\n{\"push\":\"closing\"}\n",
            );
            let handle = ControlHandle::spawn(conn);
            let asking = handle.clone();
            let first = tokio::spawn(async move { asking.request(&Request::Ping).await });
            (&mut daemon.taken).await.unwrap();
            daemon.finish();
            let err = handle.request(&Request::Ping).await.unwrap_err();
            assert!(err.to_string().contains("shutting down"), "{err}");
            let reply = first.await.unwrap();
            assert!(reply.is_ok(), "{reply:?}");
            assert!(handle.closed.load(Ordering::Relaxed));
        });
    }

    /// A line of which only a part has arrived when a write fails is not
    /// waited for, and is not taken for a reply; the whole line before it is.
    /// The daemon keeps the connection open, which holds no caller.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_write_takes_whole_lines_and_waits_for_no_more() {
        use std::io::Write as _;
        let (ours, mut daemon) = std::os::unix::net::UnixStream::pair().unwrap();
        ours.shutdown(std::net::Shutdown::Write).unwrap();
        let lines = conn_over(ours).lines;
        let mut state = super::ControlState::new(Arc::default());
        let (whole, mut answered) = tokio::sync::oneshot::channel();
        let (part, mut unanswered) = tokio::sync::oneshot::channel();
        state.pending.insert(RequestId::new(1), whole);
        state.pending.insert(RequestId::new(2), part);
        daemon
            .write_all(b"{\"ok\":true,\"id\":1}\n{\"ok\":tr")
            .unwrap();

        for line in lines.read_out() {
            state.route(&line);
        }

        assert!(answered.try_recv().unwrap().is_ok());
        assert!(unanswered.try_recv().is_err());
        assert!(state.pending.contains_key(&RequestId::new(2)));
        drop(daemon);
    }

    /// A daemon that keeps the connection open after a write to it failed
    /// holds no caller.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_write_to_a_daemon_that_never_closes_fails_its_caller() {
        let (ours, _daemon) = std::os::unix::net::UnixStream::pair().unwrap();
        // Every write on this side fails, and no end of the stream comes.
        ours.shutdown(std::net::Shutdown::Write).unwrap();
        let handle = ControlHandle::spawn(conn_over(ours));
        let answered = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            handle.request(&Request::Ping),
        )
        .await
        .expect("the caller is let go");
        let err = answered.unwrap_err();
        assert!(matches!(err, Iceoryx2ClientError::Protocol(_)), "{err:?}");
        assert!(seen_closed(&handle).await);
    }
}
