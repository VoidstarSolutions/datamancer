//! The same-host iceoryx2 client: bundles the three attaches a consumer
//! needs — the UDS control connection (newline-JSON `hello`/`subscribe`/…),
//! which is the client's session, the shared-memory data + announcement
//! subscriber, and (via the UDS `snapshot` op) diagnostics — behind one
//! [`Client`] handle. The transport crate's `DataSubscriber` and the
//! diagnostics-plane subscriber remain public as lower-level escape hatches.

use std::collections::{HashMap, VecDeque};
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
use futures::Stream;
// `::` prefix: this module is itself named `iceoryx2`, so the extern crate is
// named explicitly (bare paths here happen to resolve to the crate today, but
// only because this module contains no item named `iceoryx2`).
use ::iceoryx2::prelude::{NodeBuilder, ipc_threadsafe};
use tokio::io::AsyncWriteExt as _;
#[cfg(windows)]
use tokio::io::{ReadHalf, WriteHalf};
#[cfg(unix)]
use tokio::net::UnixStream;
#[cfg(unix)]
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
#[cfg(windows)]
use tokio::net::windows::named_pipe::NamedPipeClient;
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use zeroize::Zeroizing;

use crate::client::Client;
use crate::codes::{Code, Refusal, Verdict};
use crate::error::ClientError;
use crate::link::{LinkEnd, LinkReporter, LinkWatch};
use crate::pairs::{Met, Pair, Pairs, Says};
use crate::protocol::uds::{
    Push, Reply, Request, RequestFrame, RequestId, ServerLine, control_line,
};
use crate::reply_lines::ReplyLines;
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
    /// The control protocol was violated (unexpected shape).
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

/// What the daemon states in its reply to an accepted `hello`.
struct Welcome {
    /// The session's data service.
    service: DataServiceName,
    /// The daemon's version.
    version: String,
    figures: Figures,
}

/// The daemon's own figures for the connection.
#[derive(Debug, Clone, Copy)]
struct Figures {
    /// How often the daemon says it is alive.
    heartbeat: Duration,
    /// How long the daemon takes at most to answer a request.
    answer_within: Duration,
}

/// The longest a figure may be. It is far above any the daemon states, and
/// keeps sums of figures and clock readings from overflowing.
const LONGEST_FIGURE: Duration = Duration::from_hours(1);

impl Figures {
    /// How long the daemon may be silent before it is unresponsive.
    fn silence(self) -> Duration {
        self.heartbeat * LinkWatch::MISSED_BEATS
    }

    /// How long a call waits for its answer, counted from the call: past the
    /// daemon's own bound, so that a daemon still alive has usually answered,
    /// if only that it could not. The daemon counts its bound from taking the
    /// request, so one that had no room to take it at once can answer later.
    fn call(self) -> Duration {
        self.answer_within + self.silence()
    }
}

/// The figure `name` of a `hello` reply, which is neither zero nor over
/// [`LONGEST_FIGURE`].
fn figure(name: &str, stated: Option<u64>) -> Result<Duration, ClientError<Iceoryx2ClientError>> {
    let wrong = match stated.map(Duration::from_millis) {
        None => "missing",
        Some(Duration::ZERO) => "states a zero",
        Some(figure) if figure > LONGEST_FIGURE => "states too long a",
        Some(figure) => return Ok(figure),
    };
    Err(ClientError::Transport(Iceoryx2ClientError::Protocol(
        format!("hello reply {wrong} {name}"),
    )))
}

/// Read the reply to an accepted `hello`, once the daemon's version is one
/// this client talks to.
fn welcomed(reply: &Reply) -> Result<Welcome, ClientError<Iceoryx2ClientError>> {
    let missing = |what: &str| {
        ClientError::Transport(Iceoryx2ClientError::Protocol(format!(
            "hello reply missing {what}"
        )))
    };
    let daemon = reply.version().ok_or_else(|| missing("version"))?;
    check_version(daemon).map_err(ClientError::Transport)?;
    let service = reply.service().ok_or_else(|| missing("service name"))?;
    let service = service
        .parse()
        .map_err(|e| ClientError::Transport(Iceoryx2ClientError::Transport(e)))?;
    let heartbeat = figure("heartbeat_ms", reply.heartbeat_ms())?;
    let answer_within = figure("answer_within_ms", reply.answer_within_ms())?;
    Ok(Welcome {
        service,
        version: daemon.to_string(),
        figures: Figures {
            heartbeat,
            answer_within,
        },
    })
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

/// A query the daemon has opened and nobody has the stream of yet. Dropped so,
/// it cancels the query, which otherwise holds one of the daemon's few query
/// slots, and keeps paging the provider, until it finishes on its own.
struct OpenedQuery<'a> {
    control: &'a ControlHandle,
    query: QueryId,
    /// Whether the query is this value's to cancel.
    armed: bool,
}

impl OpenedQuery<'_> {
    /// Leave the query be: its stream has it, or the daemon dropped it.
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl Drop for OpenedQuery<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.control
                .fire(Request::CancelQuery { query: self.query });
        }
    }
}

/// Give up on a query whose attach failed, and say why: cancel it unless the
/// daemon already dropped it.
fn abandon_attach(
    opened: OpenedQuery<'_>,
    error: Iceoryx2ClientError,
) -> ClientError<Iceoryx2ClientError> {
    let error = attach_error(opened.query, error);
    if matches!(error, ClientError::QueryDropped { .. }) {
        opened.disarm();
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

/// Whether `error` says only that the peer closed the connection. Linux reports
/// a close that left lines of ours unread as a reset, after what the peer had
/// written is read.
pub(crate) fn hung_up(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionReset};
    matches!(error.kind(), BrokenPipe | ConnectionReset)
}

/// The lines a control connection receives, in [memory that is
/// cleared](ReplyLines).
struct ControlLines(ReplyLines<ControlRead>);

impl ControlLines {
    /// The next line, its ending included, or `None` at the connection's end,
    /// however the peer [ended it](hung_up). Cancel safe.
    async fn next(&mut self) -> std::io::Result<Option<Zeroizing<String>>> {
        match self.0.next().await {
            Err(e) if hung_up(&e) => self.0.rest(),
            read => read,
        }
    }

    /// The whole lines received by now, up to [`READ_OUT_LIMIT`] bytes and to
    /// a line that is not UTF-8. Waits for nothing more to arrive.
    fn read_out(mut self) -> Vec<Zeroizing<String>> {
        let ended = self.take_received();
        let mut lines = Vec::new();
        loop {
            match self.0.received() {
                Ok(Some(line)) => lines.push(line),
                Ok(None) => break,
                Err(_) => return lines,
            }
        }
        if ended && let Ok(Some(last)) = self.0.rest() {
            lines.push(last);
        }
        lines
    }

    /// Take in what has been received; whether that reaches the connection's
    /// end.
    ///
    /// This asks the socket itself. The runtime's own reads, `try_read`
    /// included, report nothing to read until its I/O driver has seen the
    /// bytes, though the socket holds them.
    #[cfg(unix)]
    fn take_received(&mut self) -> bool {
        use std::io::Read as _;
        use std::os::fd::AsFd as _;

        let half: &UnixStream = self.0.source().as_ref();
        // The duplicate shares the socket's non-blocking mode.
        let socket = match half.as_fd().try_clone_to_owned() {
            Ok(socket) => std::os::unix::net::UnixStream::from(socket),
            Err(e) => {
                tracing::warn!(error = %e, "control replies already received may be lost");
                return false;
            }
        };
        let mut socket = socket.take(READ_OUT_LIMIT);
        loop {
            match self.0.fill_from(&mut socket) {
                Ok(1..) => {}
                Ok(0) => return socket.limit() > 0,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
                // Where it would wait, this fails and keeps what it has read.
                Err(e) => return hung_up(&e),
            }
        }
    }

    /// Take in what the runtime has seen received; whether that reaches the
    /// connection's end.
    #[cfg(windows)]
    fn take_received(&mut self) -> bool {
        let mut taken = 0;
        while taken < READ_OUT_LIMIT {
            match self.0.read_more().now_or_never() {
                Some(Ok(read @ 1..)) => taken += read as u64,
                Some(Ok(0)) => return true,
                Some(Err(_)) | None => return false,
            }
        }
        false
    }
}

/// The control connection: a UDS on Unix, a named pipe on Windows — the
/// newline-JSON framing is identical. [`request`](Self::request) uses it one
/// call at a time; a [`ControlHandle`]'s task takes it over from there.
struct ControlConn {
    lines: ControlLines,
    write: ControlWrite,
    /// Whether the daemon has said it is shutting down, which it does before
    /// it closes the connection.
    closing: bool,
}

impl ControlConn {
    #[cfg(unix)]
    async fn connect(path: &Path) -> Result<Self, Iceoryx2ClientError> {
        let stream = UnixStream::connect(path).await?;
        let (read, write) = stream.into_split();
        Ok(Self::over(read, write))
    }

    #[cfg(windows)]
    async fn connect(path: &Path) -> Result<Self, Iceoryx2ClientError> {
        // The control-socket `Path` carries the pipe name on Windows
        // (`\\.\pipe\datamancer\<user>\control`; see `crate::paths`).
        // `connect_verified` retries `ERROR_PIPE_BUSY` and — critically —
        // rejects the pipe unless its owner SID is this user's, so
        // credentials never flow to a foreign-owner endpoint (a pipe owned by
        // a different user).
        let stream = crate::win_pipe::connect_verified(path).await?;
        let (read, write) = tokio::io::split(stream);
        Ok(Self::over(read, write))
    }

    /// A connection on the two halves of a stream nothing was read from.
    fn over(read: ControlRead, write: ControlWrite) -> Self {
        Self {
            lines: ControlLines(ReplyLines::new(read)),
            write,
            closing: false,
        }
    }

    /// Send `req` with no id and take the next reply as its own.
    async fn request(&mut self, req: &Request) -> Result<Reply, ClientError<Iceoryx2ClientError>> {
        let buf = control_line(req).map_err(|e| ClientError::Transport(e.into()))?;
        match self.write.write_all(&buf).await {
            Ok(()) => {}
            // What the daemon wrote before it closed is still to be read.
            Err(e) if hung_up(&e) => {}
            Err(e) => return Err(ClientError::Transport(e.into())),
        }
        self.read_reply().await
    }

    /// Read to the next reply. A push may come ahead of it: a `closing` is
    /// recorded, any other skipped.
    async fn read_reply(&mut self) -> Result<Reply, ClientError<Iceoryx2ClientError>> {
        while let Some(line) = self
            .lines
            .next()
            .await
            .map_err(|e| ClientError::Transport(e.into()))?
        {
            match ServerLine::parse(&line) {
                Ok(ServerLine::Reply(reply)) => return Ok(*reply),
                Ok(ServerLine::Push(Push::Closing { .. })) => self.closing = true,
                Ok(ServerLine::Push(Push::Beat { .. } | Push::Unknown)) => {}
                Err(unreadable) => return Err(ClientError::Transport(unreadable.source.into())),
            }
        }
        Err(ClientError::Ended(daemon_end(
            self.closing,
            LinkEnd::lost(HUNG_UP),
        )))
    }
}

/// Why a connection the daemon closed with no more said is lost.
const HUNG_UP: &str = "the daemon closed the connection";

/// The end of a connection this side did not close: the daemon's shutdown if
/// it was `closing`, and otherwise what was `seen`.
fn daemon_end(closing: bool, seen: LinkEnd) -> LinkEnd {
    if closing { LinkEnd::Shutdown } else { seen }
}

/// The end that a failed read of the control connection is. A line that is not
/// UTF-8 is [`LinkEnd::Unreadable`]: its id cannot be trusted, so it ends the
/// connection for every caller.
fn read_failure(error: &std::io::Error) -> LinkEnd {
    if error.kind() == std::io::ErrorKind::InvalidData {
        LinkEnd::unreadable(format!("a control line: {error}"))
    } else {
        LinkEnd::lost(format!("reading from the daemon failed: {error}"))
    }
}

/// One request's reply, or the error that stands for it.
type Answer = Result<Reply, ClientError<Iceoryx2ClientError>>;

/// Where one request's answer is delivered.
type ReplySender = oneshot::Sender<Answer>;

/// What a request leaves held in the daemon if its answer goes unclaimed.
#[derive(Debug, Clone, PartialEq)]
enum Leaves {
    Nothing,
    Pair(Pair),
    Query,
}

impl Leaves {
    /// What `request` leaves held.
    fn by(request: &Request) -> Self {
        match request {
            Request::Subscribe { spec } => Self::Pair((spec.instrument.clone(), spec.kind)),
            Request::OpenQuery { .. } => Self::Query,
            _ => Self::Nothing,
        }
    }
}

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
    /// a `cancel-query` or a `close`. A `close` after another is not sent.
    Fire(Request),
    /// The caller of request `id` holds nothing by its answer, which had been
    /// delivered: it dropped the answer unread, or the answer is not what it
    /// asked for.
    Unread {
        id: RequestId,
        /// What the request leaves held.
        leaves: Leaves,
        /// The query the answer opened, if it did.
        query: Option<QueryId>,
    },
}

/// A request sent and not yet answered.
struct Waiter {
    reply: ReplySender,
    leaves: Leaves,
    /// The pair an unsubscribe is to let go of.
    lets_go: Option<Pair>,
}

/// What the control task keeps between two turns of its loop.
struct ControlState {
    /// The id the next request is sent with.
    next_id: RequestId,
    /// Who waits for the reply of each id.
    pending: HashMap<RequestId, Waiter>,
    /// The pairs asked for, to know which to give back.
    pairs: Pairs,
    /// Requests that take back what unclaimed answers left held, to be sent
    /// before any command queued since.
    undo: VecDeque<Request>,
    /// The line of the request taken last, read up to what is written of it.
    unsent: Cursor<Zeroizing<Box<[u8]>>>,
    /// Whether a `close` was taken.
    closed_here: bool,
    /// See [`ControlConn::closing`].
    closing: bool,
}

impl ControlState {
    fn new(closing: bool) -> Self {
        Self {
            next_id: RequestId::new(1),
            pending: HashMap::new(),
            pairs: Pairs::default(),
            undo: VecDeque::new(),
            unsent: Cursor::default(),
            closed_here: false,
            closing,
        }
    }

    /// Why the connection ended: this side's close comes before the daemon's
    /// shutdown, and that before what was `seen`.
    fn end(&self, seen: LinkEnd) -> LinkEnd {
        if self.closed_here {
            LinkEnd::Closed
        } else {
            daemon_end(self.closing, seen)
        }
    }

    /// Whether the request taken last is written whole, so that another may
    /// be taken.
    fn all_sent(&self) -> bool {
        self.unsent.position() >= self.unsent.get_ref().len() as u64
    }

    /// Carry out `cmd`: [send](Self::send) its request, or take back what an
    /// unread answer left held. A request whose caller has given up is not
    /// sent, unless it is a `close`, from which the session counts as ending
    /// here.
    fn take(&mut self, cmd: ControlCmd) {
        match cmd {
            ControlCmd::Request { request, reply }
                if reply.is_closed() && request != Request::Close => {}
            ControlCmd::Request { request, reply } => self.send(request, Some(reply)),
            // The client was dropped after a `close`: the session is ending.
            ControlCmd::Fire(Request::Close) if self.closed_here => {}
            ControlCmd::Fire(request) => self.send(request, None),
            ControlCmd::Unread { id, leaves, query } => match leaves {
                Leaves::Pair(pair) => {
                    if self.pairs.unread(&pair, id) {
                        self.give_back(pair);
                    }
                }
                Leaves::Query => self.cancel(query),
                Leaves::Nothing => {}
            },
        }
    }

    /// Queue `request` for writing with the next id, keeping the caller's
    /// reply sender, if it has one, under that id. A request that does not
    /// encode is answered to its caller and not sent. Called only once the
    /// request before it is [written whole](Self::all_sent), since its line
    /// takes that one's place.
    fn send(&mut self, request: Request, reply: Option<ReplySender>) {
        debug_assert!(self.all_sent(), "a request is still being written");
        self.closed_here |= request == Request::Close;
        let id = self.next_id;
        self.next_id = RequestId::new(id.get() + 1);
        let leaves = Leaves::by(&request);
        let lets_go = match &request {
            Request::Unsubscribe { spec } => Some((spec.instrument.clone(), spec.kind)),
            _ => None,
        };
        match control_line(&RequestFrame::new(id, request)) {
            Ok(line) => {
                self.unsent = Cursor::new(line);
                if let Some(reply) = reply {
                    if let (Leaves::Pair(pair), _) | (_, Some(pair)) = (&leaves, &lets_go) {
                        self.pairs.asked(pair.clone());
                    }
                    let waiter = Waiter {
                        reply,
                        leaves,
                        lets_go,
                    };
                    self.pending.insert(id, waiter);
                } else if let Some(pair) = lets_go {
                    // Its answer is not followed, so it counts as carried out.
                    // Nothing is sent behind it yet, so there is nothing to
                    // give back.
                    self.pairs.asked(pair.clone());
                    self.pairs.let_go(&pair, id);
                }
            }
            Err(e) => {
                if let Some(reply) = reply {
                    let _ = reply.send(Err(ClientError::Transport(e.into())));
                }
            }
        }
    }

    /// Queue an unsubscribe of `pair`.
    fn give_back(&mut self, (instrument, kind): Pair) {
        let spec = UnsubscribeSpec::new(instrument, kind);
        self.undo.push_back(Request::Unsubscribe { spec });
    }

    /// Queue a cancel of `query`, if there is one.
    fn cancel(&mut self, query: Option<QueryId>) {
        let cancel = query.map(|query| Request::CancelQuery { query });
        self.undo.extend(cancel);
    }

    /// Deliver `answer` to the caller of request `id`, and take back what it
    /// left held if that caller has gone. The answer to an unsubscribe says
    /// whether its pair was let go.
    fn deliver(&mut self, id: RequestId, waiter: Waiter, answer: Answer) {
        if let Some(pair) = waiter.lets_go {
            let gone = answer
                .as_ref()
                .is_ok_and(|reply| reply.is_ok() || reply.verdict() == Some(Verdict::AlreadySo));
            let give_back = if gone {
                self.pairs.let_go(&pair, id)
            } else {
                let in_doubt = match &answer {
                    Ok(reply) => check(reply.clone()).is_err_and(|e| e.may_have_taken_effect()),
                    Err(e) => e.may_have_taken_effect(),
                };
                self.pairs.not_let_go(&pair, id, in_doubt)
            };
            if give_back {
                self.give_back(pair);
            }
        }
        let (says, query) = match &answer {
            Ok(reply) => (Says::of(reply), reply.query()),
            Err(_) => (Says::Unreadable, None),
        };
        let met = match waiter.reply.send(answer) {
            Ok(()) => Met::Claimed,
            Err(_) => Met::Unclaimed,
        };
        match waiter.leaves {
            Leaves::Pair(pair) => {
                if self.pairs.answered(&pair, id, says, met) {
                    self.give_back(pair);
                }
            }
            Leaves::Query if met == Met::Unclaimed => self.cancel(query),
            Leaves::Query | Leaves::Nothing => {}
        }
    }

    /// Hand one line from the daemon to whoever waits for it, or record that
    /// the daemon is closing if it says so. A reply nobody waits for is
    /// dropped, once what it left held is [queued to be undone](Self::deliver),
    /// and so is a push of a kind this build does not know. A line that says no
    /// id, which may be the refusal a caller waits for, is dropped with a
    /// warning that quotes none of it.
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
                self.closing = true;
                return;
            }
            Ok(ServerLine::Push(Push::Beat { .. } | Push::Unknown)) => return,
            // A reply that does not decode still says whose it is.
            Err(unreadable) => {
                if unreadable.id.is_none() {
                    tracing::warn!("dropped an unreadable control line that names no request");
                }
                (
                    unreadable.id,
                    Err(ClientError::Transport(unreadable.source.into())),
                )
            }
        };
        if let Some(id) = id
            && let Some(waiter) = self.pending.remove(&id)
        {
            self.deliver(id, waiter, reply);
        }
    }
}

/// A cloneable handle to the task that owns the control connection.
///
/// Exactly one task owns the connection and callers queue commands. The task
/// reads the connection at all times, while a request waits for its answer or
/// is being written included. Every request carries an id, and a reply goes to
/// the caller whose request has the reply's id. A reply nobody awaits is
/// dropped, and what it says the daemon holds for a caller that has gone is
/// given back at once: a query is cancelled, and a pair is unsubscribed unless
/// another subscribe of it is waiting or was granted it, or an unsubscribe of
/// it is waiting, whose answer then decides. Of the lines the
/// daemon sends unasked, the one that says it is closing is recorded and the
/// rest are dropped; each of them, a beat above all, says the daemon is alive.
/// A closed connection or a failed read or write ends the task: it reports the
/// [end](LinkEnd), and every caller still waiting then gets
/// [`ClientError::Ended`] with it. After a failed write the task sends nothing
/// more, but first [reads out](ControlLines::read_out) what the daemon had
/// already sent.
/// Dropping the last handle ends it too, as [`LinkEnd::Closed`], once every
/// request queued before that is written; their replies are not read.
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
    /// The connection's status, which only the control task reports.
    link: LinkWatch,
    figures: Figures,
}

/// A caller waiting for its answer. Dropped with a delivered answer unread,
/// it has the control task undo what the answer left held.
struct Awaited<'a> {
    reply: oneshot::Receiver<Answer>,
    leaves: Leaves,
    control: &'a ControlHandle,
}

impl Drop for Awaited<'_> {
    fn drop(&mut self) {
        self.reply.close();
        // `Err` when the answer was taken, or has not come: the control task
        // then finds this closed and undoes it itself. It has undone an
        // unreadable answer already.
        if let Ok(Ok(reply)) = self.reply.try_recv() {
            let leaves = std::mem::replace(&mut self.leaves, Leaves::Nothing);
            self.control.disown(&reply, leaves);
        }
    }
}

impl ControlHandle {
    /// Spawn the task that owns `conn` and returns a handle to it. The task
    /// sets `closed` once it sees the connection closed or broken, which it
    /// does at once, whether or not a request is in flight; the caller gives
    /// the flag so that a reader of it can start before the task. `figures`
    /// say how long the daemon may be silent and a call may wait.
    fn spawn_with(conn: ControlConn, closed: Arc<AtomicBool>, figures: Figures) -> Self {
        let (tx, rx) = mpsc::unbounded_channel::<ControlCmd>();
        let (reporter, link) = LinkWatch::channel(Some(figures.heartbeat));
        tokio::spawn(run_control(
            conn,
            rx,
            Arc::clone(&closed),
            reporter,
            figures,
        ));
        Self {
            tx,
            closed,
            link,
            figures,
        }
    }

    /// `spawn_with` a flag of the task's own, a beat a second and answers
    /// within 35 s.
    #[cfg(all(test, unix))]
    fn spawn(conn: ControlConn) -> Self {
        let figures = Figures {
            heartbeat: Duration::from_secs(1),
            answer_within: Duration::from_secs(35),
        };
        Self::spawn_with(conn, Arc::new(AtomicBool::new(false)), figures)
    }

    /// Send `request` to the control task and await its reply, for as long as
    /// a [call](Figures::call) waits. Given up on, by that limit or by a
    /// dropped future, it is not sent if the task has not [taken](ControlState::take)
    /// it to write yet, and otherwise what an answer says it opened is undone
    /// when that comes.
    async fn request(&self, request: &Request) -> Result<Reply, ClientError<Iceoryx2ClientError>> {
        let (reply_tx, reply) = oneshot::channel();
        let mut awaited = Awaited {
            reply,
            leaves: Leaves::by(request),
            control: self,
        };
        let sent = self.tx.send(ControlCmd::Request {
            request: request.clone(),
            reply: reply_tx,
        });
        if sent.is_ok() {
            match tokio::time::timeout(self.figures.call(), &mut awaited.reply).await {
                Ok(Ok(answer)) => return answer,
                Ok(Err(_)) => {}
                Err(_) => return Err(ClientError::TimedOut),
            }
        }
        // The control task takes no request and drops no reply sender before
        // it has reported the end.
        Err(ClientError::Ended(self.link.ended().await))
    }

    /// Enqueue a request whose reply is discarded. Synchronous and infallible
    /// while the control task lives — callable from `Drop`.
    fn fire(&self, request: Request) {
        let _ = self.tx.send(ControlCmd::Fire(request));
    }

    /// Have the control task undo what `reply`, which was delivered, left held:
    /// its caller holds nothing by it. A pair that another caller holds stays.
    fn disown(&self, reply: &Reply, leaves: Leaves) {
        if let Some(id) = reply.id()
            && leaves != Leaves::Nothing
        {
            let _ = self.tx.send(ControlCmd::Unread {
                id,
                leaves,
                query: reply.query(),
            });
        }
    }
}

/// Drive the control connection `conn` until it ends or every handle is gone,
/// reporting its status to `reporter`; [`ControlHandle`] states the rules.
async fn run_control(
    conn: ControlConn,
    mut commands: mpsc::UnboundedReceiver<ControlCmd>,
    closed: Arc<AtomicBool>,
    reporter: LinkReporter,
    figures: Figures,
) {
    let ControlConn {
        mut lines,
        mut write,
        closing,
    } = conn;
    let mut state = ControlState::new(closing);
    let mut heard = tokio::time::Instant::now();
    let mut silent = false;
    let (seen, write_failed) = loop {
        while state.all_sent()
            && let Some(request) = state.undo.pop_front()
        {
            state.send(request, None);
        }
        tokio::select! {
            // The connection first, so replies are not held up by requests,
            // and a beat already received is read before the silence is
            // judged. A line already in the socket may still not be seen here
            // before a write finds the daemon gone.
            biased;
            line = lines.next() => match line {
                Ok(Some(line)) => {
                    heard = tokio::time::Instant::now();
                    silent = false;
                    reporter.up();
                    state.route(&line);
                }
                // The daemon hung up or died.
                Ok(None) => break (LinkEnd::lost(HUNG_UP), false),
                Err(e) => break (read_failure(&e), false),
            },
            // Beside the read, never instead of it: the daemon may take no
            // request until the reply before it is read.
            written = write.write_buf(&mut state.unsent), if !state.all_sent() => {
                match written {
                    Ok(1..) => {}
                    Ok(0) => break (LinkEnd::lost("the connection takes no more"), true),
                    Err(e) => {
                        let seen = LinkEnd::lost(format!("writing to the daemon failed: {e}"));
                        break (seen, true);
                    }
                }
                if state.all_sent() {
                    // Clear and free the buffer: it held a whole request,
                    // which may have been large or carried credentials.
                    state.unsent = Cursor::default();
                }
            }
            command = commands.recv(), if state.all_sent() && state.undo.is_empty() => {
                // Every handle is gone: this side let go, the connection did
                // not close.
                let Some(command) = command else {
                    reporter.end(LinkEnd::Closed);
                    return;
                };
                state.take(command);
            }
            () = tokio::time::sleep_until(heard + figures.silence()), if !silent => {
                silent = true;
                reporter.unresponsive();
            }
        }
    };
    closed.store(true, Ordering::Release);
    if write_failed {
        // A pipe has no read that asks it directly: let the runtime's I/O
        // driver see what has arrived first.
        #[cfg(windows)]
        tokio::task::yield_now().await;
        for line in lines.read_out() {
            state.route(&line);
        }
    }
    // Judged after the read-out, which may hold the daemon's `closing`, and
    // reported before any caller is let go, so each finds it.
    reporter.end(state.end(seen));
    // Every caller gets that end: one waiting for its reply or already queued
    // from its dropped reply sender, a later one from the closed channel.
    // Closing and then receiving to the end reaches a command sent while the
    // channel closed; dropping the receiver alone could leave one unanswered,
    // its caller waiting for good.
    drop(state);
    commands.close();
    while commands.recv().await.is_some() {}
}

/// Attach to the data service `service` and stream what `wrap` makes of its
/// events and of how its stream ended.
///
/// The attach happens on the blocking task (the `Node` must live on the thread
/// that polls it) and its result is signalled back over a oneshot, so an attach
/// failure surfaces as a `ClientError::Transport` instead of a silently-ended
/// stream. Used for both the client's live stream and each query's stream — a
/// query channel is byte-identical to a client channel, only short-lived.
///
/// This waits for a thread of the runtime's blocking pool for as long as none is
/// free; a caller with a limit drops it. Dropped, it leaves nothing attached: an
/// attach not begun by then is not made, and one under way is released.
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
        if attach_tx.is_closed() {
            // The caller gave up while this waited for a thread.
            return;
        }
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
/// - What this client had not received when it was closed or its last clone was
///   dropped, which stops its reader first (see [`close`](Client::close)). The
///   daemon's terminal `SessionClosing` is usually among it. A [`QueryStream`]
///   is stopped so only by its own drop.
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
/// [`ClientError::Ended`], and may or may not have been carried out: see
/// [`ClientError::may_have_taken_effect`].
///
/// A call waits for its answer for the bound the daemon states and
/// [`MISSED_BEATS`](LinkWatch::MISSED_BEATS) beats more, then fails with
/// [`ClientError::TimedOut`]. That ends no connection and no stream. The daemon
/// counts its bound from taking the request, which it does later while it has
/// no room for more of this connection's, so it can still carry the request out
/// after the call failed. A call given up on, timed
/// out or dropped, while its request waits its turn to be written is not sent,
/// [`close`](Client::close) excepted. The one request already taken as the next
/// to write is sent all the same, though no byte of it may be written yet. A
/// subscribe or a [`query`](Client::query) that failed so, or whose
/// future was dropped, leaves nothing held: what the daemon still opens for it
/// is given back when its answer comes. There are two exceptions: the daemon
/// can give up on the request that gives it back, and a query whose answer
/// cannot be read has no id to cancel it by. A pair this client holds by another
/// subscribe is kept. [`connect`](Client::connect) has no limit.
///
/// The event stream ends in one of four ways, and no item says which:
///
/// - The daemon drops the session's service. What it had published is
///   delivered first.
/// - This client is closed or its last clone is dropped. What it had already
///   received is delivered first.
/// - A receive fails or an announcement is malformed. Every event the client
///   can resolve is delivered first: what it had received, resolved by
///   announcements received before and after the failing one.
/// - The control connection has closed, and what the daemon had published is
///   delivered, so a killed daemon's stream ends too. The close is seen by a
///   task on the runtime [`connect`](Client::connect) was called on: while
///   that runtime is not being driven (a current-thread runtime between two
///   `block_on` calls), the close is not seen and the streams stay open.
///
/// [`link`](Client::link) says how the connection stands, and once it has
/// ended, why. A daemon not heard from for
/// [`MISSED_BEATS`](LinkWatch::MISSED_BEATS) of its beats is
/// [`Unresponsive`](crate::LinkStatus::Unresponsive) there, which ends no
/// stream and no call.
///
/// A [`snapshot`](Client::snapshot) asked while another snapshot request on
/// the daemon's control socket is still being answered gets that request's
/// answer.
///
/// # Panics
///
/// The client needs a tokio runtime with I/O and time enabled. Without I/O
/// [`connect`](Client::connect) panics; without time the task that serves the
/// connection does, which ends the connection.
#[derive(Clone)]
pub struct Iceoryx2Client(Arc<Inner>);

/// What the clones of an [`Iceoryx2Client`] share.
struct Inner {
    control: ControlHandle,
    /// The version the daemon stated in its `hello` reply.
    version: String,
    /// Stops the event stream's reader.
    stop: Arc<AtomicBool>,
    /// Sleep between empty shm polls; carried past `connect` so a later
    /// [`Client::query`] can spawn its own subscriber with the same cadence.
    poll_interval: Duration,
    /// Bound on locally buffered, not-yet-consumed events for a subscriber
    /// spawned after `connect` (i.e. a query's channel).
    event_buffer: usize,
}

/// Dropping the last clone of a client ends its session, and with it every
/// query of the client still running. As with [`close`](Client::close), the
/// event stream stops receiving first, so it usually ends without the daemon's
/// terminal [`SessionClosing`](ControlKind::SessionClosing).
///
/// The control connection lives in a task behind a cloneable handle, and a
/// [`QueryStream`] holds one of those clones without borrowing the client — so
/// `let (id, s) = client.query(&spec).await?; drop(client);` leaves the socket
/// open for as long as the query stream is held, and no EOF tells the daemon
/// to end the session. The end is asked for explicitly instead: a
/// fire-and-forget `close` on the unbounded channel (synchronous, so it is
/// callable from `Drop`), plus the stop flag for the local poll task. The
/// control task sends nothing for it after a [`close`](Client::close).
impl Drop for Inner {
    fn drop(&mut self) {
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
    /// - [`ClientError::Ended`] when the daemon closes the connection before it
    ///   answers.
    /// - [`ClientError::Transport`] when the socket cannot be reached or read,
    ///   a reply cannot be used, or the data service cannot be attached.
    async fn connect(cfg: Self::Config) -> Result<(Self, Self::Events), ClientError<Self::Error>> {
        let mut control = ControlConn::connect(&cfg.control_socket)
            .await
            .map_err(ClientError::Transport)?;
        let reply = control
            .request(&Request::Hello {
                client: cfg.client_name.clone(),
            })
            .await?;
        let Welcome {
            service,
            version,
            figures,
        } = match reply.into_result() {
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
            Iceoryx2Client(Arc::new(Inner {
                control: ControlHandle::spawn_with(control, control_closed, figures),
                version,
                stop,
                poll_interval: cfg.poll_interval,
                event_buffer: cfg.event_buffer,
            })),
            events,
        ))
    }

    async fn subscribe(
        &self,
        spec: &SubscriptionSpec,
    ) -> Result<Subscribed, ClientError<Self::Error>> {
        // The control task gives back a pair whose answer cannot be read.
        let request = Request::Subscribe { spec: spec.clone() };
        let reply = self.control_request(&request).await?;
        let subscribed = reply.opened();
        if let Err(e) = spec.check_subscribed(&subscribed) {
            self.0.control.disown(&reply, Leaves::by(&request));
            return Err(e);
        }
        Ok(subscribed)
    }

    async fn unsubscribe(&self, spec: &UnsubscribeSpec) -> Result<(), ClientError<Self::Error>> {
        self.control_request(&Request::Unsubscribe { spec: spec.clone() })
            .await
            .map(|_| ())
    }

    async fn snapshot(&self) -> Result<SystemSnapshot, ClientError<Self::Error>> {
        let reply = self.control_request(&Request::Snapshot).await?;
        reply.snapshot.ok_or_else(|| {
            ClientError::Transport(Iceoryx2ClientError::Protocol(
                "ok snapshot reply missing snapshot payload".to_string(),
            ))
        })
    }

    async fn instruments(
        &self,
        provider: Option<&ProviderId>,
    ) -> Result<InstrumentCatalog, ClientError<Self::Error>> {
        let reply = self
            .control_request(&Request::Instruments {
                provider: provider.cloned(),
            })
            .await?;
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
        &self,
        instruments: &[Instrument],
    ) -> Result<Vec<InstrumentEntry>, ClientError<Self::Error>> {
        let reply = self
            .control_request(&Request::Capabilities {
                instruments: instruments.to_vec(),
            })
            .await?;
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
    /// Dropping the client's last clone does the same. The streams of its
    /// queries are not stopped here: each ends as [`QueryStream`] says.
    async fn close(&self) {
        // Before the round trip, which may fail or be dropped part-way: the
        // blocking reader, with its node and subscriber, must stop anyway.
        self.0.stop.store(true, Ordering::Relaxed);
        // Whatever came of it, there is nothing more to ask: the link says how
        // the connection ends.
        let _ = self.0.control.request(&Request::Close).await;
    }

    fn daemon_version(&self) -> &str {
        &self.0.version
    }

    fn link(&self) -> LinkWatch {
        self.0.control.link.clone()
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
    /// The attach, and then the stream until it ends, takes a thread of the
    /// runtime's blocking pool, as the client's event stream does. The wait for
    /// one that is free counts toward the call's limit.
    ///
    /// # Errors
    ///
    /// As [`Client::query`]: [`ClientError::QueryDropped`] is the daemon
    /// having given up on the query before this call attached.
    async fn query(
        &self,
        spec: &QuerySpec,
    ) -> Result<(QueryId, Self::Query), ClientError<Self::Error>> {
        // The attach has what the daemon's answer leaves of the call's time.
        let deadline = tokio::time::Instant::now() + self.0.control.figures.call();
        let reply = self
            .control_request(&Request::OpenQuery { spec: spec.clone() })
            .await?;
        let id = reply.query.ok_or_else(|| {
            ClientError::Transport(Iceoryx2ClientError::Protocol(
                "open-query reply missing query id".to_string(),
            ))
        })?;
        // The query is open daemon-side: every way out from here on, this call
        // being dropped included, cancels it unless the daemon has dropped it.
        let opened = OpenedQuery {
            control: &self.0.control,
            query: id,
            armed: true,
        };
        let service = reply.service.ok_or_else(|| {
            ClientError::Transport(Iceoryx2ClientError::Protocol(
                "open-query reply missing service name".to_string(),
            ))
        })?;
        let service = service
            .parse::<DataServiceName>()
            .map_err(|e| ClientError::Transport(Iceoryx2ClientError::Transport(e)))?;
        let stop = Arc::new(AtomicBool::new(false));
        let attaching = spawn_subscriber(
            service,
            self.0.poll_interval,
            self.0.event_buffer,
            Arc::clone(&stop),
            Arc::clone(&self.0.control.closed),
            Some,
        );
        let attached = tokio::select! {
            // An attach that is made stands, though the connection has ended:
            // its stream delivers what the daemon had published.
            biased;
            attached = attaching => attached,
            end = self.0.control.link.ended() => return Err(ClientError::Ended(end)),
            () = tokio::time::sleep_until(deadline) => return Err(ClientError::TimedOut),
        };
        let events = match attached {
            Ok(events) => events,
            Err(e) => return Err(abandon_attach(opened, e)),
        };
        opened.disarm();
        Ok((
            id,
            QueryStream {
                inner: events,
                id,
                control: self.0.control.clone(),
                stop,
                state: QueryState::InFlight,
            },
        ))
    }

    async fn cancel_query(&self, query: QueryId) -> Result<(), ClientError<Self::Error>> {
        self.control_request(&Request::CancelQuery { query })
            .await
            .map(|_| ())
    }
}

impl Iceoryx2Client {
    /// Control round-trip, with a refusal as the error. `pub(crate)` for the
    /// `app` facade's admin methods too (see `crate::app::AppHandle`), whose
    /// ops are deliberately **not** part of the `Client` trait: they are
    /// same-host/UDS-only and must not appear on the transport-generic trait
    /// the WS client also implements.
    pub(crate) async fn control_request(
        &self,
        req: &Request,
    ) -> Result<Reply, ClientError<Iceoryx2ClientError>> {
        let reply = self.0.control.request(req).await?;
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
    use crate::link::{LinkEnd, LinkStatus, LinkWatch};
    #[cfg(unix)]
    use crate::protocol::uds::{Reply, Request, RequestFrame, RequestId};
    #[cfg(unix)]
    use datamancer_core::{Control, ControlKind, MarketEvent, Seq, Timestamp};
    #[cfg(unix)]
    use datamancer_transport_iceoryx2::{Polled, SymbolDecodeError, TransportError};
    #[cfg(unix)]
    use futures::FutureExt as _;
    #[cfg(unix)]
    use std::sync::Arc;
    #[cfg(unix)]
    use std::sync::Mutex;
    #[cfg(unix)]
    use std::sync::atomic::{AtomicBool, Ordering};
    #[cfg(unix)]
    use std::time::Duration;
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
    /// runtime tests.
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

    /// An accepted `hello` must state both of its figures, neither of them
    /// zero or longer than an hour.
    #[cfg(unix)]
    #[tokio::test]
    async fn connect_reports_a_hello_reply_without_its_figures_as_a_protocol_error() {
        for (field, stated, says) in [
            ("heartbeat_ms", None, "missing"),
            ("heartbeat_ms", Some(0), "states a zero"),
            ("answer_within_ms", None, "missing"),
            ("answer_within_ms", Some(0), "states a zero"),
            ("heartbeat_ms", Some(3_600_001), "states too long a"),
            ("answer_within_ms", Some(u64::MAX), "states too long a"),
        ] {
            let mut reply = welcome("dm/1-2/v6/data/0");
            match field {
                "heartbeat_ms" => reply.heartbeat_ms = stated,
                _ => reply.answer_within_ms = stated,
            }
            match connect_error(reply).await {
                ClientError::Transport(Iceoryx2ClientError::Protocol(message)) => {
                    assert_eq!(message, format!("hello reply {says} {field}"));
                }
                other => panic!("{field} {stated:?}: not a protocol error: {other:?}"),
            }
        }
    }

    /// A connection that ends before `hello` is answered fails `connect` with
    /// that end.
    #[cfg(unix)]
    #[tokio::test]
    async fn connect_says_why_the_connection_ended() {
        for (lines, shut_down) in [("{\"push\":\"closing\"}\n", true), ("", false)] {
            let end = end_of(connect_error_at(&fake_uds_hanging_up_after(lines)).await);
            assert_eq!(end == LinkEnd::Shutdown, shut_down, "{end:?}");
            assert_eq!(matches!(end, LinkEnd::Lost { .. }), !shut_down, "{end:?}");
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
        let client = client_over(handle_to(&path).await);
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
    async fn close_sets_the_stop_flag_even_when_the_connection_ends() {
        use crate::client::Client as _;

        // A fake daemon that accepts and immediately hangs up: the
        // `close` round-trip fails, the connection ending before any reply
        // line arrives.
        let path = fake_uds(vec![]);
        let control = ControlConn::connect(&path).await.unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let client = client_stopping(ControlHandle::spawn(control), Arc::clone(&stop));
        client.close().await;
        // `Closed` if the `close` was sent before the hang-up was seen, `Lost`
        // if not.
        let status = client.link().status();
        assert!(
            matches!(
                status,
                LinkStatus::Ended(LinkEnd::Closed | LinkEnd::Lost { .. })
            ),
            "{status:?}"
        );
        assert!(
            stop.load(Ordering::Relaxed),
            "close() must signal the poll task even when the request fails"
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
        let client = client_over(handle_to(&path).await);
        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        match client.subscribe(&spec).await {
            Err(ClientError::Transport(Iceoryx2ClientError::Codec(_))) => {}
            other => panic!("expected an unreadable reply, got {other:?}"),
        }
        // Sent ahead of any later call.
        client.0.control.request(&Request::Ping).await.unwrap();
        let lines = seen.lock().unwrap().clone();
        let sent: Vec<Request> = lines.iter().map(|line| request_in(line)).collect();
        assert!(
            matches!(sent.as_slice(), [Request::Subscribe { .. }, Request::Unsubscribe { spec, .. }, Request::Ping] if spec.instrument.symbol() == "BTC/USD"),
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

    /// Query 42, opened over `control` and not attached to.
    #[cfg(unix)]
    fn opened_query(control: &ControlHandle) -> super::OpenedQuery<'_> {
        super::OpenedQuery {
            control,
            query: 42,
            armed: true,
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_attach_to_a_reaped_query_sends_no_cancel() {
        let (path, seen) = fake_uds_recording(vec![]);
        let control = handle_to(&path).await;
        let reaped = Iceoryx2ClientError::Transport(TransportError::ServiceNotFound(
            "p/v4/data/42".to_string(),
        ));

        let error = abandon_attach(opened_query(&control), reaped);

        assert!(matches!(error, ClientError::QueryDropped { query: 42 }));
        assert_eq!(first_request(&seen).await, None);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_attach_that_fails_otherwise_cancels_the_query() {
        let (path, seen) = fake_uds_recording(vec![]);
        let control = handle_to(&path).await;
        let other = Iceoryx2ClientError::Node("no shared memory".to_string());

        let error = abandon_attach(opened_query(&control), other);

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
    fn client_over(control: ControlHandle) -> super::Iceoryx2Client {
        client_stopping(control, Arc::new(AtomicBool::new(false)))
    }

    /// A client over `control` whose event stream's reader watches `stop`.
    #[cfg(unix)]
    fn client_stopping(control: ControlHandle, stop: Arc<AtomicBool>) -> super::Iceoryx2Client {
        super::Iceoryx2Client(Arc::new(super::Inner {
            control,
            version: env!("CARGO_PKG_VERSION").to_string(),
            stop,
            poll_interval: std::time::Duration::from_millis(10),
            event_buffer: 16,
        }))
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

        drop(client_stopping(control, Arc::clone(&stop)));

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

    /// The end of the connection that `err` is.
    #[cfg(unix)]
    #[track_caller]
    fn end_of(err: ClientError<Iceoryx2ClientError>) -> LinkEnd {
        match err {
            ClientError::Ended(end) => end,
            other => panic!("not the connection's end: {other:?}"),
        }
    }

    /// Check that `err` is a connection lost.
    #[cfg(unix)]
    #[track_caller]
    fn assert_lost(err: ClientError<Iceoryx2ClientError>) {
        let end = end_of(err);
        assert!(matches!(end, LinkEnd::Lost { .. }), "{end:?}");
    }

    /// A control connection and the daemon's end of it, on this runtime.
    #[cfg(unix)]
    fn conn_and_daemon() -> (ControlConn, super::UnixStream) {
        let (ours, daemon) = super::UnixStream::pair().unwrap();
        let (read, write) = ours.into_split();
        (ControlConn::over(read, write), daemon)
    }

    /// The daemon's end of a control connection: reads a request at a time and
    /// writes the answers it is told to.
    #[cfg(unix)]
    struct Daemon {
        lines: tokio::io::Lines<BufReader<tokio::net::unix::OwnedReadHalf>>,
        write: tokio::net::unix::OwnedWriteHalf,
    }

    #[cfg(unix)]
    impl Daemon {
        fn over(stream: super::UnixStream) -> Self {
            let (read, write) = stream.into_split();
            let lines = BufReader::new(read).lines();
            Self { lines, write }
        }

        /// The next request, which is sent within a minute.
        async fn next(&mut self) -> (RequestId, Request) {
            let line = tokio::time::timeout(Duration::from_mins(1), self.lines.next_line())
                .await
                .expect("a request is sent");
            let line = line.unwrap().expect("a request");
            (id_of(&line).expect("an id"), request_in(&line))
        }

        async fn answer(&mut self, id: RequestId, reply: Reply) {
            let mut line = serde_json::to_vec(&reply.with_id(Some(id))).unwrap();
            line.push(b'\n');
            self.write.write_all(&line).await.unwrap();
        }

        async fn refuse(&mut self, id: RequestId, code: Code, verdict: Verdict) {
            let refusal = Refusal::new(code, verdict, "no");
            self.answer(id, Reply::refused(refusal)).await;
        }

        /// Answer subscribe `id` as one that opened its pair.
        async fn accept_subscribe(&mut self, id: RequestId) {
            let opened = datamancer_core::Subscribed::created(datamancer_core::LiveScope::live());
            self.answer(id, Reply::from_subscribed(opened)).await;
        }

        /// Answer subscribe `id` as one of a pair held already.
        async fn already_subscribed(&mut self, id: RequestId) {
            let (code, verdict) = (Code::DuplicateSubscription, Verdict::AlreadySo);
            self.refuse(id, code, verdict).await;
        }

        /// Answer a `ping` of `handle`, checking that it is the next request:
        /// nothing was sent before it, and every answer before this one has
        /// reached the control task.
        async fn ping_is_next(&mut self, handle: &ControlHandle) {
            let answer = async {
                let (id, request) = self.next().await;
                assert_eq!(request, Request::Ping);
                self.answer(id, Reply::ok()).await;
            };
            let (pong, ()) = tokio::join!(handle.request(&Request::Ping), answer);
            assert!(pong.unwrap().is_ok());
        }
    }

    /// A control task and the daemon it talks to.
    #[cfg(unix)]
    fn handle_and_daemon() -> (ControlHandle, Daemon) {
        let (conn, stream) = conn_and_daemon();
        (ControlHandle::spawn(conn), Daemon::over(stream))
    }

    #[cfg(unix)]
    fn aapl_trades() -> crate::spec::SubscriptionSpec {
        crate::spec::SubscriptionSpec::new(fake_instrument(), datamancer_core::EventKind::Trade)
    }

    #[cfg(unix)]
    fn subscribe_aapl() -> Request {
        let spec = aapl_trades();
        Request::Subscribe { spec }
    }

    #[cfg(unix)]
    fn unsubscribe_aapl() -> Request {
        let spec =
            crate::spec::UnsubscribeSpec::new(fake_instrument(), datamancer_core::EventKind::Trade);
        Request::Unsubscribe { spec }
    }

    #[cfg(unix)]
    fn aapl_history() -> crate::spec::QuerySpec {
        serde_json::from_str(
            r#"{"provider":"fake","symbol":"AAPL","kind":"trade","from":1,"to":2}"#,
        )
        .unwrap()
    }

    /// An unsubscribe refused `timed_out` may still take effect, so whoever
    /// held the pair before it does not keep the pair of a later subscribe whose
    /// answer cannot be read.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn an_unreadable_subscribe_after_a_timed_out_unsubscribe_is_given_back() {
        let (handle, mut daemon) = handle_and_daemon();
        let subscribe = subscribe_aapl();
        let (held, ()) = tokio::join!(handle.request(&subscribe), async {
            let (id, _) = daemon.next().await;
            daemon.accept_subscribe(id).await;
        });
        assert!(held.unwrap().is_ok());
        let unsubscribe = unsubscribe_aapl();
        let (refused, ()) = tokio::join!(handle.request(&unsubscribe), async {
            let (id, _) = daemon.next().await;
            daemon.refuse(id, Code::TimedOut, Verdict::Later).await;
        });
        assert!(!refused.unwrap().is_ok());

        let (unreadable, ()) = tokio::join!(handle.request(&subscribe), async {
            let (id, _) = daemon.next().await;
            let line = format!("{{\"ok\":true,\"id\":{id},\"scope\":\"live_backfill\"}}\n");
            daemon.write.write_all(line.as_bytes()).await.unwrap();
        });
        assert!(matches!(unreadable, Err(ClientError::Transport(_))));
        let (_, request) = tokio::time::timeout(Duration::from_secs(5), daemon.next())
            .await
            .expect("an unsubscribe is sent");
        assert_eq!(request, unsubscribe);
    }

    /// Send `request` and drop its call once `daemon` has read it. Returns its
    /// id.
    #[cfg(unix)]
    async fn asked_and_dropped(
        handle: &ControlHandle,
        daemon: &mut Daemon,
        request: &Request,
    ) -> RequestId {
        tokio::select! {
            biased;
            answer = handle.request(request) => panic!("answered: {answer:?}"),
            (id, sent) = daemon.next() => {
                assert_eq!(sent, *request);
                id
            }
        }
    }

    /// Check that it is the call limit since `from`: the daemon's 35 s and three
    /// beats more.
    #[cfg(unix)]
    #[track_caller]
    fn assert_at_the_call_limit(from: tokio::time::Instant) {
        let took = from.elapsed();
        assert!(
            took >= Duration::from_secs(38) && took < Duration::from_secs(39),
            "{took:?}"
        );
    }

    /// Both of the client's limits follow from the daemon's figures and the
    /// published count of missed beats.
    #[cfg(unix)]
    #[test]
    fn the_limits_derive_from_the_published_missed_beats() {
        let figures = super::Figures {
            heartbeat: Duration::from_millis(700),
            answer_within: Duration::from_secs(11),
        };
        let silence = figures.heartbeat * LinkWatch::MISSED_BEATS;
        assert_eq!(figures.silence(), silence);
        assert_eq!(figures.call(), figures.answer_within + silence);
    }

    /// The daemon's own `timed_out` arrives before the client gives up, and a
    /// call the daemon never answers is given up on three beats after that.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn the_clients_own_timeout_fires_only_past_the_daemons() {
        let (handle, mut daemon) = handle_and_daemon();

        let asked = tokio::time::Instant::now();
        let answer = async {
            let (id, _) = daemon.next().await;
            tokio::time::sleep(Duration::from_secs(35)).await;
            daemon.refuse(id, Code::TimedOut, Verdict::Later).await;
        };
        let (told, ()) = tokio::join!(handle.request(&Request::Ping), answer);
        let refusal = super::check(told.unwrap()).unwrap_err();
        assert!(
            matches!(&refusal, ClientError::Refused(r) if r.code == Code::TimedOut),
            "{refusal:?}"
        );
        assert!(asked.elapsed() < Duration::from_secs(36));

        let asked = tokio::time::Instant::now();
        let given_up = handle.request(&Request::Ping).await.unwrap_err();
        assert!(matches!(given_up, ClientError::TimedOut), "{given_up:?}");
        assert_at_the_call_limit(asked);
    }

    /// A request given up on before there was room to write it is not sent. A
    /// `close` is: the session ends from it here, so the daemon is to know.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_request_given_up_on_before_it_is_written_is_not_sent() {
        let (handle, mut daemon) = handle_and_daemon();
        let hello = Request::Hello {
            client: "x".repeat(4 * 1024 * 1024),
        };
        handle.fire(hello.clone());
        let given_up = handle.request(&Request::Shutdown).await.unwrap_err();
        assert!(matches!(given_up, ClientError::TimedOut), "{given_up:?}");
        assert!(handle.request(&Request::Close).now_or_never().is_none());

        for expected in [hello, Request::Close] {
            let (_, sent) = daemon.next().await;
            assert!(sent == expected, "sent out of turn");
        }
    }

    /// A subscribe whose caller has gone is given back once it is accepted.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_dropped_subscribe_that_is_later_accepted_is_unsubscribed() {
        let (handle, mut daemon) = handle_and_daemon();
        let id = asked_and_dropped(&handle, &mut daemon, &subscribe_aapl()).await;

        daemon.accept_subscribe(id).await;

        let (_, sent) = daemon.next().await;
        assert_eq!(sent, unsubscribe_aapl());
    }

    /// So is one whose caller was told that no answer came in time.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_timed_out_subscribe_that_is_later_accepted_is_unsubscribed() {
        let (handle, mut daemon) = handle_and_daemon();
        let given_up = handle.request(&subscribe_aapl()).await.unwrap_err();
        assert!(matches!(given_up, ClientError::TimedOut), "{given_up:?}");
        let (id, _) = daemon.next().await;

        daemon.accept_subscribe(id).await;

        let (_, sent) = daemon.next().await;
        assert_eq!(sent, unsubscribe_aapl());
    }

    /// So is one dropped after its answer was delivered and before it was read.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_dropped_with_its_answer_unread_is_unsubscribed() {
        let (handle, mut daemon) = handle_and_daemon();
        let subscribe = subscribe_aapl();
        let mut call = Box::pin(handle.request(&subscribe));
        assert!(futures::poll!(&mut call).is_pending());
        let (id, _) = daemon.next().await;
        daemon.accept_subscribe(id).await;
        daemon.ping_is_next(&handle).await;

        drop(call);

        // Queued behind the drop, so sent behind what it undoes.
        handle.fire(Request::Ping);
        let (_, sent) = daemon.next().await;
        assert_eq!(sent, unsubscribe_aapl());
    }

    /// A pair nobody was told of is given back, though the last answer about
    /// it was `already_so`: the caller that opened it had gone, and the one
    /// told it was open already dropped that answer unread.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn an_already_so_dropped_unread_gives_back_a_pair_nobody_holds() {
        let (handle, mut daemon) = handle_and_daemon();
        let dropped = asked_and_dropped(&handle, &mut daemon, &subscribe_aapl()).await;
        let subscribe = subscribe_aapl();
        let mut again = Box::pin(handle.request(&subscribe));
        assert!(futures::poll!(&mut again).is_pending());
        let (id, _) = daemon.next().await;
        daemon.accept_subscribe(dropped).await;
        daemon.already_subscribed(id).await;
        daemon.ping_is_next(&handle).await;

        drop(again);

        // Queued behind the drop, so sent behind what it undoes.
        handle.fire(Request::Ping);
        let (_, sent) = daemon.next().await;
        assert_eq!(sent, unsubscribe_aapl());
    }

    /// The same `already_so` dropped unread leaves the pair to a caller that
    /// holds it.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn an_already_so_dropped_unread_leaves_a_held_pair_alone() {
        let (handle, mut daemon) = handle_and_daemon();
        let subscribe = subscribe_aapl();
        let accept = async {
            let (id, _) = daemon.next().await;
            daemon.accept_subscribe(id).await;
        };
        let (held, ()) = tokio::join!(handle.request(&subscribe), accept);
        assert!(held.unwrap().is_ok());
        let mut again = Box::pin(handle.request(&subscribe));
        assert!(futures::poll!(&mut again).is_pending());
        let (id, _) = daemon.next().await;
        daemon.already_subscribed(id).await;
        daemon.ping_is_next(&handle).await;

        drop(again);

        daemon.ping_is_next(&handle).await;
    }

    /// An unsubscribe the daemon refuses lets go of nothing, so the dropped
    /// subscribe sent before it is given back all the same, whichever of the
    /// two is answered first.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_dropped_subscribe_is_given_back_though_an_unsubscribe_was_refused() {
        for refused_first in [true, false] {
            let (handle, mut daemon) = handle_and_daemon();
            let dropped = asked_and_dropped(&handle, &mut daemon, &subscribe_aapl()).await;
            let unsubscribe = unsubscribe_aapl();
            let refuse = async {
                let (id, _) = daemon.next().await;
                if !refused_first {
                    daemon.accept_subscribe(dropped).await;
                }
                daemon.refuse(id, Code::TimedOut, Verdict::Later).await;
            };
            let (told, ()) = tokio::join!(handle.request(&unsubscribe), refuse);
            assert_eq!(told.unwrap().code, Some(Code::TimedOut));
            if refused_first {
                daemon.accept_subscribe(dropped).await;
            }

            let (_, sent) = daemon.next().await;
            assert_eq!(sent, unsubscribe_aapl(), "refused first: {refused_first}");
        }
    }

    /// A pair asked for again after the unclaimed subscribe, and granted, is
    /// not given back.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn an_unclaimed_subscribe_leaves_a_pair_asked_for_again() {
        let (handle, mut daemon) = handle_and_daemon();
        let dropped = asked_and_dropped(&handle, &mut daemon, &subscribe_aapl()).await;

        let answers = async {
            let (again, _) = daemon.next().await;
            daemon.accept_subscribe(dropped).await;
            daemon.already_subscribed(again).await;
        };
        let subscribe = subscribe_aapl();
        let (told, ()) = tokio::join!(handle.request(&subscribe), answers);
        assert_eq!(told.unwrap().verdict(), Some(Verdict::AlreadySo));

        daemon.ping_is_next(&handle).await;
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_refused_subscribe_nobody_waits_for_is_not_undone() {
        let (handle, mut daemon) = handle_and_daemon();
        let id = asked_and_dropped(&handle, &mut daemon, &subscribe_aapl()).await;

        daemon.refuse(id, Code::TimedOut, Verdict::Later).await;

        // The first may be sent ahead of the refusal being read; the second
        // is sent after it.
        daemon.ping_is_next(&handle).await;
        daemon.ping_is_next(&handle).await;
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_dropped_open_query_that_is_later_accepted_is_cancelled() {
        let (handle, mut daemon) = handle_and_daemon();
        let open = Request::OpenQuery {
            spec: aapl_history(),
        };
        let id = asked_and_dropped(&handle, &mut daemon, &open).await;

        daemon.answer(id, Reply::from_query(42, "svc")).await;

        let (_, sent) = daemon.next().await;
        assert_eq!(sent, Request::CancelQuery { query: 42 });
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn an_open_query_dropped_with_its_answer_unread_is_cancelled() {
        let (handle, mut daemon) = handle_and_daemon();
        let open = Request::OpenQuery {
            spec: aapl_history(),
        };
        let mut call = Box::pin(handle.request(&open));
        assert!(futures::poll!(&mut call).is_pending());
        let (id, _) = daemon.next().await;
        daemon.answer(id, Reply::from_query(42, "svc")).await;
        daemon.ping_is_next(&handle).await;

        drop(call);

        handle.fire(Request::Ping);
        let (_, sent) = daemon.next().await;
        assert_eq!(sent, Request::CancelQuery { query: 42 });
    }

    /// Run `test` with the clock paused and the one blocking thread held, so
    /// that no attach starts. The clock moves only by hand.
    #[cfg(unix)]
    fn with_no_blocking_thread(test: impl Future<Output = ()>) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .max_blocking_threads(1)
            .build()
            .unwrap();
        // Dropped before the runtime, which waits for its blocking thread.
        let (_release, held) = std::sync::mpsc::channel::<()>();
        runtime.spawn_blocking(move || held.recv());
        runtime.block_on(test);
    }

    /// Answer the request `call` has made with query 42, and poll `call` until
    /// it waits for the attach.
    #[cfg(unix)]
    async fn open_until_attaching<T>(
        mut call: std::pin::Pin<&mut impl Future<Output = T>>,
        handle: &ControlHandle,
        daemon: &mut Daemon,
    ) {
        let (id, _) = daemon.next().await;
        let version = datamancer_transport_iceoryx2::WIRE_VERSION;
        let service = format!("datamancerd/v{version}/data/42");
        daemon.answer(id, Reply::from_query(42, service)).await;
        daemon.ping_is_next(handle).await;
        // Takes the answer and asks for the attach.
        assert!(futures::poll!(&mut call).is_pending());
    }

    /// Check that the next request `daemon` reads cancels query 42.
    #[cfg(unix)]
    async fn assert_cancelled(handle: &ControlHandle, daemon: &mut Daemon) {
        handle.fire(Request::Ping);
        let (_, sent) = daemon.next().await;
        assert_eq!(sent, Request::CancelQuery { query: 42 });
    }

    /// A `query` dropped once the daemon has opened the query, and before its
    /// stream is attached, cancels it.
    #[cfg(unix)]
    #[test]
    fn a_query_dropped_while_attaching_is_cancelled() {
        use crate::client::Client as _;

        with_no_blocking_thread(async {
            let (client, handle, mut daemon) = client_and_daemon();
            let spec = aapl_history();
            let mut call = Box::pin(client.query(&spec));
            assert!(futures::poll!(&mut call).is_pending());
            open_until_attaching(call.as_mut(), &handle, &mut daemon).await;

            drop(call);

            assert_cancelled(&handle, &mut daemon).await;
        });
    }

    /// A `query` still attaching at the call limit, counted from the call, not
    /// from the daemon's answer, fails there and cancels the query.
    #[cfg(unix)]
    #[test]
    fn a_query_still_attaching_at_the_call_limit_times_out_and_is_cancelled() {
        use crate::client::Client as _;

        with_no_blocking_thread(async {
            let (client, handle, mut daemon) = client_and_daemon();
            let spec = aapl_history();
            let mut call = Box::pin(client.query(&spec));
            assert!(futures::poll!(&mut call).is_pending());
            let answered_after = Duration::from_secs(20);
            tokio::time::advance(answered_after).await;
            open_until_attaching(call.as_mut(), &handle, &mut daemon).await;

            let second = Duration::from_secs(1);
            let left = handle.figures.call().saturating_sub(answered_after);
            tokio::time::advance(left.saturating_sub(second)).await;
            assert!(futures::poll!(&mut call).is_pending(), "before the limit");
            tokio::time::advance(second * 2).await;
            let Some(Err(error)) = call.as_mut().now_or_never() else {
                panic!("the query outlives the call limit");
            };
            assert!(matches!(error, ClientError::TimedOut), "{error:?}");
            assert_cancelled(&handle, &mut daemon).await;
        });
    }

    /// A `query` still attaching when the connection ends fails with that end.
    #[cfg(unix)]
    #[test]
    fn a_query_still_attaching_ends_with_the_connection() {
        use crate::client::Client as _;

        with_no_blocking_thread(async {
            let (client, handle, mut daemon) = client_and_daemon();
            let spec = aapl_history();
            let mut call = Box::pin(client.query(&spec));
            assert!(futures::poll!(&mut call).is_pending());
            open_until_attaching(call.as_mut(), &handle, &mut daemon).await;

            drop(daemon);
            let end = handle.link.ended().await;

            let Some(Err(error)) = call.as_mut().now_or_never() else {
                panic!("the query outlives its connection");
            };
            let ClientError::Ended(told) = &error else {
                panic!("{error:?}");
            };
            assert_eq!(told, &end);
        });
    }

    /// A client, a handle to its control task, and the daemon it talks to.
    #[cfg(unix)]
    fn client_and_daemon() -> (super::Iceoryx2Client, ControlHandle, Daemon) {
        let (handle, daemon) = handle_and_daemon();
        (client_over(handle.clone()), handle, daemon)
    }

    /// A call does not wait for another on the same client: the second is
    /// answered while the first still waits.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn two_calls_on_one_client_run_at_once() {
        use crate::client::Client as _;

        let (client, _handle, mut daemon) = client_and_daemon();
        let held = tokio::spawn({
            let client = client.clone();
            async move { client.snapshot().await }
        });
        let (first, asked) = daemon.next().await;
        assert_eq!(asked, Request::Snapshot);
        let answer = async {
            let (second, asked) = daemon.next().await;
            assert_eq!(asked, Request::CancelQuery { query: 1 });
            daemon.answer(second, Reply::ok()).await;
        };
        let (second, ()) = tokio::join!(client.cancel_query(1), answer);
        second.unwrap();
        assert!(!held.is_finished(), "the first call was answered");
        daemon.refuse(first, Code::Internal, Verdict::Later).await;
        assert!(held.await.unwrap().is_err());
    }

    /// Two clones subscribe one pair at once, and one of them drops its call.
    /// The pair stays while the other holds it, whichever of the two opened
    /// it, and is given back when neither does.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn overlapping_subscribes_on_two_clones_keep_the_pair_one_of_them_holds() {
        use crate::client::Client as _;

        let spec = aapl_trades();
        // Which of the calls, in the order they are sent, are dropped.
        for dropped in [[true, false], [false, true], [true, true]] {
            let (client, handle, mut daemon) = client_and_daemon();
            let other = client.clone();
            let mut first = Some(Box::pin(client.subscribe(&spec)));
            let mut second = Some(Box::pin(other.subscribe(&spec)));
            assert!(futures::poll!(first.as_mut().unwrap()).is_pending());
            assert!(futures::poll!(second.as_mut().unwrap()).is_pending());
            let (first_id, _) = daemon.next().await;
            let (second_id, _) = daemon.next().await;
            if dropped[0] {
                first = None;
            }
            if dropped[1] {
                second = None;
            }

            daemon.accept_subscribe(first_id).await;
            daemon.already_subscribed(second_id).await;

            if let Some(first) = first {
                first.await.expect("the first opened the pair");
            }
            if let Some(second) = second {
                let told = second.await.unwrap_err();
                assert!(
                    matches!(&told, ClientError::Refused(r) if r.verdict == Verdict::AlreadySo),
                    "{told:?}"
                );
            }
            if dropped == [true, true] {
                let (_, sent) = daemon.next().await;
                assert_eq!(sent, unsubscribe_aapl());
            } else {
                daemon.ping_is_next(&handle).await;
            }
        }
    }

    /// A subscribe opens a pair, though not as asked, while a clone's subscribe
    /// of it is told that it is held. The pair stays for that clone, and is
    /// given back when there is none.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_scope_not_honored_keeps_the_pair_for_a_clone_told_it_is_held() {
        use crate::client::Client as _;

        let spec = aapl_trades().without_seed();
        for shared in [true, false] {
            let (client, handle, mut daemon) = client_and_daemon();
            let other = client.clone();
            let mut first = Box::pin(client.subscribe(&spec));
            assert!(futures::poll!(&mut first).is_pending());
            let (first_id, _) = daemon.next().await;
            if shared {
                let (told, ()) = tokio::join!(other.subscribe(&spec), async {
                    let (second_id, _) = daemon.next().await;
                    daemon.accept_subscribe(first_id).await;
                    daemon.already_subscribed(second_id).await;
                });
                let told = told.unwrap_err();
                assert_eq!(told.verdict(), Some(Verdict::AlreadySo), "{told:?}");
            } else {
                daemon.accept_subscribe(first_id).await;
            }

            let failed = first.await.unwrap_err();
            assert!(
                matches!(failed, ClientError::ScopeNotHonored { .. }),
                "{failed:?}"
            );
            if shared {
                daemon.ping_is_next(&handle).await;
            } else {
                let (_, sent) = daemon.next().await;
                assert_eq!(sent, unsubscribe_aapl());
            }
        }
    }

    /// The session goes on while a clone is left, and ends with the last one,
    /// though a query stream's handle still holds the connection.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn only_the_last_clone_dropped_ends_the_session() {
        let (client, handle, mut daemon) = client_and_daemon();
        let last = client.clone();

        drop(client);
        daemon.ping_is_next(&handle).await;

        drop(last);
        let (_, sent) = daemon.next().await;
        assert_eq!(sent, Request::Close);
    }

    /// A `close` after the first, of a clone included, returns, and so does
    /// one after the connection has ended. The drop that follows asks nothing.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_second_close_returns_and_asks_nothing_that_fails() {
        use crate::client::Client as _;

        let (client, handle, mut daemon) = client_and_daemon();
        for closing in [client.clone(), client.clone()] {
            let answer = async {
                let (id, sent) = daemon.next().await;
                assert_eq!(sent, Request::Close);
                // A daemon answers `ok` to the `close` of an ended session.
                daemon.answer(id, Reply::ok()).await;
            };
            tokio::join!(closing.close(), answer);
        }
        drop(daemon);
        client.close().await;
        assert_eq!(client.link().status(), LinkStatus::Ended(LinkEnd::Closed));
        drop(client);
        drop(handle);
    }

    /// Dropping a closed client fires a `close` that is not sent.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_closed_client_dropped_sends_nothing() {
        use crate::client::Client as _;

        let (client, handle, mut daemon) = client_and_daemon();
        let answer = async {
            let (id, _) = daemon.next().await;
            daemon.answer(id, Reply::ok()).await;
        };
        tokio::join!(client.close(), answer);
        drop(client);
        daemon.ping_is_next(&handle).await;
    }

    /// Three silent beats make the link unresponsive and end nothing: a call
    /// waiting then still gets its reply, which makes the link up again.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn three_missed_beats_read_unresponsive_and_end_nothing() {
        let (conn, daemon) = conn_and_daemon();
        let handle = ControlHandle::spawn(conn);
        let mut link = handle.link.clone();
        let asking = handle.clone();
        let call = tokio::spawn(async move { asking.request(&Request::Ping).await });
        let started = tokio::time::Instant::now();

        assert_eq!(link.changed().await, Some(LinkStatus::Unresponsive));
        let silent = started.elapsed();
        assert!(
            silent >= Duration::from_secs(3) && silent < Duration::from_secs(4),
            "{silent:?}"
        );
        assert!(!call.is_finished() && !handle.closed.load(Ordering::Relaxed));

        let (_read, mut write) = daemon.into_split();
        write.write_all(b"{\"ok\":true,\"id\":1}\n").await.unwrap();
        assert!(call.await.unwrap().unwrap().is_ok());
        assert_eq!(link.changed().await, Some(LinkStatus::Up));
    }

    /// A beat, a reply and a push this build does not know each prove the
    /// daemon alive.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn any_line_counts_as_a_beat() {
        let (conn, daemon) = conn_and_daemon();
        let handle = ControlHandle::spawn(conn);
        let (_read, mut write) = daemon.into_split();
        for line in [
            "{\"push\":\"beat\"}\n",
            "{\"ok\":true,\"id\":99}\n",
            "{\"push\":\"later-kind\"}\n",
        ] {
            tokio::time::sleep(Duration::from_millis(2_900)).await;
            assert_eq!(handle.link.status(), LinkStatus::Up, "before {line}");
            write.write_all(line.as_bytes()).await.unwrap();
        }
        tokio::time::sleep(Duration::from_millis(2_900)).await;
        assert_eq!(handle.link.status(), LinkStatus::Up);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(handle.link.status(), LinkStatus::Unresponsive);
    }

    /// The link and every caller, one waiting then and one that asks after,
    /// hear the same end: this side's close first, then the daemon's
    /// shutdown, then a loss.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn the_link_says_why_it_ended() {
        // Whether this side sends `close`, the daemon says `closing`, and it
        // reads what was sent before it hangs up. Unread requests make the
        // hang-up a connection reset on Linux.
        for (close, closing, read, expected) in [
            (false, false, true, "lost"),
            (false, false, false, "lost"),
            (false, true, true, "shutdown"),
            (false, true, false, "shutdown"),
            (true, false, true, "closed"),
            (true, true, true, "closed"),
            (true, true, false, "closed"),
        ] {
            let case = format!("close {close}, closing {closing}, read {read}");
            let (conn, mut daemon) = conn_and_daemon();
            let handle = ControlHandle::spawn(conn);
            let asking = handle.clone();
            let waiting = tokio::spawn(async move { asking.request(&Request::Ping).await });
            if close {
                handle.fire(Request::Close);
            }
            // The clock moves on only once both are written.
            tokio::time::sleep(Duration::from_millis(1)).await;
            if read {
                let mut lines = BufReader::new(&mut daemon).lines();
                for _ in 0..=usize::from(close) {
                    lines.next_line().await.unwrap().expect("a request");
                }
            }
            if closing {
                daemon.write_all(b"{\"push\":\"closing\"}\n").await.unwrap();
            }
            drop(daemon);

            let end = end_of(waiting.await.unwrap().unwrap_err());
            let named = match &end {
                LinkEnd::Closed => "closed",
                LinkEnd::Shutdown => "shutdown",
                LinkEnd::Unreadable { .. } => "unreadable",
                LinkEnd::Lost { .. } => "lost",
            };
            assert_eq!(named, expected, "{case}");
            assert_eq!(handle.link.status(), LinkStatus::Ended(end.clone()));
            let after = handle.request(&Request::Ping).await.unwrap_err();
            assert_eq!(end_of(after), end, "{case}");
        }
    }

    /// A control line that is not UTF-8 ends the link as unreadable, and as the
    /// daemon's shutdown if it had said it was closing. The caller waiting gets
    /// the same end.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn the_link_ends_unreadable_over_a_line_that_is_not_text() {
        for closing in [false, true] {
            let (conn, mut daemon) = conn_and_daemon();
            let handle = ControlHandle::spawn(conn);
            if closing {
                daemon.write_all(b"{\"push\":\"closing\"}\n").await.unwrap();
            }
            daemon.write_all(b"\xff\n").await.unwrap();
            let end = end_of(handle.request(&Request::Ping).await.unwrap_err());
            assert_eq!(handle.link.status(), LinkStatus::Ended(end.clone()));
            assert_eq!(end == LinkEnd::Shutdown, closing, "{end:?}");
            assert_eq!(
                matches!(end, LinkEnd::Unreadable { .. }),
                !closing,
                "{end:?}"
            );
        }
    }

    /// Letting go of the last handle ends the link as this side's close.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn the_last_handle_dropped_ends_the_link_closed() {
        let (conn, _daemon) = conn_and_daemon();
        let handle = ControlHandle::spawn(conn);
        let link = handle.link.clone();
        drop(handle);
        assert_eq!(link.ended().await, LinkEnd::Closed);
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
        assert_lost(err);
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
    async fn a_request_after_closing_says_the_daemon_shut_down() {
        for (lines, shut_down) in [("{\"push\":\"closing\"}\n", true), ("", false)] {
            let path = fake_uds_hanging_up_after(lines);
            let handle = handle_to(&path).await;
            assert!(seen_closed(&handle).await);
            let err = handle.request(&Request::ListQueries).await.unwrap_err();
            let end = end_of(err);
            assert_eq!(end == LinkEnd::Shutdown, shut_down, "{end:?}");
            assert_eq!(matches!(end, LinkEnd::Lost { .. }), !shut_down, "{end:?}");
        }
    }

    /// A caller already waiting when the daemon says it is closing and hangs
    /// up hears why too.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_request_in_flight_at_a_shutdown_says_the_daemon_shut_down() {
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
        assert_eq!(end_of(err), LinkEnd::Shutdown);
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
        assert_eq!(end_of(err), LinkEnd::Shutdown);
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
            assert_lost(result.unwrap_err());
        }
        assert!(handle.closed.load(Ordering::Relaxed));
    }

    /// A line that names no request is dropped with a warning that quotes
    /// none of it, and the caller waiting beside it still waits.
    #[cfg(unix)]
    #[test]
    fn a_line_that_names_no_request_is_warned_of_without_its_contents() {
        let mut state = super::ControlState::new(false);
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
        assert!(
            matches!(err, ClientError::Transport(Iceoryx2ClientError::Codec(_))),
            "{err:?}"
        );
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
        assert_lost(err);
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
        assert_lost(err);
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
            "datamancerd/v{}/data/{}",
            datamancer_transport_iceoryx2::WIRE_VERSION,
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
        let Err(err) = connected else {
            panic!("no publisher serves the service");
        };
        assert!(
            matches!(
                &err,
                ClientError::Transport(Iceoryx2ClientError::Transport(
                    TransportError::ServiceNotFound(_)
                ))
            ),
            "the attach is what fails: {err:?}"
        );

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

        let (client, mut events) = Iceoryx2Client::connect(Iceoryx2Config {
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
                matches!(next, Err(ClientError::Ended(LinkEnd::Lost { .. }))),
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
        ControlConn::over(read, write)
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
        assert_eq!(end_of(err), LinkEnd::Shutdown);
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

    /// What had arrived when a write fails is delivered: a caller whose reply
    /// is among it gets it, and the one whose request could not be written is
    /// told of the announced shutdown.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_write_delivers_what_had_arrived() {
        let (conn, mut daemon) =
            daemon_that_answers_and_closes(1, "{\"ok\":true,\"id\":1}\n{\"push\":\"closing\"}\n");
        let handle = ControlHandle::spawn(conn);
        let asking = handle.clone();
        let first = tokio::spawn(async move { asking.request(&Request::Ping).await });
        (&mut daemon.taken).await.unwrap();
        daemon.finish();
        let err = handle.request(&Request::Ping).await.unwrap_err();
        assert_eq!(end_of(err), LinkEnd::Shutdown);
        let reply = first.await.unwrap();
        assert!(reply.is_ok(), "{reply:?}");
        assert!(handle.closed.load(Ordering::Relaxed));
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
        let mut state = super::ControlState::new(false);
        let (whole, mut answered) = tokio::sync::oneshot::channel();
        let (part, mut unanswered) = tokio::sync::oneshot::channel();
        for (id, reply) in [(1, whole), (2, part)] {
            let waiter = super::Waiter {
                reply,
                leaves: super::Leaves::Nothing,
                lets_go: None,
            };
            state.pending.insert(RequestId::new(id), waiter);
        }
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
        assert_lost(err);
        assert!(seen_closed(&handle).await);
    }
}
