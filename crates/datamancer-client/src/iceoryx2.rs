//! The same-host iceoryx2 client: bundles the three attaches a consumer
//! needs — the UDS control connection (newline-JSON `hello`/`subscribe`/…),
//! which is the client's session, the shared-memory data + announcement
//! subscriber, and (via the UDS `snapshot` op) diagnostics — behind one
//! [`Client`] handle. The transport crate's `DataSubscriber` and the
//! diagnostics-plane subscriber remain public as lower-level escape hatches.

use std::collections::{HashMap, VecDeque};
use std::io::Cursor;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Poll, ready};
use std::time::Duration;

use datamancer_core::{
    ControlKind, Instrument, InstrumentCatalog, InstrumentEntry, MarketEvent, ProviderId,
    Subscribed, SystemSnapshot,
};
use datamancer_transport_iceoryx2::{DataServiceName, DataSubscriber, Polled, TransportError};
use futures::{FutureExt as _, Stream};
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
use crate::faults::stands;
use crate::health::{HealthReporter, HealthStream};
use crate::link::{LinkEnd, LinkReporter, LinkWatch};
use crate::pairs::{Met, Pair, Pairs, Says};
use crate::protocol::control::{
    Push, Reply, Request, RequestFrame, RequestId, ServerLine, check_request_length, control_line,
};
use crate::reply_lines::ReplyLines;
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

mod limit;
mod queries;

use limit::Limit;
use queries::{FetchEnd, Queries};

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
    /// The control socket cannot be used, and no daemon that starts changes
    /// that: its path does not fit a socket address, does not end in a file's
    /// name, leads through a symlink loop, a file or a directory this process
    /// may not search, or names something that is not a socket; a sandbox keeps
    /// this process from it; or on Windows this process may not use the control
    /// pipe.
    ///
    /// A unix socket whose own permissions keep this process out is an
    /// [`Self::Io`], since a daemon that starts replaces it.
    #[error("the control endpoint at {path} cannot be used: {source}", path = path.display())]
    EndpointUnusable {
        /// The control socket's path, or on Windows the pipe's name.
        path: PathBuf,
        /// What is wrong with it.
        #[source]
        source: std::io::Error,
    },
    /// No daemon answers at the control socket: nothing is there, or nothing
    /// listens on what is. macOS says the same of a daemon with too many
    /// connections waiting. On Windows, there is no such pipe.
    #[error("no daemon answers at {path}: {source}", path = path.display())]
    NotRunning {
        /// The control socket's path, or on Windows the pipe's name.
        path: PathBuf,
        /// How connecting to it failed.
        #[source]
        source: std::io::Error,
    },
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

#[cfg(feature = "feed")]
impl From<Iceoryx2ClientError> for crate::ConnectError {
    /// An [`Iceoryx2ClientError::VersionSkew`] and an
    /// [`Iceoryx2ClientError::EndpointUnusable`] are not retried, and are the
    /// causes of the same names. Every other failure is: an
    /// [`Iceoryx2ClientError::NotRunning`] as the cause of that name, and the
    /// rest as a [`ConnectCause::Transport`](crate::ConnectCause::Transport).
    fn from(err: Iceoryx2ClientError) -> Self {
        use crate::ConnectCause;
        match err {
            Iceoryx2ClientError::VersionSkew { daemon, client } => {
                Self::fatal(ConnectCause::VersionSkew { daemon, client })
            }
            Iceoryx2ClientError::EndpointUnusable { path, source } => {
                Self::fatal(ConnectCause::EndpointUnusable {
                    endpoint: path,
                    reason: source.to_string(),
                })
            }
            Iceoryx2ClientError::NotRunning { path, source } => {
                Self::retryable(ConnectCause::NotRunning {
                    endpoint: path,
                    reason: source.to_string(),
                })
            }
            Iceoryx2ClientError::Io(_)
            | Iceoryx2ClientError::Codec(_)
            | Iceoryx2ClientError::Protocol(_)
            | Iceoryx2ClientError::Transport(_)
            | Iceoryx2ClientError::Node(_) => {
                Self::retryable(ConnectCause::Transport(err.to_string()))
            }
        }
    }
}

impl Iceoryx2ClientError {
    /// Why the control endpoint at `path` could not be connected to:
    /// [`Self::EndpointUnusable`] for a `fault` that [stands](stands), but for
    /// the `EACCES` of a unix socket this process may not open, which a daemon
    /// that starts replaces. Of the sandboxes that allow no socket, those that
    /// answer `EPERM` are told apart from that.
    ///
    /// [`Self::NotRunning`] is for "not found" and "refused" alone. Any other
    /// fault, that `EACCES` and being out of file handles among them, does not
    /// tell whether a daemon runs, and is an [`Self::Io`].
    pub(crate) fn unconnected(path: &Path, fault: std::io::Error) -> Self {
        use std::io::ErrorKind::{ConnectionRefused, NotFound};

        const EACCES: i32 = 13;
        let replaced = cfg!(unix) && fault.raw_os_error() == Some(EACCES);
        if stands(&fault) && !replaced {
            Self::unusable(path, fault)
        } else if matches!(fault.kind(), NotFound | ConnectionRefused) {
            Self::NotRunning {
                path: path.to_path_buf(),
                source: fault,
            }
        } else {
            Self::Io(fault)
        }
    }

    fn unusable(path: &Path, source: std::io::Error) -> Self {
        Self::EndpointUnusable {
            path: path.to_path_buf(),
            source,
        }
    }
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
            // The call given up on may be watching.
            self.control.forget_query(self.query);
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
        opened.control.forget_query(opened.query);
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
/// `poll_interval` after an empty poll, until a `SessionClosing` is forwarded,
/// the consumer drops its receiver, or the service's stream ends. Whatever
/// `wrap` maps to `None` is not forwarded. Every poll error ends the stream,
/// [`TransportError::Announcement`] included; a poll that met one has
/// already handed out what it resolved, as [`DataSubscriber::poll`] says.
///
/// What `feed` still holds when the service's stream ends is lost, as
/// [`Iceoryx2Client`] states, and [`warn_stranded`] logs its count. A close
/// carries that count as [`Polled::Closed`]'s `stranded`; the other ends read
/// [`Feed::held`], which is the same count. How the stream ended is forwarded
/// last, and returned. After a `SessionClosing`, or with the receiver dropped,
/// none of this happens: nothing follows it.
///
/// A killed daemon never ends its service, so the stream also ends once
/// `control_closed` is set and a poll begun after that comes back empty,
/// having forwarded what was published before that poll. A daemon that
/// closed the connection in a drain that ran to its end, or died, publishes
/// nothing later. A drain cut off at the exit deadline keeps no such order:
/// what it publishes after the connection closes is not read, and neither is
/// what a daemon still alive publishes after the connection ended for
/// another reason (a read error on its side, or this side having given up on
/// a closing session, say).
fn forward_events<T>(
    feed: &mut impl Feed,
    items: &mpsc::Sender<T>,
    wrap: fn(Forwarded) -> Option<T>,
    control_closed: &AtomicBool,
    poll_interval: Duration,
) -> Option<StreamEnd> {
    let (end, stranded) = loop {
        // Acquire pairs with the control task's Release store, so a poll
        // begun after the close was seen also sees what the close followed.
        let closed_before_this_poll = control_closed.load(Ordering::Acquire);
        match feed.poll() {
            Ok(Polled::Events(polled)) if polled.is_empty() && closed_before_this_poll => {
                break (StreamEnd::ControlClosed, feed.held());
            }
            Ok(Polled::Events(polled)) if polled.is_empty() => {
                // With no events flowing `blocking_send`'s error can never
                // fire, so an idle pass checks for a consumer that vanished.
                if items.is_closed() {
                    return None;
                }
                std::thread::sleep(poll_interval);
            }
            Ok(Polled::Events(polled)) => match send_events(polled, items, wrap) {
                Sent::All => {}
                Sent::Last | Sent::Unwanted => return None,
            },
            Ok(Polled::Closed { stranded }) => break (StreamEnd::Closed, stranded),
            Err(e) => break (StreamEnd::Failed(e), feed.held()),
        }
    };
    warn_stranded(stranded, end.why());
    if let Some(item) = wrap(Err(end.clone())) {
        let _ = items.blocking_send(item);
    }
    Some(end)
}

/// [Forward](forward_events) a session's events from `feed` into `items`.
///
/// The stream carries events only, so a failed receive is logged and told on
/// `receive_failed`, which has the control task end the connection. This then
/// returns, which ends the stream, once `control_closed` says the link has
/// ended. With the consumer's receiver dropped nobody misses the events: the
/// failure is told to nobody, and nothing is waited for.
fn forward_live(
    feed: &mut impl Feed,
    items: &mpsc::Sender<MarketEvent>,
    receive_failed: oneshot::Sender<TransportError>,
    control_closed: &AtomicBool,
    poll_interval: Duration,
) {
    let end = forward_events(feed, items, Result::ok, control_closed, poll_interval);
    let Some(StreamEnd::Failed(error)) = end else {
        return;
    };
    if items.is_closed() {
        return;
    }
    tracing::warn!(%error, "receiving from the data service failed; the connection ends");
    // Refused when the connection has ended already, or its task is going.
    let _ = receive_failed.send(error);
    while !control_closed.load(Ordering::Acquire) && !items.is_closed() {
        std::thread::sleep(poll_interval);
    }
}

/// What became of events sent to a consumer.
enum Sent {
    All,
    /// They held the terminal `SessionClosing`, which was sent last.
    Last,
    /// The consumer has dropped its receiver.
    Unwanted,
}

/// Send `events` into `items` through `wrap`, in order, up to a
/// `SessionClosing`.
fn send_events<T>(
    events: Vec<MarketEvent>,
    items: &mpsc::Sender<T>,
    wrap: fn(Forwarded) -> Option<T>,
) -> Sent {
    for event in events {
        let last = is_session_closing(&event);
        if let Some(item) = wrap(Ok(event))
            && items.blocking_send(item).is_err()
        {
            return Sent::Unwanted;
        }
        if last {
            return Sent::Last;
        }
    }
    Sent::All
}

/// Whether `event` is the terminal control of its stream.
fn is_session_closing(event: &MarketEvent) -> bool {
    matches!(event, MarketEvent::Control(c) if c.kind == ControlKind::SessionClosing)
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

/// Connect to the control socket at `path`.
///
/// # Errors
///
/// As [`Iceoryx2ClientError::unconnected`] says of the fault connecting gives,
/// and [`Iceoryx2ClientError::EndpointUnusable`] for three that fault does not
/// tell: `path` does not end in a file's name, what it names, symlinks followed,
/// is there and is not a socket, or a directory on it may not be searched.
#[cfg(unix)]
pub(crate) async fn connect_socket(path: &Path) -> Result<UnixStream, Iceoryx2ClientError> {
    use std::io::{Error, ErrorKind};
    use std::os::unix::fs::FileTypeExt as _;

    const EACCES: i32 = 13;

    let unusable = |kind, why: &str| Iceoryx2ClientError::unusable(path, Error::new(kind, why));
    UnixStream::connect(path).await.map_err(|fault| {
        if let Err(nameless) = crate::paths::file_name_it_ends_in(path) {
            return Iceoryx2ClientError::unusable(path, nameless);
        }
        match std::fs::metadata(path) {
            Ok(found) if !found.file_type().is_socket() => unusable(
                ErrorKind::InvalidInput,
                "the path is there and is not a socket",
            ),
            // A connect that gave another fault got past every directory, and a
            // sandbox that hides the path answers the look with another code.
            Err(hidden) if [&fault, &hidden].map(Error::raw_os_error) == [Some(EACCES); 2] => {
                unusable(
                    ErrorKind::PermissionDenied,
                    "a directory on the path may not be searched",
                )
            }
            _ => Iceoryx2ClientError::unconnected(path, fault),
        }
    })
}

/// Whether `error` says only that the peer closed the connection. Linux reports
/// a close that left lines of ours unread as a reset, after what the peer had
/// written is read.
pub(crate) fn hung_up(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionReset};
    matches!(error.kind(), BrokenPipe | ConnectionReset)
}

/// Write a request's `line` to a daemon that may have closed the connection
/// already, as one that refuses it does. What such a daemon wrote first is
/// still to be read, so finding that it [hung up](hung_up) is no failure here:
/// that error is returned as `Some`, for a caller that then reads no answer.
pub(crate) async fn write_request(
    write: &mut (impl tokio::io::AsyncWrite + Unpin),
    line: &[u8],
) -> std::io::Result<Option<std::io::Error>> {
    match write.write_all(line).await {
        Ok(()) => Ok(None),
        Err(e) if hung_up(&e) => Ok(Some(e)),
        Err(e) => Err(e),
    }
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
        let stream = connect_socket(path).await?;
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
        let buf = request_line(req)?;
        write_request(&mut self.write, &buf)
            .await
            .map_err(|e| ClientError::Transport(e.into()))?;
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
                Ok(ServerLine::Push(
                    Push::Beat { .. } | Push::QueryEnd { .. } | Push::Health { .. } | Push::Unknown,
                )) => {}
                Err(unreadable) => return Err(ClientError::Transport(unreadable.source.into())),
            }
        }
        Err(ClientError::Ended(daemon_end(
            self.closing,
            LinkEnd::lost(HUNG_UP),
        )))
    }
}

/// The line of `request`, unless it is longer than the daemon takes.
fn request_line(
    request: &impl serde::Serialize,
) -> Result<Zeroizing<Box<[u8]>>, ClientError<Iceoryx2ClientError>> {
    let line = control_line(request).map_err(Iceoryx2ClientError::from)?;
    check_request_length(line.len() - 1)?;
    Ok(line)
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

/// The end that a failed receive from the data service is: a malformed
/// announcement is [`LinkEnd::Unreadable`].
fn receive_failure(error: &TransportError) -> LinkEnd {
    if let TransportError::Announcement(cause) = error {
        LinkEnd::unreadable(format!("{error}: {cause}"))
    } else {
        LinkEnd::lost(format!("receiving from the data service failed: {error}"))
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
    /// The session watched, which it stays.
    Health,
}

impl Leaves {
    /// What `request` leaves held.
    fn by(request: &Request) -> Self {
        match request {
            Request::Subscribe { spec } => Self::Pair((spec.instrument.clone(), spec.kind)),
            Request::OpenQuery { .. } => Self::Query,
            Request::WatchHealth => Self::Health,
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
    /// Tell `told` how the fetch of `query` ended, once the daemon has.
    Watch {
        query: QueryId,
        told: oneshot::Sender<FetchEnd>,
    },
    /// Nobody will ask how the fetch of this query ended.
    Forget(QueryId),
}

/// A request sent and not yet answered.
struct Waiter {
    reply: ReplySender,
    /// Later callers of a `watch-health`, who wait for its one answer.
    joined: Vec<ReplySender>,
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
    /// The queries opened, and what was told of their ends.
    queries: Queries,
    /// Tells the health streams. It has a view once a `watch-health` was
    /// answered.
    health: HealthReporter,
    /// Requests that take back what unclaimed answers left held, to be sent
    /// before any command queued since.
    undo: VecDeque<Request>,
    /// Commands received while a request was being written.
    queued: VecDeque<ControlCmd>,
    /// The line of the request taken last, read up to what is written of it.
    unsent: Cursor<Zeroizing<Box<[u8]>>>,
    /// Whether this side is ending the session: a `close` was received, or
    /// every handle has gone.
    closed_here: bool,
    /// See [`ControlConn::closing`].
    closing: bool,
}

impl ControlState {
    fn new(closing: bool, health: HealthReporter) -> Self {
        Self {
            next_id: RequestId::new(1),
            pending: HashMap::new(),
            pairs: Pairs::default(),
            queries: Queries::default(),
            health,
            undo: VecDeque::new(),
            queued: VecDeque::new(),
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

    /// Whether the session is ending, whichever side ends it: the daemon then
    /// closes the connection once the session's tail is published.
    fn is_ending(&self) -> bool {
        self.closed_here || self.closing
    }

    /// Whether the request taken last is written whole, so that another may
    /// be taken.
    fn all_sent(&self) -> bool {
        self.unsent.position() >= self.unsent.get_ref().len() as u64
    }

    /// Queue `cmd` behind the commands before it. A `close` counts from here,
    /// however long the daemon takes to read what is ahead of it. A command
    /// that writes nothing is carried out at once.
    fn receive(&mut self, cmd: ControlCmd) {
        match &cmd {
            ControlCmd::Watch { .. } | ControlCmd::Forget(_) => return self.take(cmd),
            // The client was dropped after a `close`: the session is ending.
            ControlCmd::Fire(Request::Close) if self.closed_here => return,
            ControlCmd::Fire(Request::Close)
            | ControlCmd::Request {
                request: Request::Close,
                ..
            } => self.closed_here = true,
            _ => {}
        }
        self.queued.push_back(cmd);
    }

    /// Take what is queued, undos first, until a request is to be written or
    /// nothing is left.
    fn take_queued(&mut self) {
        while self.all_sent() {
            if let Some(request) = self.undo.pop_front() {
                self.send(request, None);
            } else if let Some(cmd) = self.queued.pop_front() {
                self.take(cmd);
            } else {
                return;
            }
        }
    }

    /// Carry out `cmd`: [send](Self::send) its request, take back what an
    /// unread answer left held, or see to who is told of a query's end. A
    /// request whose caller has given up is not sent, unless it is a `close`,
    /// from which the session counts as ending here.
    fn take(&mut self, cmd: ControlCmd) {
        match cmd {
            ControlCmd::Request { request, reply }
                if reply.is_closed() && request != Request::Close => {}
            ControlCmd::Request {
                request: Request::WatchHealth,
                reply,
            } => self.watch_health(reply),
            ControlCmd::Request { request, reply } => self.send(request, Some(reply)),
            ControlCmd::Fire(request) => self.send(request, None),
            ControlCmd::Unread { id, leaves, query } => match leaves {
                Leaves::Pair(pair) => {
                    if self.pairs.unread(&pair, id) {
                        self.give_back(pair);
                    }
                }
                Leaves::Query => self.cancel(query),
                Leaves::Health | Leaves::Nothing => {}
            },
            ControlCmd::Watch { query, told } => self.queries.watch(query, told),
            ControlCmd::Forget(query) => self.queries.forget(query),
        }
    }

    /// Have `reply` told of the session's health. One `watch-health` is sent
    /// for every caller, whether or not the first still waits, and none once it
    /// was answered with a view: the daemon may refuse one that comes before the
    /// last is answered. One that failed is sent again. One never answered, a
    /// reply that names no request being none, is joined until the link ends.
    fn watch_health(&mut self, reply: ReplySender) {
        let mut waiters = self.pending.values_mut();
        if let Some(view) = self.health.latest() {
            let _ = reply.send(Ok(Reply::from_health(view)));
        } else if let Some(asked) = waiters.find(|waiter| waiter.leaves == Leaves::Health) {
            asked.joined.retain(|joined| !joined.is_closed());
            asked.joined.push(reply);
        } else {
            self.send(Request::WatchHealth, Some(reply));
        }
    }

    /// Queue `request` for writing with the next id, keeping the caller's
    /// reply sender, if it has one, under that id. A request that does not
    /// encode, or is too long, is answered to its caller and not sent. The end
    /// of a query to be cancelled is kept for a stream that waits for it, and
    /// for nobody else. Called only once the request before it is
    /// [written whole](Self::all_sent), since its line takes that one's place.
    fn send(&mut self, request: Request, reply: Option<ReplySender>) {
        debug_assert!(self.all_sent(), "a request is still being written");
        let id = self.next_id;
        self.next_id = RequestId::new(id.get() + 1);
        if let Request::CancelQuery { query } = &request {
            self.queries.cancelled(*query);
        }
        let leaves = Leaves::by(&request);
        let lets_go = match &request {
            Request::Unsubscribe { spec } => Some((spec.instrument.clone(), spec.kind)),
            _ => None,
        };
        match request_line(&RequestFrame::new(id, request)) {
            Ok(line) => {
                self.unsent = Cursor::new(line);
                if let Some(reply) = reply {
                    if let (Leaves::Pair(pair), _) | (_, Some(pair)) = (&leaves, &lets_go) {
                        self.pairs.asked(pair.clone());
                    }
                    let waiter = Waiter {
                        reply,
                        joined: Vec::new(),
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
                    let _ = reply.send(Err(e));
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
    /// whether its pair was let go. A query opened has a place for its end from
    /// here on: the daemon can tell the end right behind this answer. The view
    /// that answers a `watch-health` goes to the health streams, whoever still
    /// waits for it, and ahead of them. A reply is for those that joined the
    /// request too. An unreadable one cannot be cloned, so it is the asker's, and
    /// they ask for themselves.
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
        if waiter.leaves == Leaves::Query
            && answer.as_ref().is_ok_and(Reply::is_ok)
            && let Some(query) = query
        {
            self.queries.opened(query);
        }
        if waiter.leaves == Leaves::Health
            && let Ok(reply) = &answer
            && reply.is_ok()
            && let Some(view) = reply.health()
        {
            self.health.tell(view.clone());
        }
        for joined in waiter.joined {
            if let Ok(reply) = &answer {
                let _ = joined.send(Ok(reply.clone()));
            } else {
                self.queued.push_back(ControlCmd::Request {
                    request: Request::WatchHealth,
                    reply: joined,
                });
            }
        }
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
            Leaves::Query | Leaves::Health | Leaves::Nothing => {}
        }
    }

    /// Hand one line from the daemon to whoever waits for it, a query's end to
    /// its stream, a health view to every health stream, or record that the
    /// daemon is closing if it says so. A reply nobody waits for is dropped,
    /// once what it left held is [queued to be undone](Self::deliver), and so is
    /// a push of a kind this build does not know. A line that says no id, which
    /// may be the refusal a caller waits for, is dropped with a warning that
    /// quotes none of it.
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
            Ok(ServerLine::Push(Push::QueryEnd { query, outcome })) => {
                self.queries.ended(query, outcome);
                return;
            }
            Ok(ServerLine::Push(Push::Health { view })) => {
                self.health.tell(view);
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
/// daemon sends unasked, the one that says it is closing is recorded, one that
/// says how a query's fetch ended goes to that query's [stream](QueryStream),
/// or is kept until the stream [asks](Self::watch_query), one that carries a
/// health view goes to every [`HealthStream`], and the rest are dropped; each
/// of them, a beat above all, says the daemon is alive. The end of a query is
/// kept from its `open-query` reply on, until its stream has it or the query is
/// [forgotten](Self::forget_query), as it is when cancelled with no stream
/// waiting.
/// The task reads on until the daemon closes the connection, after a `close`
/// and after the last handle is dropped too: an event stream may still be
/// reading the session's tail, and learns from that close that it is whole. A
/// session that is ending, by a `close` from here or a `closing` from the
/// daemon, has the time of one [call](Figures::call) for it, which no beat
/// renews; the task then ends the connection itself.
///
/// The connection's end, a failed read or write, or a failed receive on the
/// session's [event stream](forward_live) ends the task: it reports the
/// [end](LinkEnd), and every caller still waiting then gets
/// [`ClientError::Ended`] with it, and the health streams end. After a failed
/// write the task sends nothing more, but first
/// [reads out](ControlLines::read_out) what the daemon had already sent.
///
/// The channel is **unbounded**: that makes [`ControlHandle::fire`] synchronous
/// and infallible while the task lives, which is what makes drop-cancellation
/// reliable. Volume is bounded in practice by in-flight queries plus concurrent
/// user calls.
#[derive(Clone)]
struct ControlHandle {
    tx: tokio::sync::mpsc::UnboundedSender<ControlCmd>,
    /// Set once the connection has ended, whichever side ended it, or once the
    /// control task has gone with its runtime.
    closed: Arc<AtomicBool>,
    /// The connection's status, which only the control task reports.
    link: LinkWatch,
    /// What a client's health streams are cloned from.
    health: HealthStream,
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
    /// sets `closed` once the connection has ended, which it sees at once,
    /// whether or not a request is in flight; the caller gives
    /// the flag so that a reader of it can start before the task. `figures`
    /// say how long the daemon may be silent and a call may wait. An error on
    /// `receive_failed` ends the connection.
    fn spawn_with(
        conn: ControlConn,
        closed: Arc<AtomicBool>,
        receive_failed: oneshot::Receiver<TransportError>,
        figures: Figures,
    ) -> Self {
        let (tx, rx) = mpsc::unbounded_channel::<ControlCmd>();
        let (reporter, link) = LinkWatch::channel(Some(figures.heartbeat));
        let (health_reporter, health) = HealthStream::channel(&link);
        tokio::spawn(run_control(
            EndReport {
                link: reporter,
                closed: SetOnDrop(Arc::clone(&closed)),
            },
            conn,
            rx,
            receive_failed,
            health_reporter,
            figures,
        ));
        Self {
            tx,
            closed,
            link,
            health,
            figures,
        }
    }

    /// `spawn_with` a flag of the task's own, a beat a second and answers
    /// within 35 s.
    #[cfg(all(test, unix))]
    fn spawn(conn: ControlConn) -> Self {
        Self::spawn_failing(conn).0
    }

    /// [`spawn`](Self::spawn), and where a failed receive is told.
    #[cfg(all(test, unix))]
    fn spawn_failing(conn: ControlConn) -> (Self, oneshot::Sender<TransportError>) {
        let (fail, receive_failed) = oneshot::channel();
        let figures = Figures {
            heartbeat: Duration::from_secs(1),
            answer_within: Duration::from_secs(35),
        };
        let closed = Arc::new(AtomicBool::new(false));
        let handle = Self::spawn_with(conn, closed, receive_failed, figures);
        (handle, fail)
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

    /// How the fetch of `query`, which this client opened, ends, once the
    /// daemon tells it, or at once if it has. Fails once the link has ended or
    /// the query is forgotten, with nothing told by then.
    fn watch_query(&self, query: QueryId) -> oneshot::Receiver<FetchEnd> {
        let (told, end) = oneshot::channel();
        let _ = self.tx.send(ControlCmd::Watch { query, told });
        end
    }

    /// Have the control task keep nothing of `query`, whose end nobody will
    /// ask for. Callable from `Drop`, as [`fire`](Self::fire) is.
    fn forget_query(&self, query: QueryId) {
        let _ = self.tx.send(ControlCmd::Forget(query));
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

/// Sets its flag when dropped, so a task that holds it sets the flag however it
/// ends, its runtime's shutdown included.
struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

/// Where the connection's end is told. The fields drop in this order, so
/// however the control task ends, the link has ended before a stream does.
struct EndReport {
    link: LinkReporter,
    /// Lets go of the event streams, which end once what is published is read.
    closed: SetOnDrop,
}

/// Drive the control connection `conn` until it ends, telling `report` of its
/// status and `health` of the daemon's health; [`ControlHandle`] states the
/// rules. An error on `receive_failed` says that the session's events can be
/// received no more.
async fn run_control(
    report: EndReport,
    conn: ControlConn,
    mut commands: mpsc::UnboundedReceiver<ControlCmd>,
    receive_failed: oneshot::Receiver<TransportError>,
    health: HealthReporter,
    figures: Figures,
) {
    let ControlConn {
        mut lines,
        mut write,
        closing,
    } = conn;
    let mut state = ControlState::new(closing, health);
    // Pending for good once its sender is dropped.
    let mut receive_failed = receive_failed.fuse();
    let mut heard = tokio::time::Instant::now();
    let mut silent = false;
    let mut handles = true;
    // When this side ends the connection of a session that is ending.
    let mut give_up = None;
    let (seen, write_failed) = loop {
        state.take_queued();
        if state.is_ending() && give_up.is_none() {
            give_up = Some(tokio::time::Instant::now() + figures.call());
        }
        tokio::select! {
            // The connection first, so replies are not held up by requests,
            // and a line already received is read before the silence or the
            // time to give up is judged. A line already in the socket may
            // still not be seen here before a write finds the daemon gone.
            biased;
            line = lines.next() => match line {
                Ok(Some(line)) => {
                    heard = tokio::time::Instant::now();
                    silent = false;
                    report.link.up();
                    state.route(&line);
                }
                // The daemon hung up or died.
                Ok(None) => break (LinkEnd::lost(HUNG_UP), false),
                Err(e) => break (read_failure(&e), false),
            },
            // Closing the connection has the daemon end the session, which is
            // of no use without its events.
            Ok(e) = &mut receive_failed => break (receive_failure(&e), false),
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
            command = commands.recv(), if handles => {
                if let Some(command) = command {
                    state.receive(command);
                } else {
                    handles = false;
                    state.closed_here = true;
                }
            }
            () = tokio::time::sleep_until(heard + figures.silence()), if !silent => {
                silent = true;
                report.link.unresponsive();
            }
            () = tokio::time::sleep_until(give_up.unwrap_or(heard)), if give_up.is_some() => {
                tracing::warn!("the daemon kept the connection of an ended session open");
                break (LinkEnd::lost("the daemon did not close the connection in time"), false);
            }
        }
    };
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
    // reported before any stream or caller is let go, so each finds it.
    let EndReport { link, closed } = report;
    link.end(state.end(seen));
    // Every caller gets that end: one waiting for its reply or already queued
    // from its dropped reply sender, a later one from the closed channel.
    // Closing and then receiving to the end reaches a command sent while the
    // channel closed; dropping the receiver alone could leave one unanswered,
    // its caller waiting for good.
    commands.close();
    while let Some(command) = commands.recv().await {
        // Ahead of the streams' end: a query stream that finds the link ended
        // looks once for what it was told.
        if matches!(command, ControlCmd::Watch { .. }) {
            state.take(command);
        }
    }
    drop(closed);
    // With it go the callers still waiting and the query streams not told.
    drop(state);
}

/// Attach to the data service `service` and stream what `forward` sends from its
/// subscriber. The stream ends when `forward` returns.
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
    event_buffer: usize,
    forward: impl FnOnce(&mut DataSubscriber, &mpsc::Sender<T>) + Send + 'static,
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
        forward(&mut subscriber, &ev_tx);
    });

    match attach_rx.await {
        Ok(Ok(())) => Ok(ReceiverStream::new(ev_rx)),
        Ok(Err(e)) => Err(e),
        Err(_) => Err(Iceoryx2ClientError::Node(
            "shm-attach task ended without reporting a result".to_string(),
        )),
    }
}

/// How far a [`QueryStream`] has come.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum QueryState {
    /// Nothing says the daemon has finished with the query.
    InFlight,
    /// The stream yielded its terminal `SessionClosing`, and waits to be told
    /// that the fetch has ended.
    Delivered,
    /// The events ended without a terminal one, and the stream waits to be
    /// told why.
    Unfinished,
    /// Receiving failed, which was yielded last. The daemon may still be
    /// publishing.
    Failed,
    /// Nothing more is yielded.
    Ended,
}

/// A bounded historical event stream.
///
/// It yields the query's events and ends after its terminal
/// [`ControlKind::SessionClosing`], which means the whole range was delivered.
/// If the query does not get that far, the last item is the error that ended
/// it:
///
/// - [`ClientError::Refused`], with the daemon's refusal, when the daemon says
///   that the query ended on an error;
/// - [`ClientError::QueryDropped`] when it stopped the query early for another
///   reason, of which the variant has the list, or the link or the wait for
///   the daemon's word ended with no refusal told;
/// - [`ClientError::Transport`] when receiving failed or an announcement was
///   malformed ([`TransportError::Announcement`]).
///
/// Events already published always come first. A query whose control connection
/// closes, a killed daemon's included, yields them and then ends the same way:
/// cleanly if they held its terminal event, with the error if not.
///
/// The daemon tells how the query ended on the control connection, apart from
/// the events. Once the events have ended, the stream waits for that, or for
/// the link's end, before it yields its last error or, after a terminal event,
/// ends. Nothing told after a terminal event changes that ending. The wait
/// lasts at most
/// [as long as a call waits for its answer](ClientError::TimedOut), counted
/// from the end of the events, whether or not any runtime is driven; a stream
/// told nothing by then ends without it. What the daemon tells is read on the
/// runtime `connect` was called on, so while that runtime is not driven the
/// stream is told nothing. If the system cannot start the thread that times the
/// wait, the stream does not wait, and ends with what it was told by then, if
/// anything.
///
/// **Dropping this stream cancels the query** — an abandoned backtest must not
/// keep the daemon fetching. The drop does not wait for the daemon's answer. A
/// stream whose events the daemon ended, by a [`ControlKind::SessionClosing`]
/// or without one, sends no cancel: the daemon has finished with that query.
/// One that ended with [`ClientError::Transport`] does cancel, since the daemon
/// may still be publishing. So does one whose events stopped because this
/// client's own receiving thread was gone, unless the stream was told how the
/// query ended.
pub struct QueryStream {
    inner: ReceiverStream<Forwarded>,
    id: QueryId,
    control: ControlHandle,
    state: QueryState,
    /// Whether the subscriber thread was gone with no word of an end, and the
    /// fetch's end is not told: the daemon may still be fetching.
    cut_short: bool,
    /// How the fetch ended. Not polled again once it has resolved: the state
    /// is `Ended` from then on.
    told: oneshot::Receiver<FetchEnd>,
    /// When to stop waiting to be told, while the stream waits for that. Its
    /// drop ends the thread it may have.
    give_up: Option<Limit>,
}

impl QueryStream {
    /// The events have ended, as `state` says: wait to be told of the fetch's
    /// end, for as long as a [call](Figures::call) waits.
    fn events_ended(&mut self, state: QueryState) {
        self.state = state;
        self.give_up = Some(Limit::new(self.control.figures.call()));
    }

    /// What is told of the fetch's end: nothing once the link has ended or the
    /// wait is over. Resolves once.
    fn poll_told(&mut self, cx: &mut std::task::Context<'_>) -> Poll<Option<FetchEnd>> {
        if let Poll::Ready(told) = Pin::new(&mut self.told).poll(cx) {
            self.give_up = None;
            return Poll::Ready(told.ok());
        }
        if let Some(give_up) = &mut self.give_up {
            ready!(give_up.poll(cx));
            self.give_up = None;
            // The word may be there all the same: `poll` keeps it from a task
            // that has spent its cooperative budget, and `try_recv` does not.
            let told = self.told.try_recv();
            if told == Err(oneshot::error::TryRecvError::Empty)
                && self.state == QueryState::Unfinished
            {
                tracing::warn!(
                    query = self.id,
                    "the daemon did not say how the query ended"
                );
            }
            return Poll::Ready(told.ok());
        }
        Poll::Pending
    }

    /// The last item of a query that did not deliver its terminal event, by
    /// what was `told` of its fetch, if anything was.
    fn unfinished(&self, told: Option<FetchEnd>) -> ClientError<Iceoryx2ClientError> {
        match told {
            Some(Err(refusal)) => ClientError::Refused(refusal),
            Some(Ok(())) | None => ClientError::QueryDropped { query: self.id },
        }
    }
}

impl Stream for QueryStream {
    type Item = Result<MarketEvent, ClientError<Iceoryx2ClientError>>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        loop {
            match self.state {
                QueryState::InFlight => match ready!(Pin::new(&mut self.inner).poll_next(cx)) {
                    Some(Ok(event)) => {
                        if is_session_closing(&event) {
                            self.events_ended(QueryState::Delivered);
                        }
                        return Poll::Ready(Some(Ok(event)));
                    }
                    Some(Err(StreamEnd::Closed)) => self.events_ended(QueryState::Unfinished),
                    // The subscriber thread is gone, and what it had not
                    // forwarded with it.
                    None => {
                        self.events_ended(QueryState::Unfinished);
                        self.cut_short = true;
                    }
                    Some(Err(StreamEnd::ControlClosed)) => {
                        self.state = QueryState::Ended;
                        // The link has ended, so what was not told by now
                        // never is.
                        let told = self.told.try_recv().ok();
                        return Poll::Ready(Some(Err(self.unfinished(told))));
                    }
                    Some(Err(StreamEnd::Failed(e))) => {
                        self.state = QueryState::Failed;
                        return Poll::Ready(Some(Err(ClientError::Transport(e.into()))));
                    }
                },
                QueryState::Delivered => {
                    // The whole range came, whatever is told of the fetch.
                    let _ = ready!(self.poll_told(cx));
                    self.state = QueryState::Ended;
                }
                QueryState::Unfinished => {
                    let told = ready!(self.poll_told(cx));
                    self.state = QueryState::Ended;
                    self.cut_short &= told.is_none();
                    return Poll::Ready(Some(Err(self.unfinished(told))));
                }
                QueryState::Failed | QueryState::Ended => return Poll::Ready(None),
            }
        }
    }
}

impl Drop for QueryStream {
    fn drop(&mut self) {
        self.control.forget_query(self.id);
        // `fire` only queues the request, on the control task's unbounded
        // channel, so nothing here has to await. A query the daemon has
        // finished with is not cancelled: it would only answer
        // `unknown_query`, which is log noise.
        if self.cut_short || matches!(self.state, QueryState::InFlight | QueryState::Failed) {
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
///   count, the `stranded` of [`Polled::Closed`].
/// - A reader that takes nothing for
///   [`STALL_LIMIT`](datamancer_core::STALL_LIMIT) is given up on, as the
///   WebSocket surface drops a reader that stops: the daemon ends its session,
///   the event it stalled on and everything after it are lost, and its
///   stream ends once it has read what was queued, with no `Gap` and no
///   `SessionClosing`, and the daemon closes the control connection after it.
///   Any other publish that fails ends the session the same way, as does a
///   session that fails inside the daemon: what it had not published is lost.
/// - What this client had not received when a receive failed or an announcement
///   was malformed, either of which ends the stream.
/// - What the daemon had not published when the control connection ended. A
///   killed daemon never publishes it, and what one still running publishes
///   later is not read.
/// - What a reader is too slow to take once its session is ending. The daemon
///   queues the rest of the session for publishing, for up to two seconds in
///   all, then has up to two more in all to publish what is left of that queue,
///   and waits within them for the reader to make room. A daemon that is
///   shutting down also stops both after half of what is left of its
///   `shutdown_timeout_secs` when it starts to close its sessions. Whatever is
///   not published by then is lost, the terminal `SessionClosing` with it,
///   however steadily the reader reads.
///
/// An event stream that yields `SessionClosing` lost nothing in any of these
/// ways.
///
/// The control connection is the client's session. The daemon tells on it how
/// the fetch of each query ended, which that query's [`QueryStream`] waits for.
/// When the session ends, its queries still running are cancelled, with nothing
/// told of them, and the daemon closes the connection.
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
/// The event stream ends in one of four ways:
///
/// - It yields the terminal `SessionClosing`, which nothing follows. The daemon
///   publishes it last when this client is [closed](Client::close), when its
///   last clone is dropped, and when the daemon shuts down. The link is usually
///   still up at that moment: the daemon closes the connection after it.
/// - The daemon drops the session's service without one. What it had published
///   is delivered first. The daemon closes the connection after this too, so
///   the link can still be up.
/// - A receive fails or an announcement is malformed. Every event the client
///   can resolve is delivered first: what it had received, resolved by
///   announcements received before and after the failing one. The client logs
///   the failure at `warn` and closes the control connection, so the session
///   ends, its queries with it. The link always reads
///   [`Ended`](crate::LinkStatus::Ended) by then: [`LinkEnd::Lost`] with the
///   failure as its reason, or [`LinkEnd::Unreadable`] for a malformed
///   announcement, unless the session was ending already. A receive
///   that fails once the consumer has dropped the event stream ends nothing:
///   the connection, the session and its queries go on.
/// - The control connection has ended, and what the daemon had published is
///   delivered, so a killed daemon's stream ends too. The link always reads
///   [`Ended`](crate::LinkStatus::Ended) by then. The end is seen by a
///   task on the runtime [`connect`](Client::connect) was called on: while
///   that runtime is not being driven (a current-thread runtime between two
///   `block_on` calls), it is not seen and the streams stay open.
///
/// The daemon closes the connection of a session that is ending once it has
/// published the session's tail, or given up on the rest, and this client holds
/// the connection open until then, dropped or not. It waits for as long as a
/// call waits for its answer, from its own close or from the daemon's word that
/// it is shutting down, whether or not the daemon beats. After that it ends the
/// connection itself, and what the daemon publishes later is not read.
///
/// [`link`](Client::link) says how the connection stands, and once it has
/// ended, why. A daemon not heard from for
/// [`MISSED_BEATS`](LinkWatch::MISSED_BEATS) of its beats is
/// [`Unresponsive`](crate::LinkStatus::Unresponsive) there, which ends no
/// stream and no call. However the stream ends, a consumer can see the link's
/// end before it has read the stream's last events, which are still to be read.
/// One whose stream ended while the link was up, and that asks why, waits for
/// [the link's end](LinkWatch::ended): the daemon closes the connection after
/// both of the endings that leave it up.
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
    /// Sleep between empty shm polls; carried past `connect` so a later
    /// [`Client::query`] can spawn its own subscriber with the same cadence.
    poll_interval: Duration,
    /// Bound on locally buffered, not-yet-consumed events for a subscriber
    /// spawned after `connect` (i.e. a query's channel).
    event_buffer: usize,
}

/// Dropping the last clone of a client ends its session, and with it every
/// query of the client still running. As after a [`close`](Client::close), the
/// event stream yields the rest of the session and the daemon's terminal
/// [`SessionClosing`](ControlKind::SessionClosing). A runtime shut down before
/// that ends the stream with what the daemon had published.
///
/// The control connection lives in a task behind a cloneable handle, and a
/// [`QueryStream`] holds one of those clones without borrowing the client — so
/// `let (id, s) = client.query(&spec).await?; drop(client);` leaves the socket
/// open for as long as the query stream is held, and no EOF tells the daemon
/// to end the session. The end is asked for explicitly instead: a
/// fire-and-forget `close` on the unbounded channel (synchronous, so it is
/// callable from `Drop`). The control task sends nothing for it after a
/// [`close`](Client::close).
impl Drop for Inner {
    fn drop(&mut self) {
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
    /// - [`ClientError::RequestTooLong`] when the client's name makes a `hello`
    ///   longer than the daemon reads. None is sent.
    /// - [`ClientError::Transport`] with [`Iceoryx2ClientError::VersionSkew`]
    ///   when the daemon is of a version this client does not talk to. A
    ///   daemon that does not know `hello` refuses it `bad_request`; it is
    ///   then sent a `ping` on the same connection, and the error is the skew
    ///   if that reads an incompatible version, and the refusal otherwise.
    /// - [`ClientError::Ended`] when the daemon closes the connection before it
    ///   answers.
    /// - [`ClientError::Transport`] with
    ///   [`Iceoryx2ClientError::EndpointUnusable`] when the control socket
    ///   cannot be used, whatever daemon starts.
    /// - [`ClientError::Transport`] with [`Iceoryx2ClientError::NotRunning`] when
    ///   no daemon answers there.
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

        // The live stream ends when the control task sees the connection
        // close. The task starts only after the attach, so a failed attach
        // drops `control` here and the connection closes before `connect`
        // returns; the flag is made first for the forwarder to read.
        let control_closed = Arc::new(AtomicBool::new(false));
        let (fail, receive_failed) = oneshot::channel();
        // Shm attach (node create + subscriber open) must surface as a
        // `connect` failure, not an eprintln plus a silently-ended stream —
        // the spec's error contract treats it as a `ClientError::Transport`.
        let events = spawn_subscriber(service, cfg.event_buffer, {
            let control_closed = Arc::clone(&control_closed);
            move |feed, items| {
                forward_live(feed, items, fail, &control_closed, cfg.poll_interval);
            }
        })
        .await
        .map_err(ClientError::Transport)?;

        Ok((
            Iceoryx2Client(Arc::new(Inner {
                control: ControlHandle::spawn_with(
                    control,
                    control_closed,
                    receive_failed,
                    figures,
                ),
                version,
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

    /// Ask the daemon to end the session, whose event stream reads on.
    ///
    /// The event stream yields every event the daemon still publishes for the
    /// session, then the terminal
    /// [`SessionClosing`](ControlKind::SessionClosing), and ends. A stream that
    /// ends without it lost its tail in one of the ways [`Iceoryx2Client`]
    /// lists, a reader too slow for the daemon's limits among them.
    ///
    /// Read the stream to its end, or drop it. One left unread slows the
    /// daemon's teardown and loses its tail, and with its buffer full it holds
    /// a blocking thread of the runtime, whose shutdown waits for that thread.
    ///
    /// Dropping the client's last clone does the same. The daemon cancels the
    /// queries still running: each ends as [`QueryStream`] says.
    async fn close(&self) {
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

    async fn watch_health(&self) -> Result<HealthStream, ClientError<Self::Error>> {
        // The control task hands the view itself to the streams.
        let reply = self.control_request(&Request::WatchHealth).await?;
        if reply.health().is_none() {
            return Err(ClientError::Transport(Iceoryx2ClientError::Protocol(
                "ok watch-health reply missing health payload".to_string(),
            )));
        }
        Ok(self.0.control.health.clone())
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
        let told = self.0.control.watch_query(id);
        let service = reply.service.ok_or_else(|| {
            ClientError::Transport(Iceoryx2ClientError::Protocol(
                "open-query reply missing service name".to_string(),
            ))
        })?;
        let service = service
            .parse::<DataServiceName>()
            .map_err(|e| ClientError::Transport(Iceoryx2ClientError::Transport(e)))?;
        let control_closed = Arc::clone(&self.0.control.closed);
        let poll_interval = self.0.poll_interval;
        let forward = move |feed: &mut DataSubscriber, items: &mpsc::Sender<Forwarded>| {
            forward_events(feed, items, Some, &control_closed, poll_interval);
        };
        let attached = tokio::select! {
            // An attach that is made stands, though the connection has ended:
            // its stream delivers what the daemon had published.
            biased;
            attached = spawn_subscriber(service, self.0.event_buffer, forward) => attached,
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
                state: QueryState::InFlight,
                cut_short: false,
                told,
                give_up: None,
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
    /// admin calls too (see `crate::app::AdminHandle`), whose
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

    #[cfg(feature = "feed")]
    #[test]
    fn a_version_skew_met_at_connect_is_not_retried() {
        use crate::{ConnectCause, ConnectError};

        type Failure = crate::ClientError<super::Iceoryx2ClientError>;

        let skew = Failure::Transport(super::check_version("0.0.1").unwrap_err());
        let io =
            Failure::Transport(std::io::Error::from(std::io::ErrorKind::ConnectionReset).into());

        let skew = ConnectError::from(skew);
        let io = ConnectError::from(io);

        assert!(!skew.retry);
        assert!(
            matches!(&skew.cause, ConnectCause::VersionSkew { daemon, .. } if daemon == "0.0.1"),
            "{skew:?}"
        );
        assert!(io.retry);
        assert!(matches!(io.cause, ConnectCause::Transport(_)), "{io:?}");
    }

    /// A dead daemon's socket, and one that may not be opened, are retried though
    /// a sandbox keeps this process from looking at them. The test runs itself
    /// again in one.
    #[cfg(all(target_os = "macos", feature = "feed"))]
    #[tokio::test]
    async fn a_socket_that_may_not_be_looked_at_is_retried() {
        use std::os::unix::fs::PermissionsExt as _;

        use crate::{Attach, Connect as _};

        const SOCKET: &str = "DATAMANCER_TEST_SANDBOXED_SOCKET";
        if let Some(socket) = std::env::var_os(SOCKET) {
            let socket = std::path::PathBuf::from(socket);
            let look = std::fs::metadata(&socket).expect_err("the sandbox hides it");
            assert_eq!(look.kind(), std::io::ErrorKind::PermissionDenied);
            let config = super::Iceoryx2Config::new(socket, "sandboxed");
            let mut attach = Attach::<super::Iceoryx2Client>::new(config);
            let err = attach.connect(1).await.expect_err("no daemon");
            assert!(err.retry, "{err:?}");
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap();
        let [dead, closed] = ["dead.sock", "closed.sock"].map(|name| root.join(name));
        drop(std::os::unix::net::UnixListener::bind(&dead).unwrap());
        let _listener = std::os::unix::net::UnixListener::bind(&closed).unwrap();
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
        let profile = format!(
            r#"(version 1)(allow default)(deny file-read-metadata (subpath "{}"))"#,
            root.display()
        );
        for socket in [dead, closed] {
            let again = std::process::Command::new("/usr/bin/sandbox-exec")
                .args(["-p", &profile])
                .arg(std::env::current_exe().unwrap())
                .arg("a_socket_that_may_not_be_looked_at_is_retried")
                .env(SOCKET, &socket)
                .output()
                .unwrap();
            let said = String::from_utf8_lossy(&again.stdout);
            assert!(again.status.success(), "{said}");
            assert!(said.contains("1 passed"), "{said}");
        }
    }

    /// Each of the rest may be met with a daemon running: the socket's own
    /// permissions, being out of file handles, and a daemon that is busy.
    #[test]
    fn a_connect_that_does_not_tell_whether_a_daemon_runs_is_an_io_error() {
        use std::io::{Error, ErrorKind};

        let path = std::path::Path::new("/tmp/d.sock");
        for kind in [ErrorKind::NotFound, ErrorKind::ConnectionRefused] {
            let fault = super::Iceoryx2ClientError::unconnected(path, kind.into());
            assert!(
                matches!(&fault, super::Iceoryx2ClientError::NotRunning { path: at, .. }
                    if at == path),
                "{fault:?}"
            );
        }
        let mut others: Vec<Error> = vec![ErrorKind::WouldBlock.into()];
        if cfg!(unix) {
            others.extend([13, 24].map(Error::from_raw_os_error));
        }
        for other in others {
            let fault = super::Iceoryx2ClientError::unconnected(path, other);
            assert!(
                matches!(fault, super::Iceoryx2ClientError::Io(_)),
                "{fault:?}"
            );
        }
    }

    /// A daemon may yet bind an absent socket or replace one that may not be
    /// opened, and never bind one whose path is too long, leads through a
    /// regular file or a directory that may not be searched, or names something
    /// that is not a socket. What a dead daemon
    /// left is a socket, by whatever name.
    #[cfg(all(unix, feature = "feed"))]
    #[tokio::test]
    async fn attaching_is_retried_unless_the_sockets_path_is_unusable() {
        use std::os::unix::fs::PermissionsExt as _;

        use crate::{Attach, Connect as _, ConnectCause, ConnectError};

        async fn attach_to(socket: &std::path::Path) -> ConnectError {
            let config = super::Iceoryx2Config::new(socket, "no-daemon");
            let mut attach = Attach::<super::Iceoryx2Client>::new(config);
            attach.connect(1).await.expect_err("no daemon")
        }

        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("plain");
        std::fs::write(&plain, "not a directory").unwrap();
        let closed = dir.path().join("closed.sock");
        let _listener = std::os::unix::net::UnixListener::bind(&closed).unwrap();
        std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o000)).unwrap();
        let stale = dir.path().join("stale.sock");
        drop(std::os::unix::net::UnixListener::bind(&stale).unwrap());
        let [stale_alias, plain_alias] =
            ["stale-alias", "plain-alias"].map(|name| dir.path().join(name));
        std::os::unix::fs::symlink(&stale, &stale_alias).unwrap();
        std::os::unix::fs::symlink(&plain, &plain_alias).unwrap();
        let hidden = dir.path().join("hidden");
        std::fs::create_dir(&hidden).unwrap();
        std::fs::set_permissions(&hidden, std::fs::Permissions::from_mode(0o600)).unwrap();
        let absent = dir.path().join("control.sock");
        // It fits a socket address, and the longer path a daemon binds first does
        // not. A daemon may serve the same socket by a shorter name.
        let room = 100 - dir.path().as_os_str().len() - 1;
        for socket in [
            absent,
            stale,
            stale_alias,
            dir.path().join("s".repeat(room)),
            dir.path().join("gone/control.sock"),
        ] {
            let err = attach_to(&socket).await;
            assert!(err.retry, "{}: {err:?}", socket.display());
            assert!(
                matches!(&err.cause, ConnectCause::NotRunning { endpoint, .. }
                    if *endpoint == socket),
                "{err:?}"
            );
        }
        // A daemon may be running behind it.
        let err = attach_to(&closed).await;
        assert!(err.retry, "{err:?}");
        assert!(matches!(err.cause, ConnectCause::Transport(_)), "{err:?}");
        for socket in [
            hidden.join("control.sock"),
            dir.path().join("control.sock/"),
            dir.path().join("s".repeat(200)),
            plain.join("control.sock"),
            plain,
            plain_alias,
            dir.path().to_path_buf(),
        ] {
            let err = attach_to(&socket).await;
            assert!(!err.retry, "{}: {err:?}", socket.display());
            assert!(
                matches!(&err.cause, ConnectCause::EndpointUnusable { endpoint, .. }
                    if *endpoint == socket),
                "{err:?}"
            );
        }
    }

    #[cfg(unix)]
    use super::Iceoryx2ClientError;
    #[cfg(unix)]
    use super::{
        ControlConn, ControlHandle, Feed, FetchEnd, Forwarded, QueryState, QueryStream, StreamEnd,
        abandon_attach, attach_error, forward_events, forward_live,
    };
    #[cfg(unix)]
    use crate::client::Client as _;
    #[cfg(unix)]
    use crate::codes::{Code, Refusal, Verdict};
    #[cfg(unix)]
    use crate::error::ClientError;
    #[cfg(unix)]
    use crate::health::HealthStream;
    #[cfg(unix)]
    use crate::health::tests::{assert_waits, view};
    #[cfg(unix)]
    use crate::link::{LinkEnd, LinkStatus, LinkWatch};
    #[cfg(unix)]
    use crate::protocol::control::tests::{assert_too_long, request_of_length};
    #[cfg(unix)]
    use crate::protocol::control::{
        MAX_REQUEST_LINE, Push, Reply, Request, RequestFrame, RequestId,
    };
    #[cfg(unix)]
    use datamancer_core::{Control, ControlKind, MarketEvent, Seq, Timestamp};
    #[cfg(unix)]
    use datamancer_transport_iceoryx2::{Polled, SymbolDecodeError, TransportError};
    #[cfg(unix)]
    use futures::{FutureExt as _, StreamExt as _};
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
        Reply::welcome(env!("CARGO_PKG_VERSION"), Some(service.into()))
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
        let reply = Reply::welcome("999.0.0", Some("dm/1-2/v6/data/0".to_string()));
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
    async fn closing_over_a_failed_connection_returns() {
        use crate::client::Client as _;

        // A fake daemon that accepts and immediately hangs up: the
        // `close` round-trip fails, the connection ending before any reply
        // line arrives.
        let path = fake_uds(vec![]);
        let control = ControlConn::connect(&path).await.unwrap();
        let client = client_over(ControlHandle::spawn(control));
        client.close().await;
        // `Closed` if the `close` was received before the hang-up was seen, `Lost`
        // if not.
        let status = client.link().status();
        assert!(
            matches!(
                status,
                LinkStatus::Ended(LinkEnd::Closed | LinkEnd::Lost { .. })
            ),
            "{status:?}"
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

    /// A request one byte over the longest line is refused here, the `hello` among
    /// them: nothing is sent or kept of it, and the session goes on to send one of
    /// just that length.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_request_over_the_line_limit_is_refused_and_not_sent() {
        let (path, seen) = fake_uds_recording(vec![Reply::ok()]);
        let mut conn = ControlConn::connect(&path).await.unwrap();
        // Longer than its line will be, which carries no id.
        let hello = request_of_length(MAX_REQUEST_LINE + 100);
        let refused = conn.request(&hello).await;
        assert!(
            matches!(&refused, Err(ClientError::RequestTooLong { .. })),
            "{refused:?}"
        );
        let handle = ControlHandle::spawn(conn);

        let refused = handle
            .request(&request_of_length(MAX_REQUEST_LINE + 1))
            .await;

        assert_too_long(&refused);
        let longest = handle.request(&request_of_length(MAX_REQUEST_LINE)).await;
        assert!(longest.expect("answered").is_ok());
        let sent: Vec<usize> = seen.lock().unwrap().iter().map(String::len).collect();
        assert_eq!(sent, [MAX_REQUEST_LINE]);
    }

    /// The control task keeps nothing of a request it refuses for its length.
    #[cfg(unix)]
    #[test]
    fn a_request_over_the_line_limit_leaves_nothing_pending() {
        let (_reporter, link) = LinkWatch::channel(None);
        let mut state = super::ControlState::new(false, HealthStream::channel(&link).0);
        let (reply, mut answer) = tokio::sync::oneshot::channel();
        state.receive(super::ControlCmd::Request {
            request: request_of_length(MAX_REQUEST_LINE + 1),
            reply,
        });

        state.take_queued();

        assert!(state.all_sent() && state.pending.is_empty() && state.queued.is_empty());
        assert_too_long(&answer.try_recv().expect("answered at once"));
    }

    /// A stream of query 42 in `state`, where its subscriber thread forwards,
    /// and where the end of its fetch is told.
    #[cfg(unix)]
    fn query_stream_for_tests(
        control: ControlHandle,
        state: QueryState,
    ) -> (
        QueryStream,
        tokio::sync::mpsc::Sender<Forwarded>,
        tokio::sync::oneshot::Sender<FetchEnd>,
    ) {
        let (tx, rx) = tokio::sync::mpsc::channel(4);
        let (tell, told) = tokio::sync::oneshot::channel();
        let stream = QueryStream {
            inner: ReceiverStream::new(rx),
            id: 42,
            control,
            state,
            cut_short: false,
            told,
            give_up: None,
        };
        (stream, tx, tell)
    }

    /// Everything a query stream yields when its subscriber thread forwards
    /// `forwarded` and ends, and the stream itself, whose end is checked to
    /// last. The end of its fetch is `told` before it is read; `None` is the
    /// link's end, with nothing told.
    #[cfg(unix)]
    async fn query_stream_fed(
        control: &ControlHandle,
        forwarded: Vec<Forwarded>,
        told: Option<FetchEnd>,
    ) -> (
        Vec<Result<MarketEvent, ClientError<Iceoryx2ClientError>>>,
        QueryStream,
    ) {
        use futures::StreamExt as _;
        let (mut stream, tx, tell) = query_stream_for_tests(control.clone(), QueryState::InFlight);
        match told {
            Some(end) => tell.send(end).unwrap(),
            None => drop(tell),
        }
        for item in forwarded {
            tx.send(item).await.unwrap();
        }
        drop(tx);
        let mut yielded = Vec::new();
        while let Some(item) = stream.next().await {
            yielded.push(item);
        }
        assert!(stream.next().await.is_none(), "the end is not the last");
        (yielded, stream)
    }

    /// The refusal of a query whose fetch failed.
    #[cfg(unix)]
    fn fetch_failed() -> Refusal {
        Refusal::new(Code::Provider, Verdict::Later, "no history")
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
            control_closed,
        )
    }

    /// Forward what `feed` polls through `wrap` into a channel, until the
    /// stream ends; returns what the channel received.
    #[cfg(unix)]
    fn forward_feed<T>(
        feed: &mut impl Feed,
        wrap: fn(Forwarded) -> Option<T>,
        control_closed: &AtomicBool,
    ) -> Vec<T> {
        let (tx, mut rx) = tokio::sync::mpsc::channel(8);
        forward_events(feed, &tx, wrap, control_closed, std::time::Duration::ZERO);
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

    /// However a service's stream ends, samples still held are warned of with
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

    /// A consumer that drops its receiver ends the forwarding, at an empty poll
    /// as well as at one with events for it, and is told nothing: the script
    /// panics at a poll past its end.
    #[cfg(unix)]
    #[test]
    fn a_dropped_consumer_ends_the_forwarding() {
        for polled in [Vec::new(), vec![trade(1)]] {
            let mut feed = ScriptFeed {
                polls: vec![Ok(Polled::Events(polled))].into_iter(),
                during_poll: || (),
                held: 1,
            };
            let (items, consumer) = tokio::sync::mpsc::channel(8);
            drop(consumer);
            let log = logged(|| {
                forward_events(
                    &mut feed,
                    &items,
                    Some,
                    &AtomicBool::new(false),
                    std::time::Duration::ZERO,
                );
            });
            assert!(!log.contains("stranded"), "{log:?}");
        }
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
                Ok(Polled::Events(vec![trade(1)])),
                Ok(Polled::Events(Vec::new())),
                Ok(Polled::Closed { stranded: 0 }),
            ],
            Some,
        );
        assert_eq!(received, vec![Ok(trade(1)), Err(StreamEnd::Closed)]);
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
                Ok(Polled::Events(vec![trade(1)])),
                Ok(Polled::Closed { stranded: 0 }),
            ],
            Result::ok,
        );
        assert_eq!(received, vec![trade(1)]);
    }

    /// Nothing told after the terminal event changes the ending.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_query_closed_after_session_closing_ends_without_an_error() {
        for told in [Some(Ok(())), Some(Err(fetch_failed())), None] {
            let (handle, mut daemon) = handle_and_daemon();
            let forwarded = vec![Ok(session_closing_event()), Err(StreamEnd::Closed)];
            let (yielded, stream) = query_stream_fed(&handle, forwarded, told).await;
            assert!(
                matches!(yielded.as_slice(), [Ok(MarketEvent::Control(_))]),
                "{yielded:?}"
            );

            drop(stream);
            daemon.ping_is_next(&handle).await;
        }
    }

    /// With no terminal event and no refusal told, the query was dropped,
    /// whether its end was told or the link ended first.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_query_closed_without_session_closing_ends_with_query_dropped() {
        for told in [Some(Ok(())), None] {
            let (handle, mut daemon) = handle_and_daemon();
            let (yielded, stream) =
                query_stream_fed(&handle, vec![Err(StreamEnd::Closed)], told).await;
            assert!(
                matches!(
                    yielded.as_slice(),
                    [Err(ClientError::QueryDropped { query: 42 })]
                ),
                "{yielded:?}"
            );

            drop(stream);
            // The daemon dropped the query, so nothing is cancelled.
            daemon.ping_is_next(&handle).await;
        }
    }

    /// Whether the refusal is told before the service closes or after, the
    /// events come first and the refusal is the last item.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_failed_query_yields_its_events_then_the_refusal_then_ends() {
        use futures::StreamExt as _;

        for told_first in [true, false] {
            let (handle, mut daemon) = handle_and_daemon();
            let (mut stream, tx, tell) =
                query_stream_for_tests(handle.clone(), QueryState::InFlight);
            let mut tell = Some(tell);
            if told_first {
                tell.take().unwrap().send(Err(fetch_failed())).unwrap();
            }
            tx.send(Ok(trade(1))).await.unwrap();
            tx.send(Err(StreamEnd::Closed)).await.unwrap();
            drop(tx);

            assert!(matches!(stream.next().await, Some(Ok(event)) if event == trade(1)));
            if let Some(tell) = tell {
                assert!(futures::poll!(stream.next()).is_pending());
                tell.send(Err(fetch_failed())).unwrap();
            }
            let last = stream.next().await;
            assert!(
                matches!(&last, Some(Err(ClientError::Refused(r))) if *r == fetch_failed()),
                "{last:?}"
            );
            assert!(stream.next().await.is_none());
            assert!(stream.next().await.is_none(), "the end is not the last");

            drop(stream);
            daemon.ping_is_next(&handle).await;
        }
    }

    /// The stream of a query delivered whole ends once the fetch's end is told
    /// too, whichever comes first.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_delivered_query_ends_clean_on_query_end_and_the_terminal_event() {
        use futures::StreamExt as _;

        for told_first in [true, false] {
            let (handle, _daemon) = handle_and_daemon();
            let (mut stream, tx, tell) = query_stream_for_tests(handle, QueryState::InFlight);
            let mut tell = Some(tell);
            if told_first {
                tell.take().unwrap().send(Ok(())).unwrap();
            }
            tx.send(Ok(session_closing_event())).await.unwrap();
            assert!(matches!(stream.next().await, Some(Ok(_))));

            if let Some(tell) = tell {
                assert!(futures::poll!(stream.next()).is_pending());
                tell.send(Ok(())).unwrap();
            }
            assert!(matches!(
                futures::poll!(stream.next()),
                std::task::Poll::Ready(None)
            ));
            assert!(stream.next().await.is_none(), "the end is not the last");
        }
    }

    /// What was told of the fetch does not hide a failed receive.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_query_whose_receive_fails_ends_with_the_failure_and_is_cancelled_on_drop() {
        let (handle, mut daemon) = handle_and_daemon();
        let failure = TransportError::Receive("receive failed".to_string());
        let forwarded = vec![Err(StreamEnd::Failed(failure.clone()))];
        let (yielded, stream) =
            query_stream_fed(&handle, forwarded, Some(Err(fetch_failed()))).await;
        assert!(matches!(
            yielded.as_slice(),
            [Err(ClientError::Transport(Iceoryx2ClientError::Transport(e)))] if *e == failure
        ));

        drop(stream);
        assert_cancelled(&handle, &mut daemon).await;
    }

    /// Have `handle` open query 42 of `daemon`.
    #[cfg(unix)]
    async fn open_query_42(handle: &ControlHandle, daemon: &mut Daemon) {
        let open = Request::OpenQuery {
            spec: aapl_history(),
        };
        let (opened, ()) = tokio::join!(handle.request(&open), async {
            let (id, _) = daemon.next().await;
            daemon.answer(id, Reply::from_query(42, "svc")).await;
        });
        assert_eq!(opened.unwrap().query(), Some(42));
    }

    /// What `watching` a query's end yields, within a minute: `None` when it is
    /// let go with nothing told.
    #[cfg(unix)]
    async fn told_by(watching: tokio::sync::oneshot::Receiver<FetchEnd>) -> Option<FetchEnd> {
        tokio::time::timeout(Duration::from_mins(1), watching)
            .await
            .expect("the watcher is told or let go")
            .ok()
    }

    /// Check that `handle` keeps no place for query 42, before an end told now
    /// and after: a watcher is let go with nothing told.
    #[cfg(unix)]
    async fn assert_forgotten(handle: &ControlHandle, daemon: &mut Daemon) {
        for _ in 0..2 {
            let mut watching = handle.watch_query(42);
            daemon.ping_is_next(handle).await;
            assert_eq!(
                watching.try_recv(),
                Err(tokio::sync::oneshot::error::TryRecvError::Closed)
            );
            daemon.push(&Push::query_end(42, Err(fetch_failed()))).await;
        }
    }

    /// The end of a fetch can arrive right behind the `open-query` reply,
    /// before the caller has taken the reply.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_query_end_before_its_stream_exists_is_not_lost() {
        let (handle, mut daemon) = handle_and_daemon();
        let open = Request::OpenQuery {
            spec: aapl_history(),
        };
        let mut call = Box::pin(handle.request(&open));
        assert!(futures::poll!(&mut call).is_pending());
        let (id, _) = daemon.next().await;
        daemon.answer(id, Reply::from_query(42, "svc")).await;
        daemon.push(&Push::query_end(42, Err(fetch_failed()))).await;
        daemon.ping_is_next(&handle).await;

        assert_eq!(call.await.unwrap().query(), Some(42));
        let end = told_by(handle.watch_query(42)).await;
        assert_eq!(end, Some(Err(fetch_failed())));
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_cancelled_query_is_forgotten() {
        let (handle, mut daemon) = handle_and_daemon();
        open_query_42(&handle, &mut daemon).await;

        handle.fire(Request::CancelQuery { query: 42 });

        let (_, sent) = daemon.next().await;
        assert_eq!(sent, Request::CancelQuery { query: 42 });
        assert_forgotten(&handle, &mut daemon).await;
    }

    /// A stream of query 42 that its control task tells of the fetch's end, and
    /// where its subscriber thread forwards.
    #[cfg(unix)]
    fn watching_stream(
        handle: &ControlHandle,
    ) -> (QueryStream, tokio::sync::mpsc::Sender<Forwarded>) {
        let (mut stream, tx, _) = query_stream_for_tests(handle.clone(), QueryState::InFlight);
        stream.told = handle.watch_query(42);
        (stream, tx)
    }

    /// Have `stream` wait half a second to be told of its query's end, and
    /// return that limit. The calls of the handle it came from keep theirs.
    #[cfg(unix)]
    fn shorten_wait(stream: &mut QueryStream) -> Duration {
        stream.control.figures = SHORT_CALLS;
        stream.control.figures.call()
    }

    /// A stream still held when its query is cancelled ends with what the
    /// daemon then tells: the refusal, if the query had ended on a failed fetch.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_stream_held_through_a_cancel_ends_with_what_is_told() {
        use futures::StreamExt as _;

        for told in [Ok(()), Err(fetch_failed())] {
            let (handle, mut daemon) = handle_and_daemon();
            open_query_42(&handle, &mut daemon).await;
            let (mut stream, tx) = watching_stream(&handle);
            handle.fire(Request::CancelQuery { query: 42 });
            let (_, sent) = daemon.next().await;
            assert_eq!(sent, Request::CancelQuery { query: 42 });
            tx.send(Err(StreamEnd::Closed)).await.unwrap();
            assert!(futures::poll!(stream.next()).is_pending());

            daemon.push(&Push::query_end(42, told.clone())).await;

            let last = stream.next().await;
            match (&last, told) {
                (Some(Err(ClientError::Refused(r))), Err(refusal)) => assert_eq!(*r, refusal),
                (Some(Err(ClientError::QueryDropped { query: 42 })), Ok(())) => {}
                (_, told) => panic!("told {told:?}: {last:?}"),
            }
            assert!(stream.next().await.is_none());
        }
    }

    /// A stream dropped in flight cancels its query and leaves no place behind,
    /// though it was watching.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_watching_stream_dropped_in_flight_has_its_query_forgotten() {
        let (handle, mut daemon) = handle_and_daemon();
        open_query_42(&handle, &mut daemon).await;
        let (stream, _tx) = watching_stream(&handle);

        drop(stream);

        let (_, sent) = daemon.next().await;
        assert_eq!(sent, Request::CancelQuery { query: 42 });
        assert_forgotten(&handle, &mut daemon).await;
    }

    /// A refusal the daemon told before the link ended is the stream's last
    /// item: one routed to a stream already watching, and one kept while the
    /// stream's watch still waits behind a request whose write finds the daemon
    /// gone.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_refusal_told_before_the_link_ended_is_the_last_item() {
        use futures::StreamExt as _;

        for watched_first in [true, false] {
            let (handle, mut daemon) = handle_and_daemon();
            open_query_42(&handle, &mut daemon).await;
            let refusal = Push::query_end(42, Err(fetch_failed()));
            let (stream, tx) = if watched_first {
                let watching = watching_stream(&handle);
                daemon.ping_is_next(&handle).await;
                daemon.push(&refusal).await;
                daemon.ping_is_next(&handle).await;
                watching
            } else {
                daemon.push(&refusal).await;
                handle.fire(Request::Ping);
                watching_stream(&handle)
            };

            drop(daemon);

            let closed = Arc::clone(&handle.closed);
            let reader = tokio::task::spawn_blocking(move || {
                forward_events(&mut SilentFeed, &tx, Some, &closed, Duration::ZERO)
            });
            let items: Vec<_> = stream.collect().await;
            assert!(
                matches!(items.as_slice(), [Err(ClientError::Refused(r))] if *r == fetch_failed()),
                "watched first {watched_first}: {items:?}"
            );
            assert_eq!(reader.await.unwrap(), Some(StreamEnd::ControlClosed));
        }
    }

    /// A stream whose subscriber thread is gone with no word of an end did not
    /// deliver everything, so it does not end clean.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_query_whose_forwarding_stops_short_ends_with_an_error() {
        for told in [None, Some(Ok(())), Some(Err(fetch_failed()))] {
            let (handle, _daemon) = handle_and_daemon();
            let refused = matches!(told, Some(Err(_)));
            let (yielded, _stream) = query_stream_fed(&handle, vec![Ok(trade(1))], told).await;
            match yielded.as_slice() {
                [Ok(_), Err(ClientError::Refused(r))] if refused => assert_eq!(*r, fetch_failed()),
                [Ok(_), Err(ClientError::QueryDropped { query: 42 })] if !refused => {}
                other => panic!("refused {refused}: {other:?}"),
            }
        }
    }

    /// The daemon may still be fetching for a stream whose subscriber thread is
    /// gone with no word of an end, so dropping it cancels the query, unless the
    /// daemon told the fetch's end.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_query_whose_forwarding_stops_short_is_cancelled_on_drop_unless_told_ended() {
        use futures::StreamExt as _;

        let (handle, mut daemon) = handle_and_daemon();
        let (mut stream, tx, _tell) = query_stream_for_tests(handle.clone(), QueryState::InFlight);
        drop(tx);
        assert!(futures::poll!(stream.next()).is_pending());
        drop(stream);
        assert_cancelled(&handle, &mut daemon).await;

        for told in [Ok(()), Err(fetch_failed())] {
            let (handle, mut daemon) = handle_and_daemon();
            let (_, stream) = query_stream_fed(&handle, vec![], Some(told)).await;
            drop(stream);
            daemon.ping_is_next(&handle).await;
        }
    }

    /// However its events ended short, a stream told nothing waits as long as a
    /// call does, says so in the log, and leaves no place behind.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_whose_end_is_never_told_is_dropped_after_a_calls_time() {
        use futures::StreamExt as _;

        for closed_by_daemon in [true, false] {
            let (handle, mut daemon) = handle_and_daemon();
            open_query_42(&handle, &mut daemon).await;
            let (mut stream, tx) = watching_stream(&handle);
            let limit = shorten_wait(&mut stream);
            if closed_by_daemon {
                tx.send(Err(StreamEnd::Closed)).await.unwrap();
            }
            drop(tx);

            let from = std::time::Instant::now();
            let mut last = None;
            let log = logged(|| {
                while last.is_none() && from.elapsed() < limit * 10 {
                    last = stream.next().now_or_never();
                    std::thread::sleep(Duration::from_millis(1));
                }
            });

            assert!(from.elapsed() >= limit, "ended before {limit:?}: {last:?}");
            assert!(
                matches!(
                    last,
                    Some(Some(Err(ClientError::QueryDropped { query: 42 })))
                ),
                "{last:?}"
            );
            assert!(log.contains("WARN") && log.contains("query=42"), "{log}");
            assert!(stream.next().await.is_none());

            drop(stream);
            if !closed_by_daemon {
                let (_, sent) = daemon.next().await;
                assert_eq!(sent, Request::CancelQuery { query: 42 });
            }
            assert_forgotten(&handle, &mut daemon).await;
        }
    }

    /// The limit counts from the terminal event, not from the next poll: a
    /// stream next polled past the limit ends in that poll.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_delivered_query_whose_end_is_never_told_still_ends_clean() {
        use futures::StreamExt as _;

        for polled_past_the_limit in [false, true] {
            let (handle, _daemon) = handle_of_short_calls_and_daemon();
            let limit = handle.figures.call();
            let (mut stream, tx, _tell) = query_stream_for_tests(handle, QueryState::InFlight);
            tx.send(Ok(session_closing_event())).await.unwrap();
            let from = std::time::Instant::now();
            assert!(matches!(stream.next().await, Some(Ok(_))));

            if polled_past_the_limit {
                tokio::time::sleep(limit * 2).await;
                let last = stream.next().now_or_never();
                assert!(matches!(last, Some(None)), "{last:?}");
            } else {
                let last = tokio::time::timeout(limit * 10, stream.next()).await;
                assert!(matches!(last, Ok(None)), "{last:?}");
                assert!(from.elapsed() >= limit, "ended before {limit:?}");
            }
            assert!(stream.next().await.is_none(), "the end is not the last");
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_still_delivering_has_no_limit() {
        use futures::StreamExt as _;

        let (handle, _daemon) = handle_of_short_calls_and_daemon();
        let gap = handle.figures.call() + Duration::from_millis(100);
        let (mut stream, tx, _tell) = query_stream_for_tests(handle, QueryState::InFlight);
        for seq in 0..3 {
            let quiet = tokio::time::timeout(gap, stream.next()).await;
            assert!(quiet.is_err(), "{quiet:?}");
            tx.send(Ok(trade(seq))).await.unwrap();
            assert!(matches!(stream.next().await, Some(Ok(event)) if event == trade(seq)));
        }
    }

    /// The events can end in a poll made outside the runtime.
    #[cfg(unix)]
    #[test]
    fn a_query_stream_waits_for_its_end_when_polled_outside_a_runtime() {
        use futures::StreamExt as _;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (mut stream, _daemon, tell) = runtime.block_on(async {
            let (handle, daemon) = handle_and_daemon();
            let (stream, tx, tell) = query_stream_for_tests(handle, QueryState::InFlight);
            tx.send(Err(StreamEnd::Closed)).await.unwrap();
            (stream, daemon, tell)
        });
        assert!(stream.next().now_or_never().is_none());

        tell.send(Err(fetch_failed())).unwrap();

        let last = stream.next().now_or_never();
        assert!(
            matches!(last, Some(Some(Err(ClientError::Refused(_))))),
            "{last:?}"
        );
    }

    /// What a stream of query 42 yields, read by another executor while the
    /// runtime of `connect` is alive and not driven (a current-thread one
    /// between two `block_on`). `forwarded` ends its events, and the daemon has
    /// told the query's end. The stream is checked to end at a call's time.
    #[cfg(unix)]
    fn read_outside_its_idle_runtime(
        forwarded: Forwarded,
    ) -> Vec<Result<MarketEvent, ClientError<Iceoryx2ClientError>>> {
        use futures::StreamExt as _;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (stream, _daemon, _tx, limit) = runtime.block_on(async {
            let (handle, mut daemon) = handle_and_daemon();
            open_query_42(&handle, &mut daemon).await;
            let (mut stream, tx) = watching_stream(&handle);
            let limit = shorten_wait(&mut stream);
            tx.send(forwarded).await.unwrap();
            daemon.push(&Push::query_end(42, Ok(()))).await;
            (stream, daemon, tx, limit)
        });

        let from = std::time::Instant::now();
        let (done, ended) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = done.send(futures::executor::block_on(stream.collect()));
        });
        let items = ended
            .recv_timeout(limit * 10)
            .unwrap_or_else(|e| panic!("not ended after ten times {limit:?}: {e}"));
        assert!(from.elapsed() >= limit, "ended before {limit:?}");
        drop(runtime);
        items
    }

    #[cfg(unix)]
    #[test]
    fn a_delivered_query_read_outside_its_runtime_ends_within_a_calls_time() {
        let items = read_outside_its_idle_runtime(Ok(session_closing_event()));
        assert!(matches!(items.as_slice(), [Ok(_)]), "{items:?}");
    }

    #[cfg(unix)]
    #[test]
    fn an_unfinished_query_read_outside_its_runtime_is_dropped_within_a_calls_time() {
        let items = read_outside_its_idle_runtime(Err(StreamEnd::Closed));
        assert!(
            matches!(
                items.as_slice(),
                [Err(ClientError::QueryDropped { query: 42 })]
            ),
            "{items:?}"
        );
    }

    /// The thread that times the wait goes with the wait, long before its
    /// limit, whether the stream is told its end or dropped.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_query_that_stops_waiting_leaves_no_thread() {
        use futures::StreamExt as _;

        for is_told in [true, false] {
            let (handle, _daemon) = handle_and_daemon();
            let limit = handle.figures.call();
            let (mut stream, tx, tell) = query_stream_for_tests(handle, QueryState::InFlight);
            tx.send(Ok(session_closing_event())).await.unwrap();
            assert!(matches!(stream.next().await, Some(Ok(_))));
            assert!(futures::poll!(stream.next()).is_pending());
            let thread_runs = stream.give_up.as_ref().unwrap().thread_probe();
            assert!(thread_runs());

            let held = if is_told {
                tell.send(Ok(())).unwrap();
                assert!(stream.next().await.is_none());
                Some(stream)
            } else {
                drop(stream);
                None
            };

            let from = std::time::Instant::now();
            while thread_runs() {
                assert!(from.elapsed() < limit / 2, "told {is_told}: still there");
                std::thread::sleep(Duration::from_millis(1));
            }
            drop(held);
        }
    }

    /// A stream read after its runtime has gone ends too.
    #[cfg(unix)]
    #[test]
    fn a_query_read_after_its_runtime_is_gone_ends() {
        use futures::StreamExt as _;

        for last in [Ok(session_closing_event()), Err(StreamEnd::Closed)] {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let (stream, _daemon) = runtime.block_on(async {
                let (handle, mut daemon) = handle_and_daemon();
                open_query_42(&handle, &mut daemon).await;
                let (stream, tx) = watching_stream(&handle);
                tx.send(last).await.unwrap();
                (stream, daemon)
            });
            drop(runtime);
            let items: Vec<_> = futures::executor::block_on(stream.collect());
            assert_eq!(items.len(), 1, "{items:?}");
        }
    }

    /// `query` was awaited on a runtime that has since shut down, not the one
    /// `connect` was called on, which lives. The limit holds.
    #[cfg(unix)]
    #[test]
    fn a_query_opened_on_a_runtime_since_shut_down_still_ends() {
        use futures::StreamExt as _;

        for last in [Ok(session_closing_event()), Err(StreamEnd::Closed)] {
            let connected = tokio::runtime::Runtime::new().unwrap();
            let (handle, _daemon) =
                connected.block_on(async { handle_of_short_calls_and_daemon() });
            let limit = handle.figures.call();
            let opened_on = tokio::runtime::Runtime::new().unwrap();
            let from = std::time::Instant::now();
            let (stream, _tx, _tell) = opened_on.block_on(async {
                let (stream, tx, tell) = query_stream_for_tests(handle, QueryState::InFlight);
                tx.send(last).await.unwrap();
                (stream, tx, tell)
            });
            drop(opened_on);

            let items: Vec<_> = connected
                .block_on(async { tokio::time::timeout(limit * 10, stream.collect()).await })
                .expect("the stream ends");

            assert_eq!(items.len(), 1, "{items:?}");
            assert!(from.elapsed() >= limit, "ended before {limit:?}");
        }
    }

    /// The daemon told the refusal well before the limit. A reader that next
    /// polls after the limit, in a task that has used up its cooperative
    /// budget, gets it all the same.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_refusal_told_in_time_is_not_lost_to_a_spent_budget() {
        use futures::StreamExt as _;

        let (handle, _daemon) = handle_of_short_calls_and_daemon();
        let limit = handle.figures.call();
        let (mut stream, tx, tell) = query_stream_for_tests(handle, QueryState::InFlight);
        tx.send(Err(StreamEnd::Closed)).await.unwrap();
        assert!(futures::poll!(stream.next()).is_pending());
        tell.send(Err(fetch_failed())).unwrap();
        std::thread::sleep(limit);

        // What a busy sibling in the same task does.
        let (busy, mut sibling) = tokio::sync::mpsc::unbounded_channel();
        for n in 0..1000 {
            busy.send(n).unwrap();
        }
        while futures::poll!(std::pin::pin!(sibling.recv())).is_ready() {}
        assert!(!sibling.is_empty(), "the budget is spent, not the channel");

        let mut last = None;
        let log = logged(|| last = stream.next().now_or_never());
        assert!(
            matches!(&last, Some(Some(Err(ClientError::Refused(r)))) if *r == fetch_failed()),
            "told a refusal, yielded {last:?}"
        );
        assert!(!log.contains("did not say"), "{log}");
    }

    /// The end of the link lets go of who waits for a query's end.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_query_watched_when_the_link_ends_is_told_nothing() {
        let (handle, mut daemon) = handle_and_daemon();
        open_query_42(&handle, &mut daemon).await;
        let watching = handle.watch_query(42);

        drop(daemon);

        assert_eq!(told_by(watching).await, None);
        let late = told_by(handle.watch_query(42)).await;
        assert_eq!(late, None, "asked after the end");
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_finished_query_stream_has_its_query_forgotten() {
        use futures::StreamExt as _;

        for last in [Ok(session_closing_event()), Err(StreamEnd::Closed)] {
            let (handle, mut daemon) = handle_and_daemon();
            open_query_42(&handle, &mut daemon).await;
            let (mut stream, tx, _tell) =
                query_stream_for_tests(handle.clone(), QueryState::InFlight);
            let delivered = last.is_ok();
            tx.send(last).await.unwrap();
            assert_eq!(futures::poll!(stream.next()).is_ready(), delivered);

            drop(stream);

            assert_forgotten(&handle, &mut daemon).await;
        }
    }

    /// A `query-end` line reaches the watcher of the query it names alone, and
    /// one of a query not opened here reaches nobody.
    #[cfg(unix)]
    #[test]
    fn a_query_end_line_is_routed_to_its_query() {
        let mut state = unwatched_state();
        let mut watching = [41, 42].map(|query| {
            let (told, end) = tokio::sync::oneshot::channel();
            state.queries.opened(query);
            state.receive(super::ControlCmd::Watch { query, told });
            end
        });
        let line =
            |query| serde_json::to_string(&Push::query_end(query, Err(fetch_failed()))).unwrap();

        state.route(&line(7));
        assert!(watching.iter_mut().all(|end| end.try_recv().is_err()));
        state.route(&line(42));

        let [other, told] = &mut watching;
        assert_eq!(told.try_recv(), Ok(Err(fetch_failed())));
        assert_eq!(
            other.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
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
    #[tokio::test(start_paused = true)]
    async fn an_attach_to_a_reaped_query_sends_no_cancel_and_forgets_it() {
        let (handle, mut daemon) = handle_and_daemon();
        open_query_42(&handle, &mut daemon).await;
        let reaped = Iceoryx2ClientError::Transport(TransportError::ServiceNotFound(
            "p/v4/data/42".to_string(),
        ));

        let error = abandon_attach(opened_query(&handle), reaped);

        assert!(matches!(error, ClientError::QueryDropped { query: 42 }));
        // Its ping is the next request: no cancel was sent.
        assert_forgotten(&handle, &mut daemon).await;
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
        let (stream, _tx, _tell) = query_stream_for_tests(control, QueryState::InFlight);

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
        let (mut stream, tx, _tell) = query_stream_for_tests(control, QueryState::InFlight);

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
        super::Iceoryx2Client(Arc::new(super::Inner {
            control,
            version: env!("CARGO_PKG_VERSION").to_string(),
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
        // A live query stream keeps a clone of the control handle alive past
        // the client's drop, so no EOF ends the session.
        let (_query, _tx, _tell) = query_stream_for_tests(control.clone(), QueryState::Delivered);

        drop(client_over(control));

        for _ in 0..50 {
            if !seen.lock().unwrap().is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        let lines = seen.lock().unwrap().clone();
        let sent = request_in(lines.first().expect("a close was sent"));
        assert_eq!(sent, Request::Close);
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
            forwarded = forward_feed(&mut subscriber, Some, &AtomicBool::new(control_closed));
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
                Ok(Polled::Events(vec![trade(1)])),
                Ok(Polled::Events(Vec::new())),
            ],
            Some,
            &AtomicBool::new(true),
            0,
            || (),
        );
        assert_eq!(received, vec![Ok(trade(1)), Err(StreamEnd::ControlClosed)]);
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
                Ok(Polled::Events(vec![trade(1)])),
                Ok(Polled::Events(Vec::new())),
            ],
            Some,
            &closed,
            0,
            // The connection closes while the first poll is under way.
            || closed.store(true, Ordering::Relaxed),
        );
        assert_eq!(received, vec![Ok(trade(1)), Err(StreamEnd::ControlClosed)]);
    }

    /// What the daemon published before it closed the connection is forwarded
    /// whole, however many polls it takes, and the stream then ends.
    #[cfg(unix)]
    #[test]
    fn the_events_stream_ends_after_the_tail_when_the_daemon_closes() {
        let closed = AtomicBool::new(false);
        let mut polls = 0;
        let received = forward_while(
            vec![
                Ok(Polled::Events(vec![trade(1)])),
                Ok(Polled::Events(Vec::new())),
                Ok(Polled::Events(vec![trade(2), trade(3)])),
                Ok(Polled::Events(vec![trade(4)])),
                Ok(Polled::Events(Vec::new())),
            ],
            Result::ok,
            &closed,
            0,
            // The connection closes while the second poll is under way.
            || {
                polls += 1;
                closed.store(polls >= 2, Ordering::Relaxed);
            },
        );
        assert_eq!(received, [trade(1), trade(2), trade(3), trade(4)]);
    }

    /// Nothing follows a `SessionClosing`: the stream ends with it, and the
    /// service is not polled again, which would panic here.
    #[cfg(unix)]
    #[test]
    fn a_stream_ends_with_its_session_closing() {
        let received = forward(
            vec![Ok(Polled::Events(vec![trade(1), session_closing_event()]))],
            Some,
        );
        assert_eq!(received, [Ok(trade(1)), Ok(session_closing_event())]);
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

    /// A control task's state at its start, with nobody watching health.
    #[cfg(unix)]
    fn unwatched_state() -> super::ControlState {
        let (_, link) = LinkWatch::channel(None);
        super::ControlState::new(false, HealthStream::channel(&link).0)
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

        async fn push(&mut self, push: &Push) {
            let mut line = serde_json::to_vec(push).unwrap();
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

    /// Figures whose [call](super::Figures::call) is half a second.
    #[cfg(unix)]
    const SHORT_CALLS: super::Figures = super::Figures {
        heartbeat: Duration::from_millis(100),
        answer_within: Duration::from_millis(200),
    };

    /// A control task whose calls wait half a second for their answer, and the
    /// daemon it talks to. For a test that makes no call: one made to set up
    /// or to check could outlast that on a busy machine.
    #[cfg(unix)]
    fn handle_of_short_calls_and_daemon() -> (ControlHandle, Daemon) {
        let (conn, daemon) = conn_and_daemon();
        let (_, receive_failed) = tokio::sync::oneshot::channel();
        let closed = Arc::new(AtomicBool::new(false));
        let handle = ControlHandle::spawn_with(conn, closed, receive_failed, SHORT_CALLS);
        (handle, Daemon::over(daemon))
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
        let hello = request_of_length(MAX_REQUEST_LINE);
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
    /// stream is attached, cancels it and leaves no place for its end.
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
            // The ping behind the cancel.
            daemon.next().await;
            assert_forgotten(&handle, &mut daemon).await;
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

    /// The next request of `daemon`, which is a `watch-health`.
    #[cfg(unix)]
    async fn asked_for_health(daemon: &mut Daemon) -> RequestId {
        let (id, asked) = daemon.next().await;
        assert_eq!(asked, Request::WatchHealth);
        id
    }

    /// Have `client` watch health, `daemon` answering `view(1)`.
    #[cfg(unix)]
    async fn watched(client: &super::Iceoryx2Client, daemon: &mut Daemon) -> HealthStream {
        let (stream, ()) = tokio::join!(client.watch_health(), async {
            let id = asked_for_health(daemon).await;
            daemon.answer(id, Reply::from_health(view(1))).await;
        });
        stream.expect("a stream")
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn watch_health_reads_the_replied_view_first() {
        let (client, handle, mut daemon) = client_and_daemon();
        let mut stream = watched(&client, &mut daemon).await;
        assert_eq!(stream.next().await, Some(view(1)));
        assert_waits(&mut stream);
        daemon.push(&Push::health(view(2))).await;
        daemon.ping_is_next(&handle).await;
        assert_eq!(stream.next().await, Some(view(2)));
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_pushed_view_reaches_every_health_stream() {
        let (client, _handle, mut daemon) = client_and_daemon();
        let first = watched(&client, &mut daemon).await;
        let second = client.watch_health().await.expect("a stream");
        let mut streams = [first.clone(), first, second];
        for stream in &mut streams {
            assert_eq!(stream.next().await, Some(view(1)));
        }
        daemon.push(&Push::health(view(2))).await;
        for stream in &mut streams {
            assert_eq!(stream.next().await, Some(view(2)));
        }
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_slow_health_reader_reads_the_latest_view_only() {
        let (client, handle, mut daemon) = client_and_daemon();
        let mut stream = watched(&client, &mut daemon).await;
        for pushed in 2..5 {
            daemon.push(&Push::health(view(pushed))).await;
        }
        daemon.ping_is_next(&handle).await;
        assert_eq!(stream.next().await, Some(view(4)));
        assert_waits(&mut stream);
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_second_watch_health_asks_the_daemon_nothing() {
        let (client, handle, mut daemon) = client_and_daemon();
        drop(watched(&client, &mut daemon).await);
        daemon.push(&Push::health(view(2))).await;
        daemon.ping_is_next(&handle).await;
        let mut again = client.clone().watch_health().await.expect("a stream");
        assert_eq!(again.next().await, Some(view(2)));
        daemon.ping_is_next(&handle).await;
    }

    /// The daemon may refuse a `watch-health` that comes before the last one is
    /// answered.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_watch_health_whose_caller_gave_up_is_joined_not_asked_again() {
        let (client, handle, mut daemon) = client_and_daemon();
        let id = tokio::select! {
            biased;
            _ = client.watch_health() => panic!("answered"),
            id = asked_for_health(&mut daemon) => id,
        };
        let mut again = Box::pin(client.watch_health());
        assert!(futures::poll!(&mut again).is_pending());
        // Nothing was asked in between.
        daemon.ping_is_next(&handle).await;
        assert!(futures::poll!(&mut again).is_pending());
        daemon.answer(id, Reply::from_health(view(1))).await;
        let mut stream = again.await.expect("a stream");
        assert_eq!(stream.next().await, Some(view(1)));
        daemon.ping_is_next(&handle).await;
    }

    /// The answer to a call that has timed out makes the next one ask nothing.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_watch_health_answered_late_is_not_asked_again() {
        let (client, handle, mut daemon) = client_and_daemon();
        let (late, id) = tokio::join!(client.watch_health(), asked_for_health(&mut daemon));
        assert!(matches!(late, Err(ClientError::TimedOut)), "{late:?}");
        daemon.answer(id, Reply::from_health(view(1))).await;
        daemon.ping_is_next(&handle).await;
        let mut stream = client.watch_health().await.expect("a stream");
        assert_eq!(stream.next().await, Some(view(1)));
        daemon.ping_is_next(&handle).await;
    }

    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn two_watch_health_calls_at_once_ask_the_daemon_once() {
        let (client, handle, mut daemon) = client_and_daemon();
        let clone = client.clone();
        let (first, second, ()) =
            tokio::join!(client.watch_health(), clone.watch_health(), async {
                let id = asked_for_health(&mut daemon).await;
                daemon.ping_is_next(&handle).await;
                daemon.answer(id, Reply::from_health(view(1))).await;
            });
        for stream in [first, second] {
            assert_eq!(stream.expect("a stream").next().await, Some(view(1)));
        }
        daemon.ping_is_next(&handle).await;
    }

    /// A call can be made before the answer to another is read, and reach the
    /// control task behind that answer.
    #[cfg(unix)]
    #[test]
    fn a_watch_health_taken_behind_the_answer_is_not_sent() {
        let (_link_reporter, link) = LinkWatch::channel(None);
        let (reporter, _stream) = HealthStream::channel(&link);
        let mut state = super::ControlState::new(false, reporter);
        let ask = || {
            let (reply, answer) = tokio::sync::oneshot::channel();
            let request = Request::WatchHealth;
            (super::ControlCmd::Request { request, reply }, answer)
        };
        let (first, mut answered) = ask();
        state.receive(first);
        state.take_queued();
        let id = id_of(std::str::from_utf8(state.unsent.get_ref()).unwrap());
        state.unsent = std::io::Cursor::default();
        let (second, mut behind) = ask();
        state.receive(second);

        let reply = Reply::from_health(view(1)).with_id(id);
        state.route(&serde_json::to_string(&reply).unwrap());
        state.take_queued();

        assert!(state.all_sent(), "it was asked again");
        for answer in [&mut answered, &mut behind] {
            assert!(answer.try_recv().unwrap().unwrap().is_ok());
        }
    }

    /// Every caller waiting for the one request is told of its failure, and
    /// the next asks again: after a refusal, and a reply that lacks the view.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_refused_watch_health_is_the_refusal_and_may_be_asked_again() {
        let (client, handle, mut daemon) = client_and_daemon();
        for refused in [true, false] {
            let (first, second, ()) =
                tokio::join!(client.watch_health(), client.watch_health(), async {
                    let id = asked_for_health(&mut daemon).await;
                    daemon.ping_is_next(&handle).await;
                    if refused {
                        let (code, verdict) = (Code::ShuttingDown, Verdict::Relink);
                        daemon.refuse(id, code, verdict).await;
                    } else {
                        daemon.answer(id, Reply::ok()).await;
                    }
                });
            for outcome in [first, second] {
                let error = outcome.expect_err("no stream");
                let told = match &error {
                    ClientError::Refused(refusal) => refused && refusal.code == Code::ShuttingDown,
                    ClientError::Transport(_) => !refused,
                    _ => false,
                };
                assert!(told, "refused: {refused}: {error:?}");
            }
        }
        let mut stream = watched(&client, &mut daemon).await;
        assert_eq!(stream.next().await, Some(view(1)));
    }

    /// A reply that cannot be read fails the call that asked, if it still waits.
    /// The calls that joined it ask again, once for all of them and only then,
    /// and are told what came of that.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_call_joined_to_a_failed_ask_asks_for_itself() {
        for (asker_waits, link_ends) in [(true, false), (true, true), (false, false)] {
            let (client, handle, mut daemon) = client_and_daemon();
            let mut asker = Some(Box::pin(client.watch_health()));
            assert!(futures::poll!(asker.as_mut().unwrap()).is_pending());
            let id = asked_for_health(&mut daemon).await;
            if !asker_waits {
                asker = None;
            }

            let (told, second, third, ()) = tokio::join!(
                futures::future::OptionFuture::from(asker),
                client.watch_health(),
                client.watch_health(),
                async {
                    // Neither asked.
                    daemon.ping_is_next(&handle).await;
                    let line = format!("{{\"ok\":true,\"id\":{},\"health\":7}}\n", id.get());
                    daemon.write.write_all(line.as_bytes()).await.unwrap();
                    let id = asked_for_health(&mut daemon).await;
                    daemon.ping_is_next(&handle).await;
                    if link_ends {
                        drop(daemon);
                    } else {
                        daemon.answer(id, Reply::from_health(view(1))).await;
                    }
                }
            );

            if let Some(told) = told {
                let error = told.expect_err("no stream");
                assert!(
                    matches!(error, ClientError::Transport(Iceoryx2ClientError::Codec(_))),
                    "{error:?}"
                );
            }
            for outcome in [second, third] {
                if link_ends {
                    assert_lost(outcome.expect_err("no stream"));
                } else {
                    let mut stream = outcome.expect("a stream");
                    assert_eq!(stream.next().await, Some(view(1)));
                }
            }
        }
    }

    /// A refusal that names no request answers none, so the ask stands: a call
    /// that times out leaves it, later ones join it, and the link's end is
    /// what they are told.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn an_ask_never_answered_is_joined_until_the_link_ends() {
        let (client, handle, mut daemon) = client_and_daemon();
        let (late, ()) = tokio::join!(client.watch_health(), async {
            asked_for_health(&mut daemon).await;
            let line = b"{\"ok\":false,\"code\":\"bad_request\",\"error\":\"x\"}\n";
            daemon.write.write_all(line).await.unwrap();
        });
        assert!(matches!(late, Err(ClientError::TimedOut)), "{late:?}");

        let (second, third, ()) =
            tokio::join!(client.watch_health(), client.watch_health(), async {
                // Neither asked.
                daemon.ping_is_next(&handle).await;
                drop(daemon);
            });
        for outcome in [second, third] {
            assert_lost(outcome.expect_err("no stream"));
        }
    }

    /// However the session ends, a health stream ends with it, and finds the
    /// link ended.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_health_stream_ends_with_its_session() {
        for expected in ["closed", "shutdown", "lost"] {
            let (client, _handle, mut daemon) = client_and_daemon();
            let mut stream = watched(&client, &mut daemon).await;
            assert_eq!(stream.next().await, Some(view(1)));
            match expected {
                "closed" => {
                    let answer = async {
                        let (id, asked) = daemon.next().await;
                        assert_eq!(asked, Request::Close);
                        daemon.answer(id, Reply::ok()).await;
                    };
                    tokio::join!(client.close(), answer);
                }
                "shutdown" => daemon.push(&Push::closing()).await,
                _ => {}
            }
            assert_waits(&mut stream);
            drop(daemon);

            let next = tokio::time::timeout(Duration::from_mins(1), stream.next()).await;
            assert_eq!(next.expect("the stream ends"), None, "{expected}");
            let named = match client.link().status() {
                LinkStatus::Ended(LinkEnd::Closed) => "closed",
                LinkStatus::Ended(LinkEnd::Shutdown) => "shutdown",
                LinkStatus::Ended(LinkEnd::Lost { .. }) => "lost",
                other => panic!("{expected}: the stream ended first: {other:?}"),
            };
            assert_eq!(named, expected);
        }
    }

    /// Whether the call waited when the link ended, or came after it, on a
    /// client that had watched health before too.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn watch_health_on_an_ended_link_is_ended() {
        for had_watched in [false, true] {
            let (client, _handle, mut daemon) = client_and_daemon();
            if had_watched {
                watched(&client, &mut daemon).await;
                drop(daemon);
                client.link().ended().await;
            } else {
                let (waiting, ()) = tokio::join!(client.watch_health(), async {
                    asked_for_health(&mut daemon).await;
                    drop(daemon);
                });
                assert_lost(waiting.expect_err("no stream"));
            }
            assert_lost(client.watch_health().await.expect_err("no stream"));
        }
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

    /// A `close` the daemon never answers returns once a call's time is up,
    /// though the daemon beats.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_close_that_is_never_answered_returns_at_the_call_limit() {
        use crate::client::Client as _;

        let (client, _handle, daemon) = client_and_daemon();
        let Daemon {
            lines: _held,
            write,
        } = daemon;
        let beating = tokio::spawn(beat_until_hung_up(write));

        let asked = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_mins(2), client.close())
            .await
            .expect("close returns");
        assert_at_the_call_limit(asked);
        assert_eq!(client.link().ended().await, LinkEnd::Closed);
        beating.await.unwrap();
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

    /// A malformed announcement ends the link as unreadable, saying what was
    /// wrong with it.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn the_link_ends_unreadable_over_a_malformed_announcement() {
        use datamancer_transport_iceoryx2::SymbolDecodeError;

        let (conn, _daemon) = conn_and_daemon();
        let (handle, fail) = ControlHandle::spawn_failing(conn);
        let cause = SymbolDecodeError::ClaimedLengthOverCapacity { len: 9000 };
        fail.send(TransportError::Announcement(cause)).unwrap();
        let end = handle.link.ended().await;
        assert!(
            matches!(&end, LinkEnd::Unreadable { reason } if reason.contains("9000")),
            "{end:?}"
        );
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

    /// Beat once a second on `write` until the client hangs up.
    #[cfg(unix)]
    async fn beat_until_hung_up(mut write: tokio::net::unix::OwnedWriteHalf) {
        while write.write_all(b"{\"push\":\"beat\"}\n").await.is_ok() {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    /// Check that `handle`'s connection ends as `expected`, and at the call
    /// limit from here.
    #[cfg(unix)]
    async fn assert_given_up_on(handle: &ControlHandle, expected: LinkEnd) {
        let from = tokio::time::Instant::now();
        let ended = handle.link.ended();
        let end = tokio::time::timeout(Duration::from_mins(2), ended)
            .await
            .expect("the client ends the connection");
        assert_eq!(end, expected);
        assert_at_the_call_limit(from);
        assert!(
            handle.closed.load(Ordering::Relaxed),
            "the streams would stay open"
        );
    }

    /// A daemon told to close, or one that said it is closing, that then keeps
    /// the connection open is given up on at the call limit, though it beats.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_closing_session_whose_connection_stays_open_is_ended_by_the_client() {
        for closed_by_client in [true, false] {
            let (conn, stream) = conn_and_daemon();
            let handle = ControlHandle::spawn(conn);
            let (_read, mut write) = stream.into_split();
            let expected = if closed_by_client {
                handle.fire(Request::Close);
                LinkEnd::Closed
            } else {
                write.write_all(b"{\"push\":\"closing\"}\n").await.unwrap();
                LinkEnd::Shutdown
            };
            let beating = tokio::spawn(beat_until_hung_up(write));
            assert_given_up_on(&handle, expected).await;
            beating.await.unwrap();
        }
    }

    /// A `close` queued behind a request the daemon does not read is under the
    /// same limit.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_close_that_cannot_be_written_still_ends_the_connection() {
        let (conn, stream) = conn_and_daemon();
        let handle = ControlHandle::spawn(conn);
        let (_read, write) = stream.into_split();
        handle.fire(request_of_length(MAX_REQUEST_LINE));
        handle.fire(Request::Close);
        let beating = tokio::spawn(beat_until_hung_up(write));
        assert_given_up_on(&handle, LinkEnd::Closed).await;
        beating.await.unwrap();
    }

    /// A dropped client's connection is read until the daemon hangs up, which
    /// it does once the session's tail is published: only then may the event
    /// stream end.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_dropped_client_reads_its_connection_to_the_end() {
        let (client, handle, mut daemon) = client_and_daemon();
        let link = handle.link.clone();
        let closed = Arc::clone(&handle.closed);
        drop((client, handle));

        let (id, sent) = daemon.next().await;
        assert_eq!(sent, Request::Close);
        daemon.answer(id, Reply::ok()).await;
        for _ in 0..5 {
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(link.status(), LinkStatus::Up);
            assert!(!closed.load(Ordering::Relaxed));
            daemon
                .write
                .write_all(b"{\"push\":\"beat\"}\n")
                .await
                .unwrap();
        }

        drop(daemon);
        assert_eq!(link.ended().await, LinkEnd::Closed);
        assert!(closed.load(Ordering::Relaxed));
    }

    /// Notes, when it is woken, whether `closed` was set by then.
    #[cfg(unix)]
    struct ClosedAtWake {
        closed: Arc<AtomicBool>,
        seen: Mutex<Option<bool>>,
    }

    #[cfg(unix)]
    impl std::task::Wake for ClosedAtWake {
        fn wake(self: Arc<Self>) {
            *self.seen.lock().unwrap() = Some(self.closed.load(Ordering::Acquire));
        }
    }

    /// Whether the streams of `handle` were let go of by the time its link
    /// next changed, `change` having made it.
    #[cfg(unix)]
    async fn closed_when_the_link_changed(
        handle: &ControlHandle,
        change: impl Future<Output = ()>,
    ) -> Option<bool> {
        let noted = Arc::new(ClosedAtWake {
            closed: Arc::clone(&handle.closed),
            seen: Mutex::default(),
        });
        let mut link = handle.link.clone();
        let mut changed = Box::pin(link.changed());
        let waker = std::task::Waker::from(Arc::clone(&noted));
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(changed.as_mut().poll(&mut cx).is_pending());
        change.await;
        *noted.seen.lock().unwrap()
    }

    /// A service nothing more is published on, and which never closes.
    #[cfg(unix)]
    struct SilentFeed;

    #[cfg(unix)]
    impl Feed for SilentFeed {
        fn poll(&mut self) -> Result<Polled, TransportError> {
            Ok(Polled::Events(Vec::new()))
        }

        fn held(&self) -> usize {
            0
        }
    }

    /// A stream that ends because the connection did finds the link ended, for
    /// whichever reason: the end is reported before the stream is let go of.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_link_has_ended_by_the_time_its_stream_does() {
        use futures::StreamExt as _;

        for expected in ["closed", "shutdown", "lost"] {
            let (handle, mut daemon) = handle_and_daemon();
            let (items, stream) = tokio::sync::mpsc::channel::<MarketEvent>(1);
            let closed = Arc::clone(&handle.closed);
            let reader = tokio::task::spawn_blocking(move || {
                forward_events(&mut SilentFeed, &items, Result::ok, &closed, Duration::ZERO);
            });
            let mut stream = ReceiverStream::new(stream);

            let closed_first = closed_when_the_link_changed(&handle, async {
                if expected == "closed" {
                    handle.fire(Request::Close);
                    daemon.next().await;
                }
                if expected == "shutdown" {
                    let closing = b"{\"push\":\"closing\"}\n";
                    daemon.write.write_all(closing).await.unwrap();
                }
                drop(daemon);
                assert_eq!(stream.next().await, None);
            })
            .await;

            let named = match handle.link.status() {
                LinkStatus::Ended(LinkEnd::Closed) => "closed",
                LinkStatus::Ended(LinkEnd::Shutdown) => "shutdown",
                LinkStatus::Ended(LinkEnd::Lost { .. }) => "lost",
                other => panic!("{expected}: the stream ended first: {other:?}"),
            };
            assert_eq!(named, expected);
            assert_eq!(closed_first, Some(false), "{expected}: let go of too early");
            reader.await.unwrap();
        }
    }

    /// A feed that yields one trade and then fails.
    #[cfg(unix)]
    fn failing_feed() -> impl Feed {
        let failure = TransportError::Receive("receive failed".to_string());
        ScriptFeed {
            polls: vec![Ok(Polled::Events(vec![trade(1)])), Err(failure)].into_iter(),
            during_poll: || (),
            held: 0,
        }
    }

    /// A failed receive ends the link as lost, with the failure as its reason,
    /// before it ends the stream. The connection is closed, so the daemon ends
    /// the session, and every later call says the same.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_failed_receive_ends_the_link_before_the_stream() {
        use futures::StreamExt as _;

        let (conn, daemon) = conn_and_daemon();
        let (handle, fail) = ControlHandle::spawn_failing(conn);
        let mut daemon = Daemon::over(daemon);
        let (items, stream) = tokio::sync::mpsc::channel(1);
        let closed = Arc::clone(&handle.closed);
        let reader = tokio::task::spawn_blocking(move || {
            forward_live(&mut failing_feed(), &items, fail, &closed, Duration::ZERO);
        });
        let mut stream = ReceiverStream::new(stream);

        let closed_first = closed_when_the_link_changed(&handle, async {
            assert_eq!(stream.next().await, Some(trade(1)));
            assert_eq!(stream.next().await, None);
        })
        .await;

        let LinkStatus::Ended(end) = handle.link.status() else {
            panic!("the stream ended first");
        };
        assert!(
            matches!(&end, LinkEnd::Lost { reason } if reason.contains("receive failed")),
            "{end:?}"
        );
        assert_eq!(closed_first, Some(false), "let go of too early");
        let later = handle.request(&Request::Ping).await.unwrap_err();
        assert_eq!(end_of(later), end);
        assert_eq!(daemon.lines.next_line().await.unwrap(), None);
        reader.await.unwrap();
    }

    /// A failed receive is logged with its error. With the stream dropped it
    /// is told to nobody: no reader is left to miss an event.
    #[cfg(unix)]
    #[test]
    fn a_failed_receive_is_told_only_for_a_stream_that_is_read() {
        for read in [true, false] {
            let (items, stream) = tokio::sync::mpsc::channel(2);
            let stream = read.then_some(stream);
            let (fail, mut receive_failed) = tokio::sync::oneshot::channel();
            let failure = TransportError::Receive("receive failed".to_string());
            let mut feed = ScriptFeed {
                polls: vec![Err(failure.clone())].into_iter(),
                during_poll: || (),
                held: 0,
            };
            let closed = AtomicBool::new(true);
            let log = logged(|| {
                forward_live(&mut feed, &items, fail, &closed, Duration::ZERO);
            });
            assert_eq!(receive_failed.try_recv().ok(), read.then_some(failure));
            let warned = log.contains("WARN") && log.contains("receive failed");
            assert_eq!(warned, read, "{log:?}");
            drop(stream);
        }
    }

    /// A runtime dropped with the control task on it ends the streams, whose
    /// reader threads its shutdown waits for.
    #[cfg(unix)]
    #[test]
    fn a_control_task_dropped_with_its_runtime_counts_as_closed() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (handle, _daemon) = runtime.block_on(async {
            let (conn, daemon) = conn_and_daemon();
            (ControlHandle::spawn(conn), daemon)
        });
        let dropped = async { drop(runtime) };
        let closed_first =
            futures::executor::block_on(closed_when_the_link_changed(&handle, dropped));
        assert_eq!(closed_first, Some(false), "let go of before the link ended");
        assert!(handle.closed.load(Ordering::Relaxed));
        assert!(matches!(
            handle.link.status(),
            LinkStatus::Ended(LinkEnd::Lost { .. })
        ));
    }

    /// Notes, when it is woken, what `link` reads by then.
    #[cfg(unix)]
    struct StatusAtWake {
        link: LinkWatch,
        seen: Mutex<Option<LinkStatus>>,
    }

    #[cfg(unix)]
    impl std::task::Wake for StatusAtWake {
        fn wake(self: Arc<Self>) {
            *self.seen.lock().unwrap() = Some(self.link.status());
        }
    }

    /// What `link` reads when `stream`, which has nothing to read, is woken by
    /// `end`.
    #[cfg(unix)]
    fn link_at_the_end_of(
        stream: &mut HealthStream,
        link: LinkWatch,
        end: impl FnOnce(),
    ) -> Option<LinkStatus> {
        let noted = Arc::new(StatusAtWake {
            link,
            seen: Mutex::default(),
        });
        let waker = std::task::Waker::from(Arc::clone(&noted));
        let mut cx = std::task::Context::from_waker(&waker);
        assert!(stream.poll_next_unpin(&mut cx).is_pending());
        end();
        noted.seen.lock().unwrap().take()
    }

    /// A runtime dropped with the control task on it ends the link before the
    /// health streams, whose readers may be on another.
    #[cfg(unix)]
    #[test]
    fn a_health_stream_ends_after_the_link_when_the_runtime_is_dropped() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (client, _daemon, mut stream) = runtime.block_on(async {
            let (client, _, mut daemon) = client_and_daemon();
            let mut stream = watched(&client, &mut daemon).await;
            assert_eq!(stream.next().await, Some(view(1)));
            (client, daemon, stream)
        });

        let at_wake = link_at_the_end_of(&mut stream, client.link(), || drop(runtime));

        assert!(
            matches!(at_wake, Some(LinkStatus::Ended(LinkEnd::Lost { .. }))),
            "the health stream ended first: {at_wake:?}"
        );
        assert_eq!(futures::executor::block_on(stream.next()), None);
    }

    /// Nor does a control task dropped before its first poll, as by a runtime
    /// that shuts down behind the spawn, end the health streams first.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_control_task_never_polled_ends_the_link_before_its_health_streams() {
        let (conn, _daemon) = conn_and_daemon();
        let (_commands, queued) = tokio::sync::mpsc::unbounded_channel();
        let (_fail, receive_failed) = tokio::sync::oneshot::channel();
        let (reporter, link) = LinkWatch::channel(None);
        let (health, mut stream) = HealthStream::channel(&link);
        let closed = super::SetOnDrop(Arc::default());
        let report = super::EndReport {
            link: reporter,
            closed,
        };
        let task = super::run_control(report, conn, queued, receive_failed, health, SHORT_CALLS);

        let at_wake = link_at_the_end_of(&mut stream, link, || drop(task));

        assert!(
            matches!(at_wake, Some(LinkStatus::Ended(LinkEnd::Lost { .. }))),
            "the health stream ended first: {at_wake:?}"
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
        let large = request_of_length(MAX_REQUEST_LINE);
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
        let mut state = unwatched_state();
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
        let path = fake_uds_answering("", |_, line| {
            vec![echoing(line, welcome("x".repeat(MAX_REQUEST_LINE)))]
        });
        let handle = handle_to(&path).await;
        let large = request_of_length(MAX_REQUEST_LINE);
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

    /// A refusal told before the link ended is still the last item.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_query_whose_link_ends_is_dropped() {
        for told in [None, Some(Ok(())), Some(Err(fetch_failed()))] {
            let (handle, mut daemon) = handle_and_daemon();
            let refused = matches!(told, Some(Err(_)));
            let (yielded, stream) =
                query_stream_fed(&handle, vec![Err(StreamEnd::ControlClosed)], told).await;
            match yielded.as_slice() {
                [Err(ClientError::Refused(r))] if refused => assert_eq!(*r, fetch_failed()),
                [Err(ClientError::QueryDropped { query: 42 })] if !refused => {}
                other => panic!("refused {refused}: {other:?}"),
            }

            drop(stream);
            // Nothing is cancelled.
            daemon.ping_is_next(&handle).await;
        }
    }

    /// The control connection can close before the stream has the end told.
    #[cfg(unix)]
    #[tokio::test(start_paused = true)]
    async fn a_query_whose_terminal_event_arrived_ends_cleanly_when_the_control_connection_closes()
    {
        let (handle, _daemon) = handle_and_daemon();
        let forwarded = vec![Ok(session_closing_event()), Err(StreamEnd::ControlClosed)];
        let (yielded, _stream) = query_stream_fed(&handle, forwarded, None).await;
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
            assert!(seen_closed(&handle).await, "round {round}");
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
        let mut state = unwatched_state();
        let (whole, mut answered) = tokio::sync::oneshot::channel();
        let (part, mut unanswered) = tokio::sync::oneshot::channel();
        for (id, reply) in [(1, whole), (2, part)] {
            let waiter = super::Waiter {
                joined: Vec::new(),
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
