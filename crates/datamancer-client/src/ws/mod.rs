//! The WebSocket client: one socket carries the control vocabulary of
//! [`protocol::control`](crate::protocol::control), one line per text frame, and the
//! session's event frames. The connection says `hello` before anything else. A
//! writer task then writes the requests, one at a time. A reader task demuxes
//! inbound frames — replies resolve pending requests by their `id`; event
//! frames decode through the transport crate's `from_wire` (one wire
//! definition) into the bounded buffer of the event stream. The reader never
//! waits for room there: what a slow consumer has none for is told as lost. It
//! also times the daemon's silence, and reads on after a close until the daemon
//! ends the connection or one call's time is up.

mod behind;
mod events;

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::pin::pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use datamancer_core::{
    Instrument, InstrumentCatalog, InstrumentEntry, MarketEvent, ProviderId, Subscribed,
    SystemSnapshot,
};
use datamancer_transport_ws::{
    Decoded, EventFrame, MAX_LINE, WIRE_VERSION_REFUSAL, WS_SUBPROTOCOL, from_wire,
};
use futures::future::{Either, select};
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt as _, StreamExt as _};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio::sync::{Notify, oneshot, watch};
use tokio::time::{Instant, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::{self, Response};
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, client_async_with_config, connect_async_with_config,
};
use tokio_util::io::InspectReader;

use crate::Secret;
use crate::client::Client;
use crate::codes::{Code, Refusal, Verdict};
use crate::error::ClientError;
use crate::health::{HealthReporter, HealthStream};
use crate::hello::{Figures, HelloFault, daemon_end, daemon_version};
use crate::link::{LinkEnd, LinkReporter, LinkWatch};
use crate::pairs::{Met, Pair, Pairs, Says};
use crate::protocol::control::{
    ANSWER_WITHIN, HEARTBEAT, Push, Reply, Request, RequestFrame, RequestId, ServerLine,
    check_remote_client_name, check_request_length,
};
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

use events::EventsIn;
pub use events::WsEvents;

/// Connection parameters for [`WsClient`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct WsConfig {
    /// `ws://host:port`, or `wss://host:port` for a reverse proxy that
    /// terminates TLS (the daemon has none of its own; see its security
    /// posture). A `Debug` prints it whole: the token belongs in
    /// [`auth_token`](Self::auth_token), not here.
    ///
    /// `wss` needs a TLS feature of `tokio-tungstenite`, and none is on by
    /// default. Either of these turns one on:
    ///
    /// - this crate's feature `ws-native-tls`, for the platform's own TLS library;
    /// - the app's own dependency on the same version of `tokio-tungstenite`, with
    ///   the TLS feature it wants: Cargo builds the crate once, with the features
    ///   of all who depend on it. A `rustls` feature also needs a crypto provider,
    ///   as *Panics* says.
    ///
    /// In a build with neither, a connect fails with [`WsClientError::Config`],
    /// though only once something listens there: until then it fails as a refused
    /// connection, which is retried.
    ///
    /// # Panics
    ///
    /// Never with `ws-native-tls` on. Without it, a `wss` connect panics, once
    /// something listens there, if the app turns on one of the `rustls` features
    /// of `tokio-tungstenite` and has neither installed a default `rustls` crypto
    /// provider nor turned on exactly one of `rustls`'s provider features.
    pub url: String,
    /// Optional shared bearer token, sent as `Authorization: Bearer …` on the
    /// handshake. The WebSocket library logs that request, token included, at
    /// `log`'s `trace` level: keep `tungstenite` above it in a log others read.
    pub auth_token: Option<Secret>,
    /// The name this client says `hello` with; unique among the daemon's live
    /// sessions. It has 1 to
    /// [`MAX_REMOTE_CLIENT_NAME`](crate::protocol::control::MAX_REMOTE_CLIENT_NAME)
    /// bytes and no control character: `connect` refuses any other with
    /// [`Code::BadRequest`], before it dials.
    pub client_name: String,
    /// Bound on the events that wait to be read from the event stream
    /// ([`WsEvents`]). Zero counts as one.
    ///
    /// The connection is read on when they are that many, so an event stream
    /// read slowly, or not at all, holds up no call and no health view, and the
    /// daemon does not disconnect its client. An event there is no room for is
    /// dropped, and its subscription is owed what it lost, which the stream
    /// yields after the events that were waiting then, and ahead of any newer one
    /// of the pair:
    ///
    /// - one [`Gap`](datamancer_core::ControlKind::Gap) over the `source_ts` of
    ///   all the data dropped, stamped with this client's clock. A `Gap` of the
    ///   daemon's that found no room is part of it, and makes its span `None`
    ///   if it had none;
    /// - the latest state, in place of those before it. It is left out when the
    ///   stream was last told the same, and may be when the subscription has
    ///   ended since;
    /// - its [`Ended`](datamancer_core::SubscriptionState::Ended), which is never
    ///   lost. Subscriptions of one pair that all ended unread are told as one,
    ///   the loss of each in the one `Gap` before the newest `Ended`.
    ///
    /// The terminal [`SessionClosing`](datamancer_core::ControlKind::SessionClosing)
    /// is never dropped either.
    ///
    /// The first event that finds no room is warned of by `tracing`, and the next
    /// only once the stream has been read empty. That tells such a `Gap` from
    /// one of the daemon's.
    ///
    /// Size this for the most that arrives while the consumer is busy. A
    /// backfill counts: the daemon sends one as fast as the connection is read,
    /// not as fast as the stream is, so one longer than this that is read slowly
    /// becomes a `Gap`. A `Feed` goes on after what that `Gap` spans and does not
    /// go back for it. Memory is taken only as events wait, so a large bound costs
    /// a consumer that keeps up nothing.
    pub event_buffer: usize,
}

impl WsConfig {
    /// The event buffer bound a new config starts with. It is more than the
    /// same-host client's: there a full buffer slows the daemon and drops
    /// nothing, and here it [loses data](Self::event_buffer).
    pub const DEFAULT_EVENT_BUFFER: usize = 65_536;

    /// A config for `url` and `client_name`, with no auth token and a
    /// [`Self::DEFAULT_EVENT_BUFFER`]-event buffer.
    ///
    /// # Arguments
    ///
    /// * `url` - the daemon's WS endpoint.
    /// * `client_name` - the client's name; see [`Self::client_name`].
    #[must_use]
    pub fn new(url: impl Into<String>, client_name: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            auth_token: None,
            client_name: client_name.into(),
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
    /// The [`WsConfig`] cannot be made into a request: its URL does not parse or
    /// cannot be used for a WebSocket, or its auth token is not a valid header
    /// value. A `wss` URL is one that cannot be used in a build where no TLS
    /// feature of `tokio-tungstenite` is on, by either way [`WsConfig::url`]
    /// gives. Connecting again with the same config fails the same way.
    #[error("invalid config: {0}")]
    Config(String),
    #[error("protocol violation: {0}")]
    Protocol(String),
    /// The daemon did not accept the wire version this client offered at the
    /// handshake: it refused the handshake with status 400 over that, or answered
    /// it with no subprotocol or with another than `client`. It speaks another
    /// wire version, so connecting again fails the same way until one side is
    /// replaced. The daemon's own version is not read.
    ///
    /// A refusal that reaches this client through something that splits it reads as
    /// a [`Self::Socket`], and is retried, if the daemon is of a release that does
    /// not state its version in the refusal's header.
    #[error("the daemon speaks another wire version than {client}")]
    WireVersion {
        /// The subprotocol this client speaks.
        client: &'static str,
    },
    /// The daemon refused the handshake with status 401: it asks for a bearer
    /// token, and the [`WsConfig`] has none or a wrong one. Connecting again
    /// with the same config fails the same way while the daemon's token is
    /// the same.
    #[error("the daemon refused the bearer token")]
    Unauthorized,
    /// The daemon speaks this client's wire version and accepted its `hello`,
    /// but is of a version this client does not talk to: the major versions
    /// differ, or the minor ones while the major is 0. Connecting again fails
    /// the same way until one side is replaced.
    #[error("the daemon is of version {daemon}, which client version {client} does not talk to")]
    VersionSkew {
        /// The daemon's version, from its answer to `hello`.
        daemon: String,
        /// This client's version.
        client: String,
    },
}

/// Whether `refusal`, of status 400, is the daemon's of the wire version and not
/// a proxy's own. The daemon states its version in the header; one that does not
/// says so in the body, of which only a part may have been read.
fn refuses_the_wire_version(refusal: &Response<Option<Vec<u8>>>) -> bool {
    let body = refusal.body().as_deref().unwrap_or_default();
    refusal.headers().contains_key("sec-websocket-protocol")
        || body
            .windows(WIRE_VERSION_REFUSAL.len())
            .any(|said| said == WIRE_VERSION_REFUSAL.as_bytes())
}

#[cfg(feature = "feed")]
impl From<WsClientError> for crate::ConnectError {
    /// A [`WsClientError::Config`], a [`WsClientError::WireVersion`], a
    /// [`WsClientError::Unauthorized`] and a [`WsClientError::VersionSkew`]
    /// are not retried; every other failure is. A `WireVersion` and a
    /// `VersionSkew` are a
    /// [`ConnectCause::VersionSkew`](crate::ConnectCause::VersionSkew), whose
    /// `daemon` names no version for a `WireVersion`, since none is read; the
    /// others are a [`ConnectCause::Transport`](crate::ConnectCause::Transport).
    fn from(err: WsClientError) -> Self {
        use crate::ConnectCause;
        match err {
            WsClientError::WireVersion { client } => Self::fatal(ConnectCause::VersionSkew {
                daemon: "of another wire version".to_string(),
                client: client.to_string(),
            }),
            WsClientError::VersionSkew { daemon, client } => {
                Self::fatal(ConnectCause::VersionSkew { daemon, client })
            }
            WsClientError::Config(_) | WsClientError::Unauthorized => {
                Self::fatal(ConnectCause::Transport(err.to_string()))
            }
            WsClientError::Socket(_) | WsClientError::Codec(_) | WsClientError::Protocol(_) => {
                Self::retryable(ConnectCause::Transport(err.to_string()))
            }
        }
    }
}

impl From<HelloFault> for WsClientError {
    fn from(fault: HelloFault) -> Self {
        match fault {
            HelloFault::VersionSkew { daemon, client } => Self::VersionSkew { daemon, client },
            HelloFault::Protocol(what) => Self::Protocol(what),
        }
    }
}

/// Why no WebSocket connection can be made to `uri`, if none can: the fault
/// is in the URL alone, whatever listens at its address and however this was
/// built. Never quotes the URL.
fn url_fault(uri: &tokio_tungstenite::tungstenite::http::Uri) -> Option<&'static str> {
    match uri.scheme_str() {
        Some("ws" | "wss") => {}
        Some(_) => return Some("its scheme is neither ws nor wss"),
        None => return Some("it has no scheme"),
    }
    let authority = uri.authority()?.as_str();
    let host = uri.host().unwrap_or_default();
    if host.is_empty() {
        return Some("it names no host");
    }
    // What follows the host is nothing, or a colon and a port. A port that
    // is no port number would be dialed as the scheme's default one.
    let after_host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host_and_port)| host_and_port)
        .strip_prefix(host)
        .unwrap_or_default();
    if after_host.len() > 1 && uri.port_u16().is_none() {
        return Some("its port is not a port number");
    }
    if uri.port_u16() == Some(0) {
        return Some("nothing can listen on its port, 0");
    }
    None
}

type WriteHalf<S> = SplitSink<WebSocketStream<S>, Message>;

/// The pending-request table plus a `closed` latch, both behind the one
/// mutex. The reader task sets `closed` and clears the table atomically (with
/// respect to this lock) when the read half dies; `request()` checks
/// `closed` before inserting under the same lock. That ordering closes the
/// half-open-socket race: without it, a request registered *after* the
/// reader has already exited (read half dead, write buffer still accepting)
/// would wait out its limit, since nothing would clear its entry before.
#[derive(Default)]
struct PendingTable {
    /// Where each call that waits for its answer is told it.
    map: HashMap<RequestId, oneshot::Sender<Answer>>,
    closed: bool,
    /// The requests to be written, in order.
    queue: VecDeque<Outgoing>,
    /// Wakes the [writer](run_writer), for a request queued.
    queued: Arc<Notify>,
    /// The pairs asked for, to know which to give back.
    pairs: Pairs,
    /// The subscribes and unsubscribes not answered, whether or not their
    /// callers still wait.
    asked: HashMap<RequestId, Asked>,
    /// Those of `asked` that were written and whose callers have gone: the
    /// latest [`GIVEN_UP_LIMIT`].
    given_up: BTreeSet<RequestId>,
    /// How many subscribes and unsubscribes were registered.
    asked_so_far: u64,
    /// The `close` whose write has begun. No request is written behind it.
    last: Option<RequestId>,
    /// Whether `last` was answered, or its write failed.
    last_answered: watch::Sender<bool>,
    /// Whether this client is ending its session: a `close` was queued, or every
    /// clone of the client has gone.
    closed_here: watch::Sender<bool>,
    health: HealthAsk,
}

/// How many subscribes and unsubscribes whose callers have gone are kept until
/// their answers come. One more, and the oldest counts as answered with nothing
/// that says what became of it.
const GIVEN_UP_LIMIT: usize = 256;

impl PendingTable {
    /// Queue `request` behind those before it. A `close` counts from here,
    /// however long the daemon takes to read what is ahead of it.
    fn push(&mut self, request: Outgoing) {
        if request.is_close {
            self.closed_here.send_replace(true);
        }
        self.queue.push_back(request);
        self.queued.notify_one();
    }

    /// The request to write next, if there is one: none behind a `close`.
    fn next_to_write(&mut self) -> Option<Outgoing> {
        if self.closed || self.last.is_some() {
            return None;
        }
        let next = self.queue.pop_front()?;
        if next.is_close {
            self.last = Some(next.id);
        }
        Some(next)
    }

    /// Request `id` has `answer`, or can have none for the failure it is: tell
    /// its caller, if it still waits. What the answer has given back is queued
    /// first, ahead of that caller's next request.
    fn answered(&mut self, id: RequestId, answer: Answer) {
        if self.health.is_asked_as(id) {
            return self.health.settle(answer.map(|_| ()));
        }
        let waiting = self.map.remove(&id);
        self.settle(id, Some(&answer), waiting.is_some());
        if self.last == Some(id) {
            self.last_answered.send_replace(true);
        }
        if let Some(waiting) = waiting {
            let _ = waiting.send(answer);
        }
    }

    /// The caller of request `id` has gone, dropped or for its limit. A request
    /// not written is not sent, unless it is a `close`. False, with nothing done,
    /// if the caller was sent its answer or the connection has ended.
    fn give_up(&mut self, id: RequestId) -> bool {
        if self.map.remove(&id).is_none() {
            return false;
        }
        let unsent = |next: &Outgoing| next.id == id && !next.is_close;
        if let Some(at) = self.queue.iter().position(unsent) {
            self.queue.remove(at);
            self.settle(id, None, false);
        } else if self.asked.contains_key(&id) {
            self.given_up.insert(id);
            if self.given_up.len() > GIVEN_UP_LIMIT
                && let Some(oldest) = self.given_up.pop_first()
            {
                self.settle(oldest, Some(&Err(ClientError::TimedOut)), false);
            }
        }
        true
    }

    /// Subscribe or unsubscribe `id` got `answer`, or was not sent if `None`:
    /// queue an unsubscribe if that leaves its pair to be given back. A pair is
    /// given back over a subscribe whose caller no longer `waits` or cannot use
    /// the reply, unless another caller holds it.
    fn settle(&mut self, id: RequestId, answer: Option<&Answer>, waits: bool) {
        let Some(Asked {
            place,
            pair,
            subscribe,
        }) = self.asked.remove(&id)
        else {
            return;
        };
        self.given_up.remove(&id);
        let give_back = if let Some(spec) = subscribe {
            let mut met = if waits { Met::Claimed } else { Met::Unclaimed };
            let says = match answer {
                Some(Ok(reply)) => {
                    let honored = spec.check_subscribed::<WsClientError>(&reply.opened());
                    if honored.is_err() {
                        met = Met::Unclaimed;
                    }
                    Says::Opened
                }
                Some(Err(ClientError::Refused(r))) => Says::refused(Some(r.code), Some(r.verdict)),
                Some(Err(_)) => Says::Unreadable,
                None => Says::Refused,
            };
            self.pairs.answered(&pair, place, says, met)
        } else {
            match answer {
                Some(Err(e)) if e.verdict() != Some(Verdict::AlreadySo) => {
                    let in_doubt = e.may_have_taken_effect();
                    self.pairs.not_let_go(&pair, place, in_doubt)
                }
                Some(_) => self.pairs.let_go(&pair, place),
                None => self.pairs.not_let_go(&pair, place, false),
            }
        };
        if give_back {
            self.unsubscribe(pair);
        }
    }

    /// Queue an unsubscribe of the pair that nobody waits for.
    fn unsubscribe(&mut self, (instrument, kind): Pair) {
        let spec = UnsubscribeSpec::new(instrument, kind);
        self.push_for_nobody(Request::Unsubscribe { spec });
    }

    /// Ask the daemon to end the session, unless it was asked.
    fn end_session(&mut self) {
        if self.closed || *self.closed_here.borrow() {
            return;
        }
        self.push_for_nobody(Request::Close);
    }

    /// Queue `request`, whose answer nobody waits for.
    fn push_for_nobody(&mut self, request: Request) {
        let is_close = matches!(request, Request::Close);
        if let Ok(text) = request_text(&RequestFrame::new(NOBODY, request)) {
            self.push(Outgoing {
                id: NOBODY,
                text,
                is_close,
            });
        }
    }
}

/// The text frame of `request`, unless it is longer than the daemon takes.
fn request_text(request: &RequestFrame) -> Result<String, ClientError<WsClientError>> {
    let text = serde_json::to_string(request).map_err(WsClientError::from)?;
    check_request_length(text.len())?;
    Ok(text)
}

/// Where a caller of [`Client::watch_health`] waits to hear how it went. One let
/// go of untold [asks again](WsClient::ask_health), which finds whether the
/// connection has ended.
type HealthCaller = oneshot::Sender<Result<(), ClientError<WsClientError>>>;

/// Whether the daemon was asked to send its health, which it is once for every
/// caller. A request made is not in the table's map, so it stands though its
/// callers have gone.
#[derive(Default)]
enum HealthAsk {
    /// Not asked, or the request failed.
    #[default]
    NotAsked,
    /// Request `id` has no answer yet, for which its `asker` and those that
    /// `joined` it wait.
    Asked {
        id: RequestId,
        asker: HealthCaller,
        joined: Vec<HealthCaller>,
    },
    /// The daemon sends its health.
    Watching,
}

impl HealthAsk {
    /// Whether `id` is the request with no answer yet.
    fn is_asked_as(&self, id: RequestId) -> bool {
        matches!(self, Self::Asked { id: asked, .. } if *asked == id)
    }

    /// The request has `outcome`: tell every caller. A failure that is no
    /// refusal cannot be cloned, so it is the asker's, and those that joined are
    /// let go to ask for themselves.
    fn settle(&mut self, outcome: Result<(), ClientError<WsClientError>>) {
        let next = match outcome {
            Ok(()) => Self::Watching,
            Err(_) => Self::NotAsked,
        };
        let Self::Asked { asker, joined, .. } = std::mem::replace(self, next) else {
            return;
        };
        for caller in joined {
            let _ = caller.send(match &outcome {
                Ok(()) => Ok(()),
                Err(ClientError::Refused(refusal)) => Err(ClientError::Refused(refusal.clone())),
                Err(_) => break,
            });
        }
        let _ = asker.send(outcome);
    }
}

/// The id of a request whose answer nobody waits for.
const NOBODY: RequestId = RequestId::new(0);

/// The id the connection's `hello` is sent with.
const HELLO: RequestId = RequestId::new(1);

/// The number of the id a client's first call is sent with. Each later call's
/// is the next.
const FIRST_CALL: u64 = 2;

/// A subscribe or an unsubscribe that is not answered.
struct Asked {
    /// Its place among all of them, in the order they are written.
    place: RequestId,
    pair: Pair,
    /// What a subscribe asked for; `None` for an unsubscribe.
    subscribe: Option<SubscriptionSpec>,
}

type Pending = Arc<Mutex<PendingTable>>;

/// What a request's caller waits for: its reply, or why there is none.
type Answer = Result<Reply, ClientError<WsClientError>>;

/// A request for the [writer](run_writer).
struct Outgoing {
    id: RequestId,
    text: String,
    is_close: bool,
}

/// A connected WebSocket client. See [`Client`] for the transport-agnostic
/// contract.
///
/// [`close`](Client::close) ends the session, and so does dropping the last
/// clone, wherever that is done: the daemon is asked to end it. The event stream
/// goes on, and ends with the terminal `SessionClosing`, however slowly it is
/// read. It ends without one if the connection is lost first, or is too slow to
/// carry what the daemon has yet to send in the few seconds it gives a session's
/// end. Whoever reads the stream of a session that is to last holds a clone. A
/// [`HealthStream`] or a [`LinkWatch`] keeps no session open.
///
/// A consumer that does not keep up with its events costs itself those that do
/// not fit [`WsConfig::event_buffer`], which says how it is told of them. It
/// holds up nothing else on the connection.
///
/// [`link`](Client::link) reports from the socket. It is
/// [`Unresponsive`](crate::LinkStatus::Unresponsive) once nothing has come for
/// [`MISSED_BEATS`](LinkWatch::MISSED_BEATS) of the beats the daemon states,
/// which ends no stream and no call, and `Up` again at the next byte, so a large
/// reply on a slow connection does not read as silence while it is arriving. Over
/// TLS a byte comes only with the whole of its record, of 16 KiB at most. When
/// the connection ends it is `Ended`, with the first of these that holds:
///
/// - [`LinkEnd::Closed`]: this client was closed, or its last clone dropped;
/// - [`LinkEnd::Shutdown`]: the daemon had said that it was shutting down;
/// - [`LinkEnd::Unreadable`]: the client closed the connection over data it could
///   not read;
/// - [`LinkEnd::Lost`]: any other end.
///
/// A call waits for its answer for the bound the daemon states and
/// [`MISSED_BEATS`](LinkWatch::MISSED_BEATS) beats more, then fails with
/// [`ClientError::TimedOut`], which ends no connection and no stream. One whose
/// request waits its turn to be written is not sent then, unless it is a
/// [`close`](Client::close). A call whose future is dropped is let go of in the
/// same way. What the daemon opened, or still opens, for a subscribe that failed
/// so or was dropped is given back, unless another call on this client was told
/// that it holds the pair.
///
/// The daemon closes the connection of a session that is ending. The client
/// reads on until then, dropped or not, for as long as a call waits for its
/// answer, from its own close or from the daemon's word that it is shutting
/// down. It then ends the connection itself, once it has read what had come by
/// then.
///
/// A task on the runtime [`connect`](Client::connect) was called on writes the
/// requests, one at a time and in the order the calls were first polled, so a
/// call that is not polled holds up no other.
///
/// # Panics
///
/// The client needs a tokio runtime with I/O and time enabled. Dropping it needs
/// none.
#[derive(Clone)]
pub struct WsClient(Arc<Shared>);

/// What the clones of a [`WsClient`] share.
struct Shared {
    pending: Pending,
    /// The number of the id the next request is sent with.
    next_id: AtomicU64,
    /// What this client's health streams are cloned from.
    health: HealthStream,
    link: LinkWatch,
    /// The version the daemon stated in its answer to `hello`.
    version: String,
    figures: Figures,
}

/// Dropping the last clone of a client ends its session, as a
/// [`close`](Client::close) does.
impl Drop for Shared {
    fn drop(&mut self) {
        // A poisoned table is of no use to anyone, and a drop must not panic.
        if let Ok(mut table) = self.pending.lock() {
            table.end_session();
        }
    }
}

/// The end that a failed read of the socket is: [`LinkEnd::Unreadable`] when what
/// the server sent breaks the WebSocket protocol, is a text that is not UTF-8 or
/// is over the size this client takes, and otherwise [`LinkEnd::Lost`]. Once the
/// server's Close frame has been read (`server_closed`), a socket error is the
/// server dropping the connection it closed, and is lost as [`SERVER_CLOSED`].
fn read_failure(error: &tokio_tungstenite::tungstenite::Error, server_closed: bool) -> LinkEnd {
    use tokio_tungstenite::tungstenite::Error;
    use tokio_tungstenite::tungstenite::error::ProtocolError;

    let reason = error.to_string();
    match error {
        Error::Io(_) if server_closed => LinkEnd::lost(SERVER_CLOSED),
        // These are of a connection that is going, not of data.
        Error::Protocol(
            ProtocolError::ResetWithoutClosingHandshake
            | ProtocolError::ReceivedAfterClosing
            | ProtocolError::SendAfterClosing,
        ) => LinkEnd::lost(reason),
        Error::Protocol(_) | Error::Utf8(_) | Error::Capacity(_) => LinkEnd::unreadable(reason),
        _ => LinkEnd::lost(reason),
    }
}

/// Whom [`run_reader`] reads for. Dropped, it [ends the link](Self::end_link)
/// and the event stream, however the reader ends: a panic and its runtime's
/// shutdown included.
struct Readers {
    pending: Pending,
    events: EventsIn,
    reporter: LinkReporter,
    health: HealthReporter,
    /// Whether the daemon has said that it is shutting down.
    closing: bool,
}

impl Readers {
    /// The connection has ended: by this client if it asked for that, else by
    /// the daemon's shutdown if it said so, else as `seen`.
    fn ended(&self, seen: LinkEnd) {
        let closed_here = {
            let table = self.pending.lock().expect("pending poisoned");
            *table.closed_here.borrow()
        };
        self.end_link(if closed_here {
            LinkEnd::Closed
        } else {
            daemon_end(self.closing, seen)
        });
    }

    /// Report the link's end, then fail every pending request. The first end
    /// is the one reported.
    fn end_link(&self, end: LinkEnd) {
        // Latched, so that a request that races this is rejected at once
        // instead of hanging. The end is reported under the lock, so that
        // whoever has seen it finds the table closed. A drop must not panic, and
        // a poisoned table is emptied all the same.
        let mut table = self
            .pending
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        table.closed = true;
        self.reporter.end(end);
        table.map.clear();
        table.queue.clear();
        table.asked.clear();
        table.given_up.clear();
        table.pairs = Pairs::default();
        table.health = HealthAsk::NotAsked;
    }

    /// Hand `answer` to the caller of request `id`, if it still waits. The view
    /// that answers a `watch-health` goes to the health streams, ahead of those
    /// callers.
    fn deliver(&self, id: RequestId, mut answer: Answer) {
        let mut table = self.pending.lock().expect("pending poisoned");
        if table.health.is_asked_as(id) {
            answer = answer.and_then(|mut reply| {
                let view = reply.health.take().ok_or_else(|| {
                    protocol_error("ok watch-health reply missing health payload")
                })?;
                self.health.tell(view);
                Ok(reply)
            });
        }
        table.answered(id, answer);
    }

    /// Hand one line from the daemon to whoever waits for it: a reply to its
    /// caller, and a health view to every health stream; or record that the
    /// daemon is closing if it says so. A reply that does not decode still says
    /// whose it is, and fails that call. A line that names no request, which may
    /// be the refusal a caller waits for, is dropped with a warning that quotes
    /// none of it.
    fn route(&mut self, line: &str) {
        let (id, answer) = match ServerLine::parse(line) {
            Ok(ServerLine::Reply(reply)) => {
                (reply.id, reply.into_result().map_err(ClientError::Refused))
            }
            Ok(ServerLine::Push(Push::Health { view })) => return self.health.tell(view),
            Ok(ServerLine::Push(Push::Closing { .. })) => {
                self.closing = true;
                return;
            }
            Ok(ServerLine::Push(Push::Beat { .. } | Push::QueryEnd { .. } | Push::Unknown)) => {
                return;
            }
            Err(unreadable) => {
                let error = protocol_error(format!("unreadable reply: {}", unreadable.source));
                (unreadable.id, Err(error))
            }
        };
        let Some(id) = id else {
            tracing::warn!("dropped a control line that names no request");
            return;
        };
        self.deliver(id, answer);
    }

    /// Hand on one text from the daemon, an event frame or a line of the control
    /// vocabulary. Fails with the link's end over one that cannot be read.
    async fn take(&mut self, text: &str) -> Result<(), LinkEnd> {
        match EventFrame::decode(text) {
            Ok(Decoded::Frame(frame)) => {
                self.events.put(from_wire(&frame));
                // The socket hands over many frames without waiting: this lets
                // other tasks run once this one has used up its turn.
                tokio::task::coop::consume_budget().await;
            }
            // A frame type from a newer server: skipped.
            Ok(Decoded::UnknownType) => {}
            Ok(Decoded::NotAnEventFrame) => self.route(text),
            // Lost data that names no subscription to tell it to, so it ends
            // the connection (see `Client`), and the daemon drops this client's
            // subscriptions.
            Err(_) => {
                return Err(LinkEnd::unreadable(
                    "an event frame that does not decode, or a text that is not JSON",
                ));
            }
        }
        Ok(())
    }
}

impl Drop for Readers {
    fn drop(&mut self) {
        self.end_link(LinkEnd::lost("the task that read the connection stopped"));
    }
}

/// Why a connection the server closed with no more said is lost.
const SERVER_CLOSED: &str = "the server closed the connection";

/// The end of a connection that the daemon did not close in time.
fn kept_open(server_closed: bool) -> LinkEnd {
    LinkEnd::lost(if server_closed {
        SERVER_CLOSED
    } else {
        "the daemon did not close the connection in time"
    })
}

/// Write the requests queued in `pending`, one at a time: the task that runs this
/// owns the write half, so no caller holds it. It goes on until `link` has
/// ended, and writes no request then, one half written included. Behind a
/// `close` it writes none either: the daemon reads none after it, and a socket
/// closed on unread data can lose what was sent on it. It then closes the
/// connection, waiting for the daemon to take that for no longer than `silence`.
async fn run_writer<S: AsyncRead + AsyncWrite + Unpin>(
    mut write: WriteHalf<S>,
    pending: Pending,
    link: LinkWatch,
    silence: Duration,
) {
    let queued = Arc::clone(&pending.lock().expect("pending poisoned").queued);
    let mut ended = pin!(link.ended());
    loop {
        let next = pending.lock().expect("pending poisoned").next_to_write();
        let Some(Outgoing { id, text, .. }) = next else {
            match select(ended.as_mut(), pin!(queued.notified())).await {
                Either::Left(_) => break,
                Either::Right(_) => continue,
            }
        };
        let writing = write.send(Message::Text(text.into()));
        let written = match select(ended.as_mut(), writing).await {
            Either::Left(_) => break,
            Either::Right((written, _)) => written,
        };
        if let Err(e) = written {
            let failed = Err(ClientError::Transport(e.into()));
            let mut table = pending.lock().expect("pending poisoned");
            table.answered(id, failed);
        }
    }
    // Best effort: a socket that has failed has nothing to close.
    let _ = timeout(silence, write.close()).await;
}

/// When a byte last came from the daemon.
struct LastHeard(watch::Receiver<Instant>);

impl LastHeard {
    /// Ready once nothing has come for `limit`, as [`overdue`] judges it.
    async fn silent_for(&mut self, limit: Duration) {
        loop {
            let heard = *self.0.borrow_and_update();
            overdue(heard + limit).await;
            if *self.0.borrow_and_update() == heard {
                return;
            }
        }
    }

    /// Ready once the daemon's silence begins or ends: while it is `silent`, at
    /// the next byte, and otherwise once none has come for `limit`.
    async fn turned(&mut self, silent: bool, limit: Duration) {
        if !silent {
            self.silent_for(limit).await;
        } else if self.0.changed().await.is_err() {
            // The socket is gone, and its reader is told so by reading.
            std::future::pending::<()>().await;
        }
    }
}

/// A connection to the daemon, and when it was last heard on it.
struct Connection<S> {
    ws: WebSocketStream<S>,
    heard: LastHeard,
}

/// `socket`, and when a byte was last read from it.
fn heard_on<S: AsyncRead>(
    socket: S,
) -> (
    InspectReader<S, impl FnMut(&[u8]) + Send + 'static>,
    LastHeard,
) {
    let (last, heard) = watch::channel(Instant::now());
    let note = move |_: &[u8]| {
        last.send_replace(Instant::now());
    };
    (InspectReader::new(socket, note), LastHeard(heard))
}

/// Ready once `at` has come and the runtime has looked at its sockets since. A
/// `select!` that polls this behind a read so finds what was received before
/// `at`, however late its task runs.
async fn overdue(at: Instant) {
    sleep_until(at).await;
    tokio::task::yield_now().await;
}

/// Read the socket until it ends or sends what cannot be read, handing each
/// frame to whoever waits for it in `readers` and judging the daemon's silence
/// by `figures`. A session that is ending, whichever side ends it, has the time
/// of one call for the daemon to close the connection, which no frame renews.
/// The client then ends it, once it has read what it had received, for which it
/// takes no longer than the daemon may be silent. The end is reported before any
/// caller is let go, so each finds it.
async fn run_reader<S: AsyncRead + AsyncWrite + Unpin>(
    mut read: SplitStream<WebSocketStream<S>>,
    mut heard: LastHeard,
    mut readers: Readers,
    mut closed_here: watch::Receiver<bool>,
    figures: Figures,
) {
    // Neither a slow event stream nor a dropped one ends this loop or holds it
    // up: the socket carries the replies too.
    let mut server_closed = false;
    let mut silent = false;
    // When the daemon's time to close the connection of an ending session is
    // up, and when reading what had come by then is to be over.
    let mut limit: Option<Instant> = None;
    let mut read_out = None;
    let end = loop {
        if *closed_here.borrow_and_update() || readers.closing || server_closed {
            let now = Instant::now();
            let at = *limit.get_or_insert(now + figures.call());
            if at <= now && *read_out.get_or_insert(now + figures.silence()) <= now {
                break kept_open(server_closed);
            }
        }
        tokio::select! {
            // The socket first, so that a frame already received is read before
            // the silence or the limit is judged.
            biased;
            frame = read.next() => {
                let frame = match frame {
                    Some(Ok(frame)) => frame,
                    Some(Err(e)) => break read_failure(&e, server_closed),
                    None => break LinkEnd::lost(SERVER_CLOSED),
                };
                if std::mem::take(&mut silent) {
                    readers.reporter.up();
                }
                match frame {
                    Message::Text(text) => {
                        if let Err(end) = readers.take(&text).await {
                            break end;
                        }
                    }
                    Message::Close(_) => server_closed = true,
                    _ => {}
                }
            }
            Ok(()) = closed_here.changed() => {}
            () = heard.turned(silent, figures.silence()) => {
                silent = !silent;
                if silent {
                    readers.reporter.unresponsive();
                } else {
                    readers.reporter.up();
                }
            }
            () = overdue(limit.unwrap_or_else(Instant::now)), if limit.is_some() => {
                break kept_open(server_closed);
            }
        }
    };
    readers.ended(end);
}

/// A call that waits for its answer. Dropped without having taken it, it gives
/// up on the request, and gives back the pair of a delivered one that nobody else
/// holds.
struct Awaited<'a> {
    shared: &'a Shared,
    id: RequestId,
    answer: oneshot::Receiver<Answer>,
    /// The pair a subscribe or an unsubscribe is of, and its place among them.
    asked: Option<(Pair, RequestId)>,
}

impl Drop for Awaited<'_> {
    fn drop(&mut self) {
        // As for `Shared`.
        let Ok(mut table) = self.shared.pending.lock() else {
            return;
        };
        if !table.give_up(self.id)
            && self.answer.try_recv().is_ok()
            && let Some((pair, place)) = self.asked.take()
            && table.pairs.unread(&pair, place)
        {
            table.unsubscribe(pair);
        }
    }
}

/// What limits a [`connect`](Client::connect), which has yet to hear the figures
/// its daemon states.
const CONNECT: Figures = Figures {
    heartbeat: HEARTBEAT,
    answer_within: ANSWER_WITHIN,
};

impl WsClient {
    /// Say `hello` as `client_name` on a connection just made, and start the
    /// tasks that serve it.
    async fn over<S>(
        Connection { ws, heard }: Connection<S>,
        client_name: String,
        event_buffer: usize,
    ) -> Result<(Self, WsEvents), ClientError<WsClientError>>
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let (mut write, mut read) = ws.split();
        let Welcome {
            version,
            figures,
            ahead,
        } = say_hello(&mut write, &mut read, client_name).await?;
        let (events_in, events) = events::channel(event_buffer);
        if let Some(event) = ahead.last_event {
            events_in.put(event);
        }
        let pending = Pending::default();
        let closed_here = pending
            .lock()
            .expect("pending poisoned")
            .closed_here
            .subscribe();
        let (reporter, link) = LinkWatch::channel(figures.heartbeat);
        let (health_reporter, health) = HealthStream::channel(&link);
        tokio::spawn(run_writer(
            write,
            Arc::clone(&pending),
            link.clone(),
            figures.silence(),
        ));
        let readers = Readers {
            pending: Arc::clone(&pending),
            events: events_in,
            reporter,
            health: health_reporter,
            closing: ahead.closing,
        };
        tokio::spawn(run_reader(read, heard, readers, closed_here, figures));
        let shared = Shared {
            pending,
            next_id: AtomicU64::new(FIRST_CALL),
            health,
            link,
            version,
            figures,
        };
        Ok((Self(Arc::new(shared)), events))
    }

    async fn request(&self, request: Request) -> Result<Reply, ClientError<WsClientError>> {
        let id = self.next_id();
        let frame = RequestFrame::new(id, request);
        // Before registering: a request that cannot be sent must not leave a
        // stale entry in `pending`.
        let json = request_text(&frame)?;
        let Some(mut awaited) = self.hand_over(id, &frame.request, json) else {
            return Err(self.ended().await);
        };
        let in_time = timeout(self.0.figures.call(), &mut awaited.answer).await;
        let answer = if let Ok(answer) = in_time {
            answer.ok()
        } else {
            if self.table().give_up(id) {
                return Err(ClientError::TimedOut);
            }
            // It came with the limit, or the connection ended with it.
            awaited.answer.try_recv().ok()
        };
        match answer {
            Some(answer) => answer,
            None => Err(self.ended().await),
        }
    }

    fn table(&self) -> MutexGuard<'_, PendingTable> {
        self.0.pending.lock().expect("pending poisoned")
    }

    /// Register `request` under `id`, its text being `json`, and queue it for the
    /// writer. `None`, with neither done, once the connection has ended.
    fn hand_over(&self, id: RequestId, request: &Request, json: String) -> Option<Awaited<'_>> {
        let (tx, answer) = oneshot::channel();
        let mut table = self.table();
        // Once the reader has exited (read half dead), a write can still
        // succeed on a half-open socket (write buffer accepting, read
        // direction dead), so nothing would clear this entry before its caller
        // gave up. Fail fast instead of registering.
        if table.closed {
            return None;
        }
        table.map.insert(id, tx);
        let asked = match request {
            Request::Subscribe { spec } => {
                Some(((spec.instrument.clone(), spec.kind), Some(spec.clone())))
            }
            Request::Unsubscribe { spec } => Some(((spec.instrument.clone(), spec.kind), None)),
            _ => None,
        };
        let asked = asked.map(|(pair, subscribe)| {
            table.pairs.asked(pair.clone());
            table.asked_so_far += 1;
            let place = RequestId::new(table.asked_so_far);
            table.asked.insert(
                id,
                Asked {
                    place,
                    pair: pair.clone(),
                    subscribe,
                },
            );
            (pair, place)
        });
        // Under the lock, so that requests are written in the order they are
        // registered.
        let is_close = matches!(request, Request::Close);
        table.push(Outgoing {
            id,
            text: json,
            is_close,
        });
        Some(Awaited {
            shared: &self.0,
            id,
            answer,
            asked,
        })
    }

    /// The connection's end as the error of a call it left without an answer.
    /// The reader reports the end before it lets any caller go, so there is no
    /// wait.
    async fn ended(&self) -> ClientError<WsClientError> {
        ClientError::Ended(self.0.link.ended().await)
    }

    /// Wait until the last request there is, a `close`, was answered.
    async fn last_answered(&self) {
        let mut answered = self.table().last_answered.subscribe();
        // Does not fail: the table holds the sender, and this holds the table.
        let _ = answered.wait_for(|answered| *answered).await;
    }

    fn next_id(&self) -> RequestId {
        RequestId::new(self.0.next_id.fetch_add(1, Ordering::Relaxed))
    }

    /// Ask the daemon to send its health, unless it was asked already, and have
    /// `caller` told how that went. False, with neither done, once the
    /// connection has ended.
    fn ask_health(&self, caller: HealthCaller) -> Result<bool, ClientError<WsClientError>> {
        let mut table = self.table();
        if table.closed {
            return Ok(false);
        }
        match &mut table.health {
            HealthAsk::Watching => {
                let _ = caller.send(Ok(()));
            }
            HealthAsk::Asked { joined, .. } => {
                joined.retain(|caller| !caller.is_closed());
                joined.push(caller);
            }
            HealthAsk::NotAsked => {
                let id = self.next_id();
                let text = request_text(&RequestFrame::new(id, Request::WatchHealth))?;
                table.health = HealthAsk::Asked {
                    id,
                    asker: caller,
                    joined: Vec::new(),
                };
                table.push(Outgoing {
                    id,
                    text,
                    is_close: false,
                });
            }
        }
        Ok(true)
    }
}

/// Dial `request`'s URL, which has no [`url_fault`], and shake hands on it.
async fn open_socket(
    request: http::Request<()>,
    limits: WebSocketConfig,
) -> Result<
    Connection<impl AsyncRead + AsyncWrite + Unpin + Send + 'static>,
    tokio_tungstenite::tungstenite::Error,
> {
    let uri = request.uri();
    if uri.scheme_str() == Some("wss") {
        // Which TLS library there is only tokio-tungstenite knows, so it dials.
        // What the daemon sent in one piece with its side of the handshake is
        // lost here: before `hello` that can only be a ping or its Close frame.
        let (ws, _) = connect_async_with_config(request, Some(limits), false).await?;
        let (socket, heard) = heard_on(ws.into_inner());
        let ws = WebSocketStream::from_raw_socket(socket, Role::Client, Some(limits)).await;
        return Ok(Connection { ws, heard });
    }
    let host = uri.host().unwrap_or_default();
    let address = format!("{host}:{}", uri.port_u16().unwrap_or(80));
    let tcp = TcpStream::connect(address).await?;
    let (socket, heard) = heard_on(MaybeTlsStream::Plain(tcp));
    let (ws, _) = client_async_with_config(request, socket, Some(limits)).await?;
    Ok(Connection { ws, heard })
}

/// Dial `cfg.url`, offering this client's wire version and `cfg.auth_token`.
async fn dial(
    cfg: &WsConfig,
) -> Result<Connection<impl AsyncRead + AsyncWrite + Unpin + Send + 'static>, WsClientError> {
    let mut request = cfg
        .url
        .as_str()
        .into_client_request()
        .map_err(|e| WsClientError::Config(format!("url cannot be used: {e}")))?;
    // Judged before anything is dialed: with nothing listening these faults
    // would read as a refused socket.
    if let Some(fault) = url_fault(request.uri()) {
        return Err(WsClientError::Config(format!(
            "url cannot be used: {fault}"
        )));
    }
    if let Some(token) = &cfg.auth_token {
        let value = format!("Bearer {}", token.expose()).parse().map_err(|_| {
            WsClientError::Config("auth token is not a valid header value".to_string())
        })?;
        request.headers_mut().insert("authorization", value);
    }
    // Offer the wire version as a subprotocol. The daemon refuses the handshake
    // with a 400 of its own on a mismatch; a pre-versioning daemon instead
    // silently ignores the offer, which tungstenite's own echo validation turns
    // into a handshake error, as it does an answer other than the offer: all
    // three are named here as the wire version.
    request.headers_mut().insert(
        "sec-websocket-protocol",
        WS_SUBPROTOCOL
            .parse()
            .expect("static token is a valid header value"),
    );
    let limits = WebSocketConfig::default()
        .max_message_size(Some(MAX_LINE))
        .max_frame_size(Some(MAX_LINE));
    open_socket(request, limits).await.map_err(|e| {
        use tokio_tungstenite::tungstenite::Error;
        use tokio_tungstenite::tungstenite::error::{ProtocolError, UrlError};
        use tokio_tungstenite::tungstenite::http::StatusCode;

        let wire_version = WsClientError::WireVersion {
            client: WS_SUBPROTOCOL,
        };
        match e {
            Error::Protocol(ProtocolError::SecWebSocketSubProtocolError(_)) => wire_version,
            Error::Http(refusal)
                if refusal.status() == StatusCode::BAD_REQUEST
                    && refuses_the_wire_version(&refusal) =>
            {
                wire_version
            }
            Error::Http(refusal) if refusal.status() == StatusCode::UNAUTHORIZED => {
                WsClientError::Unauthorized
            }
            // The URL parsed, but no WebSocket request can be made from
            // it: its scheme, its host, or `wss` with no TLS built in.
            Error::Url(fault) if !matches!(fault, UrlError::UnableToConnect(_)) => {
                WsClientError::Config(format!("url cannot be used: {fault}"))
            }
            other => WsClientError::from(other),
        }
    })
}

/// What the daemon says in accepting a `hello`.
struct Welcome {
    version: String,
    figures: Figures,
    ahead: Ahead,
}

/// What a daemon that is shutting down said ahead of its reply to `hello`.
#[derive(Default)]
struct Ahead {
    /// Whether it said that it is shutting down.
    closing: bool,
    /// The session's `SessionClosing`.
    last_event: Option<MarketEvent>,
}

/// Say `hello` as `client` on a connection just made, and check that the daemon
/// is of a version this client talks to.
async fn say_hello<S: AsyncRead + AsyncWrite + Unpin>(
    write: &mut WriteHalf<S>,
    read: &mut SplitStream<WebSocketStream<S>>,
    client: String,
) -> Result<Welcome, ClientError<WsClientError>> {
    let hello = RequestFrame::new(HELLO, Request::Hello { client });
    let hello = request_text(&hello)?;
    write
        .send(Message::Text(hello.into()))
        .await
        .map_err(WsClientError::from)?;
    let mut ahead = Ahead::default();
    let reply = hello_reply(read, &mut ahead).await?;
    let reply = reply.into_result().map_err(ClientError::Refused)?;
    let version = daemon_version(&reply).map_err(WsClientError::from)?;
    Ok(Welcome {
        version: version.to_string(),
        figures: Figures::stated_in(&reply).map_err(WsClientError::from)?,
        ahead,
    })
}

/// The daemon's reply to `hello`, the one request there is, with what comes
/// before it put in `ahead`. The session has no subscription yet, so an event
/// frame ahead of the reply can only be its `SessionClosing`.
async fn hello_reply<S: AsyncRead + AsyncWrite + Unpin>(
    read: &mut SplitStream<WebSocketStream<S>>,
    ahead: &mut Ahead,
) -> Result<Reply, ClientError<WsClientError>> {
    let mut server_closed = false;
    let seen = loop {
        let text = match read.next().await {
            Some(Ok(Message::Text(text))) => text,
            Some(Ok(Message::Close(_))) => {
                server_closed = true;
                continue;
            }
            Some(Ok(_)) => continue,
            Some(Err(e)) => break read_failure(&e, server_closed),
            None => break LinkEnd::lost(SERVER_CLOSED),
        };
        match EventFrame::decode(&text) {
            Ok(Decoded::Frame(frame)) => {
                ahead.last_event = Some(from_wire(&frame));
                continue;
            }
            Ok(Decoded::UnknownType) => continue,
            Ok(Decoded::NotAnEventFrame) | Err(_) => {}
        }
        match ServerLine::parse(&text) {
            Ok(ServerLine::Reply(reply)) => return Ok(*reply),
            Ok(ServerLine::Push(push)) => {
                ahead.closing |= matches!(push, Push::Closing { .. });
            }
            Err(unreadable) => {
                let reason = format!("unreadable reply to hello: {}", unreadable.source);
                return Err(protocol_error(reason));
            }
        }
    };
    Err(ClientError::Ended(daemon_end(ahead.closing, seen)))
}

/// The failure of a call over `what` the daemon sent.
fn protocol_error(what: impl Into<String>) -> ClientError<WsClientError> {
    ClientError::Transport(WsClientError::Protocol(what.into()))
}

impl Client for WsClient {
    type Config = WsConfig;
    type Error = WsClientError;
    type Events = WsEvents;

    /// Open the connection and say `hello` on it as [`WsConfig::client_name`].
    /// The whole of it, the dial, the WebSocket handshake and the answer to
    /// `hello`, takes at most [`ANSWER_WITHIN`] and
    /// [`MISSED_BEATS`](LinkWatch::MISSED_BEATS) of [`HEARTBEAT`]. A connect that
    /// failed or was dropped leaves no connection behind.
    ///
    /// # Errors
    ///
    /// - [`ClientError::Transport`]: the connection could not be made, or the
    ///   daemon answered `hello` from a version this client does not talk to
    ///   ([`WsClientError::VersionSkew`]).
    /// - [`ClientError::Refused`]: the daemon refused the `hello`, as it does a
    ///   name one of its live sessions has; or the name is
    ///   [one it would not take](WsConfig::client_name), and nothing was dialed.
    /// - [`ClientError::Ended`]: the connection ended before the answer.
    /// - [`ClientError::TimedOut`]: there was no answer in time.
    async fn connect(cfg: Self::Config) -> Result<(Self, Self::Events), ClientError<Self::Error>> {
        check_remote_client_name(&cfg.client_name).map_err(ClientError::Refused)?;
        // Dropped by its limit or its caller, this has started no task, and the
        // socket goes with it.
        let connecting = async {
            let ws = dial(&cfg).await?;
            Self::over(ws, cfg.client_name, cfg.event_buffer).await
        };
        timeout(CONNECT.call(), connecting)
            .await
            .unwrap_or(Err(ClientError::TimedOut))
    }

    async fn subscribe(
        &self,
        spec: &SubscriptionSpec,
    ) -> Result<Subscribed, ClientError<Self::Error>> {
        let request = Request::Subscribe { spec: spec.clone() };
        // The reader gives back a pair whose reply cannot be read, or says that
        // it was not opened as asked.
        let subscribed = self.request(request).await?.opened();
        spec.check_subscribed(&subscribed)?;
        Ok(subscribed)
    }

    async fn unsubscribe(&self, spec: &UnsubscribeSpec) -> Result<(), ClientError<Self::Error>> {
        let request = Request::Unsubscribe { spec: spec.clone() };
        self.request(request).await.map(|_| ())
    }

    async fn snapshot(&self) -> Result<SystemSnapshot, ClientError<Self::Error>> {
        let reply = self.request(Request::Snapshot).await?;
        reply
            .snapshot
            .ok_or_else(|| protocol_error("ok snapshot reply missing snapshot payload"))
    }

    async fn instruments(
        &self,
        provider: Option<&ProviderId>,
    ) -> Result<InstrumentCatalog, ClientError<Self::Error>> {
        let request = Request::Instruments {
            provider: provider.cloned(),
        };
        let reply = self.request(request).await?;
        let instruments = reply
            .instruments
            .ok_or_else(|| protocol_error("ok instruments reply missing instruments payload"))?;
        Ok(InstrumentCatalog::new(
            instruments,
            reply.notes.unwrap_or_default(),
        ))
    }

    async fn capabilities(
        &self,
        instruments: &[Instrument],
    ) -> Result<Vec<InstrumentEntry>, ClientError<Self::Error>> {
        let request = Request::Capabilities {
            instruments: instruments.to_vec(),
        };
        let reply = self.request(request).await?;
        reply
            .capabilities
            .ok_or_else(|| protocol_error("ok capabilities reply missing capabilities payload"))
    }

    /// Ask the daemon to end the session, and return once it has answered, or
    /// once the connection has ended. With neither in the time a call has, this
    /// ends the connection itself, as [`LinkEnd::Closed`], and returns. The
    /// event stream goes on after that: it yields what the daemon still sends,
    /// its terminal `SessionClosing` last, and ends when the daemon closes the
    /// connection. A stream that ends without `SessionClosing` was cut short.
    ///
    /// No request is written behind it. Another `close` returns with this one's
    /// answer. Any other call made since fails with [`ClientError::Ended`] once the
    /// connection has ended, which it does when the stream's tail has been sent,
    /// read or not, or with [`ClientError::TimedOut`] if its own limit comes
    /// first.
    ///
    /// Dropping the client's last clone does the same, and does not wait.
    async fn close(&self) {
        // Whatever came of it, there is nothing more to ask: the link says how
        // the connection ends.
        tokio::select! {
            biased;
            _ = self.request(Request::Close) => {}
            // Behind another `close` it is not sent, and that one's answer is
            // its own.
            () = self.last_answered() => {}
        }
    }

    fn daemon_version(&self) -> &str {
        &self.0.version
    }

    fn link(&self) -> LinkWatch {
        self.0.link.clone()
    }

    async fn watch_health(&self) -> Result<HealthStream, ClientError<Self::Error>> {
        let watching = async {
            loop {
                let (caller, told) = oneshot::channel();
                if !self.ask_health(caller)? {
                    return Err(self.ended().await);
                }
                // Let go of untold, it goes round: the request it joined failed,
                // or the connection has ended.
                if let Ok(outcome) = told.await {
                    return outcome.map(|()| self.0.health.clone());
                }
            }
        };
        timeout(self.0.figures.call(), watching)
            .await
            .unwrap_or(Err(ClientError::TimedOut))
    }

    /// The session's events come on the socket itself and an `EventFrame` names
    /// no query, so a query's events could not be told from them: queries are
    /// iceoryx2-only.
    type Query = futures::stream::Empty<Result<MarketEvent, ClientError<WsClientError>>>;

    async fn query(
        &self,
        _spec: &QuerySpec,
    ) -> Result<(QueryId, Self::Query), ClientError<Self::Error>> {
        Err(queries_unsupported())
    }

    async fn cancel_query(&self, _query: QueryId) -> Result<(), ClientError<Self::Error>> {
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
mod link_tests;

#[cfg(test)]
mod tests {
    use crate::codes::{Code, Refusal, Verdict};
    #[cfg(feature = "feed")]
    #[test]
    fn a_bad_ws_config_is_not_retried() {
        use crate::ConnectError;

        let config = ConnectError::from(WsClientError::Config("bad token".into()));
        let protocol = ConnectError::from(WsClientError::Protocol("unreadable reply".into()));

        assert!(!config.retry);
        assert!(protocol.retry);
    }

    #[cfg(feature = "feed")]
    #[tokio::test]
    async fn a_ws_url_that_cannot_be_parsed_is_not_retried() {
        use crate::{Attach, Connect};

        for url in ["not a url", ""] {
            let mut attach = Attach::<WsClient>::new(WsConfig::new(url, "test"));
            let err = attach.connect(1).await.expect_err("no such endpoint");
            assert!(!err.retry, "{url:?} is retried: {err}");
        }
    }

    /// A URL no WebSocket request can be made from is the same fault whether
    /// or not anything listens at its address.
    #[cfg(feature = "feed")]
    #[tokio::test]
    async fn a_ws_url_that_cannot_be_used_is_not_retried_while_nothing_listens() {
        use crate::{Attach, Connect, ConnectCause};

        // A port that refuses: what a retry loop meets while the daemon is down.
        let closed = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        for url in [
            format!("http://{closed}"),         // not a WebSocket scheme
            format!("{closed}"),                // no scheme
            "ws://127.0.0.1:99999".to_string(), // a port that is none
            "ws://127.0.0.1:0".to_string(),     // one nothing can listen on
        ] {
            let mut attach = Attach::<WsClient>::new(WsConfig::new(url.clone(), "test"));
            let err = attach.connect(1).await.expect_err("an unusable url");
            assert!(!err.retry, "{url:?} is retried: {err}");
            assert!(
                matches!(&err.cause, ConnectCause::Transport(text)
                    if text.contains("url cannot be used") && !text.contains("127.0.0.1")),
                "{url:?}: {err:?}"
            );
        }
    }

    /// Whether TLS is built in is for the WebSocket library to say, which it
    /// does once it has connected: a build without it is not retried then.
    #[cfg(all(feature = "feed", not(feature = "ws-native-tls")))]
    #[tokio::test]
    async fn a_wss_url_is_dialed_and_not_retried_without_tls() {
        use crate::{Attach, Connect, ConnectCause};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let mut attach = Attach::<WsClient>::new(WsConfig::new(format!("wss://{addr}"), "test"));
        let dialed = async { listener.accept().await.map(drop) };
        let (dialed, failed) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(dialed, attach.connect(1))
        })
        .await
        .expect("the url is dialed");

        dialed.unwrap();
        let err = failed.expect_err("no TLS is built in");
        assert!(!err.retry, "retried: {err}");
        assert!(
            matches!(&err.cause, ConnectCause::Transport(text)
                if text.contains("url cannot be used") && text.contains("TLS")),
            "{err:?}"
        );
    }

    /// The first byte of a TLS record that carries a handshake is 0x16, and the
    /// sixth, the type of a handshake message, is 1 for a `ClientHello`.
    #[cfg(feature = "ws-native-tls")]
    #[tokio::test]
    async fn a_wss_url_begins_a_tls_handshake() {
        use tokio::io::AsyncReadExt as _;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = async {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut opening = [0; 6];
            tcp.read_exact(&mut opening).await.map(|_| opening)
        };
        let (opening, failed) = tokio::time::timeout(Duration::from_secs(5), async {
            tokio::join!(
                peer,
                WsClient::connect(WsConfig::new(format!("wss://{addr}"), "test"))
            )
        })
        .await
        .expect("the peer hangs up, which ends the connect");

        let opening = opening.expect("the client writes first");
        assert_eq!((opening[0], opening[5]), (0x16, 1), "{opening:?}");
        assert!(
            matches!(
                &failed,
                Err(ClientError::Transport(WsClientError::Socket(_)))
            ),
            "a handshake cut off is no fault of the config"
        );
    }

    /// With nothing listening, `wss` fails as `ws` does.
    #[cfg(feature = "feed")]
    #[tokio::test]
    async fn a_wss_url_is_retried_while_nothing_listens() {
        use crate::{Attach, Connect, ConnectCause};

        let closed = std::net::TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut attach = Attach::<WsClient>::new(WsConfig::new(format!("wss://{closed}"), "test"));
        let err = attach.connect(1).await.expect_err("nothing listens");
        assert!(err.retry, "not retried: {err}");
        assert!(matches!(&err.cause, ConnectCause::Transport(_)), "{err:?}");
    }

    #[cfg(feature = "feed")]
    #[tokio::test]
    async fn a_ws_subprotocol_mismatch_is_not_retried() {
        use crate::{Attach, Connect, ConnectCause};
        use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

        // A daemon of another wire version answers the offer with no
        // subprotocol, or with its own.
        for answer in [None, Some("datamancer.v0")] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            tokio::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                #[allow(clippy::result_large_err)]
                let ws =
                    tokio_tungstenite::accept_hdr_async(tcp, |_: &Request, mut resp: Response| {
                        if let Some(answer) = answer {
                            resp.headers_mut()
                                .insert("sec-websocket-protocol", answer.parse().unwrap());
                        }
                        Ok(resp)
                    })
                    .await;
                let _ = ws; // hold until the client gives up
            });
            let mut attach = Attach::<WsClient>::new(WsConfig::new(format!("ws://{addr}"), "test"));
            let err = attach.connect(1).await.expect_err("another wire version");
            assert!(!err.retry, "{answer:?} is retried: {err}");
            assert!(
                matches!(
                    &err.cause,
                    ConnectCause::VersionSkew { client, .. }
                        if client == datamancer_transport_ws::WS_SUBPROTOCOL
                ),
                "{answer:?}: {err:?}"
            );
        }
    }

    /// The failure of a connect to a server that answers the upgrade with
    /// `status`, the header lines `headers` and `body`.
    #[cfg(feature = "feed")]
    async fn connect_answered(status: u16, headers: &str, body: &str) -> crate::ConnectError {
        use crate::{Attach, Connect};
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let answer = format!("HTTP/1.1 {status} Refused\r\n{headers}\r\n{body}");
        tokio::spawn(async move {
            let (mut tcp, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(tcp.read_u8().await.unwrap());
            }
            tcp.write_all(answer.as_bytes()).await.unwrap();
        });
        let mut attach = Attach::<WsClient>::new(WsConfig::new(url, "test"));
        attach.connect(1).await.expect_err("refused")
    }

    #[cfg(feature = "feed")]
    #[tokio::test]
    async fn a_ws_daemon_that_refuses_the_wire_version_is_not_retried() {
        use crate::ConnectCause;

        let refusal =
            "unsupported event-frame wire version: this server speaks subprotocol datamancer.v3";
        let stated = "Sec-WebSocket-Protocol: datamancer.v3\r\n";
        for (of, headers, body) in [
            ("a daemon", stated, refusal),
            ("a daemon whose body is lost on its way", stated, ""),
            ("a daemon that states it in the body alone", "", refusal),
            (
                "that daemon behind a proxy that sends the body in chunks",
                "Transfer-Encoding: chunked\r\n",
                &format!("52\r\n{refusal}\r\n0\r\n\r\n"),
            ),
        ] {
            let err = connect_answered(400, headers, body).await;
            assert!(!err.retry, "{of}: retried: {err}");
            assert!(
                matches!(
                    &err.cause,
                    ConnectCause::VersionSkew { client, .. }
                        if client == datamancer_transport_ws::WS_SUBPROTOCOL
                ),
                "{of}: {err:?}"
            );
        }
    }

    /// A proxy whose TLS port is dialed with `ws://` answers so.
    #[cfg(feature = "feed")]
    #[tokio::test]
    async fn a_400_that_is_not_the_daemons_is_no_version_skew() {
        use crate::ConnectCause;

        let page = "<html><title>400 The plain HTTP request was sent to HTTPS port</title></html>";
        for body in [page, ""] {
            let err = connect_answered(400, "", body).await;
            assert!(err.retry, "{body:?}: not retried: {err}");
            assert!(matches!(&err.cause, ConnectCause::Transport(_)), "{err:?}");
        }
    }

    #[cfg(feature = "feed")]
    #[tokio::test]
    async fn a_ws_daemon_that_refuses_the_token_is_not_retried() {
        use crate::ConnectCause;

        let err = connect_answered(401, "", "refused").await;
        assert!(!err.retry, "retried: {err}");
        assert!(matches!(&err.cause, ConnectCause::Transport(_)), "{err:?}");
    }

    #[cfg(feature = "feed")]
    #[tokio::test]
    async fn a_ws_daemon_that_refuses_with_another_status_is_retried() {
        let err = connect_answered(503, "", "refused").await;
        assert!(err.retry, "not retried: {err}");
    }

    #[test]
    fn ws_config_new_sets_defaults() {
        let cfg = super::WsConfig::new("ws://127.0.0.1:9001", "chart");
        assert_eq!(cfg.url, "ws://127.0.0.1:9001");
        assert_eq!(cfg.client_name, "chart");
        assert_eq!(cfg.auth_token, None);
        assert_eq!(cfg.event_buffer, 65_536);
    }

    #[test]
    fn a_ws_config_prints_whether_a_token_is_set_and_never_its_text() {
        let mut cfg = super::WsConfig::new("ws://127.0.0.1:9001", "chart");
        let unset = format!("{cfg:?}");
        cfg.auth_token = Some(crate::Secret::new("s3cr3t".to_owned()));
        let set = format!("{cfg:?} {cfg:#?}");

        assert!(unset.contains("auth_token: None"), "{unset}");
        assert!(set.contains("auth_token: Some("), "{set}");
        assert!(!set.contains("s3cr3t"), "{set}");
        assert!(set.contains("chart"), "{set}");
    }

    use super::{WsClient, WsClientError, WsConfig};
    use crate::client::Client;
    use crate::error::ClientError;
    use crate::health::HealthStream;
    use crate::health::tests::{assert_waits, view};
    use crate::link::{LinkEnd, LinkStatus, LinkWatch};
    use crate::protocol::control::tests::{assert_too_long, request_of_length};
    use crate::protocol::control::{
        HEARTBEAT, MAX_REMOTE_CLIENT_NAME, MAX_REQUEST_LINE, Push, Reply, Request, RequestFrame,
        RequestId,
    };
    use crate::spec::SubscriptionSpec;
    use datamancer_core::{
        Control, ControlKind, EventKind, GapSpan, LiveScope, MarketEvent, Price, Seq, Subscribed,
        SubscriptionRef, Timestamp,
    };
    use datamancer_transport_ws::to_wire;
    use futures::{SinkExt as _, StreamExt as _};
    use std::time::Duration;
    use tokio::io::{AsyncRead, AsyncWrite, DuplexStream};
    use tokio::net::TcpListener;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::protocol::Role;

    /// [`raw_server`], with the client's `hello` answered before `role` runs.
    async fn fake_server<F, Fut>(role: F) -> String
    where
        F: FnOnce(ServerSocket) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        raw_server(|mut ws| async move {
            answer_hello(&mut ws).await;
            role(ws).await;
        })
        .await
    }

    /// Answer the client's `hello`, which comes first.
    async fn answer_hello<S: AsyncRead + AsyncWrite + Unpin>(ws: &mut WebSocketStream<S>) {
        let (id, hello) = next_request(ws).await;
        assert!(
            matches!(&hello, Request::Hello { client } if client == "test"),
            "{hello:?}"
        );
        send_reply(ws, id, welcome(crate::VERSION)).await;
    }

    /// A client whose server is `role`, on a connection that takes in a few
    /// kilobytes while the server does not read.
    async fn client_on_a_small_pipe<F, Fut>(role: F) -> WsClient
    where
        F: FnOnce(WebSocketStream<DuplexStream>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        let (ours, theirs) = tokio::io::duplex(4096);
        let ours = super::link_tests::ours(ours).await;
        let mut theirs = WebSocketStream::from_raw_socket(theirs, Role::Server, None).await;
        tokio::spawn(async move {
            answer_hello(&mut theirs).await;
            role(theirs).await;
        });
        let connected = WsClient::over(ours, "test".to_string(), 64).await;
        connected.expect("connect").0
    }

    /// Spawn a fake daemon endpoint: accepts one WS connection and hands the
    /// stream to `role`. Returns the `ws://` URL.
    pub(super) async fn raw_server<F, Fut>(role: F) -> String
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

    pub(super) fn cfg(url: String) -> WsConfig {
        WsConfig {
            url,
            auth_token: None,
            client_name: "test".to_string(),
            event_buffer: 64,
        }
    }

    pub(super) fn trade() -> MarketEvent {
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
            let (id, req) = next_request(&mut ws).await;
            let Request::Subscribe { spec } = req else {
                panic!("expected subscribe")
            };
            assert_eq!(spec.instrument.symbol(), "BTC/USD");
            // Interleave: event frame BEFORE the reply — correlation must
            // still resolve, and the event must land on the stream.
            let frame = to_wire(&trade()).unwrap();
            ws.send(Message::Text(serde_json::to_string(&frame).unwrap().into()))
                .await
                .unwrap();
            send_reply(
                &mut ws,
                id,
                Reply::from_subscribed(Subscribed::created(LiveScope::default())),
            )
            .await;
            // Hold the socket open until the client is done.
            let _ = ws.next().await;
        })
        .await;

        let (client, mut events) = WsClient::connect(cfg(url)).await.expect("connect");
        let spec: SubscriptionSpec = serde_json::from_str(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        let actual = client.subscribe(&spec).await.expect("subscribe acked");
        assert_eq!(actual, Subscribed::created(LiveScope::default()));

        let ev = events.next().await.expect("one event");
        assert_eq!(ev, trade()); // timestamp triple verbatim, price intact
    }

    /// A request one byte over the longest line is refused here: nothing is sent
    /// or kept of it, and the session goes on to send one of just that length.
    #[tokio::test]
    async fn a_ws_request_over_the_line_limit_is_refused_and_not_sent() {
        let (tell, told) = tokio::sync::oneshot::channel();
        let url = fake_server(|mut ws| async move {
            let Some(Ok(Message::Text(first))) = ws.next().await else {
                panic!("expected a request")
            };
            let (id, _) = read_request(&first);
            tell.send(first.len()).unwrap();
            send_reply(&mut ws, id, Reply::ok()).await;
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");

        let refused = client
            .request(request_of_length(MAX_REQUEST_LINE + 1))
            .await;

        assert_too_long(&refused);
        {
            let table = client.table();
            assert!(table.map.is_empty() && table.queue.is_empty());
        }
        let longest = client.request(request_of_length(MAX_REQUEST_LINE)).await;
        assert!(longest.expect("answered").is_ok());
        assert_eq!(told.await.unwrap(), MAX_REQUEST_LINE);
    }

    /// A name the daemon would not take is refused before anything is dialed:
    /// nothing listens at the URL here.
    #[tokio::test]
    async fn a_name_the_daemon_would_not_take_is_refused_undialed() {
        let nobody = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", nobody.local_addr().unwrap());
        drop(nobody);

        for name in ["", "a\nb", &"x".repeat(MAX_REMOTE_CLIENT_NAME + 1)] {
            let config = super::WsConfig::new(url.clone(), name);
            let refused = WsClient::connect(config).await.map(|_| ());
            assert!(
                matches!(&refused, Err(ClientError::Refused(r)) if r.code == Code::BadRequest),
                "{name:?}: {refused:?}"
            );
        }

        let longest = super::WsConfig::new(url, "x".repeat(MAX_REMOTE_CLIENT_NAME));
        let dialed = WsClient::connect(longest).await.map(|_| ());
        assert!(
            matches!(dialed, Err(ClientError::Transport(_))),
            "{dialed:?}"
        );
    }

    /// A fake daemon that answers one subscribe with `reply` and reports the
    /// next frame the client sends, if any, within a second.
    async fn answer_subscribe(
        reply: Subscribed,
    ) -> (String, tokio::sync::oneshot::Receiver<Option<Request>>) {
        answer_subscribe_with(move |id| reply_text(id, Reply::from_subscribed(reply))).await
    }

    /// A fake daemon that answers a subscribe with `reply(id)`, then reports
    /// the next request, if one comes within a second, and answers it ok.
    async fn answer_subscribe_with(
        reply: impl FnOnce(RequestId) -> String + Send + 'static,
    ) -> (String, tokio::sync::oneshot::Receiver<Option<Request>>) {
        let (next_tx, next_rx) = tokio::sync::oneshot::channel();
        let url = fake_server(move |mut ws| async move {
            let (id, Request::Subscribe { .. }) = next_request(&mut ws).await else {
                panic!("expected subscribe")
            };
            ws.send(Message::Text(reply(id).into())).await.unwrap();
            let next = match tokio::time::timeout(Duration::from_secs(1), ws.next()).await {
                Ok(Some(Ok(Message::Text(text)))) => {
                    let (id, request) = read_request(&text);
                    send_reply(&mut ws, id, Reply::ok()).await;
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

    pub(super) fn unseeded_spec() -> SubscriptionSpec {
        serde_json::from_str::<SubscriptionSpec>(
            r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap()
        .without_seed()
    }

    #[tokio::test]
    async fn a_created_reply_that_ignored_the_opt_out_is_an_error() {
        let (url, next) = answer_subscribe(Subscribed::created(LiveScope::live())).await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        match client.subscribe(&unseeded_spec()).await {
            Err(ClientError::ScopeNotHonored { asked, got }) => {
                assert_eq!((asked, got), (LiveScope::unseeded(), LiveScope::live()));
            }
            other => panic!("expected ScopeNotHonored, got {other:?}"),
        }
        let next = next.await.unwrap();
        assert!(
            matches!(&next, Some(Request::Unsubscribe { spec }) if spec.instrument.symbol() == "BTC/USD"),
            "the client unsubscribes first: {next:?}"
        );
    }

    #[tokio::test]
    async fn a_reply_with_an_unreadable_scope_unsubscribes_first() {
        let (url, next) = answer_subscribe_with(|id| {
            reply_text(
                id,
                Reply::from_subscribed(Subscribed::created(LiveScope::live())),
            )
            .replace(r#""scope":"live""#, r#""scope":"live_forever""#)
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        match client.subscribe(&unseeded_spec()).await {
            Err(ClientError::Transport(super::WsClientError::Protocol(message))) => {
                assert!(message.contains("unreadable reply"), "{message}");
            }
            other => panic!("expected an unreadable reply, got {other:?}"),
        }
        let next = next.await.unwrap();
        assert!(
            matches!(&next, Some(Request::Unsubscribe { spec }) if spec.instrument.symbol() == "BTC/USD"),
            "the client unsubscribes first: {next:?}"
        );
    }

    #[tokio::test]
    async fn a_joined_reply_may_differ_from_the_request() {
        let joined = Subscribed::joined(LiveScope::live());
        let (url, next) = answer_subscribe(joined).await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        assert_eq!(client.subscribe(&unseeded_spec()).await.unwrap(), joined);
        assert!(next.await.unwrap().is_none(), "no unsubscribe on a join");
    }

    #[tokio::test]
    async fn error_reply_maps_to_control_error() {
        let url = fake_server(|mut ws| async move {
            let (id, _) = next_request(&mut ws).await;
            send_reply(
                &mut ws,
                id,
                Reply::refused(Refusal::new(
                    Code::DuplicateSubscription,
                    Verdict::AlreadySo,
                    "already subscribed",
                )),
            )
            .await;
            let _ = ws.next().await;
        })
        .await;

        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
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
            Err(ClientError::Transport(super::WsClientError::WireVersion {
                client: datamancer_transport_ws::WS_SUBPROTOCOL,
            })) => {}
            Err(other) => {
                panic!("expected a wire version error on missing subprotocol echo, got {other:?}")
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
            auth_token: Some(crate::Secret::new("s3cr3t".to_string())),
            client_name: "test".to_string(),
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
        // subscribe below failed as `Ended` on a healthy socket.
        let url = fake_server(|mut ws| async move {
            let (id, _) = next_request(&mut ws).await;
            let frame = to_wire(&trade()).unwrap();
            ws.send(Message::Text(serde_json::to_string(&frame).unwrap().into()))
                .await
                .unwrap();
            send_reply(
                &mut ws,
                id,
                Reply::from_subscribed(Subscribed::created(LiveScope::default())),
            )
            .await;
            let _ = ws.next().await;
        })
        .await;

        let (client, events) = WsClient::connect(cfg(url)).await.expect("connect");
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
        let (client, events) = WsClient::connect(cfg(url)).await.expect("connect");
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
            matches!(&outcome, Err(ClientError::Ended(LinkEnd::Unreadable { reason })) if reason.contains("not JSON")),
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
            let (id, _) = next_request(&mut ws).await;
            let reply = format!(r#"{{"id":{id},"ok":true,"scope":"live_backfill"}}"#);
            ws.send(Message::Text(reply.into())).await.unwrap();
            let _ = ws.next().await;
        })
        .await;

        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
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
    async fn close_sends_close_and_awaits_ack() {
        let url = fake_server(|mut ws| async move {
            let (id, req) = next_request(&mut ws).await;
            assert!(matches!(req, Request::Close), "{req:?}");
            send_reply(&mut ws, id, Reply::ok()).await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        client.close().await;
    }

    /// The event stream outlives the client, closed or dropped: it yields what
    /// the daemon sends after that, `SessionClosing` included.
    #[tokio::test]
    async fn the_event_stream_goes_on_after_a_close_and_after_a_drop() {
        let closing = MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::SessionClosing,
        });
        for close in [true, false] {
            let (gone_tx, gone_rx) = tokio::sync::oneshot::channel::<()>();
            let last = closing.clone();
            let url = fake_server(move |mut ws| async move {
                let (id, req) = next_request(&mut ws).await;
                assert!(matches!(req, Request::Close), "{req:?}");
                send_reply(&mut ws, id, Reply::ok()).await;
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
                client.close().await;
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

        let url = raw_server(|mut ws| async move {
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
        let (_reporter, link) = LinkWatch::channel(HEARTBEAT);
        let client = client_of(write, Arc::clone(&pending), link);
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

    /// A `watch-health` that could not be written fails with what the write met,
    /// and is not taken for one that waits for its answer: a call that joined it
    /// makes another, as the next call does.
    #[tokio::test]
    async fn a_ws_watch_health_that_cannot_be_written_may_be_asked_again() {
        let url = raw_server(|mut ws| async move {
            let _ = ws.next().await;
        })
        .await;
        let (ws, _resp) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .unwrap();
        let (mut write, _read) = ws.split();
        write.close().await.unwrap();
        let (_reporter, link) = LinkWatch::channel(HEARTBEAT);
        let client = client_of(write, super::Pending::default(), link);
        for _ in 0..2 {
            let (first, second) =
                answered(async { tokio::join!(client.watch_health(), client.watch_health()) })
                    .await;
            for outcome in [first, second] {
                let error = outcome.expect_err("fails");
                assert!(
                    matches!(error, ClientError::Transport(WsClientError::Socket(_))),
                    "{error:?}"
                );
            }
        }
    }

    /// A call dropped while its request waits behind another to be written was
    /// never sent, so no reply would clear what it registered.
    #[tokio::test]
    async fn a_call_dropped_before_it_is_sent_leaves_nothing_registered() {
        use futures::FutureExt as _;

        let url = fake_server(|mut ws| async move {
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        assert!(client.instruments(None).now_or_never().is_none());
        assert!(client.0.pending.lock().unwrap().map.is_empty());
    }

    /// A write that fails on a connection that has ended while the call waited
    /// to send says so, as any other call the end cut short.
    #[tokio::test]
    async fn a_write_that_fails_after_the_end_says_how_the_connection_ended() {
        use super::PendingTable;
        use std::sync::{Arc, Mutex};

        let url = raw_server(|mut ws| async move {
            let _ = ws.next().await;
        })
        .await;
        let (ws, _resp) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .unwrap();
        let (mut write, _read) = ws.split();
        write.close().await.unwrap();
        let pending = Arc::new(Mutex::new(PendingTable::default()));
        let (reporter, link) = LinkWatch::channel(HEARTBEAT);
        let client = client_of(write, Arc::clone(&pending), link);

        let mut call = std::pin::pin!(client.instruments(None));
        assert!(futures::poll!(call.as_mut()).is_pending());
        // The end, as the reader reports it.
        {
            let mut table = pending.lock().unwrap();
            table.closed = true;
            reporter.end(LinkEnd::Shutdown);
            table.map.clear();
        }
        let outcome = call.await;
        assert!(
            matches!(outcome, Err(ClientError::Ended(LinkEnd::Shutdown))),
            "{outcome:?}"
        );
    }

    /// A client of these parts, with a writer task and no reader task.
    fn client_of(
        write: super::WriteHalf<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
        pending: super::Pending,
        link: LinkWatch,
    ) -> WsClient {
        let figures = super::CONNECT;
        tokio::spawn(super::run_writer(
            write,
            std::sync::Arc::clone(&pending),
            link.clone(),
            figures.silence(),
        ));
        WsClient(std::sync::Arc::new(super::Shared {
            pending,
            next_id: std::sync::atomic::AtomicU64::new(1),
            health: HealthStream::channel(&link).1,
            link,
            version: crate::VERSION.to_string(),
            figures,
        }))
    }

    /// A [`fake_server`]'s end of the socket.
    type ServerSocket = WebSocketStream<tokio::net::TcpStream>;

    /// The request the client sends next.
    async fn next_request<S: AsyncRead + AsyncWrite + Unpin>(
        ws: &mut WebSocketStream<S>,
    ) -> (RequestId, Request) {
        let Some(Ok(Message::Text(text))) = ws.next().await else {
            panic!("expected frame")
        };
        read_request(&text)
    }

    pub(super) fn read_request(text: &str) -> (RequestId, Request) {
        let frame: RequestFrame = serde_json::from_str(text).unwrap();
        (frame.id.expect("an id"), frame.request)
    }

    async fn send_reply<S: AsyncRead + AsyncWrite + Unpin>(
        ws: &mut WebSocketStream<S>,
        id: RequestId,
        reply: Reply,
    ) {
        let reply = reply_text(id, reply);
        ws.send(Message::Text(reply.into())).await.unwrap();
    }

    pub(super) fn reply_text(id: RequestId, reply: Reply) -> String {
        serde_json::to_string(&reply.with_id(Some(id))).unwrap()
    }

    /// The daemon's answer to a `hello`, from `version`.
    pub(super) fn welcome(version: &str) -> Reply {
        Reply::welcome(version, None)
    }

    /// A line longer than the WebSocket library's own bound on a frame is read, as
    /// a large catalog's is.
    #[tokio::test]
    async fn a_line_of_more_than_16_mib_is_read() {
        let url = fake_server(|mut ws| async move {
            let long = format!(r#"{{"type":"long","pad":"{}"}}"#, "x".repeat(17 << 20));
            ws.send(Message::text(long)).await.unwrap();
            let (id, _) = next_request(&mut ws).await;
            send_reply(&mut ws, id, Reply::ok()).await;
            while let Some(Ok(_)) = ws.next().await {}
        })
        .await;
        let (client, _events) = WsClient::connect(WsConfig::new(url, "test")).await.unwrap();
        let answered = client.request(Request::Ping {}).await;
        assert!(answered.is_ok(), "{answered:?}");
    }

    /// The end of the connection, seen within five seconds.
    async fn end_of(link: LinkWatch) -> LinkEnd {
        tokio::time::timeout(Duration::from_secs(5), link.ended())
            .await
            .expect("the link ends")
    }

    /// `call`, which is answered within five seconds.
    async fn answered<T>(call: impl Future<Output = T>) -> T {
        tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call is answered")
    }

    #[tokio::test]
    async fn the_link_of_a_closed_client_ends_closed() {
        let url = fake_server(|mut ws| async move {
            let (id, _) = next_request(&mut ws).await;
            send_reply(&mut ws, id, Reply::ok()).await;
            ws.close(None).await.unwrap();
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let link = client.link();
        assert_eq!(link.status(), LinkStatus::Up);

        client.close().await;

        assert_eq!(end_of(link).await, LinkEnd::Closed);
        // Again, on a connection that has ended.
        client.close().await;
        match client.instruments(None).await {
            Err(ClientError::Ended(LinkEnd::Closed)) => {}
            other => panic!("expected the connection's end, got {other:?}"),
        }
    }

    /// A socket error behind the server's Close frame is the server's close,
    /// whatever the platform calls it; without the frame it is what was seen,
    /// and a protocol error is never taken for a close.
    #[test]
    fn a_socket_error_behind_the_servers_close_is_the_servers_close() {
        use tokio_tungstenite::tungstenite::Error;
        use tokio_tungstenite::tungstenite::error::ProtocolError;

        let aborted = || Error::Io(std::io::Error::from(std::io::ErrorKind::ConnectionAborted));
        assert_eq!(
            super::read_failure(&aborted(), true),
            LinkEnd::lost(super::SERVER_CLOSED)
        );
        assert!(
            matches!(super::read_failure(&aborted(), false), LinkEnd::Lost { reason } if reason != super::SERVER_CLOSED)
        );
        assert!(matches!(
            super::read_failure(&Error::Protocol(ProtocolError::InvalidOpcode(3)), true),
            LinkEnd::Unreadable { .. }
        ));
    }

    /// Whether the server closes the connection or it breaks, the link says it
    /// was lost and what was seen. What is seen of a break is the platform's:
    /// an end without a closing handshake, or a socket error.
    #[tokio::test]
    async fn the_link_of_a_dropped_connection_ends_lost() {
        for (clean, seen) in [(true, "the server closed the connection"), (false, "")] {
            let url = fake_server(move |mut ws| async move {
                if clean {
                    ws.close(None).await.unwrap();
                }
            })
            .await;
            let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
            let end = end_of(client.link()).await;
            assert!(
                matches!(&end, LinkEnd::Lost { reason } if !reason.is_empty() && reason.contains(seen)),
                "{end:?}"
            );
        }
    }

    /// What the server sent that cannot be read, a text or a frame, ends the link
    /// as unreadable, and as this client's close if it had asked for that.
    #[tokio::test]
    async fn the_link_ends_unreadable_over_data_that_cannot_be_read() {
        use tokio::io::AsyncWriteExt as _;

        let undecodable = br#"{"type":"trade"}"#;
        let mut trade_frame = vec![0x81, u8::try_from(undecodable.len()).unwrap()];
        trade_frame.extend_from_slice(undecodable);
        let frames: [(&str, Vec<u8>); 5] = [
            ("an event frame that does not decode", trade_frame),
            ("a text that is not JSON", b"\x81\x03not".to_vec()),
            ("a text that is not UTF-8", b"\x81\x01\xff".to_vec()),
            ("a frame of no known kind", b"\x83\x00".to_vec()),
            (
                "a frame of 2^40 bytes",
                b"\x81\x7f\x00\x00\x01\x00\x00\x00\x00\x00".to_vec(),
            ),
        ];
        for (case, frame) in frames {
            for close in [false, true] {
                let frame = frame.clone();
                let url = fake_server(move |mut ws| async move {
                    if close {
                        next_request(&mut ws).await;
                    }
                    ws.get_mut().write_all(&frame).await.unwrap();
                    // Held open until the client closes the connection.
                    while let Some(Ok(_)) = ws.next().await {}
                })
                .await;
                let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
                if close {
                    client.close().await;
                }
                let end = end_of(client.link()).await;
                if close {
                    assert_eq!(end, LinkEnd::Closed, "{case}");
                } else {
                    assert!(matches!(end, LinkEnd::Unreadable { .. }), "{case}: {end:?}");
                }
            }
        }
    }

    /// A `close` dropped once it was sent stands: the server ends the
    /// connection over it, as this client asked.
    #[tokio::test]
    async fn a_close_dropped_after_it_was_sent_ends_the_link_closed() {
        let url = fake_server(|mut ws| async move {
            let (_, request) = next_request(&mut ws).await;
            assert!(matches!(request, Request::Close), "{request:?}");
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let mut close = Box::pin(client.close());
        assert!(futures::poll!(&mut close).is_pending());
        drop(close);
        assert_eq!(end_of(client.link()).await, LinkEnd::Closed);
    }

    /// So does one whose client is dropped with it, its last clone, before any
    /// of it is written.
    #[tokio::test]
    async fn a_close_dropped_with_the_last_clone_is_sent() {
        let (sent_tx, sent) = tokio::sync::oneshot::channel();
        let url = fake_server(|mut ws| async move {
            let _ = sent_tx.send(next_request(&mut ws).await.1);
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let link = client.link();
        let mut close = Box::pin(client.close());
        assert!(futures::poll!(&mut close).is_pending());
        drop(close);
        drop(client);
        let sent = answered(sent).await.expect("a request");
        assert!(matches!(sent, Request::Close), "{sent:?}");
        assert_eq!(end_of(link).await, LinkEnd::Closed);
    }

    /// Nothing is written behind a `close`, whether it was asked for before the
    /// `close` was written, before its answer or after it. Another `close`
    /// returns with that answer, though the connection stays open, and any
    /// other call fails with the connection's end.
    #[tokio::test]
    async fn nothing_is_written_behind_a_close() {
        let (asked_tx, asked) = tokio::sync::oneshot::channel::<()>();
        let (go_on, answering) = tokio::sync::oneshot::channel::<()>();
        let (hang_up, ending) = tokio::sync::oneshot::channel::<()>();
        let (behind_tx, behind) = tokio::sync::oneshot::channel();
        let url = fake_server(|mut ws| async move {
            let (close, _) = next_request(&mut ws).await;
            asked_tx.send(()).unwrap();
            answering.await.unwrap();
            send_reply(&mut ws, close, Reply::ok()).await;
            ending.await.unwrap();
            ws.close(None).await.unwrap();
            let mut read = Vec::new();
            while let Some(Ok(message)) = ws.next().await {
                read.extend(message.is_text().then_some(message));
            }
            behind_tx.send(read).unwrap();
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let spec = unseeded_spec();

        let mut close = Box::pin(client.close());
        let mut queued = Box::pin(client.subscribe(&spec));
        let mut queued_close = Box::pin(client.close());
        assert!(futures::poll!(&mut close).is_pending());
        assert!(futures::poll!(&mut queued).is_pending());
        assert!(futures::poll!(&mut queued_close).is_pending());
        answered(asked).await.unwrap();
        let mut unanswered = Box::pin(client.snapshot());
        let mut unanswered_close = Box::pin(client.close());
        assert!(futures::poll!(&mut unanswered).is_pending());
        assert!(futures::poll!(&mut unanswered_close).is_pending());
        go_on.send(()).unwrap();
        answered(async { tokio::join!(close, queued_close, unanswered_close) }).await;
        answered(client.close()).await;
        assert_eq!(client.link().status(), LinkStatus::Up);

        let mut late = Box::pin(client.instruments(None));
        assert!(futures::poll!(&mut late).is_pending());
        hang_up.send(()).unwrap();
        let queued = answered(queued).await.map(|_| ());
        let unanswered = answered(unanswered).await.map(|_| ());
        let late = answered(late).await.map(|_| ());
        for failed in [queued, unanswered, late] {
            assert!(
                matches!(failed, Err(ClientError::Ended(LinkEnd::Closed))),
                "{failed:?}"
            );
        }
        drop(client);
        assert_eq!(answered(behind).await.unwrap(), []);
    }

    /// Two clones ask at once and are answered in the other order: each gets
    /// its own answer.
    #[tokio::test]
    async fn calls_of_two_clones_run_at_once() {
        let url = fake_server(|mut ws| async move {
            let mut asked = Vec::new();
            while asked.len() < 2 {
                asked.push(next_request(&mut ws).await);
            }
            for (id, request) in asked.into_iter().rev() {
                let reply = match request {
                    Request::Instruments { .. } => {
                        Reply::refused(Refusal::new(Code::Provider, Verdict::Later, "no"))
                    }
                    _ => Reply::ok(),
                };
                send_reply(&mut ws, id, reply).await;
            }
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let other = client.clone();
        let spec = unseeded_spec().into();
        let both = async { tokio::join!(client.instruments(None), other.unsubscribe(&spec)) };
        let (listed, unsubscribed) = answered(both).await;
        assert!(
            matches!(&listed, Err(ClientError::Refused(r)) if r.code == Code::Provider),
            "{listed:?}"
        );
        unsubscribed.expect("unsubscribed");
    }

    /// Calls are sent in the order they are first polled, though the first is
    /// polled by a task that has used up its turn.
    #[tokio::test]
    async fn calls_are_sent_in_the_order_they_are_first_polled() {
        let (sent_tx, sent) = tokio::sync::oneshot::channel();
        let url = fake_server(|mut ws| async move {
            let mut asked = Vec::new();
            while asked.len() < 2 {
                let (id, request) = next_request(&mut ws).await;
                asked.push(matches!(request, Request::Unsubscribe { .. }));
                send_reply(&mut ws, id, Reply::ok()).await;
            }
            let _ = sent_tx.send(asked);
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let spec = unseeded_spec().into();
        let mut first = Box::pin(client.unsubscribe(&spec));
        let mut second = Box::pin(tokio::task::coop::unconstrained(client.snapshot()));

        while tokio::task::coop::has_budget_remaining() {
            tokio::task::coop::consume_budget().await;
        }
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());

        let both = async { tokio::join!(first, second) };
        let (unsubscribed, _) = answered(both).await;
        unsubscribed.expect("unsubscribed");
        assert_eq!(sent.await.unwrap(), [true, false]);
    }

    /// The reader's runtime can go while calls are made on another. The call
    /// then waiting and every later one fail with the link's end.
    #[test]
    fn a_reader_dropped_with_its_runtime_fails_every_call() {
        let elsewhere = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let reading = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (asked_tx, asked) = tokio::sync::oneshot::channel();
        let url = elsewhere.block_on(fake_server(|mut ws| async move {
            let first = ws.next().await;
            let _ = asked_tx.send(matches!(first, Some(Ok(Message::Text(_)))));
            let _ = ws.next().await;
        }));
        let (client, _events) = reading.block_on(WsClient::connect(cfg(url))).unwrap();
        let waiting = elsewhere.spawn({
            let client = client.clone();
            async move { client.snapshot().await }
        });
        // The writer is on the reader's runtime, which this drives.
        assert!(reading.block_on(asked).unwrap(), "the call was not sent");

        drop(reading);

        let (waited, later) = elsewhere.block_on(async {
            let limit = Duration::from_secs(5);
            let waited = tokio::time::timeout(limit, waiting).await;
            (waited, tokio::time::timeout(limit, client.snapshot()).await)
        });
        let waited = waited.expect("the waiting call is let go").unwrap();
        for outcome in [waited, later.expect("a later call does not wait")] {
            assert!(
                matches!(outcome, Err(ClientError::Ended(LinkEnd::Lost { .. }))),
                "{outcome:?}"
            );
        }
    }

    /// The id of the client's next request, which is a `watch-health`.
    async fn asked_for_health(ws: &mut ServerSocket) -> RequestId {
        let (id, req) = next_request(ws).await;
        assert!(matches!(req, Request::WatchHealth), "{req:?}");
        id
    }

    /// Answer a `watch-health` as the daemon does, with its view.
    async fn send_health(ws: &mut ServerSocket, id: RequestId, captured_at: i64) {
        send_reply(ws, id, Reply::from_health(view(captured_at))).await;
    }

    async fn push_health(ws: &mut ServerSocket, captured_at: i64) {
        let push = serde_json::to_string(&Push::health(view(captured_at))).unwrap();
        ws.send(Message::Text(push.into())).await.unwrap();
    }

    /// Answer the `snapshot` that is the client's next request with a refusal.
    /// The caller then knows that what was sent before has been read.
    async fn refuse_snapshot(ws: &mut ServerSocket) {
        let (id, req) = next_request(ws).await;
        assert!(matches!(req, Request::Snapshot), "{req:?}");
        let refusal = Refusal::new(Code::Storage, Verdict::Later, "no");
        send_reply(ws, id, Reply::refused(refusal)).await;
    }

    /// Calls at once and calls after the answer share one request, and each
    /// stream reads the newest view.
    #[tokio::test]
    async fn ws_watch_health_asks_once_and_every_stream_reads_the_latest() {
        let url = fake_server(|mut ws| async move {
            let id = asked_for_health(&mut ws).await;
            send_health(&mut ws, id, 0).await;
            for pushed in 1..4 {
                push_health(&mut ws, pushed).await;
            }
            refuse_snapshot(&mut ws).await;
            refuse_snapshot(&mut ws).await;
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let clone = client.clone();
        let (first, second) =
            answered(async { tokio::join!(client.watch_health(), clone.watch_health()) }).await;
        answered(client.snapshot()).await.expect_err("refused");
        let third = answered(client.watch_health()).await;
        answered(client.snapshot()).await.expect_err("refused");
        for stream in [first, second, third] {
            let mut stream = stream.expect("a stream");
            assert_eq!(answered(stream.next()).await, Some(view(3)));
            assert_waits(&mut stream);
        }
    }

    #[tokio::test]
    async fn a_ws_watch_health_whose_caller_gave_up_is_joined_not_asked_again() {
        let (asked_tx, asked) = tokio::sync::oneshot::channel::<()>();
        let url = fake_server(|mut ws| async move {
            let id = asked_for_health(&mut ws).await;
            asked_tx.send(()).unwrap();
            // The next request is not another `watch-health`.
            refuse_snapshot(&mut ws).await;
            send_health(&mut ws, id, 1).await;
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        tokio::select! {
            biased;
            _ = client.watch_health() => panic!("answered"),
            asked = answered(asked) => asked.unwrap(),
        }
        let mut again = Box::pin(client.watch_health());
        assert!(futures::poll!(&mut again).is_pending());
        answered(client.snapshot()).await.expect_err("refused");
        let mut stream = answered(again).await.expect("a stream");
        assert_eq!(answered(stream.next()).await, Some(view(1)));
    }

    /// Every caller waiting for the one request is told of its refusal, and
    /// the next asks again.
    #[tokio::test]
    async fn a_refused_ws_watch_health_is_the_refusal_and_may_be_asked_again() {
        let url = fake_server(|mut ws| async move {
            let id = asked_for_health(&mut ws).await;
            let refusal = Refusal::new(Code::Internal, Verdict::Later, "no");
            send_reply(&mut ws, id, Reply::refused(refusal)).await;
            let id = asked_for_health(&mut ws).await;
            send_health(&mut ws, id, 0).await;
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let (first, second) =
            answered(async { tokio::join!(client.watch_health(), client.watch_health()) }).await;
        for outcome in [first, second] {
            let error = outcome.expect_err("no stream");
            assert!(
                matches!(&error, ClientError::Refused(refusal) if refusal.code == Code::Internal),
                "{error:?}"
            );
        }
        answered(client.watch_health()).await.expect("a stream");
    }

    /// A reply that cannot be read fails the call that asked, if it still waits.
    /// The calls that joined it ask again, once for all of them and only then,
    /// and are told what came of that.
    #[tokio::test]
    async fn a_ws_call_joined_to_a_failed_ask_asks_for_itself() {
        for (asker_waits, link_ends) in [(true, false), (true, true), (false, false)] {
            let (asked_tx, asked_again) = tokio::sync::oneshot::channel();
            let url = fake_server(move |mut ws| async move {
                let id = asked_for_health(&mut ws).await;
                refuse_snapshot(&mut ws).await;
                let unreadable = format!(r#"{{"id":{id},"ok":true,"scope":7}}"#);
                ws.send(Message::Text(unreadable.into())).await.unwrap();
                let id = asked_for_health(&mut ws).await;
                asked_tx.send(()).unwrap();
                refuse_snapshot(&mut ws).await;
                if link_ends {
                    ws.close(None).await.unwrap();
                } else {
                    send_health(&mut ws, id, 0).await;
                    let _ = ws.next().await;
                }
            })
            .await;
            let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
            let mut asker = Some(Box::pin(client.watch_health()));
            assert!(futures::poll!(asker.as_mut().unwrap()).is_pending());
            if !asker_waits {
                asker = None;
            }
            // The next request of each is not another `watch-health`.
            let only_snapshots = async {
                client.snapshot().await.expect_err("refused");
                asked_again.await.unwrap();
                client.snapshot().await.expect_err("refused");
            };
            let (told, second, third, ()) = answered(async {
                tokio::join!(
                    futures::future::OptionFuture::from(asker),
                    client.watch_health(),
                    client.watch_health(),
                    only_snapshots,
                )
            })
            .await;

            if let Some(told) = told {
                let error = told.expect_err("no stream");
                assert!(
                    matches!(error, ClientError::Transport(WsClientError::Protocol(_))),
                    "{error:?}"
                );
            }
            for outcome in [second, third] {
                match outcome {
                    Ok(_) => assert!(!link_ends, "a stream of an ended link"),
                    Err(ClientError::Ended(_)) => assert!(link_ends, "the link is up"),
                    Err(error) => panic!("{error:?}"),
                }
            }
        }
    }

    /// A refusal that names no request answers none, so the ask stands: a later
    /// call joins it, and the link's end is what both are told.
    #[tokio::test]
    async fn a_ws_ask_never_answered_is_joined_until_the_link_ends() {
        let url = fake_server(|mut ws| async move {
            asked_for_health(&mut ws).await;
            let unnamed = r#"{"ok":false,"code":"bad_request","error":"x"}"#;
            ws.send(Message::Text(unnamed.into())).await.unwrap();
            refuse_snapshot(&mut ws).await;
            // The next request is not another `watch-health`.
            refuse_snapshot(&mut ws).await;
            ws.close(None).await.unwrap();
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let (first, second) = answered(async {
            tokio::join!(client.watch_health(), async {
                client.snapshot().await.expect_err("refused");
                let (second, refused) = tokio::join!(client.watch_health(), client.snapshot());
                let error = refused.expect_err("refused");
                assert!(matches!(error, ClientError::Refused(_)), "{error:?}");
                second
            })
        })
        .await;
        for outcome in [first, second] {
            let error = outcome.expect_err("no stream");
            assert!(matches!(error, ClientError::Ended(_)), "{error:?}");
        }
    }

    /// The stream finds the link ended. A call that waits then, and any later
    /// one, fails with that end.
    #[tokio::test]
    async fn a_ws_health_stream_ends_with_its_connection() {
        for is_answered in [true, false] {
            let url = fake_server(move |mut ws| async move {
                let id = asked_for_health(&mut ws).await;
                if is_answered {
                    send_health(&mut ws, id, 1).await;
                }
                ws.close(None).await.unwrap();
            })
            .await;
            let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
            let outcome = answered(client.watch_health()).await;
            if is_answered {
                let mut stream = outcome.expect("a stream");
                let views: Vec<_> = answered(stream.by_ref().collect()).await;
                assert_eq!(views, [view(1)]);
            } else {
                let error = outcome.expect_err("no stream");
                assert!(matches!(error, ClientError::Ended(_)), "{error:?}");
            }
            let status = client.link().status();
            assert!(matches!(status, LinkStatus::Ended(_)), "{status:?}");
            let later = answered(client.watch_health()).await;
            assert!(matches!(later, Err(ClientError::Ended(_))), "{later:?}");
        }
    }

    /// The reader can exit while the socket still takes writes: here the
    /// server shuts down only the direction it writes. A request issued after
    /// that is not registered, since nothing would answer or clear it, and
    /// says why the connection ended.
    #[tokio::test]
    async fn request_after_reader_exit_fails_fast_instead_of_hanging() {
        let url = fake_server(|mut ws| async move {
            use tokio::io::AsyncWriteExt as _;
            ws.get_mut().shutdown().await.unwrap();
            // Keep reading, so the client's write meets no reset.
            let _ = ws.next().await;
        })
        .await;
        let (client, mut events) = WsClient::connect(cfg(url)).await.expect("connect");

        // The stream ends once the reader has let go of the table.
        assert!(
            events.next().await.is_none(),
            "stream must end once the reader task exits"
        );

        let result =
            tokio::time::timeout(Duration::from_secs(2), client.subscribe(&unseeded_spec()))
                .await
                .expect("request must not hang once the reader has exited");
        match result {
            Err(ClientError::Ended(LinkEnd::Lost { .. })) => {}
            other => panic!("expected the connection's end, got {other:?}"),
        }
    }

    /// How connecting to a daemon that answers the `hello` with `answer` fails.
    async fn hello_answered(answer: Reply) -> ClientError<WsClientError> {
        let url = raw_server(|mut ws| async move {
            let (id, _) = next_request(&mut ws).await;
            // Frames that may come first, none of them the answer.
            for early in [
                r#"{"push":"closing"}"#,
                r#"{"type":"session_closing","at":1}"#,
            ] {
                ws.send(Message::Text(early.into())).await.unwrap();
            }
            send_reply(&mut ws, id, answer).await;
            let _ = ws.next().await;
        })
        .await;
        match answered(WsClient::connect(cfg(url))).await {
            Err(error) => error,
            Ok(_) => panic!("connected"),
        }
    }

    #[tokio::test]
    async fn a_refused_hello_fails_the_connect_with_the_refusal() {
        let refusal = Refusal::new(Code::DuplicateClient, Verdict::Later, "taken");
        let error = hello_answered(Reply::refused(refusal)).await;
        assert!(
            matches!(&error, ClientError::Refused(r) if r.code == Code::DuplicateClient),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn a_daemon_of_another_version_is_a_skew() {
        let error = hello_answered(welcome("0.0.1")).await;
        assert!(
            matches!(
                &error,
                ClientError::Transport(WsClientError::VersionSkew { daemon, client })
                    if daemon == "0.0.1" && client == crate::VERSION
            ),
            "{error:?}"
        );
    }

    /// A daemon that does not say its version cannot be held to one.
    #[tokio::test]
    async fn a_hello_answer_with_no_version_fails_the_connect() {
        let error = hello_answered(Reply::ok()).await;
        assert!(
            matches!(&error, ClientError::Transport(WsClientError::Protocol(_))),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn a_connection_closed_before_the_hello_is_answered_is_an_end() {
        let url = raw_server(|mut ws| async move {
            next_request(&mut ws).await;
            ws.close(None).await.unwrap();
        })
        .await;
        let outcome = answered(WsClient::connect(cfg(url))).await.map(|_| ());
        assert!(
            matches!(outcome, Err(ClientError::Ended(LinkEnd::Lost { .. }))),
            "{outcome:?}"
        );
    }

    #[cfg(feature = "feed")]
    #[test]
    fn a_version_skew_is_not_retried() {
        use crate::{ConnectCause, ConnectError};

        let skew = WsClientError::VersionSkew {
            daemon: "0.0.1".into(),
            client: "9.0.0".into(),
        };
        assert_eq!(
            ConnectError::from(skew),
            ConnectError::fatal(ConnectCause::VersionSkew {
                daemon: "0.0.1".into(),
                client: "9.0.0".into(),
            })
        );
    }

    /// Beats, the word that the daemon is closing and a push of a kind this
    /// build does not know are read past, and answer no call.
    #[tokio::test]
    async fn other_pushes_are_read_past() {
        let url = fake_server(|mut ws| async move {
            for push in ["beat", "closing", "later-kind"] {
                let push = format!(r#"{{"push":"{push}"}}"#);
                ws.send(Message::Text(push.into())).await.unwrap();
            }
            refuse_snapshot(&mut ws).await;
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let refused = answered(client.snapshot()).await.expect_err("refused");
        assert!(matches!(refused, ClientError::Refused(_)), "{refused:?}");
        assert_eq!(client.link().status(), LinkStatus::Up);
    }

    /// An answer to `watch-health` with no view starts no watch.
    #[tokio::test]
    async fn a_ws_watch_health_answer_with_no_view_is_an_error() {
        let url = fake_server(|mut ws| async move {
            let id = asked_for_health(&mut ws).await;
            send_reply(&mut ws, id, Reply::ok()).await;
            let id = asked_for_health(&mut ws).await;
            send_health(&mut ws, id, 1).await;
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let error = answered(client.watch_health()).await.expect_err("no view");
        assert!(
            matches!(&error, ClientError::Transport(WsClientError::Protocol(_))),
            "{error:?}"
        );
        let mut stream = answered(client.watch_health()).await.expect("a stream");
        assert_eq!(answered(stream.next()).await, Some(view(1)));
    }

    /// A request on a client whose table is closed sends nothing, though the
    /// socket would take it, registers nothing and fails with the link's end.
    #[tokio::test]
    async fn a_request_on_a_closed_table_is_neither_sent_nor_registered() {
        use super::PendingTable;
        use std::sync::{Arc, Mutex};

        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel();
        let url = raw_server(|mut ws| async move {
            let next = ws.next().await;
            let _ = seen_tx.send(matches!(next, Some(Ok(Message::Text(_)))));
        })
        .await;
        let (ws, _resp) = tokio_tungstenite::connect_async(url.as_str())
            .await
            .unwrap();
        let (write, read) = ws.split();
        let pending = Arc::new(Mutex::new(PendingTable {
            closed: true,
            ..PendingTable::default()
        }));
        let (reporter, link) = LinkWatch::channel(HEARTBEAT);
        reporter.end(LinkEnd::Shutdown);
        let client = client_of(write, Arc::clone(&pending), link);

        let outcome = tokio::time::timeout(Duration::from_secs(5), client.instruments(None))
            .await
            .expect("must not hang");
        assert!(
            matches!(outcome, Err(ClientError::Ended(LinkEnd::Shutdown))),
            "{outcome:?}"
        );
        assert!(pending.lock().unwrap().map.is_empty());
        drop((client, read));
        assert!(!seen_rx.await.unwrap(), "the request was sent");
    }

    /// The link's end fails a call that is still writing its request, which the
    /// server does not read. That lets the client close the connection.
    #[tokio::test]
    async fn a_call_still_writing_its_request_fails_once_the_link_has_ended() {
        let (garble_tx, garble_rx) = tokio::sync::oneshot::channel::<()>();
        let (read_tx, read_rx) = tokio::sync::oneshot::channel::<()>();
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel::<()>();
        let client = client_on_a_small_pipe(|mut ws| async move {
            garble_rx.await.unwrap();
            ws.send(Message::Text("not json".into())).await.unwrap();
            read_rx.await.unwrap();
            while let Some(Ok(_)) = ws.next().await {}
            closed_tx.send(()).unwrap();
        })
        .await;
        let many = many_instruments();
        let mut call = Box::pin(client.capabilities(&many));
        assert!(futures::poll!(&mut call).is_pending());

        garble_tx.send(()).unwrap();
        let end = client.link().ended().await;
        let failed = tokio::time::timeout(Duration::from_secs(5), call)
            .await
            .expect("the call does not outlive the link");
        assert!(
            matches!(&failed, Err(ClientError::Ended(why)) if *why == end),
            "{failed:?}"
        );

        read_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), closed_rx)
            .await
            .expect("the client closes the connection")
            .unwrap();
    }

    /// Instruments whose request is more than a
    /// [small pipe](client_on_a_small_pipe) takes in.
    fn many_instruments() -> Vec<datamancer_core::Instrument> {
        let provider = datamancer_core::ProviderId::from_static("alpaca-crypto");
        let instrument = datamancer_core::Instrument::from_static(provider, "BTC/USD");
        vec![instrument; 1_000]
    }

    /// A client whose server reads nothing until told to on the sender, then
    /// answers every request.
    async fn read_when_told() -> (WsClient, tokio::sync::oneshot::Sender<()>) {
        let (tell, told) = tokio::sync::oneshot::channel();
        let client = client_on_a_small_pipe(move |mut ws| async move {
            told.await.unwrap();
            while let Some(Ok(Message::Text(text))) = ws.next().await {
                let (id, request) = read_request(&text);
                let reply = match request {
                    Request::Capabilities { .. } => Reply::from_capabilities(Vec::new()),
                    _ => Reply::ok(),
                };
                send_reply(&mut ws, id, reply).await;
            }
        })
        .await;
        (client, tell)
    }

    /// A call begun and then held without being polled, as a `select!` whose
    /// other arm makes a call holds one, holds up neither another clone's calls
    /// nor its `close`, and is answered once it is polled again.
    #[tokio::test]
    async fn a_call_that_is_not_polled_holds_up_no_other() {
        let (client, tell) = read_when_told().await;
        let instruments = many_instruments();
        let mut held = Box::pin(client.capabilities(&instruments));
        assert!(futures::poll!(&mut held).is_pending());
        tell.send(()).unwrap();

        let other = client.clone();
        let spec = unseeded_spec().into();
        answered(other.unsubscribe(&spec))
            .await
            .expect("unsubscribed");
        answered(other.close()).await;

        assert_eq!(answered(held).await.expect("capabilities"), []);
    }

    /// Nor does one that only waits for its turn to be written.
    #[tokio::test]
    async fn a_waiting_call_that_is_not_polled_holds_up_no_other() {
        let (client, tell) = read_when_told().await;
        let instruments = many_instruments();
        let spec = unseeded_spec().into();
        let mut large = Box::pin(client.capabilities(&instruments));
        let mut held = Box::pin(client.unsubscribe(&spec));
        assert!(futures::poll!(&mut large).is_pending());
        assert!(futures::poll!(&mut held).is_pending());
        tell.send(()).unwrap();
        answered(large).await.expect("capabilities");

        answered(client.unsubscribe(&spec))
            .await
            .expect("unsubscribed");

        answered(held).await.expect("unsubscribed");
    }

    /// A call dropped in the middle of its write leaves every later one whole,
    /// and nothing registered.
    #[tokio::test]
    async fn a_call_dropped_while_it_is_written_leaves_later_calls_whole() {
        let (client, tell) = read_when_told().await;
        let instruments = many_instruments();
        let mut dropped = Box::pin(client.capabilities(&instruments));
        assert!(futures::poll!(&mut dropped).is_pending());
        // Lets the write begin, which the server holds up.
        tokio::task::yield_now().await;
        drop(dropped);
        tell.send(()).unwrap();

        let spec = unseeded_spec().into();
        for _ in 0..3 {
            answered(client.unsubscribe(&spec))
                .await
                .expect("unsubscribed");
        }
        assert!(client.0.pending.lock().unwrap().map.is_empty());
    }

    /// How a [`one_session`] server spoils its reply to a subscribe.
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Spoilt {
        /// It names a scope this client does not know, as a later daemon may.
        Unreadable,
        /// It says the pair was opened with another scope than the one asked for.
        NotHonored,
    }

    /// A client whose server keeps one session, which holds the one pair these
    /// tests ask for or does not, and answers in order. It takes `together`
    /// requests before it answers the first, and spoils its reply to subscribe
    /// `nth`, counted from 0. The receiver says whether the session holds the
    /// pair.
    async fn one_session(
        together: usize,
        (nth, spoilt): (usize, Spoilt),
    ) -> (WsClient, tokio::sync::watch::Receiver<bool>) {
        let (holds, held) = tokio::sync::watch::channel(false);
        let url = fake_server(move |mut ws| async move {
            let mut asked = std::collections::VecDeque::new();
            while asked.len() < together {
                asked.push_back(next_request(&mut ws).await);
            }
            let mut subscribes = 0;
            loop {
                let (id, request) = match asked.pop_front() {
                    Some(request) => request,
                    None => match ws.next().await {
                        Some(Ok(Message::Text(text))) => read_request(&text),
                        _ => return,
                    },
                };
                let mut spoil = None;
                let reply = match request {
                    Request::Subscribe { spec } => {
                        spoil = (subscribes == nth).then_some(spoilt);
                        subscribes += 1;
                        let scope = match spoil {
                            Some(Spoilt::NotHonored) => LiveScope::live(),
                            _ => spec.scope,
                        };
                        let opened = Subscribed::created(scope);
                        if holds.send_replace(true) {
                            Reply::already_subscribed("already subscribed", opened)
                        } else {
                            Reply::from_subscribed(opened)
                        }
                    }
                    Request::Unsubscribe { .. } => {
                        holds.send_replace(false);
                        Reply::ok()
                    }
                    _ => Reply::ok(),
                };
                let mut text = reply_text(id, reply);
                if spoil == Some(Spoilt::Unreadable) {
                    text = text.replace(r#""scope":"live""#, r#""scope":"live_forever""#);
                }
                ws.send(Message::Text(text.into())).await.unwrap();
            }
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        (client, held)
    }

    /// Checks that `failed`, a subscribe, failed over a reply spoilt so.
    fn assert_failed_over(failed: &Result<Subscribed, ClientError<WsClientError>>, by: Spoilt) {
        let as_spoilt = match by {
            Spoilt::Unreadable => {
                matches!(
                    failed,
                    Err(ClientError::Transport(WsClientError::Protocol(_)))
                )
            }
            Spoilt::NotHonored => matches!(failed, Err(ClientError::ScopeNotHonored { .. })),
        };
        assert!(as_spoilt, "{by:?}: {failed:?}");
    }

    /// Whether the session holds the pair once it has answered what was sent
    /// before this.
    async fn is_held(client: &WsClient, held: &tokio::sync::watch::Receiver<bool>) -> bool {
        let _ = answered(client.snapshot()).await;
        *held.borrow()
    }

    /// Two clones subscribe to one pair at once. The first opens it but cannot
    /// use its reply, and the second is told that the pair is held: it stays.
    #[tokio::test]
    async fn a_reply_that_cannot_be_used_keeps_the_pair_for_a_clone_told_it_is_held() {
        for spoilt in [Spoilt::Unreadable, Spoilt::NotHonored] {
            let (client, held) = one_session(2, (0, spoilt)).await;
            let other = client.clone();
            let spec = unseeded_spec();
            let both = async { tokio::join!(client.subscribe(&spec), other.subscribe(&spec)) };
            let (failed, told) = answered(both).await;
            assert_failed_over(&failed, spoilt);
            let told = told.unwrap_err();
            assert_eq!(told.verdict(), Some(Verdict::AlreadySo), "{told:?}");
            assert!(
                is_held(&client, &held).await,
                "{spoilt:?}: the pair is gone"
            );
        }
    }

    /// The second clone lets the pair go and opens it afresh before the first
    /// clone's reply is read: that pair is the second's.
    #[tokio::test]
    async fn a_reply_that_cannot_be_used_keeps_a_pair_opened_since() {
        for spoilt in [Spoilt::Unreadable, Spoilt::NotHonored] {
            let (client, held) = one_session(3, (0, spoilt)).await;
            let other = client.clone();
            let spec = unseeded_spec();
            let gone = spec.clone().into();
            let all = async {
                tokio::join!(
                    client.subscribe(&spec),
                    other.unsubscribe(&gone),
                    other.subscribe(&spec)
                )
            };
            let (failed, unsubscribed, opened) = answered(all).await;
            assert_failed_over(&failed, spoilt);
            unsubscribed.expect("unsubscribed");
            opened.expect("opened afresh");
            assert!(
                is_held(&client, &held).await,
                "{spoilt:?}: the pair is gone"
            );
        }
    }

    /// A subscribe of a pair the client holds already opened nothing, so the pair
    /// stays though the refusal cannot be read.
    #[tokio::test]
    async fn a_refusal_that_cannot_be_read_keeps_a_pair_held_already() {
        let (client, held) = one_session(0, (1, Spoilt::Unreadable)).await;
        let spec = unseeded_spec();
        answered(client.subscribe(&spec)).await.expect("subscribed");
        let failed = answered(client.subscribe(&spec)).await;
        assert_failed_over(&failed, Spoilt::Unreadable);
        assert!(is_held(&client, &held).await, "the pair is gone");
    }

    /// A subscribe dropped once it was sent is undone: nobody holds what it
    /// opened.
    #[tokio::test]
    async fn a_dropped_subscribe_gives_its_pair_back() {
        let (client, held) = one_session(0, (1, Spoilt::Unreadable)).await;
        let spec = unseeded_spec();
        let mut dropped = Box::pin(client.subscribe(&spec));
        assert!(futures::poll!(&mut dropped).is_pending());
        // Lets it be written.
        tokio::task::yield_now().await;
        drop(dropped);
        // The undo is sent behind the first of these, once the answer has come.
        is_held(&client, &held).await;
        assert!(!is_held(&client, &held).await, "the pair stays");
    }

    /// So is what it may have opened, its own reply unreadable.
    #[tokio::test]
    async fn a_dropped_subscribe_whose_reply_cannot_be_read_gives_its_pair_back() {
        let (holds, held) = tokio::sync::watch::channel(false);
        let url = fake_server(move |mut ws| async move {
            while let Some(Ok(Message::Text(text))) = ws.next().await {
                let (id, request) = read_request(&text);
                let mut reply = reply_text(id, Reply::ok());
                match request {
                    Request::Subscribe { .. } => {
                        holds.send_replace(true);
                        reply = format!(r#"{{"id":{id},"ok":true,"scope":"live_forever"}}"#);
                    }
                    Request::Unsubscribe { .. } => {
                        holds.send_replace(false);
                    }
                    _ => {}
                }
                ws.send(Message::Text(reply.into())).await.unwrap();
            }
        })
        .await;
        let (client, _events) = WsClient::connect(cfg(url)).await.expect("connect");
        let spec = unseeded_spec();
        let mut dropped = Box::pin(client.subscribe(&spec));
        assert!(futures::poll!(&mut dropped).is_pending());
        tokio::task::yield_now().await;
        drop(dropped);
        is_held(&client, &held).await;
        assert!(!is_held(&client, &held).await, "the pair stays");
    }

    /// A subscribe dropped before it was sent holds nothing, so the pair that a
    /// later one cannot use is given back.
    #[tokio::test]
    async fn a_subscribe_dropped_before_it_is_sent_keeps_no_pair() {
        for spoilt in [Spoilt::Unreadable, Spoilt::NotHonored] {
            let (client, held) = one_session(0, (0, spoilt)).await;
            let spec = unseeded_spec();
            let mut dropped = Box::pin(client.subscribe(&spec));
            assert!(futures::poll!(&mut dropped).is_pending());
            drop(dropped);
            let failed = answered(client.subscribe(&spec)).await;
            assert_failed_over(&failed, spoilt);
            assert!(!is_held(&client, &held).await, "{spoilt:?}: the pair stays");
        }
    }

    /// How many events a server sends to a stream that is not read, which has
    /// room for one of them.
    const UNREAD: usize = 10;

    /// Send [`UNREAD`] events, each a [`trade`].
    async fn send_unread(ws: &mut ServerSocket) {
        for _ in 0..UNREAD {
            send_event(ws, &trade()).await;
        }
    }

    async fn send_event(ws: &mut ServerSocket, event: &MarketEvent) {
        let frame = serde_json::to_string(&to_wire(event).unwrap()).unwrap();
        ws.send(Message::Text(frame.into())).await.unwrap();
    }

    /// Check that `given` is what a stream with room for one event yields of
    /// [`UNREAD`] ones: the first, and the gap of the others.
    fn assert_first_and_gap(given: &[MarketEvent]) {
        let [first, MarketEvent::Control(gap)] = given else {
            panic!("{given:?}")
        };
        assert_eq!(*first, trade());
        assert_eq!(gap.kind, gap_of_trades(111, 112));
    }

    /// The gap of [`trade`]s made from `from` to before `to`.
    fn gap_of_trades(from: i64, to: i64) -> ControlKind {
        let MarketEvent::Trade(trade) = trade() else {
            unreachable!()
        };
        ControlKind::Gap {
            subscription: SubscriptionRef {
                instrument: trade.instrument,
                kind: EventKind::Trade,
            },
            span: Some(GapSpan::new(Timestamp(from), Timestamp(to))),
        }
    }

    /// Connect to `url` with room for one event.
    async fn connect_with_little_room(url: String) -> (WsClient, <WsClient as Client>::Events) {
        let mut config = cfg(url);
        config.event_buffer = 1;
        WsClient::connect(config).await.expect("connect")
    }

    #[tokio::test]
    async fn a_ws_reply_is_not_held_behind_unread_events() {
        let url = fake_server(|mut ws| async move {
            let (id, _) = next_request(&mut ws).await;
            send_unread(&mut ws).await;
            send_reply(&mut ws, id, Reply::ok()).await;
            let _ = ws.next().await;
        })
        .await;
        let (client, mut events) = connect_with_little_room(url).await;

        let spec = unseeded_spec().into();
        answered(client.unsubscribe(&spec)).await.expect("answered");

        assert_eq!(client.link().status(), LinkStatus::Up);
        let given = [events.next().await.unwrap(), events.next().await.unwrap()];
        assert_first_and_gap(&given);
    }

    #[tokio::test]
    async fn a_ws_health_view_is_not_held_behind_unread_events() {
        let url = fake_server(|mut ws| async move {
            let id = asked_for_health(&mut ws).await;
            send_health(&mut ws, id, 1).await;
            // The view is read before the next is sent.
            refuse_snapshot(&mut ws).await;
            send_unread(&mut ws).await;
            push_health(&mut ws, 2).await;
            let _ = ws.next().await;
        })
        .await;
        let (client, _events) = connect_with_little_room(url).await;
        let mut health = answered(client.watch_health()).await.expect("a stream");
        assert_eq!(answered(health.next()).await, Some(view(1)));
        answered(client.snapshot()).await.expect_err("refused");
        assert_eq!(answered(health.next()).await, Some(view(2)));
    }

    /// The tail of the session is sent to a stream nobody reads. `close`
    /// returns, the link ends, and the stream then yields its
    /// `SessionClosing`, last.
    #[tokio::test]
    async fn a_ws_close_and_the_links_end_wait_for_no_reader() {
        let closing = MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::SessionClosing,
        });
        let last = closing.clone();
        let url = fake_server(|mut ws| async move {
            let (id, _) = next_request(&mut ws).await;
            send_unread(&mut ws).await;
            send_reply(&mut ws, id, Reply::ok()).await;
            send_event(&mut ws, &last).await;
            ws.close(None).await.unwrap();
        })
        .await;
        let (client, events) = connect_with_little_room(url).await;

        answered(client.close()).await;
        assert_eq!(end_of(client.link()).await, LinkEnd::Closed);

        let mut given: Vec<_> = answered(events.collect()).await;
        assert_eq!(given.pop(), Some(closing));
        assert_first_and_gap(&given);
    }

    /// A feed whose events are read too late gives the gap made here as it
    /// gives the daemon's.
    #[cfg(feature = "feed")]
    #[tokio::test]
    async fn a_feed_over_ws_gives_the_gap_of_what_it_read_too_late() {
        use crate::feed::{Feed, FeedEvent, FeedPolicy};

        let trade_at = |seq| {
            let MarketEvent::Trade(first) = trade() else {
                unreachable!()
            };
            MarketEvent::Trade(datamancer_core::Trade {
                seq: Seq(seq),
                source_ts: Timestamp(i64::try_from(100 + seq).unwrap()),
                ..first
            })
        };
        let url = fake_server(move |mut ws| async move {
            loop {
                match next_request(&mut ws).await {
                    (id, Request::WatchHealth) => send_health(&mut ws, id, 1).await,
                    (id, Request::Subscribe { .. }) => {
                        for seq in 1..=9 {
                            send_event(&mut ws, &trade_at(seq)).await;
                        }
                        let opened = Subscribed::created(LiveScope::unseeded());
                        send_reply(&mut ws, id, Reply::from_subscribed(opened)).await;
                        break;
                    }
                    (_, other) => panic!("{other:?}"),
                }
            }
            let _ = ws.next().await;
        })
        .await;
        let mut config = cfg(url);
        config.event_buffer = 3;
        let attach = crate::Attach::<WsClient>::new(config);
        let (feed, mut events) = Feed::open(attach, FeedPolicy::default());

        // The answer follows the trades, so the client has taken them all.
        answered(feed.subscribe(unseeded_spec()))
            .await
            .expect("held");

        let mut given = Vec::new();
        while given.len() < 4 {
            let event = answered(events.next()).await.expect("the feed goes on");
            if let FeedEvent::Market(event) = event
                && !matches!(&event, MarketEvent::Control(c) if matches!(c.kind, ControlKind::Stream { .. }))
            {
                given.push(event);
            }
        }
        let gap = given.pop();
        assert_eq!(given, [1, 2, 3].map(trade_at));
        let Some(MarketEvent::Control(gap)) = gap else {
            panic!("{gap:?}")
        };
        assert_eq!(gap.kind, gap_of_trades(104, 110));
    }

    /// A client whose server reads one request, sends [`UNREAD`] events and
    /// hangs up. The event stream has room for one of them.
    async fn hangs_up_on_an_unread_stream() -> (WsClient, <WsClient as Client>::Events) {
        let url = fake_server(|mut ws| async move {
            ws.next().await.unwrap().unwrap();
            send_unread(&mut ws).await;
        })
        .await;
        connect_with_little_room(url).await
    }

    /// The server's hang-up fails a waiting call though nobody reads the event
    /// stream, which then yields what it holds and the gap of the rest.
    #[tokio::test]
    async fn a_hang_up_fails_a_waiting_call_while_the_event_stream_is_unread() {
        let (client, events) = hangs_up_on_an_unread_stream().await;
        let failed = tokio::time::timeout(Duration::from_secs(5), client.snapshot())
            .await
            .expect("the call does not wait for the stream to be read");
        assert!(
            matches!(&failed, Err(ClientError::Ended(LinkEnd::Lost { .. }))),
            "{failed:?}"
        );
        let received = tokio::time::timeout(Duration::from_secs(5), events.collect::<Vec<_>>())
            .await
            .expect("the stream ends");
        assert_first_and_gap(&received);
    }

    /// Nor does it hold a health stream open: that yields the view it was told
    /// and ends, the link's end reported by then.
    #[tokio::test]
    async fn a_ws_health_stream_ends_with_its_link_though_events_are_unread() {
        let url = fake_server(|mut ws| async move {
            let id = asked_for_health(&mut ws).await;
            send_health(&mut ws, id, 1).await;
            send_unread(&mut ws).await;
            ws.close(None).await.unwrap();
        })
        .await;
        let (client, events) = connect_with_little_room(url).await;
        let mut stream = answered(client.watch_health()).await.expect("a stream");
        assert_eq!(answered(stream.next()).await, Some(view(1)));

        let end = tokio::time::timeout(Duration::from_secs(5), stream.next())
            .await
            .expect("the health stream does not wait for the events to be read");

        assert_eq!(end, None);
        let status = client.link().status();
        assert!(
            matches!(status, LinkStatus::Ended(LinkEnd::Lost { .. })),
            "{status:?}"
        );
        let received = answered(events.collect::<Vec<_>>()).await;
        assert_first_and_gap(&received);
    }

    /// So does it let `close` return.
    #[tokio::test]
    async fn a_hang_up_lets_close_return_while_the_event_stream_is_unread() {
        let (client, _events) = hangs_up_on_an_unread_stream().await;
        tokio::time::timeout(Duration::from_secs(5), client.close())
            .await
            .expect("close does not wait for the stream to be read");
        assert_eq!(client.link().status(), LinkStatus::Ended(LinkEnd::Closed));
    }

    /// More events than the reader's task may take in one turn.
    const MANY: usize = 500;

    /// A client whose server reads one request, sends [`MANY`] events, then
    /// `last(id)`, and hangs up. The event stream has room for all of them.
    async fn hangs_up_with_room_to_spare(
        last: impl FnOnce(RequestId) -> String + Send + 'static,
    ) -> (WsClient, <WsClient as Client>::Events) {
        let url = fake_server(move |mut ws| async move {
            let id = next_request(&mut ws).await.0;
            let frame = serde_json::to_string(&to_wire(&trade()).unwrap()).unwrap();
            for _ in 0..MANY {
                ws.feed(Message::Text(frame.clone().into())).await.unwrap();
            }
            ws.send(Message::Text(last(id).into())).await.unwrap();
        })
        .await;
        let mut config = cfg(url);
        config.event_buffer = 2 * MANY;
        WsClient::connect(config).await.expect("connect")
    }

    /// With room for the events ahead of it, an answer sent before the server
    /// hung up reaches its call, and every event reaches the stream.
    #[tokio::test]
    async fn an_answer_behind_many_events_is_delivered_though_the_server_hung_up() {
        let (client, events) = hangs_up_with_room_to_spare(|id| reply_text(id, Reply::ok())).await;
        let spec = unseeded_spec().into();
        let answer = tokio::time::timeout(Duration::from_secs(5), client.unsubscribe(&spec))
            .await
            .expect("the call ends");
        assert!(answer.is_ok(), "{answer:?}");
        let received = tokio::time::timeout(Duration::from_secs(5), events.collect::<Vec<_>>())
            .await
            .expect("the stream ends");
        assert_eq!(received, vec![trade(); MANY]);
    }

    /// With room for the events ahead of it, unreadable data is what ended the
    /// connection, though the server hung up behind it.
    #[tokio::test]
    async fn unreadable_data_behind_many_events_ends_the_link_as_unreadable() {
        let (client, _events) = hangs_up_with_room_to_spare(|_| "not json".to_string()).await;
        let link = client.link();
        let _ = tokio::time::timeout(Duration::from_secs(5), client.snapshot()).await;
        let end = end_of(link).await;
        assert!(matches!(end, LinkEnd::Unreadable { .. }), "{end:?}");
    }
}
