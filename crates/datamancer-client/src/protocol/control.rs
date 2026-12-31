//! The control-surface protocol: newline-delimited JSON over a Unix-domain
//! socket, and the same lines over a WebSocket connection.
//!
//! One long-lived connection per client, which [`hello`](Request::Hello) makes
//! its session. Each line sent is one [`RequestFrame`], answered with one
//! [`Reply`] line; on a session replies are matched by id, and the daemon also
//! sends [`Push`] lines unasked. Library errors map to **stable JSON
//! error codes** (the [`codes`](crate::codes) table) — an operator-facing
//! contract guarded by regression tests.
//!
//! The socket is owner-only (0600) and its directory is the operator's to
//! keep: see "Control transport" in `datamancerd`'s README. It is **not** a
//! network-safe surface.
//!
//! On a WebSocket connection each line is one text frame, with no line break in
//! it, and the session's events come as frames beside the lines, told from them
//! by their `type` key. Its peer is a remote one, to which the daemon answers
//! only the part of the vocabulary [`Request`] says.

use datamancer_core::{HealthView, LiveScope, Subscribed, Switch, SystemSnapshot};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use zeroize::Zeroizing;

use crate::codes::{Code, Refusal, Verdict};
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

/// How long the daemon lets a `check-credentials` check run: a provider
/// that has not answered by then gives [`Outcome::Unreachable`] with
/// [`CheckCode::Deadline`]. An app sizing its own wait for the reply starts
/// from this rather than a number of its own: a check also waits for the
/// credential, config and mode calls sent before it on its connection.
pub const CHECK_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);

/// How often the daemon sends a session a beat. The reply to `hello` states it
/// ([`Reply::heartbeat_ms`]), and a client with a session goes by that.
pub const HEARTBEAT: std::time::Duration = std::time::Duration::from_secs(1);

/// How long the daemon takes at most to answer a request, counted from taking
/// its line: past that the answer is the refusal [`Code::TimedOut`]. The reply
/// to `hello` states it ([`Reply::answer_within_ms`]), and a client with a
/// session goes by that.
pub const ANSWER_WITHIN: std::time::Duration = std::time::Duration::from_secs(35);

/// `duration` in whole milliseconds, as `hello` tells it.
fn millis(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

/// The longest request line the daemon takes, in bytes: the JSON of a
/// [`RequestFrame`], which is the whole text frame on a WebSocket connection and
/// all that comes before the newline on the control socket.
///
/// The daemon refuses a longer one with [`Code::BadRequest`] and ends the
/// connection it came on. The clients of this crate send none of such a request:
/// the call fails with
/// [`ClientError::RequestTooLong`](crate::ClientError::RequestTooLong), and their
/// connection goes on.
pub const MAX_REQUEST_LINE: usize = 1024 * 1024;

/// Fail a request whose line has `length` bytes, its newline aside, if the
/// daemon would not take it.
#[cfg(any(feature = "ws", feature = "iceoryx2"))]
pub(crate) fn check_request_length<E: std::error::Error>(
    length: usize,
) -> Result<(), crate::ClientError<E>> {
    if length <= MAX_REQUEST_LINE {
        return Ok(());
    }
    Err(crate::ClientError::RequestTooLong {
        length,
        max: MAX_REQUEST_LINE,
    })
}

/// The longest name a client may say `hello` with on a WebSocket connection, in
/// bytes. [`check_remote_client_name`] is the whole rule.
pub const MAX_REMOTE_CLIENT_NAME: usize = 128;

/// Refuse `name` if the daemon takes no client of that name on a WebSocket
/// connection: it takes 1 to [`MAX_REMOTE_CLIENT_NAME`] bytes and no control
/// character. The control socket takes any name.
///
/// # Arguments
///
/// * `name` - the client name a `hello` would carry.
///
/// # Errors
///
/// A [`Refusal`] with [`Code::BadRequest`], the one the daemon answers such a
/// `hello` with.
///
/// # Examples
///
/// ```
/// use datamancer_client::protocol::control::check_remote_client_name;
///
/// assert!(check_remote_client_name("chart").is_ok());
/// assert!(check_remote_client_name("").is_err());
/// assert!(check_remote_client_name("two\nlines").is_err());
/// ```
pub fn check_remote_client_name(name: &str) -> Result<(), Refusal> {
    if (1..=MAX_REMOTE_CLIENT_NAME).contains(&name.len()) && !name.contains(char::is_control) {
        return Ok(());
    }
    Err(Refusal::new(
        Code::BadRequest,
        Verdict::Refused,
        format!("a client's name is 1 to {MAX_REMOTE_CLIENT_NAME} bytes with no control character"),
    ))
}

/// Tells one control request's reply from the others its sender waits on.
///
/// The sender of a [`RequestFrame`] chooses it and the [`Reply`] echoes it; on
/// the wire it is a bare number. It is not a query's id: that is a [`QueryId`],
/// which the daemon mints and [`Reply::query`] carries, and the two never stand
/// in for each other.
///
/// # Examples
///
/// ```
/// use datamancer_client::protocol::control::{Request, RequestFrame, RequestId};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let frame = RequestFrame::new(RequestId::new(7), Request::Ping);
/// assert_eq!(serde_json::to_string(&frame)?, r#"{"id":7,"op":"ping"}"#);
/// # Ok(())
/// # }
/// ```
///
/// A reply's own id does not cancel the query it opened:
///
/// ```compile_fail,E0308
/// use datamancer_client::protocol::control::{Reply, Request};
///
/// fn cancel(opened: &Reply) -> Option<Request> {
///     Some(Request::CancelQuery { query: opened.id()? })
/// }
/// ```
///
/// [`Reply::query`] does:
///
/// ```
/// use datamancer_client::protocol::control::{Reply, Request};
///
/// fn cancel(opened: &Reply) -> Option<Request> {
///     Some(Request::CancelQuery { query: opened.query()? })
/// }
/// # assert!(cancel(&Reply::from_query(2, "service")).is_some());
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RequestId(u64);

impl RequestId {
    /// The id `number` stands for.
    ///
    /// # Arguments
    ///
    /// - `number`: any number the sender has no other request waiting under.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_client::protocol::control::RequestId;
    ///
    /// assert_eq!(RequestId::new(7).to_string(), "7");
    /// ```
    #[must_use]
    pub const fn new(number: u64) -> Self {
        Self(number)
    }

    /// The number the wire carries.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_client::protocol::control::RequestId;
    ///
    /// assert_eq!(RequestId::new(7).get(), 7);
    /// ```
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Writes the number. Format flags apply as they do to a `u64`.
impl std::fmt::Display for RequestId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// One request line: the request and, when its sender wants the reply
/// matched, the id that reply echoes.
///
/// On a session (a connection that has said [`hello`](Request::Hello)) every
/// request carries an id. `id` may sit anywhere among the line's keys.
///
/// `op` is read only as text naming an op, and every other key as [`Request`]
/// itself reads it.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct RequestFrame {
    /// Chosen by the sender and echoed on the reply. Absent from the line
    /// when `None`; a line that gives `null` is refused.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<RequestId>,
    /// The request, flattened into the line.
    #[serde(flatten)]
    pub request: Request,
}

// Written by hand because a derived flatten buffers the line's values, and an
// enum's name read from serde's buffer may be a number: the position of a
// variant. `{"op":1}` would then be carried out as whichever op is second.
impl<'de> Deserialize<'de> for RequestFrame {
    fn deserialize<D: serde::Deserializer<'de>>(line: D) -> Result<Self, D::Error> {
        use serde::de::value::MapAccessDeserializer;
        use serde::de::{MapAccess, Visitor};

        struct ReadFrame;

        impl<'de> Visitor<'de> for ReadFrame {
            type Value = RequestFrame;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a request as a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, line: A) -> Result<RequestFrame, A::Error> {
                let mut id = None;
                let rest = RequestKeys {
                    line,
                    id: &mut id,
                    at_op: false,
                };
                let request = Request::deserialize(MapAccessDeserializer::new(rest))?;
                Ok(RequestFrame { id, request })
            }
        }

        line.deserialize_map(ReadFrame)
    }
}

/// The keys of a [`RequestFrame`]'s line that are its [`Request`]'s: all but
/// `id`, which is kept aside as it is met.
struct RequestKeys<'a, A> {
    line: A,
    id: &'a mut Option<RequestId>,
    /// Whether the value to read next is the `op`'s.
    at_op: bool,
}

impl<'de, A: serde::de::MapAccess<'de>> serde::de::MapAccess<'de> for RequestKeys<'_, A> {
    type Error = A::Error;

    fn next_key_seed<K: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, A::Error> {
        use serde::de::{Error as _, IntoDeserializer as _};

        while let Some(key) = self.line.next_key::<String>()? {
            if key != "id" {
                self.at_op = key == "op";
                return seed.deserialize(key.into_deserializer()).map(Some);
            }
            if self.id.is_some() {
                return Err(A::Error::duplicate_field("id"));
            }
            let id = self.line.next_value::<RequestId>().map_err(|e| {
                A::Error::custom(format_args!("`id` must be an unsigned integer: {e}"))
            })?;
            *self.id = Some(id);
        }
        Ok(None)
    }

    fn next_value_seed<V: serde::de::DeserializeSeed<'de>>(
        &mut self,
        seed: V,
    ) -> Result<V::Value, A::Error> {
        use serde::de::IntoDeserializer as _;

        if self.at_op {
            // Whatever format the line is in, only text names an op.
            return seed.deserialize(self.line.next_value::<String>()?.into_deserializer());
        }
        self.line.next_value_seed(seed)
    }
}

impl RequestFrame {
    /// `request` with `id` for its reply to echo.
    ///
    /// # Arguments
    ///
    /// - `id`: the id, chosen by the sender to tell this request's reply from
    ///   the others it waits on.
    /// - `request`: the request to send.
    #[must_use]
    pub fn new(id: RequestId, request: Request) -> Self {
        Self {
            id: Some(id),
            request,
        }
    }
}

/// A line the daemon sends unasked on a session. A reply has `ok`; a push
/// has `push` and no `id`.
///
/// A `push` text this build does not know reads [`Unknown`](Self::Unknown),
/// to be skipped.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "push", rename_all = "kebab-case")]
#[non_exhaustive]
pub enum Push {
    /// The daemon is shutting down. The data plane still delivers its tail,
    /// and the daemon closes the connection after it. It comes in no fixed order
    /// with the
    /// [`SessionClosing`](datamancer_core::ControlKind::SessionClosing) that
    /// ends the event stream, and neither says that the other has come or will.
    #[non_exhaustive]
    Closing {},
    /// The daemon is alive. It says so on every session each `heartbeat_ms`
    /// of its `hello` reply; any other line says the same.
    #[non_exhaustive]
    Beat {},
    /// A query has ended. `outcome` is the [`Refusal`] if it ended on an error
    /// (see [`ClientError::Refused`](crate::ClientError::Refused)), and [`Ok`]
    /// otherwise, as for a query cancelled before it reached the error; whether
    /// the range was delivered whole is told on the query's data service, by its
    /// terminal
    /// [`SessionClosing`](datamancer_core::ControlKind::SessionClosing). Sent
    /// once for a query whose [`open-query`](Request::OpenQuery) reply was
    /// written, a cancelled one too, and never before that reply. Not sent for a
    /// query that ends with its session or in a shutdown, nor to a session whose
    /// connection has no room for it.
    #[non_exhaustive]
    QueryEnd {
        /// The query, by the id its `open-query` reply gave.
        query: QueryId,
        /// The refusal of the error that ended the query, or `Ok`.
        #[serde(with = "fetch_outcome")]
        outcome: Result<(), Refusal>,
    },
    /// The daemon's health, to a session that has asked to
    /// [`watch-health`](Request::WatchHealth): the whole view, sent when its
    /// providers or the daemon's live/paper switch have changed from what the
    /// session was last given. The view's `captured_at` and `streams` are not
    /// compared, so a view shows its streams as they were when it was sent: one
    /// that has since gone stale or quiet is not told until a provider or the
    /// switch changes. [`health`](Request::Health) always gives the current
    /// streams.
    ///
    /// A provider has changed when it is not the
    /// [same but for times](datamancer_core::ProviderHealth::same_but_for_times).
    /// The view carries the times as they are when it is sent;
    /// [`health`](Request::Health) always gives the current ones.
    ///
    /// The daemon compares every `[diagnostics].publish_interval_ms`, so a
    /// session is sent at most one per interval, and a change that is undone
    /// within one is not sent. A session that is not reading is given only the
    /// newest view.
    ///
    /// Once the daemon has taken a `watch-health`, it starts none before that
    /// reply is written. When a session asks again, one already being written
    /// goes out ahead of the new reply, and a view whose push has not started
    /// is dropped. None is sent once the daemon is shutting down.
    #[non_exhaustive]
    Health {
        /// The view, as [`health`](Request::Health) answers it.
        view: HealthView,
    },
    /// A push this build does not know.
    #[serde(other)]
    Unknown,
}

impl Push {
    /// The push that says the daemon is shutting down.
    #[must_use]
    pub fn closing() -> Self {
        Self::Closing {}
    }

    /// The push that says the daemon is alive.
    #[must_use]
    pub fn beat() -> Self {
        Self::Beat {}
    }

    /// The push that says that `query` ended, and whether on an error (see
    /// [`ClientError::Refused`](crate::ClientError::Refused)).
    ///
    /// # Arguments
    ///
    /// - `query`: the query, by the id its [`open-query`](Request::OpenQuery)
    ///   reply gave.
    /// - `outcome`: the [`Refusal`] of the error that ended the query, or
    ///   [`Ok`].
    #[must_use]
    pub fn query_end(query: QueryId, outcome: Result<(), Refusal>) -> Self {
        Self::QueryEnd { query, outcome }
    }

    /// The push that carries the daemon's health `view`.
    ///
    /// # Arguments
    ///
    /// - `view`: the view, as [`health`](Request::Health) answers it.
    #[must_use]
    pub fn health(view: HealthView) -> Self {
        Self::Health { view }
    }
}

/// The wire form of how a query's fetch ended: an object with a reply's own
/// `ok` and, for a failed fetch, its refusal fields.
mod fetch_outcome {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use crate::codes::{Code, Refusal, Verdict};

    #[derive(Serialize, Deserialize)]
    struct Outcome {
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<Code>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        verdict: Option<Verdict>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
    }

    pub(super) fn serialize<S: Serializer>(
        outcome: &Result<(), Refusal>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let refusal = outcome.as_ref().err();
        Outcome {
            ok: refusal.is_none(),
            code: refusal.map(|r| r.code),
            verdict: refusal.map(|r| r.verdict),
            message: refusal.map(|r| r.message.clone()),
        }
        .serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Result<(), Refusal>, D::Error> {
        let Outcome {
            ok,
            code,
            verdict,
            message,
        } = Outcome::deserialize(deserializer)?;
        Ok(if ok {
            Ok(())
        } else {
            Err(super::refusal_read(code, verdict, message))
        })
    }
}

/// One line read from the daemon.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum ServerLine {
    /// The answer to a request; [`Reply::id`] says which, on a session.
    Reply(Box<Reply>),
    /// A line the daemon sent unasked.
    Push(Push),
}

impl ServerLine {
    /// Read `line` as a push when it has a `push` key and as a reply otherwise.
    ///
    /// # Arguments
    ///
    /// - `line`: one whole line from the daemon.
    ///
    /// # Errors
    ///
    /// A line that is not a JSON object, a reply that does not decode, a push
    /// this build knows whose fields do not decode, or a `push` that is given
    /// twice or is not text, `null` included. The error carries the line's id
    /// where there is one to read, since a request may be waiting on it; an
    /// `id` given twice is none.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_client::protocol::control::{Push, RequestId, ServerLine};
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let mut answered = Vec::new();
    /// let mut closing = false;
    /// for line in [r#"{"push":"closing"}"#, r#"{"ok":true,"id":7}"#] {
    ///     match ServerLine::parse(line)? {
    ///         ServerLine::Reply(reply) => answered.push(reply.id()),
    ///         ServerLine::Push(Push::Closing { .. }) => closing = true,
    ///         // A push this build does not know is skipped.
    ///         _ => {}
    ///     }
    /// }
    /// assert_eq!(answered, [Some(RequestId::new(7))]);
    /// assert!(closing);
    /// # Ok(())
    /// # }
    /// ```
    pub fn parse(line: &str) -> Result<Self, UnreadableLine> {
        let keys: LineKeys =
            serde_json::from_str(line).map_err(|source| UnreadableLine { id: None, source })?;
        let read = if keys.push {
            serde_json::from_str(line).map(Self::Push)
        } else {
            serde_json::from_str(line).map(|reply| Self::Reply(Box::new(reply)))
        };
        read.map_err(|source| UnreadableLine {
            id: keys.id,
            source,
        })
    }
}

/// What [`ServerLine::parse`] looks at before it reads a line whole. Only a
/// JSON object reads as one.
struct LineKeys {
    /// Whether the line has a `push` key, whatever its value, `null` included,
    /// and however often it is given.
    push: bool,
    /// The line's `id`, if it is an unsigned integer.
    id: Option<RequestId>,
}

impl<'de> Deserialize<'de> for LineKeys {
    fn deserialize<D: serde::Deserializer<'de>>(line: D) -> Result<Self, D::Error> {
        use serde::de::{Error as _, IgnoredAny, MapAccess, Visitor};

        struct ReadKeys;

        impl<'de> Visitor<'de> for ReadKeys {
            type Value = LineKeys;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<LineKeys, A::Error> {
                let mut push = false;
                let mut id: Option<serde_json::Value> = None;
                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "id" if id.is_some() => return Err(A::Error::duplicate_field("id")),
                        // Of any type: one of the wrong type does not hide
                        // the line's `push`.
                        "id" => id = Some(map.next_value()?),
                        other => {
                            push |= other == "push";
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(LineKeys {
                    push,
                    id: id
                        .as_ref()
                        .and_then(serde_json::Value::as_u64)
                        .map(RequestId::new),
                })
            }
        }

        line.deserialize_map(ReadKeys)
    }
}

/// A line from the daemon that [`ServerLine::parse`] could not read.
#[derive(Debug, thiserror::Error)]
#[error("a line from the daemon could not be read")]
#[non_exhaustive]
pub struct UnreadableLine {
    /// The id the line carries: the request it answers, which gets no other
    /// reply. `None` when the line has no id that can be read.
    pub id: Option<RequestId>,
    /// Why the line did not decode.
    pub source: serde_json::Error,
}

/// A control request (one per line).
///
/// Any request may be refused [`Code::Internal`] with [`Verdict::Relink`]: the
/// daemon lost its answer, so it may or may not have been carried out, and the
/// connection ends. A [`Snapshot`](Self::Snapshot) or a
/// [`GetCredentials`](Self::GetCredentials) whose own read ended without a
/// result is refused [`Code::Internal`] with [`Verdict::Later`] instead: it
/// changed nothing, and the connection goes on.
///
/// Any request may also be refused [`Code::TimedOut`], with [`Verdict::Later`]:
/// it had no answer within the daemon's bound
/// ([`Reply::answer_within_ms`]). That code says what may still take effect.
/// The connection goes on, unless a credential, config or mode call refused so
/// then ends without a result: the connection ends then, with no second reply.
/// A WebSocket connection whose [`Hello`](Self::Hello) is refused so ends too.
///
/// A peer on a WebSocket connection is a remote one. It is served nothing before
/// its [`Hello`](Self::Hello), which any other request is refused
/// [`Code::BadRequest`] for want of, and after it these:
/// [`Close`](Self::Close), [`Subscribe`](Self::Subscribe),
/// [`Unsubscribe`](Self::Unsubscribe), [`Snapshot`](Self::Snapshot),
/// [`Instruments`](Self::Instruments), [`Capabilities`](Self::Capabilities),
/// [`Ping`](Self::Ping), [`Health`](Self::Health) and
/// [`WatchHealth`](Self::WatchHealth). The query calls it is refused
/// [`Code::UnsupportedTransport`], and every other request
/// [`Code::PermissionDenied`], whatever token it connected with.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "kebab-case")]
pub enum Request {
    /// Make this connection a session. The reply carries the daemon's version,
    /// `heartbeat_ms`, `answer_within_ms` and, on the control socket, the name
    /// of the data-plane service created for the session. A WebSocket
    /// connection's session has no such service, and the reply no `service`: its
    /// events come on the connection itself.
    ///
    /// Refused:
    ///
    /// - [`Code::BadRequest`]: the connection is a session already, or the
    ///   request does not decode;
    /// - [`Code::ShuttingDown`]: the daemon is shutting down;
    /// - [`Code::DuplicateClient`]: a live session has the name;
    /// - [`Code::ServiceCapExceeded`]: `max_clients` sessions are live or still
    ///   closing;
    /// - [`Code::Internal`]: the session's data service could not be created;
    /// - [`Code::UnsupportedOnWindows`]: the daemon runs on Windows, where only
    ///   a WebSocket connection becomes a session.
    Hello {
        /// The name the session goes by, unique among live sessions: one a
        /// live session holds is refused [`Code::DuplicateClient`].
        client: String,
    },
    /// End this connection's session. Acknowledged at once; the daemon then
    /// closes the connection, after the session's stream is flushed. The
    /// session counts toward `max_clients` until then. Needs
    /// [`hello`](Self::Hello) first. A session that has ended already is
    /// answered `ok`.
    ///
    /// Refused:
    ///
    /// - [`Code::BadRequest`]: the connection has no session, or the request
    ///   has no `id`;
    /// - [`Code::ShuttingDown`]: the daemon is shutting down.
    Close,
    /// Watch the daemon's health on this connection's session. Needs
    /// [`hello`](Self::Hello) first. The reply carries the health view as
    /// [`health`](Self::Health) answers it, and once that reply is written the
    /// session is sent [`Push::Health`] for each change from its view. Asking
    /// again once the peer has that reply is answered the same way: once the
    /// daemon has taken the request it starts no push before the reply is
    /// written, one already being written goes out ahead of the reply, and a
    /// view whose push has not started is dropped.
    ///
    /// Refused:
    ///
    /// - [`Code::BadRequest`]: the connection has no session, or the request
    ///   has no `id`;
    /// - [`Code::SessionBusy`]: the daemon has yet to begin writing the reply
    ///   to the session's last `watch-health`; retry later;
    /// - [`Code::SessionClosed`]: the session is closing;
    /// - [`Code::ShuttingDown`]: the daemon is shutting down.
    WatchHealth,
    /// Add a subscription to this connection's session. Needs
    /// [`hello`](Self::Hello) first.
    ///
    /// Refused:
    ///
    /// - [`Code::BadRequest`]: the connection has no session, the request has
    ///   no `id`, or it does not decode, as with a malformed provider id;
    /// - [`Code::SessionClosed`]: the session has ended;
    /// - [`Code::ShuttingDown`]: the daemon is shutting down;
    /// - [`Code::DuplicateSubscription`]: the session holds the pair as asked,
    ///   told with [`Verdict::AlreadySo`];
    /// - [`Code::SubscriptionDiffers`]: the session holds the pair with another
    ///   scope or persistence;
    /// - [`Code::UnknownProvider`], [`Code::ProviderDisabled`],
    ///   [`Code::UnsupportedEventKind`] or [`Code::PersistenceRequired`]: the
    ///   provider or the daemon's storage cannot serve what was asked;
    /// - [`Code::BackfillNotInPast`] or [`Code::BackfillTooOld`]: the
    ///   backfill's start is out of range;
    /// - [`Code::Unauthenticated`], [`Code::Provider`] or
    ///   [`Code::ProviderRefused`]: the provider did not open the pair;
    /// - [`Code::TeardownPending`] or [`Code::PairClosed`]: the pair's shared
    ///   session was tearing down.
    Subscribe {
        /// What to subscribe to and how, its keys flattened into the request.
        #[serde(flatten)]
        spec: SubscriptionSpec,
    },
    /// Remove a subscription from this connection's session. Needs
    /// [`hello`](Self::Hello) first.
    ///
    /// Refused:
    ///
    /// - [`Code::BadRequest`]: the connection has no session, the request has
    ///   no `id`, or it does not decode;
    /// - [`Code::SessionClosed`]: the session has ended;
    /// - [`Code::ShuttingDown`]: the daemon is shutting down;
    /// - [`Code::NotSubscribed`]: the session does not hold the pair, told with
    ///   [`Verdict::AlreadySo`].
    Unsubscribe {
        /// The subscription to remove, its keys flattened into the request.
        #[serde(flatten)]
        spec: UnsubscribeSpec,
    },
    /// Open a bounded historical query on this connection's session. Needs
    /// [`hello`](Self::Hello) first, and is cancelled when the session ends.
    /// Ungated (a read, like `snapshot`). Not a subscription: it opens its own
    /// short-lived data service, and ends with a terminal `SessionClosing`
    /// once its whole range is delivered. One that fails is sent none.
    ///
    /// Refused:
    ///
    /// - [`Code::BadRequest`]: the connection has no session, the request has
    ///   no `id`, it does not decode, or `from` is after `to`;
    /// - [`Code::SessionClosed`]: the session has ended;
    /// - [`Code::ShuttingDown`]: the daemon is shutting down;
    /// - [`Code::ServiceCapExceeded`]: `max_queries` queries are in flight;
    /// - [`Code::UnknownProvider`], [`Code::ProviderDisabled`],
    ///   [`Code::UnsupportedEventKind`] or [`Code::PersistenceRequired`]: the
    ///   provider or the daemon's storage cannot serve what was asked;
    /// - [`Code::Internal`]: the query's data service could not be created.
    OpenQuery {
        /// What to read and over which range, its keys flattened into the
        /// request.
        #[serde(flatten)]
        spec: QuerySpec,
    },
    /// Cancel an in-flight query of this connection's session: its fetch
    /// stops, its data stream ends, and the daemon releases its data service
    /// and `max_queries` slot at once. Needs [`hello`](Self::Hello) first.
    ///
    /// Refused:
    ///
    /// - [`Code::UnknownQuery`], told with [`Verdict::AlreadySo`]: the session
    ///   has no such query. It finished, was already cancelled, is another
    ///   session's, or ended with its session;
    /// - [`Code::BadRequest`]: the connection has no session, or the request
    ///   has no `id` or does not decode;
    /// - [`Code::ShuttingDown`]: the daemon is shutting down.
    CancelQuery {
        /// The query to cancel, by the id [`Reply::query`] gave in the answer
        /// to its [`open-query`](Self::OpenQuery).
        query: QueryId,
    },
    /// All in-flight query ids, daemon-wide (the `list-clients` analogue).
    ListQueries,
    /// List currently-connected client names.
    ListClients,
    /// Return the current diagnostics snapshot as JSON.
    Snapshot,
    /// Enumerate available instruments and their supported kinds, optionally
    /// restricted to one provider (a full equities catalog is ~10k rows —
    /// prefer the filter).
    Instruments {
        /// The provider whose instruments to list; every enabled provider's
        /// when absent. A malformed provider id fails the request's decode.
        #[serde(default)]
        provider: Option<datamancer_core::ProviderId>,
    },
    /// On-demand per-instrument capabilities for `instruments`, each asked
    /// of its own provider. Each instrument is nested as
    /// `{"provider":…,"symbol":…}`, as events, snapshots and the catalog
    /// carry one, while `subscribe`, `unsubscribe` and `open-query` flatten
    /// the instrument's two keys into the request (as a daemon config's
    /// `[[startup_session]]` table does). A malformed symbol fails the
    /// request's decode.
    Capabilities {
        /// The instruments to look up, each asked of the provider it names;
        /// the reply holds one entry per instrument, in this order. Empty when
        /// absent.
        #[serde(default)]
        instruments: Vec<datamancer_core::Instrument>,
    },
    /// Liveness/version probe. Answerable without `hello`; used by the
    /// app facade for spawn-readiness and version-skew detection.
    Ping,
    /// Store (create or rotate) credentials for a configured provider.
    /// UDS-only, peer-cred gated; a configured provider hot-applies.
    SetCredentials {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
        /// The credentials to store; the secret travels in clear on this
        /// owner-only connection.
        credentials: datamancer_provider::ProviderCredentials,
    },
    /// Read the stored credentials (the trade app reuses the same keys for
    /// its own trading connections — the daemon is the one copy). With none
    /// stored the reply is `ok` and carries no `credentials`.
    GetCredentials {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
    },
    /// Remove stored credentials and withdraw the running provider's
    /// credentials: its stream ends as unauthenticated and it parks until
    /// [`set-credentials`](Self::SetCredentials) delivers new ones. The
    /// provider stays enabled.
    ///
    /// The reply does not wait for the provider's stream to end, and a
    /// connect or a request already under way can still finish on the old
    /// key. If the store cannot be cleared, the reply is an error and the
    /// running provider keeps its credentials.
    ClearCredentials {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
    },
    /// Return the daemon's current config (TOML as JSON) plus whether it
    /// takes a restart to fully apply: a cold-classified field differs from
    /// the boot-applied config, or an `always_on` startup session skipped at
    /// boot has its provider enabled and stays unopened.
    GetConfig,
    /// Enable (or re-configure) a compiled-in provider. `settings` is the
    /// provider's config-section shape (e.g. `{"account_type":"live"}`);
    /// unknown fields are rejected with `unknown_config_field`. UDS-only,
    /// peer-cred gated; applies live and persists atomically.
    ConfigureProvider {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
        #[serde(default)]
        settings: serde_json::Value,
    },
    /// Disable a compiled-in provider (its section is removed from the
    /// persisted config; stored credentials are untouched). UDS-only,
    /// peer-cred gated; applies live.
    RemoveProvider {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
    },
    /// Graceful, deliberate daemon stop (the full drain path). UDS-only,
    /// peer-cred gated.
    Shutdown,
    /// The app-facing `HealthView`, reduced and stamped daemon-side; ungated
    /// read-only op.
    Health,
    /// Set the live/paper mode the whole daemon runs in. UDS-only, peer-cred
    /// gated. The choice is persisted before it applies, and the reply
    /// carries the daemon's switch as it now stands.
    SetMode {
        /// The mode to run in.
        mode: datamancer_provider::Mode,
    },
    /// Check a key against its brokerage for a mode, whatever mode the
    /// daemon runs in. Nothing is stored or applied, and the running
    /// providers are not touched: for Alpaca the check is one read-only
    /// request to the trading host for `mode`, never a stream connect.
    /// UDS-only, peer-cred gated.
    ///
    /// The check ends within [`CHECK_DEADLINE`]: a provider that has not
    /// answered by then gives the outcome `unreachable`. The reply's
    /// [`check`](Reply::check) says what the check came to.
    CheckCredentials {
        /// The brokerage; a malformed id fails the request's decode, and a
        /// brokerage this daemon does not have is `unknown_provider`.
        brokerage: datamancer_core::ProviderId,
        /// The mode to check the key for.
        mode: datamancer_provider::Mode,
        /// The key to check. Left out, the daemon checks the key its
        /// brokerage's entries hold; holding none gives the outcome
        /// `nothing_held`. A decode failure names the field, never its
        /// value.
        #[serde(default)]
        credentials: Option<datamancer_provider::ProviderCredentials>,
    },
    /// Report, per brokerage, whether its key was accepted, and per entry the
    /// key the entry holds and its state. UDS-only, peer-cred gated, since it
    /// names key ids. The reply's [`brokerages`](Reply::brokerages) carries
    /// the rows.
    ProviderStatus,
    /// Give a daemon started with `--hosted` its mode and its keys, as one
    /// whole: a refused request changes nothing. UDS-only, peer-cred gated.
    ///
    /// The first one sets the mode. Later ones must name the same mode, and
    /// replace every key and option in place. The reply carries the daemon's
    /// [`switch`](Reply::switch) and the [`brokerages`](Reply::brokerages)
    /// rows; it says the keys were applied, not that a provider has connected.
    Provision {
        /// The mode to run in.
        mode: datamancer_provider::Mode,
        /// The brokerages to enable, by id. One not listed is disabled and its
        /// key dropped; an empty map sets only the mode.
        #[serde(deserialize_with = "read_brokerages")]
        brokerages: BTreeMap<datamancer_core::ProviderId, BrokerageProvision>,
    },
}

/// One brokerage's part of a [`Request::Provision`]: its key and its options.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct BrokerageProvision {
    /// The brokerage's key.
    pub credentials: datamancer_provider::ProviderCredentials,
    /// The options chosen, by name; one left out takes its default.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub options: BTreeMap<String, String>,
}

impl BrokerageProvision {
    /// `credentials` with `options`.
    ///
    /// # Arguments
    ///
    /// - `credentials`: the brokerage's key.
    /// - `options`: the options chosen, by name; the daemon's README lists
    ///   each brokerage's.
    #[must_use]
    pub fn new(
        credentials: datamancer_provider::ProviderCredentials,
        options: BTreeMap<String, String>,
    ) -> Self {
        Self {
            credentials,
            options,
        }
    }
}

/// Read a `provision`'s brokerages. A value of the wrong type and a malformed
/// brokerage name are quoted by their errors, and either may be a misplaced
/// secret, so those errors are replaced.
fn read_brokerages<'de, D: serde::Deserializer<'de>>(
    brokerages: D,
) -> Result<BTreeMap<datamancer_core::ProviderId, BrokerageProvision>, D::Error> {
    BTreeMap::deserialize(brokerages).map_err(|e: D::Error| {
        let text = e.to_string();
        if text.starts_with("invalid type") {
            serde::de::Error::custom("`brokerages` holds a value of the wrong type")
        } else if text.starts_with("invalid provider id") {
            serde::de::Error::custom("`brokerages` holds a malformed brokerage name")
        } else {
            e
        }
    })
}

/// What a `check-credentials` check came to.
///
/// A text this build does not know reads [`Unknown`](Self::Unknown).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Outcome {
    /// The provider accepted the key for the mode.
    Accepted,
    /// The key cannot work for the mode: the provider refused it, or it was
    /// never sent, since it cannot be a brokerage's key. The
    /// [`CheckCode`] says which.
    Rejected,
    /// The provider could not be reached, or did not answer in time.
    Unreachable,
    /// No key was given and the brokerage's entries hold none.
    NothingHeld,
    /// An outcome this build does not know.
    #[serde(other)]
    Unknown,
}

/// The stable code beside a check's [`Outcome`], telling apart the ways a
/// check can end where the outcome alone does not.
///
/// A text this build does not know reads [`Unknown`](Self::Unknown).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum CheckCode {
    /// Beside [`Outcome::Rejected`]: the provider refused the key.
    KeyRejected,
    /// Beside [`Outcome::Rejected`]: the key was never sent, since it
    /// cannot be a brokerage's key; the reason says why. Pasting it again
    /// may fix it; a refused key needs a new one.
    KeyUnsendable,
    /// Beside [`Outcome::Unreachable`]: the provider did not answer within
    /// [`CHECK_DEADLINE`].
    Deadline,
    /// Beside [`Outcome::Unreachable`]: the provider could not be reached,
    /// was rate limited, or answered with an error of its own.
    ProviderUnreachable,
    /// Beside [`Outcome::NothingHeld`]: no key was given and none is held.
    NothingHeld,
    /// A code this build does not know.
    #[serde(other)]
    Unknown,
}

/// Why a key was rejected, as a person reads it: the provider's own words,
/// or why the key was never sent. Never empty, and at most
/// [`MAX_CHARS`](Self::MAX_CHARS) characters, however it was built or read.
/// Never a secret: the producer removes it before building one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct Reason(String);

impl Reason {
    /// The most characters a reason holds.
    pub const MAX_CHARS: usize = 200;

    /// `text` cut to [`MAX_CHARS`](Self::MAX_CHARS) characters on a
    /// character boundary; `None` when it is empty.
    ///
    /// # Arguments
    ///
    /// - `text`: the reason, which the caller has already rid of any
    ///   secret and of control and default-ignorable characters.
    #[must_use]
    pub fn new(text: &str) -> Option<Self> {
        let cut: String = text.chars().take(Self::MAX_CHARS).collect();
        (!cut.is_empty()).then_some(Self(cut))
    }

    /// The reason's text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for Reason {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// A reply's reason read through [`Reason::new`], so one a daemon sent
/// longer than the bound is cut and an empty one reads as none.
fn read_reason<'de, D: serde::Deserializer<'de>>(reader: D) -> Result<Option<Reason>, D::Error> {
    Ok(Option::<String>::deserialize(reader)?.and_then(|text| Reason::new(&text)))
}

/// The held key a [`Check`] judged, as [`Check::held`] gives it. It may have
/// been replaced or cleared during the check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckedHeld<'a> {
    key_id: Option<&'a str>,
    held_by: &'a [datamancer_core::ProviderId],
}

impl<'a> CheckedHeld<'a> {
    /// The key's id (never its secret), or `None` for a key with no public
    /// id, such as a single secret API key.
    #[must_use]
    pub fn key_id(self) -> Option<&'a str> {
        self.key_id
    }

    /// The entries still holding that very key (the whole key, not only its
    /// id), so a reader matches the check to entries by key, never by key
    /// id. Empty when the key was replaced or cleared during the check, and
    /// from a daemon that does not send it.
    #[must_use]
    pub fn held_by(self) -> &'a [datamancer_core::ProviderId] {
        self.held_by
    }
}

/// The result of a `check-credentials` check: its [`Outcome`], the
/// [`CheckCode`] beside it, for a rejection its [`Reason`], and for a check
/// of the held key that key's id, when it has one, and the entries holding it.
///
/// Built by one constructor per way a check ends, so a check built here
/// never pairs an outcome with another outcome's code. One read off the
/// wire carries what the daemon sent: match [`kind`](Self::kind), which
/// reads the outcome and code together.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Check {
    outcome: Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    code: Option<CheckCode>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "read_reason"
    )]
    reason: Option<Reason>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_id: Option<String>,
    /// `Some`, even when empty, for a check of the held key, so one whose key
    /// no entry holds any more is still told from a check of a given key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    held_by: Option<Vec<datamancer_core::ProviderId>>,
}

impl Check {
    /// The provider accepted the key: no code, no reason.
    #[must_use]
    pub fn accepted() -> Self {
        Self::of(Outcome::Accepted, None, None)
    }

    /// The provider refused the key, with code
    /// [`KeyRejected`](CheckCode::KeyRejected).
    ///
    /// # Arguments
    ///
    /// - `reason`: why, when there is a reason to show.
    #[must_use]
    pub fn rejected(reason: Option<Reason>) -> Self {
        Self::of(Outcome::Rejected, Some(CheckCode::KeyRejected), reason)
    }

    /// The key was never sent, since it cannot be a brokerage's key, with code
    /// [`KeyUnsendable`](CheckCode::KeyUnsendable).
    ///
    /// # Arguments
    ///
    /// - `reason`: why, when there is a reason to show.
    #[must_use]
    pub fn unsendable(reason: Option<Reason>) -> Self {
        Self::of(Outcome::Rejected, Some(CheckCode::KeyUnsendable), reason)
    }

    /// The provider did not answer in time, with code
    /// [`Deadline`](CheckCode::Deadline).
    #[must_use]
    pub fn past_deadline() -> Self {
        Self::of(Outcome::Unreachable, Some(CheckCode::Deadline), None)
    }

    /// The provider could not be reached, with code
    /// [`ProviderUnreachable`](CheckCode::ProviderUnreachable).
    #[must_use]
    pub fn provider_unreachable() -> Self {
        Self::of(
            Outcome::Unreachable,
            Some(CheckCode::ProviderUnreachable),
            None,
        )
    }

    /// No key was given and none is held, with code
    /// [`NothingHeld`](CheckCode::NothingHeld).
    #[must_use]
    pub fn nothing_held() -> Self {
        Self::of(Outcome::NothingHeld, Some(CheckCode::NothingHeld), None)
    }

    /// This check, of the key the brokerage's entries hold, naming that
    /// key's id and the entries holding it, since the brokerage's entries
    /// can hold different keys. A key with no public id, such as a single
    /// secret API key, is named by its entries alone. [`held`](Self::held)
    /// gives the key from then on, even with no id and no entry left holding
    /// it. A check that found
    /// [nothing held](Self::nothing_held) checked no key, so it stays as it
    /// is and names none.
    ///
    /// # Arguments
    ///
    /// - `key_id`: the held key's id (never its secret), or `None` for a key
    ///   with no public id.
    /// - `held_by`: the entries holding that very key (the whole key, not only
    ///   its id); empty when it was replaced or cleared during the check.
    #[must_use]
    pub fn of_held_key(
        mut self,
        key_id: Option<String>,
        held_by: Vec<datamancer_core::ProviderId>,
    ) -> Self {
        if self.outcome != Outcome::NothingHeld {
            self.key_id = key_id;
            self.held_by = Some(held_by);
        }
        self
    }

    fn of(outcome: Outcome, code: Option<CheckCode>, reason: Option<Reason>) -> Self {
        Self {
            outcome,
            code,
            reason,
            key_id: None,
            held_by: None,
        }
    }

    /// What the check came to.
    #[must_use]
    pub fn outcome(&self) -> Outcome {
        self.outcome
    }

    /// The outcome's stable code, when there is one.
    #[must_use]
    pub fn code(&self) -> Option<CheckCode> {
        self.code
    }

    /// Why the key was rejected, when there is a reason to show.
    #[must_use]
    pub fn reason(&self) -> Option<&str> {
        self.reason.as_ref().map(Reason::as_str)
    }

    /// The key judged, for a check of the key the brokerage's entries held
    /// when it began; `None` for a check of a given key and for one that
    /// found nothing held.
    #[must_use]
    pub fn held(&self) -> Option<CheckedHeld<'_>> {
        let names_a_key = self.key_id.is_some() || self.held_by.is_some();
        (names_a_key && self.outcome != Outcome::NothingHeld).then(|| CheckedHeld {
            key_id: self.key_id.as_deref(),
            held_by: self.held_by.as_deref().unwrap_or_default(),
        })
    }

    /// The check as one value: its outcome and code read together, so a
    /// reader matches one enum and never pairs them itself.
    #[must_use]
    pub fn kind(&self) -> CheckKind<'_> {
        let reason = self.reason();
        match (self.outcome, self.code) {
            (Outcome::Accepted, None) => CheckKind::Accepted,
            (Outcome::Rejected, Some(CheckCode::KeyRejected)) => CheckKind::Refused { reason },
            (Outcome::Rejected, Some(CheckCode::KeyUnsendable)) => CheckKind::Unsendable { reason },
            (Outcome::Unreachable, Some(CheckCode::Deadline)) => CheckKind::PastDeadline,
            (Outcome::Unreachable, Some(CheckCode::ProviderUnreachable)) => CheckKind::Unreachable,
            (Outcome::NothingHeld, Some(CheckCode::NothingHeld)) => CheckKind::NothingHeld,
            (outcome, _) => CheckKind::Unknown { outcome },
        }
    }
}

/// A [`Check`] read as one value, from [`Check::kind`]: one variant per
/// way a check ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CheckKind<'a> {
    /// The provider accepted the key for the mode.
    Accepted,
    /// The provider refused the key: it needs a new one.
    Refused {
        /// The provider's words, when there are any to show.
        reason: Option<&'a str>,
    },
    /// The key was never sent, since it cannot be a brokerage's key:
    /// pasting it again may fix it.
    Unsendable {
        /// Why, when there is a reason to show.
        reason: Option<&'a str>,
    },
    /// The provider did not answer within [`CHECK_DEADLINE`].
    PastDeadline,
    /// The provider could not be reached, was rate limited, or answered
    /// with an error of its own.
    Unreachable,
    /// No key was given and the brokerage's entries hold none.
    NothingHeld,
    /// An outcome, or an outcome and code together, that this build does
    /// not know, as a newer daemon may send.
    Unknown {
        /// The outcome as read, so a reader can still tell a rejection
        /// from an unreachable provider.
        outcome: Outcome,
    },
}

/// Whether a brokerage's key was accepted: a judgement of one key, which the
/// row's [`key_id`](BrokerageStatus::key_id) names when it has a public id.
/// How the daemon reaches it, from streams and `check-credentials`, is its
/// control protocol's `provider-status` section. A text this build does not know reads
/// [`Unknown`](Self::Unknown).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Keys {
    /// The brokerage took the key: it is good for the brokerage's data.
    Accepted,
    /// The brokerage refused the key, so it needs a new one. Alpaca's
    /// connection limit met as a stream first connects reads this way too;
    /// a `check-credentials` of the held key, which opens no stream, tells
    /// the two apart.
    Rejected,
    /// A key is held and nothing has shown yet whether it is accepted: a
    /// `check-credentials` of it answers.
    Unchecked,
    /// No entry of the brokerage holds a key. On the wire, `none`.
    #[serde(rename = "none")]
    NoKey,
    /// A value this build does not know.
    #[serde(other)]
    Unknown,
}

/// The judgement of a key some entry holds: [`Keys`] without
/// [`NoKey`](Keys::NoKey), which a row with no key says itself
/// ([`BrokerageStatus::no_key`]), and without [`Unknown`](Keys::Unknown),
/// which only a reader meets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Judged {
    /// As [`Keys::Accepted`].
    Accepted,
    /// As [`Keys::Rejected`].
    Rejected,
    /// As [`Keys::Unchecked`].
    Unchecked,
}

impl From<Judged> for Keys {
    fn from(judged: Judged) -> Self {
        match judged {
            Judged::Accepted => Self::Accepted,
            Judged::Rejected => Self::Rejected,
            Judged::Unchecked => Self::Unchecked,
        }
    }
}

/// One brokerage's row in a `provider-status` reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct BrokerageStatus {
    brokerage: datamancer_core::ProviderId,
    keys: Keys,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_id: Option<String>,
    entries: Vec<EntryStatus>,
}

impl BrokerageStatus {
    /// The row of a brokerage none of whose entries holds a key:
    /// [`Keys::NoKey`], and no key id.
    ///
    /// # Arguments
    ///
    /// - `brokerage`: the brokerage.
    /// - `entries`: one sub-row per datamancer entry of the brokerage.
    #[must_use]
    pub fn no_key(brokerage: datamancer_core::ProviderId, entries: Vec<EntryStatus>) -> Self {
        Self {
            brokerage,
            keys: Keys::NoKey,
            key_id: None,
            entries,
        }
    }

    /// The row of a brokerage whose key was judged: the judgement and the key
    /// it is about, together.
    ///
    /// # Arguments
    ///
    /// - `brokerage`: the brokerage.
    /// - `key_id`: the id of the key judged (never its secret), or `None` for
    ///   a key with no public id; the judgement stands without it.
    /// - `judged`: whether that key was accepted.
    /// - `entries`: one sub-row per datamancer entry of the brokerage.
    #[must_use]
    pub fn judged(
        brokerage: datamancer_core::ProviderId,
        key_id: Option<String>,
        judged: Judged,
        entries: Vec<EntryStatus>,
    ) -> Self {
        Self {
            brokerage,
            keys: judged.into(),
            key_id,
            entries,
        }
    }

    /// The brokerage.
    #[must_use]
    pub fn brokerage(&self) -> &datamancer_core::ProviderId {
        &self.brokerage
    }

    /// Whether its key was accepted.
    #[must_use]
    pub fn keys(&self) -> Keys {
        self.keys
    }

    /// The id of the key [`keys`](Self::keys) judged; which key that is, the
    /// daemon's control protocol says. An entry holding another key is
    /// judged by nothing on this row; its own sub-row names its key.
    /// `None` when no entry holds a key, when the judged key has no public
    /// id ([`keys`](Self::keys) still judges it, and each sub-row's
    /// [`holds_judged_key`](EntryStatus::holds_judged_key) says who holds
    /// it), and from a daemon older than this field.
    #[must_use]
    pub fn key_id(&self) -> Option<&str> {
        self.key_id.as_deref()
    }

    /// One sub-row per datamancer entry of the brokerage, none merged.
    #[must_use]
    pub fn entries(&self) -> &[EntryStatus] {
        &self.entries
    }
}

/// One datamancer entry's sub-row in a `provider-status` reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct EntryStatus {
    entry: datamancer_core::ProviderId,
    #[serde(default)]
    held: Option<Held>,
    state: WireState,
    #[serde(default)]
    detail: Option<String>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    judged: bool,
}

/// An entry's state in a `provider-status` sub-row.
///
/// A state this build does not know reads [`Unknown`](Self::Unknown).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EntryState {
    /// A state this build knows, as health reports it.
    Known(datamancer_core::ProviderState),
    /// A state from a daemon newer than this build.
    Unknown,
}

/// An entry's state as it travels: a state this build knows, or the text
/// of one from a newer daemon, kept so the reply writes back unchanged.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
enum WireState {
    Known(datamancer_core::ProviderState),
    Other(String),
}

impl EntryStatus {
    /// An entry's sub-row.
    ///
    /// # Arguments
    ///
    /// - `entry`: the datamancer entry.
    /// - `held`: the key the entry was last given, or `None` when it holds
    ///   none.
    /// - `state`: the entry's state, as health reports it.
    /// - `detail`: health's detail for the entry.
    #[must_use]
    pub fn new(
        entry: datamancer_core::ProviderId,
        held: Option<Held>,
        state: datamancer_core::ProviderState,
        detail: Option<String>,
    ) -> Self {
        Self {
            entry,
            held,
            state: WireState::Known(state),
            detail,
            judged: false,
        }
    }

    /// This sub-row, of an entry holding the key its row judged: the whole
    /// key, not only its id.
    #[must_use]
    pub fn holding_the_judged_key(mut self) -> Self {
        self.judged = true;
        self
    }

    /// Whether the entry holds the key its row's [`keys`](BrokerageStatus::keys)
    /// judged. Matched by the whole key, so an entry holding another key
    /// under the same id says no; pair a sub-row with its row by this, never
    /// by key id. `false` from a daemon older than this field.
    #[must_use]
    pub fn holds_judged_key(&self) -> bool {
        self.judged
    }

    /// The datamancer entry.
    #[must_use]
    pub fn entry(&self) -> &datamancer_core::ProviderId {
        &self.entry
    }

    /// The key the entry was last given, which is the key it uses, or `None`
    /// when it holds none.
    #[must_use]
    pub fn held(&self) -> Option<&Held> {
        self.held.as_ref()
    }

    /// The entry's state, as health reports it.
    #[must_use]
    pub fn state(&self) -> EntryState {
        match self.state {
            WireState::Known(state) => EntryState::Known(state),
            WireState::Other(_) => EntryState::Unknown,
        }
    }

    /// Health's detail for the entry.
    #[must_use]
    pub fn detail(&self) -> Option<&str> {
        self.detail.as_deref()
    }
}

/// The key an entry holds. Nothing secret.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Held {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    key_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    environment: Option<String>,
}

impl Held {
    /// A held key.
    ///
    /// # Arguments
    ///
    /// - `key_id`: the key's public name, for credentials that have one.
    /// - `environment`: the key's environment, for an entry whose config
    ///   section names one; it travels as the mode's wire name.
    #[must_use]
    pub fn new(key_id: Option<String>, environment: Option<datamancer_provider::Mode>) -> Self {
        Self {
            key_id,
            environment: environment.map(|mode| mode.as_str().to_owned()),
        }
    }

    /// The key's public name, for credentials that have one.
    #[must_use]
    pub fn key_id(&self) -> Option<&str> {
        self.key_id.as_deref()
    }

    /// The key's environment as its wire name. It is the key's, apart from
    /// the daemon's own [`Switch`] mode; [`Mode`](crate::Mode) reads it
    /// back.
    #[must_use]
    pub fn environment(&self) -> Option<&str> {
        self.environment.as_deref()
    }
}

/// How a mutating config op took effect.
///
/// The set is closed: a way of applying that a later daemon adds reads
/// [`Live`](Self::Live) here, and a build that knows it is a new version of
/// this crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Applied {
    /// Persisted; the daemon's config takes a restart to fully apply.
    RestartRequired,
    /// Applied to the running daemon. Also what a text this build does not
    /// know reads as.
    #[serde(other)]
    Live,
}

/// A control reply (one per line). `ok` discriminates success from error; the
/// remaining fields are populated per op. A reply the daemon sends is built
/// by one of the constructors, which fills only that op's fields. A reply
/// read from the wire holds whatever the peer sent: read it through
/// [`into_result`](Self::into_result), or check [`is_ok`](Self::is_ok)
/// before believing a field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Reply {
    pub(crate) ok: bool,
    /// The id of the request this answers, when it carried one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) id: Option<RequestId>,
    /// The data-plane service name (on `hello` and `open-query`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) service: Option<String>,
    /// Connected client names (on `list-clients`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) clients: Option<Vec<String>>,
    /// The id of a newly opened query (on `open-query`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) query: Option<QueryId>,
    /// In-flight query ids (on `list-queries`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) queries: Option<Vec<QueryId>>,
    /// The diagnostics snapshot (on `snapshot`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) snapshot: Option<SystemSnapshot>,
    /// The instrument catalog (on `instruments`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) instruments: Option<Vec<datamancer_core::InstrumentInfo>>,
    /// Each asked provider's data notes, beside the catalog (on
    /// `instruments`); absent when no provider has something to disclose.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) notes: Option<Vec<datamancer_core::ProviderNotes>>,
    /// The per-instrument capabilities (on `capabilities`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) capabilities: Option<Vec<datamancer_core::InstrumentEntry>>,
    /// The daemon's crate version (on `ping` and `hello`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) version: Option<String>,
    /// How often the daemon sends the session a [`Push::Beat`], in
    /// milliseconds (on `hello`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) heartbeat_ms: Option<u64>,
    /// How long a request waits for its answer at most, in milliseconds (on
    /// `hello`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) answer_within_ms: Option<u64>,
    /// Stored credentials (on `get-credentials`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) credentials: Option<datamancer_provider::ProviderCredentials>,
    /// The daemon's active credential-store backend (on `ping`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) credential_backend: Option<String>,
    /// The daemon's live/paper switch (on `ping` and `set-mode`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) switch: Option<Switch>,
    /// Why the request was refused (on failure).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) code: Option<Code>,
    /// What the refusal calls for (on failure).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) verdict: Option<Verdict>,
    /// Human-readable error detail (on failure).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) message: Option<String>,
    /// The daemon config (on `get-config`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) config: Option<serde_json::Value>,
    /// Whether the daemon's config takes a restart to fully apply: a
    /// cold-classified field differs from the boot config, or an `always_on`
    /// startup session skipped at boot has its provider enabled and stays
    /// unopened (on `get-config`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) restart_required: Option<bool>,
    /// Applied scope for a mutating config op (on config mutations).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) applied: Option<Applied>,
    /// The app-facing health view (on `health`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) health: Option<HealthView>,
    /// The check's result (on `check-credentials`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) check: Option<Check>,
    /// One row per brokerage (on `provider-status`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) brokerages: Option<Vec<BrokerageStatus>>,
    /// What the subscription opened (on `subscribe`).
    #[serde(flatten)]
    subscribed: SubscribedFields,
}

impl Reply {
    /// A bare success.
    #[must_use]
    pub fn ok() -> Self {
        Self {
            ok: true,
            id: None,
            service: None,
            clients: None,
            query: None,
            queries: None,
            snapshot: None,
            instruments: None,
            notes: None,
            capabilities: None,
            version: None,
            heartbeat_ms: None,
            answer_within_ms: None,
            credentials: None,
            credential_backend: None,
            switch: None,
            code: None,
            verdict: None,
            message: None,
            config: None,
            restart_required: None,
            applied: None,
            health: None,
            check: None,
            brokerages: None,
            subscribed: SubscribedFields::default(),
        }
    }

    /// The answer to `hello`. It states [`HEARTBEAT`] and [`ANSWER_WITHIN`].
    ///
    /// # Arguments
    ///
    /// - `version`: the daemon's crate version.
    /// - `service`: the session's data-plane service name; `None` when its
    ///   events come on the connection itself.
    #[must_use]
    pub fn welcome(version: impl Into<String>, service: Option<String>) -> Self {
        Self {
            version: Some(version.into()),
            heartbeat_ms: Some(millis(HEARTBEAT)),
            answer_within_ms: Some(millis(ANSWER_WITHIN)),
            service,
            ..Self::ok()
        }
    }

    /// This reply, echoing `id`.
    ///
    /// # Arguments
    ///
    /// - `id`: the id of the request this answers; `None` when it carried none.
    #[must_use]
    pub fn with_id(mut self, id: Option<RequestId>) -> Self {
        self.id = id;
        self
    }

    /// The id of the request this answers, when it carried one.
    #[must_use]
    pub fn id(&self) -> Option<RequestId> {
        self.id
    }

    /// How often the daemon sends the session a [`Push::Beat`], in
    /// milliseconds, on `hello`.
    #[must_use]
    pub fn heartbeat_ms(&self) -> Option<u64> {
        self.heartbeat_ms
    }

    /// How long a request waits for its answer at most, in milliseconds, on
    /// `hello`. The daemon counts it from taking the request's line, and refuses
    /// a request with no answer by then [`Code::TimedOut`].
    #[must_use]
    pub fn answer_within_ms(&self) -> Option<u64> {
        self.answer_within_ms
    }

    /// Success carrying the client list.
    #[must_use]
    pub fn from_clients(names: Vec<String>) -> Self {
        Self {
            clients: Some(names),
            ..Self::ok()
        }
    }

    /// Success carrying a newly opened query's id and its data-service name.
    #[must_use]
    pub fn from_query(id: QueryId, service: impl Into<String>) -> Self {
        Self {
            query: Some(id),
            service: Some(service.into()),
            ..Self::ok()
        }
    }

    /// Success carrying the in-flight query list.
    #[must_use]
    pub fn from_queries(ids: Vec<QueryId>) -> Self {
        Self {
            queries: Some(ids),
            ..Self::ok()
        }
    }

    /// Success carrying a diagnostics snapshot.
    #[must_use]
    pub fn from_snapshot(snapshot: SystemSnapshot) -> Self {
        Self {
            snapshot: Some(snapshot),
            ..Self::ok()
        }
    }

    /// Success carrying the instrument catalog: its rows in `instruments`,
    /// and its notes tables in `notes`, which is absent when no provider has
    /// something to disclose.
    #[must_use]
    pub fn from_instruments(catalog: datamancer_core::InstrumentCatalog) -> Self {
        Self {
            instruments: Some(catalog.instruments),
            notes: (!catalog.notes.is_empty()).then_some(catalog.notes),
            ..Self::ok()
        }
    }

    /// Success carrying per-instrument capabilities.
    #[must_use]
    pub fn from_capabilities(entries: Vec<datamancer_core::InstrumentEntry>) -> Self {
        Self {
            capabilities: Some(entries),
            ..Self::ok()
        }
    }

    /// Success carrying stored credentials (on `get-credentials`).
    #[must_use]
    pub fn from_credentials(creds: datamancer_provider::ProviderCredentials) -> Self {
        Self {
            credentials: Some(creds),
            ..Self::ok()
        }
    }

    /// Success carrying the daemon version, its active credential backend
    /// and its live/paper [`Switch`] (on `ping`).
    ///
    /// # Arguments
    ///
    /// - `version`: the daemon's crate version.
    /// - `credential_backend`: the name of the credential store it chose.
    /// - `switch`: its [`Switch`] as it stands now.
    #[must_use]
    pub fn pong(
        version: impl Into<String>,
        credential_backend: impl Into<String>,
        switch: Switch,
    ) -> Self {
        Self {
            version: Some(version.into()),
            credential_backend: Some(credential_backend.into()),
            switch: Some(switch),
            ..Self::ok()
        }
    }

    /// Success carrying the daemon's [`Switch`] as it now stands (on
    /// `set-mode`).
    ///
    /// # Arguments
    ///
    /// - `switch`: the [`Switch`] after the mode was persisted and applied.
    #[must_use]
    pub fn switched(switch: Switch) -> Self {
        Self {
            switch: Some(switch),
            ..Self::ok()
        }
    }

    /// Success carrying a `check-credentials` result.
    ///
    /// # Arguments
    ///
    /// - `check`: what the check came to.
    #[must_use]
    pub fn checked(check: Check) -> Self {
        Self {
            check: Some(check),
            ..Self::ok()
        }
    }

    /// Success carrying the daemon's switch and the `provider-status` rows (on
    /// `provider-status` and `provision`).
    ///
    /// # Arguments
    ///
    /// - `switch`: the daemon's switch as it stands.
    /// - `brokerages`: one row per brokerage.
    #[must_use]
    pub fn from_status(switch: Switch, brokerages: Vec<BrokerageStatus>) -> Self {
        Self {
            switch: Some(switch),
            brokerages: Some(brokerages),
            ..Self::ok()
        }
    }

    /// A refusal: its code, its verdict and its message.
    #[must_use]
    pub fn refused(refusal: Refusal) -> Self {
        Self {
            ok: false,
            code: Some(refusal.code),
            verdict: Some(refusal.verdict),
            message: Some(refusal.message),
            ..Self::ok()
        }
    }

    /// The answer to a subscribe of a pair held as asked: a
    /// [`Code::DuplicateSubscription`] refusal with [`Verdict::AlreadySo`]
    /// that also says what the held subscription opened, read with
    /// [`subscribed`](Self::subscribed).
    #[must_use]
    pub fn already_subscribed(message: impl Into<String>, held: Subscribed) -> Self {
        Self {
            subscribed: held.into(),
            ..Self::refused(Refusal::new(
                Code::DuplicateSubscription,
                Verdict::AlreadySo,
                message,
            ))
        }
    }

    /// Whether the request succeeded.
    #[must_use]
    pub fn is_ok(&self) -> bool {
        self.ok
    }

    /// The session's data-plane service name (on `hello`; `None` when the
    /// session's events come on its connection), or the query's result service
    /// (on `open-query`).
    #[must_use]
    pub fn service(&self) -> Option<&str> {
        self.service.as_deref()
    }

    /// Connected client names (on `list-clients`).
    #[must_use]
    pub fn clients(&self) -> Option<&[String]> {
        self.clients.as_deref()
    }

    /// The id of a newly opened query (on `open-query`).
    #[must_use]
    pub fn query(&self) -> Option<QueryId> {
        self.query
    }

    /// In-flight query ids (on `list-queries`).
    #[must_use]
    pub fn queries(&self) -> Option<&[QueryId]> {
        self.queries.as_deref()
    }

    /// The diagnostics snapshot (on `snapshot`).
    #[must_use]
    pub fn snapshot(&self) -> Option<&SystemSnapshot> {
        self.snapshot.as_ref()
    }

    /// The instrument catalog (on `instruments`).
    #[must_use]
    pub fn instruments(&self) -> Option<&[datamancer_core::InstrumentInfo]> {
        self.instruments.as_deref()
    }

    /// Each asked provider's data notes (on `instruments`); absent when no
    /// provider has something to disclose.
    #[must_use]
    pub fn notes(&self) -> Option<&[datamancer_core::ProviderNotes]> {
        self.notes.as_deref()
    }

    /// The per-instrument capabilities (on `capabilities`).
    #[must_use]
    pub fn capabilities(&self) -> Option<&[datamancer_core::InstrumentEntry]> {
        self.capabilities.as_deref()
    }

    /// The daemon's crate version (on `ping` and `hello`).
    #[must_use]
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Stored credentials (on `get-credentials`); absent when none are
    /// stored.
    #[must_use]
    pub fn credentials(&self) -> Option<&datamancer_provider::ProviderCredentials> {
        self.credentials.as_ref()
    }

    /// The daemon's active credential-store backend (on `ping`).
    #[must_use]
    pub fn credential_backend(&self) -> Option<&str> {
        self.credential_backend.as_deref()
    }

    /// The `check-credentials` result.
    #[must_use]
    pub fn check(&self) -> Option<&Check> {
        self.check.as_ref()
    }

    /// The `provider-status` rows, one per brokerage.
    #[must_use]
    pub fn brokerages(&self) -> Option<&[BrokerageStatus]> {
        self.brokerages.as_deref()
    }

    /// The daemon's live/paper [`Switch`] (on `ping`, `set-mode`,
    /// `provider-status` and `provision`); absent from a daemon that predates
    /// it.
    #[must_use]
    pub fn switch(&self) -> Option<&Switch> {
        self.switch.as_ref()
    }

    /// Why the request was refused (on failure).
    #[must_use]
    pub fn code(&self) -> Option<Code> {
        self.code
    }

    /// What the refusal calls for (on failure).
    #[must_use]
    pub fn verdict(&self) -> Option<Verdict> {
        self.verdict
    }

    /// Detail for a person (on failure); never parsed.
    #[must_use]
    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }

    /// The daemon config (on `get-config`).
    #[must_use]
    pub fn config(&self) -> Option<&serde_json::Value> {
        self.config.as_ref()
    }

    /// Whether the daemon's config takes a restart to fully apply (on
    /// `get-config`).
    #[must_use]
    pub fn restart_required(&self) -> Option<bool> {
        self.restart_required
    }

    /// How a mutating config op took effect (on config mutations).
    #[must_use]
    pub fn applied(&self) -> Option<Applied> {
        self.applied
    }

    /// The health view (on `health`).
    #[must_use]
    pub fn health(&self) -> Option<&HealthView> {
        self.health.as_ref()
    }

    /// The reply itself if it is a success, or else its refusal. A refusal
    /// with no code reads [`Code::Unknown`], and one with no verdict
    /// [`Verdict::Refused`].
    ///
    /// # Errors
    ///
    /// The [`Refusal`] of a reply that is not `ok`.
    pub fn into_result(self) -> Result<Self, Refusal> {
        if self.ok {
            return Ok(self);
        }
        Err(refusal_read(self.code, self.verdict, self.message))
    }

    /// Success carrying the daemon config and whether it takes a restart to
    /// fully apply (on `get-config`).
    #[must_use]
    pub fn from_config(config: serde_json::Value, restart_required: bool) -> Self {
        Self {
            config: Some(config),
            restart_required: Some(restart_required),
            ..Self::ok()
        }
    }

    /// Success for a mutating config op that applied to the running daemon.
    #[must_use]
    pub fn applied_live() -> Self {
        Self {
            applied: Some(Applied::Live),
            ..Self::ok()
        }
    }

    /// Success for a mutating config op that applied to the running daemon,
    /// where the resulting config takes a restart to fully apply.
    #[must_use]
    pub fn applied_restart_required() -> Self {
        Self {
            applied: Some(Applied::RestartRequired),
            ..Self::ok()
        }
    }

    /// A successful `health` reply.
    #[must_use]
    pub fn from_health(view: HealthView) -> Self {
        Self {
            health: Some(view),
            ..Self::ok()
        }
    }

    /// A successful `subscribe` reply.
    #[must_use]
    pub fn from_subscribed(subscribed: Subscribed) -> Self {
        Self {
            subscribed: subscribed.into(),
            ..Self::ok()
        }
    }

    /// What a successful `subscribe` reply says the subscription opened, or
    /// what a [`Code::DuplicateSubscription`] refusal says the held one
    /// opened, when it says so. `None` on any other refusal. An ok reply to
    /// another op cannot be told from a subscribe's, and reads as a created
    /// pure-live session.
    #[must_use]
    pub fn subscribed(&self) -> Option<Subscribed> {
        let held =
            self.code == Some(Code::DuplicateSubscription) && self.subscribed.scope.is_some();
        (self.ok || held).then(|| Subscribed::from(&self.subscribed))
    }

    /// The subscribe fields as they stand, for a reply known to be a
    /// subscribe's.
    #[cfg(any(feature = "ws", feature = "iceoryx2"))]
    pub(crate) fn opened(&self) -> Subscribed {
        Subscribed::from(&self.subscribed)
    }
}

/// The fields a `subscribe` reply adds to a [`Reply`]. An absent `scope`
/// means live; the fields must agree.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
struct SubscribedFields {
    #[serde(flatten, deserialize_with = "LiveScope::deserialize_optional")]
    scope: Option<LiveScope>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    joined: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    backfill_in_flight: bool,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    seed_pending: bool,
}

impl From<Subscribed> for SubscribedFields {
    fn from(subscribed: Subscribed) -> Self {
        Self {
            scope: Some(subscribed.session_scope()),
            joined: matches!(subscribed, Subscribed::Joined { .. }),
            backfill_in_flight: matches!(
                subscribed,
                Subscribed::Joined {
                    backfill_in_flight: true,
                    ..
                }
            ),
            seed_pending: matches!(
                subscribed,
                Subscribed::Joined {
                    seed_pending: true,
                    ..
                }
            ),
        }
    }
}

impl From<&SubscribedFields> for Subscribed {
    fn from(fields: &SubscribedFields) -> Self {
        let session = fields.scope.unwrap_or_default();
        if !fields.joined {
            return Self::created(session);
        }
        let mut joined = Self::joined(session);
        if fields.backfill_in_flight {
            joined = joined.with_backfill_in_flight();
        }
        if fields.seed_pending {
            joined = joined.with_seed_pending();
        }
        joined
    }
}

/// The refusal a reply that is not `ok` carries: an absent code reads
/// [`Code::Unknown`], an absent verdict [`Verdict::Refused`].
fn refusal_read(code: Option<Code>, verdict: Option<Verdict>, message: Option<String>) -> Refusal {
    Refusal::new(
        code.unwrap_or(Code::Unknown),
        verdict.unwrap_or_default(),
        message.unwrap_or_default(),
    )
}

/// Counts the bytes written to it and keeps none.
struct ByteCount(usize);

impl std::io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// `value` as one line of this protocol: its JSON and the newline that ends
/// it, in memory that is cleared when dropped.
///
/// A [`RequestFrame`] or a [`Reply`] can carry credentials, so write one with
/// this and not into a buffer that grows, which would leave an uncleared copy
/// of the line's start in each memory it outgrew. The line is written into one
/// allocation of exactly its length, which cannot grow. `value` is serialized
/// twice, first to measure the line.
///
/// Only that allocation is cleared, whether the line is returned or fails
/// partway. `value` itself, what its `Serialize` implementation or the JSON
/// serializer allocates on the way, and any copy the caller makes are not.
///
/// # Errors
///
/// The serializer's error, if `value` does not serialize as JSON, or a custom
/// one if its JSON is longer or shorter the second time than was measured, or
/// holds a line break, which would end the line early. JSON that a value keeps
/// as its own text can hold one between two tokens.
///
/// # Examples
///
/// ```
/// use datamancer_client::protocol::control::{Request, RequestFrame, RequestId, control_line};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let line = control_line(&RequestFrame::new(RequestId::new(7), Request::Ping))?;
/// assert_eq!(&line[..], b"{\"id\":7,\"op\":\"ping\"}\n");
/// # Ok(())
/// # }
/// ```
pub fn control_line(value: &impl Serialize) -> serde_json::Result<Zeroizing<Box<[u8]>>> {
    use serde::ser::Error as _;

    let differs = || serde_json::Error::custom("the value serialized to two different lengths");

    let mut measured = ByteCount(0);
    serde_json::to_writer(&mut measured, value)?;
    let ByteCount(length) = measured;

    let mut line = Zeroizing::new(vec![0; length + 1].into_boxed_slice());
    let mut room = &mut line[..length];
    // Writing to a slice fails only when it is full.
    serde_json::to_writer(&mut room, value).map_err(|e| if e.is_io() { differs() } else { e })?;
    if !room.is_empty() {
        return Err(differs());
    }
    if line[..length].contains(&b'\n') {
        return Err(serde_json::Error::custom(
            "the value's JSON holds a line break",
        ));
    }
    line[length] = b'\n';
    Ok(line)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::spec::PersistenceCfg;
    use datamancer_core::{EventKind, Instrument, ProviderId};
    use datamancer_core::{LiveScope, Timestamp};

    /// A request that makes a line of `length` bytes when sent with an id of one
    /// digit.
    #[cfg(any(feature = "ws", feature = "iceoryx2"))]
    pub(crate) fn request_of_length(length: usize) -> Request {
        let hello = |client| Request::Hello { client };
        let shortest = RequestFrame::new(RequestId::new(1), hello(String::new()));
        let shortest = serde_json::to_string(&shortest).expect("encodes").len();
        hello("x".repeat(length - shortest))
    }

    /// Check that `answer` is a client's own to a line one byte too long.
    #[cfg(any(feature = "ws", feature = "iceoryx2"))]
    #[track_caller]
    pub(crate) fn assert_too_long<T: std::fmt::Debug, E: std::error::Error>(
        answer: &Result<T, crate::ClientError<E>>,
    ) {
        assert!(
            matches!(
                answer,
                Err(crate::ClientError::RequestTooLong { length, max: MAX_REQUEST_LINE })
                    if *length == MAX_REQUEST_LINE + 1
            ),
            "{answer:?}"
        );
    }

    /// Secrets whose lines differ in length and in how much is escaped.
    fn secrets() -> [String; 3] {
        ["s".repeat(20), "s".repeat(10_000), "\u{1}".repeat(700)]
    }

    /// Check that the line of `value` is whole, carries `secret`, and is built
    /// in memory that cannot grow, so no outgrown buffer is freed with a secret
    /// in it. The line's type clears the one that holds it.
    fn assert_line_keeps_to_its_room(value: &impl Serialize, secret: &str) {
        fn clears_on_drop(_: &impl zeroize::ZeroizeOnDrop) {}

        let line: Zeroizing<Box<[u8]>> = control_line(value).expect("the value encodes");

        clears_on_drop(&line);
        assert!(line.ends_with(b"\n"));
        let sent: serde_json::Value = serde_json::from_slice(&line).expect("JSON");
        assert_eq!(sent["credentials"]["secret"], secret);
    }

    #[test]
    fn a_request_line_with_credentials_does_not_outgrow_its_room() {
        for secret in secrets() {
            let request: Request = serde_json::from_value(serde_json::json!({
                "op": "set-credentials",
                "provider": "alpaca",
                "credentials": {"type": "api_key_pair", "key_id": "AKID", "secret": secret},
            }))
            .expect("a request");
            let frame = RequestFrame::new(RequestId::new(1), request);
            assert_line_keeps_to_its_room(&frame, &secret);
        }
    }

    #[test]
    fn a_reply_line_with_credentials_does_not_outgrow_its_room() {
        for secret in secrets() {
            let reply =
                Reply::from_credentials(datamancer_provider::ProviderCredentials::ApiKeyPair {
                    key_id: "AKID".to_owned(),
                    secret: datamancer_provider::Secret::new(secret.clone()),
                });
            assert_line_keeps_to_its_room(&reply, &secret);
        }
    }

    /// Serializes as each of its strings in turn.
    struct Changing(std::cell::RefCell<std::vec::IntoIter<&'static str>>);

    impl Changing {
        fn new(first: &'static str, second: &'static str) -> Self {
            Self(std::cell::RefCell::new(vec![first, second].into_iter()))
        }
    }

    impl Serialize for Changing {
        fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            let text = self.0.borrow_mut().next().expect("serialized twice");
            serializer.serialize_str(text)
        }
    }

    #[test]
    fn a_value_that_changes_length_between_passes_is_an_error() {
        // One byte longer would fit in the room of the newline.
        for (first, second) in [
            ("ab", "abc"),
            ("ab", "abcdefgh"),
            ("abc", "ab"),
            ("abc", ""),
        ] {
            let error = control_line(&Changing::new(first, second))
                .expect_err("no line of a value that changed length");

            assert!(error.is_data(), "{first:?} then {second:?}: {error}");
            assert_eq!(
                error.to_string(),
                "the value serialized to two different lengths"
            );
        }
    }

    /// JSON kept as its text may hold the byte that ends a line.
    #[cfg(feature = "ws")]
    #[test]
    fn a_value_whose_json_spans_lines_is_an_error() {
        let raw: Box<serde_json::value::RawValue> =
            serde_json::from_str("{\"op\":\n\"ping\"}").expect("JSON");

        let error = control_line(&raw).expect_err("no line of JSON that spans two");

        assert!(error.is_data(), "{error}");
        assert_eq!(error.to_string(), "the value's JSON holds a line break");
    }

    #[test]
    fn a_line_is_its_json_and_one_newline() {
        let line = control_line(&Changing::new("ab", "cd")).expect("the value encodes");

        assert_eq!(&line[..], b"\"cd\"\n");
    }

    #[test]
    fn control_protocol_round_trips_hello() {
        let req = Request::Hello {
            client: "exec-1".to_string(),
        };
        let line = serde_json::to_string(&req).expect("ser");
        assert_eq!(line, r#"{"op":"hello","client":"exec-1"}"#);
        let back: Request = serde_json::from_str(&line).expect("de");
        assert_eq!(req, back);
    }

    /// The documented backfill subscribe parses with its timestamp, and the
    /// reply that answers it round-trips the actual scope.
    #[test]
    fn control_protocol_parses_backfill_subscribe_and_reply_carries_scope() {
        let line = r#"{"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"bar1m","scope":"live_backfill","backfill_from":1704067200000000000,"persistence":"cached"}"#;
        let req: Request = serde_json::from_str(line).expect("de");
        let Request::Subscribe { spec } = req else {
            panic!("wrong variant");
        };
        let from = Timestamp(1_704_067_200_000_000_000);
        let backfill = LiveScope::backfill(from);
        assert_eq!(spec.scope, backfill);

        let reply = Reply::from_subscribed(Subscribed::created(backfill));
        let json = serde_json::to_string(&reply).expect("ser");
        assert_eq!(
            json,
            r#"{"ok":true,"scope":"live_backfill","backfill_from":1704067200000000000}"#
        );
        let back: Reply = serde_json::from_str(&json).expect("de");
        assert_eq!(back.subscribed(), Some(Subscribed::created(backfill)));
        assert_eq!(
            serde_json::to_string(&Reply::from_subscribed(Subscribed::created(
                LiveScope::default()
            )))
            .expect("ser"),
            r#"{"ok":true,"scope":"live"}"#
        );
        let joined = Subscribed::joined(LiveScope::default());
        let json = serde_json::to_string(&Reply::from_subscribed(joined)).expect("ser");
        assert_eq!(json, r#"{"ok":true,"scope":"live","joined":true}"#);
        let back: Reply = serde_json::from_str(&json).expect("de");
        assert_eq!(back.subscribed(), Some(joined));
        let unseeded = Subscribed::created(LiveScope::unseeded());
        let json = serde_json::to_string(&Reply::from_subscribed(unseeded)).expect("ser");
        assert_eq!(json, r#"{"ok":true,"scope":"live","seed":false}"#);
        let back: Reply = serde_json::from_str(&json).expect("de");
        assert_eq!(back.subscribed(), Some(unseeded));
    }

    fn aapl_subscribe(spec: impl FnOnce(SubscriptionSpec) -> SubscriptionSpec) -> String {
        let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
        let spec = spec(SubscriptionSpec::new(aapl, EventKind::Trade));
        serde_json::to_string(&Request::Subscribe { spec }).unwrap()
    }

    fn reply_for(scope: LiveScope) -> String {
        serde_json::to_string(&Reply::from_subscribed(Subscribed::created(scope))).unwrap()
    }

    #[test]
    fn a_seeded_live_scope_writes_no_seed_key() {
        let request = aapl_subscribe(|spec| spec);
        assert!(
            request.contains(r#""scope":"live","persistence""#),
            "{request}"
        );
        assert!(!request.contains("seed"), "{request}");
        assert_eq!(
            reply_for(LiveScope::default()),
            r#"{"ok":true,"scope":"live"}"#
        );
    }

    /// One rule on both sides of the wire: an absent `scope` means live,
    /// whatever `seed` says.
    #[test]
    fn a_seed_with_no_scope_reads_as_live_both_ways() {
        let unseeded = {
            let line = aapl_subscribe(SubscriptionSpec::without_seed);
            let Request::Subscribe { spec } = serde_json::from_str(&line).unwrap() else {
                panic!("wrong variant");
            };
            spec.scope
        };
        for (seed, scope) in [("false", unseeded), ("true", LiveScope::default())] {
            let request = format!(
                r#"{{"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"trade","seed":{seed}}}"#
            );
            let Request::Subscribe { spec } = serde_json::from_str(&request).unwrap() else {
                panic!("wrong variant");
            };
            assert_eq!(spec.scope, scope, "{request}");
            let reply = format!(r#"{{"ok":true,"seed":{seed}}}"#);
            let reply: Reply = serde_json::from_str(&reply).unwrap();
            assert_eq!(reply.subscribed(), Some(Subscribed::created(scope)));
        }
    }

    #[test]
    fn a_joiner_reply_carries_a_pending_seed() {
        let pending = Subscribed::joined(LiveScope::default()).with_seed_pending();
        let json = serde_json::to_string(&Reply::from_subscribed(pending)).unwrap();
        assert!(json.contains(r#""seed_pending":true"#), "{json}");
        let back: Reply = serde_json::from_str(&json).unwrap();
        assert_eq!(back.subscribed(), Some(pending));
    }

    #[test]
    fn a_joiner_reply_carries_a_backfill_in_flight() {
        let in_flight = Subscribed::joined(LiveScope::default()).with_backfill_in_flight();
        let json = serde_json::to_string(&Reply::from_subscribed(in_flight)).unwrap();
        assert!(json.contains(r#""backfill_in_flight":true"#), "{json}");
        let back: Reply = serde_json::from_str(&json).unwrap();
        assert_eq!(back.subscribed(), Some(in_flight));
    }

    #[test]
    fn only_a_duplicate_refusal_says_what_is_held() {
        let held = Subscribed::created(LiveScope::unseeded());
        assert_eq!(
            Reply::already_subscribed("m", held).subscribed(),
            Some(held)
        );
        let other = Reply::refused(Refusal::new(
            Code::SubscriptionDiffers,
            Verdict::Refused,
            "m",
        ));
        assert_eq!(other.subscribed(), None);
        // An older daemon's duplicate states nothing of what is held.
        let bare = Reply::refused(Refusal::new(
            Code::DuplicateSubscription,
            Verdict::AlreadySo,
            "m",
        ));
        assert_eq!(bare.subscribed(), None);
    }

    #[test]
    fn a_subscribe_reply_with_no_scope_reads_as_created_live() {
        let reply: Reply = serde_json::from_str(r#"{"ok":true}"#).expect("de");
        assert_eq!(
            reply.subscribed(),
            Some(Subscribed::created(LiveScope::default()))
        );
        assert_eq!(
            serde_json::to_string(&Reply::ok()).expect("ser"),
            r#"{"ok":true}"#
        );
    }

    #[test]
    fn a_malformed_subscribe_reply_fails_to_parse() {
        for line in [
            r#"{"ok":true,"scope":"live_backfill"}"#,
            r#"{"ok":true,"scope":"live","backfill_from":5}"#,
            r#"{"ok":true,"backfill_from":5}"#,
            r#"{"ok":true,"scope":"live_backfill","backfill_from":5,"seed":true}"#,
            r#"{"ok":true,"scope":"warp"}"#,
        ] {
            assert!(serde_json::from_str::<Reply>(line).is_err(), "{line}");
        }
    }

    #[test]
    fn control_protocol_parses_documented_subscribe() {
        let line = r#"{"op":"subscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade","scope":"live","persistence":"cached_with_tap"}"#;
        let req: Request = serde_json::from_str(line).expect("de");
        match req {
            Request::Subscribe { spec } => {
                assert_eq!(spec.instrument.symbol(), "BTC/USD");
                assert_eq!(spec.kind, EventKind::Trade);
                assert_eq!(spec.persistence, PersistenceCfg::CachedWithTap);
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn control_protocol_parses_documented_unsubscribe_and_lifecycle() {
        let u: Request = serde_json::from_str(
            r#"{"op":"unsubscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .expect("de");
        assert!(matches!(u, Request::Unsubscribe { .. }));

        let c: Request = serde_json::from_str(r#"{"op":"close"}"#).expect("de");
        assert_eq!(c, Request::Close);

        let l: Request = serde_json::from_str(r#"{"op":"list-clients"}"#).expect("de");
        assert!(matches!(l, Request::ListClients));

        let s: Request = serde_json::from_str(r#"{"op":"snapshot"}"#).expect("de");
        assert!(matches!(s, Request::Snapshot));
    }

    #[test]
    fn unknown_op_is_a_parse_error() {
        let err = serde_json::from_str::<Request>(r#"{"op":"frobnicate"}"#);
        assert!(err.is_err());
    }

    #[test]
    fn reply_serialization_omits_empty_fields() {
        let ok = serde_json::to_value(Reply::from_query(3, "datamancerd/v4/data/3")).expect("ser");
        assert_eq!(ok["ok"], serde_json::Value::Bool(true));
        assert_eq!(ok["service"], "datamancerd/v4/data/3");
        assert!(ok.get("code").is_none());
        assert!(ok.get("snapshot").is_none());

        let err = serde_json::to_value(Reply::refused(Refusal::new(
            Code::BadRequest,
            Verdict::Refused,
            "nope",
        )))
        .expect("ser");
        assert_eq!(err["ok"], serde_json::Value::Bool(false));
        assert_eq!(err["code"], "bad_request");
        assert!(err.get("service").is_none());
    }

    #[test]
    fn instruments_request_parses_with_and_without_filter() {
        let filtered: Request =
            serde_json::from_str(r#"{"op":"instruments","provider":"alpaca-crypto"}"#).unwrap();
        assert!(
            matches!(filtered, Request::Instruments { provider: Some(p) } if p.as_str() == "alpaca-crypto")
        );
        let all: Request = serde_json::from_str(r#"{"op":"instruments"}"#).unwrap();
        assert!(matches!(all, Request::Instruments { provider: None }));
    }

    #[test]
    fn ping_round_trips_and_reply_carries_version() {
        let req: Request = serde_json::from_str(r#"{"op":"ping"}"#).expect("de");
        assert!(matches!(req, Request::Ping));
        assert_eq!(
            serde_json::to_string(&Request::Ping).unwrap(),
            r#"{"op":"ping"}"#
        );

        let reply = serde_json::to_value(Reply::pong(
            "0.1.0",
            "keychain",
            datamancer_core::Switch::HostedWaiting,
        ))
        .expect("ser");
        assert_eq!(reply["ok"], serde_json::Value::Bool(true));
        assert_eq!(reply["version"], "0.1.0");
        assert!(reply.get("code").is_none());
    }

    #[test]
    fn credential_ops_round_trip_documented_wire_shapes() {
        use datamancer_provider::ProviderCredentials;
        let set: Request = serde_json::from_str(
            r#"{"op":"set-credentials","provider":"alpaca","credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}}"#,
        )
        .expect("de");
        match &set {
            Request::SetCredentials {
                provider,
                credentials,
            } => {
                assert_eq!(provider.as_str(), "alpaca");
                assert!(matches!(
                    credentials,
                    ProviderCredentials::ApiKeyPair { .. }
                ));
            }
            other => panic!("wrong variant: {other:?}"),
        }
        assert_eq!(
            serde_json::to_string(&set).unwrap(),
            r#"{"op":"set-credentials","provider":"alpaca","credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}}"#
        );
        let get: Request =
            serde_json::from_str(r#"{"op":"get-credentials","provider":"alpaca"}"#).unwrap();
        assert!(matches!(get, Request::GetCredentials { .. }));
        let clear: Request =
            serde_json::from_str(r#"{"op":"clear-credentials","provider":"alpaca"}"#).unwrap();
        assert!(matches!(clear, Request::ClearCredentials { .. }));
    }

    /// Every admin op carries a typed provider id: a malformed one fails the
    /// decode, which the daemon answers `bad_request`.
    #[test]
    fn admin_ops_refuse_a_malformed_provider_id() {
        for line in [
            r#"{"op":"set-credentials","provider":"Alpaca","credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}}"#,
            r#"{"op":"get-credentials","provider":"Alpaca"}"#,
            r#"{"op":"clear-credentials","provider":""}"#,
            r#"{"op":"configure-provider","provider":"-alpaca","settings":{}}"#,
            r#"{"op":"remove-provider","provider":"al paca"}"#,
        ] {
            assert!(serde_json::from_str::<Request>(line).is_err(), "{line}");
        }
    }

    #[test]
    fn set_credentials_reads_fields_in_any_order_and_skips_unknown_ones() {
        use datamancer_provider::{ProviderCredentials, Secret};
        let request: Request = serde_json::from_str(
            r#"{"op":"set-credentials","provider":"alpaca","credentials":{"secret":"s3cret","note":"x","key_id":"AKID","type":"api_key_pair"}}"#,
        )
        .unwrap();
        let Request::SetCredentials { credentials, .. } = &request else {
            panic!("decoded as another request: {request:?}");
        };
        assert_eq!(
            credentials,
            &ProviderCredentials::ApiKeyPair {
                key_id: "AKID".to_string(),
                secret: Secret::new("s3cret".to_string()),
            }
        );
        let shown = format!("{request:?}");
        assert!(!shown.contains("s3cret"), "the secret shows in {shown}");
    }

    #[test]
    fn credentials_reply_and_backend_carrying_pong() {
        use datamancer_provider::{ProviderCredentials, Secret};
        let reply = Reply::from_credentials(ProviderCredentials::ApiKeyPair {
            key_id: "AKID".to_string(),
            secret: Secret::new("s".to_string()),
        });
        // Today's bytes, pinned: the reply did not change with the type.
        assert_eq!(
            serde_json::to_string(&reply).unwrap(),
            r#"{"ok":true,"credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}}"#
        );

        let pong = serde_json::to_value(Reply::pong(
            "0.3.0",
            "keychain",
            datamancer_core::Switch::HostedWaiting,
        ))
        .unwrap();
        assert_eq!(pong["version"], "0.3.0");
        assert_eq!(pong["credential_backend"], "keychain");
        assert!(pong.get("credentials").is_none());
    }

    #[test]
    fn the_session_busy_code_is_stable() {
        assert_eq!(Code::SessionBusy.as_str(), "session_busy");
    }

    #[test]
    fn new_credential_codes_are_stable() {
        assert_eq!(
            Code::CredentialBackendUnavailable.as_str(),
            "credential_backend_unavailable"
        );
        assert_eq!(Code::PermissionDenied.as_str(), "permission_denied");
    }

    #[test]
    fn instruments_reply_round_trips() {
        use datamancer_core::{
            AssetClass, DataNote, EventKind, Instrument, InstrumentCatalog, InstrumentEntry,
            InstrumentInfo, ProviderId, ProviderNotes, Surface,
        };
        let row = InstrumentInfo::new(
            InstrumentEntry::bare(Instrument::from_static(
                ProviderId::from_static("alpaca-crypto"),
                "BTC/USD",
            )),
            vec![EventKind::Trade],
            vec![],
        );
        let bare = Reply::from_instruments(InstrumentCatalog::new(vec![row.clone()], Vec::new()));
        let line = serde_json::to_string(&bare).unwrap();
        assert!(!line.contains("notes"), "{line}");
        let back: Reply = serde_json::from_str(&line).unwrap();
        assert_eq!(bare, back);
        assert!(back.ok);
        assert_eq!(back.instruments.unwrap().len(), 1);

        let notes = vec![ProviderNotes::new(
            ProviderId::from_static("alpaca-crypto"),
            vec![DataNote::new(
                Some(AssetClass::Crypto),
                EventKind::Trade,
                Surface::Live,
                "a note",
            )],
        )];
        let with_notes = Reply::from_instruments(InstrumentCatalog::new(vec![row], notes.clone()));
        let back: Reply =
            serde_json::from_str(&serde_json::to_string(&with_notes).unwrap()).unwrap();
        assert_eq!(back.notes, Some(notes));
    }

    /// A `capabilities` request names its instruments in the shape every
    /// instrument has on the wire, `{"provider":…,"symbol":…}`, each with
    /// its own provider; it round-trips unchanged.
    #[test]
    fn capabilities_request_round_trips() {
        let line = r#"{"op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL"},{"provider":"alpaca-crypto","symbol":"BTC/USD"}]}"#;
        let req: Request = serde_json::from_str(line).unwrap();
        assert_eq!(
            serde_json::to_value(&req).unwrap(),
            serde_json::from_str::<serde_json::Value>(line).unwrap()
        );
    }

    /// A malformed symbol fails the request's decode, which the daemon
    /// answers `bad_request`; so does a key an instrument does not declare.
    #[test]
    fn capabilities_request_refuses_a_malformed_instrument() {
        for (instrument, expected) in [
            (
                r#"{"provider":"alpaca","symbol":" AAPL"}"#,
                "invalid symbol",
            ),
            (r#"{"provider":"alpaca","symbol":""}"#, "invalid symbol"),
            (
                r#"{"provider":"alpaca","symbol":"AAPL","kind":"trade"}"#,
                "unknown field",
            ),
        ] {
            let line = format!(r#"{{"op":"capabilities","instruments":[{instrument}]}}"#);
            let error = serde_json::from_str::<Request>(&line).expect_err(&line);
            assert!(error.to_string().contains(expected), "{line}: {error}");
        }
    }

    #[test]
    fn capabilities_reply_round_trips() {
        use datamancer_core::{
            AssetClass, Instrument, InstrumentEntry, InstrumentMetadata, ProviderId,
        };
        let entries = vec![InstrumentEntry::new(
            Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL"),
            InstrumentMetadata::default().with_asset_class(AssetClass::Equity),
        )];
        let reply = Reply::from_capabilities(entries.clone());
        let back: Reply = serde_json::from_str(&serde_json::to_string(&reply).unwrap()).unwrap();
        assert_eq!(back.capabilities, Some(entries));
        assert!(back.ok);
    }

    #[test]
    fn config_ops_round_trip_documented_wire_shapes() {
        let get: Request = serde_json::from_str(r#"{"op":"get-config"}"#).expect("de");
        assert!(matches!(get, Request::GetConfig));

        let cfg: Request = serde_json::from_str(
            r#"{"op":"configure-provider","provider":"alpaca","settings":{"account_type":"live"}}"#,
        )
        .expect("de");
        match &cfg {
            Request::ConfigureProvider { provider, settings } => {
                assert_eq!(provider.as_str(), "alpaca");
                assert_eq!(settings["account_type"], "live");
            }
            other => panic!("wrong variant: {other:?}"),
        }
        assert_eq!(
            serde_json::to_string(&cfg).unwrap(),
            r#"{"op":"configure-provider","provider":"alpaca","settings":{"account_type":"live"}}"#
        );

        let rm: Request =
            serde_json::from_str(r#"{"op":"remove-provider","provider":"alpaca"}"#).unwrap();
        assert!(matches!(rm, Request::RemoveProvider { .. }));

        let sd: Request = serde_json::from_str(r#"{"op":"shutdown"}"#).unwrap();
        assert!(matches!(sd, Request::Shutdown));
    }

    #[test]
    fn config_replies_carry_payloads_and_omit_when_absent() {
        let reply = serde_json::to_value(Reply::from_config(
            serde_json::json!({"provider": {}}),
            true,
        ))
        .unwrap();
        assert_eq!(reply["ok"], serde_json::Value::Bool(true));
        assert_eq!(reply["restart_required"], serde_json::Value::Bool(true));
        assert!(reply.get("applied").is_none());

        let applied = serde_json::to_value(Reply::applied_live()).unwrap();
        assert_eq!(applied["applied"], "live");
        assert!(applied.get("config").is_none());

        let restart = serde_json::to_value(Reply::applied_restart_required()).unwrap();
        assert_eq!(restart["applied"], "restart_required");

        let later: Reply =
            serde_json::from_value(serde_json::json!({"ok": true, "applied": "some_new_way"}))
                .expect("parses");
        assert_eq!(later.applied(), Some(Applied::Live));

        let plain = serde_json::to_value(Reply::ok()).unwrap();
        assert!(plain.get("config").is_none());
        assert!(plain.get("restart_required").is_none());
    }

    #[test]
    fn new_config_codes_are_stable() {
        assert_eq!(Code::ProviderDisabled.as_str(), "provider_disabled");
        assert_eq!(Code::UnknownConfigField.as_str(), "unknown_config_field");
        assert_eq!(Code::BackfillNotInPast.as_str(), "backfill_not_in_past");
        assert_eq!(Code::BackfillTooOld.as_str(), "backfill_too_old");
    }

    #[test]
    fn health_round_trips_and_reply_carries_view() {
        use datamancer_core::{CacheSnapshot, HealthView, Timestamp};

        let req: Request = serde_json::from_str(r#"{"op":"health"}"#).unwrap();
        assert!(matches!(req, Request::Health));
        let snap = SystemSnapshot::new(
            Timestamp(1),
            vec![],
            CacheSnapshot::new(vec![], None),
            vec![],
            vec![],
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        let line = serde_json::to_string(&Reply::from_health(view.clone())).unwrap();
        let back: Reply = serde_json::from_str(&line).unwrap();
        assert!(back.ok);
        assert_eq!(back.health, Some(view));
    }

    #[test]
    fn integrity_code_is_stable() {
        assert_eq!(Code::IntegrityRejected.as_str(), "integrity_rejected");
    }

    #[test]
    fn unsupported_on_windows_code_is_stable() {
        assert_eq!(
            Code::UnsupportedOnWindows.as_str(),
            "unsupported_on_windows"
        );
    }

    /// A request that flattens a spec refuses, while decoding, any key
    /// neither the request nor its spec declares.
    #[test]
    fn a_spec_bearing_request_refuses_an_unknown_key_while_decoding() {
        let pair = r#""provider":"alpaca","symbol":"AAPL","kind":"trade""#;
        for (line, ok) in [
            (format!(r#"{{"op":"subscribe",{pair}}}"#), true),
            (
                format!(r#"{{"op":"subscribe",{pair},"asset_class":"equity"}}"#),
                false,
            ),
            (format!(r#"{{"op":"unsubscribe",{pair},"bogus":1}}"#), false),
            (
                format!(r#"{{"op":"open-query",{pair},"from":1,"to":2,"persistence":"cached"}}"#),
                false,
            ),
        ] {
            let result = serde_json::from_str::<Request>(&line);
            assert_eq!(result.is_ok(), ok, "{line}: {result:?}");
            if let Err(e) = result {
                assert!(e.to_string().contains("unknown field"), "{line}: {e}");
            }
        }
    }

    #[test]
    fn open_query_parses_with_flattened_spec_fields() {
        let line = r#"{"op":"open-query","provider":"alpaca","symbol":"AAPL","kind":"bar1d","from":100,"to":200}"#;
        let request: Request = serde_json::from_str(line).expect("parse");
        match request {
            Request::OpenQuery { spec } => {
                assert_eq!(spec.instrument.symbol(), "AAPL");
                assert_eq!(spec.from, datamancer_core::Timestamp(100));
                assert_eq!(spec.to, datamancer_core::Timestamp(200));
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn cancel_and_list_queries_parse() {
        let cancel: Request =
            serde_json::from_str(r#"{"op":"cancel-query","query":7}"#).expect("parse cancel");
        assert_eq!(cancel, Request::CancelQuery { query: 7 });
        let list: Request = serde_json::from_str(r#"{"op":"list-queries"}"#).expect("parse list");
        assert_eq!(list, Request::ListQueries);
    }

    #[test]
    fn query_reply_carries_id_and_service_and_omits_absent_fields() {
        let reply = Reply::from_query(7, "datamancerd/v4/data/7".to_string());
        let json = serde_json::to_string(&reply).expect("serialize");
        assert!(json.contains(r#""query":7"#), "got {json}");
        assert!(
            json.contains(r#""service":"datamancerd/v4/data/7""#),
            "got {json}"
        );
        assert!(
            !json.contains("queries"),
            "absent fields must not serialize: {json}"
        );
    }

    #[test]
    fn queries_reply_lists_ids() {
        let json = serde_json::to_string(&Reply::from_queries(vec![1, 4])).expect("serialize");
        assert!(json.contains(r#""queries":[1,4]"#), "got {json}");
    }

    #[test]
    fn a_bare_ok_reply_still_omits_the_query_fields() {
        let json = serde_json::to_string(&Reply::ok()).expect("serialize");
        assert!(!json.contains("query"), "got {json}");
    }

    mod switch {
        use datamancer_core::{ModeFrom, Switch};
        use datamancer_provider::Mode;

        use super::super::{Reply, Request};

        fn standalone(mode: &str) -> Switch {
            Switch::standalone(mode, ModeFrom::Chosen)
        }

        #[test]
        fn set_mode_wire() {
            for (mode, json) in [
                (Mode::Paper, r#"{"op":"set-mode","mode":"paper"}"#),
                (Mode::Live, r#"{"op":"set-mode","mode":"live"}"#),
            ] {
                let request = Request::SetMode { mode };
                assert_eq!(serde_json::to_string(&request).unwrap(), json);
                assert_eq!(serde_json::from_str::<Request>(json).unwrap(), request);
            }
            for json in [
                r#"{"op":"set-mode","mode":"Live"}"#,
                r#"{"op":"set-mode"}"#,
                r#"{"op":"set-mode","mode":1}"#,
            ] {
                assert!(serde_json::from_str::<Request>(json).is_err(), "{json}");
            }
        }

        #[test]
        fn pong_carries_the_switch() {
            let pong = Reply::pong("0.3.0", "keychain", standalone("live"));
            let json = serde_json::to_value(&pong).unwrap();
            assert_eq!(
                json["switch"],
                serde_json::json!({"state":"standalone","mode":"live","from":"chosen"})
            );
            assert_eq!(pong.switch(), Some(&standalone("live")));
        }

        #[test]
        fn switched_reply_wire() {
            let json = serde_json::to_string(&Reply::switched(standalone("paper"))).unwrap();
            assert_eq!(
                json,
                r#"{"ok":true,"switch":{"state":"standalone","mode":"paper","from":"chosen"}}"#
            );
        }

        #[test]
        fn a_reply_without_switch_reads_none() {
            let reply: Reply = serde_json::from_str(r#"{"ok":true,"version":"0.1.0"}"#).unwrap();
            assert_eq!(reply.switch(), None);
        }
    }

    mod check {
        use datamancer_core::{ProviderId, ProviderState};
        use datamancer_provider::{Mode, ProviderCredentials, Secret};

        use super::super::{
            BrokerageStatus, Check, CheckCode, CheckKind, EntryState, EntryStatus, Held, Judged,
            Keys, Outcome, Reason, Reply, Request,
        };

        fn alpaca() -> ProviderId {
            ProviderId::from_static("alpaca")
        }

        #[test]
        fn check_credentials_wire_with_credentials() {
            let request = Request::CheckCredentials {
                brokerage: alpaca(),
                mode: Mode::Live,
                credentials: Some(ProviderCredentials::ApiKeyPair {
                    key_id: "AK1".into(),
                    secret: Secret::new("s3".to_owned()),
                }),
            };
            let json = r#"{"op":"check-credentials","brokerage":"alpaca","mode":"live","credentials":{"type":"api_key_pair","key_id":"AK1","secret":"s3"}}"#;
            assert_eq!(serde_json::from_str::<Request>(json).unwrap(), request);
            let back: Request =
                serde_json::from_str(&serde_json::to_string(&request).unwrap()).unwrap();
            assert_eq!(back, request);
        }

        #[test]
        fn check_credentials_wire_without_credentials() {
            let request = Request::CheckCredentials {
                brokerage: alpaca(),
                mode: Mode::Paper,
                credentials: None,
            };
            let json = r#"{"op":"check-credentials","brokerage":"alpaca","mode":"paper"}"#;
            assert_eq!(serde_json::from_str::<Request>(json).unwrap(), request);
            let back: Request =
                serde_json::from_str(&serde_json::to_string(&request).unwrap()).unwrap();
            assert_eq!(back, request);
        }

        #[test]
        fn provider_status_wire() {
            let json = r#"{"op":"provider-status"}"#;
            assert_eq!(
                serde_json::to_string(&Request::ProviderStatus).unwrap(),
                json
            );
            assert_eq!(
                serde_json::from_str::<Request>(json).unwrap(),
                Request::ProviderStatus
            );
        }

        #[test]
        fn a_bad_secret_is_refused_without_its_value() {
            let json = r#"{"op":"check-credentials","brokerage":"alpaca","mode":"live","credentials":{"type":"api_key_pair","key_id":"AK1","secret":12345}}"#;
            let error = serde_json::from_str::<Request>(json)
                .unwrap_err()
                .to_string();
            assert!(!error.contains("12345"), "{error}");
            assert!(error.contains("secret"), "{error}");
        }

        #[test]
        fn check_reply_wire() {
            for (check, json) in [
                (Check::accepted(), r#"{"outcome":"accepted"}"#),
                (
                    Check::rejected(Reason::new("forbidden")),
                    r#"{"outcome":"rejected","code":"key_rejected","reason":"forbidden"}"#,
                ),
                (
                    Check::rejected(None),
                    r#"{"outcome":"rejected","code":"key_rejected"}"#,
                ),
                (
                    Check::unsendable(Reason::new("a line break")),
                    r#"{"outcome":"rejected","code":"key_unsendable","reason":"a line break"}"#,
                ),
                (
                    Check::past_deadline(),
                    r#"{"outcome":"unreachable","code":"deadline"}"#,
                ),
                (
                    Check::provider_unreachable(),
                    r#"{"outcome":"unreachable","code":"provider_unreachable"}"#,
                ),
                (
                    Check::nothing_held(),
                    r#"{"outcome":"nothing_held","code":"nothing_held"}"#,
                ),
                (
                    Check::accepted().of_held_key(
                        Some("AKHELD".into()),
                        vec![datamancer_core::ProviderId::from_static("alpaca")],
                    ),
                    r#"{"outcome":"accepted","key_id":"AKHELD","held_by":["alpaca"]}"#,
                ),
            ] {
                let wire = serde_json::to_string(&Reply::checked(check.clone())).unwrap();
                assert_eq!(wire, format!(r#"{{"ok":true,"check":{json}}}"#));
                let back: Reply = serde_json::from_str(&wire).unwrap();
                assert_eq!(back.check(), Some(&check));
            }
            let rejected = Check::rejected(Reason::new("forbidden"));
            assert_eq!(rejected.outcome(), Outcome::Rejected);
            assert_eq!(rejected.code(), Some(CheckCode::KeyRejected));
            assert_eq!(rejected.reason(), Some("forbidden"));
            assert_eq!(Check::accepted().code(), None);
        }

        #[test]
        fn each_way_a_check_ends_reads_as_one_kind() {
            for (check, kind) in [
                (Check::accepted(), CheckKind::Accepted),
                (
                    Check::rejected(Reason::new("forbidden")),
                    CheckKind::Refused {
                        reason: Some("forbidden"),
                    },
                ),
                (
                    Check::unsendable(Reason::new("a line break")),
                    CheckKind::Unsendable {
                        reason: Some("a line break"),
                    },
                ),
                (Check::past_deadline(), CheckKind::PastDeadline),
                (Check::provider_unreachable(), CheckKind::Unreachable),
                (Check::nothing_held(), CheckKind::NothingHeld),
            ] {
                assert_eq!(check.kind(), kind, "{check:?}");
            }
        }

        #[test]
        fn an_accepted_outcome_with_a_code_reads_unknown() {
            for json in [
                r#"{"outcome":"accepted","code":"key_rejected"}"#,
                r#"{"outcome":"accepted","code":"nothing_held"}"#,
            ] {
                let check: Check = serde_json::from_str(json).unwrap();
                assert_eq!(
                    check.kind(),
                    CheckKind::Unknown {
                        outcome: Outcome::Accepted
                    },
                    "{json}"
                );
            }
        }

        #[test]
        fn a_pairing_this_build_does_not_know_reads_unknown_with_its_outcome() {
            for (json, outcome) in [
                (
                    r#"{"outcome":"rejected","code":"key_expired"}"#,
                    Outcome::Rejected,
                ),
                (r#"{"outcome":"unreachable"}"#, Outcome::Unreachable),
                (
                    r#"{"outcome":"rejected","code":"deadline"}"#,
                    Outcome::Rejected,
                ),
                (r#"{"outcome":"vanished"}"#, Outcome::Unknown),
            ] {
                let check: Check = serde_json::from_str(json).unwrap();
                assert_eq!(check.kind(), CheckKind::Unknown { outcome }, "{json}");
            }
        }

        #[test]
        fn a_reason_is_cut_to_its_bound_on_a_character_boundary() {
            assert_eq!(Reason::MAX_CHARS, 200);
            assert_eq!(Reason::new(""), None);
            let long = "x".repeat(1_000);
            assert_eq!(Reason::new(&long).unwrap().as_str().chars().count(), 200);
            let fits = format!("{}é漢", "x".repeat(198));
            assert_eq!(Reason::new(&fits).unwrap().as_str(), fits);
            let over = format!("{}é漢z", "x".repeat(198));
            assert_eq!(Reason::new(&over).unwrap().as_str(), fits);
        }

        #[test]
        fn a_reason_read_off_the_wire_is_held_to_its_bound() {
            let long = format!(
                r#"{{"outcome":"rejected","code":"key_rejected","reason":"{}"}}"#,
                "x".repeat(300)
            );
            let check: Check = serde_json::from_str(&long).unwrap();
            assert_eq!(check.reason().map(|r| r.chars().count()), Some(200));
            let empty: Check =
                serde_json::from_str(r#"{"outcome":"rejected","code":"key_rejected","reason":""}"#)
                    .unwrap();
            assert_eq!(empty.reason(), None);
        }

        #[test]
        fn an_unknown_check_code_reads_unknown() {
            let reply: Reply = serde_json::from_str(
                r#"{"ok":true,"check":{"outcome":"unreachable","code":"dns"}}"#,
            )
            .unwrap();
            let check = reply.check().expect("a check");
            assert_eq!(check.outcome(), Outcome::Unreachable);
            assert_eq!(check.code(), Some(CheckCode::Unknown));
        }

        #[test]
        fn an_unknown_outcome_reads_unknown() {
            let reply: Reply =
                serde_json::from_str(r#"{"ok":true,"check":{"outcome":"expired"}}"#).unwrap();
            assert_eq!(reply.check().map(Check::outcome), Some(Outcome::Unknown));
        }

        #[test]
        fn a_row_takes_its_judgement_and_key_together() {
            let none = BrokerageStatus::no_key(alpaca(), vec![]);
            assert_eq!((none.keys(), none.key_id()), (Keys::NoKey, None));
            let judged =
                BrokerageStatus::judged(alpaca(), Some("AK1".into()), Judged::Rejected, vec![]);
            assert_eq!(
                (judged.keys(), judged.key_id()),
                (Keys::Rejected, Some("AK1"))
            );
        }

        #[test]
        fn a_check_that_found_nothing_held_names_no_key() {
            let alpaca = || vec![datamancer_core::ProviderId::from_static("alpaca")];
            let nothing = Check::nothing_held().of_held_key(Some("AK1".into()), alpaca());
            assert_eq!(nothing.held(), None);
            let accepted = Check::accepted().of_held_key(Some("AK1".into()), alpaca());
            let held = accepted.held().expect("a held key");
            assert_eq!(held.key_id(), Some("AK1"));
            assert_eq!(held.held_by(), alpaca());
        }

        #[test]
        fn nothing_held_off_the_wire_names_no_key() {
            for json in [
                r#"{"outcome":"nothing_held","code":"nothing_held","held_by":[]}"#,
                r#"{"outcome":"nothing_held","code":"nothing_held","key_id":"AK1","held_by":["alpaca"]}"#,
            ] {
                let check: Check = serde_json::from_str(json).unwrap();
                assert_eq!(check.held(), None, "{json}");
            }
        }

        #[test]
        fn a_held_key_without_an_id_names_none() {
            let check = Check::accepted().of_held_key(None, vec![alpaca()]);
            let held = check.held().expect("a held key");
            assert_eq!(held.key_id(), None);
            assert_eq!(held.held_by(), [alpaca()]);
            assert_eq!(check.kind(), CheckKind::Accepted);
            let json = serde_json::to_string(&check).unwrap();
            assert_eq!(json, r#"{"outcome":"accepted","held_by":["alpaca"]}"#);
            assert_eq!(serde_json::from_str::<Check>(&json).unwrap(), check);
        }

        #[test]
        fn a_held_key_no_entry_holds_any_more_is_not_a_given_one() {
            let check = Check::accepted().of_held_key(None, vec![]);
            let held = check.held().expect("a held key");
            assert_eq!((held.key_id(), held.held_by()), (None, &[][..]));
            let json = serde_json::to_string(&check).unwrap();
            assert_eq!(json, r#"{"outcome":"accepted","held_by":[]}"#);
            assert_eq!(serde_json::from_str::<Check>(&json).unwrap(), check);

            assert_eq!(Check::accepted().held(), None);
            assert_eq!(Check::nothing_held().of_held_key(None, vec![]).held(), None);
        }

        #[test]
        fn a_judged_key_without_an_id_names_none() {
            let row = BrokerageStatus::judged(alpaca(), None, Judged::Rejected, vec![]);
            assert_eq!((row.keys(), row.key_id()), (Keys::Rejected, None));
            let json = serde_json::to_string(&row).unwrap();
            assert_eq!(
                json,
                r#"{"brokerage":"alpaca","keys":"rejected","entries":[]}"#
            );
            assert_eq!(serde_json::from_str::<BrokerageStatus>(&json).unwrap(), row);
        }

        #[test]
        fn provision_wire() {
            let json = r#"{"op":"provision","mode":"paper","brokerages":{"alpaca":{"credentials":{"type":"api_key_pair","key_id":"AK1","secret":"s3cret"},"options":{"data_plan":"basic"}}}}"#;
            let request: Request = serde_json::from_str(json).unwrap();
            assert_eq!(serde_json::to_string(&request).unwrap(), json);
            assert!(!format!("{request:?}").contains("s3cret"));
            let empty = r#"{"op":"provision","mode":"live","brokerages":{}}"#;
            let request: Request = serde_json::from_str(empty).unwrap();
            assert_eq!(serde_json::to_string(&request).unwrap(), empty);
        }

        #[test]
        fn a_malformed_provision_is_refused_without_quoting_a_value() {
            for json in [
                r#"{"op":"provision","mode":"paper"}"#,
                r#"{"op":"provision","mode":"paper","brokerages":{"alpaca":{}}}"#,
                r#"{"op":"provision","mode":"paper","brokerages":{"alpaca":"s3cret"}}"#,
                r#"{"op":"provision","mode":"paper","brokerages":{"s3cret/+KEY":{"credentials":{"type":"api_key_pair","key_id":"AK1","secret":"s3cret"}}}}"#,
                r#"{"op":"provision","mode":"paper","brokerages":{"alpaca":{"credentials":"s3cret"}}}"#,
                r#"{"op":"provision","mode":"paper","brokerages":{"alpaca":{"credentials":{"type":"api_key_pair","key_id":"AK1","secret":"s3cret"},"options":"s3cret"}}}"#,
                r#"{"op":"provision","mode":"paper","brokerages":{"alpaca":{"credentials":{"type":"api_key_pair","key_id":"AK1","secret":"s3cret"},"bogus":"s3cret"}}}"#,
            ] {
                let e = serde_json::from_str::<Request>(json).expect_err(json);
                assert!(!e.to_string().contains("s3cret"), "{e}");
            }
        }

        #[test]
        fn provider_status_reply_wire() {
            let json = r#"{"ok":true,"switch":{"state":"hosted","mode":"paper"},"brokerages":[{"brokerage":"alpaca","keys":"accepted","key_id":"AK1","entries":[{"entry":"alpaca","held":{"key_id":"AK1","environment":"paper"},"state":"connected","detail":null,"judged":true},{"entry":"alpaca-crypto","held":null,"state":"unauthenticated","detail":"waiting for credentials"}]}]}"#;
            let status = vec![BrokerageStatus::judged(
                alpaca(),
                Some("AK1".into()),
                Judged::Accepted,
                vec![
                    EntryStatus::new(
                        alpaca(),
                        Some(Held::new(
                            Some("AK1".into()),
                            Some(datamancer_provider::Mode::Paper),
                        )),
                        ProviderState::Connected,
                        None,
                    )
                    .holding_the_judged_key(),
                    EntryStatus::new(
                        ProviderId::from_static("alpaca-crypto"),
                        None,
                        ProviderState::Unauthenticated,
                        Some("waiting for credentials".into()),
                    ),
                ],
            )];
            assert_eq!(
                serde_json::to_string(&Reply::from_status(
                    datamancer_core::Switch::hosted("paper"),
                    status.clone()
                ))
                .unwrap(),
                json
            );
            let back: Reply = serde_json::from_str(json).unwrap();
            assert_eq!(back.brokerages(), Some(status.as_slice()));
            let row = &status[0];
            assert_eq!(row.brokerage(), &alpaca());
            assert_eq!(row.keys(), Keys::Accepted);
            assert_eq!(row.key_id(), Some("AK1"));
            let entry = &row.entries()[0];
            assert_eq!(entry.entry(), &alpaca());
            assert_eq!(entry.state(), EntryState::Known(ProviderState::Connected));
            assert_eq!(entry.detail(), None);
            let held = entry.held().unwrap();
            assert_eq!(held.key_id(), Some("AK1"));
            assert_eq!(held.environment(), Some("paper"));
            assert!(entry.holds_judged_key());
            assert!(!row.entries()[1].holds_judged_key(), "absent reads false");
        }

        #[test]
        fn no_key_travels_as_none() {
            assert_eq!(serde_json::to_string(&Keys::NoKey).unwrap(), r#""none""#);
            assert_eq!(
                serde_json::from_str::<Keys>(r#""none""#).unwrap(),
                Keys::NoKey
            );
        }

        #[test]
        fn an_entry_state_this_build_does_not_know_keeps_the_reply_readable() {
            let json = r#"{"ok":true,"brokerages":[{"brokerage":"alpaca","keys":"accepted","entries":[{"entry":"alpaca","held":null,"state":"gateway_locked","detail":null}]}]}"#;
            let reply: Reply = serde_json::from_str(json).expect("the reply still reads");
            let row = &reply.brokerages().expect("rows")[0];
            assert_eq!(row.keys(), Keys::Accepted);
            assert_eq!(
                row.key_id(),
                None,
                "a row from an older daemon names no key"
            );
            assert_eq!(row.entries()[0].state(), EntryState::Unknown);
            assert_eq!(serde_json::to_string(&reply).unwrap(), json);
        }

        #[test]
        fn an_unknown_keys_reads_unknown_and_a_held_without_fields_is_empty() {
            let reply: Reply = serde_json::from_str(
                r#"{"ok":true,"brokerages":[{"brokerage":"alpaca","keys":"expired","entries":[{"entry":"alpaca","held":{},"state":"idle","detail":null}]}]}"#,
            )
            .unwrap();
            let row = &reply.brokerages().unwrap()[0];
            assert_eq!(row.keys(), Keys::Unknown);
            let held = row.entries()[0].held().unwrap();
            assert_eq!((held.key_id(), held.environment()), (None, None));
            assert_eq!(serde_json::to_string(held).unwrap(), "{}");
        }
    }

    /// The session ops carry no client name: the connection is the session.
    #[test]
    fn a_session_op_names_no_client() {
        let pair = r#""provider":"alpaca","symbol":"AAPL","kind":"trade""#;
        for op in ["subscribe", "unsubscribe"] {
            let line = format!(r#"{{"op":"{op}","id":1,{pair}}}"#);
            serde_json::from_str::<RequestFrame>(&line).expect(&line);
            let named = format!(r#"{{"op":"{op}","id":1,"client":"c",{pair}}}"#);
            let err = serde_json::from_str::<RequestFrame>(&named).expect_err(&named);
            assert!(err.to_string().contains("unknown field `client`"), "{err}");
        }
        for unknown in [
            r#"{"op":"open-client","client":"c"}"#,
            r#"{"op":"close-client","client":"c"}"#,
        ] {
            assert!(
                serde_json::from_str::<RequestFrame>(unknown).is_err(),
                "{unknown}"
            );
        }
    }

    /// A declared `id` is read wherever it sits beside a flattened spec, and
    /// the spec still refuses every key it does not declare.
    #[test]
    fn a_request_id_is_read_beside_a_flattened_spec() {
        let pair = r#""provider":"alpaca","symbol":"AAPL","kind":"trade""#;
        for line in [
            format!(r#"{{"op":"subscribe","id":7,{pair}}}"#),
            format!(r#"{{"id":7,"op":"subscribe",{pair}}}"#),
            format!(r#"{{"op":"subscribe",{pair},"id":7}}"#),
        ] {
            let frame: RequestFrame = serde_json::from_str(&line).expect(&line);
            assert_eq!(frame.id, Some(RequestId::new(7)), "{line}");
            assert!(matches!(frame.request, Request::Subscribe { .. }), "{line}");
        }
        let bare: RequestFrame =
            serde_json::from_str(&format!(r#"{{"op":"subscribe",{pair}}}"#)).expect("no id");
        assert_eq!(bare.id, None);
        let largest: RequestFrame = serde_json::from_str(&format!(
            r#"{{"op":"subscribe","id":18446744073709551615,{pair}}}"#
        ))
        .expect("largest id");
        assert_eq!(largest.id, Some(RequestId::new(u64::MAX)));

        let query = r#""provider":"alpaca","symbol":"AAPL","kind":"trade","from":1,"to":2"#;
        for (line, want) in [
            (
                format!(r#"{{"op":"subscribe","id":7,{pair},"bogus":1}}"#),
                "unknown field `bogus`",
            ),
            (
                format!(r#"{{"op":"open-query","id":7,{query},"persistence":"cached"}}"#),
                "unknown field `persistence`",
            ),
            (
                format!(r#"{{"op":"subscribe","id":"7",{pair}}}"#),
                "expected u64",
            ),
            (
                format!(r#"{{"op":"subscribe","id":-1,{pair}}}"#),
                "expected u64",
            ),
        ] {
            let err = serde_json::from_str::<RequestFrame>(&line)
                .expect_err(&line)
                .to_string();
            assert!(err.contains(want), "{line}: {err}");
        }
    }

    /// An id is written first, and only when there is one.
    #[test]
    fn a_request_frame_writes_its_id_only_when_it_has_one() {
        let framed = serde_json::to_string(&RequestFrame::new(RequestId::new(3), Request::Close))
            .expect("ser");
        assert_eq!(framed, r#"{"id":3,"op":"close"}"#);
        let bare = RequestFrame {
            id: None,
            request: Request::Ping,
        };
        let bare = serde_json::to_string(&bare).expect("ser");
        assert_eq!(bare, r#"{"op":"ping"}"#);
        let hello: RequestFrame =
            serde_json::from_str(r#"{"op":"hello","client":"exec-1"}"#).expect("de");
        assert_eq!(
            hello.request,
            Request::Hello {
                client: "exec-1".to_string()
            }
        );
    }

    /// A line with `push` is a push, whatever else it carries; any other
    /// line is a reply, and a reply's id is read back.
    #[test]
    fn a_push_line_is_told_from_a_reply() {
        assert_eq!(
            serde_json::to_string(&Push::closing()).expect("ser"),
            r#"{"push":"closing"}"#
        );
        assert_eq!(
            ServerLine::parse(r#"{"push":"closing"}"#).expect("push"),
            ServerLine::Push(Push::closing())
        );
        assert_eq!(
            ServerLine::parse(r#"{"push":"closing","later":"key"}"#).expect("a key added later"),
            ServerLine::Push(Push::closing())
        );
        assert_eq!(
            ServerLine::parse(r#"{"push":"later-kind","view":{"ok":true}}"#).expect("unknown"),
            ServerLine::Push(Push::Unknown)
        );
        let ServerLine::Reply(reply) = ServerLine::parse(r#"{"ok":true,"id":9}"#).expect("reply")
        else {
            panic!("a line with no push key is a reply");
        };
        assert_eq!(reply.id(), Some(RequestId::new(9)));
        assert!(reply.is_ok());
    }

    /// A beat is read as one, whatever fields a later daemon adds to it.
    #[test]
    fn a_beat_is_a_push() {
        assert_eq!(
            serde_json::to_string(&Push::beat()).expect("ser"),
            r#"{"push":"beat"}"#
        );
        for line in [r#"{"push":"beat"}"#, r#"{"push":"beat","later":1}"#] {
            assert_eq!(
                ServerLine::parse(line).expect("push"),
                ServerLine::Push(Push::beat()),
                "{line}"
            );
        }
    }

    /// How a fetch ended is one object on the wire, with a reply's own
    /// refusal fields, and reads back whatever keys a later daemon adds.
    #[test]
    fn a_query_end_says_how_the_fetch_ended() {
        let failed = Refusal::new(Code::Provider, Verdict::Later, "m");
        for (outcome, line, with_more_keys) in [
            (
                Ok(()),
                r#"{"push":"query-end","query":7,"outcome":{"ok":true}}"#,
                r#"{"push":"query-end","query":7,"later":1,"outcome":{"ok":true,"later":1}}"#,
            ),
            (
                Err(failed),
                r#"{"push":"query-end","query":7,"outcome":{"ok":false,"code":"provider","verdict":"later","message":"m"}}"#,
                r#"{"push":"query-end","query":7,"later":1,"outcome":{"ok":false,"code":"provider","verdict":"later","message":"m","later":1}}"#,
            ),
        ] {
            let push = Push::query_end(7, outcome);
            assert_eq!(serde_json::to_string(&push).expect("ser"), line);
            for line in [line, with_more_keys] {
                assert_eq!(
                    ServerLine::parse(line).expect("push"),
                    ServerLine::Push(push.clone()),
                    "{line}"
                );
            }
        }
    }

    #[test]
    fn a_query_end_with_a_code_this_build_does_not_know_still_reads() {
        let line = r#"{"push":"query-end","query":7,"outcome":{"ok":false,"code":"later_code"}}"#;
        assert_eq!(
            ServerLine::parse(line).expect("push"),
            ServerLine::Push(Push::query_end(
                7,
                Err(Refusal::new(Code::Unknown, Verdict::Refused, ""))
            ))
        );
    }

    #[test]
    fn a_query_end_that_names_no_query_does_not_read() {
        let line = r#"{"push":"query-end","outcome":{"ok":true}}"#;
        let err = ServerLine::parse(line).expect_err(line);
        assert_eq!(err.id, None);
    }

    #[test]
    fn watch_health_is_spelled_watch_health() {
        let line = r#"{"id":3,"op":"watch-health"}"#;
        let frame: RequestFrame = serde_json::from_str(line).expect("de");
        assert_eq!(frame.id, Some(RequestId::new(3)));
        assert_eq!(frame.request, Request::WatchHealth);
        assert_eq!(serde_json::to_string(&frame).expect("ser"), line);
    }

    /// A health push carries the whole view, and reads back whatever keys a
    /// later daemon adds.
    #[test]
    fn a_health_push_carries_the_view() {
        let push = Push::health(crate::health::tests::view(1));
        let line = serde_json::to_string(&push).expect("ser");
        assert!(line.starts_with(r#"{"push":"health","view":{"#), "{line}");
        let with_more_keys = line.replacen('{', r#"{"later":1,"#, 1);
        for line in [line, with_more_keys] {
            assert_eq!(
                ServerLine::parse(&line).expect("push"),
                ServerLine::Push(push.clone()),
                "{line}"
            );
        }
    }

    /// A line that does not decode says whose request it answers, where it
    /// carries an id that can be read.
    #[test]
    fn an_unreadable_line_carries_the_id_it_answers() {
        for (line, id) in [
            // A reply needs `ok`.
            (r#"{"id":9}"#, Some(9)),
            (r#"{"ok":true,"id":9,"scope":"live_backfill"}"#, Some(9)),
            // A `push` key makes a line a push, even one that is not text.
            (r#"{"push":3,"id":9}"#, Some(9)),
            (r#"{"push":null,"ok":true,"id":9}"#, Some(9)),
            // Only an object has keys, so nothing else is a push.
            (r#"["closing"]"#, None),
            (r#"["later-kind"]"#, None),
            (r#""closing""#, None),
            ("[]", None),
            // A key given twice does not hide the id.
            (r#"{"id":9,"ok":true,"ok":true}"#, Some(9)),
            (r#"{"id":9,"push":"closing","push":"closing"}"#, Some(9)),
            (r#"{"push":"closing","push":"closing","id":9}"#, Some(9)),
            // Except the id itself: neither can be trusted.
            (r#"{"id":9,"id":9,"ok":true}"#, None),
            (r#"{"id":9,"id":9,"push":"closing"}"#, None),
            (r#"{"ok":true,"id":"9"}"#, None),
            (r#"{"hidden":true}"#, None),
            ("not json", None),
        ] {
            let err = ServerLine::parse(line).expect_err(line);
            assert_eq!(err.id, id.map(RequestId::new), "{line}");
        }
    }

    /// The `hello` reply carries the version, the two liveness figures and
    /// the service, and an echoed id leads the line.
    #[test]
    fn hello_answers_the_version_the_beat_and_the_answer_bound() {
        let reply = Reply::welcome("0.11.0", Some("dm/1-2/v6/data/0".to_string()))
            .with_id(Some(RequestId::new(4)));
        assert_eq!(
            serde_json::to_string(&reply).expect("ser"),
            r#"{"ok":true,"id":4,"service":"dm/1-2/v6/data/0","version":"0.11.0","heartbeat_ms":1000,"answer_within_ms":35000}"#
        );
        let back: Reply =
            serde_json::from_str(&serde_json::to_string(&reply).expect("ser")).expect("de");
        assert_eq!(back.version(), Some("0.11.0"));
        assert_eq!(back.heartbeat_ms(), Some(1_000));
        assert_eq!(back.answer_within_ms(), Some(35_000));
        assert_eq!(back.service(), Some("dm/1-2/v6/data/0"));
        assert_eq!(
            serde_json::to_string(&Reply::ok()).expect("ser"),
            r#"{"ok":true}"#
        );
    }

    /// An `op` is one of the ops' names, so a number, the position of one
    /// among them included, is refused, as is any other value that is not
    /// text. The refusal holds from whatever the frame is read.
    #[test]
    fn an_op_that_is_not_text_is_refused() {
        // Every key an op needs, so that only the `op` can be what is wrong.
        let keys = r#""client":"c","query":1,"mode":"live","brokerage":"alpaca","provider":"alpaca","credentials":{"type":"api_key_pair","key_id":"k","secret":"s"}"#;
        let ops = (0..30).map(|n| n.to_string()).chain(
            [
                "null",
                "true",
                "-1",
                "1.0",
                "[1]",
                r#"["close"]"#,
                r#"{"close":null}"#,
            ]
            .map(String::from),
        );
        for op in ops {
            for line in [
                format!(r#"{{"id":1,"op":{op}}}"#),
                format!(r#"{{"op":{op},"id":1}}"#),
                format!(r#"{{"id":1,{keys},"op":{op}}}"#),
            ] {
                let text = serde_json::from_str::<RequestFrame>(&line).expect_err(&line);
                assert!(
                    text.to_string().contains("expected a string"),
                    "{line}: {text}"
                );
                let value: serde_json::Value = serde_json::from_str(&line).expect(&line);
                serde_json::from_value::<RequestFrame>(value).expect_err(&line);
                serde_json::from_str::<Buffered>(&line).expect_err(&line);
            }
        }
        // The same buffer takes a named op, so it is the number it refuses.
        let Buffered::Frame(named) =
            serde_json::from_str(r#"{"id":1,"op":"close"}"#).expect("a named op");
        assert_eq!(named, RequestFrame::new(RequestId::new(1), Request::Close));
    }

    /// A frame read out of serde's own buffer, where a number can stand for a
    /// variant.
    #[derive(Debug, Deserialize)]
    #[serde(untagged)]
    enum Buffered {
        Frame(RequestFrame),
    }

    /// Every other name in a request or in a daemon's line is text too: its
    /// number is refused, and so is `0` or `1` for a boolean.
    #[test]
    fn a_name_or_a_boolean_given_as_a_number_is_refused() {
        let pair = r#""provider":"alpaca","symbol":"AAPL""#;
        for n in 0..3 {
            for keys in [
                format!(r#""op":"subscribe",{pair},"kind":{n}"#),
                format!(r#""op":"subscribe",{pair},"kind":"trade","scope":{n}"#),
                format!(r#""op":"subscribe",{pair},"kind":"trade","scope":{n},"backfill_from":1"#),
                format!(r#""op":"subscribe",{pair},"kind":"trade","seed":{n}"#),
                format!(r#""op":"subscribe",{pair},"kind":"trade","persistence":{n}"#),
                format!(r#""op":"subscribe","provider":{n},"symbol":"AAPL","kind":"trade""#),
                format!(r#""op":"unsubscribe",{pair},"kind":{n}"#),
                format!(r#""op":"open-query",{pair},"kind":{n},"from":1,"to":2"#),
                format!(r#""op":"instruments","provider":{n}"#),
                format!(r#""op":"capabilities","instruments":[{{"provider":{n},"symbol":"A"}}]"#),
                format!(r#""op":"set-mode","mode":{n}"#),
                format!(r#""op":"check-credentials","brokerage":{n},"mode":"live""#),
                format!(r#""op":"check-credentials","brokerage":"alpaca","mode":{n}"#),
                format!(
                    r#""op":"set-credentials","provider":"alpaca","credentials":{{"type":{n},"key_id":"k","secret":"s"}}"#
                ),
            ] {
                let line = format!(r#"{{"id":1,{keys}}}"#);
                serde_json::from_str::<RequestFrame>(&line).expect_err(&line);
            }
            for keys in [
                format!(r#""push":{n}"#),
                format!(r#""ok":{n}"#),
                format!(r#""ok":true,"scope":{n}"#),
                format!(r#""ok":true,"scope":{n},"backfill_from":1"#),
                format!(r#""ok":true,"scope":"live","seed":{n}"#),
                format!(r#""ok":true,"scope":"live","joined":{n}"#),
                format!(r#""ok":true,"scope":"live","backfill_in_flight":{n}"#),
                format!(r#""ok":true,"scope":"live","seed_pending":{n}"#),
                format!(r#""ok":true,"applied":{n}"#),
                format!(r#""ok":true,"switch":{{"state":{n},"mode":"live","from":"chosen"}}"#),
                format!(r#""ok":true,"switch":{{"state":"standalone","mode":"live","from":{n}}}"#),
                format!(r#""ok":true,"check":{{"outcome":{n}}}"#),
                format!(r#""ok":true,"check":{{"outcome":"rejected","code":{n}}}"#),
                format!(
                    r#""ok":true,"brokerages":[{{"brokerage":"alpaca","keys":{n},"entries":[]}}]"#
                ),
                format!(
                    r#""ok":true,"brokerages":[{{"brokerage":"alpaca","keys":"none","entries":[{{"entry":"alpaca","state":{n}}}]}}]"#
                ),
                format!(r#""ok":false,"code":{n}"#),
                format!(r#""ok":false,"verdict":{n}"#),
            ] {
                let line = format!(r#"{{"id":1,{keys}}}"#);
                ServerLine::parse(&line).expect_err(&line);
            }
        }
    }
}
