//! The two-layer client error: control-plane rejections are normalized to the
//! stable [`crate::codes`] vocabulary identically across transports (they are
//! the daemon's contract); only genuine transport failures are the
//! per-implementation `E`.

use datamancer_core::LiveScope;

use crate::codes::Refusal;
use crate::link::LinkEnd;
use crate::spec::QueryId;

/// Error from a [`crate::Client`] operation.
///
/// `#[non_exhaustive]`: future variants (e.g. a client-side timeout) must
/// not be a breaking change for downstream `match` arms.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ClientError<E: std::error::Error> {
    /// The request was refused: by the daemon, identically across transports,
    /// or by the client itself for an op its transport does not carry. The
    /// refusal's [`verdict`](Refusal::verdict) says what it calls for.
    #[error("request refused: {0}")]
    Refused(Refusal),
    /// The transport itself failed (socket, handshake, shared-memory attach,
    /// codec).
    #[error(transparent)]
    Transport(#[from] E),
    /// The connection has ended, and with it the session, so the request has no
    /// answer. A call ended this way may or may not have been carried out.
    #[error("the connection has ended: {0}")]
    Ended(LinkEnd),
    /// The daemon created the session with a scope other than the one asked
    /// for. The client has asked the daemon to drop the subscription; events
    /// the session sent before that, or all of them if that request failed,
    /// still reach the event stream.
    #[error("daemon created the session as {got:?}, not as the {asked:?} asked for")]
    ScopeNotHonored {
        /// The scope the subscribe asked for.
        asked: LiveScope,
        /// The scope the daemon created.
        got: LiveScope,
    },
    /// The daemon ended the query without its terminal
    /// [`SessionClosing`](datamancer_core::ControlKind::SessionClosing),
    /// whatever the cause:
    ///
    /// - no client had attached when it gave up waiting;
    /// - its fetch failed, or its provider was disabled when an uncached
    ///   stretch came due;
    /// - its cache could not be read, or its own task was interrupted;
    /// - it was cancelled, the client that opened it was closed or dropped, or
    ///   the daemon shut down;
    /// - its events could not be published, as when a reader stopped taking
    ///   them.
    ///
    /// On the iceoryx2 transport it is also what a query yields when the
    /// control connection closes first, a killed daemon's included: the client
    /// is then finished, and its next request fails with
    /// [`ClientError::Ended`], which is how to tell the two apart. The
    /// cause is not carried. Events the stream already yielded are a prefix of
    /// the query.
    #[error("the daemon dropped query {query} before delivering all of it")]
    QueryDropped {
        /// The dropped query.
        query: QueryId,
    },
}
