//! The remote WebSocket client surface: the listener, the handshake and the
//! adapters that make a socket a control connection. A connection is served as
//! any other is (see [`serve_connection`](crate::server::serve_connection)),
//! its peer a remote one and its session's events coming on the socket itself.
//! The event wire format, sink and writer live in the
//! `datamancer-transport-ws` crate.

use tokio_util::sync::CancellationToken;

mod conn;
mod listener;

pub(crate) use conn::SILENCE_LIMIT;
pub use listener::{bind, serve};

/// The two steps in which the daemon stops the surface, each taken by
/// cancelling its token.
#[derive(Clone, Default)]
pub struct Stop {
    /// Accept no connection, and give up on a handshake under way. The
    /// connections already served go on: a session's ends as the drain closes
    /// the session.
    pub accepting: CancellationToken,
    /// Read nothing more from any connection. Each ends once what it was sent
    /// is written.
    pub serving: CancellationToken,
}
