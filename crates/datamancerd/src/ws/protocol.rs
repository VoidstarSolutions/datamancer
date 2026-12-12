//! The WebSocket control protocol: JSON frames over the one WS connection.
//!
//! The wire vocabulary (`WsRequest`/`WsReply`) lives in `datamancer-client`
//! alongside the UDS vocabulary it shares (`SubscriptionSpec`, the stable
//! `codes` table); this module re-exports it under its historical path plus
//! the daemon-side glue that needs the orchestrator's `datamancer` crate.

pub use datamancer_client::protocol::ws::{WsHealthPush, WsReply, WsRequest};

use crate::control::{error_message, refusal_from_library_error};

/// A refusal reply derived from a library error, for any operation, echoing
/// the request `id`.
#[must_use]
pub fn ws_reply_from_library_error(id: u64, err: &datamancer::Error) -> WsReply {
    WsReply::refused(id, refusal_from_library_error(err))
}

/// The reply to a `subscribe` the session refused. A subscribe of a pair
/// held as asked is "already so", and says what the held subscription opened.
#[must_use]
pub fn ws_subscribe_refused(id: u64, err: &datamancer::Error) -> WsReply {
    match err {
        datamancer::Error::DuplicateSubscription { held, .. } => {
            WsReply::already_subscribed(id, error_message(err), *held)
        }
        _ => ws_reply_from_library_error(id, err),
    }
}
