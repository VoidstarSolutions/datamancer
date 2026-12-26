//! Event delivery trait surface.
//!
//! [`EventSink`] is the seam between a stream of events and the transport
//! that carries them to a consumer. The sink moves each fully-formed event it
//! is given onto its transport, in delivery order.

use async_trait::async_trait;

use crate::{error::Result, event::MarketEvent};

/// Receives fully-formed events in delivery order from the caller that owns
/// it. They may come from several `(instrument, kind)` pairs. Implementations
/// own their transport. A data event's `seq` is stamped before `publish`, and
/// a control has none; the sink must preserve order and never renumber.
#[async_trait]
pub trait EventSink: Send + Sync {
    /// Publish one fully-formed event in delivery order.
    ///
    /// Returns [`PublishOutcome::Rejected`] (handing the event back) when the
    /// transport cannot accept it for now — e.g. no consumer is attached — so
    /// the caller can keep it and publish it again, and
    /// [`PublishOutcome::Failed`] when the transport itself has failed.
    ///
    /// # Stall limit
    ///
    /// A sink that waits for its reader to take the event waits no longer
    /// than [`STALL_LIMIT`](crate::STALL_LIMIT) in which the reader takes
    /// nothing. Past it, `publish` returns [`PublishOutcome::Failed`] with
    /// [`SinkFailure::Stalled`], and the caller gives that reader up. A
    /// transport sink keeps this bound. A sink that does not bound its wait
    /// is the exception and says so on its own type; a caller that holds
    /// such a sink and needs a bound puts its own timeout around the call.
    async fn publish(&self, ev: MarketEvent) -> PublishOutcome;

    /// Publish one fully-formed event from a borrow.
    ///
    /// For transports that serialize out of a borrow (so the caller keeps
    /// ownership). The default clones and forwards to [`publish`](Self::publish)
    /// and discards a `Rejected` payload, since the borrow path cannot hand a
    /// borrowed event back. A sink that serializes can override this to skip
    /// the clone.
    async fn publish_borrowed(&self, ev: &MarketEvent) -> PublishOutcome {
        self.publish(ev.clone()).await
    }

    /// Flush any transport-side buffering. An owner of the sink that finishes
    /// its work calls this after its last publish; an owner that is cancelled
    /// or panics may drop the sink without calling it, so a sink must not
    /// rely on `flush` to release anything. It may also be called during
    /// teardown while events are still being published.
    ///
    /// # Errors
    ///
    /// Returns an error if the transport's flush fails. A sink with no buffer
    /// to force returns `Ok`.
    async fn flush(&self) -> Result<()>;
}

/// Outcome of an [`EventSink::publish`] call.
#[derive(Debug)]
pub enum PublishOutcome {
    /// The transport accepted the event.
    Delivered,
    /// The transport refused the event, and may take it later: no consumer
    /// is attached, or none has room. Ownership is returned for buffering, or
    /// to be published again.
    Rejected(MarketEvent),
    /// The transport failed: publishing again will not help. The caller
    /// stops publishing to this sink. Ownership of the event is returned.
    ///
    /// Every [`SinkFailure`] ends publishing to the sink, one event the
    /// transport cannot encode ([`SinkFailure::Unsupported`]) included: the
    /// caller does not skip that event and go on. That failure comes from a
    /// build whose core has outpaced its transport, so every later event of
    /// the same new kind would fail the same way; updating the transport is
    /// the fix.
    Failed {
        /// The event that was not published.
        event: MarketEvent,
        /// Why it failed.
        cause: SinkFailure,
    },
}

/// Why a sink failed: publishing to it again will not help.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkFailure {
    /// The transport's far end is gone (its writer task or service closed).
    ///
    /// A transport reports this only when it can tell its far end is gone
    /// from what it sees. One that cannot tell reports [`Send`](Self::Send)
    /// instead.
    Closed,
    /// The far end took nothing within the bound the "Stall limit" section
    /// of [`EventSink::publish`] states.
    Stalled,
    /// The transport cannot encode this event: an event variant newer than
    /// this transport build, or an encoding error.
    ///
    /// Like any failure it ends publishing to the sink, though only this one
    /// event was refused (see [`PublishOutcome::Failed`]): it means the
    /// build's core has outpaced its transport.
    Unsupported {
        /// What could not be encoded.
        detail: String,
    },
    /// The transport failed to send the event. It may also mean the
    /// transport is gone, from a transport that cannot tell that apart
    /// (see [`Closed`](Self::Closed)).
    Send {
        /// What the transport reported.
        detail: String,
    },
}

impl std::fmt::Display for SinkFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Closed => f.write_str("the transport is closed"),
            Self::Stalled => f.write_str("the consumer took nothing within the transport's wait"),
            Self::Unsupported { detail } => write!(f, "event not encodable: {detail}"),
            Self::Send { detail } => write!(f, "send failed: {detail}"),
        }
    }
}

impl std::error::Error for SinkFailure {}

#[cfg(test)]
mod tests {
    use super::SinkFailure;

    #[test]
    fn each_failure_displays_its_cause() {
        assert_eq!(SinkFailure::Closed.to_string(), "the transport is closed");
        assert_eq!(
            SinkFailure::Stalled.to_string(),
            "the consumer took nothing within the transport's wait"
        );
        assert_eq!(
            SinkFailure::Unsupported {
                detail: "new variant".into()
            }
            .to_string(),
            "event not encodable: new variant"
        );
        assert_eq!(
            SinkFailure::Send {
                detail: "queue full".into()
            }
            .to_string(),
            "send failed: queue full"
        );
    }
}
