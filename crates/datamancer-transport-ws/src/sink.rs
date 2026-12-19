//! The channel-backed WS data-plane sink (`impl EventSink`).
//!
//! `publish` serializes the event to a JSON frame and sends it into a bounded
//! channel drained by [`run_writer`](crate::run_writer), waiting up to 30 s
//! for room, so a replay runs at the speed the remote consumer reads. A
//! channel still full after that (a remote consumer that stopped reading)
//! yields `PublishOutcome::Rejected`, handing the event back — the pump
//! then stops and the connection is torn down. A channel whose writer is gone
//! yields `PublishOutcome::Failed` at once, and the pump stops the same way.
//! A consumer that keeps reading
//! but falls behind stays connected, and its loss arrives upstream as a `Gap`.
//! Nothing is silently dropped.

use async_trait::async_trait;
use datamancer_core::{EventSink, MarketEvent, PublishOutcome, Result as CoreResult};
use std::time::Duration;
use tokio::sync::mpsc::Sender;
use tokio::sync::mpsc::error::SendTimeoutError;

use crate::wire::to_wire;

/// How long `publish` waits for room in the outbound channel: the library's
/// own limit on a consumer that takes nothing.
const PUBLISH_WAIT: Duration = datamancer_core::REPLAY_STALL_LIMIT;

/// Per-connection WebSocket data-plane sink. Serializes events to JSON frames
/// and enqueues them for the connection's single writer task.
pub struct WsDataSink {
    tx: Sender<String>,
}

impl WsDataSink {
    /// Build a sink over the outbound frame channel.
    #[must_use]
    pub fn new(tx: Sender<String>) -> Self {
        Self { tx }
    }
}

#[async_trait]
impl EventSink for WsDataSink {
    async fn publish(&self, ev: MarketEvent) -> PublishOutcome {
        let Some(frame) = to_wire(&ev) else {
            // `to_wire` returns `None` for intentionally-suppressed
            // connection-scoped controls (legitimately "delivered") and for
            // unknown future non-`Control` data variants (must be surfaced).
            if matches!(ev, MarketEvent::Control(_)) {
                return PublishOutcome::Delivered;
            }
            return PublishOutcome::Failed {
                event: ev,
                error: datamancer_core::Error::Io(std::io::Error::other(
                    "event variant not encodable by this transport build",
                )),
            };
        };
        let json = match serde_json::to_string(&frame) {
            Ok(json) => json,
            Err(e) => {
                return PublishOutcome::Failed {
                    event: ev,
                    error: datamancer_core::Error::Io(std::io::Error::other(e)),
                };
            }
        };
        match self.tx.send_timeout(json, PUBLISH_WAIT).await {
            Ok(()) => PublishOutcome::Delivered,
            // Still full after the wait: a consumer that stopped reading.
            Err(SendTimeoutError::Timeout(_)) => PublishOutcome::Rejected(ev),
            // The writer task is gone: the socket will never take it.
            Err(SendTimeoutError::Closed(_)) => PublishOutcome::Failed {
                event: ev,
                error: datamancer_core::Error::Io(std::io::Error::other(
                    "the connection's writer is gone",
                )),
            },
        }
    }

    async fn flush(&self) -> CoreResult<()> {
        // No application-side buffer beyond the channel; the writer task drains
        // it. Nothing to force here.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::WsDataSink;
    use datamancer_core::{
        Control, ControlKind, EventSink, Instrument, MarketEvent, Price, ProviderId,
        PublishOutcome, Quantity, Seq, Timestamp, Trade,
    };
    use std::time::Duration;

    fn trade() -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("alpaca"), "BTC/USD"),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(2),
            seq: Seq(1),
            price: Price(42),
            size: Quantity::from_raw(7),
        })
    }

    #[tokio::test]
    async fn publish_delivers_json_into_channel() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(4);
        let sink = WsDataSink::new(tx);
        assert!(matches!(
            sink.publish(trade()).await,
            PublishOutcome::Delivered
        ));
        let line = rx.recv().await.expect("frame");
        assert!(line.contains("\"type\":\"trade\""));
        assert!(line.contains("\"price\":42"));
    }

    #[tokio::test(start_paused = true)]
    async fn publish_waits_for_a_reader_within_the_limit() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(1);
        let sink = WsDataSink::new(tx);
        sink.publish(trade()).await;
        let reader = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(29)).await;
            rx.recv().await;
            rx
        });
        assert!(matches!(
            sink.publish(trade()).await,
            PublishOutcome::Delivered
        ));
        drop(reader.await);
    }

    #[tokio::test(start_paused = true)]
    async fn full_channel_rejects_and_hands_event_back() {
        // Capacity 1, no reader draining: second publish waits, then gives up.
        let (tx, _rx) = tokio::sync::mpsc::channel::<String>(1);
        let sink = WsDataSink::new(tx);
        assert!(matches!(
            sink.publish(trade()).await,
            PublishOutcome::Delivered
        ));
        let started = tokio::time::Instant::now();
        match sink.publish(trade()).await {
            PublishOutcome::Rejected(MarketEvent::Trade(t)) => assert_eq!(t.price, Price(42)),
            other => panic!("expected Rejected, got {other:?}"),
        }
        assert_eq!(started.elapsed(), Duration::from_secs(30));
    }

    /// A channel whose writer is gone fails the publish at once: the socket
    /// will never take the event.
    #[tokio::test(start_paused = true)]
    async fn a_closed_channel_fails_and_hands_event_back() {
        let (tx, rx) = tokio::sync::mpsc::channel::<String>(1);
        drop(rx);
        let sink = WsDataSink::new(tx);
        let started = tokio::time::Instant::now();
        match sink.publish(trade()).await {
            PublishOutcome::Failed {
                event: MarketEvent::Trade(t),
                ..
            } => assert_eq!(t.price, Price(42)),
            other => panic!("expected Failed, got {other:?}"),
        }
        assert_eq!(started.elapsed(), Duration::ZERO, "no wait for room");
    }

    #[tokio::test]
    async fn a_provider_error_is_suppressed_but_delivered() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<String>(4);
        let sink = WsDataSink::new(tx);
        let ev = MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::fanout_error(ProviderId::from_static("alpaca"), "boom"),
        });
        // Suppressed frames are acked as Delivered but put nothing on the wire.
        assert!(matches!(sink.publish(ev).await, PublishOutcome::Delivered));
        assert!(
            rx.try_recv().is_err(),
            "no frame emitted for suppressed control"
        );
    }
}
