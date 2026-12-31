//! The channel-backed WS data-plane sink (`impl EventSink`).
//!
//! `publish` serializes the event to a JSON frame and sends it into a bounded
//! channel drained by [`run_writer`](crate::run_writer), waiting for room, so a
//! replay runs at the speed the remote consumer reads. The writer keeps the
//! "Stall limit" of [`EventSink::publish`]: it ends once a remote consumer has
//! stopped reading that long, and a channel whose writer is gone yields
//! [`SinkFailure::Closed`] at once, the event handed back. This sink never
//! returns `PublishOutcome::Rejected`: it has nothing to refuse for now and
//! take later. A consumer that keeps reading but falls behind stays connected,
//! and its loss arrives upstream as a `Gap`. Nothing is silently dropped.
//!
//! `flush` is always `Ok`: the writer task drains the channel, so the sink has
//! nothing to force.

use crate::Outbound;
use crate::wire::to_wire;
use async_trait::async_trait;
use datamancer_core::{EventSink, MarketEvent, PublishOutcome, Result as CoreResult, SinkFailure};

/// Per-connection WebSocket data-plane sink. Serializes events to JSON frames
/// and enqueues them for the connection's single writer task.
///
/// A publish waits for room in the channel for as long as that writer runs, and
/// sets no limit of its own: only the writer sees how much of a long line the
/// consumer has taken. The writer ends when the consumer stops reading. A publish
/// then fails as [`SinkFailure::Closed`], and that the consumer stalled is told by
/// the writer's [`WriterEnd`](crate::WriterEnd).
pub struct WsDataSink {
    out: Outbound,
}

impl WsDataSink {
    /// A sink that puts its frames in `out`.
    #[must_use]
    pub fn new(out: Outbound) -> Self {
        Self { out }
    }
}

#[async_trait]
impl EventSink for WsDataSink {
    async fn publish(&self, ev: MarketEvent) -> PublishOutcome {
        let Some(frame) = to_wire(&ev) else {
            // Every control has a frame, so `None` is a data variant newer
            // than this transport build: surfaced, never acked.
            return failed(
                ev,
                SinkFailure::Unsupported {
                    detail: "event variant newer than this transport build".into(),
                },
            );
        };
        let json = match serde_json::to_string(&frame) {
            Ok(json) => json,
            Err(e) => {
                return failed(
                    ev,
                    SinkFailure::Unsupported {
                        detail: e.to_string(),
                    },
                );
            }
        };
        match self.out.sender().send(json).await {
            Ok(()) => PublishOutcome::Delivered,
            // The writer task is gone: the socket will never take it.
            Err(_) => failed(ev, SinkFailure::Closed),
        }
    }

    async fn flush(&self) -> CoreResult<()> {
        // No application-side buffer beyond the channel; the writer task drains
        // it. Nothing to force here.
        Ok(())
    }
}

/// `event` handed back as failed, for `cause`.
fn failed(event: MarketEvent, cause: SinkFailure) -> PublishOutcome {
    PublishOutcome::Failed { event, cause }
}

#[cfg(test)]
mod tests {
    use super::WsDataSink;
    use crate::{outbound, run_writer};
    use datamancer_core::{
        EventSink, Instrument, MarketEvent, Price, ProviderId, PublishOutcome, Quantity, Seq,
        SinkFailure, Timestamp, Trade,
    };
    use std::time::Duration;
    use tokio_tungstenite::tungstenite::Message;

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
        let (out, mut lines) = outbound(4);
        let sink = WsDataSink::new(out);
        assert!(matches!(
            sink.publish(trade()).await,
            PublishOutcome::Delivered
        ));
        let line = lines.rx.recv().await.expect("frame");
        assert!(line.contains("\"type\":\"trade\""));
        assert!(line.contains("\"price\":42"));
    }

    /// The writer has one event and the channel the next when a third waits.
    #[tokio::test(start_paused = true)]
    async fn a_consumer_that_stopped_reading_fails_the_publish_at_the_stall_limit() {
        let (out, lines) = outbound(1);
        let started = tokio::time::Instant::now();
        tokio::spawn(run_writer(lines, takes_one_each(Duration::MAX)));
        let sink = WsDataSink::new(out);
        for _ in 0..2 {
            let published = sink.publish(trade()).await;
            assert!(matches!(published, PublishOutcome::Delivered));
        }
        match sink.publish(trade()).await {
            PublishOutcome::Failed {
                event: MarketEvent::Trade(t),
                cause: SinkFailure::Closed,
            } => assert_eq!(t.price, Price(42)),
            other => panic!("expected Failed, got {other:?}"),
        }
        assert_eq!(started.elapsed(), datamancer_core::STALL_LIMIT);
    }

    /// A socket whose peer takes `each` over a frame, and no time over a ping.
    fn takes_one_each(
        each: Duration,
    ) -> impl futures::Sink<Message, Error = std::io::Error> + Unpin {
        Box::pin(futures::sink::unfold(
            (),
            move |(), message: Message| async move {
                if !message.is_ping() {
                    tokio::time::sleep(each).await;
                }
                Ok(())
            },
        ))
    }

    /// The writer sends a long line in pieces, and a reader that takes each in
    /// time is not given up on for the time the whole line takes.
    #[tokio::test(start_paused = true)]
    async fn a_publish_waits_out_a_long_line_that_is_being_read() {
        let (out, lines) = outbound(1);
        tokio::spawn(run_writer(lines, takes_one_each(Duration::from_secs(20))));
        out.sender()
            .send("x".repeat(1 << 20))
            .await
            .expect("the writer runs");
        let sink = WsDataSink::new(out);
        for _ in 0..3 {
            let published = sink.publish(trade()).await;
            assert!(matches!(published, PublishOutcome::Delivered));
        }
    }

    /// A channel whose writer is gone fails the publish at once: the socket
    /// will never take the event.
    #[tokio::test(start_paused = true)]
    async fn a_closed_channel_fails_and_hands_event_back() {
        let (out, lines) = outbound(1);
        drop(lines);
        let sink = WsDataSink::new(out);
        let started = tokio::time::Instant::now();
        match sink.publish(trade()).await {
            PublishOutcome::Failed {
                event: MarketEvent::Trade(t),
                cause: SinkFailure::Closed,
            } => assert_eq!(t.price, Price(42)),
            other => panic!("expected Failed, got {other:?}"),
        }
        assert_eq!(started.elapsed(), Duration::ZERO, "no wait for room");
    }
}
