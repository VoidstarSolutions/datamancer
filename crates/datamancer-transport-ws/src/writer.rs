//! The single-writer socket task: drains the outbound frame channel and writes
//! each frame as a WebSocket text message. One writer per connection means
//! event frames and control replies (both enqueued as strings) never interleave
//! mid-frame and their order is deterministic.

use datamancer_core::STALL_LIMIT;
use futures::{Sink, SinkExt as _};
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

/// How [`run_writer`] ended. The writer logs nothing itself: its caller,
/// which knows the connection, tells the end.
///
/// Each variant tells how the writer ended. After a drain of the channel
/// that did not stall, the writer tries the closing handshake within
/// [`STALL_LIMIT`]. A close that waits past the limit after every frame was
/// sent makes the end [`Stalled`](Self::Stalled): the peer stopped reading.
/// A close that fails changes nothing: after a full drain it is
/// most often a peer that closed first.
#[must_use = "how the writer ended is its only report"]
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriterEnd {
    /// The channel closed (every sender dropped) and every frame in it was
    /// sent.
    Drained,
    /// A socket send failed: the peer or its connection is gone.
    SendFailed,
    /// A send, or the closing handshake after every frame was sent, waited
    /// past [`STALL_LIMIT`]: the peer stopped reading but kept its
    /// connection open.
    Stalled,
}

/// Drain `rx`, sending each string as `Message::Text` on `write`, until the
/// channel closes (all senders dropped), a socket send fails, or a send or the
/// closing handshake waits past [`STALL_LIMIT`]; returns which, as a
/// [`WriterEnd`]. The writer's end drops `rx`, so a caller that watches its
/// sender's `closed()` learns of it at once. Generic over the sink so it is
/// unit-testable without a real socket.
pub async fn run_writer<S>(mut rx: Receiver<String>, mut write: S) -> WriterEnd
where
    S: Sink<Message> + Unpin,
{
    let mut end = WriterEnd::Drained;
    while let Some(text) = rx.recv().await {
        match timeout(STALL_LIMIT, write.send(Message::Text(text.into()))).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                end = WriterEnd::SendFailed;
                break;
            }
            Err(_) => return WriterEnd::Stalled,
        }
    }
    match timeout(STALL_LIMIT, write.close()).await {
        Err(_) if end == WriterEnd::Drained => WriterEnd::Stalled,
        _ => end,
    }
}

#[cfg(test)]
mod tests {
    use super::{WriterEnd, run_writer};
    use futures::StreamExt as _;
    use tokio_tungstenite::tungstenite::Message;

    /// A socket whose peer has stopped reading: it takes one frame and never
    /// gets it out.
    fn never_flushes() -> impl futures::Sink<Message, Error = std::io::Error> + Unpin {
        futures::sink::unfold((), |(), _: Message| std::future::pending())
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_whose_peer_stopped_reading_ends_at_the_stall_limit() {
        let limit = datamancer_core::STALL_LIMIT;
        let (tx, rx) = tokio::sync::mpsc::channel::<String>(4);
        tx.send("stuck".to_string()).await.unwrap();
        let writer = tokio::spawn(run_writer(rx, never_flushes()));
        let just_under = limit
            .checked_sub(std::time::Duration::from_millis(1))
            .expect("the limit is over 1 ms");
        tokio::time::sleep(just_under).await;
        assert!(!writer.is_finished(), "ended before the stall limit");
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        assert!(writer.is_finished(), "still writing past the stall limit");
        assert!(tx.is_closed(), "its channel outlived the writer");
        assert_eq!(writer.await.expect("the writer"), WriterEnd::Stalled);
    }

    /// A socket that takes every frame, noting each, and answers the closing
    /// handshake with `close`.
    struct ScriptedClose {
        taken: std::sync::Arc<std::sync::Mutex<Vec<Message>>>,
        close: fn() -> std::task::Poll<std::io::Result<()>>,
    }

    impl futures::Sink<Message> for ScriptedClose {
        type Error = std::io::Error;

        fn poll_ready(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn start_send(self: std::pin::Pin<&mut Self>, item: Message) -> Result<(), Self::Error> {
            self.taken.lock().expect("lock").push(item);
            Ok(())
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_close(
            self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            (self.close)()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_whose_peer_never_takes_the_close_ends_at_the_stall_limit() {
        let limit = datamancer_core::STALL_LIMIT;
        let taken = std::sync::Arc::default();
        let (tx, rx) = tokio::sync::mpsc::channel::<String>(4);
        tx.send("last".to_string()).await.unwrap();
        drop(tx);
        let never_closes = ScriptedClose {
            taken: std::sync::Arc::clone(&taken),
            close: || std::task::Poll::Pending,
        };
        let writer = tokio::spawn(run_writer(rx, never_closes));
        let just_under = limit
            .checked_sub(std::time::Duration::from_millis(1))
            .expect("the limit is over 1 ms");
        tokio::time::sleep(just_under).await;
        assert!(
            !writer.is_finished(),
            "gave up on the close before the limit"
        );
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        assert!(writer.is_finished(), "still closing past the stall limit");
        assert_eq!(writer.await.expect("the writer"), WriterEnd::Stalled);
        assert_eq!(
            *taken.lock().expect("lock"),
            [Message::Text("last".to_string().into())]
        );
    }

    /// A failed close after a full drain leaves the end a drain.
    #[tokio::test]
    async fn a_failed_close_after_a_full_drain_is_still_drained() {
        let (tx, rx) = tokio::sync::mpsc::channel::<String>(4);
        tx.send("last".to_string()).await.unwrap();
        drop(tx);
        // As a socket whose peer closed first does.
        let close_fails = ScriptedClose {
            taken: std::sync::Arc::default(),
            close: || std::task::Poll::Ready(Err(std::io::Error::other("already closed"))),
        };
        assert_eq!(run_writer(rx, close_fails).await, WriterEnd::Drained);
    }

    #[tokio::test]
    async fn writer_wraps_strings_as_text_and_stops_on_close() {
        // A futures mpsc as the "sink" side; collect what the writer sends.
        let (sink_tx, sink_rx) = futures::channel::mpsc::unbounded::<Message>();
        let (tx, rx) = tokio::sync::mpsc::channel::<String>(4);

        tx.send("hello".to_string()).await.unwrap();
        tx.send("world".to_string()).await.unwrap();
        drop(tx); // closes the channel -> writer returns

        assert_eq!(run_writer(rx, sink_tx).await, WriterEnd::Drained);

        let got: Vec<Message> = sink_rx.collect().await;
        assert_eq!(
            got,
            vec![
                Message::Text("hello".to_string().into()),
                Message::Text("world".to_string().into()),
            ]
        );
    }

    #[tokio::test]
    async fn a_writer_whose_send_fails_says_so_and_closes_its_channel() {
        let fails = futures::sink::unfold((), |(), _: Message| async {
            Err::<(), _>(std::io::Error::other("connection reset"))
        });
        let (tx, rx) = tokio::sync::mpsc::channel::<String>(4);
        tx.send("lost".to_string()).await.unwrap();
        assert_eq!(run_writer(rx, Box::pin(fails)).await, WriterEnd::SendFailed);
        assert!(tx.is_closed(), "its channel outlived the writer");
    }
}
