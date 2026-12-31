//! The single-writer socket task: drains the outbound frame channel and writes
//! each frame as a WebSocket text message. One writer per connection means
//! event frames and control replies (both enqueued as strings) never interleave
//! mid-frame and their order is deterministic.

use datamancer_core::STALL_LIMIT;
use futures::{Sink, SinkExt as _};
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::time::{Instant, MissedTickBehavior, interval_at, timeout};
use tokio_tungstenite::tungstenite::protocol::frame::Frame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::{Data, OpCode};
use tokio_tungstenite::tungstenite::{Bytes, Message};

use crate::wire::MAX_LINE;

/// The longest [`run_writer`] goes without sending a WebSocket ping, unless a
/// frame takes longer to send. No more than 64 KiB of text goes between two
/// either, so that a peer with a backlog on its way to it keeps meeting them. A peer that
/// reads answers each with a pong, as every WebSocket library does by itself, so
/// a connection nothing comes on for much longer than this has lost its peer.
pub const PING_EVERY: std::time::Duration = std::time::Duration::from_secs(10);

/// The most text in one frame, in bytes, and the most sent between two pings
/// whatever the time.
const PIECE: usize = 64 * 1024;

/// The two ends of a connection's outbound channel: what is put in the first,
/// a line each, [`run_writer`] sends from the second. It holds `depth` lines, and
/// whoever puts one in waits for room.
///
/// # Panics
///
/// When `depth` is zero.
#[must_use]
pub fn outbound(depth: usize) -> (Outbound, OutboundLines) {
    let (tx, rx) = mpsc::channel(depth);
    (Outbound { tx }, OutboundLines { rx })
}

/// Where a connection's lines are put: its events by a
/// [`WsDataSink`](crate::WsDataSink), and any other by the
/// [`sender`](Self::sender). Only a [`run_writer`] takes them out, which ends
/// when the peer stops reading: once it runs, a wait for room here ends. Every
/// clone of this, and of its sender, keeps the channel open.
#[derive(Debug, Clone)]
pub struct Outbound {
    tx: Sender<String>,
}

impl Outbound {
    /// The channel's sender, for lines that are not events. Its `closed()` tells
    /// that the writer has ended.
    #[must_use]
    pub fn sender(&self) -> &Sender<String> {
        &self.tx
    }
}

/// The lines put in an [`Outbound`], for [`run_writer`] alone to take out.
/// Dropped, it fails every line put in from then on.
#[derive(Debug)]
pub struct OutboundLines {
    pub(crate) rx: Receiver<String>,
}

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
    /// A string was longer than [`MAX_LINE`]. Nothing of it is sent, nor of
    /// those after it.
    LineTooLong {
        /// Its length, in bytes.
        length: usize,
    },
    /// A send, or the closing handshake after every frame was sent, waited
    /// past [`STALL_LIMIT`]: the peer stopped reading but kept its
    /// connection open.
    Stalled,
}

/// Drain `lines`, sending each string as one text message on `write`, in frames of
/// at most 64 KiB, and an empty ping between them as [`PING_EVERY`] says, until
/// the channel closes (all senders dropped), a string is longer than
/// [`MAX_LINE`], a socket send fails, or a send or the closing handshake waits
/// past [`STALL_LIMIT`]; returns which, as a [`WriterEnd`]. The writer's end
/// drops `lines`, so a caller that watches its sender's `closed()` learns of it at
/// once. Generic over the sink so it is unit-testable without a real socket.
pub async fn run_writer<S>(lines: OutboundLines, mut write: S) -> WriterEnd
where
    S: Sink<Message> + Unpin,
{
    let mut rx = lines.rx;
    let mut pings = interval_at(Instant::now() + PING_EVERY, PING_EVERY);
    pings.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut since_ping = 0;
    let mut line = Line::default();
    let mut held = None;
    let end = loop {
        // A ping due goes first, or a stream that never pauses would hold it.
        let message = tokio::select! {
            biased;
            _ = pings.tick() => {
                since_ping = 0;
                Message::Ping(Vec::new().into())
            }
            piece = next_or_held(&mut held, &mut line, &mut rx) => match piece {
                Ok(piece) if since_ping > 0 && since_ping + piece.len() > PIECE => {
                    held = Some(piece);
                    since_ping = 0;
                    pings.reset();
                    Message::Ping(Vec::new().into())
                }
                Ok(piece) => {
                    since_ping += piece.len();
                    piece
                }
                Err(end) => break end,
            },
        };
        match timeout(STALL_LIMIT, write.send(message)).await {
            Ok(Ok(())) => {}
            Ok(Err(_)) => break WriterEnd::SendFailed,
            Err(_) => return WriterEnd::Stalled,
        }
    };
    match timeout(STALL_LIMIT, write.close()).await {
        Err(_) if end == WriterEnd::Drained => WriterEnd::Stalled,
        _ => end,
    }
}

/// The piece `held` back for a ping to go first, or the next of `line`. Cancelled,
/// it loses nothing.
async fn next_or_held(
    held: &mut Option<Message>,
    line: &mut Line,
    rx: &mut Receiver<String>,
) -> Result<Message, WriterEnd> {
    match held.take() {
        Some(piece) => Ok(piece),
        None => line.next_piece(rx).await,
    }
}

/// What is left to send of a line longer than a [`PIECE`].
#[derive(Default)]
struct Line {
    rest: Bytes,
}

impl Line {
    /// The next frame to send: of this line, or of the next on `rx` once it is
    /// all sent. The error is the writer's end: `rx` is closed, or its next line
    /// is over [`MAX_LINE`]. Cancelled, it loses nothing.
    async fn next_piece(&mut self, rx: &mut Receiver<String>) -> Result<Message, WriterEnd> {
        let kind = if self.rest.is_empty() {
            let text = rx.recv().await.ok_or(WriterEnd::Drained)?;
            if text.len() <= PIECE {
                return Ok(Message::Text(text.into()));
            }
            if text.len() > MAX_LINE {
                return Err(WriterEnd::LineTooLong { length: text.len() });
            }
            self.rest = text.into();
            Data::Text
        } else {
            Data::Continue
        };
        let piece = self.rest.split_to(self.rest.len().min(PIECE));
        let last = self.rest.is_empty();
        let frame = Frame::message(piece, OpCode::Data(kind), last);
        Ok(Message::Frame(frame))
    }
}

#[cfg(test)]
mod tests {
    use super::{WriterEnd, outbound, run_writer};
    use futures::StreamExt as _;
    use tokio_tungstenite::tungstenite::Message;

    /// A channel of `depth` lines, by its sender and its end for the writer.
    fn lines(depth: usize) -> (tokio::sync::mpsc::Sender<String>, super::OutboundLines) {
        let (out, lines) = outbound(depth);
        (out.tx, lines)
    }

    /// A socket whose peer has stopped reading: it takes one frame and never
    /// gets it out.
    fn never_flushes() -> impl futures::Sink<Message, Error = std::io::Error> + Unpin {
        futures::sink::unfold((), |(), _: Message| std::future::pending())
    }

    #[tokio::test(start_paused = true)]
    async fn a_writer_whose_peer_stopped_reading_ends_at_the_stall_limit() {
        let limit = datamancer_core::STALL_LIMIT;
        let (tx, lines) = lines(4);
        tx.send("stuck".to_string()).await.unwrap();
        let writer = tokio::spawn(run_writer(lines, never_flushes()));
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
        let (tx, lines) = lines(4);
        tx.send("last".to_string()).await.unwrap();
        drop(tx);
        let never_closes = ScriptedClose {
            taken: std::sync::Arc::clone(&taken),
            close: || std::task::Poll::Pending,
        };
        let writer = tokio::spawn(run_writer(lines, never_closes));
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
        let (tx, lines) = lines(4);
        tx.send("last".to_string()).await.unwrap();
        drop(tx);
        // As a socket whose peer closed first does.
        let close_fails = ScriptedClose {
            taken: std::sync::Arc::default(),
            close: || std::task::Poll::Ready(Err(std::io::Error::other("already closed"))),
        };
        assert_eq!(run_writer(lines, close_fails).await, WriterEnd::Drained);
    }

    #[tokio::test]
    async fn writer_wraps_strings_as_text_and_stops_on_close() {
        // A futures mpsc as the "sink" side; collect what the writer sends.
        let (sink_tx, sink_rx) = futures::channel::mpsc::unbounded::<Message>();
        let (tx, lines) = lines(4);

        tx.send("hello".to_string()).await.unwrap();
        tx.send("world".to_string()).await.unwrap();
        drop(tx); // closes the channel -> writer returns

        assert_eq!(run_writer(lines, sink_tx).await, WriterEnd::Drained);

        let got: Vec<Message> = sink_rx.collect().await;
        assert_eq!(
            got,
            vec![
                Message::Text("hello".to_string().into()),
                Message::Text("world".to_string().into()),
            ]
        );
    }

    /// Pings go out on time with nothing to send, and between the frames of a
    /// stream that never pauses.
    #[tokio::test(start_paused = true)]
    async fn a_writer_pings_whether_or_not_it_has_frames_to_send() {
        for busy in [false, true] {
            let taken = std::sync::Arc::default();
            let socket = ScriptedClose {
                taken: std::sync::Arc::clone(&taken),
                close: || std::task::Poll::Ready(Ok(())),
            };
            let (tx, lines) = lines(4);
            let writer = tokio::spawn(run_writer(lines, socket));
            let until = tokio::time::Instant::now() + super::PING_EVERY * 7 / 2;
            while busy && tokio::time::Instant::now() < until {
                tx.send("event".to_string()).await.unwrap();
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            tokio::time::sleep_until(until).await;
            drop(tx);
            assert_eq!(writer.await.expect("the writer"), WriterEnd::Drained);
            let taken = taken.lock().expect("lock");
            let pings = taken.iter().filter(|m| matches!(m, Message::Ping(_)));
            assert_eq!(pings.count(), 3, "busy: {busy}");
        }
    }

    /// However fast frames go out, no more than 64 KiB goes between two pings.
    #[tokio::test(start_paused = true)]
    async fn a_writer_pings_within_a_burst() {
        let taken = std::sync::Arc::default();
        let socket = ScriptedClose {
            taken: std::sync::Arc::clone(&taken),
            close: || std::task::Poll::Ready(Ok(())),
        };
        let (tx, lines) = lines(4);
        let writer = tokio::spawn(run_writer(lines, socket));
        for _ in 0..200 {
            tx.send("e".repeat(1024)).await.unwrap();
        }
        for _ in 0..3 {
            tx.send("e".repeat(60_000)).await.unwrap();
        }
        drop(tx);
        assert_eq!(writer.await.expect("the writer"), WriterEnd::Drained);
        let taken = taken.lock().expect("lock");
        let runs = taken.split(|m| matches!(m, Message::Ping(_)));
        let runs: Vec<_> = runs.map(<[Message]>::len).collect();
        assert_eq!(runs, [64, 64, 64, 8, 1, 1, 1]);
    }

    /// A long line goes out in pieces with a ping between any two, and is one message
    /// to its reader, wherever the cuts fall in its text.
    #[tokio::test]
    async fn a_long_line_is_one_message_in_pieces() {
        use tokio_tungstenite::WebSocketStream;
        use tokio_tungstenite::tungstenite::protocol::Role;

        let (ours, theirs) = tokio::io::duplex(1024);
        let ours = WebSocketStream::from_raw_socket(ours, Role::Server, None).await;
        let mut peer = WebSocketStream::from_raw_socket(theirs, Role::Client, None).await;
        let (write, _read) = ours.split();
        let (tx, lines) = lines(4);
        // Three bytes each, which 64 KiB is no multiple of.
        let long = "\u{20ac}".repeat(50_000);
        for line in ["before", &long, "after"] {
            tx.send(line.to_string()).await.unwrap();
        }
        let writer = tokio::spawn(run_writer(lines, write));
        let mut got = Vec::new();
        for _ in 0..6 {
            got.push(peer.next().await.expect("a message").expect("read"));
        }
        let ping = Message::Ping(Vec::new().into());
        let [before, long, after] = ["before", &long, "after"].map(Message::text);
        assert_eq!(got, [before, ping.clone(), ping.clone(), ping, long, after]);
        writer.abort();
    }

    #[tokio::test]
    async fn a_line_over_the_limit_is_not_sent() {
        let (sink_tx, sink_rx) = futures::channel::mpsc::unbounded::<Message>();
        let (tx, lines) = lines(4);
        tx.send("x".repeat(super::MAX_LINE + 1)).await.unwrap();
        let length = super::MAX_LINE + 1;
        assert_eq!(
            run_writer(lines, sink_tx).await,
            WriterEnd::LineTooLong { length }
        );
        assert_eq!(sink_rx.collect::<Vec<_>>().await, []);
    }

    #[tokio::test]
    async fn a_writer_whose_send_fails_says_so_and_closes_its_channel() {
        let fails = futures::sink::unfold((), |(), _: Message| async {
            Err::<(), _>(std::io::Error::other("connection reset"))
        });
        let (tx, lines) = lines(4);
        tx.send("lost".to_string()).await.unwrap();
        assert_eq!(
            run_writer(lines, Box::pin(fails)).await,
            WriterEnd::SendFailed
        );
        assert!(tx.is_closed(), "its channel outlived the writer");
    }
}
