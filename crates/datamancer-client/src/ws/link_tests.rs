//! How a client's link is watched, limited and ended, over a connection in
//! memory whose other end the test holds. The clock is paused, so a wait takes
//! exactly as long as its limit.

use std::pin::{Pin, pin};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use datamancer_core::{Control, ControlKind, LiveScope, MarketEvent, Subscribed, Timestamp};
use datamancer_transport_ws::to_wire;
use futures::{SinkExt as _, StreamExt as _, poll};
use tokio::io::{
    AsyncRead, AsyncReadExt as _, AsyncWrite, AsyncWriteExt as _, DuplexStream, ReadBuf,
};
use tokio::time::{Instant, sleep};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::protocol::Role;
use tokio_tungstenite::tungstenite::{self, Message};

use super::tests::{cfg, raw_server, read_request, reply_text, trade, unseeded_spec, welcome};
use super::{Connection, WsClient, WsClientError, WsEvents, heard_on};
use crate::client::Client as _;
use crate::codes::{Code, Refusal, Verdict};
use crate::error::ClientError;
use crate::health::tests::view;
use crate::link::{LinkEnd, LinkStatus, LinkWatch};
use crate::protocol::control::{Reply, Request, RequestId};
use crate::spec::{SubscriptionSpec, UnsubscribeSpec};

const BEAT: Duration = Duration::from_secs(1);
/// How long the daemon may be silent, by the figures [`welcome`] states.
const SILENCE: Duration = Duration::from_secs(3);
/// How long a call waits, by the same figures.
const CALL: Duration = Duration::from_secs(38);
/// Room enough in the connection for what these tests send.
const ROOMY: usize = 64 * 1024;

/// The daemon's end of a connection, which the test speaks for.
struct Daemon(WebSocketStream<DuplexStream>);

impl Daemon {
    async fn send(&mut self, line: impl Into<String>) {
        self.0
            .send(Message::Text(line.into().into()))
            .await
            .unwrap();
    }

    async fn beat(&mut self) {
        self.0.send(beat()).await.unwrap();
    }

    async fn closing(&mut self) {
        self.send(r#"{"push":"closing"}"#).await;
    }

    async fn event(&mut self, event: &MarketEvent) {
        self.send(serde_json::to_string(&to_wire(event).unwrap()).unwrap())
            .await;
    }

    async fn reply(&mut self, id: RequestId, reply: Reply) {
        self.send(reply_text(id, reply)).await;
    }

    /// The client's next request, which comes at once.
    async fn asked(&mut self) -> (RequestId, Request) {
        let next = tokio::time::timeout(BEAT, self.0.next()).await;
        let Ok(Some(Ok(Message::Text(text)))) = next else {
            panic!("expected a request, got {next:?}")
        };
        read_request(&text)
    }

    /// Check that the client asks nothing for a beat.
    async fn asked_nothing(&mut self) {
        let next = tokio::time::timeout(BEAT, self.0.next()).await;
        assert!(next.is_err(), "{next:?}");
    }

    /// Check that the client lets go of the connection without delay, having
    /// asked nothing more.
    async fn is_let_go(&mut self) {
        while let Some(Ok(message)) = tokio::time::timeout(BEAT, self.0.next())
            .await
            .expect("the client lets go of the connection")
        {
            assert!(message.is_close(), "{message:?}");
        }
    }
}

fn beat() -> Message {
    Message::Text(r#"{"push":"beat"}"#.into())
}

fn session_closing() -> MarketEvent {
    MarketEvent::Control(Control {
        at: Timestamp(1),
        kind: ControlKind::SessionClosing,
    })
}

/// The client's end of a connection over `stream`.
pub(super) async fn ours<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
) -> Connection<impl AsyncRead + AsyncWrite + Unpin> {
    let (stream, heard) = heard_on(stream);
    let ws = WebSocketStream::from_raw_socket(stream, Role::Client, None).await;
    Connection { ws, heard }
}

/// The two ends of a connection that holds `room` bytes each way.
async fn connection(
    room: usize,
) -> (
    Connection<impl AsyncRead + AsyncWrite + Unpin + Send + 'static>,
    Daemon,
) {
    let (stream, theirs) = tokio::io::duplex(room);
    let ours = ours(stream).await;
    let theirs = WebSocketStream::from_raw_socket(theirs, Role::Server, None).await;
    (ours, Daemon(theirs))
}

/// The client of `ours`, whose `hello` the daemon accepts.
async fn opened<S>(ours: Connection<S>, daemon: &mut Daemon) -> (WsClient, WsEvents)
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (connected, ()) = tokio::join!(WsClient::over(ours, "test".to_string(), 64), async {
        let (id, _) = daemon.asked().await;
        daemon.reply(id, welcome(crate::VERSION)).await;
    });
    connected.expect("connect")
}

async fn session_with(room: usize) -> (WsClient, WsEvents, Daemon) {
    let (ours, mut daemon) = connection(room).await;
    let (client, events) = opened(ours, &mut daemon).await;
    (client, events, daemon)
}

async fn session() -> (WsClient, WsEvents, Daemon) {
    session_with(ROOMY).await
}

/// Let the client's tasks do what they can now.
async fn settle() {
    sleep(Duration::from_millis(1)).await;
}

/// Check that a wait begun at `from` lasted for `limit`.
#[track_caller]
fn assert_lasted(from: Instant, limit: Duration) {
    let took = from.elapsed();
    assert!(took >= limit && took < limit + BEAT, "{took:?}");
}

/// Await `call` while the daemon beats, and check that it times out at its
/// limit.
async fn times_out<T: std::fmt::Debug>(
    daemon: &mut Daemon,
    call: impl Future<Output = Result<T, ClientError<WsClientError>>>,
) {
    let from = Instant::now();
    let outcome = tokio::select! {
        outcome = call => outcome,
        () = async { loop { sleep(BEAT).await; daemon.beat().await; } } => unreachable!(),
    };
    assert!(matches!(outcome, Err(ClientError::TimedOut)), "{outcome:?}");
    assert_lasted(from, CALL);
}

#[tokio::test(start_paused = true)]
async fn three_silent_beats_report_unresponsive_and_a_frame_reports_up() {
    let (client, _events, mut daemon) = session().await;
    let mut watch = client.link();
    assert_eq!(watch.heartbeat(), BEAT);
    let from = Instant::now();
    assert_eq!(watch.changed().await, Some(LinkStatus::Unresponsive));
    assert_lasted(from, SILENCE);
    // It ends nothing.
    sleep(CALL * 2).await;
    assert_eq!(watch.status(), LinkStatus::Unresponsive);
    daemon.beat().await;
    assert_eq!(watch.changed().await, Some(LinkStatus::Up));
    let from = Instant::now();
    assert_eq!(watch.changed().await, Some(LinkStatus::Unresponsive));
    assert_lasted(from, SILENCE);
}

#[tokio::test(start_paused = true)]
async fn an_event_frame_counts_as_a_beat() {
    let (client, _events, mut daemon) = session().await;
    let mut watch = client.link();
    let frames = [
        Message::Text(
            serde_json::to_string(&to_wire(&trade()).unwrap())
                .unwrap()
                .into(),
        ),
        Message::Ping(Vec::new().into()),
        Message::Pong(Vec::new().into()),
        Message::Text(r#"{"type":"of_a_later_daemon"}"#.into()),
    ];
    for frame in frames.iter().cycle().take(12) {
        let status = tokio::time::timeout(BEAT * 5 / 2, watch.changed()).await;
        assert!(status.is_err(), "{status:?}");
        daemon.0.send(frame.clone()).await.unwrap();
    }
    assert_eq!(watch.changed().await, Some(LinkStatus::Unresponsive));
}

/// A frame whose bytes take longer to come than the daemon may be silent, as
/// a piece of a long line does on a slow connection.
#[tokio::test(start_paused = true)]
async fn a_frame_that_comes_slowly_is_not_silence() {
    let (client, mut events, mut daemon) = session().await;
    let event = trade();
    let text = serde_json::to_string(&to_wire(&event).unwrap()).unwrap();
    let frame = unmasked(&text);
    let (first, rest) = frame.split_at(frame.len() / 2);
    let (second, last) = rest.split_at(rest.len() / 2);
    assert_no_change(&mut client.link(), async {
        for part in [first, second, last] {
            daemon.0.get_mut().write_all(part).await.unwrap();
            sleep(BEAT * 2).await;
        }
    })
    .await;
    assert_eq!(events.next().await, Some(event));
}

#[tokio::test(start_paused = true)]
async fn the_first_byte_after_a_silence_reports_up() {
    let (client, _events, mut daemon) = session().await;
    let mut watch = client.link();
    assert_eq!(watch.changed().await, Some(LinkStatus::Unresponsive));
    let frame = unmasked(r#"{"push":"beat"}"#);
    daemon.0.get_mut().write_all(&frame[..1]).await.unwrap();
    let status = tokio::time::timeout(BEAT, watch.changed()).await;
    assert_eq!(status, Ok(Some(LinkStatus::Up)));
}

/// The bytes of `text` as a daemon's text frame.
fn unmasked(text: &str) -> Vec<u8> {
    let length = u16::try_from(text.len()).unwrap().to_be_bytes();
    [&[0x81, 126], &length[..], text.as_bytes()].concat()
}

/// Whether it has been woken.
#[derive(Default)]
struct Woken(AtomicBool);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// Check that `watch` is told of no change, one undone at once included, while
/// `meanwhile` runs.
async fn assert_no_change(watch: &mut LinkWatch, meanwhile: impl Future<Output = ()>) {
    let woken = Arc::new(Woken::default());
    let mut changed = pin!(watch.changed());
    let waker = Arc::clone(&woken).into();
    let polled = changed.as_mut().poll(&mut Context::from_waker(&waker));
    assert!(polled.is_pending(), "{polled:?}");
    meanwhile.await;
    assert!(!woken.0.load(Ordering::Relaxed), "the status changed");
}

/// The clock passes the limit with a frame waiting to be read.
#[tokio::test(start_paused = true)]
async fn a_frame_received_in_time_counts_though_it_is_read_late() {
    let (client, _events, mut daemon) = session().await;
    assert_no_change(&mut client.link(), async {
        daemon.beat().await;
        tokio::time::advance(CALL).await;
        settle().await;
    })
    .await;
}

/// A stream that, once `is_late`, does not wake its reader for what arrives, and
/// has a read say first that there is nothing yet: a socket the runtime has not
/// looked at, or whose lock another task holds.
struct Hesitant {
    stream: DuplexStream,
    is_late: Arc<AtomicBool>,
    is_asked: bool,
}

impl AsyncRead for Hesitant {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if !self.is_late.load(Ordering::Relaxed) {
            return Pin::new(&mut self.stream).poll_read(cx, buf);
        }
        self.is_asked = !self.is_asked;
        if self.is_asked {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        Pin::new(&mut self.stream).poll_read(&mut Context::from_waker(Waker::noop()), buf)
    }
}

impl AsyncWrite for Hesitant {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

/// A session whose client reads a [`Hesitant`] stream, which is late from here.
async fn hesitant_session() -> (WsClient, WsEvents, Daemon) {
    let (stream, theirs) = tokio::io::duplex(ROOMY);
    let is_late = Arc::new(AtomicBool::new(false));
    let ours = Hesitant {
        stream,
        is_late: Arc::clone(&is_late),
        is_asked: false,
    };
    let ours = self::ours(ours).await;
    let mut daemon = Daemon(WebSocketStream::from_raw_socket(theirs, Role::Server, None).await);
    let (client, events) = opened(ours, &mut daemon).await;
    is_late.store(true, Ordering::Relaxed);
    (client, events, daemon)
}

/// Nor does a read that is not ready at once, though a frame waits, stand for
/// silence.
#[tokio::test(start_paused = true)]
async fn a_frame_received_in_time_counts_though_the_read_is_not_ready_at_once() {
    let (client, _events, mut daemon) = hesitant_session().await;
    daemon.beat().await;
    assert_no_change(&mut client.link(), async {
        settle().await;
        daemon.beat().await;
        sleep(SILENCE + BEAT).await;
    })
    .await;
}

/// The reader's task can come to ask only once the limit is past.
#[tokio::test(start_paused = true)]
async fn a_byte_received_in_time_counts_though_the_silence_is_asked_for_late() {
    let (mut received, mut heard) = heard_on(&b"x"[..]);
    sleep(SILENCE * 2).await;
    let mut silent = pin!(heard.silent_for(SILENCE));
    assert!(poll!(silent.as_mut()).is_pending());
    received.read_u8().await.unwrap();
    let judged = tokio::time::timeout(BEAT, silent).await;
    assert!(judged.is_err(), "a byte was there to be read");
}

#[tokio::test(start_paused = true)]
async fn a_ws_call_times_out_after_the_bound_and_three_beats() {
    let (client, _events, mut daemon) = session().await;
    times_out(&mut daemon, client.snapshot()).await;
    let (late, _) = daemon.asked().await;
    assert_eq!(client.link().status(), LinkStatus::Up);

    // The late reply is nobody's: the next call has its own.
    daemon.reply(late, Reply::ok()).await;
    let spec: UnsubscribeSpec = unseeded_spec().into();
    let (answered, ()) = tokio::join!(client.unsubscribe(&spec), async {
        let (id, _) = daemon.asked().await;
        daemon.reply(id, Reply::ok()).await;
    });
    answered.expect("unsubscribed");
}

/// A pair that a timed-out subscribe is told it opened, or may have opened, is
/// given back. One it did not open, or that another caller was told it holds,
/// is not.
#[tokio::test(start_paused = true)]
async fn a_late_acceptance_of_a_timed_out_subscribe_is_unsubscribed() {
    let spec = unseeded_spec();
    let opened = || Reply::from_subscribed(Subscribed::created(LiveScope::unseeded()));
    let refused = || Reply::refused(Refusal::new(Code::Provider, Verdict::Later, "no"));
    for (late, given_back) in [
        (reply_text(RequestId::new(2), opened()), true),
        (r#"{"id":2,"ok":true,"scope":7}"#.to_string(), true),
        (reply_text(RequestId::new(2), refused()), false),
    ] {
        let (client, _events, mut daemon) = session().await;
        times_out(&mut daemon, client.subscribe(&spec)).await;
        daemon.asked().await;
        daemon.send(late.clone()).await;
        if given_back {
            let (_, undo) = daemon.asked().await;
            assert!(matches!(undo, Request::Unsubscribe { .. }), "{undo:?}");
        }
        daemon.asked_nothing().await;
    }

    let (client, _events, mut daemon) = session().await;
    times_out(&mut daemon, client.subscribe(&spec)).await;
    let (late, _) = daemon.asked().await;
    let (told, ()) = tokio::join!(client.subscribe(&spec), async {
        let (id, _) = daemon.asked().await;
        let held = Subscribed::created(LiveScope::unseeded());
        let already = Reply::already_subscribed("already subscribed", held);
        daemon.reply(id, already).await;
        settle().await;
        daemon.reply(late, opened()).await;
    });
    assert_eq!(told.unwrap_err().verdict(), Some(Verdict::AlreadySo));
    daemon.asked_nothing().await;
}

/// A `subscribe` of the test's pair, sent to `daemon` and not answered, with its
/// id.
async fn sent<'a>(
    client: &'a WsClient,
    spec: &'a SubscriptionSpec,
    daemon: &mut Daemon,
) -> (
    Pin<Box<impl Future<Output = Result<Subscribed, ClientError<WsClientError>>> + 'a>>,
    RequestId,
) {
    let mut call = Box::pin(client.subscribe(spec));
    assert!(poll!(&mut call).is_pending());
    let (id, asked) = daemon.asked().await;
    assert!(matches!(asked, Request::Subscribe { .. }), "{asked:?}");
    (call, id)
}

fn opened_reply() -> Reply {
    Reply::from_subscribed(Subscribed::created(LiveScope::unseeded()))
}

fn already_reply() -> Reply {
    let held = Subscribed::created(LiveScope::unseeded());
    Reply::already_subscribed("already subscribed", held)
}

#[tokio::test(start_paused = true)]
async fn a_subscribe_dropped_before_it_is_written_is_not_sent() {
    let (client, _events, mut daemon) = session().await;
    let spec = unseeded_spec();
    let mut call = Box::pin(client.subscribe(&spec));
    assert!(poll!(&mut call).is_pending());
    drop(call);
    daemon.asked_nothing().await;
}

#[tokio::test(start_paused = true)]
async fn a_subscribe_dropped_before_its_answer_is_unsubscribed() {
    for unreadable in [false, true] {
        let (client, _events, mut daemon) = session().await;
        let spec = unseeded_spec();
        let (call, id) = sent(&client, &spec, &mut daemon).await;
        drop(call);
        daemon.asked_nothing().await;
        if unreadable {
            let reply = format!(r#"{{"id":{id},"ok":true,"scope":7}}"#);
            daemon.send(reply).await;
        } else {
            daemon.reply(id, opened_reply()).await;
        }
        let (_, undo) = daemon.asked().await;
        assert!(matches!(undo, Request::Unsubscribe { .. }), "{undo:?}");
        daemon.asked_nothing().await;
    }
}

/// So is one whose answer was delivered and not read.
#[tokio::test(start_paused = true)]
async fn a_subscribe_dropped_with_its_answer_unread_is_unsubscribed() {
    let (client, _events, mut daemon) = session().await;
    let spec = unseeded_spec();
    let (call, id) = sent(&client, &spec, &mut daemon).await;
    daemon.reply(id, opened_reply()).await;
    daemon.asked_nothing().await;
    drop(call);
    let (_, undo) = daemon.asked().await;
    assert!(matches!(undo, Request::Unsubscribe { .. }), "{undo:?}");
    daemon.asked_nothing().await;
}

/// A pair that another caller was told it holds is kept, whether the dropped
/// call's answer had come or not, and whichever of the two opened it.
#[tokio::test(start_paused = true)]
async fn a_dropped_subscribe_leaves_a_pair_another_caller_holds() {
    for (first_opens, delivered) in [(true, false), (false, false), (false, true)] {
        let (client, _events, mut daemon) = session().await;
        let spec = unseeded_spec();
        let (first, first_id) = sent(&client, &spec, &mut daemon).await;
        let (second, second_id) = sent(&client, &spec, &mut daemon).await;
        let (dropped, held, dropped_id, held_id) = if first_opens {
            (first, second, first_id, second_id)
        } else {
            (second, first, second_id, first_id)
        };
        let (dropped_reply, held_reply) = if first_opens {
            (opened_reply(), already_reply())
        } else {
            (already_reply(), opened_reply())
        };
        daemon.reply(held_id, held_reply).await;
        let told = held.await;
        assert!(
            told.is_ok() || told.unwrap_err().verdict() == Some(Verdict::AlreadySo),
            "{first_opens}"
        );
        if delivered {
            daemon.reply(dropped_id, dropped_reply).await;
            settle().await;
            drop(dropped);
        } else {
            drop(dropped);
            daemon.reply(dropped_id, dropped_reply).await;
        }
        daemon.asked_nothing().await;
    }
}

/// An unsubscribe dropped before it was written is not sent, and its pair is
/// held as before: a later subscribe that may have opened it is not undone.
#[tokio::test(start_paused = true)]
async fn an_unsubscribe_dropped_before_it_is_written_leaves_its_pair_held() {
    let (client, _events, mut daemon) = session().await;
    let spec = unseeded_spec();
    let (held, id) = sent(&client, &spec, &mut daemon).await;
    daemon.reply(id, opened_reply()).await;
    held.await.expect("subscribed");

    let pair: UnsubscribeSpec = spec.clone().into();
    let mut call = Box::pin(client.unsubscribe(&pair));
    assert!(poll!(&mut call).is_pending());
    drop(call);
    daemon.asked_nothing().await;

    let (later, id) = sent(&client, &spec, &mut daemon).await;
    drop(later);
    daemon
        .send(format!(r#"{{"id":{id},"ok":true,"scope":7}}"#))
        .await;
    daemon.asked_nothing().await;
}

/// A dropped unsubscribe that was not carried out, being never sent or being
/// refused, does not stand in for giving back what a dropped subscribe of its
/// pair opened.
#[tokio::test(start_paused = true)]
async fn a_dropped_subscribe_is_given_back_past_a_dropped_unsubscribe() {
    for is_sent in [false, true] {
        let (client, _events, mut daemon) = session().await;
        let spec = unseeded_spec();
        let (subscribe, subscribe_id) = sent(&client, &spec, &mut daemon).await;
        let pair: UnsubscribeSpec = spec.clone().into();
        let mut unsubscribe = Box::pin(client.unsubscribe(&pair));
        assert!(poll!(&mut unsubscribe).is_pending());
        let unsubscribe_id = if is_sent {
            Some(daemon.asked().await.0)
        } else {
            None
        };
        drop(unsubscribe);
        drop(subscribe);
        daemon.reply(subscribe_id, opened_reply()).await;
        if let Some(id) = unsubscribe_id {
            daemon.asked_nothing().await;
            let refusal = Refusal::new(Code::BadRequest, Verdict::Refused, "no");
            daemon.reply(id, Reply::refused(refusal)).await;
        }
        let (_, undo) = daemon.asked().await;
        assert!(
            matches!(undo, Request::Unsubscribe { .. }),
            "sent {is_sent}: {undo:?}"
        );
        daemon.asked_nothing().await;
    }
}

/// A subscribe whose write failed is done with: it is not kept, and its pair,
/// which it may have opened, is given back.
#[tokio::test(start_paused = true)]
async fn a_subscribe_whose_write_failed_is_not_kept() {
    let (client, _events, mut daemon) = session().await;
    let spec = unseeded_spec();
    let mut call = Box::pin(client.subscribe(&spec));
    assert!(poll!(&mut call).is_pending());
    {
        let mut table = client.table();
        let id = table.next_to_write().expect("the subscribe").id;
        let failed = WsClientError::from(tungstenite::Error::ConnectionClosed);
        table.answered(id, Err(ClientError::Transport(failed)));
        assert!(table.asked.is_empty());
    }
    let failed = call.await;
    assert!(
        matches!(failed, Err(ClientError::Transport(_))),
        "{failed:?}"
    );
    let (_, undo) = daemon.asked().await;
    assert!(matches!(undo, Request::Unsubscribe { .. }), "{undo:?}");
}

/// A session whose daemon has not read all of the request ahead, which is given
/// with it to be held.
async fn session_with_a_request_stuck() -> (WsClient, WsEvents, Daemon, tokio::task::JoinHandle<()>)
{
    let (client, events, daemon) = session_with(256).await;
    let stuck = client.clone();
    let stuck = tokio::spawn(async move {
        let large = vec![unseeded_spec().instrument; 100];
        let _ = stuck.capabilities(&large).await;
    });
    settle().await;
    (client, events, daemon, stuck)
}

/// A caller's timeout does not withdraw its `close`, which is written in its
/// turn, and what the caller asks after it is not.
#[tokio::test(start_paused = true)]
async fn a_close_dropped_behind_another_request_is_written_in_its_turn() {
    let (client, _events, mut daemon, _stuck) = session_with_a_request_stuck().await;
    let closed = tokio::time::timeout(BEAT, client.close()).await;
    assert!(closed.is_err());
    let mut behind = Box::pin(client.snapshot());
    assert!(poll!(&mut behind).is_pending());

    let (_, ahead) = daemon.asked().await;
    assert!(matches!(ahead, Request::Capabilities { .. }), "{ahead:?}");
    let (_, asked) = daemon.asked().await;
    assert!(matches!(asked, Request::Close), "{asked:?}");
    daemon.asked_nothing().await;
    drop(daemon);
    assert_eq!(client.link().ended().await, LinkEnd::Closed);
}

/// The daemon has the time of one call from the moment a `close` is queued,
/// though its caller has gone and it is never written.
#[tokio::test(start_paused = true)]
async fn a_close_dropped_unwritten_ends_the_connection_at_one_calls_limit() {
    let (client, _events, _daemon, _stuck) = session_with_a_request_stuck().await;
    let from = Instant::now();
    let mut close = Box::pin(client.close());
    assert!(poll!(&mut close).is_pending());
    drop(close);
    let link = client.link();
    let end = tokio::time::timeout(CALL * 2, link.ended()).await;
    assert_eq!(end, Ok(LinkEnd::Closed));
    assert_lasted(from, CALL);
}

/// Dropping the last clone behind a `close` whose caller has gone asks for
/// nothing more.
#[tokio::test(start_paused = true)]
async fn a_client_dropped_with_its_close_unwritten_closes_once() {
    let (client, _events, mut daemon, stuck) = session_with_a_request_stuck().await;
    let mut close = Box::pin(client.close());
    assert!(poll!(&mut close).is_pending());
    drop(close);
    drop(client);
    stuck.abort();
    daemon.asked().await;
    let (_, asked) = daemon.asked().await;
    assert!(matches!(asked, Request::Close), "{asked:?}");
    daemon.asked_nothing().await;
}

/// Nothing asked of a session is kept once it has ended.
#[tokio::test(start_paused = true)]
async fn an_ended_connection_keeps_nothing_asked() {
    let (client, _events, mut daemon) = session().await;
    let spec = unseeded_spec();
    let (dropped, _) = sent(&client, &spec, &mut daemon).await;
    drop(dropped);
    let (_waiting, _) = sent(&client, &spec, &mut daemon).await;
    drop(daemon);
    client.link().ended().await;
    let table = client.table();
    assert!(table.asked.is_empty() && table.given_up.is_empty());
    assert!(table.pairs.is_empty());
}

/// The wait for health is a call too, and its one request stands after it.
#[tokio::test(start_paused = true)]
async fn a_ws_watch_health_times_out_and_its_request_stands() {
    let (client, _events, mut daemon) = session().await;
    times_out(&mut daemon, client.watch_health()).await;
    let (id, asked) = daemon.asked().await;
    assert!(matches!(asked, Request::WatchHealth), "{asked:?}");
    let (stream, ()) = tokio::join!(client.watch_health(), async {
        settle().await;
        daemon.reply(id, Reply::from_health(view(1))).await;
    });
    assert_eq!(stream.expect("a stream").next().await, Some(view(1)));
    daemon.asked_nothing().await;
}

/// Calls that time out leave nothing behind that grows, whether the daemon reads
/// them and is silent or reads nothing.
#[tokio::test(start_paused = true)]
async fn calls_that_time_out_do_not_pile_up() {
    for reads in [true, false] {
        let (client, _events, daemon) = session_with(if reads { ROOMY } else { 256 }).await;
        let Daemon(mut ws) = daemon;
        let reading = tokio::spawn(async move {
            while reads && ws.next().await.is_some() {}
            std::future::pending::<()>().await;
        });
        let subscribe = unseeded_spec();
        let unsubscribe: UnsubscribeSpec = subscribe.clone().into();
        for _ in 0..4 {
            let calls = (0..200).map(|_| async {
                let (subscribed, unsubscribed, listed) = tokio::join!(
                    client.subscribe(&subscribe),
                    client.unsubscribe(&unsubscribe),
                    client.instruments(None),
                );
                assert!(matches!(subscribed, Err(ClientError::TimedOut)));
                assert!(matches!(unsubscribed, Err(ClientError::TimedOut)));
                assert!(matches!(listed, Err(ClientError::TimedOut)));
            });
            futures::future::join_all(calls).await;
        }
        {
            let table = client.0.pending.lock().unwrap();
            assert!(table.map.is_empty(), "reads: {reads}");
            assert!(table.queue.is_empty(), "reads: {reads}");
            assert!(
                table.asked.len() <= super::GIVEN_UP_LIMIT,
                "reads: {reads}, {}",
                table.asked.len()
            );
        }
        reading.abort();
    }
}

#[tokio::test(start_paused = true)]
async fn closing_then_the_socket_end_is_shutdown() {
    let (client, events, mut daemon) = session().await;
    let link = client.link();
    let (waiting, ()) = tokio::join!(client.snapshot(), async {
        daemon.asked().await;
        daemon.closing().await;
        daemon.event(&session_closing()).await;
        daemon.0.close(None).await.unwrap();
        drop(daemon);
    });
    assert!(
        matches!(waiting, Err(ClientError::Ended(LinkEnd::Shutdown))),
        "{waiting:?}"
    );
    assert_eq!(link.status(), LinkStatus::Ended(LinkEnd::Shutdown));
    assert_eq!(events.collect::<Vec<_>>().await, [session_closing()]);
}

/// The stream's `SessionClosing` does not say why the connection ends.
#[tokio::test(start_paused = true)]
async fn session_closing_with_no_word_of_a_shutdown_is_lost() {
    let (client, _events, mut daemon) = session().await;
    daemon.event(&session_closing()).await;
    daemon.0.close(None).await.unwrap();
    drop(daemon);
    let end = client.link().ended().await;
    assert!(matches!(end, LinkEnd::Lost { .. }), "{end:?}");
}

#[tokio::test(start_paused = true)]
async fn a_daemon_that_says_closing_and_stays_is_given_one_calls_time() {
    let (client, _events, mut daemon) = session().await;
    let from = Instant::now();
    daemon.closing().await;
    let link = client.link();
    let end = tokio::select! {
        end = link.ended() => end,
        () = async { loop { sleep(BEAT).await; daemon.beat().await; } } => unreachable!(),
    };
    assert_eq!(end, LinkEnd::Shutdown);
    assert_lasted(from, CALL);
    daemon.is_let_go().await;
}

/// What was received by the limit is read, though the client gets to it later.
#[tokio::test(start_paused = true)]
async fn a_tail_received_by_the_limit_is_given_though_it_is_read_late() {
    for closes_itself in [false, true] {
        let (client, events, mut daemon) = session().await;
        let link = client.link();
        let mut close = Box::pin(client.close());
        if closes_itself {
            assert!(poll!(&mut close).is_pending());
            daemon.asked().await;
        } else {
            daemon.closing().await;
        }
        settle().await;
        daemon.event(&trade()).await;
        daemon.event(&session_closing()).await;
        daemon.0.send(Message::Close(None)).await.unwrap();
        tokio::time::advance(CALL * 2).await;
        if closes_itself {
            close.await;
        }
        let given: Vec<_> = events.collect().await;
        assert_eq!(given, [trade(), session_closing()], "{closes_itself}");
        let end = if closes_itself {
            LinkEnd::Closed
        } else {
            LinkEnd::Shutdown
        };
        assert_eq!(link.ended().await, end);
        drop(daemon);
    }
}

/// Frames that never stop coming put the limit off by little.
#[tokio::test(start_paused = true)]
async fn a_closing_daemon_that_never_stops_sending_is_given_one_calls_time() {
    let (client, _events, mut daemon) = hesitant_session().await;
    daemon.closing().await;
    daemon.beat().await;
    // Large, so that one turn of the sender fills the connection.
    let frame = Message::Binary(vec![0; 1024].into());
    let sending = tokio::spawn(async move { while daemon.0.send(frame.clone()).await.is_ok() {} });
    // One wait at a time, or the clock would not pass while the frames come. The
    // last is for what may have been received by the limit.
    for wait in [Duration::ZERO, CALL, SILENCE] {
        tokio::time::advance(wait).await;
        for _ in 0..50 {
            tokio::task::yield_now().await;
        }
    }
    let status = client.link().status();
    assert_eq!(status, LinkStatus::Ended(LinkEnd::Shutdown));
    sending.abort();
}

/// So is one that closes the WebSocket and keeps the socket under it.
#[tokio::test(start_paused = true)]
async fn a_daemon_that_keeps_a_closed_connections_socket_is_given_one_calls_time() {
    let (client, _events, mut daemon) = session().await;
    let from = Instant::now();
    daemon
        .0
        .send(Message::Close(None))
        .await
        .expect("a close frame");
    let end = client.link().ended().await;
    assert_eq!(end, LinkEnd::lost(super::SERVER_CLOSED));
    assert_lasted(from, CALL);
}

/// Whether or not the daemon shuts down meanwhile.
#[tokio::test(start_paused = true)]
async fn close_then_the_socket_end_is_closed() {
    for shuts_down in [false, true] {
        let (client, events, mut daemon) = session().await;
        let link = client.link();
        tokio::join!(client.close(), async {
            let (id, asked) = daemon.asked().await;
            assert!(matches!(asked, Request::Close), "{asked:?}");
            if shuts_down {
                daemon.closing().await;
            }
            daemon.reply(id, Reply::ok()).await;
        });
        assert_eq!(link.status(), LinkStatus::Up);
        daemon.event(&session_closing()).await;
        drop(daemon);
        assert_eq!(link.ended().await, LinkEnd::Closed, "{shuts_down}");
        assert_eq!(events.collect::<Vec<_>>().await, [session_closing()]);
    }
}

/// A `close` that waits behind a request the daemon does not read counts.
#[tokio::test(start_paused = true)]
async fn a_shutdown_while_a_close_waits_to_be_written_is_closed() {
    let (client, _events, mut daemon) = session_with(256).await;
    let large = vec![unseeded_spec().instrument; 100];
    let mut stuck = Box::pin(client.capabilities(&large));
    assert!(poll!(&mut stuck).is_pending());
    settle().await;
    let mut close = Box::pin(client.close());
    assert!(poll!(&mut close).is_pending());
    daemon.closing().await;
    settle().await;
    drop(daemon);
    assert_eq!(client.link().ended().await, LinkEnd::Closed);
}

/// `close` gives up on an answer that does not come, and so does the client on
/// the connection, whatever keeps the answer.
#[tokio::test(start_paused = true)]
async fn close_returns_at_its_limit_when_unanswered() {
    let (client, _events, mut daemon) = session().await;
    let from = Instant::now();
    client.close().await;
    assert_lasted(from, CALL);
    assert_eq!(client.link().ended().await, LinkEnd::Closed);
    assert_lasted(from, CALL);
    assert!(matches!(daemon.asked().await.1, Request::Close));
    daemon.is_let_go().await;

    // It was never written, behind a request the daemon does not read.
    let (client, _events, daemon) = session_with(256).await;
    let large = vec![unseeded_spec().instrument; 100];
    let mut stuck = Box::pin(client.capabilities(&large));
    assert!(poll!(&mut stuck).is_pending());
    settle().await;
    let from = Instant::now();
    client.close().await;
    assert_lasted(from, CALL);
    assert_eq!(client.link().ended().await, LinkEnd::Closed);
    assert_lasted(from, CALL);
    // Neither task waits for ever on the socket, though the daemon reads nothing.
    sleep(SILENCE + BEAT).await;
    let tasks = tokio::runtime::Handle::current().metrics();
    assert_eq!(tasks.num_alive_tasks(), 0);
    drop(daemon);
}

/// The answer to a `close` is not the connection's end, which has its own limit.
#[tokio::test(start_paused = true)]
async fn a_closed_connection_the_daemon_keeps_open_is_ended_at_the_limit() {
    let (client, events, mut daemon) = session().await;
    let from = Instant::now();
    tokio::join!(client.close(), async {
        let (id, _) = daemon.asked().await;
        daemon.reply(id, Reply::ok()).await;
    });
    daemon.event(&session_closing()).await;
    assert_eq!(events.collect::<Vec<_>>().await, [session_closing()]);
    assert_lasted(from, CALL);
    assert_eq!(client.link().status(), LinkStatus::Ended(LinkEnd::Closed));
    daemon.is_let_go().await;
}

#[tokio::test(start_paused = true)]
async fn dropping_the_last_ws_clone_ends_the_session() {
    let (client, _events, mut daemon) = session().await;
    let (health, ()) = tokio::join!(client.watch_health(), async {
        let (id, _) = daemon.asked().await;
        daemon.reply(id, Reply::from_health(view(1))).await;
    });
    // What is held of the client besides its clones keeps nothing open.
    let (health, link) = (health.expect("a stream"), client.link());
    let other = client.clone();
    drop(client);
    daemon.asked_nothing().await;

    let from = Instant::now();
    drop(other);
    let (_, asked) = daemon.asked().await;
    assert!(matches!(asked, Request::Close), "{asked:?}");
    // The daemon never closes the connection.
    assert_eq!(link.ended().await, LinkEnd::Closed);
    assert_lasted(from, CALL);
    assert_eq!(health.collect::<Vec<_>>().await, [view(1)]);
    daemon.is_let_go().await;
}

#[tokio::test(start_paused = true)]
async fn a_ws_client_dropped_after_its_close_asks_nothing_more() {
    let (client, _events, mut daemon) = session().await;
    tokio::join!(client.close(), async {
        let (id, _) = daemon.asked().await;
        daemon.reply(id, Reply::ok()).await;
    });
    drop(client);
    daemon.asked_nothing().await;
}

#[tokio::test(start_paused = true)]
async fn a_dropped_ws_client_leaves_its_stream_to_end_with_session_closing() {
    let (client, events, mut daemon) = session().await;
    drop(client);
    let (id, _) = daemon.asked().await;
    daemon.reply(id, Reply::ok()).await;
    daemon.event(&trade()).await;
    daemon.event(&session_closing()).await;
    drop(daemon);
    let given: Vec<_> = events.collect().await;
    assert_eq!(given, [trade(), session_closing()]);
}

/// The drop needs no runtime, one still there or not.
#[test]
fn a_ws_client_may_be_dropped_outside_a_runtime() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    let (client, _events, mut daemon) = runtime.block_on(session());
    drop(client);
    let (_, asked) = runtime.block_on(daemon.asked());
    assert!(matches!(asked, Request::Close), "{asked:?}");

    let (client, _events, _daemon) = runtime.block_on(session());
    drop(runtime);
    drop(client);
}

/// What the answer to `hello` must state is what the same-host client asks of
/// it.
#[tokio::test(start_paused = true)]
async fn a_hello_answer_without_its_figures_fails_the_connect() {
    for (beat, answer) in [(0, 35_000), (1_000, 0), (3_600_001, 35_000)] {
        let (ours, mut daemon) = connection(ROOMY).await;
        let (connected, ()) = tokio::join!(WsClient::over(ours, "test".to_string(), 64), async {
            let (id, _) = daemon.asked().await;
            let mut welcome = welcome(crate::VERSION);
            welcome.heartbeat_ms = Some(beat);
            welcome.answer_within_ms = Some(answer);
            daemon.reply(id, welcome).await;
        });
        let outcome = connected.map(|_| ());
        assert!(
            matches!(
                outcome,
                Err(ClientError::Transport(WsClientError::Protocol(_)))
            ),
            "{outcome:?}"
        );
    }
}

/// A `closing` that comes ahead of the answer to `hello` counts, whether or not
/// that answer comes.
#[tokio::test(start_paused = true)]
async fn closing_before_the_hello_is_answered_is_a_shutdown() {
    for answers in [false, true] {
        let (ours, mut daemon) = connection(ROOMY).await;
        let (connected, ()) = tokio::join!(WsClient::over(ours, "test".to_string(), 64), async {
            let (id, _) = daemon.asked().await;
            daemon.closing().await;
            if answers {
                daemon.reply(id, welcome(crate::VERSION)).await;
            }
            drop(daemon);
        });
        let end = match connected {
            Ok((client, _events)) => client.link().ended().await,
            Err(ClientError::Ended(end)) => end,
            Err(error) => panic!("{error:?}"),
        };
        assert_eq!(end, LinkEnd::Shutdown, "answers: {answers}");
    }
}

/// Nothing answers the WebSocket handshake.
#[tokio::test(start_paused = true)]
async fn a_ws_connect_whose_handshake_goes_unanswered_times_out() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let from = Instant::now();
    let outcome = WsClient::connect(cfg(url)).await.map(|_| ());
    assert!(matches!(outcome, Err(ClientError::TimedOut)), "{outcome:?}");
    assert_lasted(from, CALL);
}

/// The limit is over the whole connect, `hello` included, and nothing is left of
/// it: neither a task nor its socket.
#[tokio::test]
async fn a_ws_connect_whose_hello_goes_unanswered_times_out_and_leaves_nothing() {
    for times_out in [true, false] {
        let (asked_tx, asked) = tokio::sync::oneshot::channel();
        let (gone_tx, gone) = tokio::sync::oneshot::channel();
        let url = raw_server(|mut ws| async move {
            let hello = ws.next().await;
            asked_tx.send(hello.is_some()).unwrap();
            while let Some(Ok(_)) = ws.next().await {}
            gone_tx.send(()).unwrap();
        })
        .await;
        let mut connect = Box::pin(WsClient::connect(cfg(url)));
        tokio::select! {
            _ = &mut connect => panic!("connected"),
            asked = asked => assert!(asked.unwrap()),
        }
        let tasks = tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks();
        assert_eq!(tasks, 1, "only the server's");
        if times_out {
            tokio::time::pause();
            let outcome = connect.await.map(|_| ());
            tokio::time::resume();
            assert!(matches!(outcome, Err(ClientError::TimedOut)), "{outcome:?}");
        } else {
            drop(connect);
        }
        tokio::time::timeout(Duration::from_secs(5), gone)
            .await
            .expect("the socket is closed")
            .unwrap();
    }
}

#[cfg(feature = "feed")]
#[test]
fn a_ws_connect_that_timed_out_is_retried() {
    let error = crate::ConnectError::from(ClientError::<WsClientError>::TimedOut);
    assert!(error.retry, "{error:?}");
}

/// A feed's links over connections in memory, whose other ends go to `daemons`.
#[cfg(feature = "feed")]
struct InMemory {
    daemons: tokio::sync::mpsc::UnboundedSender<Daemon>,
}

#[cfg(feature = "feed")]
impl crate::Connect for InMemory {
    type Client = WsClient;
    type Admin = ();

    async fn connect(
        &mut self,
        _attempt: u32,
    ) -> Result<crate::Link<WsClient, ()>, crate::ConnectError> {
        let (client, events, daemon) = session().await;
        self.daemons.send(daemon).unwrap();
        Ok(crate::Link {
            client,
            events,
            admin: (),
        })
    }
}

/// The feed asks a new link of a daemon that has gone silent, subscribes its
/// pairs there, and lets go of the old link.
#[cfg(feature = "feed")]
#[tokio::test(start_paused = true)]
async fn a_feed_over_ws_replaces_a_link_whose_daemon_went_silent() {
    use crate::feed::{Feed, FeedEvent, FeedPolicy, LinkState};

    let replaced = async {
        let (daemons, mut linked) = tokio::sync::mpsc::unbounded_channel();
        let (feed, mut events) = Feed::open(InMemory { daemons }, FeedPolicy::default());
        let mut silent = linked.recv().await.unwrap();
        let held = tokio::spawn({
            let feed = feed.clone();
            async move { feed.subscribe(unseeded_spec()).await }
        });
        let serve = async |daemon: &mut Daemon| loop {
            match daemon.asked().await {
                (id, Request::WatchHealth) => daemon.reply(id, Reply::from_health(view(1))).await,
                (id, Request::Subscribe { .. }) => {
                    let opened = Subscribed::created(LiveScope::unseeded());
                    return daemon.reply(id, Reply::from_subscribed(opened)).await;
                }
                (_, other) => panic!("{other:?}"),
            }
        };
        serve(&mut silent).await;
        held.await.unwrap().expect("held");
        let from = Instant::now();
        let telling = tokio::spawn(async move {
            let mut links = Vec::new();
            while !matches!(links.last(), Some(LinkState::Up { epoch: 2, .. })) {
                if let Some(FeedEvent::Link(state)) = events.next().await {
                    links.push(state);
                }
            }
            links
        });

        let mut next = linked.recv().await.unwrap();
        assert_lasted(from, SILENCE + FeedPolicy::default().unresponsive_limit);
        serve(&mut next).await;
        tokio::spawn(async move {
            loop {
                next.beat().await;
                sleep(BEAT).await;
            }
        });

        let old = async { while let Some(Ok(_)) = silent.0.next().await {} };
        tokio::time::timeout(CALL + SILENCE, old)
            .await
            .expect("the old link's connection is let go");
        let links = telling.await.unwrap();
        let unresponsive = |state: &LinkState| {
            matches!(state, LinkState::Up { epoch: 1, responsive: false, daemon_version }
            if daemon_version == crate::VERSION)
        };
        assert!(links.iter().any(unresponsive), "{links:?}");
    };
    tokio::time::timeout(CALL * 4, replaced)
        .await
        .expect("the link is replaced");
}

#[tokio::test(start_paused = true)]
async fn a_ws_daemons_version_and_beat_are_its_own() {
    let (client, _events, _daemon) = session().await;
    assert_eq!(client.daemon_version(), crate::VERSION);
    let link: LinkWatch = client.link();
    assert_eq!(link.heartbeat(), BEAT);
}

/// A `SessionClosing` that comes ahead of the reply to `hello` is the stream's
/// last event all the same.
#[tokio::test(start_paused = true)]
async fn a_session_closing_ahead_of_the_hello_reply_is_yielded() {
    let (ours, mut daemon) = connection(ROOMY).await;
    let (connected, ()) = tokio::join!(WsClient::over(ours, "test".to_string(), 64), async {
        let (id, _) = daemon.asked().await;
        daemon.closing().await;
        daemon.event(&session_closing()).await;
        daemon.reply(id, welcome(crate::VERSION)).await;
        daemon.0.close(None).await.unwrap();
        drop(daemon);
    });
    let (_client, events) = connected.expect("the hello was accepted");
    let given: Vec<_> = events.collect().await;
    assert_eq!(given, [session_closing()]);
}
