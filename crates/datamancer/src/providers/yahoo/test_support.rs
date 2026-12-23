//! Recorded chart answers and a scripted local HTTP server for the `yahoo`
//! provider's tests.

use std::time::Duration;

use datamancer_core::Timestamp;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;

use super::chart::NANOS_PER_SECOND;

pub(super) const AAPL: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/aapl_5d.json");
pub(super) const SPY: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/spy_5d.json");
pub(super) const BTC: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/btc_usd_5d.json");
pub(super) const NOT_FOUND: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/not_found.json");
/// A real answer from five minutes after 00:00 UTC, before Yahoo has split
/// the new day's row from the finished day's.
pub(super) const ROLLOVER: &[u8] =
    include_bytes!("../../../tests/fixtures/yahoo/btc_usd_rollover.json");

/// The time every test's provider clock reads, unless the test sets its
/// own: 12:00 UTC on 2026-12-05, a day and more after the market time of
/// every recorded answer.
pub(super) const PINNED_NOW: Timestamp = Timestamp(1_796_472_000 * NANOS_PER_SECOND);

/// A provider clock that reads [`PINNED_NOW`].
pub(super) fn pinned_clock() -> Timestamp {
    PINNED_NOW
}

/// Read one request head from `stream`.
pub(super) async fn read_head(stream: &mut TcpStream) -> String {
    let mut request = Vec::new();
    let mut buf = [0u8; 1024];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut buf).await.unwrap();
        assert!(n > 0, "the client closed before finishing its request");
        request.extend_from_slice(&buf[..n]);
    }
    String::from_utf8(request).unwrap()
}

/// Answer one request on `stream` with `status` and `body`, closing after.
pub(super) async fn answer(stream: &mut TcpStream, status: u16, body: &[u8]) {
    try_answer(stream, status, body).await.unwrap();
}

/// [`answer`], failing when the client has already closed its end, as one
/// that gave up on the request has: Linux then refuses the write.
async fn try_answer(stream: &mut TcpStream, status: u16, body: &[u8]) -> std::io::Result<()> {
    let reply = format!(
        "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(reply.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.shutdown().await
}

/// Answer the next request on a fresh local port with `status` and `body`,
/// returning the base URL and a handle that yields the request head.
pub(super) async fn serve(status: u16, body: &'static [u8]) -> (String, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let head = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let head = read_head(&mut stream).await;
        answer(&mut stream, status, body).await;
        head
    });
    (format!("http://127.0.0.1:{port}"), head)
}

/// Answer the next request on a fresh local port with `body` and no
/// declared length, closing after, and return the base URL.
pub(super) async fn serve_unsized(body: &'static [u8]) -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_head(&mut stream).await;
        let head =
            "HTTP/1.1 200 Test\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n";
        // The client hangs up once it has read past its cap, so a write may fail.
        if stream.write_all(head.as_bytes()).await.is_ok() {
            let _ = stream.write_all(body).await;
        }
        let _ = stream.shutdown().await;
    });
    format!("http://127.0.0.1:{port}")
}

/// One request a script server answered: when it was asked and when
/// answered, on the runtime's clock, and its head.
pub(crate) struct Served {
    pub asked: tokio::time::Instant,
    pub at: tokio::time::Instant,
    pub head: String,
}

/// A local server answering a script; see [`serve_script`].
pub(crate) struct Script {
    pub base: String,
    /// One entry per request answered, sent once the answer is written.
    pub served: mpsc::UnboundedReceiver<Served>,
    /// When the request the server holds was asked, from the moment its
    /// head is read until its answer is written; `None` between requests.
    pub in_flight: watch::Receiver<Option<tokio::time::Instant>>,
    /// Dropped with the script, which ends the blocking task that holds
    /// a paused clock's auto-advance off.
    _hold: std::sync::mpsc::Sender<()>,
}

/// Answer successive requests with `answers` in order, repeating the last.
///
/// Tokio does not auto-advance a paused clock while a `spawn_blocking`
/// task runs, so the script holds one for its lifetime: under a paused
/// clock, time moves only when the test advances it, never by itself while
/// a request is in flight.
pub(crate) async fn serve_script(answers: Vec<(u16, Vec<u8>)>) -> Script {
    serve_slow_script(
        answers
            .into_iter()
            .map(|(status, body)| (Duration::ZERO, status, body))
            .collect(),
    )
    .await
}

/// [`serve_script`], each answer written only once its delay has passed
/// on the runtime's clock after the request arrived.
pub(crate) async fn serve_slow_script(answers: Vec<(Duration, u16, Vec<u8>)>) -> Script {
    serve_held_script(answers, Hold::FullDelay).await
}

/// [`serve_slow_script`], except that a client hanging up ends the hold on
/// its request at once, so a client that gave up has its next request read
/// while the one it abandoned would still be held. The abandoned request
/// counts as served when the client hangs up.
pub(crate) async fn serve_slow_script_until_hang_up(
    answers: Vec<(Duration, u16, Vec<u8>)>,
) -> Script {
    serve_held_script(answers, Hold::UntilHangUp).await
}

/// How long a script server holds a request for its answer's delay.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Hold {
    /// The whole delay, whatever the client does meanwhile.
    FullDelay,
    /// The delay, or until the client hangs up, whichever comes first.
    UntilHangUp,
}

async fn serve_held_script(answers: Vec<(Duration, u16, Vec<u8>)>, hold_for: Hold) -> Script {
    assert!(!answers.is_empty(), "a script answers at least once");
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, served) = mpsc::unbounded_channel();
    let (flight, in_flight) = watch::channel(None);
    let hold = hold_the_clock();
    tokio::spawn(async move {
        for n in 0.. {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let (delay, status, body) = &answers[n.min(answers.len() - 1)];
            let head = read_head(&mut stream).await;
            let asked = tokio::time::Instant::now();
            flight.send_replace(Some(asked));
            if !delay.is_zero() {
                let mut rest = [0u8; 1];
                tokio::select! {
                    () = tokio::time::sleep(*delay) => {}
                    _ = stream.read(&mut rest), if hold_for == Hold::UntilHangUp => {}
                }
            }
            // A client that gave up on the request (a provider disabled while
            // it waited, say) has closed its end; the request still counts
            // as served.
            let _ = try_answer(&mut stream, *status, body).await;
            let at = tokio::time::Instant::now();
            flight.send_replace(None);
            if tx.send(Served { asked, at, head }).is_err() {
                return;
            }
        }
    });
    Script {
        base: format!("http://127.0.0.1:{port}"),
        served,
        in_flight,
        _hold: hold,
    }
}

/// Run a blocking task until the returned sender drops, returning once
/// it runs: from then on a paused clock does not auto-advance.
pub(super) fn hold_the_clock() -> std::sync::mpsc::Sender<()> {
    let (hold, wait) = std::sync::mpsc::channel::<()>();
    let (running, started) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || {
        let _ = running.send(());
        let _ = wait.recv();
    });
    started.recv().expect("the blocking task starts");
    hold
}
