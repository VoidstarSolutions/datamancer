//! The HTTP side of the `yahoo` provider: one GET of Yahoo's chart endpoint
//! per call, decoded by [`parse_chart`], every request paced by one gate the
//! poller and the direct calls share.

use std::fmt;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use datamancer_core::Timestamp;
use reqwest::{StatusCode, Url};
use tokio::time::Instant;

use super::chart::{Chart, ChartError, NANOS_PER_SECOND, parse_chart};
use super::{PROVIDER_ID, YahooSettings};
use crate::providers::runtime::SettingsSource;

/// The generic browser agent Yahoo expects; nothing else identifies us.
const USER_AGENT: &str = "Mozilla/5.0";
/// The shortest time between the starts of two requests to Yahoo, whoever
/// makes them.
pub(crate) const MIN_REQUEST_GAP: Duration = Duration::from_millis(100);
/// The longest a rate limit stretches the poll interval to.
const MAX_POLL_INTERVAL: Duration = Duration::from_mins(5);
const TIMEOUT: Duration = Duration::from_secs(10);
/// How far on an instant the clock cannot represent is taken to be.
const FAR_FUTURE: Duration = Duration::from_hours(24 * 365 * 30);

/// A client of Yahoo's chart endpoint at one base URL, polled at the
/// interval `settings` give.
pub(crate) struct YahooClient {
    http: reqwest::Client,
    base: Url,
    settings: SettingsSource<YahooSettings>,
    gate: Mutex<Gate>,
    /// The time of asking, for [`parse_chart`].
    clock: fn() -> Timestamp,
}

/// What every request to Yahoo waits on.
#[derive(Default)]
struct Gate {
    /// When the last request started; `None` before the first.
    last_start: Option<Instant>,
    /// Until when Yahoo's rate limit holds requests back.
    limited_until: Option<Instant>,
    /// The poll interval as rate limits have stretched it.
    backoff: Option<Duration>,
}

/// Which daily bars to ask for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Range {
    /// The last five days.
    Recent,
    /// The days between two instants, at second precision.
    Between { from: Timestamp, to: Timestamp },
}

/// Why a fetch gave no chart.
#[derive(Debug)]
pub(crate) enum FetchError {
    /// Yahoo answered, but with a refusal or a body that is not a chart.
    Chart(ChartError),
    /// Yahoo answered 429.
    RateLimited,
    /// Yahoo answered with this other non-success status.
    Http(u16),
    /// No answer: connection, timeout, or reading the body failed.
    Transport(String),
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Chart(e) => write!(f, "yahoo chart: {e}"),
            Self::RateLimited => f.write_str("yahoo rate limit reached"),
            Self::Http(status) => write!(f, "yahoo answered HTTP {status}"),
            Self::Transport(why) => write!(f, "yahoo unreachable: {why}"),
        }
    }
}

impl std::error::Error for FetchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Chart(e) => Some(e),
            _ => None,
        }
    }
}

impl YahooClient {
    /// A client asking `base`, reading the time of asking from `clock`.
    ///
    /// # Panics
    ///
    /// When `base` cannot be a base URL, or when the HTTP client cannot be
    /// built, which happens only if the TLS backend fails to initialise.
    pub(crate) fn new(
        base: Url,
        settings: SettingsSource<YahooSettings>,
        clock: fn() -> Timestamp,
    ) -> Self {
        assert!(
            !base.cannot_be_a_base(),
            "the chart endpoint's URL {base} cannot be a base"
        );
        let http = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .timeout(TIMEOUT)
            .build()
            .expect("the HTTP client builds with a static configuration");
        Self {
            http,
            base,
            settings,
            gate: Mutex::new(Gate::default()),
            clock,
        }
    }

    /// The gate. It is never held across an await, and every write leaves it
    /// consistent, so a poisoned lock still guards a usable gate.
    fn gate(&self) -> MutexGuard<'_, Gate> {
        self.gate.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The poll interval the settings give, or longer while rate limits
    /// stretch it.
    pub(crate) fn interval(&self) -> Duration {
        let base = self.base_interval();
        self.gate().interval(base)
    }

    /// `at`, or later while a rate limit holds requests back.
    pub(crate) fn not_before(&self, at: Instant) -> Instant {
        self.limited_until().map_or(at, |until| until.max(at))
    }

    /// Record how a poll round ended: a round without a rate limit restores
    /// the interval if any of its fetches succeeded.
    pub(crate) fn round_ended(&self, rate_limited: bool, succeeded: bool) {
        if !rate_limited && succeeded && self.gate().backoff.take().is_some() {
            tracing::info!(provider = PROVIDER_ID, "rate limit over; polling restored");
        }
    }

    fn base_interval(&self) -> Duration {
        self.settings.current().unwrap_or_default().poll_interval()
    }

    fn limited_until(&self) -> Option<Instant> {
        self.gate()
            .limited_until
            .filter(|&until| until > Instant::now())
    }

    /// Wait until [`MIN_REQUEST_GAP`] after the last request started, then
    /// start this one, unless a rate limit holds requests back by then.
    async fn pace(&self) -> Result<(), FetchError> {
        loop {
            let due = {
                let mut gate = self.gate();
                let now = Instant::now();
                if gate.limited_until.is_some_and(|until| until > now) {
                    return Err(FetchError::RateLimited);
                }
                match gate.last_start.map(|last| last + MIN_REQUEST_GAP) {
                    Some(due) if due > now => due,
                    _ => {
                        gate.last_start = Some(now);
                        return Ok(());
                    }
                }
            };
            tokio::time::sleep_until(due).await;
        }
    }

    /// Fetch one symbol's daily bars over `range` with a single GET in its
    /// turn at the gate, unless a rate limit holds requests back: then fail
    /// at once without asking. A rate limit answered here, whoever asked,
    /// doubles the poll interval, up to [`MAX_POLL_INTERVAL`], and holds
    /// every request back for that long.
    pub(crate) async fn fetch(&self, symbol: &str, range: Range) -> Result<Chart, FetchError> {
        self.pace().await?;
        let result = self.get(symbol, range).await;
        if matches!(result, Err(FetchError::RateLimited)) {
            let base = self.base_interval();
            let mut gate = self.gate();
            let stretched = gate.interval(base).saturating_mul(2).min(MAX_POLL_INTERVAL);
            gate.hold_back(after(Instant::now(), stretched));
            if gate.backoff.replace(stretched).is_none() {
                tracing::warn!(provider = PROVIDER_ID, "rate limited; polling backs off");
            }
        }
        result
    }

    async fn get(&self, symbol: &str, range: Range) -> Result<Chart, FetchError> {
        let url = self.chart_url(symbol, range);
        let response = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|e| FetchError::Transport(e.to_string()))?;
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            return Err(FetchError::RateLimited);
        }
        let body = match response.bytes().await {
            Ok(body) => body,
            Err(e) if status.is_success() => return Err(FetchError::Transport(e.to_string())),
            Err(_) => return Err(FetchError::Http(status.as_u16())),
        };
        match parse_chart(&body, (self.clock)()) {
            Ok(chart) if status.is_success() => Ok(chart),
            Err(e) if status.is_success() => Err(FetchError::Chart(e)),
            // Yahoo explains a refusal in the body of a client-error status,
            // for example a 404 for an unknown symbol. A server error is a
            // fault whatever its body says.
            Err(e) if e.is_refusal() && status.is_client_error() => Err(FetchError::Chart(e)),
            _ => Err(FetchError::Http(status.as_u16())),
        }
    }

    fn chart_url(&self, symbol: &str, range: Range) -> Url {
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("the base was checked to be a base at construction")
            .pop_if_empty()
            .extend(["v8", "finance", "chart", symbol]);
        {
            let mut query = url.query_pairs_mut();
            query.append_pair("interval", "1d");
            match range {
                Range::Recent => {
                    query.append_pair("range", "5d");
                }
                Range::Between { from, to } => {
                    query
                        .append_pair("period1", &(from.0 / NANOS_PER_SECOND).to_string())
                        .append_pair("period2", &(to.0 / NANOS_PER_SECOND).to_string());
                }
            }
        }
        url
    }

    #[cfg(test)]
    pub(super) fn base(&self) -> &Url {
        &self.base
    }
}

/// `by` after `at`, or [`FAR_FUTURE`] after it when the clock cannot
/// represent that.
pub(super) fn after(at: Instant, by: Duration) -> Instant {
    at.checked_add(by).unwrap_or_else(|| at + FAR_FUTURE)
}

impl Gate {
    fn interval(&self, base: Duration) -> Duration {
        self.backoff.map_or(base, |stretched| stretched.max(base))
    }

    /// Hold requests back until at least `until`.
    fn hold_back(&mut self, until: Instant) {
        self.limited_until = Some(self.limited_until.map_or(until, |held| held.max(until)));
    }
}

#[cfg(test)]
pub(super) mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;

    use super::*;

    const AAPL: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/aapl_5d.json");
    const NOT_FOUND: &[u8] = include_bytes!("../../../tests/fixtures/yahoo/not_found.json");

    /// Read one request head from `stream`.
    async fn read_head(stream: &mut TcpStream) -> String {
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
    async fn answer(stream: &mut TcpStream, status: u16, body: &[u8]) {
        let reply = format!(
            "HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        stream.write_all(reply.as_bytes()).await.unwrap();
        stream.write_all(body).await.unwrap();
        stream.shutdown().await.unwrap();
    }

    /// Answer the next request on a fresh local port with `status` and `body`,
    /// returning the base URL and a handle that yields the request head.
    async fn serve(status: u16, body: &'static [u8]) -> (String, JoinHandle<String>) {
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
    pub(crate) async fn serve_script(answers: Vec<(u16, &'static [u8])>) -> Script {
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
    pub(crate) async fn serve_slow_script(answers: Vec<(Duration, u16, &'static [u8])>) -> Script {
        assert!(!answers.is_empty(), "a script answers at least once");
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx, served) = mpsc::unbounded_channel();
        let hold = hold_the_clock();
        tokio::spawn(async move {
            for n in 0.. {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let (delay, status, body) = answers[n.min(answers.len() - 1)];
                let head = read_head(&mut stream).await;
                let asked = tokio::time::Instant::now();
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                answer(&mut stream, status, body).await;
                let at = tokio::time::Instant::now();
                if tx.send(Served { asked, at, head }).is_err() {
                    return;
                }
            }
        });
        Script {
            base: format!("http://127.0.0.1:{port}"),
            served,
            _hold: hold,
        }
    }

    /// Run a blocking task until the returned sender drops, returning once
    /// it runs: from then on a paused clock does not auto-advance.
    fn hold_the_clock() -> std::sync::mpsc::Sender<()> {
        let (hold, wait) = std::sync::mpsc::channel::<()>();
        let (running, started) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || {
            let _ = running.send(());
            let _ = wait.recv();
        });
        started.recv().expect("the blocking task starts");
        hold
    }

    /// The tokio behaviour the script servers rely on: a paused clock does
    /// not auto-advance while a blocking task runs, and does once it ends.
    #[tokio::test(start_paused = true)]
    async fn a_running_blocking_task_holds_a_paused_clock_still() {
        let start = tokio::time::Instant::now();
        let hold = hold_the_clock();
        let sleeper = tokio::spawn(tokio::time::sleep(Duration::from_secs(1)));
        let (idle_over, idle) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(200));
            let _ = idle_over.send(());
        });
        idle.await.expect("the real-time wait ends");
        assert!(
            !sleeper.is_finished(),
            "the paused clock auto-advanced while a blocking task ran"
        );
        assert_eq!(tokio::time::Instant::now(), start);
        drop(hold);
        sleeper.await.unwrap();
        assert!(start.elapsed() >= Duration::from_secs(1));
    }

    async fn serve_once(status: u16, body: &'static [u8]) -> String {
        serve(status, body).await.0
    }

    fn client(base: &str) -> YahooClient {
        YahooClient::new(
            Url::parse(base).unwrap(),
            SettingsSource::Static(YahooSettings::default()),
            crate::providers::runtime::wall_clock_ts,
        )
    }

    #[tokio::test]
    async fn fetches_and_decodes() {
        let base = serve_once(200, AAPL).await;
        let chart = client(&base).get("AAPL", Range::Recent).await.unwrap();
        assert_eq!(chart.symbol, "AAPL");
    }

    #[tokio::test]
    async fn a_404_carries_yahoo_words() {
        let base = serve_once(404, NOT_FOUND).await;
        let err = client(&base).get("NOPE", Range::Recent).await.unwrap_err();
        assert!(
            matches!(err, FetchError::Chart(ChartError::NotFound { .. })),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn a_429_is_rate_limited() {
        let base = serve_once(429, b"Too Many Requests").await;
        let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
        assert!(matches!(err, FetchError::RateLimited), "{err:?}");
    }

    #[tokio::test]
    async fn a_500_is_http() {
        let base = serve_once(500, b"").await;
        let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
        assert!(matches!(err, FetchError::Http(500)), "{err:?}");
    }

    #[tokio::test]
    async fn a_client_error_status_keeps_yahoos_words_when_it_sends_them() {
        for status in [400, 422] {
            let base = serve_once(status, NOT_FOUND).await;
            let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
            assert!(
                matches!(err, FetchError::Chart(ChartError::NotFound { .. })),
                "{status}: {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_server_error_is_a_fault_whatever_its_body_says() {
        let base = serve_once(500, NOT_FOUND).await;
        let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
        assert!(matches!(err, FetchError::Http(500)), "{err:?}");
    }

    #[tokio::test]
    async fn an_html_page_with_200_is_malformed() {
        let base = serve_once(200, b"<html><body>Will be right back</body></html>").await;
        let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
        assert!(
            matches!(err, FetchError::Chart(ChartError::Malformed(_))),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn a_404_without_yahoos_words_is_http() {
        let base = serve_once(404, b"<html>Not Found</html>").await;
        let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
        assert!(matches!(err, FetchError::Http(404)), "{err:?}");
    }

    #[tokio::test]
    async fn a_refused_connection_is_transport() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let err = client(&format!("http://127.0.0.1:{port}"))
            .get("AAPL", Range::Recent)
            .await
            .unwrap_err();
        assert!(matches!(err, FetchError::Transport(_)), "{err:?}");
    }

    #[tokio::test]
    async fn the_request_carries_the_generic_user_agent_and_the_symbol() {
        let (base, head) = serve(200, AAPL).await;
        client(&base).get("BTC-USD", Range::Recent).await.unwrap();
        let head = head.await.unwrap();
        let lower = head.to_ascii_lowercase();
        assert!(head.starts_with("GET /v8/finance/chart/BTC-USD?"), "{head}");
        assert!(lower.contains("\r\nuser-agent: mozilla/5.0\r\n"), "{head}");
        let request_line = head.lines().next().unwrap();
        assert!(request_line.contains("interval=1d"), "{head}");
    }

    #[tokio::test]
    async fn a_between_range_asks_by_epoch_seconds() {
        let (base, head) = serve(200, AAPL).await;
        let range = Range::Between {
            from: Timestamp(1_764_000_000_500_000_000),
            to: Timestamp(1_764_400_000_000_000_000),
        };
        client(&base).get("AAPL", range).await.unwrap();
        let head = head.await.unwrap();
        let request_line = head.lines().next().unwrap();
        assert!(request_line.contains("period1=1764000000"), "{head}");
        assert!(request_line.contains("period2=1764400000"), "{head}");
        assert!(!request_line.contains("range="), "{head}");
    }
}
