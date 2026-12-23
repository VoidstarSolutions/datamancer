//! The HTTP side of the `yahoo` provider: one GET of Yahoo's chart endpoint
//! per call, decoded by [`parse_chart`], every request started in its turn at
//! the [`Throttle`] the poller and the direct calls share.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use datamancer_core::{ProviderMetrics, Timestamp};
use reqwest::{StatusCode, Url};
use tokio::time::Instant;

use super::chart::{Chart, ChartError, NANOS_PER_SECOND, parse_chart};
use super::throttle::{HeldBack, Throttle};

/// The generic browser agent Yahoo expects; nothing else identifies us.
const USER_AGENT: &str = "Mozilla/5.0";
/// How long one request may take, answer read in full, before it fails.
pub(super) const TIMEOUT: Duration = Duration::from_secs(10);
/// The most of one answer the client reads. A chart answer is a few
/// kilobytes.
const MAX_BODY_BYTES: usize = 2 * 1024 * 1024;

/// A client of Yahoo's chart endpoint at one base URL.
pub(crate) struct YahooClient {
    http: reqwest::Client,
    base: Url,
    throttle: Throttle,
    counters: Arc<Counters>,
    /// The provider's one clock: the time of asking, for
    /// [`parse_chart`], and the time a pair's state is judged at.
    clock: fn() -> Timestamp,
}

/// What the client has read from Yahoo and how often Yahoo has rate
/// limited it, for the diagnostics snapshot.
#[derive(Default)]
struct Counters {
    bytes: AtomicU64,
    rate_limit_hits: AtomicU64,
}

impl ProviderMetrics for Counters {
    fn record_bytes(&self, n: u64) {
        self.bytes.fetch_add(n, Ordering::Relaxed);
    }

    fn record_rate_limit(&self) {
        self.rate_limit_hits.fetch_add(1, Ordering::Relaxed);
    }

    fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    fn rate_limit_hits(&self) -> u64 {
        self.rate_limit_hits.load(Ordering::Relaxed)
    }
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
    /// Yahoo answered for `asked` with the chart of `answered`, its own
    /// spelling of the symbol, such as `AAPL` for `aapl`. Served, the two
    /// spellings would be two instruments for one security.
    Spelling { asked: String, answered: String },
    /// Not asked: `.` and `..` are not path segments a URL can carry.
    Unaskable(String),
    /// Yahoo answered 429. Carries when the hold it began ends, once the
    /// throttle has been told of it.
    RateLimited(Option<Instant>),
    /// Not asked: an earlier 429 holds every request back until this
    /// instant.
    HeldBack(Instant),
    /// Yahoo answered with this other non-success status.
    Http(u16),
    /// No answer: connection, timeout, or reading the body failed.
    Transport(reqwest::Error),
    /// The answer is longer than [`MAX_BODY_BYTES`].
    TooLarge,
}

/// What kind of failure a [`FetchError`] is, for telling one ongoing failure
/// from a new one. A transport failure's text names addresses and can vary
/// from one attempt to the next, so the text is not what is compared.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum FailureKind {
    /// Yahoo's own refusal or the decoder's complaint, each told apart.
    Chart(ChartError),
    Spelling,
    Unaskable,
    RateLimited,
    Http(u16),
    Transport,
    TooLarge,
}

impl FetchError {
    /// Whether Yahoo gave no answer at all: nothing came back to say it is
    /// there.
    pub(crate) fn is_silent(&self) -> bool {
        matches!(self, Self::Transport(_))
    }

    pub(crate) fn kind(&self) -> FailureKind {
        match self {
            Self::Chart(e) => FailureKind::Chart(e.clone()),
            Self::Spelling { .. } => FailureKind::Spelling,
            Self::Unaskable(_) => FailureKind::Unaskable,
            Self::RateLimited(_) | Self::HeldBack(_) => FailureKind::RateLimited,
            Self::Http(status) => FailureKind::Http(*status),
            Self::Transport(_) => FailureKind::Transport,
            Self::TooLarge => FailureKind::TooLarge,
        }
    }
}

impl fmt::Display for FetchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Chart(e) => write!(f, "yahoo chart: {e}"),
            Self::Spelling { asked, answered } => write!(
                f,
                "yahoo knows `{asked}` only as `{answered}`; ask for `{answered}`"
            ),
            Self::Unaskable(symbol) => {
                write!(f, "`{symbol}` is not a symbol yahoo can be asked for")
            }
            Self::RateLimited(held_until) => write_rate_limit(f, *held_until),
            Self::HeldBack(held_until) => write_rate_limit(f, Some(*held_until)),
            Self::Http(status) => write!(f, "yahoo answered HTTP {status}"),
            Self::Transport(why) => write!(f, "yahoo unreachable: {why}"),
            Self::TooLarge => write!(f, "yahoo answered more than {MAX_BODY_BYTES} bytes"),
        }
    }
}

/// The rate-limit error's text. It says how long requests stay held, in
/// whole seconds rounded up, when `held_until` is known and still ahead as
/// the text is written.
fn write_rate_limit(f: &mut fmt::Formatter<'_>, held_until: Option<Instant>) -> fmt::Result {
    f.write_str("yahoo rate limit reached")?;
    let left = held_until
        .map(|until| until.saturating_duration_since(Instant::now()))
        .filter(|left| !left.is_zero());
    match left {
        Some(left) => {
            let seconds = left.as_secs() + u64::from(left.subsec_nanos() > 0);
            write!(f, "; requests are held for {seconds}s more")
        }
        None => Ok(()),
    }
}

impl std::error::Error for FetchError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Chart(e) => Some(e),
            Self::Transport(e) => Some(e),
            Self::Spelling { .. }
            | Self::Unaskable(_)
            | Self::RateLimited(_)
            | Self::HeldBack(_)
            | Self::Http(_)
            | Self::TooLarge => None,
        }
    }
}

/// The refusal of a symbol no request can carry: `.` and `..`, which the URL
/// builder drops as dot segments.
pub(crate) fn askable(symbol: &str) -> Result<(), FetchError> {
    if matches!(symbol, "." | "..") {
        return Err(FetchError::Unaskable(symbol.to_string()));
    }
    Ok(())
}

/// The body of `response`, refused once it declares or reaches more than
/// [`MAX_BODY_BYTES`]. Every byte read is counted, of a refused body too.
async fn read_capped(
    response: &mut reqwest::Response,
    counters: &Counters,
) -> Result<Vec<u8>, FetchError> {
    let cap = u64::try_from(MAX_BODY_BYTES).unwrap_or(u64::MAX);
    if response.content_length().is_some_and(|len| len > cap) {
        return Err(FetchError::TooLarge);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(FetchError::Transport)? {
        counters.record_bytes(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
        if body.len() + chunk.len() > MAX_BODY_BYTES {
            return Err(FetchError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

impl YahooClient {
    /// A client asking `base`, reading the time of asking from `clock`.
    ///
    /// # Panics
    ///
    /// When `base` cannot be a base URL, or when the HTTP client cannot be
    /// built, which happens only if the TLS backend fails to initialise.
    pub(crate) fn new(base: Url, throttle: Throttle, clock: fn() -> Timestamp) -> Self {
        assert!(
            !base.cannot_be_a_base(),
            "the chart endpoint's URL {base} cannot be a base"
        );
        let http = reqwest::Client::builder()
            .user_agent(USER_AGENT)
            .timeout(TIMEOUT);
        // Tests ask only local servers, and reading the system's proxy
        // settings costs seconds the first time a process does it on macOS.
        #[cfg(test)]
        let http = http.no_proxy();
        let http = http
            .build()
            .expect("the HTTP client builds with a static configuration");
        Self {
            http,
            base,
            throttle,
            counters: Arc::default(),
            clock,
        }
    }

    /// The bytes read from Yahoo and its rate-limit answers so far, counted
    /// in one place for the client's life.
    pub(crate) fn metrics(&self) -> Arc<dyn ProviderMetrics> {
        Arc::clone(&self.counters) as Arc<dyn ProviderMetrics>
    }

    /// The time by the provider's clock.
    pub(crate) fn now(&self) -> Timestamp {
        (self.clock)()
    }

    /// When requests may start, and the poll interval.
    pub(crate) fn throttle(&self) -> &Throttle {
        &self.throttle
    }

    /// Fetch one symbol's daily bars over `range` with a single GET in its
    /// turn at the throttle, unless a rate limit holds requests back: then
    /// fail at once without asking. A rate limit answered here, whoever
    /// asked, is reported to the throttle, and either error carries when
    /// the hold ends. A caller that would rather wait the hold out waits at
    /// [`Throttle::hold_over`] first.
    ///
    /// An answer for another spelling of `symbol` is
    /// [`FetchError::Spelling`]; `.` and `..` are
    /// [`FetchError::Unaskable`] without asking.
    pub(crate) async fn fetch(&self, symbol: &str, range: Range) -> Result<Chart, FetchError> {
        askable(symbol)?;
        self.throttle
            .pace()
            .await
            .map_err(|HeldBack { until }| FetchError::HeldBack(until))?;
        match self.get(symbol, range).await {
            Err(FetchError::RateLimited(_)) => {
                let held_until = self.throttle.rate_limited();
                self.counters.record_rate_limit();
                Err(FetchError::RateLimited(Some(held_until)))
            }
            answer => answer,
        }
    }

    async fn get(&self, symbol: &str, range: Range) -> Result<Chart, FetchError> {
        let url = self.chart_url(symbol, range);
        let mut response = self
            .http
            .get(url)
            .send()
            .await
            .map_err(FetchError::Transport)?;
        let status = response.status();
        if status == StatusCode::TOO_MANY_REQUESTS {
            return Err(FetchError::RateLimited(None));
        }
        let body = match read_capped(&mut response, &self.counters).await {
            Ok(body) => body,
            Err(e) if status.is_success() => return Err(e),
            Err(_) => return Err(FetchError::Http(status.as_u16())),
        };
        match parse_chart(&body) {
            // Not respelled to Yahoo's spelling: that would key a
            // subscription apart from its events.
            Ok(chart) if status.is_success() && chart.symbol != symbol => {
                Err(FetchError::Spelling {
                    asked: symbol.to_string(),
                    answered: chart.symbol,
                })
            }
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

#[cfg(test)]
mod tests {
    use tokio::net::TcpListener;

    use super::super::YahooSettings;
    use super::super::test_support::{
        AAPL, BTC, NOT_FOUND, hold_the_clock, pinned_clock, serve, serve_unsized,
    };
    use super::*;
    use crate::providers::runtime::SettingsSource;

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
            Throttle::new(SettingsSource::Static(YahooSettings::default())),
            pinned_clock,
        )
    }

    #[tokio::test]
    async fn fetches_and_decodes() {
        let base = serve_once(200, AAPL).await;
        let chart = client(&base).get("AAPL", Range::Recent).await.unwrap();
        assert_eq!(chart.class, Some(datamancer_core::AssetClass::Equity));
    }

    #[tokio::test]
    async fn the_metrics_count_the_bytes_read_and_each_rate_limit_answer() {
        let served = client(&serve_once(200, AAPL).await);
        served.fetch("AAPL", Range::Recent).await.unwrap();
        let metrics = served.metrics();
        assert_eq!(metrics.bytes(), AAPL.len() as u64);
        assert_eq!(metrics.rate_limit_hits(), 0);

        let limited = client(&serve_once(429, b"Too Many Requests").await);
        limited.fetch("AAPL", Range::Recent).await.unwrap_err();
        // The hold refuses this one without asking: not another answer.
        limited.fetch("AAPL", Range::Recent).await.unwrap_err();
        assert_eq!(limited.metrics().rate_limit_hits(), 1);
    }

    #[tokio::test]
    async fn a_404_carries_yahoo_words() {
        let base = serve_once(404, NOT_FOUND).await;
        let err = client(&base).get("NOPE", Range::Recent).await.unwrap_err();
        assert!(
            matches!(&err, FetchError::Chart(e) if e.is_not_found()),
            "{err:?}"
        );
    }

    /// One byte more than the client reads of an answer.
    const OVERSIZED: &[u8] = &[b' '; MAX_BODY_BYTES + 1];

    #[tokio::test]
    async fn an_answer_declaring_more_than_the_cap_is_refused() {
        let base = serve_once(200, OVERSIZED).await;
        let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
        assert!(matches!(err, FetchError::TooLarge), "{err:?}");
    }

    #[tokio::test]
    async fn an_answer_that_runs_past_the_cap_without_a_length_is_refused() {
        let base = serve_unsized(OVERSIZED).await;
        let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
        assert!(matches!(err, FetchError::TooLarge), "{err:?}");
    }

    #[tokio::test]
    async fn an_answer_without_a_length_under_the_cap_decodes() {
        let base = serve_unsized(AAPL).await;
        let chart = client(&base).get("AAPL", Range::Recent).await.unwrap();
        assert_eq!(chart.class, Some(datamancer_core::AssetClass::Equity));
    }

    #[tokio::test]
    async fn a_transport_failure_keeps_its_cause() {
        // A port nothing listens on: bound, then released.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
        drop(listener);
        let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
        assert!(matches!(err, FetchError::Transport(_)), "{err:?}");
        assert!(std::error::Error::source(&err).is_some());
    }

    #[tokio::test]
    async fn two_transport_failures_are_one_kind_whatever_their_text() {
        let mut errors = Vec::new();
        for _ in 0..2 {
            // A port nothing listens on; the two differ, and so do the texts.
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://127.0.0.1:{}", listener.local_addr().unwrap().port());
            // Held until after the request, so the next turn gets another port.
            let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
            drop(listener);
            errors.push(client(&base).get("AAPL", Range::Recent).await.unwrap_err());
            drop(other);
        }
        assert_ne!(errors[0].to_string(), errors[1].to_string());
        assert!(errors[0].kind() == errors[1].kind());
        assert!(errors[0].kind() != FetchError::Http(500).kind());
        assert!(FetchError::Http(500).kind() != FetchError::Http(503).kind());
    }

    #[tokio::test]
    async fn a_429_is_rate_limited() {
        let base = serve_once(429, b"Too Many Requests").await;
        let err = client(&base).get("AAPL", Range::Recent).await.unwrap_err();
        assert!(matches!(err, FetchError::RateLimited(None)), "{err:?}");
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
                matches!(&err, FetchError::Chart(e) if e.is_not_found()),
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
        let (base, head) = serve(200, BTC).await;
        client(&base).get("BTC-USD", Range::Recent).await.unwrap();
        let head = head.await.unwrap();
        let lower = head.to_ascii_lowercase();
        assert!(head.starts_with("GET /v8/finance/chart/BTC-USD?"), "{head}");
        assert!(lower.contains("\r\nuser-agent: mozilla/5.0\r\n"), "{head}");
        let request_line = head.lines().next().unwrap();
        assert!(request_line.contains("interval=1d"), "{head}");
    }

    /// A symbol is one path segment however it is spelled: a `/` in it is
    /// escaped, so a path-shaped symbol asks for nothing outside the chart
    /// path.
    #[tokio::test]
    async fn a_path_shaped_symbol_stays_one_segment_of_the_chart_path() {
        let (base, head) = serve(404, NOT_FOUND).await;
        let _ = client(&base).get("../x", Range::Recent).await;
        let head = head.await.unwrap();
        assert!(head.starts_with("GET /v8/finance/chart/..%2Fx?"), "{head}");
    }

    /// The URL builder drops a `.` or `..` segment, so either symbol would
    /// ask for the chart path itself. Neither is asked for.
    #[tokio::test]
    async fn a_dot_segment_symbol_is_refused_without_asking() {
        // Nothing listens here: a request would fail as unreachable.
        let client = client("http://127.0.0.1:1");
        for symbol in [".", ".."] {
            let err = client.fetch(symbol, Range::Recent).await.unwrap_err();
            assert!(
                matches!(&err, FetchError::Unaskable(s) if s == symbol),
                "{symbol}: {err}"
            );
        }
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
