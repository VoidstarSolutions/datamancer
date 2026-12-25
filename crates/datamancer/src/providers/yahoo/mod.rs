//! The `yahoo` demo provider: delayed daily bars from Yahoo Finance's keyless
//! chart endpoint, for trying datamancer before a brokerage is connected.
//!
//! # What is served
//!
//! Stocks, ETFs and crypto, as Yahoo itself types the symbol: Yahoo's answer
//! decides the class, since an [`Instrument`] carries none. A symbol Yahoo gives any other type, such as a mutual fund, an
//! index, a future or a currency pair, is refused by
//! [`LiveHandle::subscribe`], [`Provider::fetch_history`] and
//! [`Provider::latest`] with an [`Error::ProviderRefused`] that names Yahoo's type
//! for it, and [`Provider::capabilities`] answers `None` for it. Yahoo is
//! asked before the refusal, since only its answer names the type.
//!
//! Symbols are Yahoo's own, such as `BRK-B` and `BTC-USD`, and are passed to
//! Yahoo as given. Another provider's grammar is not translated: Yahoo does
//! not find `BTC/USD`. Yahoo answers a symbol in another case, such as
//! `aapl`, with the chart of its own spelling, `AAPL`; only Yahoo's spelling
//! is served, so one security is one instrument. Any other spelling is
//! refused by [`LiveHandle::subscribe`], [`Provider::fetch_history`] and
//! [`Provider::latest`] with an [`Error::ProviderRefused`] that names Yahoo's
//! spelling, and [`Provider::capabilities`] answers `None` for it. Yahoo is
//! asked before the refusal, since only its answer names its spelling. The
//! symbols `.` and `..` cannot be carried in Yahoo's URL and are refused the
//! same way, at once and without asking, whatever rate limit holds requests
//! back.
//!
//! Only daily bars are served; trades and quotes are not. Crypto daily bars
//! carry no volume ([`Quantity::ZERO`](crate::Quantity::ZERO)): Yahoo
//! reports it in US dollars, not coins.
//!
//! # Polling
//!
//! Yahoo's endpoint takes one symbol per request and pushes nothing, so the
//! provider polls: once every poll interval it fetches each subscribed
//! symbol, whichever handle subscribed it, and sends a symbol's last daily
//! bar, to that handle's sink only, when Yahoo's market time for it has
//! advanced and the bar is neither older than nor the same as the one last
//! sent: a day whose values go back to ones sent earlier is sent again with
//! them. Requests to Yahoo start at least 100 ms apart, so a large watch
//! list stretches the round. When the answer also holds a day between the
//! one last sent and the last, or the day last sent with other values,
//! those are sent first, oldest first, so a finished day's last change is
//! not lost when the next day begins.
//!
//! A last row Yahoo has not yet split from the day before is left out, live
//! and in [`Provider::latest`], so a new day's bar can start up to half an
//! hour late and is sent then even if Yahoo's market time has not moved. The
//! last row counts as not yet split while the day before it is an empty row
//! and neither Yahoo's market time nor the clock is half an hour past its
//! start; after that it is sent as Yahoo gives it. Rows with the same
//! timestamp are one day. History leaves such a row out too; for crypto
//! the clock also decides when history fails, see History below.
//!
//! So a finished day's last change is kept only while Yahoo splits the new
//! day from the old within that half hour. When it takes longer, the unsplit
//! row is sent as the new day's bar, with the finished day's values in it.
//! If Yahoo splits the days after that, the new day's bar is sent again with
//! its own values, but the finished day's final row is older than the bar
//! last sent and is never sent: sending it would put a bar out of order. A
//! history request made after the split has the finished day's final values,
//! unless the instance caches history and the same range was first asked
//! before Yahoo had split the two days: the cached answer then stands, and
//! Yahoo is not asked again. The same goes for any day in progress: a cached
//! range keeps the day's bar as it was when the range was first asked.
//!
//! Nothing is requested for symbols nobody watches. A large
//! subscription set, or a slow answer, can make a round take longer than the
//! interval.
//!
//! The provider has one poll task for all its handles, and it never waits
//! on a handle's sink, as [`LiveHandle`] requires: a handle whose sink is
//! full and is not being read holds back no other handle's bars, subscribes
//! or closes. Its sink is owed a gap over the bars it lost and its latest
//! controls, its end among them, delivered once it has room, as the crate's
//! README sets out.
//!
//! A live session opened at the default, seeded scope asks Yahoo twice: once
//! for the session's seed, through [`Provider::latest`], and once for the
//! subscribe, which sends the last daily bar at once. Which of the two the
//! session reads first is a race. When it is the seed, the subscribe's bar
//! follows it, and the consumer receives the same daily bar twice: identical
//! but for its `seq` and `rx_ts`. A session opened with
//! [`Scope::live_unseeded`](crate::Scope::live_unseeded) asks once and
//! receives the bar once.
//!
//! A live session opened with a backfill
//! ([`Scope::live_backfill`](crate::Scope::live_backfill)) always receives
//! the day in progress twice: as the last bar of the history, then as the
//! subscribe's bar, with the same `source_ts`, in that order. No scope gives
//! a backfilled live session that day once.
//!
//! The data is never real time: each pair is told
//! [`MarketDataState::Delayed`] while it is updating and
//! [`MarketDataState::DelayedFrozen`] otherwise, again only when that
//! changes. Crypto updates while Yahoo's time for its latest price is under
//! fifteen minutes old; any other class updates while the clock is inside its
//! regular session and Yahoo's latest time is from that session.
//!
//! # History
//!
//! Yahoo's daily bars for stocks and ETFs are split-adjusted and nothing
//! else, so a history request for one is served only at
//! [`Adjustment::Split`]; any other adjustment, [`Adjustment::All`] (the
//! default) included, is refused with an [`Error::ProviderRefused`] that names the
//! one to ask with. Crypto has no adjustment and is served at any.
//!
//! A session does not choose the adjustment. It is set once for the whole
//! [`Datamancer`](crate::Datamancer) by
//! [`DatamancerBuilder::adjustment`](crate::DatamancerBuilder::adjustment),
//! and every history request of the instance carries it, to this provider
//! and to any other registered beside it. So stock and ETF history needs an
//! instance built with `.adjustment(Adjustment::Split)`; on one built at the
//! default, a historical session for a stock or an ETF gets the refusal in
//! its stream and no bar.
//!
//! For the first half hour of each UTC day, by the provider's clock, two of
//! a crypto symbol's days are unsettled: the day just finished and the new
//! day. Yahoo may show the finished day's values under the new day for that
//! long, and the answer's rows do not tell reliably whether it has split
//! them, so the clock alone decides, whatever rows came back. A history
//! request whose range holds the start of either unsettled day is not
//! answered as if it were whole. The bars of the days before the two are
//! sent, in order, and [`Provider::fetch_history`] then fails with an
//! [`Error::Provider`] that says the last day is not yet settled at Yahoo
//! and in about how many seconds to ask again. It fails at once, without
//! asking Yahoo again. A range that ends at or before the finished day's
//! start reaches neither and is served as usual, and so is one that begins
//! after the new day's start. Stock and ETF history has no unsettled days.
//! Whatever the class, history leaves out a last row not yet split, as live
//! polling does, so a live session's backfill never sends an older day
//! after a newer one.
//!
//! A historical session's consumer therefore gets the settled days, a gap
//! from the last settled day through the rest of the range (a failed fetch
//! leaves its last instant unconfirmed), and the error. An instance that
//! caches history keeps the settled days before the last, and asks Yahoo for
//! the rest when the range is next asked. A live session's backfill made
//! inside the half hour gets its settled days, one gap from the last of them
//! to the live edge and the error, and its live bars follow. The failed
//! request is recorded like any other failed history fetch.
//!
//! # Faults
//!
//! A failed fetch for one symbol leaves the others polling. When Yahoo
//! answered other requests of the round, or refused the symbol in its own
//! words or with a rate limit, the pair's handle is sent
//! [`ProviderEvent::SubscribeFailed`] once per distinct failure, and the
//! pair's state [`MarketDataState::Unknown`], until a fetch for it succeeds
//! and sends the pair
//! [`ProviderEvent::Subscription { active: true }`](ProviderEvent::Subscription)
//! again. A round fails when Yahoo answered none of its requests;
//! a rate limit is an answer, and a round the hold below ended without
//! asking is not counted either way.
//!
//! Any rate-limit answer, to the poller or to a direct call, doubles the
//! interval, up to [`YahooSettings::MAX_BACKOFF_INTERVAL`], and holds every
//! request back for that long; it never shortens the interval the settings
//! give, and never holds for longer than that constant. Meanwhile
//! [`LiveHandle::subscribe`], [`Provider::latest`] and
//! [`Provider::capabilities`] fail at once with the rate-limit error,
//! without asking Yahoo (a symbol refused without asking is refused as
//! such, see What is served), and a fetch the hold refuses does not double the
//! interval again. The error's text says how many seconds the hold has
//! left. Each round with a success and no rate limit then halves the
//! stretched interval, down to the configured one.
//!
//! [`Provider::fetch_history`] waits instead: it asks once the hold has
//! ended, and if that request is rate limited too, or another caller's rate
//! limit lands first, it waits out the new hold and tries again, three tries
//! in all before it returns the rate-limit error. So a history call can take
//! minutes to return while Yahoo rate limits; its wait keeps no other call
//! and no poll from the gate. Only a rate limit is waited out and tried
//! again: a history call whose range reaches a day not yet settled (see
//! History) fails on the first answer.
//!
//! After three failed rounds in a row every handle with a subscription is
//! sent [`ProviderEvent::Disconnected`] once, with the last error's text,
//! and the next answer sends them [`ProviderEvent::Connected`] and then each
//! of their pairs
//! [`ProviderEvent::Subscription { active: true }`](ProviderEvent::Subscription),
//! so no pair waits for its next bar to be known active; a pair failing
//! alone waits for a fetch of its own to succeed. The same goes after the
//! provider is disabled and enabled again.
//! The backoff and the count are the provider's, not any one handle's.
//! [`Provider::metrics`] counts Yahoo's rate-limit answers and the bytes
//! read. The settings are read every round, and a change that leaves the
//! provider enabled takes effect from the next one: a disabled source stops
//! the polling at once and sends every handle with a subscription
//! [`ProviderEvent::Disconnected`], and a new value resumes it.

mod chart;
mod client;
mod poller;
mod starter;
mod throttle;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use datamancer_core::{
    Adjustment, AssetClass, BarInterval, DataNote, Error, EventKind, HistoryRequest, Instrument,
    InstrumentMetadata, LiveHandle, MarketDataState, Provider, ProviderBar, ProviderData,
    ProviderEvent, ProviderId, ProviderMetrics, Result, StartError, SubscribeError, Surface,
    Timestamp,
};
use reqwest::Url;
use tokio::sync::mpsc;

use self::chart::{Chart, DailyBar};
use self::client::{FetchError, Range, YahooClient};
use self::poller::PollerSlot;
use self::throttle::Throttle;
use super::runtime::{SettingsSource, wall_clock_ts};

/// Stable provider identifier for the Yahoo demo provider.
pub const PROVIDER_ID: ProviderId = ProviderId::from_static("yahoo");

const PRODUCTION_BASE_URL: &str = "https://query1.finance.yahoo.com";
const DAILY: EventKind = EventKind::Bar(BarInterval::OneDay);
const SERVED_CLASSES: [AssetClass; 3] = [AssetClass::Equity, AssetClass::Etf, AssetClass::Crypto];
const SOURCE_NOTE: &str =
    "Unofficial Yahoo Finance data, polled and delayed. Not for trading decisions.";
const ADJUSTED_NOTE: &str = "Daily bars are split-adjusted.";
const CRYPTO_VOLUME_NOTE: &str =
    "Crypto daily bars carry no volume: Yahoo reports it in US dollars, not coins.";
const NO_TRADE_NOTE: &str =
    "Yahoo Finance reports no last-trade size and no bid or ask here; use the daily bar.";

/// Runtime settings for [`YahooProvider`], delivered through a
/// [`SettingsSource`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YahooSettings {
    poll_interval: Duration,
}

impl YahooSettings {
    /// The shortest poll interval the provider uses.
    pub const MIN_POLL_INTERVAL: Duration = Duration::from_secs(5);

    /// The longest a rate limit stretches the poll interval to, and the
    /// longest it holds requests back for. A poll interval set longer than
    /// this is never shortened: a rate limit then holds requests back for
    /// this long, and polling keeps the interval the settings give.
    pub const MAX_BACKOFF_INTERVAL: Duration = Duration::from_mins(5);

    /// The poll interval of [`YahooSettings::default`].
    pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(10);

    /// Settings that fetch each subscribed symbol every `poll_interval`.
    ///
    /// # Arguments
    ///
    /// * `poll_interval` - how often each subscribed symbol is fetched;
    ///   raised to [`Self::MIN_POLL_INTERVAL`] when below it. A rate limit
    ///   stretches it up to [`Self::MAX_BACKOFF_INTERVAL`] and never shortens
    ///   it.
    #[must_use]
    pub fn new(poll_interval: Duration) -> Self {
        Self {
            poll_interval: poll_interval.max(Self::MIN_POLL_INTERVAL),
        }
    }

    /// How often each subscribed symbol is fetched; never below
    /// [`Self::MIN_POLL_INTERVAL`].
    #[must_use]
    pub fn poll_interval(&self) -> Duration {
        self.poll_interval
    }
}

impl Default for YahooSettings {
    fn default() -> Self {
        Self::new(Self::DEFAULT_POLL_INTERVAL)
    }
}

/// Configuration for [`YahooProvider`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct YahooProviderConfig {
    /// Runtime settings, read as [`SettingsSource`] describes; the default is
    /// [`YahooSettings::default`]. While disabled, polling stops and calls
    /// fail with [`Error::ProviderDisabled`].
    pub settings: SettingsSource<YahooSettings>,
}

impl YahooProviderConfig {
    /// A configuration reading its settings from `settings`.
    ///
    /// # Arguments
    ///
    /// * `settings` - where the provider reads its [`YahooSettings`], as
    ///   [`SettingsSource`] describes; while it reads as disabled, polling
    ///   stops and calls fail with [`Error::ProviderDisabled`].
    #[must_use]
    pub fn new(settings: SettingsSource<YahooSettings>) -> Self {
        Self { settings }
    }
}

impl Default for YahooProviderConfig {
    fn default() -> Self {
        Self::new(SettingsSource::Static(YahooSettings::default()))
    }
}

/// The Yahoo demo [`Provider`]: daily bars only, live (polled) and history.
///
/// # Examples
///
/// Stock and ETF history is served only split-adjusted, and the adjustment
/// is the whole instance's, so an instance that serves it is built at
/// [`Adjustment::Split`]:
///
/// ```no_run
/// use datamancer::providers::{YahooProvider, YahooProviderConfig};
/// use datamancer::{Adjustment, Datamancer};
///
/// let datamancer = Datamancer::builder()
///     .provider(Box::new(YahooProvider::new(YahooProviderConfig::default())))
///     .adjustment(Adjustment::Split)
///     .build()?;
/// # Ok::<(), datamancer::Error>(())
/// ```
pub struct YahooProvider {
    settings: SettingsSource<YahooSettings>,
    client: Arc<YahooClient>,
    poller: PollerSlot,
}

impl YahooProvider {
    /// A provider polling Yahoo's chart endpoint; no request is made until
    /// one is asked for.
    ///
    /// # Arguments
    ///
    /// * `config` - the provider's [`YahooProviderConfig`]; its settings
    ///   source decides whether the provider is enabled and how often it
    ///   polls.
    ///
    /// # Panics
    ///
    /// When the HTTP client cannot be built, which happens only if the TLS
    /// backend fails to initialise.
    #[must_use]
    pub fn new(config: YahooProviderConfig) -> Self {
        let production = Url::parse(PRODUCTION_BASE_URL).expect("Yahoo's base URL parses");
        Self::clocked(config, production, wall_clock_ts)
    }

    /// [`YahooProvider::new`], asking the chart endpoint at `base` and
    /// reading the time of asking from `clock`.
    pub(crate) fn clocked(
        config: YahooProviderConfig,
        base: Url,
        clock: fn() -> Timestamp,
    ) -> Self {
        let throttle = Throttle::new(config.settings.clone());
        let client = Arc::new(YahooClient::new(base, throttle, clock));
        Self {
            poller: PollerSlot::new(Arc::clone(&client), config.settings.clone()),
            client,
            settings: config.settings,
        }
    }
}

/// How many times a history call goes to the request gate before it gives
/// up on a rate limit.
const HISTORY_TRIES: u32 = 3;

impl YahooProvider {
    /// Fetch `symbol`'s daily bars over `range` for a history call, waiting
    /// out a rate limit rather than failing on it.
    ///
    /// Each try waits until no rate limit holds requests back and then
    /// takes its turn at the gate. A try is spent when Yahoo answers it with
    /// a rate limit, or when another caller's rate limit lands first and the
    /// gate refuses it; after [`HISTORY_TRIES`] of them the rate-limit error
    /// is returned. Any other answer ends the call at once. The wait is the
    /// caller's own: it holds nothing the poller or another call needs. A
    /// provider disabled during the wait is not asked.
    async fn fetch_waiting(&self, symbol: &str, range: Range) -> Result<Chart> {
        client::askable(symbol)?;
        let mut tries = 1;
        loop {
            self.client.throttle().hold_over().await;
            require_enabled(&self.settings)?;
            match self.client.fetch(symbol, range).await {
                Err(FetchError::RateLimited(_) | FetchError::HeldBack(_))
                    if tries < HISTORY_TRIES =>
                {
                    tries += 1;
                }
                answer => return Ok(answer?),
            }
        }
    }
}

impl std::fmt::Debug for YahooProvider {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("YahooProvider")
            .field("settings", &self.settings)
            .finish_non_exhaustive()
    }
}

/// Why Yahoo refused a request, naming no provider and no pair: a live
/// subscribe answers it as its [`SubscribeError`] namesake, every other
/// request as its [`Error`] namesake, naming this provider.
#[derive(Debug)]
enum Refusal {
    /// The provider is disabled.
    Disabled,
    /// Yahoo, as it is now, refuses the same request again.
    ForGood(String),
    /// A fault: the same request may succeed later.
    Fault(String),
}

impl From<Refusal> for Error {
    fn from(refusal: Refusal) -> Self {
        let provider = PROVIDER_ID;
        match refusal {
            Refusal::Disabled => Self::ProviderDisabled { provider },
            Refusal::ForGood(message) => Self::ProviderRefused { provider, message },
            Refusal::Fault(message) => Self::Provider { provider, message },
        }
    }
}

impl From<Refusal> for SubscribeError {
    fn from(refusal: Refusal) -> Self {
        match refusal {
            Refusal::Disabled => Self::ProviderDisabled,
            Refusal::ForGood(message) => Self::ProviderRefused { message },
            Refusal::Fault(message) => Self::Provider { message },
        }
    }
}

/// The refusal of a disabled provider, if `settings` disable it.
fn require_enabled(settings: &SettingsSource<YahooSettings>) -> Result<(), Refusal> {
    settings.current().map(drop).ok_or(Refusal::Disabled)
}

/// The class Yahoo gives `symbol` in `chart`, or the refusal of a symbol
/// whose Yahoo instrument type is not one of [`SERVED_CLASSES`], naming that
/// type.
fn served_class(symbol: &str, chart: &Chart) -> Result<AssetClass, Refusal> {
    chart.class.ok_or_else(|| {
        Refusal::ForGood(format!(
            "{symbol}: Yahoo's instrument type {} is not served; only stocks, ETFs and crypto are",
            chart.instrument_type
        ))
    })
}

/// A symbol Yahoo does not know, knows under another spelling, or cannot be
/// asked for is refused for good; every other failure is a fault.
impl From<FetchError> for Refusal {
    fn from(err: FetchError) -> Self {
        let permanent = match &err {
            FetchError::Chart(e) => e.is_not_found(),
            FetchError::Spelling { .. } | FetchError::Unaskable(_) => true,
            FetchError::RateLimited(_)
            | FetchError::HeldBack(_)
            | FetchError::Http(_)
            | FetchError::Transport(_)
            | FetchError::TooLarge => false,
        };
        if permanent {
            Self::ForGood(err.to_string())
        } else {
            Self::Fault(err.to_string())
        }
    }
}

impl From<FetchError> for SubscribeError {
    fn from(err: FetchError) -> Self {
        Refusal::from(err).into()
    }
}

impl From<FetchError> for Error {
    fn from(err: FetchError) -> Self {
        Refusal::from(err).into()
    }
}

#[async_trait]
impl Provider for YahooProvider {
    fn id(&self) -> ProviderId {
        PROVIDER_ID
    }

    fn supports(&self, _instrument: &Instrument, kind: EventKind, _surface: Surface) -> bool {
        kind == DAILY
    }

    fn data_notes(&self) -> Vec<DataNote> {
        let mut notes = Vec::new();
        for surface in [Surface::Live, Surface::History] {
            for class in SERVED_CLASSES {
                let detail = if class == AssetClass::Crypto {
                    CRYPTO_VOLUME_NOTE
                } else {
                    ADJUSTED_NOTE
                };
                notes.push(DataNote::new(
                    Some(class),
                    DAILY,
                    surface,
                    format!("{SOURCE_NOTE} {detail}"),
                ));
                for kind in [EventKind::Trade, EventKind::Quote] {
                    notes.push(DataNote::new(Some(class), kind, surface, NO_TRADE_NOTE));
                }
            }
        }
        notes
    }

    fn enabled(&self) -> bool {
        self.settings.current().is_some()
    }

    fn metrics(&self) -> Option<Arc<dyn ProviderMetrics>> {
        Some(self.client.metrics())
    }

    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError> {
        Ok(Box::new(self.poller.attach(sink)?))
    }

    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
    ) -> Result<()> {
        require_enabled(&self.settings)?;
        if request.kind != DAILY {
            return Err(Error::UnsupportedEventKind {
                kind: request.kind,
                instrument: request.instrument,
                surface: Surface::History,
            });
        }
        let symbol = request.instrument.symbol();
        let split_only = |class: AssetClass| {
            if class == AssetClass::Crypto || request.adjustment == Adjustment::Split {
                return Ok(());
            }
            Err(Refusal::ForGood(format!(
                "{symbol}: daily bars are split-adjusted only; ask with Adjustment::Split"
            )))
        };
        // The starter list knows its symbols' classes, so their refusal costs
        // Yahoo no request. For any other symbol Yahoo's answer decides.
        if let Some(class) = starter::class_of(symbol) {
            split_only(class)?;
        }
        let range = Range::Between {
            from: request.from,
            to: request.to,
        };
        let chart = self.fetch_waiting(symbol, range).await?;
        let class = served_class(symbol, &chart)?;
        split_only(class)?;
        // Inside the first half hour of a UTC day, a crypto range that takes
        // in the start of the finished day or of the new day is not whole,
        // whatever rows came back: the bars before the two are sent, and the
        // call fails rather than pass for the whole range. An empty or
        // inverted range holds no start.
        let holds = |start: Timestamp| request.from <= start && start < request.to;
        let unsettled = (class == AssetClass::Crypto)
            .then(|| chart::unsettled_days(self.client.now()))
            .flatten()
            .filter(|days| holds(days.finished) || holds(days.new_day));
        let end = unsettled.map_or(request.to, |days| days.finished.min(request.to));
        // History leaves out a last row not yet split from the day before, as
        // live polling does, so a backfilled live open never gets an older
        // day after a newer one.
        let bars = chart.live_bars(self.client.now());
        let rx_ts = wall_clock_ts();
        for bar in bars
            .iter()
            .filter(|bar| request.from <= bar.start && bar.start < end)
        {
            if sink
                .send(bar_data(&request.instrument, bar, rx_ts))
                .await
                .is_err()
            {
                break;
            }
        }
        match unsettled {
            Some(days) => Err(Refusal::Fault(format!(
                "{symbol}: the last day is not yet settled at Yahoo; ask again in about {}s",
                days.secs_left
            ))
            .into()),
            None => Ok(()),
        }
    }

    async fn list_instruments(&self) -> Result<Vec<(String, InstrumentMetadata)>> {
        require_enabled(&self.settings)?;
        Ok(starter::starter_rows())
    }

    async fn capabilities(&self, instrument: &Instrument) -> Result<Option<InstrumentMetadata>> {
        require_enabled(&self.settings)?;
        match self.client.fetch(instrument.symbol(), Range::Recent).await {
            Ok(chart) => Ok(chart
                .class
                .map(|class| InstrumentMetadata::default().with_asset_class(class))),
            // An unknown symbol, or one Yahoo spells otherwise, names no
            // instrument.
            Err(FetchError::Chart(e)) if e.is_not_found() => Ok(None),
            Err(FetchError::Spelling { .. } | FetchError::Unaskable(_)) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn latest(
        &self,
        instrument: &Instrument,
        kind: EventKind,
    ) -> Result<Option<ProviderData>> {
        require_enabled(&self.settings)?;
        if kind != DAILY {
            return Ok(None);
        }
        let chart = self
            .client
            .fetch(instrument.symbol(), Range::Recent)
            .await?;
        served_class(instrument.symbol(), &chart)?;
        Ok(chart
            .live_bars(self.client.now())
            .last()
            .map(|bar| bar_data(instrument, bar, wall_clock_ts())))
    }
}

/// One daily bar as the [`ProviderData`] it is sent as, stamped at the bar's
/// start.
fn bar_data(instrument: &Instrument, bar: &DailyBar, rx_ts: Timestamp) -> ProviderData {
    ProviderData::Bar(ProviderBar {
        instrument: instrument.clone(),
        interval: BarInterval::OneDay,
        source_ts: bar.start,
        rx_ts,
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
        volume: bar.volume,
    })
}

/// How long Yahoo's time for a crypto pair's latest price may stand still
/// before the pair reads as frozen. Fixed, and longer than the poll interval
/// ever stretches to, so a slow or rate-limited poll does not read as a
/// frozen market.
const CRYPTO_FROZEN_AFTER: Duration = Duration::from_mins(15);

/// The state of a pair of Yahoo's `class` whose regular session is
/// `[open, close)` and whose latest price Yahoo stamps `market_time`, at
/// `now`.
///
/// Crypto never closes, so it is updating while `market_time` is less than
/// [`CRYPTO_FROZEN_AFTER`] behind `now`. Any other class is updating only
/// while the clock is inside the session and Yahoo's own time says the
/// session has begun, so a day Yahoo lists hours for but nothing trades
/// reads as frozen.
fn data_state(
    class: Option<AssetClass>,
    (open, close): (Timestamp, Timestamp),
    market_time: Timestamp,
    now: Timestamp,
) -> MarketDataState {
    let updating = if class == Some(AssetClass::Crypto) {
        let limit = i64::try_from(CRYPTO_FROZEN_AFTER.as_nanos()).unwrap_or(i64::MAX);
        now.0.saturating_sub(market_time.0) < limit
    } else {
        open <= now && now < close && open <= market_time
    };
    if updating {
        MarketDataState::Delayed
    } else {
        MarketDataState::DelayedFrozen
    }
}

#[cfg(test)]
mod test_support;
#[cfg(test)]
mod tests;
