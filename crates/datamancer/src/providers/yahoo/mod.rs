//! The `yahoo` demo provider: delayed daily bars from Yahoo Finance's keyless
//! chart endpoint, for trying datamancer before a brokerage is connected.
//!
//! # Polling
//!
//! Yahoo's endpoint takes one symbol per request and pushes nothing, so the
//! provider polls: once every poll interval it fetches each subscribed
//! symbol, whichever handle subscribed it, and sends a symbol's last daily
//! bar, to that handle's sink only, when Yahoo's market time for it has
//! advanced and the bar is neither older than nor the same as the one last
//! sent. When the answer also holds a day between the one last sent and the
//! last, or the day last sent with other values, those are sent first,
//! oldest first, so a finished day's last change is not lost when the next
//! day begins. For some minutes after a day begins Yahoo shows the day
//! before as an empty row and that day's values under the new day. So within
//! the first half hour of its day, by Yahoo's market time and by the clock,
//! a last row that follows an empty row is taken as no day's bar and left
//! out, live, in [`Provider::latest`] and in history; a new day's bar can
//! therefore start up to half an hour late, and is sent then even if
//! Yahoo's market time has not moved. A clock that runs fast shortens the
//! half hour by as much as it is ahead. A history range that begins at
//! the new day holds no row before it to tell by, and is served the row as
//! Yahoo gives it.
//! Nothing is requested for symbols nobody watches. A large
//! subscription set, or a slow answer, can make a round take longer than the
//! interval.
//!
//! The data is never real time: each pair is told
//! [`MarketDataState::Delayed`] while it is updating and
//! [`MarketDataState::DelayedFrozen`] otherwise, again only when that
//! changes. Crypto always updates; any other class updates while the clock is
//! inside its regular session and Yahoo's latest time is from that session.
//!
//! # History
//!
//! Yahoo's daily bars for stocks and ETFs are split-adjusted and nothing
//! else, so a history request for one is served only at
//! [`Adjustment::Split`]; any other adjustment, [`Adjustment::All`] (the
//! default) included, is refused with an [`Error::Provider`] that names the
//! one to ask with. Crypto has no adjustment and is served at any.
//!
//! # Faults
//!
//! A failed fetch for one symbol leaves the others polling. When Yahoo
//! answered other requests of the round, or refused the symbol in its own
//! words, the pair's handle is told a
//! [`ControlKind::subscription_error`](datamancer_core::ControlKind::subscription_error)
//! once per distinct failure, and the pair [`MarketDataState::Unknown`] until
//! a fetch succeeds. A round fails when Yahoo answered none of its requests.
//! Any rate-limit answer, to the poller or to a direct call, doubles the
//! interval up to a ceiling and holds every request back for that long:
//! meanwhile the direct calls fail at once with the rate-limit error, without
//! asking Yahoo, and a fetch the hold refuses does not double the interval
//! again. Only a round with no rate limit and a success restores the
//! interval. After repeated consecutive failed rounds every handle with a
//! subscription is told
//! [`ProviderDisconnected`](datamancer_core::ControlKind::ProviderDisconnected)
//! once, with the last error's text, and the next answer tells them
//! [`ProviderConnected`](datamancer_core::ControlKind::ProviderConnected).
//! The backoff and the count are the provider's, not any one handle's.
//! The settings are read every round: a disabled source stops the polling
//! and tells every handle with a subscription
//! [`ProviderDisconnected`](datamancer_core::ControlKind::ProviderDisconnected),
//! and a new value resumes it.

mod chart;
mod client;
mod poller;
mod starter;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use datamancer_core::{
    Adjustment, AssetClass, Bar, BarInterval, DataNote, Error, EventKind, HistoryRequest,
    Instrument, InstrumentEntry, LiveHandle, MarketDataState, MarketEvent, Provider, ProviderId,
    Result, Seq, Surface, Timestamp,
};
use reqwest::Url;
use tokio::sync::mpsc;

use self::chart::{ChartError, DailyBar};
use self::client::{FetchError, Range, YahooClient};
use self::poller::PollerSlot;
use super::runtime::{SettingsSource, wall_clock_ts};

/// Stable provider identifier for the Yahoo demo provider.
pub const PROVIDER_ID: &str = "yahoo";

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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct YahooSettings {
    poll_interval: Duration,
}

impl YahooSettings {
    /// The shortest poll interval the provider uses.
    pub const MIN_POLL_INTERVAL: Duration = Duration::from_secs(5);

    /// The poll interval of [`YahooSettings::default`].
    pub const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(10);

    /// Settings that fetch each subscribed symbol every `poll_interval`.
    ///
    /// # Arguments
    ///
    /// * `poll_interval` - how often each subscribed symbol is fetched;
    ///   raised to [`Self::MIN_POLL_INTERVAL`] when below it.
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
        Self::at(config, production)
    }

    /// [`YahooProvider::new`], asking the chart endpoint at `base` instead.
    pub(crate) fn at(config: YahooProviderConfig, base: Url) -> Self {
        Self::clocked(config, base, wall_clock_ts)
    }

    /// [`YahooProvider::at`], reading the time of asking from `clock`.
    pub(crate) fn clocked(
        config: YahooProviderConfig,
        base: Url,
        clock: fn() -> Timestamp,
    ) -> Self {
        let client = Arc::new(YahooClient::new(base, config.settings.clone(), clock));
        Self {
            poller: PollerSlot::new(Arc::clone(&client), config.settings.clone()),
            client,
            settings: config.settings,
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

/// The refusal of a disabled provider, if `settings` disable it.
fn require_enabled(settings: &SettingsSource<YahooSettings>) -> Result<()> {
    settings.current().map(drop).ok_or_else(disabled)
}

fn disabled() -> Error {
    Error::ProviderDisabled {
        provider: PROVIDER_ID.to_string(),
    }
}

fn provider_error(message: String) -> Error {
    Error::Provider {
        provider: PROVIDER_ID.to_string(),
        message,
    }
}

fn fetch_failed(err: &FetchError) -> Error {
    provider_error(err.to_string())
}

#[async_trait]
impl Provider for YahooProvider {
    fn id(&self) -> &str {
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
                    class,
                    DAILY,
                    surface,
                    format!("{SOURCE_NOTE} {detail}"),
                ));
                for kind in [EventKind::Trade, EventKind::Quote] {
                    notes.push(DataNote::new(class, kind, surface, NO_TRADE_NOTE));
                }
            }
        }
        notes
    }

    fn enabled(&self) -> bool {
        self.settings.current().is_some()
    }

    async fn start_live(&self, sink: mpsc::Sender<MarketEvent>) -> Result<Box<dyn LiveHandle>> {
        Ok(Box::new(self.poller.attach(sink)?))
    }

    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<MarketEvent>,
    ) -> Result<()> {
        require_enabled(&self.settings)?;
        if request.kind != DAILY {
            return Err(Error::UnsupportedEventKind {
                kind: request.kind,
                instrument: request.instrument,
                surface: Surface::History,
            });
        }
        let range = Range::Between {
            from: request.from,
            to: request.to,
        };
        let chart = self
            .client
            .fetch(request.instrument.symbol(), range)
            .await
            .map_err(|e| fetch_failed(&e))?;
        if chart.class != Some(AssetClass::Crypto) && request.adjustment != Adjustment::Split {
            return Err(provider_error(format!(
                "{}: daily bars are split-adjusted only; ask with Adjustment::Split",
                request.instrument.symbol()
            )));
        }
        let rx_ts = wall_clock_ts();
        for bar in chart
            .bars
            .iter()
            .filter(|bar| request.from <= bar.start && bar.start < request.to)
        {
            if sink
                .send(bar_event(&request.instrument, bar, rx_ts))
                .await
                .is_err()
            {
                break;
            }
        }
        Ok(())
    }

    async fn list_instruments(&self) -> Result<Vec<InstrumentEntry>> {
        require_enabled(&self.settings)?;
        Ok(starter::starter_entries())
    }

    async fn capabilities(&self, instrument: &Instrument) -> Result<Option<InstrumentEntry>> {
        require_enabled(&self.settings)?;
        match self.client.fetch(instrument.symbol(), Range::Recent).await {
            Ok(chart) => Ok(chart
                .class
                .map(|class| InstrumentEntry::bare(yahoo_instrument(class, instrument.symbol())))),
            Err(FetchError::Chart(ChartError::NotFound { .. })) => Ok(None),
            Err(e) => Err(fetch_failed(&e)),
        }
    }

    async fn latest(
        &self,
        instrument: &Instrument,
        kind: EventKind,
    ) -> Result<Option<MarketEvent>> {
        require_enabled(&self.settings)?;
        if kind != DAILY {
            return Ok(None);
        }
        let chart = self
            .client
            .fetch(instrument.symbol(), Range::Recent)
            .await
            .map_err(|e| fetch_failed(&e))?;
        Ok(chart
            .bars
            .last()
            .map(|bar| bar_event(instrument, bar, wall_clock_ts())))
    }
}

fn yahoo_instrument(class: AssetClass, symbol: &str) -> Instrument {
    Instrument::new(ProviderId::from_static(PROVIDER_ID), class, symbol)
}

/// One daily bar as a [`MarketEvent`], stamped at the bar's start.
fn bar_event(instrument: &Instrument, bar: &DailyBar, rx_ts: Timestamp) -> MarketEvent {
    MarketEvent::Bar(Bar {
        instrument: instrument.clone(),
        interval: BarInterval::OneDay,
        source_ts: bar.start,
        rx_ts,
        seq: Seq(0),
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
        volume: bar.volume,
    })
}

/// The state of a pair of Yahoo's `class` whose regular session is
/// `[open, close)` and whose latest price Yahoo stamps `market_time`, at
/// `now`.
///
/// Crypto never closes. Any other class is updating only while the clock is
/// inside the session and Yahoo's own time says the session has begun, so a
/// day Yahoo lists hours for but nothing trades reads as frozen.
fn data_state(
    class: Option<AssetClass>,
    (open, close): (Timestamp, Timestamp),
    market_time: Timestamp,
    now: Timestamp,
) -> MarketDataState {
    if class == Some(AssetClass::Crypto) || (open <= now && now < close && open <= market_time) {
        MarketDataState::Delayed
    } else {
        MarketDataState::DelayedFrozen
    }
}

#[cfg(test)]
mod tests;
