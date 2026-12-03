//! The `yahoo` demo provider: delayed daily bars from Yahoo Finance's keyless
//! chart endpoint, for trying datamancer before a brokerage is connected.

mod chart;
mod client;

use std::time::Duration;

/// Stable provider identifier for the Yahoo demo provider.
pub const PROVIDER_ID: &str = "yahoo";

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
