//! When the `yahoo` provider may ask Yahoo: one gate every request waits at,
//! whoever makes it, and the poll interval as rate limits stretch it.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use tokio::time::Instant;

use super::{PROVIDER_ID, YahooSettings};
use crate::providers::runtime::SettingsSource;

/// The shortest time between the starts of two requests to Yahoo, whoever
/// makes them.
pub(crate) const MIN_REQUEST_GAP: Duration = Duration::from_millis(100);
/// How far on an instant the clock cannot represent is taken to be.
const FAR_FUTURE: Duration = Duration::from_hours(24 * 365 * 30);

/// A request was not started: a rate limit holds every request back until
/// `until`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct HeldBack {
    pub(crate) until: Instant,
}

/// The pacing of every request to Yahoo and the poll interval the settings
/// give, stretched while Yahoo rate limits.
///
/// A rate limit doubles the interval, up to
/// [`YahooSettings::MAX_BACKOFF_INTERVAL`], and holds every request back for
/// that long. Each poll round after it that had a
/// success and no rate limit halves the stretched interval again, down to
/// the one the settings give, so the polling returns to its pace in steps
/// rather than at once.
pub(crate) struct Throttle {
    settings: SettingsSource<YahooSettings>,
    gate: Mutex<Gate>,
}

#[derive(Default)]
struct Gate {
    /// When the last request started; `None` before the first.
    last_start: Option<Instant>,
    /// Until when Yahoo's rate limit holds requests back.
    limited_until: Option<Instant>,
    /// The poll interval as rate limits have stretched it.
    backoff: Option<Duration>,
    /// How many rate-limit answers there have been.
    limits: u64,
}

impl Gate {
    fn interval(&self, base: Duration) -> Duration {
        self.backoff.map_or(base, |stretched| stretched.max(base))
    }

    /// Hold requests back until at least `until`. Returns when the hold
    /// ends.
    fn hold_back(&mut self, until: Instant) -> Instant {
        let until = self.limited_until.map_or(until, |held| held.max(until));
        self.limited_until = Some(until);
        until
    }
}

impl Throttle {
    pub(crate) fn new(settings: SettingsSource<YahooSettings>) -> Self {
        Self {
            settings,
            gate: Mutex::new(Gate::default()),
        }
    }

    /// The gate. It is never held across an await, and every write leaves it
    /// consistent, so a poisoned lock still guards a usable gate.
    fn gate(&self) -> MutexGuard<'_, Gate> {
        self.gate.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn base_interval(&self) -> Duration {
        self.settings.current().unwrap_or_default().poll_interval()
    }

    /// The poll interval the settings give, or longer while rate limits
    /// stretch it.
    pub(crate) fn interval(&self) -> Duration {
        let base = self.base_interval();
        self.gate().interval(base)
    }

    /// `at`, or later while a rate limit holds requests back.
    pub(crate) fn not_before(&self, at: Instant) -> Instant {
        let until = self
            .gate()
            .limited_until
            .filter(|&until| until > Instant::now());
        until.map_or(at, |until| until.max(at))
    }

    /// Wait until no rate limit holds requests back, however often the hold
    /// is extended meanwhile. Returns at once when none does. The gate is
    /// not held while waiting, so nobody else is kept from it.
    pub(crate) async fn hold_over(&self) {
        loop {
            let held_until = self
                .gate()
                .limited_until
                .filter(|&until| until > Instant::now());
            match held_until {
                Some(until) => tokio::time::sleep_until(until).await,
                None => return,
            }
        }
    }

    /// Wait until [`MIN_REQUEST_GAP`] after the last request started, then
    /// start this one, unless a rate limit holds requests back by then.
    pub(crate) async fn pace(&self) -> Result<(), HeldBack> {
        loop {
            let due = {
                let mut gate = self.gate();
                let now = Instant::now();
                if let Some(until) = gate.limited_until.filter(|&until| until > now) {
                    return Err(HeldBack { until });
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

    /// Yahoo answered a request with a rate limit: double the interval and
    /// hold every request back for that long. Returns when the hold ends.
    pub(crate) fn rate_limited(&self) -> Instant {
        let base = self.base_interval();
        let mut gate = self.gate();
        let stretched = gate
            .interval(base)
            .saturating_mul(2)
            .min(YahooSettings::MAX_BACKOFF_INTERVAL);
        let held_until = gate.hold_back(after(Instant::now(), stretched));
        gate.limits = gate.limits.wrapping_add(1);
        if gate.backoff.replace(stretched).is_none() {
            tracing::warn!(provider = %PROVIDER_ID, "rate limited; polling backs off");
        }
        held_until
    }

    /// How many rate-limit answers there have been, to anyone. A poll round
    /// reads it as it starts and hands it to [`clean_round`](Self::clean_round).
    pub(crate) fn limits(&self) -> u64 {
        self.gate().limits
    }

    /// A poll round ended with a success and no rate limit of its own: halve
    /// a stretched interval, and restore the settings' own once that is
    /// reached, unless a direct call was rate limited since the round began,
    /// when `limits_at_start` was read.
    pub(crate) fn clean_round(&self, limits_at_start: u64) {
        let base = self.base_interval();
        let mut gate = self.gate();
        if gate.limits != limits_at_start {
            return;
        }
        let Some(stretched) = gate.backoff else {
            return;
        };
        let eased = stretched / 2;
        if eased > base {
            gate.backoff = Some(eased);
        } else {
            gate.backoff = None;
            tracing::info!(provider = %PROVIDER_ID, "rate limit over; polling restored");
        }
    }
}

/// `by` after `at`, or [`FAR_FUTURE`] after it when the clock cannot
/// represent that.
pub(super) fn after(at: Instant, by: Duration) -> Instant {
    at.checked_add(by).unwrap_or_else(|| at + FAR_FUTURE)
}
