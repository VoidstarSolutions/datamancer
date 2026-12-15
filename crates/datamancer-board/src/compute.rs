//! Plain arithmetic on one row's own numbers, and the prior-close policy.

use std::time::Duration;

use datamancer_core::{Adjustment, AssetClass, Price, Timestamp};
use serde::Serialize;

use crate::row::{PriorClose, Row};

/// A percentage in units of 1e-9, so 5% is `5_000_000_000`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PercentNanos(pub i64);

/// Why a change from the prior close cannot be shown, as
/// [`Board::set_prior_close`](crate::Board::set_prior_close) decides it.
///
/// A plain data value carried in [`PriorClose::Unavailable`], not an error
/// type. Serialises as the `snake_case` variant name, for example
/// `"no_session_close"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum ChangeUnavailable {
    /// The asset class has no session close.
    NoSessionClose,
    /// The live feed and the history feed differ, so their prices are not
    /// comparable.
    FeedMismatch,
    /// No prior close was fetched from history.
    NoHistory,
}

/// A previous session's close as a history fetch returned it, before
/// [`Board::set_prior_close`](crate::Board::set_prior_close) decides whether a
/// change may be computed against it.
#[derive(Debug, Clone, PartialEq)]
pub struct HistoryClose {
    /// The closing price.
    pub close: Price,
    /// The source timestamp of the bar the close came from.
    pub bar_ts: Timestamp,
    /// How the historical price is adjusted.
    pub adjustment: Adjustment,
    /// The name of the feed the close came from.
    pub feed: String,
}

impl PriorClose {
    /// The prior-close policy that [`Board::set_prior_close`] documents and
    /// applies, for an instrument of `asset_class`.
    ///
    /// [`Board::set_prior_close`]: crate::Board::set_prior_close
    pub(crate) fn resolve(
        asset_class: AssetClass,
        live_feed: &str,
        history: Option<HistoryClose>,
    ) -> Self {
        if asset_class == AssetClass::Crypto {
            return Self::Unavailable(ChangeUnavailable::NoSessionClose);
        }
        let Some(history) = history else {
            return Self::Unavailable(ChangeUnavailable::NoHistory);
        };
        if history.feed != live_feed {
            return Self::Unavailable(ChangeUnavailable::FeedMismatch);
        }
        Self::Known {
            close: history.close,
            bar_ts: history.bar_ts,
            adjustment: history.adjustment,
        }
    }
}

fn narrow(v: i128) -> Option<Price> {
    i64::try_from(v).ok().map(Price::from_raw)
}

impl Row {
    /// Ask minus bid; negative when the quote is crossed. `None` without a
    /// quote, when either side is zero, or if the result does not fit.
    #[must_use]
    pub fn spread(&self) -> Option<Price> {
        let (bid, ask) = self.sides()?;
        narrow(ask - bid)
    }

    /// The midpoint of bid and ask, truncated toward zero. `None` without a
    /// quote or when either side is zero.
    #[must_use]
    pub fn mid(&self) -> Option<Price> {
        let (bid, ask) = self.sides()?;
        narrow(i128::midpoint(bid, ask))
    }

    /// The last trade price minus the known prior close. `None` unless both
    /// exist, or if the result does not fit.
    #[must_use]
    pub fn change(&self) -> Option<Price> {
        let (last, prior) = self.last_and_prior()?;
        narrow(last - prior)
    }

    /// [`change`](Self::change) as a percentage of the absolute prior close,
    /// `(last - prior) * 100 / |prior|`, truncated toward zero, so it never
    /// has the opposite sign to the change, and a change too small to show at
    /// this precision is zero. `None` when the prior close is zero or the
    /// result does not fit.
    #[must_use]
    pub fn change_pct(&self) -> Option<PercentNanos> {
        let (last, prior) = self.last_and_prior()?;
        if prior == 0 {
            return None;
        }
        let pct = (last - prior) * 100 * 1_000_000_000 / prior.abs();
        i64::try_from(pct).ok().map(PercentNanos)
    }

    /// The day's high minus low. `None` without a day bar, or if the result
    /// does not fit.
    #[must_use]
    pub fn day_range(&self) -> Option<Price> {
        let day = &self.day.as_ref()?.value;
        narrow(i128::from(day.high.raw()) - i128::from(day.low.raw()))
    }

    /// The time from the newest `source_ts` among the row's last trade,
    /// quote and day values to `now`; zero when `now` is earlier than that
    /// newest value, and at most `i64::MAX` nanoseconds. `None` when the row
    /// has no value. A day bar's `source_ts` is the start of the bar, so a
    /// row holding only a day bar reads as old.
    #[must_use]
    pub fn age(&self, now: Timestamp) -> Option<Duration> {
        let newest = [
            self.last.as_ref().map(|s| s.source_ts),
            self.quote.as_ref().map(|s| s.source_ts),
            self.day.as_ref().map(|s| s.source_ts),
        ]
        .into_iter()
        .flatten()
        .max()?;
        let nanos = u64::try_from(now.0.saturating_sub(newest.0)).unwrap_or(0);
        Some(Duration::from_nanos(nanos))
    }

    fn sides(&self) -> Option<(i128, i128)> {
        let q = &self.quote.as_ref()?.value;
        if q.bid.raw() == 0 || q.ask.raw() == 0 {
            return None;
        }
        Some((i128::from(q.bid.raw()), i128::from(q.ask.raw())))
    }

    fn last_and_prior(&self) -> Option<(i128, i128)> {
        let last = self.last.as_ref()?.value.price.raw();
        let PriorClose::Known { close, .. } = &self.prior_close else {
            return None;
        };
        Some((i128::from(last), i128::from(close.raw())))
    }
}
