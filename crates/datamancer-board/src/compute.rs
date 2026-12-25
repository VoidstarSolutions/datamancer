//! Plain arithmetic on one row's own numbers, and the prior-close policy.

use std::fmt;

use datamancer_core::{Adjustment, AssetClass, Price, Timestamp};
use serde::Serialize;

use crate::row::{PriorClose, Row};

/// A percentage in the fixed-point units of a [`Price`], [`Price::SCALE`] to
/// one percent. [`raw`](Self::raw) reads the count of those units.
///
/// Displays as the exact decimal text of the percentage, written like a
/// [`Price`]: `5` for 5%, `-1.2345`, `0`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Default)]
pub struct PercentNanos(i64);

impl PercentNanos {
    /// The percentage as a raw count of units, [`Price::SCALE`] to one
    /// percent.
    #[must_use]
    pub const fn raw(self) -> i64 {
        self.0
    }
}

impl fmt::Display for PercentNanos {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&Price::from_raw(self.0), f)
    }
}

/// Why a change from the prior close cannot be shown, as
/// [`Board::add`](crate::Board::add) decides it from the asset class alone or
/// [`Board::set_prior_close`](crate::Board::set_prior_close) from a history
/// fetch.
///
/// A plain data value carried in [`PriorClose::Unavailable`], not an error
/// type. Serialises as the `snake_case` variant name, for example
/// `"no_session_close"`.
///
/// The set is closed: a new reason is a breaking change, so that a page fails
/// to compile rather than miss it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ChangeUnavailable {
    /// The asset class has no session close.
    NoSessionClose,
    /// The live feed and the history feed differ, so their prices are not
    /// comparable.
    FeedMismatch,
    /// No prior close was fetched from history.
    NoHistory,
    /// The row has no asset class, so whether a session close exists is
    /// unknown.
    NoAssetClass,
}

/// A previous session's close as a history fetch returned it, before
/// [`Board::set_prior_close`](crate::Board::set_prior_close) decides whether a
/// change may be computed against it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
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

impl HistoryClose {
    /// A close as a history fetch returned it.
    ///
    /// # Arguments
    ///
    /// * `close` - the closing price.
    /// * `bar_ts` - the source timestamp of the bar the close came from.
    /// * `adjustment` - how the historical price is adjusted.
    /// * `feed` - the name of the feed the close came from.
    #[must_use]
    pub fn new(
        close: Price,
        bar_ts: Timestamp,
        adjustment: Adjustment,
        feed: impl Into<String>,
    ) -> Self {
        Self {
            close,
            bar_ts,
            adjustment,
            feed: feed.into(),
        }
    }
}

impl ChangeUnavailable {
    /// Why an instrument of `asset_class` can have no prior close whatever
    /// history holds, or `None` when its class has a session close.
    fn of_asset_class(asset_class: Option<AssetClass>) -> Option<Self> {
        match asset_class {
            None => Some(Self::NoAssetClass),
            Some(AssetClass::Crypto) => Some(Self::NoSessionClose),
            Some(_) => None,
        }
    }
}

impl PriorClose {
    /// The prior close of a new row of `asset_class`: unavailable where the
    /// class alone decides it, otherwise unknown.
    pub(crate) fn of_new_row(asset_class: Option<AssetClass>) -> Self {
        ChangeUnavailable::of_asset_class(asset_class).map_or(Self::Unknown, Self::Unavailable)
    }

    /// The prior-close policy that [`Board::set_prior_close`] documents and
    /// applies, for an instrument of `asset_class`.
    ///
    /// [`Board::set_prior_close`]: crate::Board::set_prior_close
    pub(crate) fn resolve(
        asset_class: Option<AssetClass>,
        live_feed: &str,
        history: Option<HistoryClose>,
    ) -> Self {
        if let Some(reason) = ChangeUnavailable::of_asset_class(asset_class) {
            return Self::Unavailable(reason);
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
        let pct = (last - prior) * 100 * i128::from(Price::SCALE) / prior.abs();
        i64::try_from(pct).ok().map(PercentNanos)
    }

    /// The day's high minus low. `None` without a day bar, or if the result
    /// does not fit.
    #[must_use]
    pub fn day_range(&self) -> Option<Price> {
        let day = &self.day.as_ref()?.value;
        narrow(i128::from(day.high.raw()) - i128::from(day.low.raw()))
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
