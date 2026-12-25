//! What a provider sends: [`ProviderEvent`] on a live handle's sink and
//! [`ProviderData`] from a history fetch or a latest-value lookup.
//!
//! A provider's events carry no [`Seq`](crate::Seq). A data event names its
//! instrument, and its kind by its variant; no other event names a
//! subscription. The session controller that reads a live handle's sink knows
//! the one pair that handle was subscribed to, keeps that sink's data to it
//! (the rule is on [`LiveHandle`](crate::LiveHandle)), stamps each data
//! event's `seq` in its delivery order, and builds every
//! [`MarketEvent`](crate::MarketEvent) a consumer sees, controls included.
//! No sink or fetch on the provider boundary takes a
//! [`MarketEvent`](crate::MarketEvent), so none a provider builds can reach a
//! consumer.

use crate::{
    BarInterval, DisconnectCause, EventKind, GapSpan, Instrument, MarketDataState, Price, Quantity,
    Timestamp,
};

/// One event a provider sends on a live handle's sink.
///
/// The sink a live handle was started with receives only the events of the
/// one pair that handle was subscribed to (see
/// [`LiveHandle`](crate::LiveHandle)): data names its instrument and kind,
/// and nothing else here names a subscription.
/// A connection event ([`Self::Connected`], [`Self::Disconnected`]) and a
/// venue error ([`Self::Error`]) are about the provider's connection, which
/// every subscription on it shares: a provider sends one to each of its
/// subscriptions' sinks.
#[derive(Debug, Clone, PartialEq)]
pub enum ProviderEvent {
    /// A trade, quote or bar of the handle's subscription, as
    /// [`LiveHandle`](crate::LiveHandle) states for a sink's data.
    Data(ProviderData),
    /// The provider's connection is established or re-established.
    Connected,
    /// The provider's connection is lost.
    Disconnected {
        /// The provider's account of why.
        reason: String,
        /// Why, classified.
        cause: DisconnectCause,
    },
    /// The venue acknowledged (`true`) or ended (`false`) the subscription.
    /// A sink dropped without an end ends the subscription as `false` does.
    Subscription {
        /// Whether the subscription is active at the venue.
        active: bool,
    },
    /// The venue refused or failed the subscription's subscribe; the
    /// provider keeps trying. The subscription stays wanted, and once the
    /// venue accepts it the provider sends
    /// [`Subscription`](Self::Subscription) with `active: true`.
    SubscribeFailed {
        /// The venue's or provider's error text.
        message: String,
    },
    /// The state of the data the provider sends for the subscription.
    DataState {
        /// The data's state.
        state: MarketDataState,
    },
    /// The provider lost the subscription's data over `span`.
    Gap {
        /// The source-time span the lost data falls in.
        span: GapSpan,
    },
    /// A venue error that names no subscription.
    Error {
        /// The venue's or provider's error text.
        message: String,
    },
}

/// One data event a provider sends: a trade, quote or bar, without the `seq`
/// the session controller stamps.
#[derive(Debug, Clone, PartialEq)]
pub enum ProviderData {
    /// A trade.
    Trade(ProviderTrade),
    /// A quote.
    Quote(ProviderQuote),
    /// A bar.
    Bar(ProviderBar),
}

impl ProviderData {
    /// The instrument the event is for.
    #[must_use]
    pub fn instrument(&self) -> &Instrument {
        match self {
            Self::Trade(t) => &t.instrument,
            Self::Quote(q) => &q.instrument,
            Self::Bar(b) => &b.instrument,
        }
    }

    /// The kind of the event: its variant, and a bar's interval. With
    /// [`Self::instrument`] it names the `(instrument, kind)` pair the event
    /// belongs to.
    #[must_use]
    pub fn kind(&self) -> EventKind {
        match self {
            Self::Trade(_) => EventKind::Trade,
            Self::Quote(_) => EventKind::Quote,
            Self::Bar(b) => EventKind::Bar(b.interval),
        }
    }

    /// When the event happened in the market, as its provider reports it.
    #[must_use]
    pub fn source_ts(&self) -> Timestamp {
        match self {
            Self::Trade(t) => t.source_ts,
            Self::Quote(q) => q.source_ts,
            Self::Bar(b) => b.source_ts,
        }
    }
}

impl From<ProviderTrade> for ProviderData {
    fn from(trade: ProviderTrade) -> Self {
        Self::Trade(trade)
    }
}

impl From<ProviderQuote> for ProviderData {
    fn from(quote: ProviderQuote) -> Self {
        Self::Quote(quote)
    }
}

impl From<ProviderBar> for ProviderData {
    fn from(bar: ProviderBar) -> Self {
        Self::Bar(bar)
    }
}

/// A [`Trade`](crate::Trade) without `seq`: the controller stamps it.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderTrade {
    /// The instrument, naming the provider it came from.
    pub instrument: Instrument,
    /// Market time as the provider reports it: the only time engine logic may
    /// reason about.
    pub source_ts: Timestamp,
    /// Wall clock when the bytes arrived: for observability only.
    pub rx_ts: Timestamp,
    /// The traded price.
    pub price: Price,
    /// The traded quantity.
    pub size: Quantity,
}

/// A [`Quote`](crate::Quote) without `seq`: the controller stamps it.
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderQuote {
    /// The instrument, naming the provider it came from.
    pub instrument: Instrument,
    /// Market time as the provider reports it: the only time engine logic may
    /// reason about.
    pub source_ts: Timestamp,
    /// Wall clock when the bytes arrived: for observability only.
    pub rx_ts: Timestamp,
    /// The best bid price.
    pub bid: Price,
    /// The quantity at the best bid.
    pub bid_size: Quantity,
    /// The best ask price.
    pub ask: Price,
    /// The quantity at the best ask.
    pub ask_size: Quantity,
}

/// A [`Bar`](crate::Bar) without `seq`: the controller stamps it. Its
/// `source_ts` is the start of the bar's period, as on [`Bar`](crate::Bar).
#[derive(Debug, Clone, PartialEq)]
pub struct ProviderBar {
    /// The instrument, naming the provider it came from.
    pub instrument: Instrument,
    /// The period the bar covers.
    pub interval: BarInterval,
    /// Market time as the provider reports it, the start of the bar's period:
    /// the only time engine logic may reason about.
    pub source_ts: Timestamp,
    /// Wall clock when the bytes arrived: for observability only.
    pub rx_ts: Timestamp,
    /// The first traded price in the period.
    pub open: Price,
    /// The highest traded price in the period.
    pub high: Price,
    /// The lowest traded price in the period.
    pub low: Price,
    /// The last traded price in the period.
    pub close: Price,
    /// The quantity traded in the period.
    pub volume: Quantity,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ProviderId;

    fn instrument() -> Instrument {
        Instrument::new(ProviderId::from_static("alpaca"), "AAPL").unwrap()
    }

    fn bar(interval: BarInterval) -> ProviderData {
        ProviderData::Bar(ProviderBar {
            instrument: instrument(),
            interval,
            source_ts: Timestamp(1),
            rx_ts: Timestamp(2),
            open: Price::ZERO,
            high: Price::ZERO,
            low: Price::ZERO,
            close: Price::ZERO,
            volume: Quantity::ZERO,
        })
    }

    #[test]
    fn a_trade_is_of_the_trade_kind() {
        let trade = ProviderData::Trade(ProviderTrade {
            instrument: instrument(),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(2),
            price: Price::ZERO,
            size: Quantity::ZERO,
        });
        assert_eq!(trade.kind(), EventKind::Trade);
    }

    #[test]
    fn a_quote_is_of_the_quote_kind() {
        let quote = ProviderData::Quote(ProviderQuote {
            instrument: instrument(),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(2),
            bid: Price::ZERO,
            bid_size: Quantity::ZERO,
            ask: Price::ZERO,
            ask_size: Quantity::ZERO,
        });
        assert_eq!(quote.kind(), EventKind::Quote);
    }

    #[test]
    fn a_bar_is_of_the_bar_kind_for_its_interval() {
        for interval in BarInterval::ALL {
            assert_eq!(bar(interval).kind(), EventKind::Bar(interval));
        }
    }
}
