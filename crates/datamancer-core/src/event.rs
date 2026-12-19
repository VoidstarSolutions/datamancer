//! Public event model.
//!
//! Datamancer's output is a stream of [`MarketEvent`], ordered within each
//! `(instrument, kind)` pair by [`Seq`] and interleaved across pairs. Variants
//! cover live and historical market data plus in-band [`Control`] entries for
//! subscription state, provider errors and gap reporting.

use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::{ControlTag, Instrument, Price, ProviderId, Quantity};

/// A data event's place in its subscription's order: a per-`(instrument,
/// kind)` number stamped **once at the source** of that subscription's
/// authoritative session, in the shared stream's delivery order, before any
/// sink.
///
/// **The sole ordering field for the stream, and for data events only.**
/// Invariants:
///
/// - **Per `(instrument, kind)`, not global.** `seq` orders one subscription's
///   data; there is no order across subscriptions. The multiplex ordering key
///   is `(instrument, kind, seq)`.
/// - **Stamped at the source.** The authoritative controller assigns `seq` once,
///   in delivery order, before the event reaches any sink — so it is a property
///   of the shared stream, not of a particular consumer's poll timing.
/// - **Identical across a subscription's consumers.** Every consumer of one
///   subscription's authoritative stream observes the same `(seq, source_ts)`
///   for each data event.
/// - **Data only.** A [`Control`] takes no `seq` ([`MarketEvent::seq`] is
///   `None` for it): two data events of a subscription with only controls
///   between them have consecutive `seq`. Within one subscription a delivered
///   data event's `seq` never goes below an earlier one's; order among
///   controls, and between a control and data, is delivery order.
/// - **Loss is told.** In one delivered stream, a `seq` jump between two data
///   events of a subscription, with no `Ended` state between them, has a
///   [`ControlKind::Gap`] between them, naming the subscription. A joiner's
///   stream starts at the session's current `seq`, which is no jump. Data
///   still unread in a stream's channel when its consumer drops the stream is
///   gone: the next stream opens with a `Gap` of unknown span for each
///   subscription the dropped one had been sent anything for. A transport
///   that carries the stream on tells its own loss the same way (see its
///   docs).
///
/// In a live session `seq` is assigned in arrival order; for historical fetch
/// it is assigned in source-timestamp order during fetch, so `seq` order
/// matches market order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Seq(pub u64);

/// A timestamp expressed in nanoseconds since the Unix epoch.
///
/// It holds times from [`Timestamp::MIN`] to [`Timestamp::MAX`].
///
/// Used for both `source_ts` (provider-reported) and `rx_ts` (wall-clock at
/// receipt). The two roles are documented on each event variant.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Timestamp(pub i64);

impl Timestamp {
    /// The earliest time a `Timestamp` holds: 1677-09-21T00:12:43.145224192Z.
    pub const MIN: Timestamp = Timestamp(i64::MIN);
    /// The latest time a `Timestamp` holds: 2262-04-11T23:47:16.854775807Z.
    pub const MAX: Timestamp = Timestamp(i64::MAX);
}

/// Bar interval. Skeletal — extended as additional intervals become first-class.
///
/// Its text, written by [`Display`](fmt::Display) and read by [`FromStr`],
/// is `1s`, `1m`, `5m`, `15m`, `1h` or `1d`, and serde writes and reads the
/// same text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum BarInterval {
    OneSecond,
    OneMinute,
    FiveMinute,
    FifteenMinute,
    OneHour,
    OneDay,
}

impl BarInterval {
    /// Every interval, in ascending duration order. `BarInterval` is a small
    /// closed enum, so the kind space is finitely enumerable — this powers
    /// [`EventKind::enumerate`] and, through it, per-instrument capability
    /// discovery.
    pub const ALL: [BarInterval; 6] = [
        BarInterval::OneSecond,
        BarInterval::OneMinute,
        BarInterval::FiveMinute,
        BarInterval::FifteenMinute,
        BarInterval::OneHour,
        BarInterval::OneDay,
    ];

    /// The interval's text, as the type's doc gives it.
    const fn text(self) -> &'static str {
        match self {
            Self::OneSecond => "1s",
            Self::OneMinute => "1m",
            Self::FiveMinute => "5m",
            Self::FifteenMinute => "15m",
            Self::OneHour => "1h",
            Self::OneDay => "1d",
        }
    }
}

/// Writes the interval's text; see [`BarInterval`]. Format flags apply as
/// they do to a `str`.
impl fmt::Display for BarInterval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.text())
    }
}

/// The text names no [`BarInterval`].
/// It does not carry the text it refused, as [`std::num::ParseIntError`] does
/// not: report it beside the input.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown bar interval")]
pub struct UnknownBarInterval;

crate::text_serde::serde_as_text!(BarInterval, "bar interval");

/// Reads an interval from its text; see [`BarInterval`]. The match is exact:
/// case matters and nothing is trimmed.
///
/// # Errors
///
/// [`UnknownBarInterval`] for any other text.
impl FromStr for BarInterval {
    type Err = UnknownBarInterval;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|interval| interval.text() == s)
            .ok_or(UnknownBarInterval)
    }
}

/// Selector used in subscriptions. Each variant maps 1:1 with a [`MarketEvent`]
/// data variant.
///
/// Its text, written by [`Display`](fmt::Display) and read by [`FromStr`],
/// is `trade`, `quote`, or `bar` followed by the [`BarInterval`]'s text, such
/// as `bar1m`, and serde writes and reads the same text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum EventKind {
    Trade,
    Quote,
    Bar(BarInterval),
}

impl EventKind {
    /// Every subscribable kind: `Trade`, `Quote`, and one `Bar` per
    /// [`BarInterval`]. Used to derive an instrument's capability list by
    /// probing [`crate::Provider::supports`] over the full kind space, once per
    /// [`Surface`].
    pub fn enumerate() -> impl Iterator<Item = EventKind> {
        [EventKind::Trade, EventKind::Quote]
            .into_iter()
            .chain(BarInterval::ALL.into_iter().map(EventKind::Bar))
    }
}

/// Writes the kind's text; see [`EventKind`]. Format flags apply as they do
/// to a `str`.
impl fmt::Display for EventKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(match self {
            Self::Trade => "trade",
            Self::Quote => "quote",
            Self::Bar(BarInterval::OneSecond) => "bar1s",
            Self::Bar(BarInterval::OneMinute) => "bar1m",
            Self::Bar(BarInterval::FiveMinute) => "bar5m",
            Self::Bar(BarInterval::FifteenMinute) => "bar15m",
            Self::Bar(BarInterval::OneHour) => "bar1h",
            Self::Bar(BarInterval::OneDay) => "bar1d",
        })
    }
}

/// The text names no [`EventKind`].
/// It does not carry the text it refused, as [`std::num::ParseIntError`] does
/// not: report it beside the input.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown event kind")]
pub struct UnknownEventKind;

crate::text_serde::serde_as_text!(EventKind, "event kind");

/// Reads a kind from its text; see [`EventKind`]. The match is exact: case
/// matters and nothing is trimmed.
///
/// # Errors
///
/// [`UnknownEventKind`] for any other text.
impl FromStr for EventKind {
    type Err = UnknownEventKind;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "trade" => Ok(Self::Trade),
            "quote" => Ok(Self::Quote),
            _ => s
                .strip_prefix("bar")
                .and_then(|interval| interval.parse().ok())
                .map(Self::Bar)
                .ok_or(UnknownEventKind),
        }
    }
}

/// Which of a provider's two data surfaces a capability question is about.
///
/// The two genuinely differ and neither contains the other. Alpaca's equity
/// websocket streams only minute and daily bars while its REST bar endpoint
/// serves five intervals; conversely a provider may stream a kind it cannot
/// backfill at all. Collapsing them into one predicate makes a provider either
/// over-promise (advertise a backfill it cannot serve) or under-promise (reject
/// a historical request it could serve) — datamancer shipped both bugs before
/// this axis existed.
///
/// Deliberately **not** `#[non_exhaustive]`. Marking it so would force `_ =>`
/// arms in every out-of-crate provider, meaning a future variant would silently
/// inherit whatever answer that wildcard gives — reintroducing exactly the
/// class of bug this type exists to prevent. An exhaustive enum makes adding a
/// surface a compile error every provider must consciously answer.
/// [`crate::Provider::latest`] is such a future variant: it is a third surface
/// in all but name.
///
/// Its text, written by [`Display`](fmt::Display) and read by [`FromStr`],
/// is `live` or `history`, and serde writes and reads the same text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Surface {
    /// The streaming subscription path ([`crate::Provider::start_live`]).
    Live,
    /// The bounded historical-fetch path ([`crate::Provider::fetch_history`]).
    History,
}

impl Surface {
    /// Both surfaces, in declaration order. Lets callers probe the full
    /// capability matrix without hard-coding the variant list.
    pub const ALL: [Surface; 2] = [Surface::Live, Surface::History];
}

/// Writes the surface's text; see [`Surface`]. Format flags apply as they do
/// to a `str`.
impl fmt::Display for Surface {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(match self {
            Self::Live => "live",
            Self::History => "history",
        })
    }
}

/// The text names no [`Surface`].
/// It does not carry the text it refused, as [`std::num::ParseIntError`] does
/// not: report it beside the input.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("unknown surface")]
pub struct UnknownSurface;

crate::text_serde::serde_as_text!(Surface, "surface");

/// Reads a surface from its text; see [`Surface`]. The match is exact: case
/// matters and nothing is trimmed.
///
/// # Errors
///
/// [`UnknownSurface`] for any other text.
impl FromStr for Surface {
    type Err = UnknownSurface;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "live" => Ok(Self::Live),
            "history" => Ok(Self::History),
            _ => Err(UnknownSurface),
        }
    }
}

/// The unified output stream entry.
///
/// Every data variant carries three fields whose roles must not be conflated:
///
/// - `source_ts` — when the event happened in the market. The **only**
///   timestamp engine logic should reason about. It is always the
///   provider's own time, never a placeholder: an event whose provider time a
///   [`Timestamp`] cannot hold is not delivered, and nothing in the stream
///   marks its absence (see [`Provider`](crate::Provider)).
/// - `seq` — datamancer's per-`(instrument, kind)`, source-stamped ordering
///   field.
/// - `rx_ts` — wall-clock at byte receipt. **Observability only.** Engine
///   decision logic must never depend on `rx_ts`. For replay-from-historical,
///   `rx_ts` collapses to `source_ts`.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub enum MarketEvent {
    Trade(Trade),
    Quote(Quote),
    Bar(Bar),
    Control(Control),
}

impl MarketEvent {
    /// A data event's place in its subscription's order; `None` for a
    /// [`Control`], which takes no place in it.
    #[must_use]
    pub fn seq(&self) -> Option<Seq> {
        match self {
            MarketEvent::Trade(t) => Some(t.seq),
            MarketEvent::Quote(q) => Some(q.seq),
            MarketEvent::Bar(b) => Some(b.seq),
            MarketEvent::Control(_) => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct Trade {
    pub instrument: Instrument,
    pub source_ts: Timestamp,
    pub rx_ts: Timestamp,
    pub seq: Seq,
    pub price: Price,
    pub size: Quantity,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Quote {
    pub instrument: Instrument,
    pub source_ts: Timestamp,
    pub rx_ts: Timestamp,
    pub seq: Seq,
    pub bid: Price,
    pub bid_size: Quantity,
    pub ask: Price,
    pub ask_size: Quantity,
}

/// One bar, at its [`BarInterval`], for an [`Instrument`].
#[derive(Debug, Clone, PartialEq)]
pub struct Bar {
    pub instrument: Instrument,
    pub interval: BarInterval,
    /// The start of the bar's period, as its provider places that start;
    /// datamancer does not move it.
    ///
    /// Providers place the start of the same period differently, most of all
    /// for a day: one may start a stock's day at the session open and another
    /// at midnight, and a crypto day may start at 00:00 UTC. So one trading
    /// day can have a different `source_ts` from each provider, and bars from
    /// two providers are not matched by `source_ts`.
    pub source_ts: Timestamp,
    pub rx_ts: Timestamp,
    pub seq: Seq,
    pub open: Price,
    pub high: Price,
    pub low: Price,
    pub close: Price,
    pub volume: Quantity,
}

/// In-band session-control entry. Rides the same stream as data events because
/// connectivity changes are part of the session's truth — a gap can invalidate
/// downstream signals, and forcing consumers to acknowledge them in-band is
/// safer than offering a separate stream they may forget to subscribe to.
///
/// A control takes no [`Seq`]: `seq` orders a subscription's data, and a
/// control sits between data events where it was delivered.
#[derive(Debug, Clone, PartialEq)]
pub struct Control {
    /// When datamancer raised the control, by the wall clock; for a `Gap`
    /// of a known span, the span's start. Observability only, like a data
    /// event's `rx_ts`.
    pub at: Timestamp,
    pub kind: ControlKind,
}

/// Why a provider connection is down — app-renderable classification.
/// `Unauthenticated`: credentials rejected or an auth session lapsed;
/// retrying without new credentials cannot help. `Disabled`: the provider
/// was deliberately disabled (its settings were removed), so the drop is
/// not a fault and no reconnect is coming until it is enabled again.
/// `CompanionUnreachable` is reserved (spec appendix: IBKR's local gateway)
/// — nothing emits it yet.
///
/// The set is closed on purpose: a new cause is a break every consumer and
/// every wire encoding must answer.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DisconnectCause {
    /// A transport or provider fault; a reconnect is scheduled or in flight.
    #[default]
    Error,
    /// Credentials rejected or an auth session lapsed; retrying without new
    /// credentials cannot help.
    Unauthenticated,
    /// A required companion process is unreachable (reserved; nothing emits
    /// it yet).
    CompanionUnreachable,
    /// The provider was deliberately disabled; not a fault, and no reconnect
    /// is coming until it is enabled again.
    Disabled,
}

/// What a [`Control`] says.
///
/// Every control but [`ControlKind::SessionClosing`] is about one
/// subscription, which [`ControlKind::subscription`] names, so a consumer of
/// a multiplexed stream can hold the last [`ControlKind::Stream`] per
/// subscription and tell which subscription lost data.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ControlKind {
    /// The subscription's state, a [`SubscriptionState`].
    ///
    /// - **First.** It is the first event on every subscription: a creator's
    ///   stream opens with it, and so does a joiner's, which is sent the
    ///   current state before anything else.
    /// - **On change.** It is sent again whenever the state changes, and only
    ///   then: an input that leaves the state as it is sends nothing.
    /// - **Whole.** Each one carries the whole state, so a consumer needs only
    ///   the last one of each subscription.
    ///
    /// # Examples
    ///
    /// Hold the last state per subscription, and read one not yet heard from
    /// as the default:
    ///
    /// ```
    /// use std::collections::HashMap;
    ///
    /// use datamancer_core::{
    ///     Control, ControlKind, EventKind, Instrument, MarketDataState, MarketEvent,
    ///     ProviderId, SubscriptionRef, SubscriptionState, Timestamp,
    /// };
    ///
    /// type States = HashMap<SubscriptionRef, SubscriptionState>;
    ///
    /// fn hold(states: &mut States, event: &MarketEvent) {
    ///     if let MarketEvent::Control(Control {
    ///         kind: ControlKind::Stream { subscription, state },
    ///         ..
    ///     }) = event
    ///     {
    ///         states.insert(subscription.clone(), *state);
    ///     }
    /// }
    ///
    /// let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
    /// let trades = SubscriptionRef { instrument: aapl, kind: EventKind::Trade };
    /// let mut states = States::new();
    /// assert_eq!(
    ///     states.get(&trades).copied().unwrap_or_default(),
    ///     SubscriptionState::Pending
    /// );
    ///
    /// let up = SubscriptionState::Up { data: MarketDataState::Delayed };
    /// hold(
    ///     &mut states,
    ///     &MarketEvent::Control(Control {
    ///         at: Timestamp(0),
    ///         kind: ControlKind::Stream { subscription: trades.clone(), state: up },
    ///     }),
    /// );
    /// assert_eq!(states[&trades], up);
    /// ```
    Stream {
        /// The subscription whose state this is.
        subscription: SubscriptionRef,
        /// Its state.
        state: SubscriptionState,
    },
    /// Data of the subscription was lost: a provider's stream broke, or a
    /// consumer fell behind and the buffer serving it dropped data.
    Gap {
        /// The subscription that lost data.
        subscription: SubscriptionRef,
        /// The source-time span the lost data falls in, when it is known.
        span: Option<GapSpan>,
    },
    /// A non-fatal provider error worth surfacing to the consumer. Build it
    /// with [`ControlKind::fanout_error`] for one copy of an error sent to
    /// every subscription, or [`ControlKind::subscription_error`] for an error
    /// about this subscription alone; its [`ErrorOrigin`] records which.
    ///
    /// Two fan-out errors are equal only as copies of one fan-out: equal
    /// provider and text do not make them equal, and a deserialized one is
    /// never equal to the one that was serialized.
    #[non_exhaustive]
    ProviderError {
        /// The provider that reported the error.
        provider: ProviderId,
        /// The provider's error text.
        message: String,
        /// Where the error came from; [`ErrorOrigin::Subscription`] on frames
        /// that predate the field.
        #[serde(default = "subscription_origin")]
        origin: ErrorOrigin,
        /// The subscription a [`ControlKind::subscription_error`] is about;
        /// `None` for a fan-out error, and on frames that predate the field.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        subscription: Option<SubscriptionRef>,
    },
    /// The session is closing in response to an explicit `close()`.
    SessionClosing,
}

impl ControlKind {
    /// The subscription this control is about, if any.
    ///
    /// [`ControlKind::Stream`] and [`ControlKind::Gap`] always name one, and
    /// [`ControlKind::SessionClosing`] never does. A
    /// [`ControlKind::ProviderError`] names the subscription an
    /// [`ErrorOrigin::Subscription`] error is about, when it carries it; a
    /// fan-out error names none.
    #[must_use]
    pub fn subscription(&self) -> Option<&SubscriptionRef> {
        match self {
            Self::Stream { subscription, .. } | Self::Gap { subscription, .. } => {
                Some(subscription)
            }
            Self::ProviderError {
                origin: ErrorOrigin::Subscription,
                subscription,
                ..
            } => subscription.as_ref(),
            Self::ProviderError { .. } | Self::SessionClosing => None,
        }
    }

    /// The [`ControlTag`] a transport encodes this control by; `None` for a
    /// [`ControlKind::ProviderError`], which has no tag of its own.
    #[must_use]
    pub fn tag(&self) -> Option<ControlTag> {
        match self {
            Self::Stream { .. } => Some(ControlTag::Stream),
            Self::Gap { .. } => Some(ControlTag::Gap),
            Self::SessionClosing => Some(ControlTag::SessionClosing),
            Self::ProviderError { .. } => None,
        }
    }

    /// Builds a [`ControlKind::ProviderError`] for an error about a
    /// provider's connection that names no subscription, with a fresh
    /// [`FanoutId`].
    ///
    /// Clones share the id, which is what lets a client session deliver
    /// them once and not once per subscription ([`ErrorOrigin::Fanout`]
    /// states the rule and its limits). A second call makes a different
    /// fan-out, whatever its text. The session builds one for each
    /// subscription a venue error reaches, so a client holding several
    /// subscriptions on one provider is told such an error once per
    /// subscription.
    ///
    /// # Arguments
    ///
    /// * `provider` - the provider that reported the error.
    /// * `message` - the provider's error text.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_core::{ControlKind, ProviderId};
    ///
    /// let venue = ProviderId::from_static("venue");
    /// let error = ControlKind::fanout_error(venue.clone(), "HTTP 403");
    /// let copy_for_another_route = error.clone();
    /// assert_eq!(error, copy_for_another_route);
    ///
    /// let built_again = ControlKind::fanout_error(venue, "HTTP 403");
    /// assert_ne!(error, built_again);
    /// ```
    #[must_use]
    pub fn fanout_error(provider: ProviderId, message: impl Into<String>) -> Self {
        Self::provider_error(
            provider,
            message,
            ErrorOrigin::Fanout(FanoutId::next()),
            None,
        )
    }

    /// Builds a [`ControlKind::ProviderError`] about one subscription, which a
    /// client session never drops as a copy of another. It names the
    /// subscription, so a consumer of a multiplexed stream can tell which
    /// pair failed. The error's provider is the instrument's.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the subscription's instrument.
    /// * `kind` - the subscription's event kind.
    /// * `message` - the provider's error text.
    #[must_use]
    pub fn subscription_error(
        instrument: Instrument,
        kind: EventKind,
        message: impl Into<String>,
    ) -> Self {
        Self::provider_error(
            instrument.provider().clone(),
            message,
            ErrorOrigin::Subscription,
            Some(SubscriptionRef { instrument, kind }),
        )
    }

    fn provider_error(
        provider: ProviderId,
        message: impl Into<String>,
        origin: ErrorOrigin,
        subscription: Option<SubscriptionRef>,
    ) -> Self {
        Self::ProviderError {
            provider,
            message: message.into(),
            origin,
            subscription,
        }
    }
}

/// Where a [`ControlKind::ProviderError`] came from, which decides whether a
/// client session delivers it.
///
/// On the wire it is its tag alone, `"fanout"` or `"subscription"`: a
/// [`FanoutId`] is never serialized, and each deserialized fan-out takes a
/// fresh id of the receiving process.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(from = "OriginTag", into = "OriginTag")]
pub enum ErrorOrigin {
    /// An error about a provider's connection that names no subscription,
    /// built by [`ControlKind::fanout_error`]. Its copies share the
    /// [`FanoutId`], and of them a client session normally delivers exactly
    /// one. It can deliver none: a control is not data, and a buffer a copy
    /// waits in may drop it with no `Gap` ([`Seq`] describes when a control
    /// is dropped). It can deliver more than one once it has forgotten the
    /// id.
    /// Two of these are equal only as copies of one fan-out.
    Fanout(FanoutId),
    /// An error about this one subscription, built by
    /// [`ControlKind::subscription_error`]. A client session never treats it
    /// as a copy of another (see [`Seq`]).
    Subscription,
}

fn subscription_origin() -> ErrorOrigin {
    ErrorOrigin::Subscription
}

/// The wire form of an [`ErrorOrigin`].
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum OriginTag {
    Fanout,
    Subscription,
}

impl From<ErrorOrigin> for OriginTag {
    fn from(origin: ErrorOrigin) -> Self {
        match origin {
            ErrorOrigin::Fanout(_) => Self::Fanout,
            ErrorOrigin::Subscription => Self::Subscription,
        }
    }
}

impl From<OriginTag> for ErrorOrigin {
    fn from(tag: OriginTag) -> Self {
        match tag {
            OriginTag::Fanout => Self::Fanout(FanoutId::next()),
            OriginTag::Subscription => Self::Subscription,
        }
    }
}

/// The identity of one [`ErrorOrigin::Fanout`] error, shared by its copies.
///
/// Ids come from a single process-wide sequence, so no two fan-outs in one
/// process share one, and two ids are equal only as the same fan-out's. An
/// id has no wire form and never leaves its process.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FanoutId(u64);

impl FanoutId {
    fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

/// Whether the data a provider sends for an `(instrument, kind)` pair is
/// current, carried by an up subscription's [`SubscriptionState::Up`].
///
/// The set is closed on purpose: a new state is a break every consumer and
/// every wire encoding must answer, and [`MarketDataState::Unknown`] is what
/// a peer built before it reads.
///
/// The default is [`MarketDataState::Unknown`], the state of a pair told
/// none: a subscription that comes up before its provider has said how
/// current its data is comes up with it.
///
/// Serde spells it in snake case (`"realtime"`, `"delayed"`, `"frozen"`,
/// `"delayed_frozen"`, `"unknown"`), as every other wire value is.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataState {
    /// The data arrives as the market makes it.
    Realtime,
    /// The data lags the market by a provider-defined delay and is still
    /// updating.
    Delayed,
    /// The data does not lag the market by design but has stopped updating:
    /// it is the last values the provider had.
    Frozen,
    /// The data lags the market by a provider-defined delay and has stopped
    /// updating, for example a delayed feed after the close: it is the last
    /// delayed values the provider had.
    DelayedFrozen,
    /// The data's timeliness is unknown: the state the pair was told ended
    /// with its connection, or the provider's state is not one this build
    /// can name. An unrecognised wire name deserializes to this.
    #[serde(other)]
    #[default]
    Unknown,
}

/// One `(instrument, kind)` subscription: the unit a client subscribes to,
/// and the key its state and its losses are reported under.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct SubscriptionRef {
    /// The subscribed instrument; it names the provider.
    pub instrument: Instrument,
    /// The subscribed event kind.
    pub kind: EventKind,
}

/// The state of one subscription.
///
/// The default is [`SubscriptionState::Pending`], the state of a
/// subscription its provider has not yet acknowledged.
///
/// Serde spells it in snake case: `"pending"`, `{"up":{"data":..}}`,
/// `{"down":{"cause":..}}` and `"ended"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SubscriptionState {
    /// Asked for, and not yet acknowledged by its provider on the current
    /// connection.
    #[default]
    Pending,
    /// Acknowledged, or data has arrived for it, on the current connection.
    Up {
        /// The state of the data the provider sends for it.
        data: MarketDataState,
    },
    /// Not served for now; it may come up again.
    Down {
        /// Why it is down.
        cause: DownCause,
    },
    /// Over for good: unsubscribed, or ended by its provider.
    Ended,
}

/// Why a subscription is [`SubscriptionState::Down`].
///
/// The set is closed on purpose: a new cause is a break every consumer and
/// every wire encoding must answer. Serde spells it in snake case:
/// `{"provider":<cause>}`, `"link"` and `"refused"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DownCause {
    /// Its provider's connection is down, or its provider failed it, for the
    /// [`DisconnectCause`] given.
    Provider(DisconnectCause),
    /// The link between the consumer and the process serving it is down.
    Link,
    /// The process serving it refused it.
    Refused,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct GapSpan {
    pub from_source_ts: Timestamp,
    pub to_source_ts: Timestamp,
}

impl GapSpan {
    /// The span from `from_source_ts` to `to_source_ts`.
    ///
    /// # Arguments
    ///
    /// * `from_source_ts` - where the span starts, included.
    /// * `to_source_ts` - where the span ends, excluded.
    #[must_use]
    pub const fn new(from_source_ts: Timestamp, to_source_ts: Timestamp) -> Self {
        Self {
            from_source_ts,
            to_source_ts,
        }
    }
}

#[cfg(test)]
mod serde_tests {
    #[test]
    fn gap_span_new_holds_both_ends() {
        let span = GapSpan::new(Timestamp(1), Timestamp(2));
        assert_eq!(span.from_source_ts, Timestamp(1));
        assert_eq!(span.to_source_ts, Timestamp(2));
    }

    use super::{
        BarInterval, Control, ControlKind, DisconnectCause, DownCause, ErrorOrigin, EventKind,
        FanoutId, GapSpan, MarketDataState, MarketEvent, Seq, SubscriptionState, Timestamp,
    };
    use crate::{ControlTag, Instrument, ProviderId, SubscriptionRef};

    fn aapl() -> Instrument {
        Instrument::from_static(ProviderId::from_static("p"), "AAPL")
    }

    /// A subscription's state, and why it is down, read in snake case on the
    /// JSON wires, and read back.
    #[test]
    fn a_subscription_state_is_snake_case_json() {
        let cases = [
            (SubscriptionState::Pending, serde_json::json!("pending")),
            (
                SubscriptionState::Up {
                    data: MarketDataState::Delayed,
                },
                serde_json::json!({ "up": { "data": "delayed" } }),
            ),
            (
                SubscriptionState::Down {
                    cause: DownCause::Provider(DisconnectCause::CompanionUnreachable),
                },
                serde_json::json!({ "down": { "cause": { "provider": "companion_unreachable" } } }),
            ),
            (
                SubscriptionState::Down {
                    cause: DownCause::Link,
                },
                serde_json::json!({ "down": { "cause": "link" } }),
            ),
            (
                SubscriptionState::Down {
                    cause: DownCause::Refused,
                },
                serde_json::json!({ "down": { "cause": "refused" } }),
            ),
            (SubscriptionState::Ended, serde_json::json!("ended")),
        ];
        for (state, json) in cases {
            assert_eq!(serde_json::to_value(state).unwrap(), json, "{state:?}");
            assert_eq!(
                serde_json::from_value::<SubscriptionState>(json).unwrap(),
                state
            );
        }
    }

    /// A fan-out error is about no one subscription, so it names no pair
    /// even when a peer sends it with a `subscription`.
    #[test]
    fn a_fanout_error_names_no_pair() {
        let mut json = serde_json::to_value(ControlKind::subscription_error(
            aapl(),
            EventKind::Trade,
            "x",
        ))
        .unwrap();
        json["ProviderError"]["origin"] = serde_json::Value::from("fanout");
        let kind: ControlKind = serde_json::from_value(json.clone()).unwrap();
        assert!(
            matches!(
                kind,
                ControlKind::ProviderError {
                    origin: ErrorOrigin::Fanout(_),
                    ..
                }
            ),
            "{json}"
        );
        assert_eq!(kind.subscription(), None, "{json}");
    }

    fn aapl_trades() -> SubscriptionRef {
        SubscriptionRef {
            instrument: aapl(),
            kind: EventKind::Trade,
        }
    }

    #[test]
    fn a_control_names_its_subscription_unless_it_closes_the_session() {
        let stream = ControlKind::Stream {
            subscription: aapl_trades(),
            state: SubscriptionState::Pending,
        };
        assert_eq!(stream.subscription(), Some(&aapl_trades()));
        let gap = ControlKind::Gap {
            subscription: aapl_trades(),
            span: None,
        };
        assert_eq!(gap.subscription(), Some(&aapl_trades()));
        let refused = ControlKind::subscription_error(aapl(), EventKind::Trade, "refused");
        assert_eq!(refused.subscription(), Some(&aapl_trades()));
        assert_eq!(
            ControlKind::fanout_error(ProviderId::from_static("p"), "down").subscription(),
            None
        );
        assert_eq!(ControlKind::SessionClosing.subscription(), None);
    }

    #[test]
    fn a_control_has_the_tag_of_its_kind_and_an_error_none() {
        let stream = ControlKind::Stream {
            subscription: aapl_trades(),
            state: SubscriptionState::Ended,
        };
        assert_eq!(stream.tag(), Some(ControlTag::Stream));
        let gap = ControlKind::Gap {
            subscription: aapl_trades(),
            span: Some(GapSpan::new(Timestamp(1), Timestamp(2))),
        };
        assert_eq!(gap.tag(), Some(ControlTag::Gap));
        assert_eq!(
            ControlKind::SessionClosing.tag(),
            Some(ControlTag::SessionClosing)
        );
        assert_eq!(
            ControlKind::fanout_error(ProviderId::from_static("p"), "down").tag(),
            None
        );
    }

    /// A stream state and a gap round-trip, naming their provider once,
    /// inside their subscription's instrument.
    #[test]
    fn a_stream_state_and_a_gap_round_trip_through_their_subscription() {
        let gap: ControlKind = serde_json::from_str(
            r#"{"Gap":{"subscription":{"instrument":{"provider":"p","symbol":"AAPL"},"kind":"trade"},"span":{"from_source_ts":1,"to_source_ts":2}}}"#,
        )
        .unwrap();
        assert_eq!(gap.subscription(), Some(&aapl_trades()));
        for kind in [
            gap,
            ControlKind::Gap {
                subscription: aapl_trades(),
                span: None,
            },
            ControlKind::Stream {
                subscription: aapl_trades(),
                state: SubscriptionState::Down {
                    cause: DownCause::Provider(DisconnectCause::Unauthenticated),
                },
            },
        ] {
            let json = serde_json::to_string(&kind).unwrap();
            assert_eq!(serde_json::from_str::<ControlKind>(&json).unwrap(), kind);
        }
    }

    /// A provider error spells its provider as the id's text, and an
    /// ill-formed id does not read.
    #[test]
    fn a_provider_error_names_its_provider_by_a_well_formed_id() {
        let text =
            r#"{"ProviderError":{"provider":"alpaca","message":"x","origin":"subscription"}}"#;
        let kind: ControlKind = serde_json::from_str(text).unwrap();
        assert_eq!(serde_json::to_string(&kind).unwrap(), text);
        let ill_formed = text.replace("alpaca", "Alpaca");
        assert!(
            serde_json::from_str::<ControlKind>(&ill_formed).is_err(),
            "{ill_formed}"
        );
    }

    /// A subscription error names the provider of the instrument it is about.
    #[test]
    fn a_subscription_error_names_its_instruments_provider() {
        let refused = ControlKind::subscription_error(aapl(), EventKind::Trade, "refused");
        assert!(
            matches!(&refused, ControlKind::ProviderError { provider, .. } if provider.as_str() == "p"),
            "{refused:?}"
        );
    }

    #[test]
    fn market_data_state_is_named_in_snake_case_on_the_wire() {
        assert_eq!(
            serde_json::to_string(&MarketDataState::Delayed).unwrap(),
            "\"delayed\""
        );
    }

    #[test]
    fn delayed_frozen_is_named_delayed_frozen_on_the_wire() {
        assert_eq!(
            serde_json::to_string(&MarketDataState::DelayedFrozen).unwrap(),
            "\"delayed_frozen\""
        );
        let state: MarketDataState = serde_json::from_str("\"delayed_frozen\"").unwrap();
        assert_eq!(state, MarketDataState::DelayedFrozen);
    }

    #[test]
    fn a_pair_told_no_state_reads_as_unknown() {
        assert_eq!(MarketDataState::default(), MarketDataState::Unknown);
    }

    #[test]
    fn an_unknown_market_data_state_is_told_as_unknown() {
        assert_eq!(
            serde_json::to_string(&MarketDataState::Unknown).unwrap(),
            "\"unknown\""
        );
        let state: MarketDataState = serde_json::from_str("\"not_a_state_yet\"").unwrap();
        assert_eq!(state, MarketDataState::Unknown);
    }

    #[test]
    fn provider_error_origin_defaults_on_old_frames() {
        let old = r#"{"ProviderError":{"provider":"p","message":"HTTP 403"}}"#;
        let kind: ControlKind = serde_json::from_str(old).unwrap();
        assert!(matches!(
            kind,
            ControlKind::ProviderError {
                origin: ErrorOrigin::Subscription,
                subscription: None,
                ..
            }
        ));
    }

    #[test]
    fn a_subscription_error_names_its_pair_on_the_wire() {
        let error = ControlKind::subscription_error(
            aapl(),
            EventKind::Bar(BarInterval::OneDay),
            "HTTP 403",
        );
        let json = serde_json::to_string(&error).unwrap();
        let back: ControlKind = serde_json::from_str(&json).unwrap();
        assert_eq!(back, error);
        assert!(matches!(
            back,
            ControlKind::ProviderError {
                subscription: Some(SubscriptionRef {
                    kind: EventKind::Bar(BarInterval::OneDay),
                    ..
                }),
                ..
            }
        ));
    }

    #[test]
    fn provider_error_round_trips_with_its_origin() {
        let subscription = ControlKind::subscription_error(aapl(), EventKind::Trade, "HTTP 403");
        let json = serde_json::to_string(&subscription).unwrap();
        assert_eq!(
            serde_json::from_str::<ControlKind>(&json).unwrap(),
            subscription
        );

        let json = serde_json::to_string(&ControlKind::fanout_error(
            ProviderId::from_static("p"),
            "HTTP 403",
        ))
        .unwrap();
        assert!(matches!(
            serde_json::from_str::<ControlKind>(&json).unwrap(),
            ControlKind::ProviderError {
                origin: ErrorOrigin::Fanout(_),
                ..
            }
        ));
    }

    /// A fan-out's id has no wire form: the origin serializes as its tag, and
    /// each deserialized copy takes an id of this process, so it cannot
    /// collide with one made here.
    #[test]
    fn a_deserialized_fanout_takes_a_fresh_local_id() {
        let sent = ErrorOrigin::Fanout(FanoutId::next());
        let json = serde_json::to_string(&sent).unwrap();
        assert_eq!(json, r#""fanout""#);

        let first: ErrorOrigin = serde_json::from_str(&json).unwrap();
        let second: ErrorOrigin = serde_json::from_str(&json).unwrap();
        assert!(matches!(first, ErrorOrigin::Fanout(_)), "{first:?}");
        assert_ne!(first, sent);
        assert_ne!(first, second);
        assert_eq!(
            serde_json::from_str::<ErrorOrigin>(r#""subscription""#).unwrap(),
            ErrorOrigin::Subscription
        );
    }

    #[test]
    fn fanout_ids_are_distinct() {
        assert_ne!(FanoutId::next(), FanoutId::next());
    }

    #[test]
    fn disconnect_cause_wire_names_are_stable() {
        for (cause, wire) in [
            (DisconnectCause::Error, "\"error\""),
            (DisconnectCause::Unauthenticated, "\"unauthenticated\""),
            (
                DisconnectCause::CompanionUnreachable,
                "\"companion_unreachable\"",
            ),
            (DisconnectCause::Disabled, "\"disabled\""),
        ] {
            let json = serde_json::to_string(&cause).unwrap();
            assert_eq!(json, wire);
            assert_eq!(
                serde_json::from_str::<DisconnectCause>(&json).unwrap(),
                cause
            );
        }
    }

    #[test]
    fn a_control_has_no_seq() {
        let subscription = aapl_trades();
        for kind in [
            ControlKind::Stream {
                subscription: subscription.clone(),
                state: SubscriptionState::Pending,
            },
            ControlKind::Gap {
                subscription: subscription.clone(),
                span: None,
            },
            ControlKind::SessionClosing,
            ControlKind::fanout_error(ProviderId::from_static("p"), "down"),
        ] {
            let ev = MarketEvent::Control(Control {
                at: Timestamp(1),
                kind,
            });
            assert_eq!(ev.seq(), None, "{ev:?}");
        }
    }

    #[test]
    fn seq_round_trips_transparently() {
        let json = serde_json::to_string(&Seq(42)).unwrap();
        assert_eq!(json, "42");
        assert_eq!(serde_json::from_str::<Seq>(&json).unwrap(), Seq(42));
    }

    #[test]
    fn event_kind_round_trips() {
        for k in [
            EventKind::Trade,
            EventKind::Quote,
            EventKind::Bar(BarInterval::OneMinute),
            EventKind::Bar(BarInterval::OneDay),
        ] {
            let json = serde_json::to_string(&k).unwrap();
            assert_eq!(serde_json::from_str::<EventKind>(&json).unwrap(), k);
        }
    }

    #[test]
    fn gap_span_round_trips() {
        let g = GapSpan {
            from_source_ts: Timestamp(100),
            to_source_ts: Timestamp(200),
        };
        let json = serde_json::to_string(&g).unwrap();
        assert_eq!(serde_json::from_str::<GapSpan>(&json).unwrap(), g);
    }

    #[test]
    fn event_kind_enumerate_covers_the_full_kind_space() {
        let kinds: Vec<EventKind> = EventKind::enumerate().collect();
        // Trade + Quote + one Bar per interval.
        assert_eq!(kinds.len(), 2 + BarInterval::ALL.len());
        assert!(kinds.contains(&EventKind::Trade));
        assert!(kinds.contains(&EventKind::Quote));
        for interval in BarInterval::ALL {
            assert!(kinds.contains(&EventKind::Bar(interval)));
        }
        // No duplicates.
        let mut dedup = kinds.clone();
        dedup.sort_unstable();
        dedup.dedup();
        assert_eq!(dedup.len(), kinds.len());
    }
}

#[cfg(test)]
mod text_tests {
    use super::{BarInterval, EventKind, UnknownBarInterval, UnknownEventKind};

    #[test]
    fn event_kind_serializes_as_its_text() {
        let kind = EventKind::Bar(BarInterval::OneMinute);
        assert_eq!(serde_json::to_string(&kind).unwrap(), "\"bar1m\"");
        assert_eq!(
            serde_json::to_string(&EventKind::Trade).unwrap(),
            "\"trade\""
        );
        assert_eq!(
            serde_json::from_str::<EventKind>("\"bar1m\"").unwrap(),
            kind
        );
        assert!(serde_json::from_str::<EventKind>("\"Trade\"").is_err());
    }

    #[test]
    fn bar_interval_serializes_as_its_text() {
        let interval = BarInterval::OneMinute;
        assert_eq!(serde_json::to_string(&interval).unwrap(), "\"1m\"");
        assert_eq!(
            serde_json::from_str::<BarInterval>("\"1m\"").unwrap(),
            interval
        );
        assert!(serde_json::from_str::<BarInterval>("\"OneMinute\"").is_err());
    }

    #[test]
    fn surface_serializes_as_its_text() {
        use super::Surface;
        for (surface, json) in [
            (Surface::Live, "\"live\""),
            (Surface::History, "\"history\""),
        ] {
            assert_eq!(serde_json::to_string(&surface).unwrap(), json);
            assert_eq!(serde_json::from_str::<Surface>(json).unwrap(), surface);
        }
        for surface in Surface::ALL {
            assert_eq!(surface.to_string().parse(), Ok(surface));
        }
        assert_eq!("Live".parse::<Surface>(), Err(super::UnknownSurface));
        let err = serde_json::from_str::<Surface>("\"Live\"").unwrap_err();
        assert!(err.to_string().contains("unknown surface `Live`"), "{err}");
    }

    #[test]
    fn an_unknown_kind_text_is_a_serde_error() {
        let err = serde_json::from_str::<EventKind>("\"bar2m\"").unwrap_err();
        assert!(err.to_string().contains("bar2m"), "{err}");
    }

    #[test]
    fn a_bar_interval_has_its_text() {
        let texts = ["1s", "1m", "5m", "15m", "1h", "1d"];
        for (interval, text) in BarInterval::ALL.into_iter().zip(texts) {
            assert_eq!(interval.to_string(), text);
            assert_eq!(text.parse(), Ok(interval));
        }
    }

    #[test]
    fn an_event_kind_has_its_text() {
        assert_eq!(EventKind::Trade.to_string(), "trade");
        assert_eq!(EventKind::Quote.to_string(), "quote");
        assert_eq!(EventKind::Bar(BarInterval::OneMinute).to_string(), "bar1m");
        assert_eq!(EventKind::Bar(BarInterval::OneDay).to_string(), "bar1d");
        assert_eq!(
            "bar15m".parse(),
            Ok(EventKind::Bar(BarInterval::FifteenMinute))
        );
    }

    #[test]
    fn every_kind_and_interval_round_trips_through_text() {
        for interval in BarInterval::ALL {
            assert_eq!(interval.to_string().parse(), Ok(interval));
        }
        for kind in EventKind::enumerate() {
            assert_eq!(kind.to_string().parse(), Ok(kind));
        }
    }

    #[test]
    fn a_bar_kinds_text_is_bar_then_its_intervals() {
        for interval in BarInterval::ALL {
            assert_eq!(
                EventKind::Bar(interval).to_string(),
                format!("bar{interval}")
            );
        }
    }

    #[test]
    fn a_kind_and_an_interval_pad_to_a_format_width() {
        assert_eq!(format!("[{:>7}]", EventKind::Trade), "[  trade]");
        assert_eq!(
            format!("[{:<7}]", EventKind::Bar(BarInterval::OneDay)),
            "[bar1d  ]"
        );
        assert_eq!(format!("[{:^5}]", BarInterval::FifteenMinute), "[ 15m ]");
    }

    #[test]
    fn other_text_is_an_unknown_bar_interval() {
        for text in ["", "1M", "1min", "2m", " 1m", "1m ", "01m", "m", "1"] {
            assert_eq!(
                text.parse::<BarInterval>(),
                Err(UnknownBarInterval),
                "{text:?}"
            );
        }
        assert_eq!(UnknownBarInterval.to_string(), "unknown bar interval");
    }

    #[test]
    fn other_text_is_an_unknown_event_kind() {
        for text in [
            "", "Trade", "trades", " trade", "quote ", "bar", "bar2m", "bar 1m", "Bar1m", "1m",
            "bar1m1m",
        ] {
            assert_eq!(text.parse::<EventKind>(), Err(UnknownEventKind), "{text:?}");
        }
        assert_eq!(UnknownEventKind.to_string(), "unknown event kind");
    }
}
