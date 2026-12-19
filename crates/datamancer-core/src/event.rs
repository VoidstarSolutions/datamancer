//! Public event model.
//!
//! Datamancer's output is a stream of [`MarketEvent`], ordered within each
//! `(instrument, kind)` pair by [`Seq`] and interleaved across pairs. Variants
//! cover live and historical market data plus in-band [`Control`] entries for
//! connectivity, subscription state, and gap reporting.

use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::{Instrument, Price, ProviderId, Quantity};

/// A per-`(instrument, kind)` ordering identifier stamped **once at the
/// source** of that pair's authoritative session, in the session's canonical
/// delivery order, before any sink.
///
/// **The sole ordering field for the stream.** Invariants:
///
/// - **Per `(instrument, kind)`, not global.** `seq` orders one pair's stream;
///   there is no order across pairs. The multiplex ordering key is
///   `(instrument, kind, seq)`. A [`ControlKind::Gap`] names the instrument
///   only, so with two kinds on one instrument it does not say which kind.
/// - **Stamped at the source.** The authoritative controller assigns `seq` once,
///   in delivery order, before the event reaches any sink — so it is a property
///   of the shared stream, not of a particular consumer's poll timing.
/// - **Identical across a pair's consumers.** Every consumer of one pair's
///   authoritative stream observes the same `(seq, source_ts)` for each event.
/// - **Controls occupy slots.** In-band [`Control`] events are stamped here too,
///   so they consume a `seq` slot like data events.
/// - **Holes are real.** A consumer that loses data (a resume-buffer or
///   backfill-seam overflow) observes a real `seq` hole, surfaced in-band as
///   [`ControlKind::Gap`]. In a client session's stream as the session
///   delivers it, a hole with no `Gap` is one of these, and only the first
///   two are loss (a transport that carries the stream on may add holes of
///   its own, see its docs):
///   - events still unread in a stream's channel when its consumer drops it
///     are gone, and the next stream goes on past their slots;
///   - with two kinds on one instrument, what a detached client's resume
///     buffer evicted of both folds into one `Gap` at the first evicted slot,
///     and the other kind's hole has no `Gap` at its slot;
///   - a connection control (`ProviderConnected`, `ProviderDisconnected`,
///     `ProviderError`) the client has already delivered for that provider,
///     on another instrument or earlier, is dropped and its slot stays empty.
///     For a [`ControlKind::ProviderError`] that means the copies of one
///     [`ErrorOrigin::Fanout`]: of them a client session delivers one, on
///     whichever subscription, and the others' slots stay empty. A copy
///     handed to the consumer's stream is the delivered one even if that
///     stream is then dropped unread. The session remembers a bounded
///     number of delivered fan-outs, so a copy that arrives long after may
///     be delivered again. An [`ErrorOrigin::Subscription`] error is never
///     dropped as a copy of another;
///   - a connection control or `SubscriptionChanged` that a detached client's
///     resume buffer evicted is gone and its slot stays empty, with no `Gap`
///     since no data was lost; the diagnostics plane still carries the
///     provider's connection and the subscription state. Of the
///     [`ControlKind::MarketDataState`]s it evicted, the last of each pair is delivered
///     when the client re-attaches, with its original `seq`, and only the
///     older ones' slots stay empty; a pair whose subscription ended while
///     the client was detached is the exception, and its evicted states are
///     gone with it;
///   - a joiner's stream opens with the session's last
///     [`ControlKind::MarketDataState`] and its subscription's latest state,
///     each replayed with its original `seq` and in `seq` order, and goes on
///     from the session's current `seq`. The subscription's state is the
///     last [`ControlKind::SubscriptionChanged`] or subscription error the
///     provider sent, so an acknowledgement a later end or failure overtook
///     is not replayed; a failed history fetch's error is not the
///     subscription's state and is never replayed; before the provider says
///     anything of the subscription there is none;
///   - a `seed: false` joiner that joins while the latest-value seed is
///     pending starts after the seed's slot. Of what the session delivers
///     before the seed settles, it is passed only the last data state, the
///     last subscription state and the last
///     [`ControlKind::ProviderConnected`] or
///     [`ControlKind::ProviderDisconnected`], replayed with their original `seq` when the
///     seed settles;
///   - a connection control, [`ControlKind::SubscriptionChanged`] or
///     [`ControlKind::MarketDataState`] that met a full consumer channel, and was superseded by a newer one for the
///     same provider, instrument or pair before the channel had room, is
///     dropped and its slot stays empty;
///   - a subscription error that met a full consumer channel, with 64 newer
///     ones owed to it before the channel had room, is dropped and its slot
///     stays empty.
/// - **`SYNTHETIC` is exempt.** [`Seq::SYNTHETIC`] tags out-of-band synthetic
///   control events and is exempt from per-`(instrument, kind)` monotonicity.
///
/// In a live session `seq` is assigned in arrival order; for historical fetch
/// it is assigned in source-timestamp order during fetch, so `seq` order
/// matches market order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Seq(pub u64);

impl Seq {
    /// Sentinel `seq` for synthetic control events that do not belong to an
    /// authoritative stream's monotonic order (e.g. per-client controls minted
    /// outside the source counter). `Seq(u64::MAX)` is **reserved**: the source
    /// counter stamps only in `[0, u64::MAX - 1]` and treats the reservation
    /// boundary as counter exhaustion, so this value never collides with a
    /// stamped event. It is exempt from per-`(instrument, kind)` monotonicity.
    pub const SYNTHETIC: Seq = Seq(u64::MAX);
}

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
    /// The per-`(instrument, kind)` ordering field. A control stamped
    /// [`Seq::SYNTHETIC`] is in no pair's order. Any other control takes a slot
    /// in one pair's order, and [`ControlKind::pair`] says which pair it
    /// names, if any; the rest occupy an unnamed pair's slot.
    /// `None` is reserved for future metadata-only entries; nothing returns it
    /// today.
    #[must_use]
    #[allow(
        clippy::unnecessary_wraps,
        reason = "Option is forward-compat: future metadata-only control entries will return None"
    )]
    pub fn seq(&self) -> Option<Seq> {
        match self {
            MarketEvent::Trade(t) => Some(t.seq),
            MarketEvent::Quote(q) => Some(q.seq),
            MarketEvent::Bar(b) => Some(b.seq),
            MarketEvent::Control(c) => Some(c.seq),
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
#[derive(Debug, Clone, PartialEq)]
pub struct Control {
    pub source_ts: Timestamp,
    pub rx_ts: Timestamp,
    pub seq: Seq,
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

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ControlKind {
    /// Provider connection established or re-established.
    ProviderConnected {
        /// The provider whose connection this is.
        provider: ProviderId,
    },
    /// Provider connection lost; a reconnect attempt is scheduled or in flight.
    ProviderDisconnected {
        /// The provider whose connection this is.
        provider: ProviderId,
        reason: String,
        /// Classified cause; `Error` on frames that predate the field.
        #[serde(default)]
        cause: DisconnectCause,
    },
    /// Subscription state changed (acknowledged by the provider). Each
    /// session subscribes to exactly one `(instrument, kind)` pair, so the
    /// notification carries the same shape; the instrument names the
    /// provider.
    SubscriptionChanged {
        instrument: Instrument,
        kind: EventKind,
        active: bool,
    },
    /// Datamancer detected a gap in a provider's stream (sequence break,
    /// dropped messages, or a reconnect with missed window). It names the
    /// instrument only, so with two kinds on one instrument it does not say
    /// which kind. The instrument names the provider.
    Gap {
        instrument: Instrument,
        span: GapSpan,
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
    /// The state of the data the instrument's provider sends for one
    /// `(instrument, kind)` pair. It names its pair, so a consumer of a
    /// multiplexed stream holds the last one per pair; that is all a consumer
    /// needs, whether or not it hears connection controls.
    ///
    /// - **When.** Sent to each subscribed pair when the pair's state is first
    ///   known on a connection and whenever it changes, including after a
    ///   reconnect re-subscribes. A late joiner of a shared pair is told the
    ///   last one.
    /// - **Lifetime.** A state holds for the connection it was told on and
    ///   ends with it: when the provider disconnects, each subscribed pair told
    ///   a state other than [`MarketDataState::Unknown`] is told `Unknown`,
    ///   after the [`ControlKind::ProviderDisconnected`].
    /// - **None yet.** A pair told no state has the
    ///   [default](MarketDataState::default) state, `Unknown`; it is not to be
    ///   read as real-time.
    /// - **Order.** Its position relative to the pair's
    ///   [`ControlKind::SubscriptionChanged`] `{ active: true }` is not
    ///   promised, and a consumer must not rely on it.
    /// - **Loss.** A state control left unread in a stream the consumer
    ///   dropped is lost like any other event and is not told again, so the
    ///   state held can be out of date until the next one.
    ///
    /// # Examples
    ///
    /// Hold the last state per pair, and read a pair not yet heard from as
    /// the default:
    ///
    /// ```
    /// use std::collections::HashMap;
    ///
    /// use datamancer_core::{
    ///     Control, ControlKind, EventKind, Instrument, MarketDataState, MarketEvent,
    ///     ProviderId, Seq, Timestamp,
    /// };
    ///
    /// type States = HashMap<(Instrument, EventKind), MarketDataState>;
    ///
    /// fn hold(states: &mut States, event: &MarketEvent) {
    ///     if let MarketEvent::Control(Control {
    ///         kind: ControlKind::MarketDataState { instrument, kind, state },
    ///         ..
    ///     }) = event
    ///     {
    ///         states.insert((instrument.clone(), *kind), *state);
    ///     }
    /// }
    ///
    /// fn state_of(states: &States, pair: &(Instrument, EventKind)) -> MarketDataState {
    ///     states.get(pair).copied().unwrap_or_default()
    /// }
    ///
    /// let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
    /// let pair = (aapl, EventKind::Trade);
    /// let mut states = States::new();
    /// assert_eq!(state_of(&states, &pair), MarketDataState::Unknown);
    ///
    /// let delayed = MarketEvent::Control(Control {
    ///     source_ts: Timestamp(0),
    ///     rx_ts: Timestamp(0),
    ///     seq: Seq(0),
    ///     kind: ControlKind::MarketDataState {
    ///         instrument: pair.0.clone(),
    ///         kind: pair.1,
    ///         state: MarketDataState::Delayed,
    ///     },
    /// });
    /// hold(&mut states, &delayed);
    /// assert_eq!(state_of(&states, &pair), MarketDataState::Delayed);
    /// ```
    MarketDataState {
        /// The instrument whose data this describes; it names the provider.
        instrument: Instrument,
        /// The event kind whose data this describes.
        kind: EventKind,
        /// The data's state, a [`MarketDataState`].
        state: MarketDataState,
    },
}

impl ControlKind {
    /// The `(instrument, kind)` pair this control names, if any.
    ///
    /// Three controls name one: [`ControlKind::SubscriptionChanged`],
    /// [`ControlKind::MarketDataState`], and a [`ControlKind::ProviderError`]
    /// from a subscription ([`ErrorOrigin::Subscription`]) that carries it.
    /// Every other control names none, including a fan-out error and a
    /// subscription error from a frame that predates the `subscription`
    /// field.
    #[must_use]
    pub fn pair(&self) -> Option<(&Instrument, EventKind)> {
        match self {
            Self::SubscriptionChanged {
                instrument, kind, ..
            }
            | Self::MarketDataState {
                instrument, kind, ..
            } => Some((instrument, *kind)),
            Self::ProviderError {
                origin: ErrorOrigin::Subscription,
                subscription: Some(sub),
                ..
            } => Some((&sub.instrument, sub.kind)),
            Self::ProviderConnected { .. }
            | Self::ProviderDisconnected { .. }
            | Self::Gap { .. }
            | Self::ProviderError { .. }
            | Self::SessionClosing => None,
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
/// current, carried by [`ControlKind::MarketDataState`].
///
/// The set is closed on purpose: a new state is a break every consumer and
/// every wire encoding must answer, and [`MarketDataState::Unknown`] is what
/// a peer built before it reads.
///
/// The default is [`MarketDataState::Unknown`], the state of a pair told
/// none, so a consumer holding the last state per pair can read a pair it
/// has not heard from with `unwrap_or_default`.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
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
/// every wire encoding must answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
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
        BarInterval, ControlKind, DisconnectCause, ErrorOrigin, EventKind, FanoutId, GapSpan,
        MarketDataState, Seq, Timestamp,
    };
    use crate::{Instrument, ProviderId, SubscriptionRef};

    fn aapl() -> Instrument {
        Instrument::from_static(ProviderId::from_static("p"), "AAPL")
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
        assert_eq!(kind.pair(), None, "{json}");
    }

    #[test]
    fn a_control_names_its_pair_only_when_it_has_one() {
        let changed = ControlKind::SubscriptionChanged {
            instrument: aapl(),
            kind: EventKind::Trade,
            active: true,
        };
        assert_eq!(changed.pair(), Some((&aapl(), EventKind::Trade)));
        let state = ControlKind::MarketDataState {
            instrument: aapl(),
            kind: EventKind::Quote,
            state: MarketDataState::Delayed,
        };
        assert_eq!(state.pair(), Some((&aapl(), EventKind::Quote)));
        let refused = ControlKind::subscription_error(aapl(), EventKind::Trade, "refused");
        assert_eq!(refused.pair(), Some((&aapl(), EventKind::Trade)));
        assert_eq!(
            ControlKind::fanout_error(ProviderId::from_static("p"), "down").pair(),
            None
        );
        assert_eq!(
            ControlKind::ProviderConnected {
                provider: ProviderId::from_static("p")
            }
            .pair(),
            None
        );
        assert_eq!(ControlKind::SessionClosing.pair(), None);
    }

    /// A gap and a subscription change name their provider once, inside
    /// their instrument.
    #[test]
    fn a_gap_and_a_subscription_change_name_their_provider_through_their_instrument() {
        let gap: ControlKind = serde_json::from_str(
            r#"{"Gap":{"instrument":{"provider":"p","symbol":"AAPL"},"span":{"from_source_ts":1,"to_source_ts":2}}}"#,
        )
        .unwrap();
        assert!(matches!(&gap, ControlKind::Gap { instrument, .. } if *instrument == aapl()));
        let changed: ControlKind = serde_json::from_str(
            r#"{"SubscriptionChanged":{"instrument":{"provider":"p","symbol":"AAPL"},"kind":"trade","active":true}}"#,
        )
        .unwrap();
        assert_eq!(changed.pair(), Some((&aapl(), EventKind::Trade)));
    }

    /// A connection control spells its provider as the id's text, and an
    /// ill-formed id does not read.
    #[test]
    fn a_connection_control_names_its_provider_by_a_well_formed_id() {
        for text in [
            r#"{"ProviderConnected":{"provider":"alpaca"}}"#,
            r#"{"ProviderDisconnected":{"provider":"alpaca","reason":"x","cause":"error"}}"#,
            r#"{"ProviderError":{"provider":"alpaca","message":"x","origin":"subscription"}}"#,
        ] {
            let kind: ControlKind = serde_json::from_str(text).unwrap();
            assert_eq!(serde_json::to_string(&kind).unwrap(), text);
            let ill_formed = text.replace("alpaca", "Alpaca");
            assert!(
                serde_json::from_str::<ControlKind>(&ill_formed).is_err(),
                "{ill_formed}"
            );
        }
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
    fn market_data_state_is_named_by_its_variant_on_the_wire() {
        assert_eq!(
            serde_json::to_string(&MarketDataState::Delayed).unwrap(),
            "\"Delayed\""
        );
    }

    #[test]
    fn delayed_frozen_is_named_delayed_frozen_on_the_wire() {
        assert_eq!(
            serde_json::to_string(&MarketDataState::DelayedFrozen).unwrap(),
            "\"DelayedFrozen\""
        );
        let state: MarketDataState = serde_json::from_str("\"DelayedFrozen\"").unwrap();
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
            "\"Unknown\""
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
    fn provider_disconnected_cause_defaults_on_old_frames() {
        // A pre-cycle-4 frame has no `cause`; it must parse as Error.
        let old = r#"{"ProviderDisconnected":{"provider":"p","reason":"ws closed"}}"#;
        let kind: ControlKind = serde_json::from_str(old).unwrap();
        assert!(matches!(
            kind,
            ControlKind::ProviderDisconnected {
                cause: DisconnectCause::Error,
                ..
            }
        ));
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
