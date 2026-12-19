//! The flat `#[repr(C)]` POD data payload and its logical <-> wire conversions.
//!
//! The body is a **flat struct of all possible fields** sized to the largest
//! variant rather than a `union`: union field access is `unsafe`, which would
//! break the crate's `#![forbid(unsafe_code)]`. The wasted bytes are acceptable
//! at this payload size.
//!
//! A control's tag in [`DataPayload::control_tag`] is core's [`ControlTag`]
//! code, from [`ControlKind::tag`]: this crate keeps no table of its own, and
//! a tag core does not know (the retired tag 3 among them) is refused on
//! decode. A control with no tag, a `ProviderError`, is **suppressed** here
//! — the provider's state rides the diagnostics plane only — so [`to_pod`]
//! returns `None` for it. `SessionClosing` is a bare tag routed to
//! [`SymbolId::CONNECTION`]; a subscription's `Gap` and `Stream` carry their
//! real [`SymbolId`], whose resolved [`Instrument`] names the provider, and
//! the subscription's kind in `sub_kind` and `interval`, as a bar's interval
//! rides `interval`.
//!
//! A `Stream` carries its state's [`StateCode`]: the tag in `active` and the
//! payload code (a market-data state or a down cause) in `a`, as core's
//! [`SubscriptionState::to_wire`] gives them; `sub_kind` and `interval` are
//! taken by the kind, so `a`, unused by a state, holds the code. A `Gap`
//! carries its span in `a` and `b`, and `active` says whether it has one.

use datamancer_core::{
    Bar, BarInterval, Control, ControlKind, ControlTag, EventKind, GapSpan, Instrument,
    MarketEvent, Price, Quantity, Quote, Seq, StateCode, SubscriptionRef, SubscriptionState,
    Timestamp, Trade,
};
use iceoryx2::prelude::ZeroCopySend;

use crate::symbol_table::{SymbolId, SymbolResolver, SymbolTable};

/// Top-level payload discriminant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PayloadKind {
    Trade = 0,
    Quote = 1,
    Bar = 2,
    Control = 3,
}

const BAR_TAG_TRADE: u8 = 0;
const BAR_TAG_QUOTE: u8 = 1;
const BAR_TAG_BAR: u8 = 2;

fn interval_to_tag(interval: BarInterval) -> u8 {
    match interval {
        BarInterval::OneSecond => 0,
        BarInterval::OneMinute => 1,
        BarInterval::FiveMinute => 2,
        BarInterval::FifteenMinute => 3,
        BarInterval::OneHour => 4,
        BarInterval::OneDay => 5,
    }
}

fn tag_to_interval(tag: u8) -> Option<BarInterval> {
    Some(match tag {
        0 => BarInterval::OneSecond,
        1 => BarInterval::OneMinute,
        2 => BarInterval::FiveMinute,
        3 => BarInterval::FifteenMinute,
        4 => BarInterval::OneHour,
        5 => BarInterval::OneDay,
        _ => return None,
    })
}

fn event_kind_to_tags(kind: EventKind) -> (u8, u8) {
    match kind {
        EventKind::Trade => (BAR_TAG_TRADE, 0),
        EventKind::Quote => (BAR_TAG_QUOTE, 0),
        EventKind::Bar(interval) => (BAR_TAG_BAR, interval_to_tag(interval)),
    }
}

fn tags_to_event_kind(kind_tag: u8, interval_tag: u8) -> Option<EventKind> {
    Some(match kind_tag {
        BAR_TAG_TRADE => EventKind::Trade,
        BAR_TAG_QUOTE => EventKind::Quote,
        BAR_TAG_BAR => EventKind::Bar(tag_to_interval(interval_tag)?),
        _ => return None,
    })
}

/// The flat, fixed-size, `Copy` wire record. All variants share one layout;
/// only the fields meaningful for `kind` (and `control_tag` when `kind` is
/// `Control`) are populated. A data event's timestamp/order fields
/// (`source_ts`, `rx_ts`, `seq`) are preserved end-to-end. A control takes
/// no `seq`: its time rides `source_ts` and `rx_ts` alike, and `seq` is 0
/// and read by no one. The slot stays because the layout is one for every
/// kind: a data event needs it, and a record per kind would be a union,
/// which this crate's `forbid(unsafe_code)` rules out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ZeroCopySend)]
#[repr(C)]
pub struct DataPayload {
    /// [`PayloadKind`] discriminant.
    pub kind: u8,
    /// Core's [`ControlTag`] code (only when `kind == Control`).
    pub control_tag: u8,
    /// Bar interval tag (Bar variant), or the bar interval of a
    /// [`ControlKind::Stream`]'s or [`ControlKind::Gap`]'s subscription.
    pub interval: u8,
    /// A [`ControlKind::Stream`]'s or [`ControlKind::Gap`]'s subscription's
    /// [`EventKind`] tag.
    pub sub_kind: u8,
    /// A `Stream`'s state tag, or whether a `Gap` carries its span (0/1).
    pub active: u8,
    /// Symbol handle; [`SymbolId::CONNECTION`] for connection-scoped controls.
    pub symbol: SymbolId,
    pub seq: u64,
    pub source_ts: i64,
    pub rx_ts: i64,
    /// Trade price / Quote bid / Bar open / Gap `from_source_ts` /
    /// a [`ControlKind::Stream`]'s state payload code.
    pub a: i64,
    /// Quote ask / Bar high / Gap `to_source_ts`.
    pub b: i64,
    /// Bar low.
    pub c: i64,
    /// Bar close.
    pub d: i64,
    /// Trade size / Quote `bid_size` / Bar volume, in raw `Quantity` units
    /// (1e-9 of a base unit). Layout is unchanged from the pre-`Quantity`
    /// `u64`; only the interpretation is now fixed-point — which is exactly
    /// why the service names embed [`WIRE_VERSION`](crate::WIRE_VERSION):
    /// a mixed-version peer must fail to attach, not read 1e9x-wrong sizes.
    /// The same constant also versions the name shape itself (v3 scoped
    /// every per-client name by the daemon's prefix), so it moves for either.
    pub size0: u64,
    /// Quote `ask_size`, in raw `Quantity` units (1e-9 of a base unit).
    pub size1: u64,
}

/// The payload's size, fixed by the wire version: a change to it is a change
/// of layout, which needs a new [`WIRE_VERSION`](crate::WIRE_VERSION).
const _: () = assert!(size_of::<DataPayload>() == 88);

impl DataPayload {
    fn blank(kind: PayloadKind, symbol: SymbolId, source_ts: i64, rx_ts: i64, seq: u64) -> Self {
        Self {
            kind: kind as u8,
            control_tag: 0,
            interval: 0,
            sub_kind: 0,
            active: 0,
            symbol,
            seq,
            source_ts,
            rx_ts,
            a: 0,
            b: 0,
            c: 0,
            d: 0,
            size0: 0,
            size1: 0,
        }
    }
}

/// Convert a logical event to its wire payload, interning its instrument.
///
/// Returns `None` for a `ProviderError`, which is **suppressed on the data
/// plane**; the provider's state surfaces on the diagnostics plane instead. Also
/// `None` for a `MarketEvent` variant newer than this transport build.
pub fn to_pod(ev: &MarketEvent, table: &mut SymbolTable) -> Option<DataPayload> {
    let payload = match ev {
        MarketEvent::Trade(t) => {
            let symbol = table.intern(&t.instrument);
            let mut p = DataPayload::blank(
                PayloadKind::Trade,
                symbol,
                t.source_ts.0,
                t.rx_ts.0,
                t.seq.0,
            );
            p.a = t.price.0;
            p.size0 = t.size.raw();
            p
        }
        MarketEvent::Quote(q) => {
            let symbol = table.intern(&q.instrument);
            let mut p = DataPayload::blank(
                PayloadKind::Quote,
                symbol,
                q.source_ts.0,
                q.rx_ts.0,
                q.seq.0,
            );
            p.a = q.bid.0;
            p.b = q.ask.0;
            p.size0 = q.bid_size.raw();
            p.size1 = q.ask_size.raw();
            p
        }
        MarketEvent::Bar(b) => {
            let symbol = table.intern(&b.instrument);
            let mut p =
                DataPayload::blank(PayloadKind::Bar, symbol, b.source_ts.0, b.rx_ts.0, b.seq.0);
            p.interval = interval_to_tag(b.interval);
            p.a = b.open.0;
            p.b = b.high.0;
            p.c = b.low.0;
            p.d = b.close.0;
            p.size0 = b.volume.raw();
            p
        }
        MarketEvent::Control(c) => return control_to_pod(c, table),
        // `MarketEvent` is `#[non_exhaustive]`: a future data variant is not
        // known to this transport version, so it is not forwarded on the data
        // plane (it would surface via a newer transport build).
        _ => return None,
    };
    Some(payload)
}

fn control_to_pod(c: &Control, table: &mut SymbolTable) -> Option<DataPayload> {
    // No tag: free text, suppressed on the data plane.
    let tag = c.kind.tag()?;
    let blank = |symbol: SymbolId| {
        let mut p = DataPayload::blank(PayloadKind::Control, symbol, c.at.0, c.at.0, 0);
        p.control_tag = tag.to_wire();
        p
    };
    let payload = match &c.kind {
        // Unreachable: `tag()` above returned `None` for it. The arm is here
        // so the match stays exhaustive.
        ControlKind::ProviderError { .. } => return None,
        ControlKind::SessionClosing => blank(SymbolId::CONNECTION),
        ControlKind::Gap { subscription, span } => {
            let mut p = blank(table.intern(&subscription.instrument));
            (p.sub_kind, p.interval) = event_kind_to_tags(subscription.kind);
            if let Some(span) = span {
                p.active = 1;
                p.a = span.from_source_ts.0;
                p.b = span.to_source_ts.0;
            }
            p
        }
        ControlKind::Stream {
            subscription,
            state,
        } => {
            let mut p = blank(table.intern(&subscription.instrument));
            (p.sub_kind, p.interval) = event_kind_to_tags(subscription.kind);
            let code = state.to_wire();
            p.active = code.tag;
            p.a = i64::from(code.payload);
            p
        }
    };
    Some(payload)
}

/// Error reconstructing a logical event from a wire payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FromPodError {
    /// The payload's `symbol` has no announcement yet; the subscriber must hold
    /// the sample until its [`SymbolAnnouncement`](crate::SymbolAnnouncement)
    /// arrives.
    Unresolved(SymbolId),
    /// A discriminant byte did not map to a known variant.
    BadDiscriminant,
}

impl std::fmt::Display for FromPodError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unresolved(id) => write!(f, "unresolved symbol id {}", id.0),
            Self::BadDiscriminant => f.write_str("unknown payload discriminant"),
        }
    }
}

impl std::error::Error for FromPodError {}

fn resolve(resolver: &SymbolResolver, id: SymbolId) -> Result<&Instrument, FromPodError> {
    resolver.resolve(id).ok_or(FromPodError::Unresolved(id))
}

/// Reconstruct a logical event from a wire payload, resolving its symbol.
///
/// `rx_ts` is carried through verbatim — never synthesized.
///
/// # Errors
///
/// Returns [`FromPodError::Unresolved`] if the payload references a symbol with
/// no announcement yet (the caller holds it), or
/// [`FromPodError::BadDiscriminant`] for an unknown discriminant.
pub fn from_pod(p: &DataPayload, resolver: &SymbolResolver) -> Result<MarketEvent, FromPodError> {
    let source_ts = Timestamp(p.source_ts);
    let rx_ts = Timestamp(p.rx_ts);
    let seq = Seq(p.seq);
    match p.kind {
        x if x == PayloadKind::Trade as u8 => {
            let instrument = resolve(resolver, p.symbol)?.clone();
            Ok(MarketEvent::Trade(Trade {
                instrument,
                source_ts,
                rx_ts,
                seq,
                price: Price(p.a),
                size: Quantity::from_raw(p.size0),
            }))
        }
        x if x == PayloadKind::Quote as u8 => {
            let instrument = resolve(resolver, p.symbol)?.clone();
            Ok(MarketEvent::Quote(Quote {
                instrument,
                source_ts,
                rx_ts,
                seq,
                bid: Price(p.a),
                bid_size: Quantity::from_raw(p.size0),
                ask: Price(p.b),
                ask_size: Quantity::from_raw(p.size1),
            }))
        }
        x if x == PayloadKind::Bar as u8 => {
            let instrument = resolve(resolver, p.symbol)?.clone();
            let interval = tag_to_interval(p.interval).ok_or(FromPodError::BadDiscriminant)?;
            Ok(MarketEvent::Bar(Bar {
                instrument,
                interval,
                source_ts,
                rx_ts,
                seq,
                open: Price(p.a),
                high: Price(p.b),
                low: Price(p.c),
                close: Price(p.d),
                volume: Quantity::from_raw(p.size0),
            }))
        }
        x if x == PayloadKind::Control as u8 => control_from_pod(p, resolver, source_ts),
        _ => Err(FromPodError::BadDiscriminant),
    }
}

/// The subscription a `Gap` or `Stream` payload names.
fn subscription_of(
    p: &DataPayload,
    resolver: &SymbolResolver,
) -> Result<SubscriptionRef, FromPodError> {
    let instrument = resolve(resolver, p.symbol)?.clone();
    let kind = tags_to_event_kind(p.sub_kind, p.interval).ok_or(FromPodError::BadDiscriminant)?;
    Ok(SubscriptionRef { instrument, kind })
}

fn control_from_pod(
    p: &DataPayload,
    resolver: &SymbolResolver,
    at: Timestamp,
) -> Result<MarketEvent, FromPodError> {
    let tag = ControlTag::from_wire(p.control_tag).ok_or(FromPodError::BadDiscriminant)?;
    let kind = match tag {
        ControlTag::SessionClosing => ControlKind::SessionClosing,
        ControlTag::Gap => {
            let subscription = subscription_of(p, resolver)?;
            let span = match p.active {
                0 => None,
                1 => Some(GapSpan::new(Timestamp(p.a), Timestamp(p.b))),
                _ => return Err(FromPodError::BadDiscriminant),
            };
            ControlKind::Gap { subscription, span }
        }
        ControlTag::Stream => {
            let subscription = subscription_of(p, resolver)?;
            let payload = u8::try_from(p.a).map_err(|_| FromPodError::BadDiscriminant)?;
            let state = SubscriptionState::from_wire(StateCode {
                tag: p.active,
                payload,
            })
            .ok_or(FromPodError::BadDiscriminant)?;
            ControlKind::Stream {
                subscription,
                state,
            }
        }
    };
    Ok(MarketEvent::Control(Control { at, kind }))
}

#[cfg(test)]
mod tests {
    use super::{DataPayload, FromPodError, PayloadKind, from_pod, to_pod};
    use crate::symbol_table::{SymbolId, SymbolResolver, SymbolTable};
    use datamancer_core::{
        Bar, BarInterval, Control, ControlKind, ControlTag, DisconnectCause, DownCause, EventKind,
        GapSpan, Instrument, MarketDataState, MarketEvent, Price, ProviderId, Quantity, Quote, Seq,
        SubscriptionRef, SubscriptionState, Timestamp, Trade,
    };

    fn inst(symbol: &str) -> Instrument {
        Instrument::new(ProviderId::from_static("alpaca"), symbol).unwrap()
    }

    /// `ev` through `to_pod`, and a resolver built from the table's
    /// announcements.
    fn encoded(ev: &MarketEvent) -> (DataPayload, SymbolResolver) {
        let mut table = SymbolTable::new();
        let pod = to_pod(ev, &mut table).unwrap();
        let mut resolver = SymbolResolver::new();
        for a in table.announcements() {
            resolver.apply(&a).unwrap();
        }
        (pod, resolver)
    }

    /// Round-trip a logical event through `to_pod` -> `from_pod`.
    fn round_trip(ev: &MarketEvent) -> MarketEvent {
        let (pod, resolver) = encoded(ev);
        from_pod(&pod, &resolver).unwrap()
    }

    #[test]
    fn trade_round_trips() {
        let ev = MarketEvent::Trade(Trade {
            instrument: inst("BTC/USD"),
            source_ts: Timestamp(111),
            rx_ts: Timestamp(222),
            seq: Seq(7),
            price: Price(123_456),
            // 0.004 BTC in raw Quantity units — a fractional size must survive
            // the POD round trip intact.
            size: Quantity::from_raw(4_000_000),
        });
        assert_eq!(round_trip(&ev), ev);
    }

    #[test]
    fn quote_round_trips() {
        let ev = MarketEvent::Quote(Quote {
            instrument: inst("ETH/USD"),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(2),
            seq: Seq(3),
            bid: Price(100),
            bid_size: Quantity::from_raw(10),
            ask: Price(200),
            ask_size: Quantity::from_raw(20),
        });
        assert_eq!(round_trip(&ev), ev);
    }

    #[test]
    fn bar_round_trips_each_interval() {
        for interval in [
            BarInterval::OneSecond,
            BarInterval::OneMinute,
            BarInterval::FiveMinute,
            BarInterval::FifteenMinute,
            BarInterval::OneHour,
            BarInterval::OneDay,
        ] {
            let ev = MarketEvent::Bar(Bar {
                instrument: inst("BTC/USD"),
                interval,
                source_ts: Timestamp(10),
                rx_ts: Timestamp(20),
                seq: Seq(5),
                open: Price(1),
                high: Price(4),
                low: Price(0),
                close: Price(3),
                volume: Quantity::from_raw(1000),
            });
            assert_eq!(round_trip(&ev), ev, "interval {interval:?}");
        }
    }

    fn btc_bars() -> SubscriptionRef {
        SubscriptionRef {
            instrument: inst("BTC/USD"),
            kind: EventKind::Bar(BarInterval::FiveMinute),
        }
    }

    fn control(kind: ControlKind) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(1),
            kind,
        })
    }

    #[test]
    fn gap_control_round_trips_with_and_without_its_span() {
        for span in [Some(GapSpan::new(Timestamp(100), Timestamp(200))), None] {
            let ev = control(ControlKind::Gap {
                subscription: btc_bars(),
                span,
            });
            assert_eq!(round_trip(&ev), ev);
        }
    }

    #[test]
    fn each_stream_state_round_trips() {
        let mut states = vec![SubscriptionState::Pending, SubscriptionState::Ended];
        states.extend(
            [
                MarketDataState::Realtime,
                MarketDataState::Delayed,
                MarketDataState::Frozen,
                MarketDataState::DelayedFrozen,
                MarketDataState::Unknown,
            ]
            .map(|data| SubscriptionState::Up { data }),
        );
        states.extend(
            [
                DownCause::Provider(DisconnectCause::Error),
                DownCause::Provider(DisconnectCause::Unauthenticated),
                DownCause::Link,
                DownCause::Refused,
            ]
            .map(|cause| SubscriptionState::Down { cause }),
        );
        for state in states {
            let ev = control(ControlKind::Stream {
                subscription: btc_bars(),
                state,
            });
            let mut table = SymbolTable::new();
            let pod = to_pod(&ev, &mut table).unwrap();
            assert_ne!(pod.symbol, SymbolId::CONNECTION, "{state:?}");
            assert_eq!(round_trip(&ev), ev, "{state:?}");
        }
    }

    /// A state names its subscription: the kind rides `sub_kind` and
    /// `interval`, and comes back for every kind.
    #[test]
    fn a_stream_state_carries_its_kind() {
        for kind in EventKind::enumerate() {
            let ev = control(ControlKind::Stream {
                subscription: SubscriptionRef {
                    instrument: inst("BTC/USD"),
                    kind,
                },
                state: SubscriptionState::Pending,
            });
            let mut table = SymbolTable::new();
            let pod = to_pod(&ev, &mut table).unwrap();
            assert_eq!(
                (pod.sub_kind, pod.interval),
                super::event_kind_to_tags(kind),
                "{kind:?}"
            );
            assert_eq!(round_trip(&ev), ev, "{kind:?}");
        }
    }

    /// An up state whose data state this build does not know decodes as
    /// `Unknown`, and the stream goes on.
    #[test]
    fn an_up_state_with_an_unrecognised_data_state_decodes_to_unknown() {
        let ev = control(ControlKind::Stream {
            subscription: btc_bars(),
            state: SubscriptionState::Up {
                data: MarketDataState::Delayed,
            },
        });
        let (mut pod, resolver) = encoded(&ev);
        let next = pod;
        pod.a = 99;
        let MarketEvent::Control(Control {
            kind: ControlKind::Stream { state, .. },
            ..
        }) = from_pod(&pod, &resolver).unwrap()
        else {
            panic!("not a state control");
        };
        assert_eq!(
            state,
            SubscriptionState::Up {
                data: MarketDataState::Unknown
            }
        );
        assert_eq!(from_pod(&next, &resolver).unwrap(), ev);
    }

    /// A state control whose kind tags name no kind, or whose state tag this
    /// build does not know, is a bad discriminant.
    #[test]
    fn a_stream_state_with_a_bad_kind_or_tag_is_a_bad_discriminant() {
        let ev = control(ControlKind::Stream {
            subscription: btc_bars(),
            state: SubscriptionState::Pending,
        });
        let (pod, resolver) = encoded(&ev);
        let mut bad_kind = pod;
        bad_kind.interval = u8::MAX;
        let mut bad_tag = pod;
        bad_tag.active = u8::MAX;
        for pod in [bad_kind, bad_tag] {
            assert_eq!(
                from_pod(&pod, &resolver),
                Err(FromPodError::BadDiscriminant)
            );
        }
    }

    /// Every control a transport carries takes its tag from core's table,
    /// and round-trips.
    #[test]
    fn every_control_kind_takes_cores_tag_and_round_trips() {
        let kinds = [
            ControlKind::Gap {
                subscription: btc_bars(),
                span: None,
            },
            ControlKind::Stream {
                subscription: btc_bars(),
                state: SubscriptionState::Pending,
            },
            ControlKind::SessionClosing,
        ];
        for kind in kinds {
            let tag = kind.tag().expect("a carried control has a tag");
            let ev = control(kind);
            let (pod, _) = encoded(&ev);
            assert_eq!(pod.kind, PayloadKind::Control as u8);
            assert_eq!(pod.control_tag, tag.to_wire(), "{ev:?}");
            assert_eq!(round_trip(&ev), ev);
        }
    }

    /// Tag 3, which once carried a market-data state, is retired: a sample
    /// that bears it, or any tag past core's table, is refused.
    #[test]
    fn a_retired_or_unknown_control_tag_is_refused() {
        let (pod, resolver) = encoded(&control(ControlKind::Stream {
            subscription: btc_bars(),
            state: SubscriptionState::Pending,
        }));
        assert_eq!(ControlTag::from_wire(3), None);
        for tag in [3, u8::MAX] {
            let mut bad = pod;
            bad.control_tag = tag;
            assert_eq!(
                from_pod(&bad, &resolver),
                Err(FromPodError::BadDiscriminant),
                "tag {tag}"
            );
        }
    }

    #[test]
    fn the_wire_version_is_6() {
        assert_eq!(crate::WIRE_VERSION, 6);
    }

    #[test]
    fn session_closing_routes_to_connection_sentinel() {
        let ev = MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::SessionClosing,
        });
        let mut table = SymbolTable::new();
        let pod = to_pod(&ev, &mut table).unwrap();
        assert_eq!(pod.symbol, SymbolId::CONNECTION);
        // No instrument needed to reconstruct it.
        let resolver = SymbolResolver::new();
        assert_eq!(from_pod(&pod, &resolver).unwrap(), ev);
    }

    /// A control carries its time and no `seq`.
    #[test]
    fn a_control_round_trips_its_time_and_no_seq() {
        let ev = MarketEvent::Control(Control {
            at: Timestamp(7),
            kind: ControlKind::SessionClosing,
        });
        let mut table = SymbolTable::new();
        let pod = to_pod(&ev, &mut table).unwrap();
        assert_eq!((pod.source_ts, pod.rx_ts, pod.seq), (7, 7, 0));
        assert_eq!(round_trip(&ev), ev);
    }

    #[test]
    fn provider_errors_are_suppressed() {
        for kind in [
            ControlKind::fanout_error(ProviderId::from_static("alpaca"), "boom"),
            ControlKind::subscription_error(inst("AAPL"), EventKind::Trade, "oops"),
        ] {
            let ev = MarketEvent::Control(Control {
                at: Timestamp(1),
                kind,
            });
            let mut table = SymbolTable::new();
            assert!(to_pod(&ev, &mut table).is_none());
        }
    }

    #[test]
    fn per_symbol_controls_carry_real_symbol_not_sentinel() {
        let ev = MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::Gap {
                subscription: btc_bars(),
                span: Some(GapSpan::new(Timestamp(0), Timestamp(1))),
            },
        });
        let mut table = SymbolTable::new();
        let pod = to_pod(&ev, &mut table).unwrap();
        assert_ne!(pod.symbol, SymbolId::CONNECTION);
        assert_eq!(pod.symbol, SymbolId(0));
    }

    #[test]
    fn rx_ts_is_carried_not_synthesized() {
        let ev = MarketEvent::Trade(Trade {
            instrument: inst("BTC/USD"),
            source_ts: Timestamp(111),
            rx_ts: Timestamp(999_999),
            seq: Seq(1),
            price: Price(1),
            size: Quantity::from_raw(1),
        });
        let mut table = SymbolTable::new();
        let pod = to_pod(&ev, &mut table).unwrap();
        assert_eq!(pod.rx_ts, 999_999);
        assert_ne!(pod.rx_ts, pod.source_ts);
    }

    #[test]
    fn unresolved_symbol_is_held_not_dropped() {
        let pod = DataPayload {
            kind: PayloadKind::Trade as u8,
            ..DataPayload {
                kind: 0,
                control_tag: 0,
                interval: 0,
                sub_kind: 0,
                active: 0,
                symbol: SymbolId(42),
                seq: 1,
                source_ts: 1,
                rx_ts: 2,
                a: 1,
                b: 0,
                c: 0,
                d: 0,
                size0: 1,
                size1: 0,
            }
        };
        let resolver = SymbolResolver::new();
        assert_eq!(
            from_pod(&pod, &resolver),
            Err(FromPodError::Unresolved(SymbolId(42)))
        );
    }
}
