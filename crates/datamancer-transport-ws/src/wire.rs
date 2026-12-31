//! The JSON event frame and its logical <-> wire conversions.
//!
//! Unlike the iceoryx2 POD, the instrument is carried **inline** on every frame
//! (JSON is self-describing; no `SymbolId` interning / announcement race).
//! Prices and quantities cross as raw fixed-point integers (`price` as `i64`,
//! sizes/`volume` as `u64`), which is also the serde form of core
//! `Price`/`Quantity` — the plain field names carry raw 1e-9 units, not whole
//! units.
//! Control kinds are flattened into top-level `type` tags, and every control
//! has a frame. A provider's errors are no control, so no frame carries them;
//! a remote client reads them from the `snapshot` reply, as the provider's
//! `last_error` and `notices`.

use datamancer_core::{
    Bar, Control, ControlKind, EventKind, GapSpan, Instrument, MarketEvent, Price, Quantity, Quote,
    Seq, SubscriptionRef, SubscriptionState, Timestamp, Trade,
};
use serde::{Deserialize, Serialize};

/// WebSocket subprotocol token naming the version of what a connection
/// carries, the event frames and the control lines beside them, negotiated on
/// the handshake (`Sec-WebSocket-Protocol`) so mixed-version peers are
/// rejected before any frame crosses. The JSON field names alone cannot
/// protect against a *reinterpretation* of a field (`size: 100` parses fine
/// whether it means whole units or raw 1e-9 units). History: v1 (implicit —
/// no subprotocol) carried sizes/volumes as whole base units; v2 carries them
/// as raw 1e-9 `Quantity` units; v3 spells event kinds and bar intervals as
/// core's text (`"bar1m"`, `"1m"`) and carries an instrument as its provider
/// and symbol, with no asset class; v4 carries a subscription's whole state
/// in one `stream` frame (replacing `subscription_changed` and
/// `market_data_state`), its state and down cause in snake case, gives a
/// `gap` its subscription's kind and an optional span, and gives a control
/// frame its `at` and no `seq`; v5 carries the daemon's control vocabulary, one
/// line per text frame, whose first request is `hello`, and leaves the event
/// frames as v4 has them. A `gap` or `stream` frame names its provider only
/// inside its instrument.
///
/// A new frame `type` is not such a reinterpretation and does not change the
/// token: a client that does not know the type skips the frame. A frame of a
/// type the client knows whose body does not decode is lost data, and ends
/// the client's event stream ([`EventFrame::decode`] tells the two apart).
/// The same-host wire differs because its payload is positional: there a new
/// control gives existing fields a new meaning, so its own version is bumped.
///
/// Servers must require and echo this token; clients must offer it and verify
/// the echo (a pre-versioning server silently ignores the offer, so the
/// missing echo is the only mismatch signal on the client side).
pub const WS_SUBPROTOCOL: &str = "datamancer.v5";

/// The longest line a daemon sends, in bytes, and the longest message a client
/// reads.
pub const MAX_LINE: usize = 64 * 1024 * 1024;

/// What the body says of the status 400 with which a server refuses a handshake
/// that does not offer [`WS_SUBPROTOCOL`]. The server states the version it speaks
/// in that answer's `Sec-WebSocket-Protocol` header too. A 400 with neither is
/// not about the wire version: a proxy sends its own. A client knows by these
/// words a server that states no version in that header, so they do not change.
pub const WIRE_VERSION_REFUSAL: &str = "unsupported event-frame wire version";

/// The tagged JSON event frame. One `type` per data/control kind.
///
/// It is always a JSON object. It serializes through serde but has no
/// `Deserialize` impl: [`EventFrame::decode`] is the only way to read one,
/// because it tells a frame of an unknown type (one a newer server added,
/// which a client skips) apart from a malformed known one, where serde
/// would turn both into an error that ends the stream.
///
/// ```compile_fail
/// use datamancer_transport_ws::EventFrame;
///
/// let text = r#"{"type":"session_closing","at":1}"#;
/// let _ = serde_json::from_str::<EventFrame>(text);
/// ```
///
/// Non-exhaustive because a newer server may add frame types without a new
/// [`WS_SUBPROTOCOL`] token: a `match` outside this crate needs a wildcard
/// arm, which should skip the frame as [`Decoded::UnknownType`] is skipped.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq)]
pub enum EventFrame {
    Trade {
        instrument: Instrument,
        seq: Seq,
        source_ts: Timestamp,
        rx_ts: Timestamp,
        price: i64,
        size: u64,
    },
    Quote {
        instrument: Instrument,
        seq: Seq,
        source_ts: Timestamp,
        rx_ts: Timestamp,
        bid: i64,
        bid_size: u64,
        ask: i64,
        ask_size: u64,
    },
    Bar {
        instrument: Instrument,
        interval: BarInterval,
        seq: Seq,
        source_ts: Timestamp,
        rx_ts: Timestamp,
        open: i64,
        high: i64,
        low: i64,
        close: i64,
        volume: u64,
    },
    /// Data of the subscription of `instrument` and `kind` was lost.
    Gap {
        /// The instrument of the subscription that lost data.
        instrument: Instrument,
        /// The event kind of the subscription that lost data.
        kind: EventKind,
        /// The wall clock when datamancer raised the control.
        at: Timestamp,
        /// The source time the loss covers, when it is known.
        span: Option<GapSpan>,
    },
    /// The state of the subscription of `instrument` and `kind`.
    Stream {
        /// The instrument of the subscription.
        instrument: Instrument,
        /// The event kind of the subscription.
        kind: EventKind,
        /// The wall clock when datamancer raised the control.
        at: Timestamp,
        /// The subscription's whole state.
        state: SubscriptionState,
    },
    SessionClosing {
        at: Timestamp,
    },
}

// Re-export `BarInterval` at the field position via its core path.
use datamancer_core::BarInterval;

/// The derived serde shape of [`EventFrame`], kept off its public surface.
mod shape {
    use super::{
        BarInterval, EventFrame, EventKind, GapSpan, Instrument, Seq, SubscriptionState, Timestamp,
    };
    use serde::{Deserialize, Serialize};

    #[derive(Serialize, Deserialize)]
    #[serde(remote = "EventFrame", tag = "type", rename_all = "snake_case")]
    pub(super) enum EventFrameDef {
        Trade {
            instrument: Instrument,
            seq: Seq,
            source_ts: Timestamp,
            rx_ts: Timestamp,
            price: i64,
            size: u64,
        },
        Quote {
            instrument: Instrument,
            seq: Seq,
            source_ts: Timestamp,
            rx_ts: Timestamp,
            bid: i64,
            bid_size: u64,
            ask: i64,
            ask_size: u64,
        },
        Bar {
            instrument: Instrument,
            interval: BarInterval,
            seq: Seq,
            source_ts: Timestamp,
            rx_ts: Timestamp,
            open: i64,
            high: i64,
            low: i64,
            close: i64,
            volume: u64,
        },
        Gap {
            instrument: Instrument,
            kind: EventKind,
            at: Timestamp,
            span: Option<GapSpan>,
        },
        Stream {
            instrument: Instrument,
            kind: EventKind,
            at: Timestamp,
            state: SubscriptionState,
        },
        SessionClosing {
            at: Timestamp,
        },
    }
}

impl Serialize for EventFrame {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        shape::EventFrameDef::serialize(self, serializer)
    }
}

/// The serde reading of one [`EventFrame`] that [`EventFrame::decode`] uses,
/// private so `decode` stays the only way to read a frame. It reads a JSON
/// object only: an array whose first element would read as the tag is an
/// error.
struct ObjectFrame(EventFrame);

impl<'de> Deserialize<'de> for ObjectFrame {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ObjectOnly;
        impl<'de> serde::de::Visitor<'de> for ObjectOnly {
            type Value = ObjectFrame;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an event frame object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<ObjectFrame, A::Error> {
                shape::EventFrameDef::deserialize(serde::de::value::MapAccessDeserializer::new(map))
                    .map(ObjectFrame)
            }
        }
        deserializer.deserialize_map(ObjectOnly)
    }
}

/// A `type` tag value of an inbound frame, read before its body, so a frame
/// of a type this version does not know is told apart from a known frame
/// whose body does not decode. One unit variant per [`EventFrame`] variant:
/// [`EventFrame::frame_type`] maps every frame to its own, so a new frame type
/// does not compile until it has one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum FrameType {
    Trade,
    Quote,
    Bar,
    Gap,
    Stream,
    SessionClosing,
}

impl EventFrame {
    /// The `type` this frame is tagged with. Exhaustive, so an [`EventFrame`]
    /// variant without a [`FrameType`] is a compile error.
    fn frame_type(&self) -> FrameType {
        match self {
            Self::Trade { .. } => FrameType::Trade,
            Self::Quote { .. } => FrameType::Quote,
            Self::Bar { .. } => FrameType::Bar,
            Self::Gap { .. } => FrameType::Gap,
            Self::Stream { .. } => FrameType::Stream,
            Self::SessionClosing { .. } => FrameType::SessionClosing,
        }
    }

    /// Read one inbound JSON text frame, by its `type` tag first and its
    /// body second.
    ///
    /// A text that is valid JSON but not an object, or an object with no
    /// `type` key (a control reply, say), is [`Decoded::NotAnEventFrame`].
    /// An object whose `type` is not a frame type this version knows (one a
    /// newer server added, which a client skips; see [`WS_SUBPROTOCOL`]), or
    /// is not a string at all, is [`Decoded::UnknownType`]: only a JSON
    /// string names a frame type.
    ///
    /// # Errors
    ///
    /// A text that is not JSON at all (a truncated frame, say), and a JSON
    /// object with a `type` this version knows but anything else wrong (a
    /// malformed instrument, a duplicated key, a second `type`): its data is
    /// lost, not skipped.
    pub fn decode(text: &str) -> Result<Decoded, DecodeError> {
        match serde_json::from_str::<TypeTags>(text) {
            Ok(TypeTags {
                known: Some(tag), ..
            }) => {
                let ObjectFrame(frame) =
                    serde_json::from_str(text).map_err(|source| DecodeError {
                        frame_type: Some(tag),
                        source,
                    })?;
                debug_assert_eq!(frame.frame_type(), tag, "{text}");
                Ok(Decoded::Frame(frame))
            }
            Ok(TypeTags {
                known: None,
                tagged: true,
            }) => Ok(Decoded::UnknownType),
            Ok(TypeTags {
                known: None,
                tagged: false,
            }) => Ok(Decoded::NotAnEventFrame),
            // Not an object; the refusal stops at the first token, so the
            // rest of the text is checked to be JSON too.
            Err(e) if e.is_data() => match serde_json::from_str::<serde::de::IgnoredAny>(text) {
                Ok(_) => Ok(Decoded::NotAnEventFrame),
                Err(source) => Err(DecodeError {
                    frame_type: None,
                    source,
                }),
            },
            Err(source) => Err(DecodeError {
                frame_type: None,
                source,
            }),
        }
    }
}

/// What [`EventFrame::decode`] read from one inbound text. The three cases
/// cover every JSON text; a text that is not JSON is a [`DecodeError`].
#[derive(Debug, Clone, PartialEq)]
pub enum Decoded {
    /// An event frame of a type this version knows.
    Frame(EventFrame),
    /// JSON that is not an event frame: not an object, or an object with no
    /// `type` key. Control replies arrive on the same socket in this shape.
    NotAnEventFrame,
    /// An object whose `type` names no frame type this version knows: one a
    /// newer server added. Skip it.
    UnknownType,
}

/// An inbound text that [`EventFrame::decode`] could not read: it is not
/// JSON, or it is a frame of a known type whose body does not decode.
/// [`source`](std::error::Error::source) is the JSON parser's error.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
#[error("{}", match .frame_type {
    Some(tag) => format!("a {} event frame does not decode", tag.as_str()),
    None => "an inbound text is not JSON".to_owned(),
})]
pub struct DecodeError {
    frame_type: Option<FrameType>,
    #[source]
    source: serde_json::Error,
}

impl FrameType {
    /// The `type` tag text.
    fn as_str(self) -> &'static str {
        match self {
            Self::Trade => "trade",
            Self::Quote => "quote",
            Self::Bar => "bar",
            Self::Gap => "gap",
            Self::Stream => "stream",
            Self::SessionClosing => "session_closing",
        }
    }
}

/// The frame type a `type` key of a JSON object names, if any names one this
/// version knows, and whether it has a `type` key at all. Every `type` key
/// is read, so a duplicated one still marks the frame known and its body
/// decode then refuses the duplicate.
///
/// Reading it accepts every JSON object: keys are read as raw bytes, so a
/// lone surrogate escape (JSON by the grammar, though not a Rust string)
/// does not fail it, and a `type` value is read as its raw text, so nesting
/// past the parser's recursion limit or a number past `f64` does not either.
/// Only a JSON string can name a frame type.
struct TypeTags {
    known: Option<FrameType>,
    tagged: bool,
}

impl<'de> Deserialize<'de> for TypeTags {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Tags;
        impl<'de> serde::de::Visitor<'de> for Tags {
            type Value = TypeTags;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<TypeTags, A::Error> {
                let mut known = None;
                let mut tagged = false;
                while let Some(IsTypeKey(is_type)) = map.next_key()? {
                    if is_type {
                        tagged = true;
                        let value = map.next_value::<&serde_json::value::RawValue>()?;
                        known = known.or_else(|| FrameType::from_json(value.get()));
                    } else {
                        map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(TypeTags { known, tagged })
            }
        }
        deserializer.deserialize_map(Tags)
    }
}

/// Whether an object key is `type`, read from the key's unescaped bytes.
struct IsTypeKey(bool);

impl<'de> Deserialize<'de> for IsTypeKey {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Key;
        impl serde::de::Visitor<'_> for Key {
            type Value = IsTypeKey;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("an object key")
            }
            fn visit_bytes<E: serde::de::Error>(self, key: &[u8]) -> Result<IsTypeKey, E> {
                Ok(IsTypeKey(key == b"type"))
            }
            fn visit_str<E: serde::de::Error>(self, key: &str) -> Result<IsTypeKey, E> {
                Ok(IsTypeKey(key == "type"))
            }
        }
        deserializer.deserialize_bytes(Key)
    }
}

impl FrameType {
    /// The frame type the raw JSON value `raw` names: only a string whose
    /// text is a frame type's tag names one.
    fn from_json(raw: &str) -> Option<Self> {
        if !raw.starts_with('"') {
            return None;
        }
        serde_json::from_str(raw).ok()
    }
}

/// Convert a logical event to its wire frame.
///
/// Returns `None` only for an unknown future data variant (`MarketEvent` is
/// `#[non_exhaustive]`): every control has a frame.
#[must_use]
pub fn to_wire(ev: &MarketEvent) -> Option<EventFrame> {
    match ev {
        MarketEvent::Trade(t) => Some(EventFrame::Trade {
            instrument: t.instrument.clone(),
            seq: t.seq,
            source_ts: t.source_ts,
            rx_ts: t.rx_ts,
            price: t.price.0,
            size: t.size.raw(),
        }),
        MarketEvent::Quote(q) => Some(EventFrame::Quote {
            instrument: q.instrument.clone(),
            seq: q.seq,
            source_ts: q.source_ts,
            rx_ts: q.rx_ts,
            bid: q.bid.0,
            bid_size: q.bid_size.raw(),
            ask: q.ask.0,
            ask_size: q.ask_size.raw(),
        }),
        MarketEvent::Bar(b) => Some(EventFrame::Bar {
            instrument: b.instrument.clone(),
            interval: b.interval,
            seq: b.seq,
            source_ts: b.source_ts,
            rx_ts: b.rx_ts,
            open: b.open.0,
            high: b.high.0,
            low: b.low.0,
            close: b.close.0,
            volume: b.volume.raw(),
        }),
        MarketEvent::Control(c) => Some(control_to_wire(c)),
        _ => None,
    }
}

fn control_to_wire(c: &Control) -> EventFrame {
    match &c.kind {
        ControlKind::Gap { subscription, span } => EventFrame::Gap {
            instrument: subscription.instrument.clone(),
            kind: subscription.kind,
            at: c.at,
            span: span.clone(),
        },
        ControlKind::Stream {
            subscription,
            state,
        } => EventFrame::Stream {
            instrument: subscription.instrument.clone(),
            kind: subscription.kind,
            at: c.at,
            state: *state,
        },
        ControlKind::SessionClosing => EventFrame::SessionClosing { at: c.at },
    }
}

/// Reconstruct a logical event from a wire frame. `rx_ts` is carried verbatim.
#[must_use]
pub fn from_wire(f: &EventFrame) -> MarketEvent {
    match f {
        EventFrame::Trade {
            instrument,
            seq,
            source_ts,
            rx_ts,
            price,
            size,
        } => MarketEvent::Trade(Trade {
            instrument: instrument.clone(),
            source_ts: *source_ts,
            rx_ts: *rx_ts,
            seq: *seq,
            price: Price(*price),
            size: Quantity::from_raw(*size),
        }),
        EventFrame::Quote {
            instrument,
            seq,
            source_ts,
            rx_ts,
            bid,
            bid_size,
            ask,
            ask_size,
        } => MarketEvent::Quote(Quote {
            instrument: instrument.clone(),
            source_ts: *source_ts,
            rx_ts: *rx_ts,
            seq: *seq,
            bid: Price(*bid),
            bid_size: Quantity::from_raw(*bid_size),
            ask: Price(*ask),
            ask_size: Quantity::from_raw(*ask_size),
        }),
        EventFrame::Bar {
            instrument,
            interval,
            seq,
            source_ts,
            rx_ts,
            open,
            high,
            low,
            close,
            volume,
        } => MarketEvent::Bar(Bar {
            instrument: instrument.clone(),
            interval: *interval,
            source_ts: *source_ts,
            rx_ts: *rx_ts,
            seq: *seq,
            open: Price(*open),
            high: Price(*high),
            low: Price(*low),
            close: Price(*close),
            volume: Quantity::from_raw(*volume),
        }),
        frame @ (EventFrame::Gap { .. }
        | EventFrame::Stream { .. }
        | EventFrame::SessionClosing { .. }) => control_from_wire(frame),
    }
}

/// Reconstruct the `Control` variants of [`from_wire`]. Split out purely to
/// keep `from_wire` under clippy's `too_many_lines`; the two together form
/// one exhaustive frame-to-event mapping.
fn control_from_wire(frame: &EventFrame) -> MarketEvent {
    let (at, kind) = match frame {
        EventFrame::Gap {
            instrument,
            kind,
            at,
            span,
        } => (
            at,
            ControlKind::Gap {
                subscription: SubscriptionRef {
                    instrument: instrument.clone(),
                    kind: *kind,
                },
                span: span.clone(),
            },
        ),
        EventFrame::Stream {
            instrument,
            kind,
            at,
            state,
        } => (
            at,
            ControlKind::Stream {
                subscription: SubscriptionRef {
                    instrument: instrument.clone(),
                    kind: *kind,
                },
                state: *state,
            },
        ),
        EventFrame::SessionClosing { at } => (at, ControlKind::SessionClosing),
        EventFrame::Trade { .. } | EventFrame::Quote { .. } | EventFrame::Bar { .. } => {
            unreachable!("data variants are handled by from_wire before dispatch")
        }
    };
    MarketEvent::Control(Control { at: *at, kind })
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_subprotocol_names_v5() {
        assert_eq!(super::WS_SUBPROTOCOL, "datamancer.v5");
    }

    use super::{Decoded, EventFrame, FrameType, from_wire, to_wire};
    use datamancer_core::{
        Bar, BarInterval, Control, ControlKind, DisconnectCause, DownCause, EventKind, GapSpan,
        Instrument, MarketDataState, MarketEvent, Price, ProviderId, Quantity, Quote, Seq,
        SubscriptionRef, SubscriptionState, Timestamp, Trade,
    };
    use serde::Deserialize;

    fn inst(symbol: &str) -> Instrument {
        Instrument::new(ProviderId::from_static("alpaca"), symbol).unwrap()
    }

    /// Decodes `json`, which must read as a known event frame.
    fn decode_frame(json: &str) -> EventFrame {
        let Decoded::Frame(frame) = EventFrame::decode(json).expect("decodes") else {
            panic!("not an event frame: {json}");
        };
        frame
    }

    fn round_trip(ev: &MarketEvent) -> MarketEvent {
        let frame = to_wire(ev).expect("encodable");
        let json = serde_json::to_string(&frame).expect("ser");
        from_wire(&decode_frame(&json))
    }

    #[test]
    fn a_futures_contract_round_trips_the_event_frame() {
        for symbol in ["ESZ6", "CL F7", "6E.Z6"] {
            let instrument = Instrument::new(ProviderId::from_static("ibkr"), symbol).unwrap();
            let ev = MarketEvent::Trade(Trade {
                instrument: instrument.clone(),
                source_ts: Timestamp(111),
                rx_ts: Timestamp(222),
                seq: Seq(7),
                price: Price(123_456),
                size: Quantity::from_raw(1_000_000),
            });
            let back = round_trip(&ev);
            let MarketEvent::Trade(t) = back else {
                panic!("expected a trade, got {back:?}");
            };
            assert_eq!(t.instrument.provider(), instrument.provider());
            assert_eq!(t.instrument.symbol(), symbol);
            assert_eq!(t.instrument, instrument);
        }
    }

    /// One frame of every type.
    fn one_frame_of_each_type() -> Vec<EventFrame> {
        let frames = [
            to_wire(&MarketEvent::Trade(Trade {
                instrument: inst("BTC/USD"),
                source_ts: Timestamp(1),
                rx_ts: Timestamp(2),
                seq: Seq(3),
                price: Price(4),
                size: Quantity::from_raw(5),
            })),
            to_wire(&MarketEvent::Quote(Quote {
                instrument: inst("BTC/USD"),
                source_ts: Timestamp(1),
                rx_ts: Timestamp(2),
                seq: Seq(3),
                bid: Price(4),
                bid_size: Quantity::from_raw(5),
                ask: Price(6),
                ask_size: Quantity::from_raw(7),
            })),
            to_wire(&MarketEvent::Bar(Bar {
                instrument: inst("BTC/USD"),
                interval: BarInterval::OneMinute,
                source_ts: Timestamp(1),
                rx_ts: Timestamp(2),
                seq: Seq(3),
                open: Price(4),
                high: Price(5),
                low: Price(6),
                close: Price(7),
                volume: Quantity::from_raw(8),
            })),
            control(ControlKind::Gap {
                subscription: btc_trades(),
                span: Some(GapSpan::new(Timestamp(1), Timestamp(2))),
            }),
            control(ControlKind::Stream {
                subscription: btc_trades(),
                state: SubscriptionState::Pending,
            }),
            control(ControlKind::SessionClosing),
        ];
        frames.into_iter().map(|f| f.expect("encodable")).collect()
    }

    fn btc_trades() -> SubscriptionRef {
        SubscriptionRef {
            instrument: inst("BTC/USD"),
            kind: EventKind::Trade,
        }
    }

    fn control(kind: ControlKind) -> Option<EventFrame> {
        to_wire(&MarketEvent::Control(Control {
            at: Timestamp(1),
            kind,
        }))
    }

    /// Each frame's `type` tag reads as the [`FrameType`] the frame maps to,
    /// and no two frame types share one.
    #[test]
    fn every_frame_type_is_its_tag() {
        let frames = one_frame_of_each_type();
        let mut types = Vec::new();
        for frame in &frames {
            let json = serde_json::to_value(frame).unwrap();
            let tag = FrameType::deserialize(&json["type"]).expect("a known tag");
            assert_eq!(tag, frame.frame_type(), "{json}");
            assert!(!types.contains(&tag), "{tag:?} twice");
            types.push(tag);
        }
    }

    #[test]
    fn decode_reads_every_known_frame_type() {
        for frame in one_frame_of_each_type() {
            let json = serde_json::to_string(&frame).unwrap();
            assert_eq!(
                EventFrame::decode(&json).unwrap(),
                Decoded::Frame(frame),
                "{json}"
            );
        }
    }

    #[test]
    fn decode_tells_an_unknown_type_from_a_text_with_no_type() {
        for text in [
            r#"{"type":"a_type_from_a_newer_server","seq":3}"#,
            r#"{"type":7}"#,
            r#"{"type":"a_type_from_a_newer_server","type":"another"}"#,
        ] {
            assert_eq!(
                EventFrame::decode(text).unwrap(),
                Decoded::UnknownType,
                "{text}"
            );
        }
        for text in [
            r#"{"id":1,"ok":true}"#,
            r#"{"view":{"type":"trade"}}"#,
            "{}",
        ] {
            assert_eq!(
                EventFrame::decode(text).unwrap(),
                Decoded::NotAnEventFrame,
                "{text}"
            );
        }
    }

    /// `depth` nested empty arrays: valid JSON deeper than the parser's
    /// recursion limit of 128.
    fn nested_arrays(depth: usize) -> String {
        format!("{}{}", "[".repeat(depth), "]".repeat(depth))
    }

    #[test]
    fn decode_reads_any_json_text_with_no_type_as_not_an_event_frame() {
        let deep = nested_arrays(200);
        for text in [
            format!(r#"{{"id":1,"ok":true,"x":{deep}}}"#),
            deep.clone(),
            r#"{"id":1,"ok":true,"x":1e400}"#.to_owned(),
            // A lone surrogate escape is JSON by the grammar (RFC 8259 8.2).
            r#"{"id":1,"ok":true,"\ud800":1}"#.to_owned(),
        ] {
            assert_eq!(
                EventFrame::decode(&text).map_err(|e| e.to_string()),
                Ok(Decoded::NotAnEventFrame),
                "{text}"
            );
        }
    }

    #[test]
    fn decode_reads_a_type_that_is_not_a_frame_type_string_as_unknown() {
        let deep = nested_arrays(200);
        for text in [
            r#"{"type":{"trade":null},"seq":1}"#.to_owned(),
            r#"{"type":["trade"],"seq":1}"#.to_owned(),
            format!(r#"{{"type":{deep},"seq":1}}"#),
            r#"{"type":1e400,"seq":1}"#.to_owned(),
            r#"{"type":"\ud800","seq":1}"#.to_owned(),
            r#"{"\ud800":1,"type":null}"#.to_owned(),
        ] {
            assert_eq!(
                EventFrame::decode(&text).map_err(|e| e.to_string()),
                Ok(Decoded::UnknownType),
                "{text}"
            );
        }
    }

    #[test]
    fn decode_reads_an_escaped_type_key_as_the_type_key() {
        let json = serde_json::to_string(&one_frame_of_each_type()[0]).unwrap();
        let escaped = json.replacen(r#""type""#, r#""typ\u0065""#, 1);
        assert_ne!(escaped, json);
        assert!(
            matches!(EventFrame::decode(&escaped), Ok(Decoded::Frame(_))),
            "{escaped}"
        );
    }

    /// A numeric key every frame of its type has: a data frame's `seq`, a
    /// control frame's `at`.
    fn numbered_key(json: &serde_json::Value) -> &'static str {
        if json.get("seq").is_some() {
            "seq"
        } else {
            "at"
        }
    }

    #[test]
    fn decode_refuses_a_known_type_whose_body_does_not_decode() {
        for frame in one_frame_of_each_type() {
            let mut json = serde_json::to_value(&frame).unwrap();
            let key = numbered_key(&json);
            json[key] = serde_json::json!("not a number");
            assert!(EventFrame::decode(&json.to_string()).is_err(), "{json}");
        }
    }

    #[test]
    fn decode_refuses_a_text_that_is_not_json() {
        for text in [
            r#"{"type":"trade","instrument":"#,
            "not json",
            r#"{"id":1} x"#,
            "",
            r#"["trade","#,
            "7 8",
        ] {
            assert!(EventFrame::decode(text).is_err(), "skipped: {text}");
        }
    }

    #[test]
    fn a_decode_error_names_what_failed_and_keeps_the_parser_error() {
        let error = EventFrame::decode(r#"{"type":"trade","seq":"x"}"#).unwrap_err();
        assert_eq!(error.to_string(), "a trade event frame does not decode");
        assert!(std::error::Error::source(&error).is_some());
        let error = EventFrame::decode("not json").unwrap_err();
        assert_eq!(error.to_string(), "an inbound text is not JSON");
        assert!(std::error::Error::source(&error).is_some());
    }

    /// A text with a second `"type"` key appended to an encoded frame.
    fn with_a_second_type_key(frame: &EventFrame, second: &str) -> String {
        let body = serde_json::to_string(frame).unwrap();
        format!("{},\"type\":\"{second}\"}}", &body[..body.len() - 1])
    }

    #[test]
    fn decode_refuses_a_known_frame_with_a_duplicated_type_key() {
        for frame in one_frame_of_each_type() {
            let json = serde_json::to_value(&frame).unwrap();
            let tag = json["type"].as_str().unwrap().to_owned();
            for second in [tag.as_str(), "a_type_from_a_newer_server"] {
                let text = with_a_second_type_key(&frame, second);
                assert!(EventFrame::decode(&text).is_err(), "skipped: {text}");
            }
        }
    }

    #[test]
    fn decode_refuses_a_known_frame_with_a_duplicated_body_key() {
        for frame in one_frame_of_each_type() {
            let body = serde_json::to_string(&frame).unwrap();
            let key = numbered_key(&serde_json::to_value(&frame).unwrap());
            let text = format!("{},\"{key}\":9}}", &body[..body.len() - 1]);
            assert!(EventFrame::decode(&text).is_err(), "decoded: {text}");
        }
    }

    /// A trade frame spelled as a positional array: the tag first, then the
    /// fields in declaration order.
    const POSITIONAL_TRADE: &str = r#"["trade",{"provider":"alpaca","symbol":"AAPL"},3,1,2,4,5]"#;

    #[test]
    fn decode_skips_a_text_that_is_not_a_json_object() {
        for text in [r#"["trade"]"#, POSITIONAL_TRADE, r#""trade""#, "7", "null"] {
            assert_eq!(
                EventFrame::decode(text).unwrap(),
                Decoded::NotAnEventFrame,
                "{text}"
            );
        }
    }

    /// The private reading `decode` uses refuses an array itself, not only
    /// behind `decode`'s tag check.
    #[test]
    fn the_object_frame_reading_refuses_an_array() {
        let got = serde_json::from_str::<super::ObjectFrame>(POSITIONAL_TRADE);
        assert!(got.is_err(), "decoded: {:?}", got.map(|f| f.0));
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
            // the JSON wire round trip intact.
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

    #[test]
    fn volumes_beyond_2_pow_53_round_trip_exactly() {
        // Raw fixed-point u64 values routinely exceed the IEEE-754 double
        // exact-integer range (a 10M-share daily bar volume is 1e16 raw).
        // serde_json must carry them exactly — a double-based JSON parser
        // cannot, which is why the README requires 64-bit integer decoding.
        let volume = Quantity::from_units(50_000_000); // 5e16 raw > 2^53
        assert!(volume.raw() > (1u64 << 53));
        let ev = MarketEvent::Bar(Bar {
            instrument: inst("AAPL"),
            interval: BarInterval::OneDay,
            source_ts: Timestamp(10),
            rx_ts: Timestamp(20),
            seq: Seq(5),
            open: Price(1),
            high: Price(4),
            low: Price(0),
            close: Price(3),
            volume,
        });
        assert_eq!(round_trip(&ev), ev);
    }

    fn event(kind: ControlKind) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(1),
            kind,
        })
    }

    #[test]
    fn gap_control_round_trips_with_and_without_its_span() {
        for span in [Some(GapSpan::new(Timestamp(100), Timestamp(200))), None] {
            let ev = event(ControlKind::Gap {
                subscription: btc_trades(),
                span,
            });
            assert_eq!(round_trip(&ev), ev);
        }
    }

    /// A gap frame names its provider once, inside its instrument.
    #[test]
    fn a_gap_frame_names_its_provider_through_its_instrument() {
        let ev = event(ControlKind::Gap {
            subscription: btc_trades(),
            span: Some(GapSpan::new(Timestamp(100), Timestamp(200))),
        });
        let json = serde_json::to_value(to_wire(&ev).unwrap()).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "type": "gap",
                "instrument": { "provider": "alpaca", "symbol": "BTC/USD" },
                "kind": "trade",
                "at": 1,
                "span": { "from_source_ts": 100, "to_source_ts": 200 },
            })
        );
    }

    /// A stream frame names its provider once, inside its instrument.
    #[test]
    fn a_stream_frame_names_its_provider_through_its_instrument() {
        let ev = event(ControlKind::Stream {
            subscription: btc_trades(),
            state: SubscriptionState::Up {
                data: MarketDataState::Delayed,
            },
        });
        let json = serde_json::to_value(to_wire(&ev).unwrap()).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "type": "stream",
                "instrument": { "provider": "alpaca", "symbol": "BTC/USD" },
                "kind": "trade",
                "at": 1,
                "state": { "up": { "data": "delayed" } },
            })
        );
    }

    /// A down state's frame spells its state and cause in snake case.
    #[test]
    fn a_down_stream_frame_is_snake_case() {
        let ev = event(ControlKind::Stream {
            subscription: btc_trades(),
            state: SubscriptionState::Down {
                cause: DownCause::Provider(DisconnectCause::Unauthenticated),
            },
        });
        let json = serde_json::to_value(to_wire(&ev).unwrap()).unwrap();
        assert_eq!(
            json,
            serde_json::json!({
                "type": "stream",
                "instrument": { "provider": "alpaca", "symbol": "BTC/USD" },
                "kind": "trade",
                "at": 1,
                "state": { "down": { "cause": { "provider": "unauthenticated" } } },
            })
        );
        assert_eq!(round_trip(&ev), ev);
    }

    #[test]
    fn each_stream_state_round_trips() {
        for state in [
            SubscriptionState::Pending,
            SubscriptionState::Up {
                data: MarketDataState::Realtime,
            },
            SubscriptionState::Down {
                cause: DownCause::Provider(DisconnectCause::Unauthenticated),
            },
            SubscriptionState::Down {
                cause: DownCause::Refused,
            },
            SubscriptionState::Ended,
        ] {
            let ev = event(ControlKind::Stream {
                subscription: SubscriptionRef {
                    instrument: inst("BTC/USD"),
                    kind: EventKind::Bar(BarInterval::FiveMinute),
                },
                state,
            });
            assert_eq!(round_trip(&ev), ev, "{state:?}");
        }
    }

    /// An up state whose data state is a string this build does not know
    /// decodes as `Unknown` rather than failing the frame.
    #[test]
    fn an_up_state_with_an_unrecognised_data_state_decodes_to_unknown() {
        let ev = event(ControlKind::Stream {
            subscription: btc_trades(),
            state: SubscriptionState::Up {
                data: MarketDataState::Delayed,
            },
        });
        let mut json = serde_json::to_value(to_wire(&ev).expect("encodable")).expect("ser");
        json["state"]["up"]["data"] = serde_json::Value::from("not_a_state_yet");
        let MarketEvent::Control(Control {
            kind: ControlKind::Stream { state, .. },
            ..
        }) = from_wire(&decode_frame(&json.to_string()))
        else {
            panic!("not a state control");
        };
        assert_eq!(
            state,
            SubscriptionState::Up {
                data: MarketDataState::Unknown
            }
        );
    }

    /// A control frame carries its time and no `seq`.
    #[test]
    fn session_closing_round_trips_with_no_seq() {
        let ev = event(ControlKind::SessionClosing);
        let json = serde_json::to_value(to_wire(&ev).expect("encodable")).expect("ser");
        assert_eq!(
            json,
            serde_json::json!({ "type": "session_closing", "at": 1 })
        );
        assert_eq!(round_trip(&ev), ev);
    }

    #[test]
    fn rx_ts_carried_not_synthesized() {
        let ev = MarketEvent::Trade(Trade {
            instrument: inst("BTC/USD"),
            source_ts: Timestamp(111),
            rx_ts: Timestamp(999_999),
            seq: Seq(1),
            price: Price(1),
            size: Quantity::from_raw(1),
        });
        let back = round_trip(&ev);
        let MarketEvent::Trade(t) = back else {
            panic!("wrong variant")
        };
        assert_eq!(t.rx_ts, Timestamp(999_999));
        assert_ne!(t.rx_ts, t.source_ts);
    }
}
