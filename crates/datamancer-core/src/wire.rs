//! Wire codes for core's closed enums.
//!
//! Each enum's code is its value's index in one table, read in both
//! directions, so a value is encoded and decoded from that table alone. Each
//! `to_wire` is an exhaustive match whose arms look their code up at build
//! time: a value the table lacks stops the build, and a new value must be
//! given an arm. A code past a table's end decodes to nothing.

use crate::{
    BarInterval, DisconnectCause, DownCause, EventKind, MarketDataState, SubscriptionState,
};

/// `value`'s index in `table`, compared by `same`, or by discriminant when
/// no `same` is given (a fieldless enum); for a `const` block, where a value
/// the table lacks stops the build.
macro_rules! code_in {
    ($table:expr, $value:expr) => {
        code_in!(@find $table, |entry| entry as u8 == $value as u8)
    };
    ($table:expr, $same:expr, $value:expr) => {
        code_in!(@find $table, |entry| $same(entry, $value))
    };
    (@find $table:expr, |$entry:ident| $hit:expr) => {{
        let table = $table;
        let mut i = 0;
        loop {
            assert!(i < table.len(), "a value is missing from its wire table");
            let $entry = table[i];
            if $hit {
                #[allow(clippy::cast_possible_truncation, reason = "wire tables are short")]
                break i as u8;
            }
            i += 1;
        }
    }};
}

pub(crate) use code_in;

/// The value at `code` in `table`, if the table reaches it.
fn decode<T: Copy>(table: &[T], code: u8) -> Option<T> {
    table.get(usize::from(code)).copied()
}

impl MarketDataState {
    /// Ordered as the shared-memory transport has always sent the states.
    const WIRE: [Self; 5] = [
        Self::Realtime,
        Self::Delayed,
        Self::Frozen,
        Self::Unknown,
        Self::DelayedFrozen,
    ];

    /// The state's wire code.
    #[must_use]
    pub(crate) const fn to_wire(self) -> u8 {
        match self {
            Self::Realtime => const { code_in!(Self::WIRE, Self::Realtime) },
            Self::Delayed => const { code_in!(Self::WIRE, Self::Delayed) },
            Self::Frozen => const { code_in!(Self::WIRE, Self::Frozen) },
            Self::Unknown => const { code_in!(Self::WIRE, Self::Unknown) },
            Self::DelayedFrozen => const { code_in!(Self::WIRE, Self::DelayedFrozen) },
        }
    }

    /// The state `code` names, or `None` for a code this build does not
    /// know. A reader that follows the type's contract reads `None` as
    /// [`MarketDataState::Unknown`].
    #[must_use]
    pub(crate) fn from_wire(code: u8) -> Option<Self> {
        decode(&Self::WIRE, code)
    }
}

impl DownCause {
    /// One code per cause, a provider's causes each their own.
    const WIRE: [Self; 6] = [
        Self::Provider(DisconnectCause::Error),
        Self::Provider(DisconnectCause::Unauthenticated),
        Self::Provider(DisconnectCause::CompanionUnreachable),
        Self::Provider(DisconnectCause::Disabled),
        Self::Link,
        Self::Refused,
    ];

    const fn same(a: Self, b: Self) -> bool {
        match (a, b) {
            (Self::Provider(a), Self::Provider(b)) => a as u8 == b as u8,
            (Self::Link, Self::Link) | (Self::Refused, Self::Refused) => true,
            _ => false,
        }
    }

    /// The cause's wire code.
    #[must_use]
    pub(crate) const fn to_wire(self) -> u8 {
        use DisconnectCause as C;
        match self {
            Self::Provider(C::Error) => {
                const { code_in!(Self::WIRE, Self::same, Self::Provider(C::Error)) }
            }
            Self::Provider(C::Unauthenticated) => {
                const { code_in!(Self::WIRE, Self::same, Self::Provider(C::Unauthenticated)) }
            }
            Self::Provider(C::CompanionUnreachable) => {
                const {
                    code_in!(
                        Self::WIRE,
                        Self::same,
                        Self::Provider(C::CompanionUnreachable)
                    )
                }
            }
            Self::Provider(C::Disabled) => {
                const { code_in!(Self::WIRE, Self::same, Self::Provider(C::Disabled)) }
            }
            Self::Link => const { code_in!(Self::WIRE, Self::same, Self::Link) },
            Self::Refused => const { code_in!(Self::WIRE, Self::same, Self::Refused) },
        }
    }

    /// The cause `code` names, or `None` for a code this build does not know.
    #[must_use]
    pub(crate) fn from_wire(code: u8) -> Option<Self> {
        decode(&Self::WIRE, code)
    }
}

impl BarInterval {
    /// One code per interval. A new interval is appended, never inserted,
    /// whatever its duration.
    const WIRE: [Self; 6] = [
        Self::OneSecond,
        Self::OneMinute,
        Self::FiveMinute,
        Self::FifteenMinute,
        Self::OneHour,
        Self::OneDay,
    ];

    /// The interval's wire code: `0` for `OneSecond`, `1` for `OneMinute`,
    /// `2` for `FiveMinute`, `3` for `FifteenMinute`, `4` for `OneHour` and
    /// `5` for `OneDay`.
    #[must_use]
    pub const fn to_wire(self) -> u8 {
        match self {
            Self::OneSecond => const { code_in!(Self::WIRE, Self::OneSecond) },
            Self::OneMinute => const { code_in!(Self::WIRE, Self::OneMinute) },
            Self::FiveMinute => const { code_in!(Self::WIRE, Self::FiveMinute) },
            Self::FifteenMinute => const { code_in!(Self::WIRE, Self::FifteenMinute) },
            Self::OneHour => const { code_in!(Self::WIRE, Self::OneHour) },
            Self::OneDay => const { code_in!(Self::WIRE, Self::OneDay) },
        }
    }

    /// The interval `code` names, or `None` for a code this build does not
    /// know.
    #[must_use]
    pub fn from_wire(code: u8) -> Option<Self> {
        decode(&Self::WIRE, code)
    }
}

/// [`EventKind`]'s variant, without its payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KindTag {
    Trade,
    Quote,
    Bar,
}

impl KindTag {
    const WIRE: [Self; 3] = [Self::Trade, Self::Quote, Self::Bar];
}

/// An [`EventKind`]'s wire form, as [`EventKind::to_wire`] writes it and
/// [`EventKind::from_wire`] reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct KindCode {
    /// The kind's variant, numbered as [`EventKind::to_wire`] numbers it.
    pub tag: u8,
    /// The [`BarInterval::to_wire`] code of a `Bar`, and `0` for a kind that
    /// carries no interval.
    pub interval: u8,
}

impl EventKind {
    /// The kind's wire form. Its [`tag`](KindCode::tag) numbers the variant:
    /// `0` for `Trade`, `1` for `Quote` and `2` for `Bar`.
    #[must_use]
    pub const fn to_wire(self) -> KindCode {
        match self {
            Self::Trade => KindCode {
                tag: const { code_in!(KindTag::WIRE, KindTag::Trade) },
                interval: 0,
            },
            Self::Quote => KindCode {
                tag: const { code_in!(KindTag::WIRE, KindTag::Quote) },
                interval: 0,
            },
            Self::Bar(interval) => KindCode {
                tag: const { code_in!(KindTag::WIRE, KindTag::Bar) },
                interval: interval.to_wire(),
            },
        }
    }

    /// The kind `code` names, as [`to_wire`](Self::to_wire) writes it.
    ///
    /// `None` for a tag or a bar interval this build does not know, or a
    /// nonzero interval on a kind that carries none.
    #[must_use]
    pub fn from_wire(code: KindCode) -> Option<Self> {
        let KindCode { tag, interval } = code;
        match decode(&KindTag::WIRE, tag)? {
            KindTag::Trade => (interval == 0).then_some(Self::Trade),
            KindTag::Quote => (interval == 0).then_some(Self::Quote),
            KindTag::Bar => BarInterval::from_wire(interval).map(Self::Bar),
        }
    }
}

/// Which kind of control a wire frame carries: the tag a transport encodes a
/// control's kind by, before the fields that kind carries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ControlTag {
    /// Data of a subscription was lost.
    Gap,
    /// A subscription's state.
    Stream,
    /// The session is closing.
    SessionClosing,
}

impl ControlTag {
    const WIRE: [Self; 3] = [Self::Gap, Self::Stream, Self::SessionClosing];

    /// The tag's wire code.
    #[must_use]
    pub const fn to_wire(self) -> u8 {
        match self {
            Self::Gap => const { code_in!(Self::WIRE, Self::Gap) },
            Self::Stream => const { code_in!(Self::WIRE, Self::Stream) },
            Self::SessionClosing => const { code_in!(Self::WIRE, Self::SessionClosing) },
        }
    }

    /// The tag `code` names, or `None` for a code this build does not know.
    #[must_use]
    pub fn from_wire(code: u8) -> Option<Self> {
        decode(&Self::WIRE, code)
    }
}

/// [`SubscriptionState`]'s variant, without its payload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StateTag {
    Pending,
    Up,
    Down,
    Ended,
}

impl StateTag {
    const WIRE: [Self; 4] = [Self::Pending, Self::Up, Self::Down, Self::Ended];
}

/// A [`SubscriptionState`]'s wire form, as
/// [`SubscriptionState::to_wire`] writes it and
/// [`SubscriptionState::from_wire`] reads it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct StateCode {
    /// The state's variant, numbered as [`SubscriptionState::to_wire`]
    /// numbers it.
    pub tag: u8,
    /// The code of the state's payload: the [`MarketDataState`] code of an
    /// `Up`, the [`DownCause`] code of a `Down`, and `0` for a state that
    /// carries none.
    pub payload: u8,
}

impl SubscriptionState {
    /// The state's wire form. Its [`tag`](StateCode::tag) numbers the
    /// variant: `0` for `Pending`, `1` for `Up`, `2` for `Down` and `3` for
    /// `Ended`.
    #[must_use]
    pub const fn to_wire(self) -> StateCode {
        match self {
            Self::Pending => StateCode {
                tag: const { code_in!(StateTag::WIRE, StateTag::Pending) },
                payload: 0,
            },
            Self::Up { data } => StateCode {
                tag: const { code_in!(StateTag::WIRE, StateTag::Up) },
                payload: data.to_wire(),
            },
            Self::Down { cause } => StateCode {
                tag: const { code_in!(StateTag::WIRE, StateTag::Down) },
                payload: cause.to_wire(),
            },
            Self::Ended => StateCode {
                tag: const { code_in!(StateTag::WIRE, StateTag::Ended) },
                payload: 0,
            },
        }
    }

    /// The state `code` names, as [`to_wire`](Self::to_wire) writes it.
    ///
    /// `None` for a tag this build does not know, a cause this build does not
    /// know, or a nonzero payload on a state that carries none. A data state
    /// this build does not know reads as [`MarketDataState::Unknown`], as
    /// that type's contract says.
    #[must_use]
    pub fn from_wire(code: StateCode) -> Option<Self> {
        let StateCode { tag, payload } = code;
        match decode(&StateTag::WIRE, tag)? {
            StateTag::Pending => (payload == 0).then_some(Self::Pending),
            StateTag::Up => Some(Self::Up {
                data: MarketDataState::from_wire(payload).unwrap_or_default(),
            }),
            StateTag::Down => DownCause::from_wire(payload).map(|cause| Self::Down { cause }),
            StateTag::Ended => (payload == 0).then_some(Self::Ended),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{KindCode, StateCode};
    use crate::{
        BarInterval, ControlTag, DisconnectCause, DownCause, EventKind, MarketDataState,
        SubscriptionState,
    };

    /// Every code a table gives is distinct, reads back as its value, and
    /// the code past the table's end reads as nothing.
    fn round_trips<T: Copy + PartialEq + std::fmt::Debug>(
        values: &[T],
        to: fn(T) -> u8,
        from: fn(u8) -> Option<T>,
    ) {
        let mut codes: Vec<u8> = values.iter().map(|v| to(*v)).collect();
        for value in values {
            assert_eq!(from(to(*value)), Some(*value), "{value:?}");
        }
        codes.sort_unstable();
        codes.dedup();
        assert_eq!(codes.len(), values.len(), "codes are not distinct");
        let past = u8::try_from(values.len()).unwrap();
        assert_eq!(from(past), None);
        assert_eq!(from(u8::MAX), None);
    }

    const STATES: [MarketDataState; 5] = [
        MarketDataState::Realtime,
        MarketDataState::Delayed,
        MarketDataState::Frozen,
        MarketDataState::DelayedFrozen,
        MarketDataState::Unknown,
    ];

    const CAUSES: [DisconnectCause; 4] = [
        DisconnectCause::Error,
        DisconnectCause::Unauthenticated,
        DisconnectCause::CompanionUnreachable,
        DisconnectCause::Disabled,
    ];

    fn down_causes() -> Vec<DownCause> {
        CAUSES
            .into_iter()
            .map(DownCause::Provider)
            .chain([DownCause::Link, DownCause::Refused])
            .collect()
    }

    fn subscription_states() -> Vec<SubscriptionState> {
        [SubscriptionState::Pending, SubscriptionState::Ended]
            .into_iter()
            .chain(STATES.map(|data| SubscriptionState::Up { data }))
            .chain(
                down_causes()
                    .into_iter()
                    .map(|cause| SubscriptionState::Down { cause }),
            )
            .collect()
    }

    #[test]
    fn market_data_states_keep_their_codes() {
        // The codes the shared-memory transport has always sent.
        let codes = STATES.map(MarketDataState::to_wire);
        assert_eq!(codes, [0, 1, 2, 4, 3]);
        round_trips(
            &STATES,
            MarketDataState::to_wire,
            MarketDataState::from_wire,
        );
    }

    #[test]
    fn bar_intervals_keep_the_shared_memory_codes() {
        use BarInterval as I;
        // Each interval by name, so that no table's order stands in for it.
        let codes = [
            I::OneSecond,
            I::OneMinute,
            I::FiveMinute,
            I::FifteenMinute,
            I::OneHour,
            I::OneDay,
        ]
        .map(I::to_wire);
        assert_eq!(codes, [0, 1, 2, 3, 4, 5]);
        round_trips(
            &BarInterval::ALL,
            BarInterval::to_wire,
            BarInterval::from_wire,
        );
    }

    /// A kind's tag and interval code.
    const fn kc(tag: u8, interval: u8) -> KindCode {
        KindCode { tag, interval }
    }

    #[test]
    fn event_kinds_keep_the_shared_memory_codes() {
        let codes: Vec<KindCode> = EventKind::enumerate().map(EventKind::to_wire).collect();
        assert_eq!(
            codes,
            [
                kc(0, 0),
                kc(1, 0),
                kc(2, 0),
                kc(2, 1),
                kc(2, 2),
                kc(2, 3),
                kc(2, 4),
                kc(2, 5),
            ]
        );
        for kind in EventKind::enumerate() {
            assert_eq!(EventKind::from_wire(kind.to_wire()), Some(kind), "{kind:?}");
        }
        for unknown in [kc(3, 0), kc(2, 6), kc(0, 1), kc(1, 1)] {
            assert_eq!(EventKind::from_wire(unknown), None, "{unknown:?}");
        }
    }

    #[test]
    fn down_causes_round_trip() {
        round_trips(&down_causes(), DownCause::to_wire, DownCause::from_wire);
    }

    #[test]
    fn control_tags_keep_their_codes() {
        let tags = [
            ControlTag::Gap,
            ControlTag::Stream,
            ControlTag::SessionClosing,
        ];
        assert_eq!(tags.map(ControlTag::to_wire), [0, 1, 2]);
        round_trips(&tags, ControlTag::to_wire, ControlTag::from_wire);
    }

    /// A tag and a payload code.
    const fn code(tag: u8, payload: u8) -> StateCode {
        StateCode { tag, payload }
    }

    #[test]
    fn subscription_states_round_trip_as_a_state_code() {
        let states = subscription_states();
        for state in &states {
            assert_eq!(
                SubscriptionState::from_wire(state.to_wire()),
                Some(*state),
                "{state:?}"
            );
        }
        let codes: HashSet<StateCode> = states.iter().map(|s| s.to_wire()).collect();
        assert_eq!(codes.len(), states.len(), "wire forms are not distinct");
        let tags: Vec<u8> = [
            SubscriptionState::Pending,
            SubscriptionState::Up {
                data: MarketDataState::Realtime,
            },
            SubscriptionState::Down {
                cause: DownCause::Link,
            },
            SubscriptionState::Ended,
        ]
        .iter()
        .map(|s| s.to_wire().tag)
        .collect();
        assert_eq!(tags, [0, 1, 2, 3]);
        assert_eq!(
            SubscriptionState::Up {
                data: MarketDataState::Delayed
            }
            .to_wire(),
            code(1, MarketDataState::Delayed.to_wire()),
            "the tag and the payload each name their own field"
        );
        assert_eq!(SubscriptionState::from_wire(code(4, 0)), None);
    }

    #[test]
    fn a_subscription_states_payload_is_checked_against_its_tag() {
        // A payload-free state carries no payload.
        assert_eq!(SubscriptionState::from_wire(code(0, 1)), None);
        assert_eq!(SubscriptionState::from_wire(code(3, 1)), None);
        // A cause this build cannot name is refused.
        assert_eq!(SubscriptionState::from_wire(code(2, u8::MAX)), None);
        // A data state this build cannot name reads as unknown, as the
        // state's own contract says.
        assert_eq!(
            SubscriptionState::from_wire(code(1, u8::MAX)),
            Some(SubscriptionState::Up {
                data: MarketDataState::Unknown
            })
        );
    }

    #[test]
    fn the_default_subscription_state_is_pending() {
        assert_eq!(SubscriptionState::default(), SubscriptionState::Pending);
    }
}
