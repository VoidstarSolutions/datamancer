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

/// `value`'s index in `table`, compared by `same`; for a `const` block, where
/// a value the table lacks stops the build.
macro_rules! code_in {
    ($table:expr, $same:expr, $value:expr) => {{
        let table = $table;
        let mut i = 0;
        loop {
            assert!(i < table.len(), "a value is missing from its wire table");
            if $same(table[i], $value) {
                #[allow(clippy::cast_possible_truncation, reason = "wire tables are short")]
                break i as u8;
            }
            i += 1;
        }
    }};
}

/// The value at `code` in `table`, if the table reaches it.
fn decode<T: Copy>(table: &[T], code: u8) -> Option<T> {
    table.get(usize::from(code)).copied()
}

const fn same_interval(a: BarInterval, b: BarInterval) -> bool {
    a as u8 == b as u8
}

const fn same_cause(a: DisconnectCause, b: DisconnectCause) -> bool {
    a as u8 == b as u8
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

    const fn same(a: Self, b: Self) -> bool {
        a as u8 == b as u8
    }

    /// The state's wire code.
    #[must_use]
    pub const fn to_wire(self) -> u8 {
        match self {
            Self::Realtime => const { code_in!(Self::WIRE, Self::same, Self::Realtime) },
            Self::Delayed => const { code_in!(Self::WIRE, Self::same, Self::Delayed) },
            Self::Frozen => const { code_in!(Self::WIRE, Self::same, Self::Frozen) },
            Self::Unknown => const { code_in!(Self::WIRE, Self::same, Self::Unknown) },
            Self::DelayedFrozen => const { code_in!(Self::WIRE, Self::same, Self::DelayedFrozen) },
        }
    }

    /// The state `code` names, or `None` for a code this build does not
    /// know. A reader that follows the type's contract reads `None` as
    /// [`MarketDataState::Unknown`].
    #[must_use]
    pub fn from_wire(code: u8) -> Option<Self> {
        decode(&Self::WIRE, code)
    }
}

impl DisconnectCause {
    const WIRE: [Self; 4] = [
        Self::Error,
        Self::Unauthenticated,
        Self::CompanionUnreachable,
        Self::Disabled,
    ];

    /// The cause's wire code.
    #[must_use]
    pub const fn to_wire(self) -> u8 {
        match self {
            Self::Error => const { code_in!(Self::WIRE, same_cause, Self::Error) },
            Self::Unauthenticated => {
                const { code_in!(Self::WIRE, same_cause, Self::Unauthenticated) }
            }
            Self::CompanionUnreachable => {
                const { code_in!(Self::WIRE, same_cause, Self::CompanionUnreachable) }
            }
            Self::Disabled => const { code_in!(Self::WIRE, same_cause, Self::Disabled) },
        }
    }

    /// The cause `code` names, or `None` for a code this build does not know.
    #[must_use]
    pub fn from_wire(code: u8) -> Option<Self> {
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
            (Self::Provider(a), Self::Provider(b)) => same_cause(a, b),
            (Self::Link, Self::Link) | (Self::Refused, Self::Refused) => true,
            _ => false,
        }
    }

    /// The cause's wire code.
    #[must_use]
    pub const fn to_wire(self) -> u8 {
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
    pub fn from_wire(code: u8) -> Option<Self> {
        decode(&Self::WIRE, code)
    }
}

impl EventKind {
    /// One code per kind, each bar interval its own.
    const WIRE: [Self; 8] = [
        Self::Trade,
        Self::Quote,
        Self::Bar(BarInterval::OneSecond),
        Self::Bar(BarInterval::OneMinute),
        Self::Bar(BarInterval::FiveMinute),
        Self::Bar(BarInterval::FifteenMinute),
        Self::Bar(BarInterval::OneHour),
        Self::Bar(BarInterval::OneDay),
    ];

    const fn same(a: Self, b: Self) -> bool {
        match (a, b) {
            (Self::Trade, Self::Trade) | (Self::Quote, Self::Quote) => true,
            (Self::Bar(a), Self::Bar(b)) => same_interval(a, b),
            _ => false,
        }
    }

    /// The kind's wire code.
    #[must_use]
    pub const fn to_wire(self) -> u8 {
        use BarInterval as I;
        match self {
            Self::Trade => const { code_in!(Self::WIRE, Self::same, Self::Trade) },
            Self::Quote => const { code_in!(Self::WIRE, Self::same, Self::Quote) },
            Self::Bar(I::OneSecond) => {
                const { code_in!(Self::WIRE, Self::same, Self::Bar(I::OneSecond)) }
            }
            Self::Bar(I::OneMinute) => {
                const { code_in!(Self::WIRE, Self::same, Self::Bar(I::OneMinute)) }
            }
            Self::Bar(I::FiveMinute) => {
                const { code_in!(Self::WIRE, Self::same, Self::Bar(I::FiveMinute)) }
            }
            Self::Bar(I::FifteenMinute) => {
                const { code_in!(Self::WIRE, Self::same, Self::Bar(I::FifteenMinute)) }
            }
            Self::Bar(I::OneHour) => {
                const { code_in!(Self::WIRE, Self::same, Self::Bar(I::OneHour)) }
            }
            Self::Bar(I::OneDay) => {
                const { code_in!(Self::WIRE, Self::same, Self::Bar(I::OneDay)) }
            }
        }
    }

    /// The kind `code` names, or `None` for a code this build does not know.
    #[must_use]
    pub fn from_wire(code: u8) -> Option<Self> {
        decode(&Self::WIRE, code)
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

    const fn same(a: Self, b: Self) -> bool {
        a as u8 == b as u8
    }

    /// The tag's wire code.
    #[must_use]
    pub const fn to_wire(self) -> u8 {
        match self {
            Self::Gap => const { code_in!(Self::WIRE, Self::same, Self::Gap) },
            Self::Stream => const { code_in!(Self::WIRE, Self::same, Self::Stream) },
            Self::SessionClosing => {
                const { code_in!(Self::WIRE, Self::same, Self::SessionClosing) }
            }
        }
    }

    /// The tag `code` names, or `None` for a code this build does not know.
    #[must_use]
    pub fn from_wire(code: u8) -> Option<Self> {
        decode(&Self::WIRE, code)
    }
}

/// [`SubscriptionState`]'s variant, without its payload.
#[derive(Clone, Copy)]
enum StateTag {
    Pending,
    Up,
    Down,
    Ended,
}

impl StateTag {
    const WIRE: [Self; 4] = [Self::Pending, Self::Up, Self::Down, Self::Ended];

    const fn same(a: Self, b: Self) -> bool {
        a as u8 == b as u8
    }
}

impl SubscriptionState {
    /// The state's wire form: its tag, and the code of its payload, which is
    /// the [`MarketDataState`] code of an `Up`, the [`DownCause`] code of a
    /// `Down`, and `0` for the states that carry none.
    #[must_use]
    pub const fn to_wire(self) -> (u8, u8) {
        match self {
            Self::Pending => (
                const { code_in!(StateTag::WIRE, StateTag::same, StateTag::Pending) },
                0,
            ),
            Self::Up { data } => (
                const { code_in!(StateTag::WIRE, StateTag::same, StateTag::Up) },
                data.to_wire(),
            ),
            Self::Down { cause } => (
                const { code_in!(StateTag::WIRE, StateTag::same, StateTag::Down) },
                cause.to_wire(),
            ),
            Self::Ended => (
                const { code_in!(StateTag::WIRE, StateTag::same, StateTag::Ended) },
                0,
            ),
        }
    }

    /// The state a tag and payload code name, as [`to_wire`](Self::to_wire)
    /// writes them.
    ///
    /// `None` for a tag this build does not know, a cause this build does not
    /// know, or a nonzero code on a state that carries no payload. A data
    /// state this build does not know reads as [`MarketDataState::Unknown`],
    /// as that type's contract says.
    #[must_use]
    pub fn from_wire(tag: u8, code: u8) -> Option<Self> {
        match decode(&StateTag::WIRE, tag)? {
            StateTag::Pending => (code == 0).then_some(Self::Pending),
            StateTag::Up => Some(Self::Up {
                data: MarketDataState::from_wire(code).unwrap_or_default(),
            }),
            StateTag::Down => DownCause::from_wire(code).map(|cause| Self::Down { cause }),
            StateTag::Ended => (code == 0).then_some(Self::Ended),
        }
    }
}

#[cfg(test)]
mod tests {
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
    fn disconnect_causes_round_trip() {
        round_trips(
            &CAUSES,
            DisconnectCause::to_wire,
            DisconnectCause::from_wire,
        );
    }

    #[test]
    fn down_causes_round_trip() {
        round_trips(&down_causes(), DownCause::to_wire, DownCause::from_wire);
    }

    #[test]
    fn event_kinds_round_trip() {
        let kinds: Vec<EventKind> = EventKind::enumerate().collect();
        assert_eq!(kinds.len(), 2 + BarInterval::ALL.len());
        round_trips(&kinds, EventKind::to_wire, EventKind::from_wire);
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

    #[test]
    fn subscription_states_round_trip_as_tag_and_code() {
        let states = subscription_states();
        let mut wires: Vec<(u8, u8)> = states.iter().map(|s| s.to_wire()).collect();
        for state in &states {
            let (tag, code) = state.to_wire();
            assert_eq!(
                SubscriptionState::from_wire(tag, code),
                Some(*state),
                "{state:?}"
            );
        }
        wires.sort_unstable();
        wires.dedup();
        assert_eq!(wires.len(), states.len(), "wire forms are not distinct");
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
        .map(|s| s.to_wire().0)
        .collect();
        assert_eq!(tags, [0, 1, 2, 3]);
        assert_eq!(SubscriptionState::from_wire(4, 0), None);
    }

    #[test]
    fn a_subscription_states_code_is_checked_against_its_tag() {
        // A payload-free state carries no code.
        assert_eq!(SubscriptionState::from_wire(0, 1), None);
        assert_eq!(SubscriptionState::from_wire(3, 1), None);
        // A cause this build cannot name is refused.
        assert_eq!(SubscriptionState::from_wire(2, u8::MAX), None);
        // A data state this build cannot name reads as unknown, as the
        // state's own contract says.
        assert_eq!(
            SubscriptionState::from_wire(1, u8::MAX),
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
