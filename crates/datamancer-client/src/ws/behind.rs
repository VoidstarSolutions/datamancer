//! What the reader of a connection's events is given when it falls behind.
//!
//! Events wait in a bounded buffer. One that does not fit is owed to its
//! subscription: data and `Gap`s as one widened `Gap`, states as the latest,
//! an `Ended` as itself. What a subscription is owed goes out after the events
//! that were waiting then, and ahead of any newer one of its pair. It keeps the
//! "Guarantees" of `datamancer`'s `resume` module, with one fold more: the
//! subscriptions of a pair that ended unread are told as one, every loss in its
//! `Gap` and the newest `Ended` after it, so what is owed is bounded however
//! many there were.

use std::collections::{HashMap, VecDeque};

use datamancer_core::{
    Control, ControlKind, EventKind, GapSpan, MarketEvent, SubscriptionRef, SubscriptionState,
    Timestamp,
};

/// The events between a connection and their reader. Neither end waits.
pub(super) struct Behind {
    capacity: usize,
    clock: fn() -> Timestamp,
    buffer: VecDeque<MarketEvent>,
    /// How many events were read out of `buffer`, ever.
    read: u64,
    /// What one subscription was owed, being read ahead of `buffer`.
    due: VecDeque<MarketEvent>,
    /// The subscriptions that are open or owed something.
    subscriptions: HashMap<SubscriptionRef, Subscription>,
    /// The subscriptions owed something, each with the count `read` has once
    /// its turn has come.
    owing: VecDeque<(SubscriptionRef, u64)>,
    closing: Closing,
}

enum Closing {
    NotTold,
    Told(MarketEvent),
    Read,
}

impl Behind {
    /// `clock` stamps the `Gap`s made here.
    pub(super) fn new(capacity: usize, clock: fn() -> Timestamp) -> Self {
        Self {
            capacity: capacity.max(1),
            clock,
            buffer: VecDeque::new(),
            read: 0,
            due: VecDeque::new(),
            subscriptions: HashMap::new(),
            owing: VecDeque::new(),
            closing: Closing::NotTold,
        }
    }

    pub(super) fn capacity(&self) -> usize {
        self.capacity
    }

    /// Take the connection's next event, and say whether there was room for it.
    /// Nothing is taken after a `SessionClosing`, which is the last there is to
    /// read.
    pub(super) fn take(&mut self, event: MarketEvent) -> bool {
        if !matches!(self.closing, Closing::NotTold) {
            return true;
        }
        if is_closing(&event) {
            self.closing = Closing::Told(event);
            return true;
        }
        let Some(name) = subscription_of(&event) else {
            // Nothing `from_wire` makes: all but a `SessionClosing` name one. The
            // loss of an event that did not could not be told, so it is kept.
            self.buffer.push_back(event);
            return true;
        };
        let subscription = self.subscriptions.entry(name.clone()).or_default();
        let owed = subscription.owed();
        let fits = self.buffer.len() + owed < self.capacity;
        if fits {
            if owed > 0 {
                self.buffer.extend(subscription.settle(&name, self.clock));
            }
            subscription.told.note(&event);
            self.buffer.push_back(event);
        } else {
            subscription.owe(event);
        }
        match (owed > 0, subscription.owed() > 0) {
            (true, false) => self.owing.retain(|(owing, _)| *owing != name),
            (false, true) => {
                let turn = self.read + self.buffer.len() as u64;
                self.owing.push_back((name.clone(), turn));
            }
            _ => {}
        }
        self.forget_if_over(&name);
        fits
    }

    /// The event the reader is given next.
    pub(super) fn next(&mut self) -> Option<MarketEvent> {
        if self.due.is_empty()
            && let Some((name, _)) = self.owing.pop_front_if(|(_, turn)| *turn <= self.read)
        {
            if let Some(subscription) = self.subscriptions.get_mut(&name) {
                self.due.extend(subscription.settle(&name, self.clock));
            }
            self.forget_if_over(&name);
        }
        if let Some(event) = self.due.pop_front() {
            return Some(event);
        }
        if let Some(event) = self.buffer.pop_front() {
            self.read += 1;
            return Some(event);
        }
        match std::mem::replace(&mut self.closing, Closing::Read) {
            Closing::Told(event) => Some(event),
            unchanged => {
                self.closing = unchanged;
                None
            }
        }
    }

    fn forget_if_over(&mut self, name: &SubscriptionRef) {
        if self
            .subscriptions
            .get(name)
            .is_some_and(|subscription| !subscription.told.is_open() && subscription.owed() == 0)
        {
            self.subscriptions.remove(name);
        }
    }
}

/// One pair's subscriptions: what the reader is told ahead of what it is owed,
/// and what it is owed.
#[derive(Default)]
struct Subscription {
    told: Told,
    ended: Option<Ended>,
    /// Of the subscription that has not ended.
    open: Owed,
}

/// What the reader is told of the pair's subscription that is open.
#[derive(Default)]
enum Told {
    #[default]
    Nothing,
    /// Its last state, or `None` with only data or a `Gap` told.
    Open(Option<SubscriptionState>),
}

/// The subscriptions that ended unread, as the one they are told as.
struct Ended {
    owed: Owed,
    end: Control,
}

#[derive(Default)]
struct Owed {
    state: Option<Control>,
    lost: Option<Lost>,
}

/// Data the reader is not given.
struct Lost {
    /// `None` when it is not known.
    span: Option<GapSpan>,
}

impl Told {
    fn is_open(&self) -> bool {
        matches!(self, Self::Open(_))
    }

    fn note(&mut self, event: &MarketEvent) {
        match stream_state(event) {
            Some(SubscriptionState::Ended) => *self = Self::Nothing,
            Some(state) => *self = Self::Open(Some(state)),
            None if !self.is_open() => *self = Self::Open(None),
            None => {}
        }
    }
}

impl Subscription {
    /// How many events are owed.
    fn owed(&self) -> usize {
        let ended = self.ended.as_ref().map_or(0, |ended| 1 + ended.owed.len());
        ended + self.open.len()
    }

    fn owe(&mut self, event: MarketEvent) {
        match (stream_state(&event), event) {
            (Some(SubscriptionState::Ended), MarketEvent::Control(end)) => self.owe_end(end),
            (Some(state), MarketEvent::Control(control)) => {
                let is_told = self.ended.is_none()
                    && matches!(self.told, Told::Open(Some(told)) if told == state);
                self.open.state = (!is_told).then_some(control);
            }
            (_, event) => {
                let span = lost_span(&event);
                self.open.lose(Lost { span });
            }
        }
    }

    /// End the open subscription, as one with those that ended unread before it.
    /// The last state of one the reader is told of already goes untold.
    fn owe_end(&mut self, end: Control) {
        let mut owed = std::mem::take(&mut self.open);
        if let Some(before) = self.ended.take() {
            owed.state = owed.state.or(before.owed.state);
            if let Some(lost) = before.owed.lost {
                owed.lose(lost);
            }
        }
        if self.told.is_open() {
            owed.state = None;
        }
        self.ended = Some(Ended { owed, end });
    }

    /// Take what is owed, in the order it is told: the ended subscriptions
    /// before the open one, and each one's state ahead of its `Gap` unless it
    /// was told a state before.
    fn settle(&mut self, name: &SubscriptionRef, clock: fn() -> Timestamp) -> Vec<MarketEvent> {
        let mut events = Vec::with_capacity(self.owed());
        if let Some(Ended { owed, end }) = self.ended.take() {
            events.extend(owed.into_events(&self.told, name, clock));
            events.push(MarketEvent::Control(end));
            self.told = Told::Nothing;
        }
        let open = std::mem::take(&mut self.open);
        let open = open.into_events(&self.told, name, clock);
        for event in open {
            self.told.note(&event);
            events.push(event);
        }
        events
    }
}

impl Owed {
    fn len(&self) -> usize {
        usize::from(self.state.is_some()) + usize::from(self.lost.is_some())
    }

    fn lose(&mut self, more: Lost) {
        self.lost = Some(match self.lost.take() {
            Some(lost) => lost.and(more),
            None => more,
        });
    }

    fn into_events(
        self,
        told: &Told,
        name: &SubscriptionRef,
        clock: fn() -> Timestamp,
    ) -> impl Iterator<Item = MarketEvent> + use<> {
        let state = self.state.map(MarketEvent::Control);
        let gap = self.lost.map(|Lost { span }| {
            MarketEvent::Control(Control {
                at: clock(),
                kind: ControlKind::Gap {
                    subscription: name.clone(),
                    span,
                },
            })
        });
        let in_order = if told.is_open() {
            [gap, state]
        } else {
            [state, gap]
        };
        in_order.into_iter().flatten()
    }
}

impl Lost {
    fn and(self, more: Self) -> Self {
        let span = self.span.zip(more.span).map(|(one, other)| {
            GapSpan::new(
                one.from_source_ts.min(other.from_source_ts),
                one.to_source_ts.max(other.to_source_ts),
            )
        });
        Self { span }
    }
}

fn stream_state(event: &MarketEvent) -> Option<SubscriptionState> {
    match event {
        MarketEvent::Control(Control {
            kind: ControlKind::Stream { state, .. },
            ..
        }) => Some(*state),
        _ => None,
    }
}

fn is_closing(event: &MarketEvent) -> bool {
    matches!(
        event,
        MarketEvent::Control(Control {
            kind: ControlKind::SessionClosing,
            ..
        })
    )
}

fn subscription_of(event: &MarketEvent) -> Option<SubscriptionRef> {
    let (instrument, kind) = match event {
        MarketEvent::Trade(trade) => (&trade.instrument, EventKind::Trade),
        MarketEvent::Quote(quote) => (&quote.instrument, EventKind::Quote),
        MarketEvent::Bar(bar) => (&bar.instrument, EventKind::Bar(bar.interval)),
        MarketEvent::Control(control) => return control.kind.subscription().cloned(),
        _ => return None,
    };
    Some(SubscriptionRef {
        instrument: instrument.clone(),
        kind,
    })
}

/// The span lost with `event`: a data event's own `source_ts`, or a `Gap`'s
/// span.
fn lost_span(event: &MarketEvent) -> Option<GapSpan> {
    let from = match event {
        MarketEvent::Trade(trade) => trade.source_ts,
        MarketEvent::Quote(quote) => quote.source_ts,
        MarketEvent::Bar(bar) => bar.source_ts,
        MarketEvent::Control(control) => {
            return match &control.kind {
                ControlKind::Gap { span, .. } => span.clone(),
                ControlKind::Stream { .. } | ControlKind::SessionClosing => None,
            };
        }
        _ => return None,
    };
    Some(GapSpan::new(from, Timestamp(from.0.saturating_add(1))))
}

#[cfg(test)]
mod tests {
    use std::fmt::Debug;

    use datamancer_core::{
        Control, ControlKind, DownCause, GapSpan, Instrument, MarketDataState, MarketEvent, Price,
        ProviderId, Quantity, Seq, SubscriptionRef, SubscriptionState, Timestamp, Trade,
    };

    use super::super::WsConfig;
    use super::{Behind, subscription_of};

    /// The time every gap made here is stamped with.
    const TOLD_AT: Timestamp = Timestamp(-1);

    const UP: SubscriptionState = SubscriptionState::Up {
        data: MarketDataState::Realtime,
    };
    const DOWN: SubscriptionState = SubscriptionState::Down {
        cause: DownCause::Refused,
    };

    fn behind(capacity: usize) -> Behind {
        Behind::new(capacity, || TOLD_AT)
    }

    fn pair(symbol: &'static str) -> SubscriptionRef {
        SubscriptionRef {
            instrument: Instrument::from_static(ProviderId::from_static("test"), symbol),
            kind: datamancer_core::EventKind::Trade,
        }
    }

    /// A trade of `symbol`, made at `ts` as its `seq`-th.
    fn trade(symbol: &'static str, seq: u64, ts: i64) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: pair(symbol).instrument,
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(ts),
            seq: Seq(seq),
            price: Price(1),
            size: Quantity::from_raw(1),
        })
    }

    fn state(symbol: &'static str, at: i64, state: SubscriptionState) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(at),
            kind: ControlKind::Stream {
                subscription: pair(symbol),
                state,
            },
        })
    }

    fn gap_at(at: Timestamp, symbol: &'static str, span: Option<(i64, i64)>) -> MarketEvent {
        MarketEvent::Control(Control {
            at,
            kind: ControlKind::Gap {
                subscription: pair(symbol),
                span: span.map(|(from, to)| GapSpan::new(Timestamp(from), Timestamp(to))),
            },
        })
    }

    /// A gap the reader is told of what was dropped here.
    fn gap(symbol: &'static str, from: i64, to: i64) -> MarketEvent {
        gap_at(TOLD_AT, symbol, Some((from, to)))
    }

    fn closing() -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(999),
            kind: ControlKind::SessionClosing,
        })
    }

    fn take_all(behind: &mut Behind, events: impl IntoIterator<Item = MarketEvent>) {
        for event in events {
            behind.take(event);
        }
    }

    fn read_all(behind: &mut Behind) -> Vec<MarketEvent> {
        std::iter::from_fn(|| behind.next()).collect()
    }

    /// Room is taken as events come, not for a whole buffer at the start.
    #[test]
    fn an_unused_buffer_takes_no_memory() {
        let mut unused = behind(WsConfig::DEFAULT_EVENT_BUFFER);
        assert_eq!(unused.buffer.capacity(), 0);
        unused.take(trade("A", 1, 1));
        assert!(unused.buffer.capacity() < 64);
    }

    #[test]
    fn within_the_buffer_nothing_is_changed() {
        let mut behind = behind(5);
        let events = [
            state("A", 1, SubscriptionState::Pending),
            trade("A", 1, 10),
            gap_at(Timestamp(2), "A", Some((11, 12))),
            trade("A", 3, 9),
            state("A", 3, SubscriptionState::Ended),
        ];
        for _ in 0..3 {
            take_all(&mut behind, events.clone());
            assert_eq!(read_all(&mut behind), events);
        }
    }

    #[test]
    fn an_overrun_ws_reader_is_owed_one_gap_and_the_latest_state() {
        let mut behind = behind(4);
        take_all(
            &mut behind,
            (1..=10).map(|n| trade("A", n, 100 + n.cast_signed())),
        );
        behind.take(state("A", 1, DOWN));
        behind.take(state("A", 2, UP));
        take_all(&mut behind, [trade("A", 11, 111), trade("A", 12, 112)]);

        let mut given: Vec<_> = (0..4).filter_map(|_| behind.next()).collect();
        behind.take(trade("A", 13, 113));
        given.extend(read_all(&mut behind));

        let mut expected: Vec<_> = (1..=4)
            .map(|n| trade("A", n, 100 + n.cast_signed()))
            .collect();
        expected.extend([gap("A", 105, 113), state("A", 2, UP), trade("A", 13, 113)]);
        assert_eq!(given, expected);
    }

    #[test]
    fn a_gap_spans_the_dropped_data_whatever_order_it_came_in() {
        let mut behind = behind(1);
        take_all(
            &mut behind,
            [(1, 10), (2, 50), (3, 20), (4, 70), (5, 60)].map(|(seq, ts)| trade("A", seq, ts)),
        );
        assert_eq!(read_all(&mut behind), [trade("A", 1, 10), gap("A", 20, 71)]);
    }

    #[test]
    fn two_pairs_are_owed_apart() {
        let mut behind = behind(2);
        take_all(
            &mut behind,
            [
                state("A", 1, UP),
                state("B", 2, UP),
                trade("A", 1, 10),
                trade("B", 1, 500),
                trade("A", 2, 11),
                state("B", 3, DOWN),
            ],
        );
        assert_eq!(
            read_all(&mut behind),
            [
                state("A", 1, UP),
                state("B", 2, UP),
                gap("A", 10, 12),
                gap("B", 500, 501),
                state("B", 3, DOWN),
            ]
        );
    }

    /// The pair that lost nothing goes on, though another is owed.
    #[test]
    fn a_pair_that_is_owed_nothing_is_not_held_up() {
        let mut behind = behind(2);
        take_all(
            &mut behind,
            [state("A", 1, UP), state("B", 2, UP), trade("A", 1, 10)],
        );
        assert_eq!(behind.next(), Some(state("A", 1, UP)));
        behind.take(trade("B", 1, 20));
        assert_eq!(
            read_all(&mut behind),
            [state("B", 2, UP), gap("A", 10, 11), trade("B", 1, 20)]
        );
    }

    #[test]
    fn an_ended_subscription_is_told_ended_last() {
        let mut behind = behind(1);
        take_all(
            &mut behind,
            [
                state("A", 1, UP),
                trade("A", 1, 10),
                state("A", 2, DOWN),
                state("A", 3, SubscriptionState::Ended),
            ],
        );
        assert_eq!(
            read_all(&mut behind),
            [
                state("A", 1, UP),
                gap("A", 10, 11),
                state("A", 3, SubscriptionState::Ended),
            ]
        );
    }

    /// What a later subscription of the pair is owed goes after the end of the
    /// earlier one, its state ahead of its loss.
    #[test]
    fn a_later_subscription_is_told_after_the_end_of_the_one_before() {
        let mut behind = behind(1);
        take_all(
            &mut behind,
            [
                state("A", 1, UP),
                trade("A", 1, 10),
                state("A", 2, SubscriptionState::Ended),
                state("A", 3, SubscriptionState::Pending),
                trade("A", 1, 20),
                state("A", 4, UP),
            ],
        );
        assert_eq!(
            read_all(&mut behind),
            [
                state("A", 1, UP),
                gap("A", 10, 11),
                state("A", 2, SubscriptionState::Ended),
                state("A", 4, UP),
                gap("A", 20, 21),
            ]
        );
    }

    #[test]
    fn a_later_subscription_in_another_state_is_told_after_the_end_too() {
        let mut behind = behind(1);
        let events = [
            state("A", 1, UP),
            trade("A", 1, 10),
            state("A", 2, SubscriptionState::Ended),
            state("A", 3, DOWN),
            trade("A", 1, 20),
        ];
        take_all(&mut behind, events);
        assert_eq!(
            read_all(&mut behind),
            [
                state("A", 1, UP),
                gap("A", 10, 11),
                state("A", 2, SubscriptionState::Ended),
                state("A", 3, DOWN),
                gap("A", 20, 21),
            ]
        );
    }

    /// Subscriptions that all ended unread go as one: every loss in its gap,
    /// under the newest end.
    #[test]
    fn subscriptions_that_ended_unread_are_told_as_one() {
        let mut behind = behind(1);
        behind.take(state("A", 1, UP));
        for n in 0..3 {
            behind.take(trade("A", 1, 10 + n));
            behind.take(state("A", 20 + n, SubscriptionState::Ended));
            behind.take(state("A", 30 + n, SubscriptionState::Pending));
        }
        assert_eq!(
            read_all(&mut behind),
            [
                state("A", 1, UP),
                gap("A", 10, 13),
                state("A", 22, SubscriptionState::Ended),
                state("A", 32, SubscriptionState::Pending),
            ]
        );
    }

    /// A subscription opened and ended after an `Ended` the reader was given
    /// keeps its state, so that no `Ended` follows another.
    #[test]
    fn an_ended_never_follows_another() {
        let mut behind = behind(1);
        behind.take(state("A", 1, SubscriptionState::Ended));
        behind.take(state("A", 2, SubscriptionState::Pending));
        behind.take(state("A", 3, SubscriptionState::Ended));
        assert_eq!(
            read_all(&mut behind),
            [
                state("A", 1, SubscriptionState::Ended),
                state("A", 2, SubscriptionState::Pending),
                state("A", 3, SubscriptionState::Ended),
            ]
        );
    }

    #[test]
    fn a_state_the_reader_was_already_given_is_not_told_again() {
        let mut behind = behind(1);
        take_all(
            &mut behind,
            [state("A", 1, UP), state("A", 2, DOWN), state("A", 3, UP)],
        );
        assert_eq!(read_all(&mut behind), [state("A", 1, UP)]);
    }

    #[test]
    fn a_gap_from_the_daemon_widens_the_pending_one() {
        let mut behind = behind(1);
        take_all(
            &mut behind,
            [
                trade("A", 1, 10),
                trade("A", 2, 20),
                gap_at(Timestamp(5), "A", Some((21, 40))),
            ],
        );
        assert_eq!(read_all(&mut behind), [trade("A", 1, 10), gap("A", 20, 40)]);

        take_all(
            &mut behind,
            [
                trade("A", 9, 50),
                trade("A", 10, 60),
                gap_at(Timestamp(6), "A", None),
                trade("A", 12, 70),
            ],
        );
        assert_eq!(
            read_all(&mut behind),
            [trade("A", 9, 50), gap_at(TOLD_AT, "A", None)]
        );
    }

    #[test]
    fn session_closing_is_never_dropped() {
        let mut behind = behind(2);
        take_all(&mut behind, (1..=9).map(|n| trade("A", n, n.cast_signed())));
        behind.take(closing());
        assert_eq!(
            read_all(&mut behind),
            [
                trade("A", 1, 1),
                trade("A", 2, 2),
                gap("A", 3, 10),
                closing()
            ]
        );
        behind.take(trade("A", 10, 10));
        assert_eq!(behind.next(), None);
    }

    /// Two events come for each one read, for ever: the reader is still given
    /// data, and the end of a quiet pair.
    #[test]
    fn a_reader_that_never_catches_up_is_given_data_and_every_end() {
        for capacity in [1, 4] {
            let mut behind = behind(capacity);
            take_all(&mut behind, (1..=8).map(|n| trade("A", n, n.cast_signed())));
            behind.take(state("B", 1, UP));
            behind.take(state("B", 2, SubscriptionState::Ended));
            let mut given = Vec::new();
            for n in 0..100 {
                take_all(
                    &mut behind,
                    [9 + 2 * n, 10 + 2 * n].map(|n| trade("A", n, n.cast_signed())),
                );
                given.extend(behind.next());
            }
            let trades = given.iter().filter(|event| event.seq().is_some()).count();
            assert!(trades > 30, "buffer of {capacity}: {trades} trades");
            let end = state("B", 2, SubscriptionState::Ended);
            assert!(given.contains(&end), "buffer of {capacity}");
        }
    }

    /// How many events are held, those owed included.
    fn held(behind: &Behind) -> usize {
        let owed: usize = behind
            .subscriptions
            .values()
            .map(super::Subscription::owed)
            .sum();
        behind.buffer.len() + behind.due.len() + owed
    }

    /// The most a subscription is owed: a state, a gap and an end, then a state
    /// and a gap of the one after.
    const MOST_OWED: usize = 5;

    #[test]
    fn what_an_absent_reader_is_owed_does_not_grow() {
        let mut behind = behind(4);
        for n in 0..10_000 {
            take_all(
                &mut behind,
                [
                    state("A", n, SubscriptionState::Pending),
                    trade("A", 1, n),
                    state("A", n, UP),
                    trade("A", 2, n),
                    state("A", n, SubscriptionState::Ended),
                ],
            );
            assert!(held(&behind) <= 4 + MOST_OWED);
            assert!(behind.owing.len() <= 1);
        }
        assert_eq!(read_all(&mut behind).len(), 4 + 2);
        assert!(behind.subscriptions.is_empty());
    }

    /// A splitmix64 generator.
    struct Random(u64);

    impl Random {
        fn below(&mut self, bound: u64) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)) % bound
        }
    }

    const SYMBOLS: [&str; 3] = ["A", "B", "C"];

    /// A pair as the daemon tells it: its state, `Ended` between two of its
    /// subscriptions, and the last `seq` of the one that is open.
    #[derive(Clone, Copy)]
    struct Told {
        state: SubscriptionState,
        seq: u64,
    }

    /// The daemon's next event. Its time of receipt, or a control's `at`, is
    /// `n`, which no other event has.
    fn next_sent(random: &mut Random, told: &mut [Told; 3], n: i64) -> MarketEvent {
        let which = usize::try_from(random.below(3)).unwrap();
        let (symbol, told) = (SYMBOLS[which], &mut told[which]);
        if told.state == SubscriptionState::Ended {
            let opens_as = [SubscriptionState::Pending, UP, DOWN];
            told.state = opens_as[usize::try_from(random.below(3)).unwrap()];
            told.seq = 0;
            return state(symbol, n, told.state);
        }
        let source_ts = n * 10 + i64::try_from(random.below(100)).unwrap();
        match random.below(20) {
            0 => told.state = SubscriptionState::Ended,
            1 | 2 => {
                told.state = match told.state {
                    UP => DOWN,
                    _ => UP,
                };
            }
            3 => {
                told.seq += 1 + random.below(3);
                let span = (random.below(4) > 0).then_some((source_ts, source_ts + 7));
                return gap_at(Timestamp(n), symbol, span);
            }
            _ => {
                told.seq += 1;
                let MarketEvent::Trade(trade) = trade(symbol, told.seq, source_ts) else {
                    unreachable!()
                };
                return MarketEvent::Trade(Trade {
                    rx_ts: Timestamp(n),
                    ..trade
                });
            }
        }
        state(symbol, n, told.state)
    }

    /// Which event the daemon sent `event` is; `None` for a gap made here.
    fn sent_as(event: &MarketEvent) -> Option<usize> {
        let n = match event {
            MarketEvent::Trade(trade) => trade.rx_ts,
            MarketEvent::Control(control) => control.at,
            other => panic!("not sent: {other:?}"),
        };
        usize::try_from(n.0).ok()
    }

    fn state_of(event: &MarketEvent) -> Option<SubscriptionState> {
        match event {
            MarketEvent::Control(Control {
                kind: ControlKind::Stream { state, .. },
                ..
            }) => Some(*state),
            _ => None,
        }
    }

    fn is_end(event: &MarketEvent) -> bool {
        state_of(event) == Some(SubscriptionState::Ended)
    }

    /// What is lost with an event, or told lost by a gap: its span, if known.
    #[derive(Debug, Clone, Copy, PartialEq)]
    struct Loss(Option<(i64, i64)>);

    impl Loss {
        /// Of `event`; `None` for a state.
        fn of(event: &MarketEvent) -> Option<Self> {
            match event {
                MarketEvent::Trade(trade) => {
                    Some(Self(Some((trade.source_ts.0, trade.source_ts.0 + 1))))
                }
                MarketEvent::Control(Control {
                    kind: ControlKind::Gap { span, .. },
                    ..
                }) => Some(Self(
                    span.as_ref()
                        .map(|span| (span.from_source_ts.0, span.to_source_ts.0)),
                )),
                _ => None,
            }
        }

        fn covers(self, lost: Self) -> bool {
            match (self.0, lost.0) {
                (None, _) => true,
                (Some(_), None) => false,
                (Some(gap), Some(lost)) => gap.0 <= lost.0 && lost.1 <= gap.1,
            }
        }
    }

    fn require(holds: bool, what: &str, seen: impl Debug) -> Result<(), String> {
        holds
            .then_some(())
            .ok_or_else(|| format!("{what}: {seen:?}"))
    }

    /// Check what the reader was `given` of one pair against what the daemon
    /// `sent` of it, each sent event with its place in the whole stream.
    fn check_pair(sent: &[(usize, MarketEvent)], given: &[MarketEvent]) -> Result<(), String> {
        check_given(sent, given)?;
        check_losses(sent, given)?;
        check_ends(sent, given)?;
        // The last state told is the last there is, an `Ended` included.
        let last = |events: &[MarketEvent]| events.iter().rev().find_map(state_of);
        let sent: Vec<_> = sent.iter().map(|(_, event)| event.clone()).collect();
        require(last(&sent) == last(given), "the last state", given)
    }

    fn check_given(sent: &[(usize, MarketEvent)], given: &[MarketEvent]) -> Result<(), String> {
        let mut place = None;
        let mut lifetime = 0;
        let mut reads: Option<SubscriptionState> = None;
        let mut seq = None;
        for event in given {
            if let Some(n) = sent_as(event) {
                // What fits is given as it was received, in its order.
                let original = sent.iter().find(|(at, _)| *at == n).map(|(_, e)| e);
                require(original == Some(event), "changed", event)?;
                require(place < Some(n), "out of order", event)?;
                place = Some(n);
                // An `Ended` comes between the events of two subscriptions.
                let of = sent.iter().take_while(|(at, _)| *at < n);
                let of = of.filter(|(_, event)| is_end(event)).count();
                let is_apart = matches!(reads, None | Some(SubscriptionState::Ended));
                let is_told = of == lifetime || is_end(event) || is_apart;
                require(is_told, "an untold end", event)?;
                lifetime = of;
            }
            let open = reads.is_some_and(|state| state != SubscriptionState::Ended);
            if let Some(state) = state_of(event) {
                // No state is told twice running, and so no `Ended` is.
                require(reads != Some(state), "a state told again", event)?;
                if !open {
                    seq = None;
                }
                reads = Some(state);
                continue;
            }
            // A subscription opens with its state, on the stream and after an
            // `Ended`.
            require(open, "told before the subscription's state", event)?;
            let MarketEvent::Trade(trade) = event else {
                seq = None;
                continue;
            };
            // `seq` is consecutive but for a gap, and starts over only after
            // an `Ended`.
            if let Some(seq) = seq {
                require(trade.seq.0 == seq + 1, "an untold hole", event)?;
            }
            seq = Some(trade.seq.0);
            // Data goes out under the state it arrived under.
            let arrived_under = sent
                .iter()
                .rev()
                .skip_while(|(at, _)| Some(*at) != place)
                .find_map(|(_, event)| state_of(event));
            require(arrived_under == reads, "under another state", event)?;
        }
        Ok(())
    }

    /// Every loss is told by a gap that covers it, after what came before the
    /// loss and before the data after it and the `Ended` of its subscription;
    /// and no gap reaches past what was lost.
    fn check_losses(sent: &[(usize, MarketEvent)], given: &[MarketEvent]) -> Result<(), String> {
        let bounds = |event: &MarketEvent| event.seq().is_some() || is_end(event);
        let made_here = |event: &MarketEvent| Loss::of(event).filter(|_| sent_as(event).is_none());
        let is_given = |n: usize| given.iter().any(|event| sent_as(event) == Some(n));
        let mut lost_in = vec![Vec::new(); given.len()];
        for (n, event) in sent {
            let Some(lost) = Loss::of(event).filter(|_| !is_given(*n)) else {
                continue;
            };
            let bounded_by = |event: &MarketEvent, past: bool| {
                bounds(event) && sent_as(event).is_some_and(|at| (at > *n) == past)
            };
            let from = given
                .iter()
                .rposition(|event| bounded_by(event, false))
                .map_or(0, |last| last + 1);
            let to = given
                .iter()
                .position(|event| bounded_by(event, true))
                .unwrap_or(given.len());
            let mut told = false;
            for at in from..to {
                if let Some(gap) = made_here(&given[at]) {
                    lost_in[at].push(lost);
                    told |= gap.covers(lost);
                }
            }
            require(told, "a loss is not told", (event, given))?;
        }
        for (event, lost) in given.iter().zip(lost_in) {
            let made_of_lost = match made_here(event) {
                None => true,
                Some(Loss(None)) => lost.contains(&Loss(None)),
                Some(Loss(Some((from, to)))) => {
                    let spans = || lost.iter().filter_map(|lost| lost.0);
                    spans().any(|lost| lost.0 == from) && spans().any(|lost| lost.1 == to)
                }
            };
            require(made_of_lost, "a gap of nothing lost", event)?;
        }
        Ok(())
    }

    /// Every `Ended` is told: by itself, or by the next one given, with nothing
    /// but a state given from between the two.
    fn check_ends(sent: &[(usize, MarketEvent)], given: &[MarketEvent]) -> Result<(), String> {
        for (n, end) in sent.iter().filter(|(_, event)| is_end(event)) {
            let ends = given.iter().filter(|event| is_end(event));
            let told_by = ends.filter_map(sent_as).find(|at| at >= n);
            let is_told = told_by.is_some_and(|told_by| {
                let mut data = given.iter().filter(|event| Loss::of(event).is_some());
                !data.any(|event| sent_as(event).is_some_and(|at| (*n..told_by).contains(&at)))
            });
            require(is_told, "an end is not told", (end, given))?;
        }
        Ok(())
    }

    /// One run of `seed`: the daemon sends, and a reader reads in fits and
    /// starts, then to the end.
    fn run(seed: u64) -> Result<(), String> {
        let random = &mut Random(seed);
        let capacity = usize::try_from(1 + random.below(8)).unwrap();
        let mut behind = behind(capacity);
        let mut told = [Told {
            state: SubscriptionState::Ended,
            seq: 0,
        }; 3];
        let (mut sent, mut given) = (Vec::new(), Vec::new());
        let mut fits = Vec::new();
        let mut pace = 0;
        for n in 0..300 {
            let event = next_sent(random, &mut told, n);
            sent.push(event.clone());
            let is_owed = subscription_of(&event)
                .and_then(|name| behind.subscriptions.get(&name))
                .is_some_and(|subscription| subscription.owed() > 0);
            if behind.buffer.len() < capacity && !is_owed {
                fits.push(event.clone());
            }
            behind.take(event);
            require(behind.buffer.len() <= capacity, "the buffer", capacity)?;
            let most = capacity + MOST_OWED * (1 + SYMBOLS.len());
            require(held(&behind) <= most, "held", held(&behind))?;
            if random.below(20) == 0 {
                pace = random.below(4);
            }
            for _ in 0..random.below(pace + 1) {
                given.extend(behind.next());
            }
        }
        let closes = random.below(2) == 0;
        if closes {
            behind.take(closing());
        }
        given.extend(read_all(&mut behind));
        if closes {
            // `SessionClosing` is the last item, whatever was lost.
            require(given.pop() == Some(closing()), "no closing", seed)?;
        }
        for event in &fits {
            require(given.contains(event), "it had room", event)?;
        }
        for symbol in SYMBOLS {
            let of_pair = |event: &MarketEvent| subscription_of(event) == Some(pair(symbol));
            let sent: Vec<_> = sent
                .iter()
                .cloned()
                .enumerate()
                .filter(|(_, event)| of_pair(event))
                .collect();
            let given: Vec<_> = given.iter().filter(|e| of_pair(e)).cloned().collect();
            check_pair(&sent, &given)?;
        }
        Ok(())
    }

    #[test]
    fn what_a_slow_reader_is_given_keeps_the_resume_guarantees() {
        for seed in 0..1_000 {
            if let Err(broken) = run(seed) {
                panic!("seed {seed}: {broken}");
            }
        }
    }
}
