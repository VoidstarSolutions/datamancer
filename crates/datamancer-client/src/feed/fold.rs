//! What each wanted pair of a feed reads.
//!
//! A consumer holds the last state it was given for each pair, and that is
//! complete. [`Fold`] decides what it is given, from three things: whether the
//! link is taken to be up, whether the pair's subscribe is accepted on that
//! link, and the states the daemon sends for the pair. The rule, by
//! precedence, is the table on
//! [`FeedEvent::Market`](super::FeedEvent::Market).
//!
//! The fold is pure: it holds no channel and waits for nothing, and its only
//! clock is the one it is made with.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use datamancer_core::{
    Control, ControlKind, DownCause, MarketEvent, SubscriptionRef, SubscriptionState, Timestamp,
};

/// Whether the link is taken to be up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum LinkReads {
    /// No link is up, or the one that is has gone unresponsive.
    Down,
    /// A link is up and responsive.
    Up,
}

/// Whether a pair's subscribe is accepted on the current link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Acceptance {
    /// A subscribe of the pair's spec has no answer on this link yet. The
    /// states the daemon sends meanwhile are kept: the answer and the stream
    /// arrive apart, so a pair's first states can come before its acceptance.
    Unanswered,
    /// The daemon refused the pair on this link.
    NotAccepted,
    /// The daemon holds the pair for this link's session.
    Accepted,
}

/// One pair the fold knows: a wanted pair, or one that is wanted no more
/// while a request of it is in flight or the daemon may hold it.
#[derive(Debug)]
struct Pair {
    /// Whether the consumer wants the pair. One that is not wanted is given
    /// nothing, and what the link sends for it is forwarded as it is; where
    /// its subscribe stands and what the daemon sends are kept all the same,
    /// for a consumer that wants it again.
    wanted: bool,
    acceptance: Acceptance,
    /// The latest state the daemon sent on the current link while the pair
    /// was unanswered or accepted.
    recorded: Option<SubscriptionState>,
    /// The state recorded when the pair, accepted, was asked for again: what
    /// it reads if the answer is that the session holds it as it did.
    before_ask: Option<SubscriptionState>,
    /// The state the consumer was last given.
    given: Option<SubscriptionState>,
}

impl Pair {
    /// What the pair reads, `None` for an accepted pair the daemon has sent
    /// no state for.
    fn reads(&self, link: LinkReads) -> Option<SubscriptionState> {
        match (link, self.acceptance) {
            (LinkReads::Down, _) => Some(SubscriptionState::Down {
                cause: DownCause::Link,
            }),
            (LinkReads::Up, Acceptance::Unanswered | Acceptance::NotAccepted) => {
                Some(SubscriptionState::Down {
                    cause: DownCause::Refused,
                })
            }
            (LinkReads::Up, Acceptance::Accepted) => self.recorded,
        }
    }
}

/// What each wanted pair reads, and so which states a consumer is given.
///
/// [`event`](Self::event) passes the link's events through, and
/// [`owed`](Self::owed) gives the states the fold adds of its own. A pair's
/// state is given only when what the pair reads changes.
pub(super) struct Fold {
    clock: Box<dyn Fn() -> Timestamp + Send>,
    link: LinkReads,
    pairs: BTreeMap<SubscriptionRef, Pair>,
    /// The pairs that may read something other than what was last given.
    changed: BTreeSet<SubscriptionRef>,
}

impl fmt::Debug for Fold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fold")
            .field("link", &self.link)
            .field("pairs", &self.pairs)
            .field("changed", &self.changed)
            .finish_non_exhaustive()
    }
}

impl Fold {
    /// A fold with no pair and the link down.
    ///
    /// # Arguments
    ///
    /// * `clock` - the wall clock a state the fold adds is stamped with.
    pub(super) fn new(clock: impl Fn() -> Timestamp + Send + 'static) -> Self {
        Self {
            clock: Box::new(clock),
            link: LinkReads::Down,
            pairs: BTreeMap::new(),
            changed: BTreeSet::new(),
        }
    }

    /// Start to fold `pair`, unanswered. A pair already wanted is left as it
    /// is.
    ///
    /// A pair that was [wanted no more](Self::unwant) and is still known
    /// starts with nothing given. Unanswered, it keeps the state recorded
    /// for it: a subscribe of it sent before it stopped being wanted may be
    /// the one that is answered. Otherwise it starts unanswered with no
    /// state, as a pair not known does.
    pub(super) fn want(&mut self, pair: SubscriptionRef) {
        let fresh = Pair {
            wanted: true,
            acceptance: Acceptance::Unanswered,
            recorded: None,
            before_ask: None,
            given: None,
        };
        match self.pairs.get_mut(&pair) {
            Some(held) if held.wanted => return,
            Some(held) if held.acceptance == Acceptance::Unanswered => {
                held.wanted = true;
                held.given = None;
            }
            Some(held) => *held = fresh,
            None => {
                self.pairs.insert(pair.clone(), fresh);
            }
        }
        self.changed.insert(pair);
    }

    /// `pair` is wanted no more: it is owed nothing further, and what the
    /// link still sends for it is forwarded as it is. The fold goes on
    /// knowing where its subscribe stands and what the daemon sends for it,
    /// until [`drop_pair`](Self::drop_pair) or the next link.
    pub(super) fn unwant(&mut self, pair: &SubscriptionRef) {
        if let Some(held) = self.pairs.get_mut(pair) {
            held.wanted = false;
        }
        self.changed.remove(pair);
    }

    /// Forget `pair`: nothing of it is in flight, and the daemon does not
    /// hold it.
    pub(super) fn drop_pair(&mut self, pair: &SubscriptionRef) {
        self.pairs.remove(pair);
        self.changed.remove(pair);
    }

    /// How the link reads.
    pub(super) fn link(&mut self, link: LinkReads) {
        if self.link == link {
            return;
        }
        self.link = link;
        self.changed.extend(self.pairs.keys().cloned());
    }

    /// Where `pair`'s subscribe stands on the current link. A pair that is
    /// accepted keeps the state recorded while it was unanswered, which it
    /// then reads; one that is refused, or unanswered again, loses its
    /// recorded state. Nothing for a pair not known.
    ///
    /// The state an accepted pair loses when it is asked for again is kept
    /// aside for [`already_held`](Self::already_held), until the ask is
    /// answered.
    pub(super) fn acceptance(&mut self, pair: &SubscriptionRef, acceptance: Acceptance) {
        let Some(held) = self.pairs.get_mut(pair) else {
            return;
        };
        if held.acceptance == acceptance {
            return;
        }
        let asked_again =
            held.acceptance == Acceptance::Accepted && acceptance == Acceptance::Unanswered;
        held.acceptance = acceptance;
        held.before_ask = None;
        if asked_again {
            held.before_ask = held.recorded.take();
        } else if acceptance != Acceptance::Accepted {
            held.recorded = None;
        }
        self.changed.insert(pair.clone());
    }

    /// `pair`'s subscribe was answered that the session holds the pair
    /// already: the pair is accepted, and no subscription was opened. When
    /// the daemon sent no state for the pair since it was asked for, the
    /// pair reads the state it had before the ask.
    ///
    /// An `Ended` it had before the ask is the exception: the session holds
    /// no subscription that has ended, so that `Ended` closed an earlier
    /// subscription of the pair, and the states of the one the session holds
    /// follow it on the stream. Until one is met the pair reads `Pending`:
    /// accepted, and not yet known to be flowing.
    ///
    /// Nothing for a pair not known.
    pub(super) fn already_held(&mut self, pair: &SubscriptionRef) {
        let Some(held) = self.pairs.get_mut(pair) else {
            return;
        };
        let before_ask = held.before_ask.take();
        if held.recorded.is_none() {
            held.recorded = match before_ask {
                Some(SubscriptionState::Ended) => Some(SubscriptionState::Pending),
                before_ask => before_ask,
            };
        }
        self.acceptance(pair, Acceptance::Accepted);
    }

    /// A link has taken the place of the last: every wanted pair is
    /// unanswered on it and no state is recorded, and a pair not wanted is
    /// forgotten. How the link reads is left as it is.
    pub(super) fn new_link(&mut self) {
        self.pairs.retain(|_, held| held.wanted);
        for (pair, held) in &mut self.pairs {
            held.acceptance = Acceptance::Unanswered;
            held.recorded = None;
            held.before_ask = None;
            self.changed.insert(pair.clone());
        }
    }

    /// Pass one of the link's events through: the event to forward, if any.
    ///
    /// Everything but a wanted pair's state is forwarded as it is. A wanted
    /// pair's state is dropped when the pair was refused, and recorded
    /// otherwise; it is forwarded when the pair is accepted, the link reads
    /// up and the state differs from the one last given.
    ///
    /// An `Ended` is a state like any other. The stream does not say which
    /// subscription of a pair a state is of, so the `Ended` of one the feed
    /// unsubscribed is recorded for a pair that is wanted again, and the
    /// states of the subscription that took its place follow it.
    ///
    /// The state of a known pair that is not wanted is recorded by the same
    /// rule and forwarded as it is.
    pub(super) fn event(&mut self, event: MarketEvent) -> Option<MarketEvent> {
        let MarketEvent::Control(Control {
            kind:
                ControlKind::Stream {
                    subscription,
                    state,
                },
            ..
        }) = &event
        else {
            return Some(event);
        };
        let Some(held) = self.pairs.get_mut(subscription) else {
            return Some(event);
        };
        if held.acceptance == Acceptance::NotAccepted {
            return (!held.wanted).then_some(event);
        }
        held.recorded = Some(*state);
        if !held.wanted {
            return Some(event);
        }
        let forwarded = held.acceptance == Acceptance::Accepted
            && self.link == LinkReads::Up
            && held.given != held.recorded;
        if !forwarded {
            return None;
        }
        held.given = held.recorded;
        Some(event)
    }

    /// Whether `pair` reads as one the daemon ended on the current link: the
    /// pair is wanted and accepted, and the latest state recorded for it is
    /// `Ended`.
    pub(super) fn ended(&self, pair: &SubscriptionRef) -> bool {
        self.pairs.get(pair).is_some_and(|held| {
            held.wanted
                && held.acceptance == Acceptance::Accepted
                && held.recorded == Some(SubscriptionState::Ended)
        })
    }

    /// Pass through an event of a link that has ended, which the fold reads
    /// nothing from: a wanted pair's state is dropped, since the pair reads
    /// by the link's end, and everything else is forwarded as it is.
    pub(super) fn late(&self, event: MarketEvent) -> Option<MarketEvent> {
        let folded = matches!(
            &event,
            MarketEvent::Control(Control {
                kind: ControlKind::Stream { subscription, .. },
                ..
            }) if self.pairs.get(subscription).is_some_and(|held| held.wanted)
        );
        (!folded).then_some(event)
    }

    /// The next state the fold owes of its own, stamped by its clock: a pair
    /// that reads something other than it was last given. `None` when every
    /// pair has been given what it reads.
    pub(super) fn owed(&mut self) -> Option<MarketEvent> {
        while let Some(pair) = self.changed.pop_first() {
            let Some(held) = self.pairs.get_mut(&pair).filter(|held| held.wanted) else {
                continue;
            };
            let reads = held.reads(self.link);
            let Some(state) = reads.filter(|_| reads != held.given) else {
                continue;
            };
            held.given = Some(state);
            return Some(MarketEvent::Control(Control {
                at: (self.clock)(),
                kind: ControlKind::Stream {
                    subscription: pair,
                    state,
                },
            }));
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use datamancer_core::{
        Control, ControlKind, DisconnectCause, DownCause, MarketDataState, MarketEvent, Price,
        Quantity, Seq, SubscriptionRef, SubscriptionState, Timestamp, Trade,
    };

    use super::{Acceptance, Fold, LinkReads};
    use crate::feed::fake::pair;

    const STAMP: Timestamp = Timestamp(77);
    const PENDING: SubscriptionState = SubscriptionState::Pending;
    const REALTIME: SubscriptionState = SubscriptionState::Up {
        data: MarketDataState::Realtime,
    };
    const DELAYED: SubscriptionState = SubscriptionState::Up {
        data: MarketDataState::Delayed,
    };
    const DOWN_LINK: SubscriptionState = SubscriptionState::Down {
        cause: DownCause::Link,
    };
    const DOWN_REFUSED: SubscriptionState = SubscriptionState::Down {
        cause: DownCause::Refused,
    };

    /// A state as the daemon sends it, stamped apart from the fold's clock.
    fn told(pair: &SubscriptionRef, state: SubscriptionState) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::Stream {
                subscription: pair.clone(),
                state,
            },
        })
    }

    fn trade(pair: &SubscriptionRef) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: pair.instrument.clone(),
            source_ts: Timestamp(5),
            rx_ts: Timestamp(6),
            seq: Seq(1),
            price: Price(1),
            size: Quantity(1),
        })
    }

    fn gap(pair: &SubscriptionRef) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::Gap {
                subscription: pair.clone(),
                span: None,
            },
        })
    }

    fn fold() -> Fold {
        Fold::new(|| STAMP)
    }

    /// Every state the fold owes, in the order it gives them, each checked to
    /// carry the fold's own stamp.
    fn owed(fold: &mut Fold) -> Vec<(SubscriptionRef, SubscriptionState)> {
        std::iter::from_fn(|| fold.owed())
            .map(|event| match event {
                MarketEvent::Control(Control {
                    at,
                    kind:
                        ControlKind::Stream {
                            subscription,
                            state,
                        },
                }) => {
                    assert_eq!(at, STAMP);
                    (subscription, state)
                }
                other => panic!("the fold owed {other:?}"),
            })
            .collect()
    }

    /// A fold on an up link that wants `pairs`, each accepted, with nothing
    /// owed.
    fn accepted(pairs: &[&SubscriptionRef]) -> Fold {
        let mut fold = fold();
        fold.link(LinkReads::Up);
        for pair in pairs {
            fold.want((*pair).clone());
            fold.acceptance(pair, Acceptance::Accepted);
        }
        owed(&mut fold);
        fold
    }

    #[test]
    fn a_down_link_reads_down_link_for_every_wanted_pair() {
        let (a, b) = (pair("A"), pair("B"));
        let mut fold = fold();
        fold.want(a.clone());
        fold.want(b.clone());
        assert_eq!(
            owed(&mut fold),
            [(a.clone(), DOWN_LINK), (b.clone(), DOWN_LINK)],
            "no link is up yet"
        );

        fold.link(LinkReads::Up);
        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        assert_eq!(owed(&mut fold), [(b.clone(), DOWN_REFUSED)]);

        fold.link(LinkReads::Down);
        assert_eq!(owed(&mut fold), [(a, DOWN_LINK), (b, DOWN_LINK)]);
    }

    #[test]
    fn a_pair_not_accepted_reads_down_refused_and_its_daemon_states_are_dropped() {
        let a = pair("A");
        let mut fold = fold();
        fold.want(a.clone());
        fold.link(LinkReads::Up);
        fold.acceptance(&a, Acceptance::NotAccepted);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);

        assert_eq!(fold.event(told(&a, PENDING)), None);
        assert_eq!(fold.event(told(&a, REALTIME)), None);
        assert_eq!(owed(&mut fold), []);

        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [], "a dropped state is never owed");

        fold.acceptance(&a, Acceptance::NotAccepted);
        assert_eq!(owed(&mut fold), [], "it reads Down Refused as it did");
    }

    #[test]
    fn an_unanswered_pair_reads_down_refused() {
        let (a, b) = (pair("A"), pair("B"));
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);

        fold.want(b.clone());
        fold.acceptance(&b, Acceptance::Accepted);
        assert_eq!(fold.event(told(&b, REALTIME)), Some(told(&b, REALTIME)));
        fold.acceptance(&b, Acceptance::Unanswered);
        assert_eq!(owed(&mut fold), [(b.clone(), DOWN_REFUSED)]);

        fold.acceptance(&a, Acceptance::NotAccepted);
        assert_eq!(owed(&mut fold), [], "a refusal reads as no answer does");
        fold.acceptance(&b, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [], "the state it had is forgotten");
    }

    #[test]
    fn a_pair_asked_again_and_already_held_reads_as_it_did_before_the_ask() {
        let a = pair("A");
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        fold.acceptance(&a, Acceptance::Unanswered);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        fold.already_held(&a);
        assert_eq!(owed(&mut fold), [(a.clone(), REALTIME)]);

        fold.acceptance(&a, Acceptance::Unanswered);
        assert_eq!(fold.event(told(&a, DELAYED)), None);
        fold.already_held(&a);
        assert_eq!(
            owed(&mut fold),
            [(a.clone(), DELAYED)],
            "the daemon said something since"
        );

        fold.acceptance(&a, Acceptance::Unanswered);
        fold.acceptance(&a, Acceptance::NotAccepted);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        fold.already_held(&a);
        assert_eq!(owed(&mut fold), [], "a refusal forgot the state it had");

        fold.acceptance(&a, Acceptance::Unanswered);
        fold.new_link();
        fold.already_held(&a);
        assert_eq!(owed(&mut fold), [], "another link's state is not read");
        fold.already_held(&pair("B"));
        assert_eq!(owed(&mut fold), [], "not wanted");
    }

    #[test]
    fn a_pair_already_held_whose_last_state_was_ended_reads_pending() {
        let a = pair("A");
        let ended = || told(&a, SubscriptionState::Ended);
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(ended()), Some(ended()));
        assert!(fold.ended(&a));

        fold.acceptance(&a, Acceptance::Unanswered);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        fold.already_held(&a);
        assert!(!fold.ended(&a), "the session holds no ended subscription");
        assert_eq!(owed(&mut fold), [(a.clone(), PENDING)]);
        assert_eq!(fold.event(told(&a, PENDING)), None, "a repeat");
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
    }

    #[test]
    fn an_ended_met_while_a_held_pair_is_asked_again_is_the_pairs_when_already_held() {
        let a = pair("A");
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));

        fold.acceptance(&a, Acceptance::Unanswered);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        assert_eq!(fold.event(told(&a, SubscriptionState::Ended)), None);
        fold.already_held(&a);
        assert!(fold.ended(&a), "met since the ask: it is asked for again");
        assert_eq!(owed(&mut fold), [(a.clone(), SubscriptionState::Ended)]);
    }

    #[test]
    fn a_state_met_before_the_acceptance_is_owed_when_the_pair_is_accepted() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);

        assert_eq!(fold.event(told(&a, PENDING)), None);
        assert_eq!(fold.event(told(&a, REALTIME)), None);
        assert_eq!(owed(&mut fold), [], "unanswered, it reads as it did");

        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [(a.clone(), REALTIME)], "the latest");
        assert_eq!(fold.event(told(&a, REALTIME)), None, "a repeat");
        assert_eq!(fold.event(told(&a, DELAYED)), Some(told(&a, DELAYED)));
    }

    #[test]
    fn a_state_met_before_a_refusal_is_discarded() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        assert_eq!(fold.event(told(&a, PENDING)), None);
        fold.acceptance(&a, Acceptance::NotAccepted);
        assert_eq!(fold.event(told(&a, REALTIME)), None, "dropped");
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);

        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [], "nothing was kept");
    }

    #[test]
    fn an_accepted_pair_forwards_what_the_daemon_sends() {
        let a = pair("A");
        let mut fold = accepted(&[&a]);
        for state in [PENDING, REALTIME, SubscriptionState::Ended] {
            assert_eq!(fold.event(told(&a, state)), Some(told(&a, state)));
        }
        assert_eq!(owed(&mut fold), []);
    }

    #[test]
    fn a_pair_accepted_after_a_refusal_reads_what_the_daemon_then_sends() {
        let a = pair("A");
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));

        fold.acceptance(&a, Acceptance::NotAccepted);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);

        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [], "the state it had is forgotten");
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
    }

    #[test]
    fn daemon_states_met_while_the_link_is_down_are_recorded_and_the_latest_is_owed_on_recovery() {
        let a = pair("A");
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));

        fold.link(LinkReads::Down);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_LINK)]);
        let provider_down = SubscriptionState::Down {
            cause: DownCause::Provider(DisconnectCause::Error),
        };
        assert_eq!(fold.event(told(&a, provider_down)), None);
        assert_eq!(fold.event(told(&a, DELAYED)), None);
        assert_eq!(owed(&mut fold), []);

        fold.link(LinkReads::Up);
        assert_eq!(owed(&mut fold), [(a, DELAYED)]);
    }

    #[test]
    fn a_link_that_recovers_owes_the_state_the_pair_had_when_none_was_met() {
        let a = pair("A");
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        fold.link(LinkReads::Down);
        fold.link(LinkReads::Up);
        assert_eq!(owed(&mut fold), [], "nothing was read in between");

        fold.link(LinkReads::Down);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_LINK)]);
        fold.link(LinkReads::Up);
        assert_eq!(owed(&mut fold), [(a, REALTIME)]);
    }

    #[test]
    fn data_is_forwarded_whatever_the_pair_reads() {
        let a = pair("A");
        let mut fold = fold();
        fold.want(a.clone());
        for event in [trade(&a), gap(&a)] {
            assert_eq!(fold.event(event.clone()), Some(event), "link down");
        }
        fold.link(LinkReads::Up);
        for event in [trade(&a), gap(&a)] {
            assert_eq!(fold.event(event.clone()), Some(event), "not accepted");
        }
        fold.acceptance(&a, Acceptance::Accepted);
        for event in [trade(&a), gap(&a)] {
            assert_eq!(fold.event(event.clone()), Some(event), "accepted");
        }
        let closing = MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::SessionClosing,
        });
        assert_eq!(fold.event(closing.clone()), Some(closing));
    }

    #[test]
    fn a_state_is_owed_only_when_what_the_pair_reads_changes() {
        let (a, b) = (pair("A"), pair("B"));
        let mut fold = accepted(&[&a, &b]);
        fold.link(LinkReads::Down);
        fold.link(LinkReads::Down);
        assert_eq!(
            owed(&mut fold),
            [(a.clone(), DOWN_LINK), (b.clone(), DOWN_LINK)]
        );
        fold.link(LinkReads::Down);
        fold.want(a.clone());
        assert_eq!(owed(&mut fold), []);

        fold.link(LinkReads::Up);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        assert_eq!(fold.event(told(&a, REALTIME)), None, "a repeat");
        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), []);
    }

    #[test]
    fn an_unsubscribed_pair_reads_nothing_further() {
        let (a, b) = (pair("A"), pair("B"));
        let mut fold = fold();
        fold.want(a.clone());
        fold.want(b.clone());
        fold.drop_pair(&a);
        assert_eq!(owed(&mut fold), [(b.clone(), DOWN_LINK)]);

        fold.link(LinkReads::Up);
        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [(b.clone(), DOWN_REFUSED)]);
        fold.new_link();
        fold.link(LinkReads::Down);
        assert_eq!(owed(&mut fold), [(b, DOWN_LINK)]);
    }

    #[test]
    fn a_pair_wanted_no_more_is_given_nothing_and_forwarded_as_it_is() {
        let (a, b) = (pair("A"), pair("B"));
        let mut fold = accepted(&[&a, &b]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        fold.unwant(&a);
        fold.link(LinkReads::Down);
        assert_eq!(owed(&mut fold), [(b.clone(), DOWN_LINK)]);
        fold.link(LinkReads::Up);
        fold.acceptance(&a, Acceptance::NotAccepted);
        assert_eq!(owed(&mut fold), []);

        let ended = told(&a, SubscriptionState::Ended);
        for state in [told(&a, REALTIME), ended.clone(), ended.clone()] {
            assert_eq!(fold.event(state.clone()), Some(state), "as it is");
        }
        assert_eq!(fold.late(ended.clone()), Some(ended));
        assert!(
            !fold.ended(&a),
            "an end of a pair not wanted is not asked about"
        );
    }

    #[test]
    fn a_pair_wanted_again_while_unanswered_reads_what_the_daemon_sent_meanwhile() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        assert_eq!(fold.event(told(&a, PENDING)), None);

        fold.unwant(&a);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        fold.want(a.clone());
        assert_eq!(
            owed(&mut fold),
            [(a.clone(), DOWN_REFUSED)],
            "given afresh: the consumer was given the pair's states as they came"
        );
        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [(a.clone(), REALTIME)], "the latest");

        fold.unwant(&a);
        let ended = told(&a, SubscriptionState::Ended);
        assert_eq!(fold.event(ended.clone()), Some(ended));
        fold.want(a.clone());
        assert_eq!(
            owed(&mut fold),
            [(a.clone(), DOWN_REFUSED)],
            "wanted again once answered, it starts over with no state"
        );
        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), []);
        assert!(!fold.ended(&a));
    }

    #[test]
    fn a_new_link_forgets_a_pair_wanted_no_more() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        assert_eq!(fold.event(told(&a, REALTIME)), None);
        fold.unwant(&a);
        fold.new_link();
        fold.want(a.clone());
        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [], "the old link's state is not read");
    }

    #[test]
    fn an_event_for_a_pair_not_wanted_is_forwarded_as_it_is() {
        let (a, b) = (pair("A"), pair("B"));
        let mut fold = fold();
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));

        fold.link(LinkReads::Up);
        fold.want(b.clone());
        fold.acceptance(&b, Acceptance::Accepted);
        fold.drop_pair(&b);
        let ended = told(&b, SubscriptionState::Ended);
        assert_eq!(fold.event(ended.clone()), Some(ended));
        assert_eq!(owed(&mut fold), []);
    }

    #[test]
    fn an_ended_met_for_a_pair_asked_for_in_place_of_another_is_recorded_as_any_state() {
        let a = pair("A");
        let ended = || told(&a, SubscriptionState::Ended);
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));

        // The subscribe that follows an unsubscribe is sent, and the `Ended`
        // of the subscription let go is met before its answer.
        fold.acceptance(&a, Acceptance::Unanswered);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        assert_eq!(fold.event(ended()), None);
        fold.acceptance(&a, Acceptance::Accepted);
        assert!(fold.ended(&a), "the pair reads the latest state met");
        assert_eq!(owed(&mut fold), [(a.clone(), SubscriptionState::Ended)]);

        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert!(!fold.ended(&a), "the states of the next follow it");
        assert_eq!(fold.event(ended()), Some(ended()));
        assert!(fold.ended(&a));
    }

    #[test]
    fn an_ended_met_on_an_accepted_pair_is_forwarded_whichever_subscription_it_closed() {
        let a = pair("A");
        let ended = || told(&a, SubscriptionState::Ended);
        let mut fold = accepted(&[&a]);
        for state in [ended(), told(&a, REALTIME), ended(), told(&a, DELAYED)] {
            assert_eq!(fold.event(state.clone()), Some(state));
        }
        assert!(!fold.ended(&a), "it reads the latest");
        assert_eq!(owed(&mut fold), []);
    }

    #[test]
    fn an_ended_links_state_for_a_wanted_pair_is_dropped_and_changes_nothing() {
        let (a, b) = (pair("A"), pair("B"));
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        fold.link(LinkReads::Down);

        assert_eq!(fold.late(told(&a, DELAYED)), None);
        for event in [trade(&a), gap(&a), told(&b, DELAYED)] {
            assert_eq!(fold.late(event.clone()), Some(event));
        }
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_LINK)]);
        fold.link(LinkReads::Up);
        assert_eq!(owed(&mut fold), [(a, REALTIME)], "not the late state");
    }

    #[test]
    fn a_new_link_forgets_acceptance_and_recorded_states() {
        let a = pair("A");
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        fold.link(LinkReads::Down);
        assert_eq!(fold.event(told(&a, DELAYED)), None);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_LINK)]);

        fold.new_link();
        fold.link(LinkReads::Up);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [], "the old link's state is not owed");
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
    }
}
