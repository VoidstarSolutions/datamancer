//! What each wanted pair of a feed reads.
//!
//! A consumer holds the last state it was given for each pair, and that is
//! complete. [`Fold`] decides what it is given, from three things: whether the
//! link is taken to be up, whether the pair's subscribe is accepted on that
//! link, and the states the daemon sends for the pair. The rule, by
//! precedence, is the table on
//! [`FeedEvent::Market`](super::FeedEvent::Market).
//!
//! It also keeps, per wanted pair, the `source_ts` of the last data event the
//! consumer was given for the pair's spec. A link's stream does not say which
//! subscription an event is of, so the fold counts as the spec's only the
//! data it knows no earlier subscription of the pair left there, as
//! [`SpecStart`] says, and only the data of a subscription it knows the
//! daemon created for the spec the link was sent, as [`Source`] says: a
//! subscribe that joins a session already open is served what that session
//! carries, not the history the spec asks for. It owes the consumer a
//! [`Gap`](datamancer_core::ControlKind::Gap) with no span when a
//! subscription is opened for a pair that was given any data event a
//! subscription of its spec may have served, as [`Spec`] says, counted as
//! the spec's or not: [`Data`] keeps the two apart. The gap goes with the
//! first thing of the subscription the consumer is given: after the pair's
//! state when that is first, and before a data event when that is.
//!
//! A subscription is opened when a subscribe is accepted, and when the first
//! thing known of the pair on a link is something else: an answer that the
//! session holds the pair already, or a state of the pair on the link's
//! stream. A link's session starts with nothing held, so either says a
//! subscribe of that link, left without an answer, opened one.
//!
//! A subscription whose state was read before its subscribe was accepted
//! is the one accepted when no earlier subscribe of the pair was left
//! without an answer on the link. When one was, the accepted subscription
//! may follow the one that was read, and owes its own gap.
//!
//! An answer that the session holds a pair the link was known to hold
//! opens nothing. The fold counts the subscribes of a pair that were left
//! without an answer on the link: with none, the subscription an answer
//! told of goes on, and no gap is owed. With one, the fold cannot tell
//! whether it opened a subscription, and owes the gap.
//!
//! The fold is told of each subscribe that it is sent
//! ([`asked`](Fold::asked)) and how it ended ([`AskEnd`]). Only one whose
//! end is [not known](AskEnd::NotKnown) counts as left without an answer:
//! one the daemon refused opened nothing, whatever the pair's wanted spec
//! is by then. [`ask_ended`](Fold::ask_ended) decides the gap, in one
//! place, from what the link knew of the pair, that count and the end.
//!
//! The fold is pure: it holds no channel and waits for nothing, and its only
//! clock is the one it is made with.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::mem;

use datamancer_core::{
    Control, ControlKind, DownCause, EventKind, MarketEvent, SubscriptionRef, SubscriptionState,
    Timestamp,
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

/// How a subscribe of a pair ended on the current link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AskEnd {
    /// The daemon accepted it, and created the subscription with the scope
    /// it was sent, for the spec that is wanted: the subscription carries
    /// what that spec asks for.
    Created,
    /// The daemon accepted it, and nothing says the subscription is one it
    /// created for the pair's wanted spec as that was sent: the subscribe
    /// joined a session already open, whose creator set what it carries,
    /// or it was sent for a spec that is wanted no more.
    Opened,
    /// The daemon answered that its session holds the pair already: it
    /// opened nothing, and the session holds a subscription of the pair.
    AlreadyHeld,
    /// The daemon refused it, and does not hold the pair by it: it opened
    /// no subscription. The link's stream may still tell an `Ended` for it,
    /// with no data before.
    OpenedNothing,
    /// Nothing says what it did: it had no answer, or one that says nothing
    /// of what the session holds. It may have opened a subscription.
    NotKnown,
}

/// What is known of a subscription of a pair on the current link.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OnLink {
    /// Nothing: no answer said the session holds the pair, and no state of
    /// the pair was read while its subscribe had no answer.
    Unknown,
    /// A state of the pair was read from the link's stream before any answer
    /// said the session holds it: a subscribe of this link opened a
    /// subscription, whose answer is still to come.
    Read,
    /// An answer said the session holds the pair.
    Held,
}

/// Where the data of a pair's wanted spec begins on the links' streams.
///
/// A link's stream may still hold, unread, the events of a subscription the
/// feed opened for the pair before the spec was wanted: a replaced spec's,
/// or those of a pair that was unsubscribed and is wanted again. Each
/// subscription on a stream is closed by one `Ended`, and each subscribe
/// opens one at most. So on the link that was current when the spec was
/// wanted, the pair's data is the spec's once as many `Ended`s of the pair
/// were read as subscribes were sent for it there before, less the `Ended`s
/// read by then. A subscribe whose end is not known is counted all the
/// same, and when it opened nothing its `Ended` never comes: no data of
/// that link is then the spec's, which a backfill taken up later answers by
/// starting earlier. One the daemon refused is not waited for while it is
/// the last sent, as [`Unended`] says.
///
/// The data of an earlier link is never the spec's, and the data of a later
/// link always is: every subscribe of the pair on it is of the spec.
///
/// The start moves the same way past a subscription of the wanted spec
/// whose [`Source`] is not known: where a subscribe ends as one that may
/// have opened such a subscription, the pair's data on that link counts
/// only once an `Ended` was read for each subscribe the link's stream may
/// yet close, that one included.
///
/// The order is that of the streams: a later link is later, and on one link
/// more `Ended`s to read is later.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct SpecStart {
    /// The number of the link that was current when the spec was wanted, 0
    /// before the first.
    link: u32,
    /// How many `Ended`s of the pair are still to be read from that link's
    /// stream before the pair's data there is the spec's.
    ended_left: u32,
}

/// Whether the data read for a pair from a link's stream is of a
/// subscription the daemon created for the spec that link was sent.
///
/// The daemon serves a pair by one session, whose scope the subscriber that
/// created it set. A subscribe the daemon answers as a creation, with the
/// scope it was sent, is served what the spec asks for: a backfill replayed
/// from the start it was sent, in order. One that joins a session already
/// open is served what that session carries from where it joined, and a
/// subscription held by a subscribe whose end is not known may be either.
/// Only data of the first kind moves a pair's resume point: counted, any
/// other would start the next link's backfill after history the consumer
/// was given no word of.
///
/// A created subscription's backfill is not all of that history when a
/// [`Gap`](ControlKind::Gap) is told inside it, by the daemon for a fetch that
/// failed or events it dropped, or by the WebSocket client for events its
/// buffer had no room for: the backfill goes on after the hole, its
/// data counts, and the resume point moves past the hole. The consumer was
/// given that `Gap`, which is forwarded as it is, and a backfill taken up
/// from the resume point does not go back for what it spans.
///
/// A subscribe opens a subscription no sooner than it is sent, and the fold
/// is told of each before it is ([`Fold::asked`]). So from an answer that
/// says the session holds a created subscription until the next subscribe of
/// the pair, the link's stream gives no data of a later subscription; what
/// it may still hold of an earlier one whose source is not known is what
/// [`SpecStart`] waits out.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Source {
    /// Nothing says so: no answer told of a subscription, the last that did
    /// told of one the subscribe joined, or the session may hold one opened
    /// by a subscribe whose end is not known.
    NotKnown,
    /// The session of this link holds a subscription the daemon created for
    /// the spec the link was sent, and no subscribe of the pair was sent on
    /// that link since: the pair's data read from that link's stream is the
    /// spec's, where [`SpecStart`] says so too. It stands for the link's
    /// tail after the link has ended, until an answer on a later link.
    Created(u32),
    /// As [`Created`](Self::Created), and a subscribe of the pair sent on
    /// that link since has no answer that says what the session holds: the
    /// stream may give data of a subscription that subscribe opened. An
    /// answer that the session holds the pair already says the created
    /// subscription goes on.
    Asked(u32),
}

/// What the daemon is known to have done with a pair's wanted spec, and so
/// whether a data event given for the pair may be of a subscription of that
/// spec.
///
/// The daemon does not order a subscribe's answer against what the link's
/// stream delivers, and the consumer reads the stream while the answer
/// waits to be taken: data of the subscription a subscribe opens can be
/// given before the fold is told the daemon holds the spec. So the pair is
/// given data, for its gap, from the subscribe on, and not from the answer.
///
/// The subscribe that the daemon comes to hold the spec by is one sent
/// since the spec was wanted, or the one in flight when it was wanted: the
/// spec may be the one that subscribe was sent for. The fold does not know
/// which spec a subscribe was sent for, so either makes the spec
/// [`Asked`](Self::Asked). What the stream gives from then on may also be
/// of a subscription opened before the spec was wanted, and is data the
/// pair was given all the same: the fold tells a gap too many before one
/// too few.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Spec {
    /// No subscribe that the spec may be answered by was sent: the data
    /// given for the pair is of subscriptions opened before the spec was
    /// wanted, and is not data the pair was given.
    NotAsked,
    /// A subscribe that the spec may be answered by was sent, and the
    /// daemon is not known to have held the spec: the data given for the
    /// pair is data the pair was given, and moves no resume point.
    Asked,
    /// The daemon has held the pair for the spec: the data given for the
    /// pair is data the pair was given, and moves the resume point where
    /// [`SpecStart`] and [`Source`] say it is the spec's.
    Held,
}

impl Spec {
    /// What is known of a spec when it is wanted: a subscribe in flight
    /// may be answered for it.
    fn wanted_while(asking: bool) -> Self {
        if asking { Self::Asked } else { Self::NotAsked }
    }
}

/// The data events the consumer was given for a pair that a subscription of
/// the pair's wanted spec may have served: those given since a subscribe
/// the spec may be answered by was sent, as [`Spec`] says.
///
/// Whether the pair was given any decides its gap, and which of them are the
/// spec's decides where a backfill is taken up. The two err apart: an event
/// that is not known to be the spec's, by [`Spec`], by [`SpecStart`] and by
/// [`Source`], moves no resume point, which starts a backfill earlier, and
/// is data the pair was given all the same, which tells a gap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Data {
    /// None.
    None,
    /// Some, and none that is known to be the wanted spec's, as
    /// [`SpecStart`] and [`Source`] say.
    Uncounted,
    /// Some, and this is the `source_ts` of the last that is the wanted
    /// spec's.
    Counted(Timestamp),
}

/// The subscribes of a pair that the current link's stream may yet close.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Unended {
    /// How many more subscribes of the pair were sent on the link than
    /// `Ended`s of the pair were read from its stream.
    sent: u32,
    /// Whether the last of them [opened nothing](AskEnd::OpenedNothing). The
    /// stream may tell an `Ended` for it all the same. It tells no data of
    /// it, and tells that `Ended` after the `Ended` of every subscribe sent
    /// before: so it is not one to wait for before the data of a spec
    /// wanted from here on. A subscribe sent after it is, and then this one
    /// is counted with the rest: the stream may tell its `Ended` among
    /// theirs.
    last_opened_nothing: bool,
}

impl Unended {
    /// How many `Ended`s of the pair the stream may tell before every
    /// subscription it holds of the pair is closed.
    fn to_close(self) -> u32 {
        self.sent
            .saturating_sub(u32::from(self.last_opened_nothing))
    }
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
    /// Whether a subscribe of the pair was sent on the current link and how
    /// it ended is not told yet.
    asking: bool,
    /// What the daemon is known to have done with the spec that is wanted:
    /// whether data given for the pair is data the pair was given, and
    /// whether it can be that spec's.
    spec: Spec,
    /// Where the wanted spec's data begins on the links' streams.
    start: SpecStart,
    /// Whether a link's data is of a subscription the daemon created for
    /// the wanted spec as that link was sent it.
    source: Source,
    /// The data events the consumer was given for the pair since `spec`
    /// was asked, and the last of them read from a link's stream where
    /// `spec`, `start` and `source` say the data is the spec's.
    data: Data,
    on_link: OnLink,
    /// How many subscribes of the pair ended [not known](AskEnd::NotKnown)
    /// on the current link, less those an answer has accounted for: the
    /// most subscriptions the session may have opened that the fold knows
    /// by no answer. One of them may be the subscription the session holds,
    /// and the link's stream may hold the events of the others.
    strays: u32,
    /// Whether a subscription was opened for the pair on the current link
    /// and nothing of it was given yet. The first thing given of it has a
    /// gap with it when the pair has `data` by then: a state given
    /// while the pair is accepted and the link reads up is followed by the
    /// gap, and a data event read from the link has the gap before it.
    gap_owed: bool,
}

impl Pair {
    /// Something of the subscription the pair owes a gap for is given:
    /// whether a gap goes with it, which it does once, for a pair that was
    /// given data.
    fn takes_gap(&mut self) -> bool {
        mem::take(&mut self.gap_owed) && self.data != Data::None
    }

    /// A state was given for the pair while the link read `link`: whether
    /// the gap it owes follows. It follows a state of the subscription, and
    /// what a pair reads by a refusal or by its link is not one.
    fn gap_follows(&mut self, link: LinkReads) -> bool {
        self.acceptance == Acceptance::Accepted && link == LinkReads::Up && self.takes_gap()
    }

    /// A spec is wanted for the pair, with its data beginning at `start`:
    /// the daemon is not known to have held it, a subscribe in flight may
    /// be answered for it, and no subscription is known to be one the
    /// daemon created for it.
    fn spec_wanted(&mut self, start: SpecStart) {
        self.spec = Spec::wanted_while(self.asking);
        self.start = start;
        self.source = Source::NotKnown;
    }

    /// A data event of the pair with this `source_ts` is given from link
    /// `link`'s stream. It is data the pair was given when the pair is
    /// wanted and a subscribe its spec may be answered by [was sent](Spec),
    /// and the last of the spec's when that stream's data is the spec's by
    /// then: the daemon has held the spec, and the event is read where the
    /// spec's data [begins](SpecStart), from a subscription the daemon
    /// [created](Source) for the spec. Any other leaves the last of the
    /// spec's as it was.
    fn data_given(&mut self, link: u32, source_ts: Timestamp) {
        if !self.wanted || self.spec == Spec::NotAsked {
            return;
        }
        let begun = match link.cmp(&self.start.link) {
            Ordering::Less => false,
            Ordering::Equal => self.start.ended_left == 0,
            Ordering::Greater => true,
        };
        let the_specs = self.spec == Spec::Held && begun && self.source == Source::Created(link);
        if the_specs {
            self.data = Data::Counted(source_ts);
        } else if self.data == Data::None {
            self.data = Data::Uncounted;
        }
    }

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
/// [`owed`](Self::owed) gives the states and the gaps the fold adds of its
/// own. A pair's state is given only when what the pair reads changes.
pub(super) struct Fold {
    clock: Box<dyn Fn() -> Timestamp + Send>,
    link: LinkReads,
    /// The number of the current link, 0 before the first.
    epoch: u32,
    pairs: BTreeMap<SubscriptionRef, Pair>,
    /// For each pair a subscribe was sent for on the current link, the
    /// subscribes the link's stream may yet close. It outlives the pair
    /// being forgotten, and is kept until as many `Ended`s were read as
    /// subscribes were sent, or the next link.
    unended: BTreeMap<SubscriptionRef, Unended>,
    /// The pairs that may read something other than what was last given.
    changed: BTreeSet<SubscriptionRef>,
    /// The pairs whose owed gap is given next: the state it follows was
    /// given.
    gaps: BTreeSet<SubscriptionRef>,
}

/// The pair a data event is of and its `source_ts`; `None` for a control.
fn data_of(event: &MarketEvent) -> Option<(SubscriptionRef, Timestamp)> {
    let (instrument, kind, source_ts) = match event {
        MarketEvent::Trade(trade) => (&trade.instrument, EventKind::Trade, trade.source_ts),
        MarketEvent::Quote(quote) => (&quote.instrument, EventKind::Quote, quote.source_ts),
        MarketEvent::Bar(bar) => (&bar.instrument, EventKind::Bar(bar.interval), bar.source_ts),
        _ => return None,
    };
    let instrument = instrument.clone();
    Some((SubscriptionRef { instrument, kind }, source_ts))
}

/// The pair a state is of and the state; `None` for any other event.
fn state_of(event: &MarketEvent) -> Option<(&SubscriptionRef, SubscriptionState)> {
    match event {
        MarketEvent::Control(Control {
            kind:
                ControlKind::Stream {
                    subscription,
                    state,
                },
            ..
        }) => Some((subscription, *state)),
        _ => None,
    }
}

impl fmt::Debug for Fold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fold")
            .field("link", &self.link)
            .field("epoch", &self.epoch)
            .field("pairs", &self.pairs)
            .field("unended", &self.unended)
            .field("changed", &self.changed)
            .field("gaps", &self.gaps)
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
            epoch: 0,
            pairs: BTreeMap::new(),
            unended: BTreeMap::new(),
            changed: BTreeSet::new(),
            gaps: BTreeSet::new(),
        }
    }

    /// Start to fold `pair`, unanswered. A pair already wanted is left as it
    /// is.
    ///
    /// A pair that was [wanted no more](Self::unwant) and is still known
    /// starts with nothing given. Unanswered, it keeps the state recorded
    /// for it: a subscribe of it sent before it stopped being wanted may be
    /// the one that is answered. Otherwise it starts unanswered with no
    /// state, as a pair not known does. Either way no data was given for it,
    /// what the current link's stream still holds of the pair's earlier
    /// subscriptions is not its spec's, and no subscription is known to be
    /// one the daemon created for it. A subscribe of it that is in flight
    /// may be answered for its spec: what is given for it from here on is
    /// then data it was given.
    pub(super) fn want(&mut self, pair: SubscriptionRef) {
        let start = self.spec_start(&pair);
        let asking = self.pairs.get(&pair).is_some_and(|held| held.asking);
        let fresh = Pair {
            wanted: true,
            acceptance: Acceptance::Unanswered,
            recorded: None,
            before_ask: None,
            given: None,
            asking,
            spec: Spec::wanted_while(asking),
            start,
            source: Source::NotKnown,
            data: Data::None,
            on_link: OnLink::Unknown,
            strays: 0,
            gap_owed: false,
        };
        match self.pairs.get_mut(&pair) {
            Some(held) if held.wanted => return,
            Some(held) if held.acceptance == Acceptance::Unanswered => {
                held.wanted = true;
                held.given = None;
                held.spec_wanted(start);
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
    /// until [`drop_pair`](Self::drop_pair) or the next link. The data given
    /// for it is forgotten, and a gap it was owed is given to nobody.
    pub(super) fn unwant(&mut self, pair: &SubscriptionRef) {
        if let Some(held) = self.pairs.get_mut(pair) {
            held.wanted = false;
            held.spec = Spec::NotAsked;
            held.source = Source::NotKnown;
            held.data = Data::None;
            held.gap_owed = false;
        }
        self.changed.remove(pair);
        self.gaps.remove(pair);
    }

    /// Forget `pair`: nothing of it is in flight, and the daemon does not
    /// hold it. What the current link's stream may still hold of it is not
    /// forgotten.
    pub(super) fn drop_pair(&mut self, pair: &SubscriptionRef) {
        self.pairs.remove(pair);
        self.changed.remove(pair);
        self.gaps.remove(pair);
    }

    /// How the link reads.
    pub(super) fn link(&mut self, link: LinkReads) {
        if self.link == link {
            return;
        }
        self.link = link;
        self.changed.extend(self.pairs.keys().cloned());
    }

    /// Where a spec wanted for `pair` from here on has its data begin: on
    /// the current link, after the `Ended` of each subscription the link's
    /// stream may yet close for the pair.
    fn spec_start(&self, pair: &SubscriptionRef) -> SpecStart {
        SpecStart {
            link: self.epoch,
            ended_left: self
                .unended
                .get(pair)
                .map_or(0, |unended| unended.to_close()),
        }
    }

    /// An `Ended` of `pair` was read from link `link`'s stream: one
    /// subscription fewer is left for that stream to close.
    fn ended_read(&mut self, link: u32, pair: &SubscriptionRef) {
        if link == self.epoch
            && let Some(unended) = self.unended.get_mut(pair)
        {
            unended.sent = unended.sent.saturating_sub(1);
            if unended.sent == 0 {
                self.unended.remove(pair);
            }
        }
        if let Some(held) = self.pairs.get_mut(pair)
            && held.start.link == link
        {
            held.start.ended_left = held.start.ended_left.saturating_sub(1);
        }
    }

    /// A subscribe of `pair` is sent on the current link: the pair is
    /// [`Unanswered`](Acceptance::Unanswered), and the link's stream may
    /// close one subscription more of it. How the subscribe ends is told
    /// with [`ask_ended`](Self::ask_ended), or with
    /// [`already_held`](Self::already_held).
    ///
    /// From here until that end the link's stream may give data of a
    /// subscription this subscribe opens, so a subscription of this link
    /// that was known [created](Source) for the pair's spec is not known to
    /// be what the pair's data is read from. And from here on, whatever the
    /// end and whenever it is told, the data given for the pair is data the
    /// pair [was given](Spec): the subscription this subscribe opens may
    /// be read before its answer is known.
    pub(super) fn asked(&mut self, pair: &SubscriptionRef) {
        let unended = self.unended.entry(pair.clone()).or_default();
        unended.sent = unended.sent.saturating_add(1);
        unended.last_opened_nothing = false;
        if let Some(held) = self.pairs.get_mut(pair) {
            held.asking = true;
            if held.spec == Spec::NotAsked {
                held.spec = Spec::Asked;
            }
            if held.source == Source::Created(self.epoch) {
                held.source = Source::Asked(self.epoch);
            }
        }
        self.acceptance(pair, Acceptance::Unanswered);
    }

    /// What `pair` reads by its subscribe on the current link. A pair that
    /// is accepted keeps the state recorded while it was unanswered, which
    /// it then reads; one that is refused, or unanswered again, loses its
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
            acceptance == Acceptance::Unanswered && held.acceptance == Acceptance::Accepted;
        held.acceptance = acceptance;
        held.before_ask = None;
        if asked_again {
            held.before_ask = held.recorded.take();
        } else if acceptance != Acceptance::Accepted {
            held.recorded = None;
        }
        self.changed.insert(pair.clone());
    }

    /// The subscribe of `pair` that was [sent](Self::asked) ended as `end`
    /// says. This is where a gap comes to be owed by an answer, for a
    /// wanted pair: by what the link knew of the pair, the subscribes of it
    /// that ended [not known](AskEnd::NotKnown), and the end. What the pair
    /// reads is [`acceptance`](Self::acceptance)'s.
    ///
    /// - [`Created`](AskEnd::Created) and [`Opened`](AskEnd::Opened) opened
    ///   a subscription on the link, and owe alike. A
    ///   pair the consumer was given data for owes a gap: what lies between
    ///   that data and the subscription's is not known. It is owed once,
    ///   however many subscriptions are opened before it is given, and
    ///   whether the pair has data is read when the gap is due. A
    ///   subscription whose state was read before this answer is the one
    ///   opened, and owes nothing more than it did when it was read, when
    ///   no subscribe of the pair ended not known on the link. When one
    ///   did, the subscription that was read may be that one's, ended
    ///   since, with the opened one after it: the pair owes a gap, which is
    ///   spare when that subscribe opened nothing.
    /// - [`AlreadyHeld`](AskEnd::AlreadyHeld) opened nothing. When nothing
    ///   was known of the pair on the link, a subscribe of this link that
    ///   ended not known opened a subscription, and the pair owes its gap.
    ///   When the link was known to hold the pair, a subscription goes on.
    ///   With no subscribe ended not known, it is the one an answer told
    ///   of: an `Ended` read meanwhile closed an earlier subscription, and
    ///   no gap is owed. With one, and a state of the pair read before any
    ///   answer, it is the one that state was read from. In every other
    ///   case a subscribe ended not known may have opened a subscription:
    ///   the one the session holds, or one whose events the stream still
    ///   holds between what was read and that one. The fold cannot tell
    ///   that from the subscribe having opened nothing, so the pair owes a
    ///   gap, which is spare when it opened nothing.
    /// - [`OpenedNothing`](AskEnd::OpenedNothing) owes nothing and counts
    ///   for nothing. The link's stream is not waited on to close it, as
    ///   [`Unended`] says.
    /// - [`NotKnown`](AskEnd::NotKnown) owes nothing yet, and is counted:
    ///   the answer that next says the session holds the pair reckons with
    ///   it.
    ///
    /// Which of the pair's data is the wanted spec's, for its resume point,
    /// is decided apart, by [`source_by`](Self::source_by).
    ///
    /// Only the stream's part for a pair not known.
    pub(super) fn ask_ended(&mut self, pair: &SubscriptionRef, end: AskEnd) {
        if end == AskEnd::OpenedNothing {
            self.opened_nothing(pair);
        }
        self.source_by(pair, end);
        let Some(held) = self.pairs.get_mut(pair) else {
            return;
        };
        held.asking = false;
        let owes_gap = match (held.on_link, held.strays, end) {
            // No subscription is known to be opened.
            (_, _, AskEnd::OpenedNothing | AskEnd::NotKnown)
            // The subscription that was read is the one opened.
            | (OnLink::Read, 0, AskEnd::Created | AskEnd::Opened)
            // The subscription that was read goes on: the one subscribe
            // that ended not known, if any, opened it.
            | (OnLink::Read, 0 | 1, AskEnd::AlreadyHeld)
            // The subscription an answer told of goes on.
            | (OnLink::Held, 0, AskEnd::AlreadyHeld) => false,
            // A subscription is opened, or a subscribe that ended not known
            // may have opened one.
            (_, _, AskEnd::Created | AskEnd::Opened | AskEnd::AlreadyHeld) => true,
        };
        if owes_gap && held.wanted {
            held.gap_owed = true;
        }
        match end {
            AskEnd::OpenedNothing => {}
            AskEnd::NotKnown => held.strays = held.strays.saturating_add(1),
            AskEnd::Created | AskEnd::Opened => {
                if held.on_link == OnLink::Read {
                    // The subscription that was read is the first the
                    // link's stream holds: one subscribe is accounted for.
                    held.strays = held.strays.saturating_sub(1);
                }
                held.on_link = OnLink::Held;
            }
            AskEnd::AlreadyHeld => {
                // The subscription the session holds is accounted for.
                held.strays = held.strays.saturating_sub(1);
                held.on_link = OnLink::Held;
            }
        }
    }

    /// What the subscribe of `pair` that ended as `end` on the current link
    /// says of the [`Source`] of the pair's data.
    ///
    /// - [`Created`](AskEnd::Created): the session holds a subscription the
    ///   daemon created for the spec the link was sent, and the pair's data
    ///   on this link is the spec's from here on, where [`SpecStart`] says
    ///   so too.
    /// - [`AlreadyHeld`](AskEnd::AlreadyHeld), when an answer on this link
    ///   told of such a creation and every subscribe of the pair sent since
    ///   opened nothing: the session holds one subscription of a pair at a
    ///   time, and only a subscribe opens one, so the one it holds is the
    ///   one that was created, and its data goes on being the spec's.
    /// - [`OpenedNothing`](AskEnd::OpenedNothing) says nothing: a
    ///   subscription the session held, it holds as it did.
    /// - [`Opened`](AskEnd::Opened), [`NotKnown`](AskEnd::NotKnown) and any
    ///   other `AlreadyHeld`: the session may hold a subscription that the
    ///   subscribe joined, or one opened by a subscribe whose end is not
    ///   known. No data of the pair is known to be the spec's until an
    ///   answer says so again, and none of this link's is before the
    ///   stream is past every subscription that the link's subscribes so
    ///   far may have opened: [`SpecStart`] moves there.
    ///
    /// Nothing for a pair not known.
    fn source_by(&mut self, pair: &SubscriptionRef, end: AskEnd) {
        let link = self.epoch;
        let unclosed = self.unended.get(pair).map_or(0, |unended| unended.sent);
        let Some(held) = self.pairs.get_mut(pair) else {
            return;
        };
        let goes_on = held.source == Source::Asked(link);
        match end {
            AskEnd::OpenedNothing => {}
            AskEnd::Created => held.source = Source::Created(link),
            AskEnd::AlreadyHeld if goes_on => held.source = Source::Created(link),
            AskEnd::Opened | AskEnd::AlreadyHeld | AskEnd::NotKnown => {
                held.source = Source::NotKnown;
                held.start = held.start.max(SpecStart {
                    link,
                    ended_left: unclosed,
                });
            }
        }
    }

    /// The last subscribe sent for `pair` opened nothing: the spec that is
    /// wanted, when a subscribe sent before it was wanted is the one, does
    /// not wait for an `Ended` of it.
    fn opened_nothing(&mut self, pair: &SubscriptionRef) {
        let Some(unended) = self.unended.get_mut(pair) else {
            return;
        };
        unended.last_opened_nothing = true;
        let to_close = unended.to_close();
        if let Some(held) = self.pairs.get_mut(pair)
            && held.start.link == self.epoch
        {
            held.start.ended_left = held.start.ended_left.min(to_close);
        }
    }

    /// `pair`'s subscribe was answered that the session holds the pair
    /// already, which [ends it](Self::ask_ended) as
    /// [`AlreadyHeld`](AskEnd::AlreadyHeld): the pair is accepted. When the
    /// daemon sent no state for the pair since it was asked for, the pair
    /// reads the state it had before the ask.
    ///
    /// An `Ended` it had before the ask is the exception: the session holds
    /// no subscription that has ended, so that `Ended` closed an earlier
    /// subscription of the pair, and the states of the one the session holds
    /// follow it on the stream. Until one is met the pair reads `Pending`:
    /// accepted, and not yet known to be flowing.
    ///
    /// Nothing for a pair not known.
    pub(super) fn already_held(&mut self, pair: &SubscriptionRef) {
        self.ask_ended(pair, AskEnd::AlreadyHeld);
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

    /// The daemon holds `pair` for its wanted spec, which it had not held:
    /// the data given for the pair from here on can move its
    /// [`resume_point`](Self::resume_point). What was given so far moved
    /// none, and stays data the pair was given when it was given since a
    /// subscribe the spec may be answered by [was sent](Spec): the
    /// subscription that subscribe opened may have served it.
    pub(super) fn first_held(&mut self, pair: &SubscriptionRef) {
        if let Some(held) = self.pairs.get_mut(pair) {
            held.spec = Spec::Held;
        }
    }

    /// Another spec is wanted for `pair`: the data given for the pair so
    /// far is not that spec's, nor is what the current link's stream still
    /// holds of the pair's earlier subscriptions, no subscription is known
    /// to be one the daemon created for it, and a gap the pair was owed is
    /// given to nobody. What is given from here on is data the pair was
    /// given once a subscribe the spec may be answered by [is sent](Spec),
    /// which one in flight is.
    pub(super) fn another_spec(&mut self, pair: &SubscriptionRef) {
        let start = self.spec_start(pair);
        if let Some(held) = self.pairs.get_mut(pair) {
            held.spec_wanted(start);
        }
        self.no_data(pair);
    }

    /// `pair` has no data, and is owed no gap.
    fn no_data(&mut self, pair: &SubscriptionRef) {
        if let Some(held) = self.pairs.get_mut(pair) {
            held.data = Data::None;
            held.gap_owed = false;
        }
        self.gaps.remove(pair);
    }

    /// The `source_ts` of the last data event the consumer was given for
    /// `pair` that is the wanted spec's: given once the daemon [has
    /// held](Spec) that spec, from where the spec's data
    /// [begins](SpecStart), and read from a subscription the daemon
    /// [created](Source) for the spec. It is where a subscription that takes
    /// up the pair's data resumes. Data given since that is not known to be
    /// the spec's leaves it where it was. `None` for a pair given none, and
    /// for one not wanted.
    pub(super) fn resume_point(&self, pair: &SubscriptionRef) -> Option<Timestamp> {
        let held = self.pairs.get(pair).filter(|held| held.wanted)?;
        match held.data {
            Data::Counted(source_ts) => Some(source_ts),
            Data::None | Data::Uncounted => None,
        }
    }

    /// Link `link` has taken the place of the last: every wanted pair is
    /// unanswered on it and no state is recorded, and a pair not wanted is
    /// forgotten. How the link reads is left as it is, and so is the data
    /// given for each pair. A gap owed for a subscription of the last link
    /// of which nothing was given is owed no more: a subscription opened on
    /// this link owes its own.
    ///
    /// A subscription the last link was known to hold as one the daemon
    /// [created](Source) for a pair's spec stays so for that link's tail,
    /// until an answer on this link. One asked for again there, with no
    /// answer by the link's end, does not: the tail may hold data of a
    /// subscription that subscribe opened.
    pub(super) fn new_link(&mut self, link: u32) {
        self.epoch = link;
        self.unended.clear();
        self.pairs.retain(|_, held| held.wanted);
        for (pair, held) in &mut self.pairs {
            held.acceptance = Acceptance::Unanswered;
            held.recorded = None;
            held.before_ask = None;
            held.asking = false;
            held.on_link = OnLink::Unknown;
            held.strays = 0;
            held.gap_owed = false;
            if matches!(held.source, Source::Asked(_)) {
                held.source = Source::NotKnown;
            }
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
    ///
    /// The first state read for a pair with no answer, on a link nothing
    /// was known of the pair on, says a subscribe of that link opened a
    /// subscription: the pair owes its gap from then, as
    /// [`ask_ended`](Self::ask_ended) says of one opened.
    ///
    /// What is forwarded is given to the consumer: a wanted pair's data
    /// event that is its spec's moves its
    /// [`resume_point`](Self::resume_point), and a state
    /// forwarded for a pair that owes a gap has the gap owed next. A data
    /// event is passed here after [`gap_before`](Self::gap_before) was asked
    /// of it.
    pub(super) fn event(&mut self, event: MarketEvent) -> Option<MarketEvent> {
        self.data_given(self.epoch, &event);
        self.pass(event)
    }

    /// Read one of the link's events that is given to nobody: a state is
    /// recorded as [`event`](Self::event) records it, and no data counts as
    /// given.
    pub(super) fn discard(&mut self, event: MarketEvent) {
        self.pass(event);
    }

    /// The gap that goes before `event`, one of the current link's that is
    /// about to be [passed through](Self::event), stamped by the fold's
    /// clock: `event` is a data event of a wanted pair that owes a gap, so
    /// nothing of the pair's subscription was given yet, and the pair was
    /// given data before. `None` for any other event, and the second time it
    /// is asked of one.
    pub(super) fn gap_before(&mut self, event: &MarketEvent) -> Option<MarketEvent> {
        let (subscription, _) = data_of(event)?;
        let held = self.pairs.get_mut(&subscription)?;
        if !(held.wanted && held.takes_gap()) {
            return None;
        }
        Some(self.gap_of(subscription))
    }

    /// `event`, read from link `link`'s stream, is given to the consumer:
    /// when it is a data event of a wanted pair whose spec a subscribe may
    /// be answered for, the pair was given data, and when the stream's data
    /// is that spec's too, by [`Spec`], [`SpecStart`] and [`Source`], its
    /// `source_ts` is the pair's last.
    fn data_given(&mut self, link: u32, event: &MarketEvent) {
        let Some((pair, source_ts)) = data_of(event) else {
            return;
        };
        if let Some(held) = self.pairs.get_mut(&pair) {
            held.data_given(link, source_ts);
        }
    }

    /// Record what `event` says of a pair's state: the event to forward, if
    /// any, by the rule of [`event`](Self::event).
    fn pass(&mut self, event: MarketEvent) -> Option<MarketEvent> {
        let Some((subscription, state)) = state_of(&event) else {
            return Some(event);
        };
        if state == SubscriptionState::Ended {
            self.ended_read(self.epoch, subscription);
        }
        let Some(held) = self.pairs.get_mut(subscription) else {
            return Some(event);
        };
        if held.acceptance == Acceptance::NotAccepted {
            return (!held.wanted).then_some(event);
        }
        held.recorded = Some(state);
        if held.acceptance == Acceptance::Unanswered && held.on_link == OnLink::Unknown {
            held.on_link = OnLink::Read;
            held.gap_owed = held.wanted;
        }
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
        if held.gap_follows(self.link) {
            self.gaps.insert(subscription.clone());
        }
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

    /// Pass through an event of link `link`, which has ended, and which the
    /// fold reads no state from: a wanted pair's state is dropped, since the
    /// pair reads by the link's end, and everything else is forwarded as it
    /// is. A wanted pair's data event is given like any other, with no gap
    /// before it, and moves its [`resume_point`](Self::resume_point) when
    /// that link's data is the wanted spec's: the link is one the spec's
    /// data [begins](SpecStart) on or before, and the last answer that told
    /// of a subscription was of one the daemon [created](Source) for the
    /// spec on that link.
    pub(super) fn late(&mut self, link: u32, event: MarketEvent) -> Option<MarketEvent> {
        if let Some((subscription, SubscriptionState::Ended)) = state_of(&event) {
            self.ended_read(link, subscription);
        }
        if !self.late_forwards(&event) {
            return None;
        }
        self.data_given(link, &event);
        Some(event)
    }

    /// Whether [`late`](Self::late) forwards `event`: it is not a wanted
    /// pair's state.
    pub(super) fn late_forwards(&self, event: &MarketEvent) -> bool {
        !state_of(event).is_some_and(|(subscription, _)| {
            self.pairs.get(subscription).is_some_and(|held| held.wanted)
        })
    }

    /// The next gap the fold owes, stamped by its clock: one whose pair was
    /// given the state it follows. Its span is not known.
    pub(super) fn gap(&mut self) -> Option<MarketEvent> {
        let subscription = self.gaps.pop_first()?;
        Some(self.gap_of(subscription))
    }

    /// A gap of `subscription` whose span is not known, stamped by the
    /// fold's clock.
    fn gap_of(&self, subscription: SubscriptionRef) -> MarketEvent {
        let kind = ControlKind::Gap {
            subscription,
            span: None,
        };
        let at = (self.clock)();
        MarketEvent::Control(Control { at, kind })
    }

    /// The next event the fold owes of its own, stamped by its clock: a gap
    /// whose state was given, or else the state of a pair that reads
    /// something other than it was last given. `None` when every pair has
    /// been given what it reads and no gap is due.
    pub(super) fn owed(&mut self) -> Option<MarketEvent> {
        if let Some(gap) = self.gap() {
            return Some(gap);
        }
        while let Some(pair) = self.changed.pop_first() {
            let Some(held) = self.pairs.get_mut(&pair).filter(|held| held.wanted) else {
                continue;
            };
            let reads = held.reads(self.link);
            let Some(state) = reads.filter(|_| reads != held.given) else {
                continue;
            };
            held.given = Some(state);
            if held.gap_follows(self.link) {
                self.gaps.insert(pair.clone());
            }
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
        Bar, BarInterval, Control, ControlKind, DisconnectCause, DownCause, EventKind,
        MarketDataState, MarketEvent, Price, Quantity, Quote, Seq, SubscriptionRef,
        SubscriptionState, Timestamp,
    };

    use super::{Acceptance, AskEnd, Fold, LinkReads};
    use crate::feed::fake::{pair, trade_at};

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
        trade_at(pair, 5)
    }

    /// A state as the fold adds it.
    fn added(pair: &SubscriptionRef, state: SubscriptionState) -> MarketEvent {
        MarketEvent::Control(Control {
            at: STAMP,
            kind: ControlKind::Stream {
                subscription: pair.clone(),
                state,
            },
        })
    }

    /// The gap the fold owes `pair`.
    fn owed_gap(pair: &SubscriptionRef) -> MarketEvent {
        MarketEvent::Control(Control {
            at: STAMP,
            kind: ControlKind::Gap {
                subscription: pair.clone(),
                span: None,
            },
        })
    }

    /// Everything the fold owes, states and gaps, in the order it gives
    /// them.
    fn all_owed(fold: &mut Fold) -> Vec<MarketEvent> {
        std::iter::from_fn(|| fold.owed()).collect()
    }

    /// A fold whose pair was given `REALTIME` and a trade at each of
    /// `source_ts` on a link that then ended, with a new link up and the
    /// pair unanswered on it.
    fn relinked(pair: &SubscriptionRef, source_ts: &[i64]) -> Fold {
        let mut fold = accepted(&[pair]);
        assert_eq!(fold.event(told(pair, REALTIME)), Some(told(pair, REALTIME)));
        for at in source_ts {
            let trade = trade_at(pair, *at);
            assert_eq!(fold.event(trade.clone()), Some(trade));
        }
        fold.link(LinkReads::Down);
        assert_eq!(all_owed(&mut fold), [added(pair, DOWN_LINK)]);
        next_link(&mut fold);
        fold.link(LinkReads::Up);
        assert_eq!(all_owed(&mut fold), [added(pair, DOWN_REFUSED)]);
        fold
    }

    /// `pair`'s subscribe is accepted, and the daemon created the
    /// subscription for the spec it was sent.
    fn open(fold: &mut Fold, pair: &SubscriptionRef) {
        fold.ask_ended(pair, AskEnd::Created);
        fold.acceptance(pair, Acceptance::Accepted);
    }

    /// `pair`'s subscribe is accepted, and joined a session already open.
    fn join(fold: &mut Fold, pair: &SubscriptionRef) {
        fold.ask_ended(pair, AskEnd::Opened);
        fold.acceptance(pair, Acceptance::Accepted);
    }

    /// The subscribe of `pair` in flight is left without an answer, and
    /// another is sent.
    fn ask_again(fold: &mut Fold, pair: &SubscriptionRef) {
        fold.ask_ended(pair, AskEnd::NotKnown);
        fold.asked(pair);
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

    /// The next link takes the place of `fold`'s.
    fn next_link(fold: &mut Fold) {
        fold.new_link(fold.epoch + 1);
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

    /// A fold on an up link that wants `pairs`, each accepted for a spec the
    /// daemon had not held, by a subscription the daemon created for that
    /// spec, with nothing owed.
    fn accepted(pairs: &[&SubscriptionRef]) -> Fold {
        let mut fold = fold();
        fold.link(LinkReads::Up);
        for pair in pairs {
            fold.want((*pair).clone());
            fold.first_held(pair);
            fold.source_by(pair, AskEnd::Created);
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
        fold.asked(&b);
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
        fold.asked(&a);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        fold.already_held(&a);
        assert_eq!(owed(&mut fold), [(a.clone(), REALTIME)]);

        fold.asked(&a);
        assert_eq!(fold.event(told(&a, DELAYED)), None);
        fold.already_held(&a);
        assert_eq!(
            owed(&mut fold),
            [(a.clone(), DELAYED)],
            "the daemon said something since"
        );

        fold.asked(&a);
        fold.ask_ended(&a, AskEnd::OpenedNothing);
        fold.acceptance(&a, Acceptance::NotAccepted);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        fold.asked(&a);
        fold.already_held(&a);
        assert_eq!(owed(&mut fold), [], "a refusal forgot the state it had");

        fold.asked(&a);
        next_link(&mut fold);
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

        fold.asked(&a);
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

        fold.asked(&a);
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
        next_link(&mut fold);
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
        assert_eq!(fold.late(fold.epoch, ended.clone()), Some(ended));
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
        next_link(&mut fold);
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
        fold.asked(&a);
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

        assert_eq!(fold.late(fold.epoch, told(&a, DELAYED)), None);
        for event in [trade(&a), gap(&a), told(&b, DELAYED)] {
            assert_eq!(fold.late(fold.epoch, event.clone()), Some(event));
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

        next_link(&mut fold);
        fold.link(LinkReads::Up);
        assert_eq!(owed(&mut fold), [(a.clone(), DOWN_REFUSED)]);
        fold.acceptance(&a, Acceptance::Accepted);
        assert_eq!(owed(&mut fold), [], "the old link's state is not owed");
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
    }

    #[test]
    fn a_pair_that_had_data_gets_a_gap_after_its_state_on_a_new_subscription() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        open(&mut fold, &a);
        assert_eq!(all_owed(&mut fold), [], "no state of the subscription yet");

        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [owed_gap(&a)], "straight after it");
        let next = trade_at(&a, 300);
        assert_eq!(fold.event(next.clone()), Some(next));
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        assert_eq!(all_owed(&mut fold), [], "one gap for one subscription");
    }

    #[test]
    fn a_state_read_before_the_acceptance_is_given_before_the_gap() {
        let (a, b) = (pair("A"), pair("B"));
        let mut fold = relinked(&a, &[100]);
        fold.want(b.clone());
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        open(&mut fold, &a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, PENDING), owed_gap(&a), added(&b, DOWN_REFUSED)],
            "the gap goes before another pair's state"
        );
    }

    #[test]
    fn a_gap_follows_the_first_state_given_while_the_pair_is_accepted() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        open(&mut fold, &a);
        fold.link(LinkReads::Down);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, DOWN_LINK)],
            "the link's state is not the subscription's"
        );
        assert_eq!(fold.event(told(&a, PENDING)), None);
        fold.link(LinkReads::Up);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, PENDING), owed_gap(&a)],
            "a state the fold adds while the link reads up is a state given"
        );

        // Asked again before any state is given: the gap waits for the answer.
        let mut fold = relinked(&a, &[100]);
        open(&mut fold, &a);
        fold.asked(&a);
        assert_eq!(fold.event(told(&a, PENDING)), None);
        assert_eq!(all_owed(&mut fold), [], "it reads Down Refused as it did");
        fold.already_held(&a);
        assert_eq!(all_owed(&mut fold), [added(&a, PENDING), owed_gap(&a)]);
    }

    #[test]
    fn a_pair_that_had_none_gets_no_gap() {
        let a = pair("A");
        let mut fold = relinked(&a, &[]);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), []);
        assert_eq!(fold.resume_point(&a), None);
    }

    #[test]
    fn a_pair_held_already_that_its_link_held_before_gets_no_gap() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = relinked(&a, &[100]);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [owed_gap(&a)]);
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(fold.event(ended.clone()), Some(ended));

        fold.asked(&a);
        assert_eq!(all_owed(&mut fold), [added(&a, DOWN_REFUSED)]);
        assert_eq!(fold.event(told(&a, REALTIME)), None, "unanswered");
        fold.already_held(&a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, REALTIME)],
            "the subscription that was read goes on"
        );
        assert_eq!(fold.gap_before(&trade_at(&a, 400)), None);
    }

    #[test]
    fn a_pair_first_held_on_its_link_by_an_answer_of_already_held_gets_a_gap() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        fold.already_held(&a);
        assert_eq!(all_owed(&mut fold), [], "no state of the subscription yet");
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(
            all_owed(&mut fold),
            [owed_gap(&a)],
            "a link's session starts empty: a subscribe of this link opened it"
        );
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        assert_eq!(all_owed(&mut fold), [], "one gap");

        // Its first state read before the answer.
        let mut fold = relinked(&a, &[100]);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        fold.already_held(&a);
        assert_eq!(all_owed(&mut fold), [added(&a, PENDING), owed_gap(&a)]);

        // A pair that had no data.
        let mut fold = relinked(&a, &[]);
        fold.already_held(&a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), []);
    }

    #[test]
    fn data_read_before_the_answer_has_the_gap_before_it_and_the_state_after() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(all_owed(&mut fold), [], "the gap waits for what is given");
        let first = trade_at(&a, 300);
        assert_eq!(fold.gap_before(&first), Some(owed_gap(&a)));
        assert_eq!(fold.gap_before(&first), None, "once");
        assert_eq!(fold.event(first.clone()), Some(first));
        assert_eq!(fold.event(trade_at(&a, 301)), Some(trade_at(&a, 301)));

        open(&mut fold, &a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, PENDING)],
            "the state follows the answer, and the gap is not given twice"
        );
        assert_eq!(fold.gap_before(&trade_at(&a, 302)), None);

        // Answered that the session held the pair already.
        let mut fold = relinked(&a, &[100]);
        assert_eq!(fold.event(told(&a, PENDING)), None);
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));
        fold.already_held(&a);
        assert_eq!(all_owed(&mut fold), [added(&a, PENDING)]);
    }

    #[test]
    fn a_gap_goes_before_data_read_before_any_state_is_given() {
        let a = pair("A");

        // Accepted, and the state it reads repeats the one last given.
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        assert_eq!(fold.event(trade_at(&a, 100)), Some(trade_at(&a, 100)));
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.link(LinkReads::Up);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, REALTIME)), None, "a repeat");
        assert_eq!(all_owed(&mut fold), [], "nothing the pair reads changed");
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));
        assert_eq!(fold.event(told(&a, DELAYED)), Some(told(&a, DELAYED)));
        assert_eq!(all_owed(&mut fold), [], "given already");

        // A control, and another pair's data, have no gap before them.
        let b = pair("B");
        let mut fold = relinked(&a, &[100]);
        open(&mut fold, &a);
        for other in [told(&a, PENDING), gap(&a), trade_at(&b, 300)] {
            assert_eq!(fold.gap_before(&other), None, "{other:?}");
        }
    }

    #[test]
    fn data_read_before_the_answer_is_not_data_the_pair_had() {
        let a = pair("A");
        let mut fold = relinked(&a, &[]);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), None);
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        open(&mut fold, &a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, PENDING)],
            "the data given is the subscription's own"
        );
    }

    #[test]
    fn data_given_late_from_the_last_link_is_data_the_pair_had() {
        let a = pair("A");
        let mut fold = relinked(&a, &[]);
        open(&mut fold, &a);
        assert_eq!(fold.late(0, trade_at(&a, 100)), Some(trade_at(&a, 100)));
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(
            all_owed(&mut fold),
            [owed_gap(&a)],
            "whether the pair had data is read when the gap is due"
        );
    }

    #[test]
    fn data_given_for_a_spec_the_daemon_never_held_is_not_data_the_pair_had() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        assert_eq!(fold.event(trade_at(&a, 100)), Some(trade_at(&a, 100)));
        assert_eq!(fold.resume_point(&a), None, "its spec was never held");
        fold.first_held(&a);
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 200)), Some(trade_at(&a, 200)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(200)));

        fold.another_spec(&a);
        assert_eq!(fold.resume_point(&a), None, "another spec's data");
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(fold.resume_point(&a), None, "until the daemon holds it");
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.link(LinkReads::Up);
        all_owed(&mut fold);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 400)), None, "no gap");
        fold.another_spec(&pair("B"));
    }

    #[test]
    fn a_pair_asked_again_on_its_link_and_accepted_gets_a_gap() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = accepted(&[&a]);
        fold.ask_ended(&a, AskEnd::Opened);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        assert_eq!(all_owed(&mut fold), [], "no data was given before it");
        assert_eq!(fold.event(trade_at(&a, 100)), Some(trade_at(&a, 100)));
        assert_eq!(fold.event(ended.clone()), Some(ended));

        fold.asked(&a);
        assert_eq!(all_owed(&mut fold), [added(&a, DOWN_REFUSED)]);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [owed_gap(&a)]);
    }

    #[test]
    fn the_resume_point_is_the_last_delivered_source_ts() {
        let a = pair("A");
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.resume_point(&a), None);
        for at in [100, 250] {
            assert_eq!(fold.event(trade_at(&a, at)), Some(trade_at(&a, at)));
        }
        assert_eq!(fold.resume_point(&a), Some(Timestamp(250)));

        let closing = MarketEvent::Control(Control {
            at: Timestamp(900),
            kind: ControlKind::SessionClosing,
        });
        for control in [told(&a, REALTIME), gap(&a), closing] {
            fold.event(control);
        }
        assert_eq!(fold.resume_point(&a), Some(Timestamp(250)), "a control");

        assert_eq!(fold.event(trade_at(&a, 200)), Some(trade_at(&a, 200)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(200)),
            "the last given, not the latest in market time"
        );
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        assert_eq!(fold.resume_point(&a), Some(Timestamp(200)), "kept");
    }

    #[test]
    fn each_kind_of_data_moves_its_own_pairs_resume_point() {
        let trades = pair("A");
        let quotes = SubscriptionRef {
            instrument: trades.instrument.clone(),
            kind: EventKind::Quote,
        };
        let bars = SubscriptionRef {
            instrument: trades.instrument.clone(),
            kind: EventKind::Bar(BarInterval::OneMinute),
        };
        let mut fold = accepted(&[&trades, &quotes, &bars]);
        fold.event(MarketEvent::Quote(Quote {
            instrument: trades.instrument.clone(),
            source_ts: Timestamp(20),
            rx_ts: Timestamp(6),
            seq: Seq(1),
            bid: Price(1),
            bid_size: Quantity(1),
            ask: Price(2),
            ask_size: Quantity(1),
        }));
        fold.event(MarketEvent::Bar(Bar {
            instrument: trades.instrument.clone(),
            interval: BarInterval::OneMinute,
            source_ts: Timestamp(30),
            rx_ts: Timestamp(6),
            seq: Seq(1),
            open: Price(1),
            high: Price(1),
            low: Price(1),
            close: Price(1),
            volume: Quantity(1),
        }));
        assert_eq!(fold.resume_point(&trades), None);
        assert_eq!(fold.resume_point(&quotes), Some(Timestamp(20)));
        assert_eq!(fold.resume_point(&bars), Some(Timestamp(30)));
    }

    #[test]
    fn an_event_read_and_not_given_does_not_move_the_resume_point() {
        let (a, b) = (pair("A"), pair("B"));
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(trade_at(&b, 100)), Some(trade_at(&b, 100)));
        assert_eq!(fold.resume_point(&b), None, "not wanted");
        fold.want(b.clone());
        assert_eq!(fold.resume_point(&b), None, "nor once it is");

        assert_eq!(fold.event(trade_at(&a, 100)), Some(trade_at(&a, 100)));
        fold.discard(trade_at(&a, 250));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(100)),
            "read, and given to nobody"
        );
        fold.discard(told(&a, SubscriptionState::Ended));
        assert!(fold.ended(&a), "a state read so is recorded all the same");
    }

    #[test]
    fn the_tail_of_an_ended_link_moves_the_resume_point() {
        let a = pair("A");
        let mut fold = accepted(&[&a]);
        assert_eq!(fold.event(trade_at(&a, 100)), Some(trade_at(&a, 100)));
        fold.link(LinkReads::Down);
        assert_eq!(
            fold.late(fold.epoch, trade_at(&a, 250)),
            Some(trade_at(&a, 250))
        );
        assert_eq!(fold.late(fold.epoch, told(&a, REALTIME)), None);
        assert_eq!(fold.resume_point(&a), Some(Timestamp(250)));
    }

    #[test]
    fn an_unsubscribed_pair_forgets_its_data() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        fold.unwant(&a);
        assert_eq!(fold.resume_point(&a), None, "not wanted");
        fold.want(a.clone());
        assert_eq!(fold.resume_point(&a), None, "wanted afresh");
        assert_eq!(all_owed(&mut fold), [added(&a, DOWN_REFUSED)]);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [], "no gap");

        // Unsubscribed with its gap owed, and with its gap due.
        for state_given in [false, true] {
            let mut fold = relinked(&a, &[100]);
            open(&mut fold, &a);
            if state_given {
                assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
            }
            fold.unwant(&a);
            fold.want(a.clone());
            fold.event(told(&a, REALTIME));
            let owed = all_owed(&mut fold);
            assert!(!owed.contains(&owed_gap(&a)), "{state_given}: {owed:?}");
        }
    }

    #[test]
    fn a_pair_first_held_for_another_spec_has_no_resume_point_and_is_owed_no_gap() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        fold.another_spec(&a);
        fold.first_held(&a);
        assert_eq!(fold.resume_point(&a), None);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [], "no gap");
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(300)), "given since");

        // Forgotten with its gap owed, and with its gap due.
        for state_given in [false, true] {
            let mut fold = relinked(&a, &[100]);
            open(&mut fold, &a);
            if state_given {
                assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
            }
            fold.another_spec(&a);
            fold.first_held(&a);
            fold.event(told(&a, REALTIME));
            assert_eq!(all_owed(&mut fold), [], "{state_given}");
        }
        fold.first_held(&pair("B"));
    }

    #[test]
    fn data_read_before_the_first_answer_earns_the_next_links_gap() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        all_owed(&mut fold);
        fold.asked(&a);
        // The stream runs ahead of the answer.
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 100)), None, "its first data");
        assert_eq!(fold.event(trade_at(&a, 100)), Some(trade_at(&a, 100)));
        fold.first_held(&a);
        open(&mut fold, &a);
        assert_eq!(all_owed(&mut fold), [added(&a, PENDING)], "no gap");
        assert_eq!(
            fold.resume_point(&a),
            None,
            "read before the answer said what the subscribe opened"
        );
        assert_eq!(
            fold.gap_before(&trade_at(&a, 110)),
            None,
            "the subscription that was given goes on"
        );

        relink(&mut fold);
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 300)),
            Some(owed_gap(&a)),
            "the pair was given data of the subscription its first subscribe opened"
        );
    }

    #[test]
    fn data_read_before_the_first_answer_moves_no_resume_point_once_the_spec_is_held() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        fold.asked(&a);
        assert_eq!(fold.event(trade_at(&a, 100)), Some(trade_at(&a, 100)));
        assert_eq!(fold.resume_point(&a), None, "no answer yet");
        fold.first_held(&a);
        assert_eq!(fold.resume_point(&a), None, "held, and given nothing since");
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 110)), Some(trade_at(&a, 110)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(110)), "given since");
    }

    #[test]
    fn a_replaced_specs_data_read_before_the_next_subscribe_is_sent_earns_no_gap() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        fold.another_spec(&a);
        // The replaced subscription's tail, read while it is unsubscribed.
        assert_eq!(fold.event(trade_at(&a, 200)), Some(trade_at(&a, 200)));
        relink(&mut fold);
        ask_and_hold(&mut fold, &a);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 300)),
            None,
            "no subscribe of the wanted spec was sent when it was given"
        );
    }

    #[test]
    fn data_read_after_a_replacing_specs_subscribe_is_sent_earns_the_next_links_gap() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = held_with_data(&a);
        fold.another_spec(&a);
        assert_eq!(fold.event(ended.clone()), Some(ended), "the replaced one");
        fold.asked(&a);
        // The stream runs ahead of the answer.
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(fold.resume_point(&a), None, "no answer yet");
        fold.first_held(&a);
        open(&mut fold, &a);
        assert_eq!(fold.resume_point(&a), None, "read before the answer");

        relink(&mut fold);
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 900)),
            Some(owed_gap(&a)),
            "the pair was given data of the replacing spec's subscription"
        );
    }

    #[test]
    fn data_read_while_a_subscribe_sent_before_the_spec_was_wanted_is_in_flight_earns_the_gap() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        fold.asked(&a);
        // Another spec is wanted, and the first again: the subscribe in
        // flight is the one the daemon holds the wanted spec by.
        fold.another_spec(&a);
        fold.another_spec(&a);
        assert_eq!(fold.event(trade_at(&a, 100)), Some(trade_at(&a, 100)));
        fold.first_held(&a);
        open(&mut fold, &a);

        relink(&mut fold);
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));

        // A subscribe whose end was told is not one in flight.
        let mut fold = held_with_data(&a);
        fold.asked(&a);
        fold.ask_ended(&a, AskEnd::OpenedNothing);
        fold.another_spec(&a);
        assert_eq!(fold.event(trade_at(&a, 200)), Some(trade_at(&a, 200)));
        relink(&mut fold);
        ask_and_hold(&mut fold, &a);
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), None);
    }

    #[test]
    fn a_gap_is_owed_once() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);

        // Two subscriptions opened on one link before any state is given.
        let mut fold = relinked(&a, &[100]);
        open(&mut fold, &a);
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [owed_gap(&a)]);
        assert_eq!(fold.event(ended.clone()), Some(ended));
        assert_eq!(all_owed(&mut fold), []);

        // One opened on each of two links, the consumer reading neither.
        let mut fold = relinked(&a, &[100]);
        open(&mut fold, &a);
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.link(LinkReads::Up);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [owed_gap(&a)]);
    }

    #[test]
    fn a_gap_not_given_before_its_link_ended_is_owed_no_more() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        open(&mut fold, &a);
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.link(LinkReads::Up);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 300)),
            None,
            "no subscription is known on this link"
        );
        fold.acceptance(&a, Acceptance::NotAccepted);
        fold.event(told(&a, REALTIME));
        assert_eq!(all_owed(&mut fold), []);
    }

    #[test]
    fn each_subscription_opened_after_data_owes_its_gap() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [owed_gap(&a)]);

        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.link(LinkReads::Up);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, REALTIME)), Some(told(&a, REALTIME)));
        assert_eq!(
            all_owed(&mut fold),
            [owed_gap(&a)],
            "the next link's subscription, with no data given between"
        );
    }

    /// A fold on an up link whose pair is wanted, asked for and accepted
    /// for a spec the daemon had not held, and was given a trade at 100.
    fn held_with_data(pair: &SubscriptionRef) -> Fold {
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(pair.clone());
        ask_and_hold(&mut fold, pair);
        assert_eq!(
            fold.gap_before(&trade_at(pair, 100)),
            None,
            "its first data"
        );
        assert_eq!(fold.event(trade_at(pair, 100)), Some(trade_at(pair, 100)));
        assert_eq!(fold.resume_point(pair), Some(Timestamp(100)));
        fold
    }

    /// A subscribe of `pair`'s wanted spec is sent and accepted, and the
    /// daemon had not held that spec.
    fn ask_and_hold(fold: &mut Fold, pair: &SubscriptionRef) {
        fold.asked(pair);
        fold.first_held(pair);
        open(fold, pair);
    }

    #[test]
    fn a_replaced_specs_data_read_after_the_new_spec_is_held_is_not_the_new_specs() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = held_with_data(&a);
        fold.another_spec(&a);
        ask_and_hold(&mut fold, &a);

        // The stream still holds the replaced subscription's trade.
        assert_eq!(fold.event(trade_at(&a, 1_000)), Some(trade_at(&a, 1_000)));
        assert_eq!(fold.resume_point(&a), None, "the replaced spec's");
        assert_eq!(fold.event(ended.clone()), Some(ended));
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(600)),
            "read after the replaced subscription's end"
        );
    }

    #[test]
    fn an_older_links_tail_read_after_the_new_spec_is_held_is_not_the_new_specs() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.link(LinkReads::Up);
        // The new link holds the old spec, and then the new one.
        fold.asked(&a);
        open(&mut fold, &a);
        fold.another_spec(&a);
        ask_and_hold(&mut fold, &a);

        let tail = trade_at(&a, 1_000);
        assert_eq!(fold.late(0, tail.clone()), Some(tail));
        assert_eq!(fold.resume_point(&a), None, "the older link's data");

        // The new link's stream: the old spec's subscription, then its end.
        assert_eq!(fold.event(trade_at(&a, 1_001)), Some(trade_at(&a, 1_001)));
        assert_eq!(fold.resume_point(&a), None, "the old spec's, on this link");
        let ended = told(&a, SubscriptionState::Ended);
        assert_eq!(fold.event(ended.clone()), Some(ended));
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(600)));

        // Every later link is the new spec's from its start.
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        assert_eq!(fold.late(1, trade_at(&a, 700)), Some(trade_at(&a, 700)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(700)), "its tail too");
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 800)), Some(trade_at(&a, 800)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(800)));
    }

    #[test]
    fn the_tail_of_the_link_a_spec_was_replaced_on_counts_after_the_replaced_ones_end() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        fold.another_spec(&a);
        ask_and_hold(&mut fold, &a);
        fold.link(LinkReads::Down);
        next_link(&mut fold);

        assert_eq!(fold.late(0, trade_at(&a, 1_000)), Some(trade_at(&a, 1_000)));
        assert_eq!(fold.resume_point(&a), None, "the replaced spec's");
        assert_eq!(fold.late(0, told(&a, SubscriptionState::Ended)), None);
        assert_eq!(fold.late(0, trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(600)));
    }

    #[test]
    fn a_pair_unsubscribed_and_wanted_again_on_its_link_does_not_count_its_old_data() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = held_with_data(&a);
        fold.unwant(&a);
        fold.drop_pair(&a);
        fold.want(a.clone());
        ask_and_hold(&mut fold, &a);

        assert_eq!(fold.event(trade_at(&a, 1_000)), Some(trade_at(&a, 1_000)));
        assert_eq!(fold.resume_point(&a), None, "the subscription let go");
        assert_eq!(fold.event(ended.clone()), Some(ended));
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(600)));
    }

    #[test]
    fn an_ended_read_before_the_spec_is_replaced_is_not_waited_for_again() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = held_with_data(&a);
        assert_eq!(fold.event(ended.clone()), Some(ended));
        fold.another_spec(&a);
        ask_and_hold(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(600)),
            "the link's stream holds nothing more of the replaced spec"
        );
    }

    #[test]
    fn a_subscribe_left_unanswered_leaves_its_links_data_uncounted_for_the_next_spec() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        fold.asked(&a);
        fold.ask_ended(&a, AskEnd::NotKnown);
        fold.another_spec(&a);
        ask_and_hold(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(
            fold.resume_point(&a),
            None,
            "no `Ended` says the subscribe left without an answer opened nothing"
        );

        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 700)), Some(trade_at(&a, 700)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(700)), "the next link");
    }

    #[test]
    fn a_refused_subscribe_is_not_waited_for_by_the_spec_wanted_after_it() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        // The refusal tells the stream nothing, or an `Ended` with no data.
        for told_its_end in [false, true] {
            let mut fold = fold();
            fold.link(LinkReads::Up);
            fold.want(a.clone());
            fold.asked(&a);
            fold.ask_ended(&a, AskEnd::OpenedNothing);
            fold.acceptance(&a, Acceptance::NotAccepted);
            fold.another_spec(&a);
            ask_and_hold(&mut fold, &a);
            if told_its_end {
                assert_eq!(fold.event(ended.clone()), Some(ended.clone()));
            }
            assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
            assert_eq!(
                fold.resume_point(&a),
                Some(Timestamp(600)),
                "{told_its_end}: the refused subscribe opened nothing"
            );
        }
    }

    #[test]
    fn a_subscribe_refused_after_another_spec_is_wanted_is_not_waited_for() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = held_with_data(&a);
        assert_eq!(fold.event(ended.clone()), Some(ended.clone()));
        // Asked again, and another spec is wanted while that is in flight.
        fold.asked(&a);
        fold.another_spec(&a);
        fold.ask_ended(&a, AskEnd::OpenedNothing);
        ask_and_hold(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(600)));
    }

    #[test]
    fn a_refused_subscribe_leaves_the_subscriptions_before_it_waited_for() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = held_with_data(&a);
        fold.another_spec(&a);
        fold.asked(&a);
        fold.ask_ended(&a, AskEnd::OpenedNothing);
        fold.acceptance(&a, Acceptance::NotAccepted);
        ask_and_hold(&mut fold, &a);

        assert_eq!(fold.event(trade_at(&a, 1_000)), Some(trade_at(&a, 1_000)));
        assert_eq!(fold.resume_point(&a), None, "the replaced spec's");
        assert_eq!(fold.event(ended.clone()), Some(ended));
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(600)));
    }

    #[test]
    fn a_refused_subscribe_is_waited_for_once_another_is_sent_after_it() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        // An open that failed: the stream holds its `Ended`, unread.
        fold.asked(&a);
        fold.ask_ended(&a, AskEnd::OpenedNothing);
        fold.acceptance(&a, Acceptance::NotAccepted);
        ask_and_hold(&mut fold, &a);
        fold.another_spec(&a);
        ask_and_hold(&mut fold, &a);

        assert_eq!(fold.event(ended.clone()), Some(ended.clone()), "the failed");
        assert_eq!(fold.event(trade_at(&a, 1_000)), Some(trade_at(&a, 1_000)));
        assert_eq!(
            fold.resume_point(&a),
            None,
            "the replaced spec's: the first `Ended` may be the refused subscribe's"
        );
        assert_eq!(fold.event(ended), None, "a repeat");
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(600)));
    }

    /// A fold whose pair, given a trade at 100, was accepted on its link,
    /// read an `Ended` there and is asked for again.
    fn ended_and_asked_again(pair: &SubscriptionRef) -> Fold {
        let ended = told(pair, SubscriptionState::Ended);
        let mut fold = held_with_data(pair);
        assert_eq!(fold.event(ended.clone()), Some(ended));
        fold.asked(pair);
        assert_eq!(all_owed(&mut fold), [added(pair, DOWN_REFUSED)]);
        fold
    }

    #[test]
    fn already_held_after_an_ended_with_every_subscribe_answered_owes_no_gap() {
        let a = pair("A");
        let mut fold = ended_and_asked_again(&a);
        fold.already_held(&a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, PENDING)],
            "the `Ended` closed an earlier subscription, and the held one goes on"
        );
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), None);
    }

    #[test]
    fn already_held_after_an_ended_and_a_subscribe_left_unanswered_owes_a_gap() {
        let a = pair("A");
        let mut fold = ended_and_asked_again(&a);
        // No answer: the subscribe is sent again.
        ask_again(&mut fold, &a);
        assert_eq!(fold.event(told(&a, REALTIME)), None, "unanswered");
        assert_eq!(
            fold.gap_before(&trade_at(&a, 300)),
            None,
            "known by its answer"
        );
        fold.already_held(&a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, REALTIME), owed_gap(&a)],
            "the subscribe left without an answer may have opened it"
        );

        // The next `Ended`, with every subscribe since answered.
        let ended = told(&a, SubscriptionState::Ended);
        assert_eq!(fold.event(ended.clone()), Some(ended));
        fold.asked(&a);
        fold.already_held(&a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, PENDING)],
            "the one subscribe left without an answer is accounted for"
        );
    }

    #[test]
    fn already_held_for_the_subscription_one_unanswered_subscribe_was_read_from_owes_no_gap() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        fold.asked(&a);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));
        // No answer: the subscribe is sent again, and answered.
        ask_again(&mut fold, &a);
        fold.already_held(&a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, PENDING)],
            "one subscribe could have opened it: the one that was read"
        );
        assert_eq!(fold.gap_before(&trade_at(&a, 301)), None);
    }

    #[test]
    fn already_held_after_two_subscribes_left_unanswered_owes_a_gap_though_one_was_read() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        fold.asked(&a);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));
        ask_again(&mut fold, &a);
        ask_again(&mut fold, &a);
        fold.already_held(&a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, PENDING), owed_gap(&a)],
            "the second may have opened another after the one that was read"
        );
    }

    #[test]
    fn an_ended_of_a_subscription_no_answer_told_of_owes_a_gap_when_the_pair_is_held_already() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = relinked(&a, &[100]);
        // The first subscribe has no answer and the second is accepted: the
        // stream may hold a subscription of the first before the second's.
        fold.asked(&a);
        ask_again(&mut fold, &a);
        open(&mut fold, &a);
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [owed_gap(&a)]);
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(fold.event(ended.clone()), Some(ended));

        fold.asked(&a);
        assert_eq!(all_owed(&mut fold), [added(&a, DOWN_REFUSED)]);
        fold.already_held(&a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, PENDING), owed_gap(&a)],
            "the `Ended` closed the first subscribe's, and the accepted one follows"
        );
    }

    #[test]
    fn a_subscription_accepted_after_one_read_from_an_unanswered_subscribe_owes_a_gap() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = relinked(&a, &[100]);
        fold.asked(&a);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(fold.event(ended), None, "unanswered");

        // No answer: the subscribe is sent again, and accepted.
        ask_again(&mut fold, &a);
        open(&mut fold, &a);
        assert_eq!(
            all_owed(&mut fold),
            [added(&a, SubscriptionState::Ended), owed_gap(&a)],
            "the accepted subscription follows the one that was read"
        );
        assert_eq!(fold.event(told(&a, PENDING)), Some(told(&a, PENDING)));
        assert_eq!(all_owed(&mut fold), [], "one gap for it");

        // The `Ended` that was given is asked about: the pair is held.
        fold.asked(&a);
        fold.already_held(&a);
        assert_eq!(
            all_owed(&mut fold),
            [],
            "the subscribe left without an answer is accounted for"
        );
    }

    #[test]
    fn a_subscription_read_before_its_own_acceptance_owes_one_gap() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        fold.asked(&a);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));
        open(&mut fold, &a);
        assert_eq!(all_owed(&mut fold), [added(&a, PENDING)]);
        assert_eq!(fold.gap_before(&trade_at(&a, 301)), None);
    }

    #[test]
    fn a_subscribe_left_unanswered_on_one_link_is_not_reckoned_with_on_the_next() {
        let a = pair("A");
        let mut fold = relinked(&a, &[100]);
        fold.asked(&a);
        fold.ask_ended(&a, AskEnd::NotKnown);
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.link(LinkReads::Up);
        all_owed(&mut fold);

        fold.asked(&a);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));
        open(&mut fold, &a);
        assert_eq!(all_owed(&mut fold), [added(&a, PENDING)]);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 301)),
            None,
            "every subscribe of this link was answered: the one read is the one opened"
        );
    }

    #[test]
    fn the_subscription_read_accounts_for_one_subscribe_left_unanswered_when_another_opens() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);
        let mut fold = relinked(&a, &[100]);
        fold.asked(&a);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));
        ask_again(&mut fold, &a);
        open(&mut fold, &a);
        assert_eq!(fold.gap_before(&trade_at(&a, 301)), Some(owed_gap(&a)));

        // An `Ended` is asked about, and the session holds the pair.
        assert_eq!(fold.event(ended.clone()), Some(ended));
        fold.asked(&a);
        fold.already_held(&a);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 302)),
            None,
            "the subscribe left without an answer opened the one that was read"
        );
    }

    #[test]
    fn a_refused_subscribe_is_not_one_left_without_an_answer() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);

        // Refused, then the next is read before it is accepted.
        let mut fold = relinked(&a, &[100]);
        fold.asked(&a);
        fold.ask_ended(&a, AskEnd::OpenedNothing);
        fold.asked(&a);
        assert_eq!(fold.event(told(&a, PENDING)), None, "unanswered");
        assert_eq!(fold.gap_before(&trade_at(&a, 300)), Some(owed_gap(&a)));
        open(&mut fold, &a);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 301)),
            None,
            "one subscription"
        );

        // Opened for a spec that is wanted no more, and let go; the next is
        // opened, an `Ended` is asked about, and the session holds the pair.
        let mut fold = held_with_data(&a);
        fold.another_spec(&a);
        fold.asked(&a);
        fold.another_spec(&a);
        fold.ask_ended(&a, AskEnd::Opened);
        ask_and_hold(&mut fold, &a);
        // The `Ended` of each subscription let go.
        fold.event(ended.clone());
        fold.event(ended);
        assert_eq!(fold.event(trade_at(&a, 600)), Some(trade_at(&a, 600)));
        fold.asked(&a);
        fold.already_held(&a);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 601)),
            None,
            "every subscribe was answered, and the subscription goes on"
        );
    }

    #[test]
    fn data_that_moves_no_resume_point_is_data_the_pair_was_given() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        // The pair is wanted again while its subscribe is in flight, and
        // that subscribe is the one accepted: no `Ended` closes it.
        fold.asked(&a);
        fold.unwant(&a);
        fold.want(a.clone());
        fold.first_held(&a);
        open(&mut fold, &a);
        assert_eq!(fold.gap_before(&trade_at(&a, 100)), None, "its first data");
        assert_eq!(fold.event(trade_at(&a, 100)), Some(trade_at(&a, 100)));
        assert_eq!(
            fold.resume_point(&a),
            None,
            "a subscribe sent before the pair was wanted again is not known closed"
        );

        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.link(LinkReads::Up);
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 900)),
            Some(owed_gap(&a)),
            "the pair was given data, counted or not"
        );
        assert_eq!(fold.event(trade_at(&a, 900)), Some(trade_at(&a, 900)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(900)), "a later link");
    }

    #[test]
    fn data_that_moves_no_resume_point_leaves_the_resume_point_it_had() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        fold.another_spec(&a);
        ask_and_hold(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(300)));
        // The tail of the link before the one the spec was wanted on.
        assert_eq!(fold.late(0, trade_at(&a, 1_000)), Some(trade_at(&a, 1_000)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(300)),
            "not the spec's"
        );
    }

    /// The next link takes the place of `fold`'s and reads up, with what
    /// the fold owes by that taken.
    fn relink(fold: &mut Fold) {
        fold.link(LinkReads::Down);
        next_link(fold);
        fold.link(LinkReads::Up);
        all_owed(fold);
    }

    #[test]
    fn data_of_a_subscription_that_joined_moves_no_resume_point() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        relink(&mut fold);
        fold.asked(&a);
        join(&mut fold, &a);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 900)),
            Some(owed_gap(&a)),
            "a subscription is opened all the same"
        );
        assert_eq!(fold.event(trade_at(&a, 900)), Some(trade_at(&a, 900)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(100)),
            "the session it joined serves none of the history after 100"
        );

        // The next link's subscription is created for the spec.
        relink(&mut fold);
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 150)), Some(trade_at(&a, 150)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(150)));
    }

    #[test]
    fn a_spec_first_held_by_a_join_has_no_resume_point_and_its_data_is_data_given() {
        let a = pair("A");
        let mut fold = fold();
        fold.link(LinkReads::Up);
        fold.want(a.clone());
        fold.asked(&a);
        fold.first_held(&a);
        join(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 900)), Some(trade_at(&a, 900)));
        assert_eq!(fold.resume_point(&a), None, "none of the spec's own");

        relink(&mut fold);
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(
            fold.gap_before(&trade_at(&a, 40)),
            Some(owed_gap(&a)),
            "the pair was given data"
        );
    }

    #[test]
    fn data_read_before_the_answer_moves_no_resume_point() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        relink(&mut fold);
        fold.asked(&a);
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(100)),
            "no answer says what the subscribe opened"
        );
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 301)), Some(trade_at(&a, 301)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(301)), "created");
    }

    #[test]
    fn a_created_subscription_that_goes_on_after_an_ended_counts_from_the_answer() {
        let a = pair("A");
        let mut fold = ended_and_asked_again(&a);
        assert_eq!(fold.event(trade_at(&a, 200)), Some(trade_at(&a, 200)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(100)),
            "the subscribe in flight may have opened the subscription it is of"
        );
        fold.already_held(&a);
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(300)),
            "every subscribe since the creation opened nothing: it goes on"
        );

        // A refusal between the two opened nothing either.
        let mut fold = ended_and_asked_again(&a);
        fold.ask_ended(&a, AskEnd::OpenedNothing);
        fold.acceptance(&a, Acceptance::NotAccepted);
        fold.asked(&a);
        fold.already_held(&a);
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(300)));
    }

    #[test]
    fn a_subscription_held_already_whose_source_is_not_known_moves_no_resume_point() {
        let a = pair("A");

        // The first known of the pair on its link.
        let mut fold = held_with_data(&a);
        relink(&mut fold);
        fold.asked(&a);
        ask_again(&mut fold, &a);
        fold.already_held(&a);
        assert_eq!(fold.event(trade_at(&a, 900)), Some(trade_at(&a, 900)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(100)),
            "a subscribe left without an answer opened it, created or joined"
        );

        // After a created one, an `Ended`, and a subscribe left without an
        // answer, which may have joined.
        let mut fold = ended_and_asked_again(&a);
        ask_again(&mut fold, &a);
        fold.already_held(&a);
        assert_eq!(fold.event(trade_at(&a, 900)), Some(trade_at(&a, 900)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(100)));

        // After one that joined.
        let mut fold = held_with_data(&a);
        relink(&mut fold);
        fold.asked(&a);
        join(&mut fold, &a);
        fold.asked(&a);
        fold.already_held(&a);
        assert_eq!(fold.event(trade_at(&a, 900)), Some(trade_at(&a, 900)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(100)));
    }

    #[test]
    fn a_subscription_created_after_one_that_joined_counts_once_the_joined_ones_ended_is_read() {
        let a = pair("A");
        let ended = told(&a, SubscriptionState::Ended);

        // The joined one's `Ended` is read before the pair is asked again.
        let mut fold = held_with_data(&a);
        relink(&mut fold);
        fold.asked(&a);
        join(&mut fold, &a);
        assert_eq!(fold.event(ended.clone()), Some(ended.clone()));
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 150)), Some(trade_at(&a, 150)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(150)));

        // The stream still holds the joined one's data and its `Ended`.
        let mut fold = held_with_data(&a);
        relink(&mut fold);
        fold.asked(&a);
        join(&mut fold, &a);
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 900)), Some(trade_at(&a, 900)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(100)),
            "the joined one's"
        );
        fold.event(ended);
        assert_eq!(fold.event(trade_at(&a, 150)), Some(trade_at(&a, 150)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(150)),
            "the created one's"
        );
    }

    #[test]
    fn a_subscription_created_after_a_subscribe_left_unanswered_waits_for_that_ones_ended() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        relink(&mut fold);
        fold.asked(&a);
        ask_again(&mut fold, &a);
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 900)), Some(trade_at(&a, 900)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(100)),
            "the first subscribe may have joined, and its data may be unread"
        );
        // The link's stream closes one subscription: it is past the first.
        let ended = told(&a, SubscriptionState::Ended);
        assert_eq!(fold.event(ended.clone()), Some(ended));
        fold.asked(&a);
        open(&mut fold, &a);
        assert_eq!(fold.event(trade_at(&a, 150)), Some(trade_at(&a, 150)));
        assert_eq!(fold.resume_point(&a), Some(Timestamp(150)));
    }

    #[test]
    fn a_links_tail_counts_while_its_created_subscription_is_the_last_known() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        relink(&mut fold);
        fold.asked(&a);
        assert_eq!(fold.late(0, trade_at(&a, 110)), Some(trade_at(&a, 110)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(110)),
            "the last link's subscription was created for the spec"
        );
        join(&mut fold, &a);
        assert_eq!(fold.late(0, trade_at(&a, 120)), Some(trade_at(&a, 120)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(110)),
            "an answer on this link is the last known"
        );

        // Asked again on its link with no answer by the link's end.
        let mut fold = ended_and_asked_again(&a);
        fold.link(LinkReads::Down);
        next_link(&mut fold);
        assert_eq!(fold.late(0, trade_at(&a, 900)), Some(trade_at(&a, 900)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(100)),
            "the subscribe in flight may have joined"
        );
    }

    #[test]
    fn a_pair_wanted_afresh_knows_no_created_subscription() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        fold.unwant(&a);
        fold.want(a.clone());
        fold.first_held(&a);
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(fold.resume_point(&a), None, "unsubscribed and wanted again");

        let mut fold = held_with_data(&a);
        let ended = told(&a, SubscriptionState::Ended);
        assert_eq!(fold.event(ended.clone()), Some(ended));
        fold.another_spec(&a);
        fold.first_held(&a);
        assert_eq!(fold.event(trade_at(&a, 300)), Some(trade_at(&a, 300)));
        assert_eq!(fold.resume_point(&a), None, "another spec");
    }

    #[test]
    fn a_subscribe_refused_on_a_later_link_leaves_the_older_links_tail_waited_for() {
        let a = pair("A");
        let mut fold = held_with_data(&a);
        // Another spec is wanted on link 0, whose stream may yet close the
        // subscription of the one before, and the daemon holds it.
        fold.another_spec(&a);
        ask_and_hold(&mut fold, &a);
        relink(&mut fold);

        // The new link's subscribe is refused: it opened nothing there, and
        // says nothing of what link 0's stream still holds.
        fold.asked(&a);
        fold.ask_ended(&a, AskEnd::OpenedNothing);
        fold.acceptance(&a, Acceptance::NotAccepted);

        let tail = trade_at(&a, 1_000);
        assert_eq!(fold.late(0, tail.clone()), Some(tail));
        assert_eq!(
            fold.resume_point(&a),
            None,
            "the replaced spec's subscription, not yet closed on that stream"
        );
        assert_eq!(
            fold.late(0, told(&a, SubscriptionState::Ended)),
            None,
            "an ended link's state is read and not given"
        );
        assert_eq!(fold.late(0, trade_at(&a, 600)), Some(trade_at(&a, 600)));
        assert_eq!(
            fold.resume_point(&a),
            Some(Timestamp(600)),
            "the spec's own"
        );
    }
}
