//! What a feed tells: the stream its consumer reads, and the state the
//! feed's task and that stream share.
//!
//! The task and [`FeedEvents`] share one [`Slots`] behind a mutex that is
//! held for a few instructions at a time and never across a wait. The task
//! writes what the feed says of its own there: each kind is a latest value
//! that a newer one overwrites, never a queue. A link's event stream is not
//! copied through the task: the task hands it over whole, and `FeedEvents`
//! reads it itself, passing each event through the [`Fold`]. When
//! `FeedEvents` is dropped the slots are marked so: the task takes the
//! newest link's stream back, reads each link's stream itself, and fills no
//! slot. The stream of a link that has ended is then dropped, wherever it
//! is held.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use datamancer_core::{
    Control, ControlKind, MarketEvent, ProviderHealth, ProviderId, SubscriptionRef,
    SubscriptionState, Timestamp,
};
use futures::Stream;
use tokio::sync::Notify;

use super::fold::{Acceptance, AskEnd, Fold, LinkReads};
use super::{FeedEvent, Held, LinkState};
use crate::codes::Refusal;

/// A link's event stream, whatever its client.
pub(super) type Events = Box<dyn Stream<Item = MarketEvent> + Send + Unpin>;

/// One link's event stream, and which link it is.
struct LinkEvents {
    /// The link's number: its epoch.
    link: u32,
    events: Events,
    /// The link's state as it came up, until the consumer is told an `Up`
    /// of this link.
    up: Option<LinkState>,
}

/// What the feed's task and [`FeedEvents`] share.
pub(super) struct Slots {
    /// What each wanted pair reads.
    pub(super) fold: Fold,
    /// The link's state, when the consumer has not been told it.
    link: Option<LinkState>,
    /// The daemon's answer for a pair's spec, when the consumer has not been
    /// told it.
    answers: BTreeMap<SubscriptionRef, Result<Held, Refusal>>,
    /// A provider's health on the current link, when the consumer has not
    /// been told it.
    providers: BTreeMap<ProviderId, ProviderHealth>,
    /// The accepted pairs an `Ended` was read for on the current link, which
    /// the task has not yet taken.
    daemon_ended: BTreeSet<SubscriptionRef>,
    /// Tells the task that `daemon_ended` holds a pair, or that `gone` is
    /// set.
    noted: Arc<Notify>,
    /// The stream of the newest link, until [`FeedEvents`] takes it. A newer
    /// link's stream takes its place, read or not.
    waiting: Option<LinkEvents>,
    /// The number of the newest link that has ended: every link up to it has.
    ended_through: u32,
    /// Whether the task has ended, so that no link follows.
    closed: bool,
    /// Whether [`FeedEvents`] is dropped: nothing is kept to be told, and
    /// the task reads each link's stream.
    gone: bool,
    /// What wakes [`FeedEvents`] when something here changes.
    waker: Option<Waker>,
}

/// The [`Slots`] as the task and the stream hold them.
pub(super) type Shared = Arc<Mutex<Slots>>;

/// Lock the slots. A panic elsewhere leaves them usable: every write to them
/// is whole.
pub(super) fn lock(shared: &Shared) -> MutexGuard<'_, Slots> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Slots {
    /// Empty slots over `fold`, before any link.
    pub(super) fn new(fold: Fold) -> Shared {
        Arc::new(Mutex::new(Self {
            fold,
            link: None,
            answers: BTreeMap::new(),
            providers: BTreeMap::new(),
            daemon_ended: BTreeSet::new(),
            noted: Arc::new(Notify::new()),
            waiting: None,
            ended_through: 0,
            closed: false,
            gone: false,
            waker: None,
        }))
    }

    /// The link's state is `state`, in place of any not yet told. Nothing is
    /// kept once the consumer's stream is dropped.
    pub(super) fn tell_link(&mut self, state: LinkState) {
        if self.gone {
            return;
        }
        self.link = Some(state);
        self.wake();
    }

    /// Link `link` is up, in `state`, and `events` is its stream: every pair
    /// starts over on it. The stream waits for the consumer's; it is given
    /// back, for the task to read, when that one is dropped.
    pub(super) fn link_up(
        &mut self,
        link: u32,
        events: Events,
        state: LinkState,
    ) -> Option<Events> {
        self.daemon_ended.clear();
        self.providers.clear();
        self.fold.new_link(link);
        self.fold.link(LinkReads::Up);
        self.tell_link(state.clone());
        if self.gone {
            return Some(events);
        }
        let up = Some(state);
        self.waiting = Some(LinkEvents { link, events, up });
        None
    }

    /// The stream of the newest link, for the task to read: `Some` when the
    /// consumer's stream is dropped, that link has not ended, and its stream
    /// is not yet taken.
    pub(super) fn take_unread(&mut self) -> Option<Events> {
        if !self.gone {
            return None;
        }
        let waiting = self.waiting.take()?;
        (!self.ended(waiting.link)).then_some(waiting.events)
    }

    /// Pass an event of the current link through the fold: the event to
    /// forward, if any. An accepted pair an `Ended` is read for is noted for
    /// the task, whichever subscription of the pair it closed.
    ///
    /// Once the consumer's stream is dropped nothing is forwarded: the event
    /// is read for the state it records alone, and is data given to nobody.
    pub(super) fn read(&mut self, event: MarketEvent) -> Option<MarketEvent> {
        let ended = ended_pair(&event);
        let forwarded = if self.gone {
            self.fold.discard(event);
            None
        } else {
            self.fold.event(event)
        };
        if let Some(pair) = ended {
            self.note_if_ended(&pair);
        }
        forwarded
    }

    /// The consumer's stream is dropped, reading `current`: what waited to be
    /// told is told to nobody, and the newest link's stream waits for the
    /// task, which is told, unless that link has ended: an ended link's
    /// stream is read by nobody. Given back are the streams that wait for
    /// nobody, for the caller to drop.
    fn gone(&mut self, current: Option<LinkEvents>) -> [Option<LinkEvents>; 2] {
        self.gone = true;
        self.waker = None;
        self.link = None;
        self.answers.clear();
        self.providers.clear();
        self.noted.notify_one();
        let (newest, older) = match self.waiting.take() {
            Some(waiting) => (Some(waiting), current),
            None => (current, None),
        };
        let over = newest
            .as_ref()
            .is_some_and(|newest| self.ended(newest.link));
        if over {
            return [older, newest];
        }
        self.waiting = newest;
        [older, None]
    }

    /// The link that is up reads `reads`, and its state is `state`.
    pub(super) fn link_reads(&mut self, reads: LinkReads, state: LinkState) {
        self.fold.link(reads);
        self.tell_link(state);
    }

    /// Link `link` has ended: every pair reads down, and what the link's
    /// stream still holds is a tail. Given back, for the caller to drop, is
    /// a stream that waited for the task when the consumer's is dropped:
    /// the task reads no ended link.
    pub(super) fn link_ended(&mut self, link: u32) -> Option<Events> {
        self.ended_through = link;
        self.fold.link(LinkReads::Down);
        self.wake();
        if !self.gone {
            return None;
        }
        self.waiting.take().map(|waiting| waiting.events)
    }

    /// The daemon's answer for `pair`'s spec is `answer`, in place of any not
    /// yet told. Nothing is kept once the consumer's stream is dropped.
    pub(super) fn tell_answer(&mut self, pair: SubscriptionRef, answer: Result<Held, Refusal>) {
        if !self.gone {
            self.answers.insert(pair, answer);
        }
    }

    /// `pair`'s spec has no answer: one not yet told was another spec's, and
    /// so is the data given for the pair.
    pub(super) fn unanswer(&mut self, pair: &SubscriptionRef) {
        self.answers.remove(pair);
        self.fold.another_spec(pair);
    }

    /// A provider's health on the current link is `health`, in place of any
    /// not yet told for that provider. Nothing is kept once the consumer's
    /// stream is dropped.
    pub(super) fn tell_provider(&mut self, health: ProviderHealth) {
        if self.gone {
            return;
        }
        self.providers.insert(health.provider.clone(), health);
        self.wake();
    }

    /// `pair`'s subscribe is accepted on the current link, and the daemon
    /// created the subscription for the spec it was sent: a pair the
    /// consumer was given data for is owed a gap, unless a state of that
    /// subscription was read before this answer and the gap is owed since,
    /// and the subscription's data is the spec's. A pair whose stream the
    /// daemon ended before the acceptance was known is noted for the task
    /// as one that ended.
    pub(super) fn accepted(&mut self, pair: &SubscriptionRef) {
        self.opened(pair, AskEnd::Created);
    }

    /// `pair`'s subscribe is accepted on the current link, and joined a
    /// session already open: what [`accepted`](Self::accepted) does, but
    /// that the subscription's data is not known to be the spec's, and
    /// moves no resume point.
    pub(super) fn joined(&mut self, pair: &SubscriptionRef) {
        self.opened(pair, AskEnd::Opened);
    }

    /// `pair`'s subscribe is accepted on the current link, and ended as
    /// `end` says.
    fn opened(&mut self, pair: &SubscriptionRef, end: AskEnd) {
        self.fold.ask_ended(pair, end);
        self.fold.acceptance(pair, Acceptance::Accepted);
        self.note_if_ended(pair);
    }

    /// `pair`'s subscribe is answered that the session holds the pair
    /// already. No subscription was opened and no gap is owed when the link
    /// held the pair before and no subscribe of the pair on the link was
    /// left without an answer; when this is the first known of the pair on
    /// the link, or a subscribe of the pair was left without an answer, such
    /// a subscribe may have opened one, and a pair the consumer was given
    /// data for is owed a gap. An `Ended` read before
    /// the ask is not noted again: the pair does not read it. One read since
    /// the ask is noted as [`accepted`](Self::accepted) notes it.
    pub(super) fn already_held(&mut self, pair: &SubscriptionRef) {
        self.fold.already_held(pair);
        self.note_if_ended(pair);
    }

    /// The `source_ts` of the last data event the consumer was given for
    /// `pair` from a subscription the daemon created for the pair's spec,
    /// if it was given any once the daemon had held that spec.
    pub(super) fn resume_point(&self, pair: &SubscriptionRef) -> Option<Timestamp> {
        self.fold.resume_point(pair)
    }

    /// `pair` is not wanted: it is told and owed nothing further.
    pub(super) fn forget(&mut self, pair: &SubscriptionRef) {
        self.fold.unwant(pair);
        self.answers.remove(pair);
        self.daemon_ended.remove(pair);
    }

    /// What tells the task that a pair the daemon held has ended, or that
    /// the consumer's stream is dropped.
    pub(super) fn noted(&self) -> Arc<Notify> {
        Arc::clone(&self.noted)
    }

    /// The accepted pairs an `Ended` was read for on the current link, each
    /// given once.
    pub(super) fn take_ended(&mut self) -> BTreeSet<SubscriptionRef> {
        std::mem::take(&mut self.daemon_ended)
    }

    /// Note `pair` for the task when it is accepted on the current link and
    /// the latest state read for it is `Ended`.
    fn note_if_ended(&mut self, pair: &SubscriptionRef) {
        if self.fold.ended(pair) {
            self.daemon_ended.insert(pair.clone());
            self.noted.notify_one();
        }
    }

    /// The task has ended.
    pub(super) fn close(&mut self) {
        self.closed = true;
        self.wake();
    }

    /// Have [`FeedEvents`] look again.
    pub(super) fn wake(&mut self) {
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }

    /// Whether `link` has ended.
    fn ended(&self, link: u32) -> bool {
        link <= self.ended_through
    }

    /// The next thing the feed says of its own, by precedence: the link's
    /// state, then a pair's answer, then a provider's health, then a gap or
    /// a pair's state the fold owes.
    fn next_said(&mut self) -> Option<FeedEvent> {
        if let Some(state) = self.link.take() {
            return Some(FeedEvent::Link(state));
        }
        if let Some((pair, answer)) = self.answers.pop_first() {
            return Some(FeedEvent::Subscription { pair, answer });
        }
        if let Some((_, health)) = self.providers.pop_first() {
            return Some(FeedEvent::Provider(health));
        }
        self.fold.owed().map(FeedEvent::Market)
    }
}

/// The pair `event` says the daemon ended, if it says so of one.
fn ended_pair(event: &MarketEvent) -> Option<SubscriptionRef> {
    match event {
        MarketEvent::Control(Control {
            kind:
                ControlKind::Stream {
                    subscription,
                    state: SubscriptionState::Ended,
                },
            ..
        }) => Some(subscription.clone()),
        _ => None,
    }
}

/// What a [`Feed`](super::Feed) tells, as a stream of [`FeedEvent`]s.
///
/// # What is told, and in what order
///
/// - **A link's events** are read from the link's own stream as this is
///   polled, each passed through the fold that
///   [`FeedEvent::Market`] describes. Nothing reads them while this is held
///   and not polled, so a consumer that stops reading holds its link's stream
///   up as it would a client's.
/// - **What the feed says of its own** is a latest value: the link's state,
///   the daemon's answer for each pair, each provider's health and the state
///   the feed adds for a pair. One that is not read before a newer one
///   replaces it is never told. A gap the feed adds is told once. All of it is told before the link's next
///   event, in that order.
/// - **The gap of a subscription the feed opens** goes with the first thing
///   of that subscription this gives, as [the module](super#the-gap) says:
///   straight after the pair's state, or straight before a data event that
///   is read from the link before any state of the subscription is given,
///   with the pair's state between the two when its answer is known
///   between them.
/// - **A data event counts as given when this yields it.** That event's
///   `source_ts` is where a backfill of its pair is
///   [taken up](super#the-spec-that-is-sent) on the next link.
/// - **A link's events follow its `Up`.** An event of a link is told only
///   after a [`LinkState::Up`] with that link's `epoch`. [`LinkState`] is a
///   latest value, so the `Up` of a link that has ended before this comes to
///   its stream is one never told: it is told then, as the link came up,
///   before the first event that stream yields, and not at all when the
///   stream yields none.
/// - **A link that has ended is read out first.** What its stream still
///   holds comes before anything the feed says after the end, and before the
///   next link's events: the pairs' `Down { cause: Link }` and the next
///   [`LinkState`] follow the last event of the ended link. Of that tail, a
///   wanted pair's states are left out, since the pair reads by the link's
///   end.
/// - **Only the newest link's stream is kept** for a consumer that has not
///   come to it: a link that comes up and ends between two polls has its
///   events dropped unread, so what is held for a consumer that does not
///   poll is one stream.
/// - **A pair the daemon ends is seen here.** The `Ended` of a pair the
///   daemon held is read from the link's stream by this, and only then does
///   the feed subscribe the pair again. While this is held and not polled,
///   an ended pair stays ended. Everything else the feed does, it does
///   whether or not this is polled.
///
/// # When it ends
///
/// When the feed is closed or its last clone is dropped: after what the
/// streams it then holds still yield, with nothing more of the feed's own
/// but the `Up` that goes before the events of a link not yet told up.
///
/// # When it is dropped
///
/// Dropping this leaves the feed working. From then the feed's task reads
/// each link's stream itself and discards what it reads, so no link's stream
/// is left unread and a pair the daemon ends is subscribed again, and the
/// feed keeps nothing more to be told.
pub struct FeedEvents {
    shared: Shared,
    /// The stream being read.
    current: Option<LinkEvents>,
    /// An event read from the current stream and not yet passed through the
    /// fold: what goes before it was told, and it is next of the stream's.
    /// It is a data event whose gap was told, or the first event told of an
    /// ended link, whose `Up` was told. It is not given until it is yielded.
    unread: Option<MarketEvent>,
}

impl FeedEvents {
    /// The stream over `shared`.
    pub(super) fn new(shared: Shared) -> Self {
        Self {
            shared,
            current: None,
            unread: None,
        }
    }

    /// What there is to yield, or to do, before the current stream is read:
    /// `Some` ends this poll with it.
    fn before_the_stream(&mut self, cx: &Context<'_>) -> Option<Poll<Option<FeedEvent>>> {
        let mut slots = lock(&self.shared);
        let tail = self
            .current
            .as_ref()
            .is_some_and(|current| slots.ended(current.link));
        if !tail {
            if self.current.is_none() {
                self.current = slots.waiting.take();
                if self.current.is_none() && slots.closed {
                    return Some(Poll::Ready(None));
                }
            }
            let live = self
                .current
                .as_ref()
                .is_none_or(|current| !slots.ended(current.link));
            if live && let Some(current) = &mut self.current {
                // The link's state waits to be told, and is an `Up` of this
                // link: it is told before the stream is read.
                current.up = None;
            }
            if live && let Some(said) = slots.next_said() {
                return Some(Poll::Ready(Some(said)));
            }
        } else if let Some(gap) = slots.fold.gap() {
            // The state it follows was given before the link ended: it goes
            // before the tail, which may hold the data it tells the loss
            // before.
            return Some(Poll::Ready(Some(FeedEvent::Market(gap))));
        }
        if !slots
            .waker
            .as_ref()
            .is_some_and(|waker| waker.will_wake(cx.waker()))
        {
            slots.waker = Some(cx.waker().clone());
        }
        self.current.is_none().then_some(Poll::Pending)
    }
}

impl Drop for FeedEvents {
    fn drop(&mut self) {
        let current = self.current.take();
        let unread = lock(&self.shared).gone(current);
        // Dropped once the lock is let go: a stream's drop may do work.
        drop(unread);
    }
}

impl fmt::Debug for FeedEvents {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FeedEvents")
            .field("link", &self.current.as_ref().map(|current| current.link))
            .finish_non_exhaustive()
    }
}

impl Stream for FeedEvents {
    type Item = FeedEvent;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<FeedEvent>> {
        let this = self.get_mut();
        loop {
            if let Some(poll) = this.before_the_stream(cx) {
                return poll;
            }
            let Some(current) = &mut this.current else {
                continue;
            };
            let unread = this.unread.take();
            let event = match unread.map_or_else(
                || Pin::new(&mut current.events).poll_next(cx),
                |event| Poll::Ready(Some(event)),
            ) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(None) => {
                    this.current = None;
                    continue;
                }
                Poll::Ready(Some(event)) => event,
            };
            let mut slots = lock(&this.shared);
            let forwarded = if slots.ended(current.link) {
                // An ended link the consumer was never told up: its `Up`
                // goes before the first event told of it, which is given
                // when it is yielded.
                if slots.fold.late_forwards(&event)
                    && let Some(up) = current.up.take()
                {
                    this.unread = Some(event);
                    return Poll::Ready(Some(FeedEvent::Link(up)));
                }
                slots.fold.late(current.link, event)
            } else if let Some(gap) = slots.fold.gap_before(&event) {
                this.unread = Some(event);
                return Poll::Ready(Some(FeedEvent::Market(gap)));
            } else {
                slots.read(event)
            };
            let Some(event) = forwarded else {
                continue;
            };
            return Poll::Ready(Some(FeedEvent::Market(event)));
        }
    }
}

#[cfg(test)]
mod tests {
    use datamancer_core::{
        Control, ControlKind, DownCause, EventKind, Instrument, MarketDataState, MarketEvent,
        Price, ProviderId, Quantity, Seq, SubscriptionRef, SubscriptionState, Timestamp, Trade,
    };
    use futures::channel::mpsc;
    use futures::{FutureExt as _, StreamExt as _};

    use super::{FeedEvents, Shared, Slots, lock};
    use crate::codes::{Code, Refusal, Verdict};
    use crate::feed::fold::{Acceptance, Fold};
    use crate::feed::{FeedEvent, LinkState, fake};

    const STAMP: Timestamp = Timestamp(77);

    fn pair() -> SubscriptionRef {
        SubscriptionRef {
            instrument: Instrument::from_static(ProviderId::from_static("alpaca"), "A"),
            kind: EventKind::Trade,
        }
    }

    fn state(at: Timestamp, state: SubscriptionState) -> MarketEvent {
        MarketEvent::Control(Control {
            at,
            kind: ControlKind::Stream {
                subscription: pair(),
                state,
            },
        })
    }

    fn down(cause: DownCause) -> MarketEvent {
        state(STAMP, SubscriptionState::Down { cause })
    }

    fn realtime() -> MarketEvent {
        let data = MarketDataState::Realtime;
        state(Timestamp(1), SubscriptionState::Up { data })
    }

    fn trade(seq: u64) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: pair().instrument,
            source_ts: Timestamp(5),
            rx_ts: Timestamp(6),
            seq: Seq(seq),
            price: Price(1),
            size: Quantity(1),
        })
    }

    fn up(epoch: u32) -> LinkState {
        LinkState::Up {
            epoch,
            daemon_version: "test".to_owned(),
            responsive: true,
        }
    }

    fn refusal() -> Refusal {
        Refusal::new(Code::Unauthenticated, Verdict::Refused, "no")
    }

    /// Slots that want [`pair`], and their stream.
    fn feed() -> (Shared, FeedEvents) {
        let shared = Slots::new(Fold::new(|| STAMP));
        lock(&shared).fold.want(pair());
        let events = FeedEvents::new(Shared::clone(&shared));
        (shared, events)
    }

    /// What `events` yields without waiting, link states and market events
    /// apart.
    fn told(events: &mut FeedEvents) -> (Vec<LinkState>, Vec<MarketEvent>) {
        let (mut links, mut market) = (Vec::new(), Vec::new());
        while let Some(Some(event)) = events.next().now_or_never() {
            match event {
                FeedEvent::Link(state) => links.push(state),
                FeedEvent::Market(event) => market.push(event),
                other => panic!("not told here: {other:?}"),
            }
        }
        (links, market)
    }

    #[test]
    fn what_the_feed_says_comes_before_the_links_next_event() {
        let (shared, mut events) = feed();
        let (push, pushed) = mpsc::unbounded();
        push.unbounded_send(trade(1)).expect("the stream is held");
        lock(&shared).link_up(1, Box::new(pushed), up(1));

        let next = |events: &mut FeedEvents| events.next().now_or_never().flatten();
        assert!(matches!(next(&mut events), Some(FeedEvent::Link(state)) if state == up(1)));
        assert!(matches!(
            next(&mut events),
            Some(FeedEvent::Market(event)) if event == down(DownCause::Refused)
        ));
        assert!(matches!(next(&mut events), Some(FeedEvent::Market(event)) if event == trade(1)));
        assert!(events.next().now_or_never().is_none());
    }

    #[test]
    fn an_ended_links_stream_is_read_out_before_anything_the_feed_says_after() {
        let (shared, mut events) = feed();
        let (push, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        lock(&shared).fold.acceptance(&pair(), Acceptance::Accepted);
        assert_eq!(told(&mut events), (vec![up(1)], vec![]));

        push.unbounded_send(trade(1)).expect("the stream is held");
        push.unbounded_send(realtime()).expect("the stream is held");
        push.unbounded_send(trade(2)).expect("the stream is held");
        lock(&shared).link_ended(1);
        lock(&shared).tell_link(LinkState::Connecting { attempt: 1 });
        assert_eq!(
            told(&mut events),
            (vec![], vec![trade(1), trade(2)]),
            "the tail, less the pair's state, and nothing else while it lasts"
        );

        drop(push);
        assert_eq!(
            told(&mut events),
            (
                vec![LinkState::Connecting { attempt: 1 }],
                vec![down(DownCause::Link)]
            )
        );
    }

    #[test]
    fn the_next_links_stream_follows_the_ended_links() {
        let (shared, mut events) = feed();
        let (first, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        assert_eq!(
            told(&mut events),
            (vec![up(1)], vec![down(DownCause::Refused)])
        );

        first.unbounded_send(trade(1)).expect("the stream is held");
        lock(&shared).link_ended(1);
        let (second, pushed) = mpsc::unbounded();
        second.unbounded_send(trade(2)).expect("the stream is held");
        lock(&shared).link_up(2, Box::new(pushed), up(2));
        assert_eq!(told(&mut events), (vec![], vec![trade(1)]));

        drop(first);
        assert_eq!(
            told(&mut events),
            (vec![up(2)], vec![trade(2)]),
            "the pair reads on the new link as it last read: nothing is owed"
        );
    }

    #[test]
    fn a_link_that_came_up_and_ended_unread_is_told_up_before_its_first_event() {
        let (shared, mut events) = feed();
        let (first, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        lock(&shared).fold.acceptance(&pair(), Acceptance::Accepted);
        first
            .unbounded_send(realtime())
            .expect("the stream is held");
        assert_eq!(told(&mut events), (vec![up(1)], vec![realtime()]));

        // Link 1 ends; link 2 comes up, sends two trades and ends: unread.
        lock(&shared).link_ended(1);
        drop(first);
        let (second, pushed) = mpsc::unbounded();
        lock(&shared).link_up(2, Box::new(pushed), up(2));
        lock(&shared).fold.acceptance(&pair(), Acceptance::Accepted);
        second
            .unbounded_send(realtime())
            .expect("the stream is held");
        second.unbounded_send(trade(1)).expect("the stream is held");
        second.unbounded_send(trade(2)).expect("the stream is held");
        lock(&shared).link_ended(2);
        lock(&shared).tell_link(LinkState::Connecting { attempt: 1 });

        let next = |events: &mut FeedEvents| events.next().now_or_never().flatten();
        assert_eq!(next(&mut events), Some(FeedEvent::Link(up(2))));
        assert_eq!(next(&mut events), Some(FeedEvent::Market(trade(1))));
        assert_eq!(next(&mut events), Some(FeedEvent::Market(trade(2))));
        assert_eq!(next(&mut events), None, "the tail is not over");
        drop(second);
        assert_eq!(
            told(&mut events),
            (
                vec![LinkState::Connecting { attempt: 1 }],
                vec![down(DownCause::Link)]
            ),
            "what the feed says after the end follows the link's last event"
        );
    }

    #[test]
    fn a_link_that_came_up_and_ended_unread_with_no_event_is_not_told_up() {
        let (shared, mut events) = feed();
        let (push, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        push.unbounded_send(realtime()).expect("the stream is held");
        lock(&shared).link_ended(1);
        lock(&shared).tell_link(LinkState::Connecting { attempt: 1 });
        drop(push);
        assert_eq!(
            told(&mut events),
            (
                vec![LinkState::Connecting { attempt: 1 }],
                vec![down(DownCause::Link)]
            ),
            "a wanted pair's state in the tail is no event to tell"
        );
    }

    #[test]
    fn a_closed_feed_ends_after_what_its_streams_hold() {
        let (shared, mut events) = feed();
        let (push, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        push.unbounded_send(trade(1)).expect("the stream is held");
        lock(&shared).link_ended(1);
        lock(&shared).close();
        drop(push);

        let next = |events: &mut FeedEvents| events.next().now_or_never();
        assert!(matches!(
            next(&mut events),
            Some(Some(FeedEvent::Link(state))) if state == up(1)
        ));
        assert!(matches!(
            next(&mut events),
            Some(Some(FeedEvent::Market(event))) if event == trade(1)
        ));
        assert!(matches!(next(&mut events), Some(None)));
        assert!(matches!(next(&mut events), Some(None)), "and stays ended");
    }

    #[test]
    fn dropped_events_give_the_newest_links_stream_to_the_task_and_keep_nothing_to_tell() {
        let (shared, mut events) = feed();
        let (push, pushed) = mpsc::unbounded();
        assert!(lock(&shared).link_up(1, Box::new(pushed), up(1)).is_none());
        assert!(lock(&shared).take_unread().is_none(), "the consumer's");
        assert!(matches!(
            events.next().now_or_never(),
            Some(Some(FeedEvent::Link(_)))
        ));
        lock(&shared).fold.acceptance(&pair(), Acceptance::Accepted);

        drop(events);
        let mut unread = lock(&shared).take_unread().expect("the stream being read");
        assert!(lock(&shared).take_unread().is_none(), "taken once");
        push.unbounded_send(state(Timestamp(1), SubscriptionState::Ended))
            .expect("the stream is held");
        let event = unread.next().now_or_never().flatten().expect("an event");
        lock(&shared).read(event);
        assert_eq!(lock(&shared).take_ended(), [pair()].into());

        lock(&shared).tell_link(up(1));
        lock(&shared).tell_answer(pair(), Err(refusal()));
        assert!(lock(&shared).next_said().is_none());

        lock(&shared).link_ended(1);
        let (_push, pushed) = mpsc::unbounded();
        let given_back = lock(&shared).link_up(2, Box::new(pushed), up(2));
        assert!(given_back.is_some(), "the next link's stream is the task's");
    }

    #[test]
    fn dropped_events_leave_an_ended_links_stream_to_nobody() {
        let (shared, events) = feed();
        let (push, pushed) = mpsc::unbounded();
        assert!(lock(&shared).link_up(1, Box::new(pushed), up(1)).is_none());
        assert!(lock(&shared).link_ended(1).is_none(), "the consumer's");
        drop(events);
        assert!(push.is_closed(), "dropped, not kept");
        assert!(lock(&shared).take_unread().is_none());
    }

    #[test]
    fn events_dropped_while_reading_an_ended_links_tail_drop_its_stream() {
        let (shared, mut events) = feed();
        let (push, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        assert!(events.next().now_or_never().is_some(), "link 1 is read");
        assert!(lock(&shared).link_ended(1).is_none());
        drop(events);
        assert!(push.is_closed(), "dropped, not kept");
        assert!(lock(&shared).take_unread().is_none());
    }

    #[test]
    fn a_link_that_ends_before_the_task_takes_its_stream_gives_it_back_to_be_dropped() {
        let (shared, events) = feed();
        let (push, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        drop(events);
        assert!(!push.is_closed(), "it waits for the task");
        let unread = lock(&shared).link_ended(1);
        assert!(unread.is_some());
        assert!(lock(&shared).take_unread().is_none());
    }

    fn trade_at(source_ts: i64) -> MarketEvent {
        fake::trade_at(&pair(), source_ts)
    }

    /// The realtime state as the feed adds it.
    fn added_realtime() -> MarketEvent {
        let data = MarketDataState::Realtime;
        state(STAMP, SubscriptionState::Up { data })
    }

    fn gap() -> MarketEvent {
        MarketEvent::Control(Control {
            at: STAMP,
            kind: ControlKind::Gap {
                subscription: pair(),
                span: None,
            },
        })
    }

    /// A feed whose pair was given a trade at 100 on link 1, which ended and
    /// was read out, with link 2 up and told, and what feeds link 2's stream.
    fn relinked() -> (Shared, FeedEvents, mpsc::UnboundedSender<MarketEvent>) {
        let (shared, mut events) = feed();
        let (first, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        lock(&shared).fold.first_held(&pair());
        lock(&shared).accepted(&pair());
        first
            .unbounded_send(trade_at(100))
            .expect("the stream is held");
        assert_eq!(told(&mut events), (vec![up(1)], vec![trade_at(100)]));
        lock(&shared).link_ended(1);
        drop(first);
        let (second, pushed) = mpsc::unbounded();
        lock(&shared).link_up(2, Box::new(pushed), up(2));
        assert_eq!(
            told(&mut events),
            (vec![up(2)], vec![down(DownCause::Refused)])
        );
        (shared, events, second)
    }

    #[test]
    fn a_new_subscriptions_gap_follows_the_pairs_state_and_goes_before_the_next_event() {
        let (shared, mut events, second) = relinked();
        assert_eq!(lock(&shared).resume_point(&pair()), Some(Timestamp(100)));
        for event in [realtime(), trade_at(300)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        lock(&shared).accepted(&pair());
        assert_eq!(
            told(&mut events),
            (vec![], vec![realtime(), gap(), trade_at(300)])
        );
        assert_eq!(lock(&shared).resume_point(&pair()), Some(Timestamp(300)));
    }

    #[test]
    fn a_gap_due_when_its_link_ends_goes_before_the_links_tail() {
        let (shared, mut events, second) = relinked();
        lock(&shared).accepted(&pair());
        second
            .unbounded_send(realtime())
            .expect("the stream is held");
        let next = events.next().now_or_never().flatten();
        assert_eq!(next, Some(FeedEvent::Market(realtime())));

        second
            .unbounded_send(trade_at(300))
            .expect("the stream is held");
        lock(&shared).link_ended(2);
        drop(second);
        assert_eq!(
            told(&mut events),
            (vec![], vec![gap(), trade_at(300), down(DownCause::Link)])
        );
    }

    #[test]
    fn a_pair_first_held_on_its_link_by_an_answer_of_already_held_is_owed_a_gap() {
        let (shared, mut events, second) = relinked();
        lock(&shared).already_held(&pair());
        for event in [realtime(), trade_at(300)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        assert_eq!(
            told(&mut events),
            (vec![], vec![realtime(), gap(), trade_at(300)])
        );
    }

    #[test]
    fn a_pair_held_already_that_its_link_held_before_is_owed_no_gap() {
        let (shared, mut events, second) = relinked();
        lock(&shared).accepted(&pair());
        for event in [realtime(), trade_at(300)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        assert_eq!(
            told(&mut events),
            (vec![], vec![realtime(), gap(), trade_at(300)])
        );

        let ended = state(Timestamp(1), SubscriptionState::Ended);
        second
            .unbounded_send(ended.clone())
            .expect("the stream is held");
        assert_eq!(told(&mut events), (vec![], vec![ended]));
        lock(&shared).fold.asked(&pair());
        assert_eq!(told(&mut events), (vec![], vec![down(DownCause::Refused)]));
        for event in [realtime(), trade_at(400)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        lock(&shared).already_held(&pair());
        assert_eq!(
            told(&mut events),
            (
                vec![],
                vec![
                    state(STAMP, SubscriptionState::Pending),
                    realtime(),
                    trade_at(400)
                ]
            ),
            "the subscription that was read goes on"
        );
    }

    #[test]
    fn data_read_before_the_answer_has_the_gap_before_it_and_the_state_after_the_answer() {
        let (shared, mut events, second) = relinked();
        for event in [realtime(), trade_at(300), trade_at(301)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        assert_eq!(
            told(&mut events),
            (vec![], vec![gap(), trade_at(300), trade_at(301)]),
            "the pair reads Down Refused until the answer"
        );
        assert_eq!(
            lock(&shared).resume_point(&pair()),
            Some(Timestamp(100)),
            "no answer says the daemon created the subscription for the spec"
        );

        lock(&shared).accepted(&pair());
        second
            .unbounded_send(trade_at(302))
            .expect("the stream is held");
        assert_eq!(
            told(&mut events),
            (vec![], vec![added_realtime(), trade_at(302)]),
            "one gap for the subscription"
        );
        assert_eq!(lock(&shared).resume_point(&pair()), Some(Timestamp(302)));
    }

    #[test]
    fn data_of_a_subscription_that_joined_is_given_and_moves_no_resume_point() {
        let (shared, mut events, second) = relinked();
        lock(&shared).joined(&pair());
        for event in [realtime(), trade_at(900)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        assert_eq!(
            told(&mut events),
            (vec![], vec![realtime(), gap(), trade_at(900)]),
            "held and given as an accepted pair is, with its gap"
        );
        assert_eq!(
            lock(&shared).resume_point(&pair()),
            Some(Timestamp(100)),
            "a joined session serves no history of the spec's own"
        );
    }

    #[test]
    fn a_data_event_whose_gap_was_told_is_not_given_when_the_events_are_dropped() {
        let (shared, mut events, second) = relinked();
        for event in [realtime(), trade_at(300)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        let next = events.next().now_or_never().flatten();
        assert_eq!(next, Some(FeedEvent::Market(gap())));
        drop(events);
        assert_eq!(
            lock(&shared).resume_point(&pair()),
            Some(Timestamp(100)),
            "read, and given to nobody"
        );
    }

    #[test]
    fn a_state_the_feed_adds_goes_before_a_data_event_whose_gap_was_told() {
        let (shared, mut events, second) = relinked();
        for event in [realtime(), trade_at(300)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        let next = events.next().now_or_never().flatten();
        assert_eq!(next, Some(FeedEvent::Market(gap())));
        lock(&shared).accepted(&pair());
        assert_eq!(
            told(&mut events),
            (vec![], vec![added_realtime(), trade_at(300)]),
            "the answer came between the gap and the event"
        );
    }

    #[test]
    fn a_replaced_specs_data_is_not_the_new_specs() {
        let (shared, mut events, second) = relinked();
        lock(&shared).unanswer(&pair());
        assert_eq!(lock(&shared).resume_point(&pair()), None);
        for event in [realtime(), trade_at(300)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        assert_eq!(told(&mut events), (vec![], vec![trade_at(300)]), "no gap");
    }

    #[test]
    fn an_event_read_with_the_consumers_stream_dropped_moves_no_resume_point() {
        let (shared, events, second) = relinked();
        drop(events);
        let mut unread = lock(&shared).take_unread().expect("the newest stream");
        for event in [trade_at(300), state(Timestamp(1), SubscriptionState::Ended)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        lock(&shared).accepted(&pair());
        while let Some(Some(event)) = unread.next().now_or_never() {
            assert_eq!(lock(&shared).read(event), None, "given to nobody");
        }
        assert_eq!(lock(&shared).resume_point(&pair()), Some(Timestamp(100)));
        assert_eq!(lock(&shared).take_ended(), [pair()].into(), "noted");
    }

    #[test]
    fn a_forgotten_pair_has_no_resume_point() {
        let (shared, _events, _second) = relinked();
        lock(&shared).forget(&pair());
        lock(&shared).fold.want(pair());
        assert_eq!(lock(&shared).resume_point(&pair()), None);
    }

    #[test]
    fn an_event_held_behind_its_links_up_is_given_when_it_is_yielded() {
        let (shared, mut events) = feed();
        let (push, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        lock(&shared).fold.first_held(&pair());
        lock(&shared).accepted(&pair());
        for event in [realtime(), trade_at(100)] {
            push.unbounded_send(event).expect("the stream is held");
        }
        lock(&shared).link_ended(1);
        let next = events.next().now_or_never().flatten();
        assert_eq!(next, Some(FeedEvent::Link(up(1))), "the trade is held back");
        assert_eq!(
            lock(&shared).resume_point(&pair()),
            None,
            "the trade was not yielded yet"
        );
        let next = events.next().now_or_never().flatten();
        assert_eq!(next, Some(FeedEvent::Market(trade_at(100))));
        assert_eq!(lock(&shared).resume_point(&pair()), Some(Timestamp(100)));
    }

    #[test]
    fn an_event_held_behind_its_links_up_is_not_given_when_the_events_are_dropped() {
        let (shared, mut events) = feed();
        let (push, pushed) = mpsc::unbounded();
        lock(&shared).link_up(1, Box::new(pushed), up(1));
        lock(&shared).fold.first_held(&pair());
        lock(&shared).accepted(&pair());
        push.unbounded_send(trade_at(100))
            .expect("the stream is held");
        lock(&shared).link_ended(1);
        let next = events.next().now_or_never().flatten();
        assert_eq!(next, Some(FeedEvent::Link(up(1))));
        drop(events);
        assert_eq!(
            lock(&shared).resume_point(&pair()),
            None,
            "read, and given to nobody"
        );
    }

    #[test]
    fn an_event_whose_gap_was_told_is_given_once_when_its_link_ends_before_it() {
        let (shared, mut events, second) = relinked();
        for event in [realtime(), trade_at(300)] {
            second.unbounded_send(event).expect("the stream is held");
        }
        let next = events.next().now_or_never().flatten();
        assert_eq!(next, Some(FeedEvent::Market(gap())));

        // Link 2 ends and link 3 holds the pair before the consumer polls.
        lock(&shared).link_ended(2);
        drop(second);
        let (third, pushed) = mpsc::unbounded();
        lock(&shared).link_up(3, Box::new(pushed), up(3));
        lock(&shared).accepted(&pair());
        for event in [realtime(), trade_at(400)] {
            third.unbounded_send(event).expect("the stream is held");
        }
        assert_eq!(
            told(&mut events),
            (
                vec![up(3)],
                vec![trade_at(300), realtime(), gap(), trade_at(400)]
            ),
            "the held event once, with no second gap of link 2, then link 3's own"
        );
        assert_eq!(lock(&shared).resume_point(&pair()), Some(Timestamp(400)));
    }
}
