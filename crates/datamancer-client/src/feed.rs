//! A feed: what a consumer wants subscribed, kept so on one link to the
//! daemon and the next.
//!
//! [`Feed::open`] takes a [`Connect`] and starts one task that owns the link:
//! it connects, subscribes what is wanted, watches the link, and connects and
//! subscribes again when the link is lost or stays silent too long. The
//! [`Feed`] is a cloneable handle on that task, and [`FeedEvents`] is what
//! the feed tells. Only the feed changes what its link's session holds.
//!
//! # What is wanted
//!
//! - [`Feed::subscribe`] wants a spec for its pair, with or without a link,
//!   and [`Feed::unsubscribe`] is the only thing that stops a pair being
//!   wanted. A second spec for a pair takes the place of the first: the feed
//!   unsubscribes the one the daemon holds, then subscribes the other.
//! - At most one request per pair is in flight. An unsubscribe waits for the
//!   answer to a subscribe of its pair that is in flight.
//! - Every link starts with nothing held, so on each link the feed subscribes
//!   each wanted pair again. [Across a link](self#across-a-link) says with
//!   which spec, and what the consumer is told of the join.
//! - A pair whose stream the daemon ends while it holds the pair is
//!   subscribed again after the pair's backoff. The feed learns of that
//!   `Ended` where the link's events are read. While [`FeedEvents`] is held
//!   that is there: a feed whose events are held and not polled does not
//!   subscribe an ended pair again until they are. Once it is dropped, the
//!   feed's task reads each link's stream itself.
//! - A link's stream does not say which subscription of a pair a state is
//!   of. The `Ended` the daemon tells for a subscription the feed itself
//!   unsubscribed, a replaced spec's say, may be read for a pair that is
//!   wanted again: it is given like any state, and the states of the
//!   subscription that took its place follow it. The feed asks again after
//!   every `Ended` it reads for a pair it holds, so it may ask for a pair
//!   the daemon still holds: the daemon answers
//!   [`AlreadySo`](crate::codes::Verdict::AlreadySo), the pair reads the
//!   daemon's latest state, and the answer told for the spec stands. The
//!   feed asks once too often before it leaves an ended pair unsubscribed.
//! - Each [`subscribe`](Feed::subscribe) returns an [`Answer`], which need
//!   not be awaited. It resolves with the daemon's first answer for the spec,
//!   or as [`Withdrawn`](NoAnswer::Withdrawn) when the spec is replaced, its
//!   pair is unsubscribed or the feed closes before there is one.
//! - An answer is `Ok` exactly when the daemon holds the pair, and says how
//!   as a [`Held`]. `Err` always means the pair is not subscribed.
//!
//! # What each verdict does
//!
//! A subscribe's answer is acted on by the daemon's
//! [`Verdict`](crate::codes::Verdict) alone:
//!
//! | The answer | What the feed does | The answer told | The pair reads |
//! |---|---|---|---|
//! | accepted | holds the pair | `Ok(`[`Held::Opened`]`)` | what the daemon sends |
//! | refused, [`AlreadySo`](crate::codes::Verdict::AlreadySo) | holds the pair: the session has it | `Ok(`[`Held::Already`]`)`, or the `Ok` answer the spec was told before | what the daemon sends |
//! | refused, [`Later`](crate::codes::Verdict::Later), and the daemon does not hold the pair | asks again on the pair's backoff, while the pair is wanted | `Err` of the refusal | `Down { cause: Refused }` |
//! | refused, [`Later`](crate::codes::Verdict::Later), and the daemon may hold the pair | asks again on the pair's backoff: the refusal is no answer | none | `Down { cause: Refused }` until the answer, the daemon's states recorded |
//! | refused, [`Refused`](crate::codes::Verdict::Refused), and the daemon does not hold the pair | asks again on the next link, when the spec is subscribed again, and after the pair's provider changes state in health: no sooner than the pair's backoff after the refusal | `Err` of the refusal | `Down { cause: Refused }` |
//! | refused, [`Refused`](crate::codes::Verdict::Refused), and the daemon may hold the pair | unsubscribes the pair, asking again on the pair's backoff until that is answered, then does as the row above | `Err` of the refusal, once the unsubscribe is answered | `Down { cause: Refused }` |
//! | refused, [`Relink`](crate::codes::Verdict::Relink) | closes the link and, after the next step of the link's backoff, connects again; the refusal is the `cause` of the [`LinkState::Waiting`] told meanwhile, and is no answer | none | `Down { cause: Link }` |
//! | none: the request timed out, or failed in transport | asks again on the pair's backoff | none | `Down { cause: Refused }` |
//! | none: the link ended | asks again on the next link | none | `Down { cause: Link }` |
//!
//! A daemon that is busy refuses any request `Later`, which says nothing of
//! what its session holds. The daemon may hold a pair from a subscribe of it
//! left without an answer, or an `Ended` read for it while it was held, until
//! an answer says what the session holds. A `Later` refusal meanwhile is
//! told to nobody and changes nothing the pair reads, as a request that
//! timed out does not: `Err` is told only for a pair the feed knows is not
//! held. A `Refused` refusal meanwhile is told only once the feed knows so:
//! it unsubscribes the pair first, and the answer to that says the daemon
//! held the pair and let it go, or did not hold it. A spec that takes the
//! wanted one's place before then, or an unsubscribe of the pair, leaves
//! the refusal told to nobody.
//!
//! Each answer told is a [`FeedEvent::Subscription`] when it differs from
//! the last told for the spec, and resolves the spec's waiting [`Answer`]s.
//! An `AlreadySo` for a spec whose last answer told is `Ok` answers an ask
//! the feed made again of its own accord, after an `Ended` or a request
//! left without an answer: that answer stands, and no event is told. A
//! pair's backoff is [`FeedPolicy`]'s, and starts over
//! when its subscribe is accepted.
//!
//! A pair refused `Refused` takes a step of its backoff as any retry does,
//! and time alone brings no ask. The ask a change of its provider's state
//! brings is sent no sooner than that step after the refusal: a change seen
//! during the wait does not shorten it and is not lost, and the pair is asked
//! once when the wait is over. Each further refusal doubles the wait, up to
//! [`FeedPolicy::backoff_cap`]. The feed's own ask can move the provider's
//! state, as a provider with nothing else asked of it connects for the open
//! and goes idle when it is refused: a pair refused for good is so asked at
//! most once per `backoff_cap`, and a pair whose provider was put right is
//! asked within the pair's wait, 500 ms after a first refusal by default.
//!
//! An unsubscribe the daemon refuses
//! `AlreadySo` or `Refused` is done with; one refused `Later`, or left
//! without an answer, is asked again on the backoff, and `Relink` replaces
//! the link.
//!
//! # The link's life
//!
//! - Each connect is told as [`LinkState::Connecting`], and a link as
//!   [`LinkState::Up`] with its `epoch`, which counts the feed's links
//!   from 1.
//! - A connect that fails and [can be retried](crate::ConnectError::retry) is
//!   told as [`LinkState::Waiting`] and made again after the wait. The waits
//!   follow [`FeedPolicy`]'s backoff, which starts over when a link that came
//!   up ends for any reason but a `Relink` verdict. One that cannot be
//!   retried is told as [`LinkState::Failed`], and nothing is tried until
//!   [`Feed::retry`].
//! - The link is down only on evidence about the link, from its
//!   [`LinkWatch`](crate::LinkWatch). A link that ends is followed by a
//!   connect at once. One that reads
//!   [`Unresponsive`](crate::LinkStatus::Unresponsive) is told as `Up` with
//!   `responsive: false`; past [`FeedPolicy::unresponsive_limit`] the feed
//!   closes it and connects again. A link with no heartbeat is never
//!   unresponsive.
//! - The `attempt` given to [`Connect::connect`] counts the feed's connects
//!   from 1 and never repeats, so a `Connect` that names its client by it
//!   gives every link a name of its own. The `attempt` in a [`LinkState`]
//!   counts the tries since a link was last up; a link ended for a `Relink`
//!   verdict counts as the first.
//!
//! # Across a link
//!
//! A link's session starts with nothing held, so a pair the feed subscribes
//! on a new link is a new subscription: its `seq` starts over, and what lies
//! between the data the consumer has and the new subscription's is not
//! known. This section is the contract for what the feed sends and tells
//! then. It says what a consumer can see and rely on; how the feed reckons
//! which data is a spec's is its own, and errs one way throughout: a backfill
//! may repeat data and never skips any, and a gap may be spare and is never
//! left out.
//!
//! ## The spec that is sent
//!
//! - When a link comes up the feed settles, for each wanted pair, the spec
//!   it sends on that link. Every subscribe of the pair on the link sends that
//!   spec: the first, one asked again after a request left without an
//!   answer, and one asked again after an `Ended`.
//! - A spec with no backfill is sent as it was given on every link.
//! - A spec that asks for a backfill is sent with a start that lies between
//!   the spec's own start and 1 ns after the `source_ts` of the last data
//!   event [`FeedEvents`] gave for the pair, as that stands when the link
//!   comes up; never later. It is 1 ns after the last data event given that
//!   the feed knows to be of a subscription the daemon created for the spec
//!   it sent, the answer [`Subscribed::Created`] with the scope asked for,
//!   and the spec's own start when there is none. Data the feed cannot know
//!   to be so leaves the start where it was: data of a subscription answered
//!   [`Subscribed::Joined`], which takes a session another subscriber opened
//!   and gets no backfill of its own, data read before the subscribe's answer
//!   is known, and data that may be of a subscription opened for the pair
//!   before the spec was wanted.
//! - Taking a backfill up so skips nothing the daemon serves whose
//!   `source_ts` is later than that of the last data event given, and can
//!   repeat data: the feed filters nothing. The daemon replays from the start
//!   it is sent, that start included, so a data event that shares the
//!   `source_ts` of the last one given, and was not given, is not replayed:
//!   bars sent again for a period in progress carry one `source_ts`, and are
//!   the common case. Events of the last link's tail that the consumer reads
//!   after the new link came up are given, and the backfill gives them again.
//!   A pair subscribed again on the same link, after an `Ended`, is sent the
//!   spec settled for that link, so its backfill starts where the link's
//!   first did and gives again what the link gave since.
//! - Given means yielded by [`FeedEvents`]. An event the feed reads and
//!   discards, with its `FeedEvents` dropped, is not given: a feed whose
//!   events are dropped, or held and not polled, takes a backfill up from the
//!   same point on every link.
//! - Unsubscribing a pair, or wanting another spec for it, forgets the pair's
//!   data: the next spec is sent as it was given.
//! - A [`Gap`](datamancer_core::ControlKind::Gap) the daemon tells inside a
//!   backfill, for a fetch that failed or events it dropped, leaves a hole
//!   the backfill goes on after. A backfill taken up on a later link starts
//!   after the data that followed the hole and does not go back for what
//!   that `Gap` spans; the consumer was given the `Gap`.
//! - A backfill the daemon held before and refuses as
//!   [`backfill_too_old`](crate::codes::Code::BackfillTooOld) or
//!   [`backfill_not_in_past`](crate::codes::Code::BackfillNotInPast) is asked
//!   at once as a live subscription with no seed, which is what the pair is
//!   sent for the rest of that link. The refusal is no answer: no `Err` is
//!   told and no step of the backoff is taken. The next link tries the
//!   backfill again. These are the only codes the feed reads by name, and
//!   for a spec the daemon never held they are a refusal like any other,
//!   told as `Err`.
//! - What the daemon opened is told. An accepted subscribe's
//!   [`Held::Opened`] carries the scope the daemon opened and whether it
//!   created the subscription or joined one, so the answer of a backfill
//!   taken up, or of the live subscription in its place, differs from the
//!   one told before and is told as a [`FeedEvent::Subscription`]. An
//!   [`Answer`] that has resolved is not resolved again.
//! - The spec so sent is not a spec the consumer wants. A
//!   [`subscribe`](Feed::subscribe) of a spec that equals it wants another
//!   spec: its [`Answer`] resolves [`Held::Already`] when the daemon is
//!   known to hold the pair with the spec sent, and otherwise with what a
//!   new subscription of the spec as given opened.
//!
//! ## The gap
//!
//! - When the feed opens a subscription for a pair that was given data, it
//!   tells one [`Gap`](datamancer_core::ControlKind::Gap) for the pair, with
//!   `span: None` and the feed's wall clock as its
//!   [`at`](datamancer_core::Control::at): the span of the loss is not
//!   known. A pair given no data is told none.
//! - A pair was given data when [`FeedEvents`] yielded a data event of the
//!   pair since the feed sent a subscribe for the spec that is wanted,
//!   whether or not that subscribe's answer was known by then and whether or
//!   not the event moves the start of a later backfill.
//! - A subscription is opened when the daemon accepts a subscribe of the
//!   pair, on a new link or on the same one after an `Ended`, and when the
//!   feed learns the link's session holds a pair it had no answer for.
//! - The feed tells a gap too many before it tells one too few. A link's
//!   stream does not say which subscription an event or an `Ended` is of, so
//!   where the feed cannot tell whether a subscription was opened, or whose
//!   the data a pair was given is, it tells the gap, which is then spare:
//!   after a subscribe that was left without an answer, and on the link a
//!   spec took another's place on, when data of the pair was read between
//!   the new spec's subscribe and its answer.
//! - The gap is told with the first thing of the subscription that
//!   `FeedEvents` gives: straight after the pair's state, when a state of
//!   the subscription is given first, and straight before a data event of
//!   the pair that is read from the link before any such state is given.
//!   What the feed tells of its own (the link, an answer, a provider) is not
//!   ordered against a gap.
//! - For a pair first held on a link, the gap so goes before all of the
//!   subscription's data. When the subscribe's answer is known before the
//!   pair's data is read, the consumer reads the pair's state, the gap, then
//!   the data. When data is read first, the pair still reads
//!   `Down { cause: Refused }`, as the table on [`FeedEvent::Market`] says
//!   of a pair with no answer: the consumer reads the gap, the data, and the
//!   pair's state once the answer is known.
//! - For a pair subscribed again on its link after an `Ended`, the
//!   subscription is known only by its answer: data of it that is read
//!   before the answer is given with no gap before it, and the pair's state
//!   and the gap follow when the answer is known.
//! - The gap is told while its link is the one being read. When a link ends
//!   with nothing of a subscription given, that subscription's gap is not
//!   told: the events a link still holds after its end are given with no
//!   gap of the feed's before them, and the subscription the next link
//!   opens tells its own.
//! - A `Gap` the daemon sends is forwarded as it is. Neither kind says a
//!   pair's `seq` goes on: `seq` holds within one subscription, and
//!   [`LinkState::Up::epoch`](LinkState::Up) says which link an event is of.
//!
//! # What is told
//!
//! A [`FeedEvent`], of four kinds:
//!
//! - [`Market`](FeedEvent::Market): the link's own events, read from the
//!   link's stream as [`FeedEvents`] is polled and never copied or queued by
//!   the feed, with each wanted pair's state folded by the table there and
//!   the [gap](self#the-gap) of each subscription the feed opens for a pair
//!   that was given data. A feed whose `FeedEvents` is dropped reads and
//!   discards them.
//! - [`Subscription`](FeedEvent::Subscription): the daemon's answer for a
//!   pair's spec.
//! - [`Provider`](FeedEvent::Provider): a provider's health, from the health
//!   stream the feed asks each link for. A failed ask, or a stream that ends
//!   with its link still up, is asked again on the backoff and changes no
//!   pair and no link.
//! - [`Link`](FeedEvent::Link): the link's [state](LinkState).
//!
//! All but the link's own events are latest values, not a queue: one link
//! state, one answer per pair, one health per provider and one state per
//! pair. A value not read before a newer one replaces it is never told,
//! with one exception: a link's events are told only after an `Up` of that
//! link, so the `Up` of a link that ended before its events were read is
//! told before the first of them.
//! [`FeedEvents`] says in what order they come and when the stream ends.
//!
//! # Lookups and the admin value
//!
//! [`Feed::lookup`] and [`Feed::admin`] give what the link that is up at
//! that moment offers, and [`Unlinked`] when none is. Both are taken per use:
//! a value belongs to its link, fails once that link has ended, and held
//! longer can keep an ended link's session open. The feed itself lets go of
//! a link's client and admin value when the link is over.

mod events;
#[cfg(test)]
mod fake;
mod fold;
mod lookup;
mod policy;
mod task;
mod wanted;

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use datamancer_core::{MarketEvent, ProviderHealth, Subscribed, SubscriptionRef, Timestamp};
use tokio::sync::{mpsc, oneshot, watch};

use crate::codes::Refusal;
use crate::connect::{Connect, ConnectCause};
use crate::spec::SubscriptionSpec;

pub use events::FeedEvents;
pub use lookup::Lookup;
pub use policy::FeedPolicy;

/// A handle on a feed: the pairs a consumer wants subscribed, kept so on one
/// link to the daemon, which is obtained with a [`Connect`] and obtained
/// again whenever it is lost.
///
/// It is not a provider's `feed` setting, which picks the market data source
/// a provider reads.
///
/// # The contract
///
/// The [module](self) states it whole. In short:
///
/// - [`subscribe`](Self::subscribe) and [`unsubscribe`](Self::unsubscribe)
///   say what is wanted, at any time, and return at once. The feed makes the
///   requests, one in flight per pair, and makes them again as the daemon's
///   [verdict](self#what-each-verdict-does) says.
/// - After a link is lost or replaced the feed subscribes each wanted pair
///   again on the next: a backfill is taken up 1 ns after the last data
///   event given for the pair, which skips nothing later than that event
///   and replays no other event that shares its `source_ts`, and a pair
///   that was given data is told a `Gap` with no span, as
///   [the module](self#across-a-link) says.
/// - Each pair reads one state, [folded](FeedEvent::Market) from the link,
///   the pair's acceptance and what the daemon sends.
/// - The feed works whether or not its [`FeedEvents`] is polled, with one
///   exception: while it is held, the link's stream is read only there, so
///   a pair the daemon ends is subscribed again only once the `Ended` is
///   read there, and a link's stream that is not polled stays unread. Poll
///   it, or drop it: once it is dropped the feed reads each link's stream
///   itself, discards what it reads, and subscribes an ended pair again.
/// - [`lookup`](Self::lookup) and [`admin`](Self::admin) answer from the
///   link that is up when they are called, and are taken per use.
/// - Nothing handed out can subscribe, unsubscribe or close the link's
///   session: only the feed does.
///
/// A clone is another handle on the same feed. The feed lives until
/// [`close`](Self::close), or until its last handle is dropped, which ends it
/// the same way without waiting for it. Either way every [`Answer`] still
/// waiting resolves [`Withdrawn`](NoAnswer::Withdrawn), and a later
/// `subscribe` does too.
///
/// # Examples
///
/// ```no_run
/// use datamancer_client::feed::{Feed, FeedEvent, FeedPolicy, Held, LinkState};
/// use datamancer_client::spec::SubscriptionSpec;
/// use datamancer_client::{Attach, Client};
/// use futures::StreamExt as _;
///
/// async fn watch<C>(
///     config_for: impl FnMut(u32) -> C::Config + Send + 'static,
///     spec: SubscriptionSpec,
/// ) where
///     C: Client,
///     C::Config: Send + 'static,
///     C::Error: Into<datamancer_client::ConnectError>,
/// {
///     // One config per connect, its client named by the count it is given:
///     // the daemon refuses a name a session still holds, and a feed's counts
///     // never repeat.
///     let (feed, mut events) = Feed::open(Attach::<C>::with(config_for), FeedPolicy::default());
///     // Wanted from here on, whatever becomes of the link. The answer is
///     // told as an event too, so the value returned is dropped.
///     drop(feed.subscribe(spec));
///     while let Some(event) = events.next().await {
///         match event {
///             FeedEvent::Link(LinkState::Up { epoch, .. }) => println!("link {epoch} is up"),
///             FeedEvent::Link(LinkState::Failed { cause }) => {
///                 println!("no link: {cause}");
///                 break;
///             }
///             // `Ok` is a pair the daemon holds, `Err` one it does not.
///             FeedEvent::Subscription { pair, answer } => match answer {
///                 Ok(Held::Opened(opened)) => println!("{pair:?}: opened, {opened:?}"),
///                 Ok(Held::Already) => println!("{pair:?}: held already"),
///                 Err(refusal) => println!("{pair:?}: not subscribed, {refusal}"),
///             },
///             FeedEvent::Market(event) => println!("{event:?}"),
///             _ => {}
///         }
///     }
///     feed.close().await;
/// }
/// ```
pub struct Feed<K: Connect> {
    commands: mpsc::UnboundedSender<task::Command>,
    /// Whether the feed's task has ended.
    ended: watch::Receiver<bool>,
    /// The current link's client and admin value, while a link is up.
    offered: Arc<task::Offered<K::Client, K::Admin>>,
}

impl<K: Connect> Feed<K> {
    /// Open a feed over `connect`: start its task, which connects at once.
    ///
    /// # Arguments
    ///
    /// * `connect` - how each link is obtained. Its `attempt` argument counts
    ///   this feed's connects from 1 and never repeats.
    ///   A connect that gives every link's client one name, as
    ///   [`Attach::new`](crate::Attach::new) does, is refused while the
    ///   daemon still holds the last link's session, and the feed waits its
    ///   backoff; [`Attach::with`](crate::Attach::with) names each from the
    ///   count.
    /// * `policy` - the feed's timing.
    ///
    /// # Panics
    ///
    /// When called outside a tokio runtime: the feed's task is spawned on the
    /// runtime this is called in.
    #[must_use]
    pub fn open(connect: K, policy: FeedPolicy) -> (Self, FeedEvents) {
        let (commands, asked) = mpsc::unbounded_channel();
        let (ended_by_task, ended) = watch::channel(false);
        let shared = events::Slots::new(fold::Fold::new(wall_clock));
        let events = FeedEvents::new(events::Shared::clone(&shared));
        let offered = task::Offered::new();
        tokio::spawn(task::run(
            connect,
            policy,
            asked,
            shared,
            Arc::clone(&offered),
            ended_by_task,
        ));
        let feed = Self {
            commands,
            ended,
            offered,
        };
        (feed, events)
    }

    /// Connect at once, where the feed waits to: after a connect that failed
    /// for good ([`LinkState::Failed`]), and in place of the rest of a wait
    /// ([`LinkState::Waiting`]). It does nothing while a connect is in flight
    /// or a link is up, nor once the feed has ended.
    pub fn retry(&self) {
        let _ = self.commands.send(task::Command::Retry);
    }

    /// Want `spec` for its pair, in place of any other spec for that pair:
    /// the feed subscribes it on its link, and again on every link that
    /// follows, until the pair is [unsubscribed](Self::unsubscribe).
    ///
    /// It returns at once, with or without a link. The [`Answer`] resolves
    /// with the daemon's first answer for `spec`, and need not be awaited:
    /// the same answer is told as a [`FeedEvent::Subscription`]. `Ok` is a
    /// pair the daemon holds, as a [`Held`] says; `Err` is a pair that is not
    /// subscribed.
    ///
    /// # Arguments
    ///
    /// * `spec` - what to subscribe. The daemon is given it as it is, but for
    ///   where a backfill starts on a later link, which is where the pair's
    ///   data stopped: see [the module](self#the-spec-that-is-sent).
    #[expect(
        clippy::must_use_candidate,
        reason = "the answer need not be awaited: it is told as an event too"
    )]
    pub fn subscribe(&self, spec: SubscriptionSpec) -> Answer {
        let (answer, resolved) = oneshot::channel();
        // A feed that has ended drops the command, and with it `answer`,
        // which resolves the call as withdrawn.
        let _ = self
            .commands
            .send(task::Command::Subscribe { spec, answer });
        Answer { resolved }
    }

    /// Stop wanting `pair`: the feed unsubscribes it if the daemon holds it,
    /// after the answer to a subscribe of it still in flight, and asks for
    /// it on no later link. The pair's state is folded no further, and every
    /// [`Answer`] still waiting for it resolves
    /// [`Withdrawn`](NoAnswer::Withdrawn).
    ///
    /// It does nothing for a pair the feed does not want, nor once the feed
    /// has ended.
    ///
    /// # Arguments
    ///
    /// * `pair` - the pair to let go.
    pub fn unsubscribe(&self, pair: &SubscriptionRef) {
        let _ = self.commands.send(task::Command::Unsubscribe(pair.clone()));
    }

    /// The current link's lookups: its queries, catalog, capabilities and
    /// snapshot. Take one for each use: a [`Lookup`] belongs to the link that
    /// was up when it was taken, and answers
    /// [`ClientError::Ended`](crate::ClientError::Ended) once that link has.
    ///
    /// # Errors
    ///
    /// [`Unlinked`] when no link is up: before the first, between two, and
    /// once the feed has ended. A link that is
    /// [`Unresponsive`](crate::LinkStatus::Unresponsive) is still up.
    pub fn lookup(&self) -> Result<Lookup<K::Client>, Unlinked> {
        self.offered.client().map(Lookup::new).ok_or(Unlinked)
    }

    /// What the current link's [`Connect`] added to it: a clone of its
    /// [`Link::admin`](crate::Link::admin). Take it for each use, and drop it
    /// after: it is valid while its link is, and a held one can keep an ended
    /// link's session open.
    ///
    /// # Errors
    ///
    /// [`Unlinked`] when no link is up, as for [`lookup`](Self::lookup).
    pub fn admin(&self) -> Result<K::Admin, Unlinked> {
        self.offered.admin().ok_or(Unlinked)
    }

    /// End the feed, and return once it has ended: its task has stopped, the
    /// connect it had in flight is dropped, and the client of the link it had
    /// up is [closed](crate::Client::close). [`FeedEvents`] then yields what
    /// that link's stream still holds, and ends.
    ///
    /// It ends the feed for every handle. A second call returns once the
    /// first has.
    pub async fn close(&self) {
        let _ = self.commands.send(task::Command::Close);
        let mut ended = self.ended.clone();
        // An error says the task is gone, which is the same answer.
        let _ = ended.wait_for(|ended| *ended).await;
    }
}

impl<K: Connect> Clone for Feed<K> {
    fn clone(&self) -> Self {
        Self {
            commands: self.commands.clone(),
            ended: self.ended.clone(),
            offered: Arc::clone(&self.offered),
        }
    }
}

impl<K: Connect> fmt::Debug for Feed<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Feed")
            .field("ended", &*self.ended.borrow())
            .finish_non_exhaustive()
    }
}

/// The daemon's first answer for one [`Feed::subscribe`] call.
///
/// It need not be awaited or kept: dropping it changes nothing about what
/// the feed wants.
///
/// It resolves once, with:
///
/// - `Ok` when the daemon holds the pair for the spec, on whichever link it
///   comes to: [`Held::Opened`] with what the subscribe opened when the
///   daemon accepts it, and [`Held::Already`] when the daemon answers that
///   its session held the pair, as it does when a request that timed out
///   took effect. A request that timed out and a link that was lost are no
///   answer: the feed asks again and this goes on waiting.
/// - [`NoAnswer::Refused`] when the daemon refuses the spec and does not
///   hold the pair: the refusal's verdict is
///   [`Later`](crate::codes::Verdict::Later) or
///   [`Refused`](crate::codes::Verdict::Refused). A `Refused` refusal of a
///   pair the daemon may hold resolves this once the feed has unsubscribed
///   the pair. A refusal whose verdict is
///   [`Relink`](crate::codes::Verdict::Relink) is no answer: the feed
///   replaces its link and asks again, and this goes on waiting. Nor is a
///   `Later` refusal of a pair the daemon may hold, from a request that
///   timed out or an `Ended` read for the pair: the feed asks again on the
///   pair's backoff.
/// - [`NoAnswer::Withdrawn`] when the spec stops being wanted before the
///   daemon answers it: another spec is subscribed for its pair, the pair is
///   unsubscribed, or the feed is closed or was closed already.
///
/// `Err` always means the pair is not subscribed.
///
/// It is the first answer alone: what the daemon opens for the spec on a
/// later link, a backfill [taken up](self#the-spec-that-is-sent) where the
/// pair's data stopped say, is told as a [`FeedEvent::Subscription`] and
/// resolves nothing.
///
/// A call for a spec the daemon already holds for the feed resolves with the
/// answer that spec was told. That answer is not replaced by a later
/// [`Held::Already`]: when the feed asks again of its own accord for a spec
/// it told an `Ok` answer for, and the daemon answers that its session holds
/// the pair, the answer told stands.
#[derive(Debug)]
pub struct Answer {
    resolved: oneshot::Receiver<Result<Held, NoAnswer>>,
}

impl Future for Answer {
    type Output = Result<Held, NoAnswer>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // A sender dropped unused is a feed that ended before the daemon
        // answered.
        Pin::new(&mut self.resolved)
            .poll(cx)
            .map(|resolved| resolved.unwrap_or(Err(NoAnswer::Withdrawn)))
    }
}

/// The wall clock, as a state the feed adds is stamped.
fn wall_clock() -> Timestamp {
    let since_epoch = SystemTime::now().duration_since(UNIX_EPOCH);
    let nanos = since_epoch.map_or(0, |elapsed| elapsed.as_nanos());
    Timestamp(i64::try_from(nanos).unwrap_or(i64::MAX))
}

/// One thing a feed tells its consumer.
///
/// [`Market`](Self::Market) carries the link's own events, each in its order
/// on the link, with the wanted pairs' states folded. The other three are
/// what the feed says of its own, and each is a latest value: the link's
/// state, one answer per pair and one health per provider. A value that is
/// not read before a newer one takes its place is never told, so a consumer
/// that reads slowly is told how things stand, not how they came to.
#[derive(Debug, Clone, PartialEq)]
pub enum FeedEvent {
    /// A data event or a control from the link, or one of the two kinds the
    /// feed adds: a pair's state, and the gap of a subscription it opens for
    /// a pair that was given data.
    ///
    /// A consumer holds the last
    /// [`SubscriptionState`](datamancer_core::SubscriptionState) it is given
    /// for each pair, and that is complete: for a pair the feed wants, the
    /// feed decides which states are given, by this precedence.
    ///
    /// | Condition | The pair reads | States the daemon sends for the pair |
    /// |---|---|---|
    /// | The link is down, or [`Unresponsive`](crate::LinkStatus::Unresponsive) | `Down { cause: Link }` | recorded unless the pair was refused, not forwarded; the latest is given when the link recovers and the pair is accepted |
    /// | The pair's subscribe has no answer on this link yet | `Down { cause: Refused }` | recorded, not forwarded; the latest is given when the subscribe is accepted |
    /// | The daemon refused the pair's subscribe on this link and does not hold the pair | `Down { cause: Refused }`, with the reason in [`Subscription`](Self::Subscription) | dropped |
    /// | Accepted on this link | whatever the daemon sends | forwarded |
    ///
    /// - A pair's state is given only when what the pair reads changes. A
    ///   state the feed adds carries the feed's wall clock as its
    ///   [`at`](datamancer_core::Control::at).
    /// - Data events, [`Gap`](datamancer_core::ControlKind::Gap)s and
    ///   [`SessionClosing`](datamancer_core::ControlKind::SessionClosing) are
    ///   always forwarded, as they are.
    /// - The feed adds a `Gap` with `span: None`, stamped like a state it
    ///   adds, once for each subscription it opens for a wanted pair that
    ///   was given data: on a new link, and on the same link after an
    ///   `Ended`, where one more is told when the feed cannot tell whether
    ///   a subscribe left without an answer opened one. It goes before the
    ///   subscription's first data on a link the pair is first held on, with
    ///   at most the pair's state between, and straight after the pair's
    ///   state when one is given before that data is read.
    ///   [Across a link](self#the-gap) is the whole rule.
    /// - The link is down only on evidence about the link: its end, or its
    ///   missed beats.
    /// - A pair the feed does not want is not folded: what the link still
    ///   sends for it, the `Ended` of an unsubscribe say, is forwarded as it
    ///   is, and the feed adds no state for it.
    /// - A pair the feed holds and asks for again reads
    ///   `Down { cause: Refused }` until the answer. Answered
    ///   [`AlreadySo`](crate::codes::Verdict::AlreadySo), it reads the latest
    ///   state the daemon sent for it, before the ask or since. The session
    ///   holds no subscription that has ended, so when that latest state is
    ///   an `Ended` read before the ask the pair reads `Pending`, which the
    ///   feed adds, until the daemon's next state for it.
    /// - The `Ended` of a subscription the feed unsubscribed is given for a
    ///   pair that is wanted again, a replaced spec's pair say, when it is
    ///   read while the pair is accepted. The states of the subscription
    ///   that took its place follow it, and the feed asks for the pair
    ///   again, which the daemon answers `AlreadySo`.
    Market(MarketEvent),
    /// The daemon's answer for the pair's current spec, when it differs from
    /// the last answer told for that spec: the same answer on the next link
    /// is not told again. A backfill
    /// [taken up](self#the-spec-that-is-sent) on a later link is opened with
    /// another scope, so its answer differs and is told. It is the latest
    /// for its pair, and none is told for a pair once it is unsubscribed.
    ///
    /// `Ok` says the daemon holds the pair, and `Err` that the pair is not
    /// subscribed. The [verdict](crate::codes::Verdict) of a refusal says
    /// what the feed does about it, as the
    /// [module](self#what-each-verdict-does) lists. A refusal whose verdict
    /// is [`Relink`](crate::codes::Verdict::Relink) is not told here: the
    /// feed replaces the link, and the refusal is the `cause` of the
    /// [`LinkState::Waiting`] that follows. A spec told an `Ok` answer is
    /// told no [`Held::Already`] after it: the daemon's answer to an ask the
    /// feed makes again of its own accord leaves the answer told as it is.
    Subscription {
        /// The pair the answer is for.
        pair: SubscriptionRef,
        /// How the daemon holds the pair, or the refusal that leaves it not
        /// subscribed, whose verdict is
        /// [`Later`](crate::codes::Verdict::Later) or
        /// [`Refused`](crate::codes::Verdict::Refused).
        answer: Result<Held, Refusal>,
    },
    /// A provider's health, when it differs from the last told for that
    /// provider on the current link by more than
    /// [the times a repeat moves](ProviderHealth::same_but_for_times). It is
    /// the latest for its provider. Each link tells each provider's health
    /// afresh, and health not read before its link is replaced is not told.
    ///
    /// A provider whose [`state`](ProviderHealth::state) differs from the
    /// last the feed was told has its pairs that the daemon refused with
    /// verdict [`Refused`](crate::codes::Verdict::Refused) asked for again,
    /// each no sooner than its backoff after its refusal, as the
    /// [module](self#what-each-verdict-does) says.
    Provider(ProviderHealth),
    /// The link's state, when it changes.
    Link(LinkState),
}

/// Where a feed stands in obtaining and keeping its link to the daemon.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinkState {
    /// A connect is in flight.
    Connecting {
        /// Which try this is since a link was last up, or since the feed
        /// opened, counted from 1.
        attempt: u32,
    },
    /// A link is up.
    Up {
        /// Which link this is, counted from 1 over the feed's life. `seq` and
        /// the loss rule hold within one epoch: a pair's `seq` starts over on
        /// each link, and a pair that was given data is told a gap for the
        /// subscription the link opens, as [the module](self#the-gap) says.
        /// Every event of a link is told after an `Up` with the link's
        /// epoch, as [`FeedEvents`] says.
        epoch: u32,
        /// The daemon's version, as the link's client
        /// [gives it](crate::Client::daemon_version).
        daemon_version: String,
        /// `false` while the link is
        /// [`Unresponsive`](crate::LinkStatus::Unresponsive): every wanted
        /// pair then reads `Down { cause: Link }`.
        responsive: bool,
    },
    /// A connect failed in a way another attempt may get past, and the feed
    /// is waiting to make one. Or the daemon refused a request on a link
    /// with verdict [`Relink`](crate::codes::Verdict::Relink): the feed has
    /// ended that link and waits before it connects again, `attempt` is 1 and
    /// `cause` is [`ConnectCause::Refused`] with that refusal.
    Waiting {
        /// The try that failed, counted as in
        /// [`Connecting`](Self::Connecting).
        attempt: u32,
        /// How long the feed waits, from the failure, before it connects
        /// again.
        retry_in: Duration,
        /// Why the try failed.
        cause: ConnectCause,
    },
    /// A connect failed in a way no attempt gets past until something
    /// changes. The feed makes none until it is asked to retry.
    Failed {
        /// Why the try failed.
        cause: ConnectCause,
    },
}

/// No link to the daemon is up, so there is nothing to ask of one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("no link to the daemon is up")]
pub struct Unlinked;

/// How the daemon's session holds a pair after a subscribe of it.
///
/// Either way the pair is subscribed: an `Ok` answer to a subscribe is always
/// one of these, and an `Err` always says the pair is not subscribed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Held {
    /// The subscribe opened the pair, and this is what the daemon opened.
    Opened(Subscribed),
    /// The daemon's session held the pair when it was asked, so the subscribe
    /// opened nothing and there is no [`Subscribed`] to give. The daemon
    /// answers so with verdict
    /// [`AlreadySo`](crate::codes::Verdict::AlreadySo): a subscribe that
    /// timed out and took effect all the same is one way to it.
    Already,
}

/// Why a subscribe left its pair not subscribed.
///
/// A request that timed out and a link that was lost are neither: the feed
/// asks again, and the answer is the daemon's first.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum NoAnswer {
    /// The daemon refused the spec and does not hold the pair. Its
    /// [verdict](crate::codes::Refusal::verdict) says what the feed does
    /// next: [`Later`](crate::codes::Verdict::Later) is asked again while
    /// the pair is wanted, and [`Refused`](crate::codes::Verdict::Refused) is
    /// asked again on the next link and, no sooner than the pair's backoff
    /// after the refusal, when the pair's provider changes state. A refusal
    /// with any other verdict is never carried here:
    /// [`AlreadySo`](crate::codes::Verdict::AlreadySo) is the answer
    /// `Ok(`[`Held::Already`]`)`, and
    /// [`Relink`](crate::codes::Verdict::Relink) is no answer.
    #[error("{0}")]
    Refused(Refusal),
    /// The spec stopped being wanted before the daemon answered it: another
    /// spec took its place, its pair was unsubscribed, or the feed closed.
    #[error("the subscribe was withdrawn before the daemon answered it")]
    Withdrawn,
}

#[cfg(test)]
mod tests {
    use super::fake::ScriptedConnect;
    use super::{Feed, FeedEvents, Unlinked};

    #[test]
    fn a_feed_is_shared_between_threads_and_its_events_are_sent_to_one() {
        fn shared<T: Send + Sync + Clone + std::fmt::Debug>() {}
        fn sent<T: Send + Unpin + std::fmt::Debug>() {}
        shared::<Feed<ScriptedConnect>>();
        sent::<FeedEvents>();
    }

    #[test]
    fn unlinked_says_no_link_is_up() {
        assert_eq!(Unlinked.to_string(), "no link to the daemon is up");
    }
}
