//! The task that owns a feed's link.
//!
//! One task per feed obtains a link, keeps it and replaces it, and is the
//! only thing that asks anything of the link's client. It holds the
//! [`Wanted`] set and does what the set asks: it sends each request on the
//! link and reports its outcome back. It tells what it learns through the
//! [`Slots`](super::events::Slots) it shares with the feed's event stream,
//! and hands each link's own stream over there unread. Once that event
//! stream is dropped the task reads each link's stream itself, so that none
//! is left unread: it discards the events, and notes a pair the daemon ended
//! as the event stream did.
//!
//! Everything about one link lives in [`Life::keep`] for that link alone, as
//! a [`Kept`]: its watch, its limits, its wakes, its requests in flight and
//! its health stream. When the link is over they are dropped with it, and
//! what a request or a health ask comes to carries its link's number, so
//! nothing a link says after it was replaced reaches the wanted set or the
//! fold.

use std::collections::{BTreeMap, HashMap};
use std::future;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use datamancer_core::{HealthView, ProviderHealth, ProviderId, ProviderState, SubscriptionRef};
use futures::{Stream, StreamExt as _};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::{JoinError, JoinSet};
use tokio::time::{Instant, sleep, sleep_until};

use super::events::{Events, Shared, lock};
use super::fold::{Acceptance, LinkReads};
use super::policy::{Backoff, FeedPolicy, after, unresponsive_limit};
use super::wanted::{Effect, Outcome, Request, Wanted, pair_of};
use super::{Held, LinkState, NoAnswer};
use crate::Client;
use crate::codes::{Code, Refusal, Verdict};
use crate::connect::{Connect, ConnectCause, Link};
use crate::error::ClientError;
use crate::health::HealthStream;
use crate::link::LinkStatus;
use crate::spec::SubscriptionSpec;

/// What a [`Feed`](super::Feed) handle asks of the task.
#[derive(Debug)]
pub(super) enum Command {
    /// Connect at once, if the task waits to.
    Retry,
    /// End the task.
    Close,
    /// Want `spec` for its pair, and resolve `answer` for it.
    Subscribe {
        /// The spec wanted.
        spec: SubscriptionSpec,
        /// Where the call's answer goes.
        answer: oneshot::Sender<Result<Held, NoAnswer>>,
    },
    /// Stop wanting the pair.
    Unsubscribe(SubscriptionRef),
}

/// What the task is asked.
#[derive(Debug, PartialEq)]
enum Asked {
    Retry,
    Close,
    /// What is wanted changed, and the wanted set asks for these.
    Wanted(Vec<Effect>),
}

/// The current link's client and what its connect added, for the feed's
/// handles to take from: empty while no link is up.
///
/// The task fills it when a link comes up and empties it when that link is
/// over, so the feed itself holds nothing of an ended link.
pub(super) struct Offered<C, A>(Mutex<Option<(C, A)>>);

impl<C: Clone, A: Clone> Offered<C, A> {
    /// Nothing offered: no link is up.
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(None)))
    }

    /// A panic elsewhere leaves it usable: every write to it is whole.
    fn lock(&self) -> MutexGuard<'_, Option<(C, A)>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A clone of the current link's client, `None` when no link is up.
    pub(super) fn client(&self) -> Option<C> {
        self.lock().as_ref().map(|(client, _)| client.clone())
    }

    /// A clone of what the current link's connect added, `None` when no
    /// link is up.
    pub(super) fn admin(&self) -> Option<A> {
        self.lock().as_ref().map(|(_, admin)| admin.clone())
    }

    /// Offer a link's `client` and `admin` until the value returned is
    /// dropped.
    fn offer(&self, client: C, admin: A) -> Withdraw<'_, C, A> {
        *self.lock() = Some((client, admin));
        Withdraw(self)
    }
}

/// Takes back what a link offered when the link is over, however the task
/// leaves it.
struct Withdraw<'a, C: Clone, A: Clone>(&'a Offered<C, A>);

impl<C: Clone, A: Clone> Drop for Withdraw<'_, C, A> {
    fn drop(&mut self) {
        // Dropped once the lock is let go: a client's drop may do work.
        let offered = self.0.lock().take();
        drop(offered);
    }
}

/// How a link's time with the feed ended.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Over {
    /// The feed was closed, or its last handle dropped.
    Closed,
    /// The link ended of its own.
    Gone,
    /// The link stayed unresponsive past the limit, and the feed ended it.
    Silent,
    /// The daemon refused a request with a verdict that asks for a new link,
    /// and the feed ended this one. The refusal is the one that said so.
    Verdict(Refusal),
}

/// When the next connect is made: one backoff for a feed's links.
///
/// A failed connect waits the next step. So does a link the feed ended for a
/// verdict, so that a daemon which answers every link so is not connected to
/// in a loop. The schedule starts over when a link that came up ends for any
/// other reason, and the connect that follows is made at once.
#[derive(Debug)]
struct LinkSchedule {
    backoff: Backoff,
}

impl LinkSchedule {
    fn new(policy: &FeedPolicy) -> Self {
        Self {
            backoff: Backoff::new(policy),
        }
    }

    /// The wait after a connect that failed and can be retried.
    fn after_failure(&mut self) -> Duration {
        self.backoff.next()
    }

    /// The wait after a link that came up and is `over`.
    fn after_link(&mut self, over: &Over) -> Duration {
        match over {
            Over::Verdict(_) => self.backoff.next(),
            Over::Closed | Over::Gone | Over::Silent => {
                self.backoff.reset();
                Duration::ZERO
            }
        }
    }
}

/// Wait until `at`, or for ever when there is no such time.
async fn until(at: Option<Instant>) {
    match at {
        Some(at) => sleep_until(at).await,
        None => future::pending().await,
    }
}

/// The next item of `stream`, `None` when the stream has ended. Waits for
/// ever while there is no stream.
async fn next_of<S: Stream + Unpin>(stream: &mut Option<S>) -> Option<S::Item> {
    match stream {
        Some(stream) => stream.next().await,
        None => future::pending().await,
    }
}

/// The time `wait` from now, on the clock the task sleeps by. A wait past
/// what the clock holds is cut as [`after`] cuts it.
fn from_now(wait: Duration) -> Instant {
    Instant::from_std(after(Instant::now().into_std(), wait))
}

/// Have `wake` be no later than `at`.
fn wake_by(wake: &mut Option<Instant>, at: Instant) {
    *wake = Some(wake.map_or(at, |waited| waited.min(at)));
}

/// Marks the task ended, however it ends: the feed's events end, and a
/// `close` that waits returns.
struct Done {
    shared: Shared,
    ended: watch::Sender<bool>,
}

impl Drop for Done {
    fn drop(&mut self) {
        lock(&self.shared).close();
        self.ended.send_replace(true);
    }
}

/// What the wanted set asked that only a link can do.
#[derive(Debug, Default)]
struct Asks {
    /// The requests to send.
    sends: Vec<Request>,
    /// The earliest time the set asks to be ticked at.
    wake: Option<Instant>,
    /// Whether the set asked for a new link.
    relink: bool,
}

/// What something asked of a link came to.
struct Answered<E: std::error::Error> {
    /// The number of the link it was asked of.
    link: u32,
    what: What<E>,
}

/// What was asked of a link, and how it came out.
enum What<E: std::error::Error> {
    /// A pair's request.
    Request {
        /// The pair the request was for.
        pair: SubscriptionRef,
        result: Result<Outcome, ClientError<E>>,
    },
    /// The link's health stream.
    Health(Result<HealthStream, ClientError<E>>),
}

/// One link while the task keeps it. Dropped, what it has in flight is
/// given up.
struct Kept<C: Client> {
    /// The link's number.
    epoch: u32,
    client: C,
    /// What is in flight on this link: its pairs' requests, and the ask for
    /// its health stream.
    asked: JoinSet<Answered<C::Error>>,
    /// When the wanted set asks to be ticked.
    wake: Option<Instant>,
    /// The link's health stream, once the ask for it is answered.
    health: Option<HealthStream>,
    /// When the health stream is asked for again: after an ask that failed,
    /// or a stream that ended.
    health_due: Option<Instant>,
    /// The waits between asks for the health stream. They start over when a
    /// view arrives.
    health_backoff: Backoff,
    /// Each provider's health as last told on this link.
    providers: BTreeMap<ProviderId, ProviderHealth>,
    /// The link's stream, while the task reads it: the feed's event stream
    /// is dropped.
    unread: Option<Events>,
}

impl<C: Client> Kept<C> {
    /// Link `epoch` as it comes up, with nothing asked of it.
    ///
    /// # Arguments
    ///
    /// * `epoch` - the link's number.
    /// * `client` - the link's client.
    /// * `policy` - where the health stream's backoff is read from.
    /// * `unread` - the link's stream, when the task is the one to read it.
    fn new(epoch: u32, client: C, policy: &FeedPolicy, unread: Option<Events>) -> Self {
        Self {
            epoch,
            client,
            asked: JoinSet::new(),
            wake: None,
            health: None,
            health_due: None,
            health_backoff: Backoff::new(policy),
            providers: BTreeMap::new(),
            unread,
        }
    }

    /// Ask for the link's health stream. The answer comes back through
    /// [`asked`](Self::asked).
    fn ask_health(&mut self) {
        let client = self.client.clone();
        let link = self.epoch;
        self.asked.spawn(async move {
            let what = What::Health(client.watch_health().await);
            Answered { link, what }
        });
    }

    /// Ask for the health stream again after the next step of its backoff.
    fn ask_health_later(&mut self) {
        self.health = None;
        self.health_due = Some(from_now(self.health_backoff.next()));
    }

    /// Send `request` on the link. Its outcome comes back through
    /// [`asked`](Self::asked).
    fn send(&mut self, request: Request) {
        let client = self.client.clone();
        let link = self.epoch;
        let pair = request.pair();
        self.asked.spawn(async move {
            let result = match request {
                Request::Subscribe(spec) => client.subscribe(&spec).await.map(Outcome::Accepted),
                Request::Unsubscribe(spec) => {
                    let unsubscribed = client.unsubscribe(&spec).await;
                    unsubscribed.map(|()| Outcome::Unsubscribed)
                }
            };
            let what = What::Request { pair, result };
            Answered { link, what }
        });
    }
}

/// The task's state over the feed's whole life.
struct Life {
    policy: FeedPolicy,
    commands: mpsc::UnboundedReceiver<Command>,
    shared: Shared,
    /// Told when a pair the daemon ended is read from the link's stream, and
    /// when the feed's event stream is dropped.
    noted: Arc<Notify>,
    wanted: Wanted,
    /// Where each subscribe call's answer goes, by the name the wanted set
    /// knows the call by. A call whose `Answer` was dropped is let go when
    /// its pair is next subscribed.
    waiters: HashMap<u64, oneshot::Sender<Result<Held, NoAnswer>>>,
    /// How many subscribe calls were named.
    calls: u64,
    schedule: LinkSchedule,
    /// Each provider's state as health last told it, on this link or an
    /// earlier one.
    provider_states: BTreeMap<ProviderId, ProviderState>,
    /// How many connects were made: the count each is given, which never
    /// repeats.
    connects: u32,
    /// How many links came up: the newest link's number.
    epoch: u32,
}

/// Run a feed's task to its end: until it is told to close or every handle
/// is dropped.
///
/// # Arguments
///
/// * `connect` - how each link is obtained.
/// * `policy` - the feed's timing.
/// * `commands` - what the feed's handles ask.
/// * `shared` - the slots shared with the feed's event stream.
/// * `offered` - where each link's client and admin value are offered to
///   the feed's handles.
/// * `ended` - set once the task has ended.
pub(super) async fn run<K: Connect>(
    mut connect: K,
    policy: FeedPolicy,
    commands: mpsc::UnboundedReceiver<Command>,
    shared: Shared,
    offered: Arc<Offered<K::Client, K::Admin>>,
    ended: watch::Sender<bool>,
) {
    let _done = Done {
        shared: Shared::clone(&shared),
        ended,
    };
    let noted = lock(&shared).noted();
    let mut life = Life {
        wanted: Wanted::new(&policy),
        schedule: LinkSchedule::new(&policy),
        policy,
        commands,
        noted,
        shared,
        waiters: HashMap::new(),
        calls: 0,
        provider_states: BTreeMap::new(),
        connects: 0,
        epoch: 0,
    };
    // The tries already made since a link was last up and kept.
    let mut tried = 0;
    while let Some(link) = life.obtain(&mut connect, tried).await {
        let over = life.keep(link, &offered).await;
        let wait = life.schedule.after_link(&over);
        tried = 0;
        match over {
            Over::Closed => break,
            Over::Verdict(refusal) => {
                // The link the daemon asked to be replaced is the first try.
                tried = 1;
                life.tell(LinkState::Waiting {
                    attempt: tried,
                    retry_in: wait,
                    cause: ConnectCause::Refused(refusal),
                });
            }
            Over::Gone | Over::Silent => {}
        }
        if !life.pause(wait).await {
            break;
        }
    }
    let effects = life.wanted.close();
    life.apply(effects);
}

impl Life {
    /// The next thing asked. Every handle dropped reads as a close.
    ///
    /// # Cancel safety
    ///
    /// Cancel safe: a dropped call takes no command.
    async fn asked(&mut self) -> Asked {
        match self.commands.recv().await {
            Some(Command::Retry) => Asked::Retry,
            Some(Command::Close) | None => Asked::Close,
            Some(Command::Subscribe { spec, answer }) => {
                let pair = pair_of(&spec);
                self.let_go_dropped(&pair);
                self.calls += 1;
                self.waiters.insert(self.calls, answer);
                lock(&self.shared).fold.want(pair);
                Asked::Wanted(self.wanted.subscribe(spec, self.calls))
            }
            Some(Command::Unsubscribe(pair)) => {
                lock(&self.shared).forget(&pair);
                Asked::Wanted(self.wanted.unsubscribe(&pair))
            }
        }
    }

    /// Let go of the calls that wait for `pair`'s answer and whose
    /// [`Answer`](super::Answer) was dropped: nobody reads what they would
    /// resolve with, so neither the task nor the wanted set keeps them.
    fn let_go_dropped(&mut self, pair: &SubscriptionRef) {
        let waiters = &mut self.waiters;
        self.wanted.retain_waiters(pair, |waiter| {
            let dropped = waiters.get(&waiter).is_none_or(oneshot::Sender::is_closed);
            if dropped {
                waiters.remove(&waiter);
            }
            !dropped
        });
    }

    /// The next thing asked while no link is up: a retry or a close. What is
    /// wanted meanwhile is taken in, and sent when a link comes up.
    ///
    /// # Cancel safety
    ///
    /// Cancel safe, as [`asked`](Self::asked) is.
    async fn asked_unlinked(&mut self) -> Asked {
        loop {
            match self.asked().await {
                Asked::Wanted(effects) => {
                    self.apply(effects);
                }
                asked => return asked,
            }
        }
    }

    /// Wait `wait`, or less when asked to retry. `false` when asked to close
    /// meanwhile.
    async fn pause(&mut self, wait: Duration) -> bool {
        if wait.is_zero() {
            return true;
        }
        tokio::select! {
            () = sleep(wait) => true,
            asked = self.asked_unlinked() => asked == Asked::Retry,
        }
    }

    fn tell(&self, state: LinkState) {
        lock(&self.shared).tell_link(state);
    }

    /// Connect until a link is obtained: a failure that can be retried waits
    /// the schedule's next step, and one that cannot waits to be asked.
    /// `None` when asked to close meanwhile, with no connect left running.
    ///
    /// # Arguments
    ///
    /// * `connect` - how a link is obtained.
    /// * `tried` - the tries already made since a link was last up and kept.
    async fn obtain<K: Connect>(
        &mut self,
        connect: &mut K,
        tried: u32,
    ) -> Option<Link<K::Client, K::Admin>> {
        let mut attempt = tried;
        loop {
            attempt += 1;
            self.connects += 1;
            self.tell(LinkState::Connecting { attempt });
            let outcome = {
                let connecting = connect.connect(self.connects);
                tokio::pin!(connecting);
                loop {
                    tokio::select! {
                        outcome = &mut connecting => break outcome,
                        asked = self.asked_unlinked() => if asked == Asked::Close {
                            return None;
                        },
                    }
                }
            };
            let error = match outcome {
                Ok(link) => return Some(link),
                Err(error) => error,
            };
            let go_on = if error.retry {
                let retry_in = self.schedule.after_failure();
                self.tell(LinkState::Waiting {
                    attempt,
                    retry_in,
                    cause: error.cause,
                });
                self.pause(retry_in).await
            } else {
                self.tell(LinkState::Failed { cause: error.cause });
                self.asked_unlinked().await == Asked::Retry
            };
            if !go_on {
                return None;
            }
        }
    }

    /// Keep `link` until it is over, and say how it ended. A link the feed
    /// ends is closed: in the background, so that a client slow to close does
    /// not hold the next connect, except when the feed itself is closing.
    ///
    /// # Arguments
    ///
    /// * `link` - the link to keep.
    /// * `offered` - where the link's client and admin value are offered
    ///   while it is kept.
    async fn keep<C: Client, A: Clone>(
        &mut self,
        link: Link<C, A>,
        offered: &Offered<C, A>,
    ) -> Over {
        let Link {
            client,
            events,
            admin,
        } = link;
        let offer = offered.offer(client.clone(), admin);
        self.epoch += 1;
        let epoch = self.epoch;
        let daemon_version = client.daemon_version().to_owned();
        let up = |responsive| LinkState::Up {
            epoch,
            daemon_version: daemon_version.clone(),
            responsive,
        };
        let mut watch = client.link();
        let (limit, raised) = unresponsive_limit(&self.policy, watch.heartbeat());
        if raised {
            tracing::warn!(
                epoch,
                asked = ?self.policy.unresponsive_limit,
                ?limit,
                "the unresponsive limit is below three beats of the link: raised for this link"
            );
        }
        let unread = lock(&self.shared).link_up(epoch, Box::new(events), up(true));

        let mut kept = Kept::new(epoch, client, &self.policy, unread);
        kept.ask_health();
        let effects = {
            let slots = lock(&self.shared);
            self.wanted.link_up(|pair| slots.resume_point(pair))
        };
        self.act(&mut kept, effects);
        let noted = Arc::clone(&self.noted);
        let mut silent_until = None;
        let over = loop {
            tokio::select! {
                asked = self.asked() => match asked {
                    Asked::Close => break Over::Closed,
                    Asked::Retry => {}
                    Asked::Wanted(effects) => {
                        self.act(&mut kept, effects);
                    }
                },
                status = watch.changed() => match status {
                    Some(LinkStatus::Up) => {
                        silent_until = None;
                        lock(&self.shared).link_reads(LinkReads::Up, up(true));
                    }
                    Some(LinkStatus::Unresponsive) => {
                        silent_until = Some(from_now(limit));
                        lock(&self.shared).link_reads(LinkReads::Down, up(false));
                    }
                    Some(LinkStatus::Ended(_)) | None => break Over::Gone,
                },
                () = until(silent_until) => break Over::Silent,
                () = until(kept.wake) => {
                    kept.wake = None;
                    let effects = self.wanted.tick(Instant::now().into_std());
                    self.act(&mut kept, effects);
                }
                Some(answered) = kept.asked.join_next() => {
                    if let Some(refusal) = self.answered(&mut kept, answered) {
                        break Over::Verdict(refusal);
                    }
                }
                view = next_of(&mut kept.health) => match view {
                    Some(view) => self.health(&mut kept, view),
                    None => kept.ask_health_later(),
                },
                () = until(kept.health_due) => {
                    kept.health_due = None;
                    kept.ask_health();
                }
                () = noted.notified() => self.noted(&mut kept),
                event = next_of(&mut kept.unread) => match event {
                    Some(event) => {
                        lock(&self.shared).read(event);
                    }
                    None => kept.unread = None,
                },
            }
        };

        let Kept { client, asked, .. } = kept;
        drop(asked);
        drop(offer);
        self.wanted.link_down();
        let unread = lock(&self.shared).link_ended(epoch);
        // Dropped once the lock is let go: a stream's drop may do work.
        drop(unread);
        match over {
            Over::Closed => client.close().await,
            Over::Silent | Over::Verdict(_) => {
                tokio::spawn(async move { client.close().await });
            }
            Over::Gone => {}
        }
        over
    }

    /// Something asked of `kept` came out. `Some` when the daemon's verdict
    /// on a request asks for a new link, with the refusal that said so.
    fn answered<C: Client>(
        &mut self,
        kept: &mut Kept<C>,
        answered: Result<Answered<C::Error>, JoinError>,
    ) -> Option<Refusal> {
        // An ask that panicked has no outcome to report.
        let answered = answered.ok()?;
        if answered.link != kept.epoch {
            return None;
        }
        let (pair, result) = match answered.what {
            What::Request { pair, result } => (pair, result),
            What::Health(Ok(health)) => {
                kept.health = Some(health);
                return None;
            }
            What::Health(Err(error)) => {
                tracing::debug!(epoch = kept.epoch, %error, "no health stream: asked again");
                kept.ask_health_later();
                return None;
            }
        };
        let outcome = match result {
            Ok(outcome) => outcome,
            Err(ClientError::Refused(refusal)) => Outcome::Refused(refusal),
            Err(error @ ClientError::RequestTooLong { .. }) => Outcome::Refused(Refusal::new(
                Code::BadRequest,
                Verdict::Refused,
                error.to_string(),
            )),
            Err(ClientError::TimedOut) => Outcome::TimedOut,
            // The link's end, which its watch tells.
            Err(ClientError::Ended(_)) => return None,
            Err(
                ClientError::Transport(_)
                | ClientError::ScopeNotHonored { .. }
                | ClientError::QueryDropped { .. },
            ) => Outcome::Failed,
        };
        let verdict = match &outcome {
            Outcome::Refused(refusal) if refusal.verdict == Verdict::Relink => {
                Some(refusal.clone())
            }
            _ => None,
        };
        let now = Instant::now().into_std();
        let effects = self.wanted.answered(&pair, outcome, now);
        let relink = self.act(kept, effects);
        verdict.filter(|_| relink)
    }

    /// What the slots note for the task. The daemon ended pairs it held on
    /// `kept`: each is subscribed again on its backoff. The feed's event
    /// stream is dropped: `kept`'s stream is the task's to read.
    fn noted<C: Client>(&mut self, kept: &mut Kept<C>) {
        let ended = {
            let mut slots = lock(&self.shared);
            if kept.unread.is_none() {
                kept.unread = slots.take_unread();
            }
            slots.take_ended()
        };
        let now = Instant::now().into_std();
        for pair in ended {
            let effects = self.wanted.ended_by_daemon(&pair, now);
            self.act(kept, effects);
        }
    }

    /// A health view of `kept`'s daemon: each provider's health that differs
    /// from the last told on this link is told, and a provider whose state
    /// differs from the last the feed was told, on any link, has its refused
    /// pairs asked again, each no sooner than its backoff step after its
    /// refusal.
    fn health<C: Client>(&mut self, kept: &mut Kept<C>, view: HealthView) {
        kept.health_backoff.reset();
        let now = Instant::now().into_std();
        let mut effects = Vec::new();
        for health in view.providers {
            let provider = health.provider.clone();
            let state = self.provider_states.insert(provider.clone(), health.state);
            if state != Some(health.state) {
                effects.extend(self.wanted.provider_changed(&provider, now));
            }
            let told = kept.providers.get(&provider);
            if !told.is_some_and(|told| told.same_but_for_times(&health)) {
                kept.providers.insert(provider, health.clone());
                lock(&self.shared).tell_provider(health);
            }
        }
        self.act(kept, effects);
    }

    /// Do what the wanted set asked, on `kept`. `true` when it asked for a
    /// new link.
    fn act<C: Client>(&mut self, kept: &mut Kept<C>, effects: Vec<Effect>) -> bool {
        let asks = self.apply(effects);
        for request in asks.sends {
            kept.send(request);
        }
        if let Some(at) = asks.wake {
            wake_by(&mut kept.wake, at);
        }
        asks.relink
    }

    /// Do what the wanted set asked that needs no link, and give back what
    /// does.
    fn apply(&mut self, effects: Vec<Effect>) -> Asks {
        let mut asks = Asks::default();
        let mut slots = lock(&self.shared);
        for effect in effects {
            match effect {
                Effect::Unanswered(pair) => slots.fold.asked(&pair),
                Effect::AskEnded { pair, end } => slots.fold.ask_ended(&pair, end),
                Effect::FirstHeld(pair) => slots.fold.first_held(&pair),
                Effect::Accepted(pair) => slots.accepted(&pair),
                Effect::Joined(pair) => slots.joined(&pair),
                Effect::AlreadyHeld(pair) => slots.already_held(&pair),
                Effect::NotAccepted(pair) => slots.fold.acceptance(&pair, Acceptance::NotAccepted),
                Effect::LetGo(pair) => slots.fold.drop_pair(&pair),
                Effect::Answer { pair, answer } => slots.tell_answer(pair, answer),
                Effect::Unanswer(pair) => slots.unanswer(&pair),
                Effect::Resolve { waiter, with } => {
                    if let Some(answer) = self.waiters.remove(&waiter) {
                        // A call whose `Answer` was dropped is not waited for.
                        let _ = answer.send(with);
                    }
                }
                Effect::Send(request) => asks.sends.push(request),
                Effect::WakeAt(at) => wake_by(&mut asks.wake, Instant::from_std(at)),
                Effect::Relink => asks.relink = true,
            }
        }
        slots.wake();
        asks
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};
    use std::time::Duration;

    use datamancer_core::{
        CacheSnapshot, ConnectionState, Control, ControlKind, DownCause, EventKind, HealthView,
        Instrument, LiveScope, MarketDataState, MarketEvent, Price, ProviderHealth, ProviderId,
        ProviderSnapshot, ProviderState, Quantity, Seq, Subscribed, SubscriptionRef,
        SubscriptionState, SystemSnapshot, Timestamp, Trade,
    };
    use futures::task::{ArcWake, waker};
    use futures::{FutureExt as _, StreamExt as _};
    use tokio::time::{Instant, sleep, timeout};

    use super::{LinkSchedule, Over};
    use crate::ClientError;
    use crate::codes::{Code, Refusal, Verdict};
    use crate::connect::{ConnectCause, ConnectError};
    use crate::feed::fake::{
        Reply, Script, ScriptedConnect, ScriptedLink, Sent, VERSION, backfill, backfill_from,
        held_opened, instrument, opened, pair, refusal, spec,
    };
    use crate::feed::{
        Answer, Feed, FeedEvent, FeedEvents, FeedPolicy, Held, LinkState, NoAnswer, Unlinked,
    };
    use crate::link::{LinkEnd, LinkStatus};
    use crate::spec::{QuerySpec, SubscriptionSpec, UnsubscribeSpec};

    const DOWN_LINK: SubscriptionState = SubscriptionState::Down {
        cause: DownCause::Link,
    };
    const DOWN_REFUSED: SubscriptionState = SubscriptionState::Down {
        cause: DownCause::Refused,
    };
    const REALTIME: SubscriptionState = SubscriptionState::Up {
        data: MarketDataState::Realtime,
    };
    const DELAYED: SubscriptionState = SubscriptionState::Up {
        data: MarketDataState::Delayed,
    };

    /// Longer than anything a feed waits for: a test that reaches it has a
    /// feed that neither tells nor ends.
    const TOO_LONG: Duration = Duration::from_hours(24);

    const fn ms(millis: u64) -> Duration {
        Duration::from_millis(millis)
    }

    fn open(script: &Script) -> (Feed<ScriptedConnect>, FeedEvents) {
        Feed::open(script.connect(), FeedPolicy::default())
    }

    /// The feed's next event, `None` once its events have ended.
    async fn next(events: &mut FeedEvents) -> Option<FeedEvent> {
        timeout(TOO_LONG, events.next())
            .await
            .expect("the feed's events yield or end")
    }

    /// Close `feed`, which returns.
    async fn close(feed: &Feed<ScriptedConnect>) {
        timeout(TOO_LONG, feed.close())
            .await
            .expect("close returns");
    }

    /// The feed's next event, which is a link state.
    async fn link_state(events: &mut FeedEvents) -> LinkState {
        match next(events).await {
            Some(FeedEvent::Link(state)) => state,
            other => panic!("not a link state: {other:?}"),
        }
    }

    /// Read the feed's events until it tells that link `epoch` is up.
    async fn until_up(events: &mut FeedEvents, epoch: u32) {
        loop {
            match next(events).await {
                Some(FeedEvent::Link(state)) if state == up(epoch) => return,
                Some(_) => {}
                None => panic!("the feed ended before link {epoch} was up"),
            }
        }
    }

    /// Let the feed's task do all it can without time passing by more than a
    /// millisecond.
    async fn settle() {
        sleep(ms(1)).await;
    }

    /// Whether the feed has nothing to tell at this moment.
    fn nothing(events: &mut FeedEvents) -> bool {
        events.next().now_or_never().is_none()
    }

    fn up(epoch: u32) -> LinkState {
        LinkState::Up {
            epoch,
            daemon_version: VERSION.to_owned(),
            responsive: true,
        }
    }

    fn silent(epoch: u32) -> LinkState {
        LinkState::Up {
            epoch,
            daemon_version: VERSION.to_owned(),
            responsive: false,
        }
    }

    fn down() -> ConnectError {
        ConnectError::retryable(ConnectCause::Transport("down".to_owned()))
    }

    fn missing() -> ConnectError {
        ConnectError::fatal(ConnectCause::NotReady("nothing to start".to_owned()))
    }

    fn trade(seq: u64) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("alpaca"), "A"),
            source_ts: Timestamp(5),
            rx_ts: Timestamp(6),
            seq: Seq(seq),
            price: Price(1),
            size: Quantity(1),
        })
    }

    #[test]
    fn a_link_ended_for_a_verdict_waits_the_next_step_and_another_end_starts_over() {
        let mut schedule = LinkSchedule::new(&FeedPolicy::default());
        assert_eq!(schedule.after_failure(), ms(500));
        let verdict = Over::Verdict(refusal(Verdict::Relink));
        assert_eq!(schedule.after_link(&verdict), ms(1_000));
        assert_eq!(schedule.after_link(&verdict), ms(2_000));
        assert_eq!(schedule.after_failure(), ms(4_000));

        for over in [Over::Gone, Over::Silent] {
            assert_eq!(schedule.after_link(&over), Duration::ZERO, "at once");
            assert_eq!(schedule.after_link(&verdict), ms(500));
            assert_eq!(schedule.after_failure(), ms(1_000));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn opening_a_feed_connects_and_tells_the_link_up_with_epoch_one() {
        let script = Script::new();
        let held = script.hold_next();
        let (_feed, mut events) = open(&script);

        assert_eq!(
            link_state(&mut events).await,
            LinkState::Connecting { attempt: 1 }
        );
        assert!(nothing(&mut events));
        held.up();
        assert_eq!(link_state(&mut events).await, up(1));
        assert_eq!(script.attempts(), [1]);
        assert_eq!(script.link(1).status(), LinkStatus::Up);
    }

    #[tokio::test(start_paused = true)]
    async fn a_retryable_connect_failure_waits_its_backoff_and_connects_again() {
        let script = Script::new();
        script.fail_next(down());
        let held = script.hold_next();
        let (_feed, mut events) = open(&script);
        let opened = Instant::now();

        assert_eq!(
            link_state(&mut events).await,
            LinkState::Waiting {
                attempt: 1,
                retry_in: ms(500),
                cause: down().cause,
            }
        );
        assert_eq!(
            link_state(&mut events).await,
            LinkState::Connecting { attempt: 2 }
        );
        assert_eq!(opened.elapsed(), ms(500));
        held.fail(down());
        assert_eq!(
            link_state(&mut events).await,
            LinkState::Waiting {
                attempt: 2,
                retry_in: ms(1_000),
                cause: down().cause,
            }
        );
        assert_eq!(link_state(&mut events).await, up(1));
        assert_eq!(opened.elapsed(), ms(1_500));
    }

    #[tokio::test(start_paused = true)]
    async fn a_non_retryable_connect_failure_waits_for_retry() {
        let script = Script::new();
        script.fail_next(missing());
        let (feed, mut events) = open(&script);

        assert_eq!(
            link_state(&mut events).await,
            LinkState::Failed {
                cause: missing().cause
            }
        );
        sleep(Duration::from_hours(1)).await;
        assert_eq!(script.attempts(), [1], "no connect while an hour passes");
        assert!(nothing(&mut events));

        let held = script.hold_next();
        feed.retry();
        assert_eq!(
            link_state(&mut events).await,
            LinkState::Connecting { attempt: 2 }
        );
        held.up();
        assert_eq!(link_state(&mut events).await, up(1));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_during_a_backoff_connects_at_once() {
        let script = Script::new();
        script.fail_next(down());
        let (feed, mut events) = open(&script);
        assert!(matches!(
            link_state(&mut events).await,
            LinkState::Waiting { attempt: 1, .. }
        ));

        let asked = Instant::now();
        feed.retry();
        assert_eq!(link_state(&mut events).await, up(1));
        assert_eq!(asked.elapsed(), Duration::ZERO);

        feed.retry();
        settle().await;
        assert_eq!(
            script.attempts(),
            [1, 2],
            "a retry with a link up does nothing"
        );
        assert!(nothing(&mut events));
    }

    #[tokio::test(start_paused = true)]
    async fn a_link_that_ends_is_followed_by_another_with_the_next_epoch() {
        let script = Script::new();
        let (_feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        let held = script.hold_next();
        let lost = Instant::now();
        script.link(1).end(LinkEnd::lost("the test hung up"));
        assert_eq!(
            link_state(&mut events).await,
            LinkState::Connecting { attempt: 1 },
            "the count of tries starts over after a link"
        );
        held.up();
        assert_eq!(link_state(&mut events).await, up(2));
        assert_eq!(lost.elapsed(), Duration::ZERO, "no wait after a lost link");
        assert_eq!(script.closed(), 0, "a link that ended is not closed");
    }

    #[tokio::test(start_paused = true)]
    async fn each_connect_is_given_a_count_that_never_repeats() {
        let script = Script::new();
        script.fail_next(down());
        script.fail_next(down());
        let (feed, mut events) = open(&script);
        while link_state(&mut events).await != up(1) {}

        script.fail_next(missing());
        script.link(1).end(LinkEnd::Shutdown);
        while !matches!(link_state(&mut events).await, LinkState::Failed { .. }) {}
        feed.retry();
        while link_state(&mut events).await != up(2) {}

        assert_eq!(script.attempts(), [1, 2, 3, 4, 5]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unresponsive_link_is_told_and_recovers() {
        let script = Script::new();
        let (_feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        script.link(1).unresponsive();
        assert_eq!(link_state(&mut events).await, silent(1));
        sleep(Duration::from_secs(9)).await;
        script.link(1).up();
        assert_eq!(link_state(&mut events).await, up(1));

        sleep(Duration::from_hours(1)).await;
        assert!(nothing(&mut events), "the limit ended with the silence");
        assert_eq!(script.attempts(), [1]);
    }

    #[tokio::test(start_paused = true)]
    async fn past_the_unresponsive_limit_the_feed_relinks() {
        let script = Script::new();
        let (_feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        script.link(1).unresponsive();
        assert_eq!(link_state(&mut events).await, silent(1));
        let silent_since = Instant::now();
        assert_eq!(link_state(&mut events).await, up(2));
        assert_eq!(silent_since.elapsed(), Duration::from_secs(10));
        settle().await;
        assert!(script.link(1).closed(), "the old client is closed");
        assert_eq!(script.closed(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_limit_below_three_beats_is_raised_for_the_link() {
        let script = Script::new();
        let policy = FeedPolicy {
            unresponsive_limit: ms(100),
            ..FeedPolicy::default()
        };
        let (_feed, mut events) = Feed::open(script.connect(), policy);
        assert_eq!(link_state(&mut events).await, up(1));

        script.link(1).unresponsive();
        assert_eq!(link_state(&mut events).await, silent(1));
        let silent_since = Instant::now();
        assert_eq!(link_state(&mut events).await, up(2));
        assert_eq!(silent_since.elapsed(), Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn the_link_state_is_the_latest_not_a_backlog() {
        let script = Script::new();
        for _ in 0..3 {
            script.fail_next(down());
        }
        let _held = script.hold_next();
        let (_feed, mut events) = open(&script);

        sleep(Duration::from_secs(10)).await;
        assert_eq!(script.attempts(), [1, 2, 3, 4]);
        assert_eq!(
            link_state(&mut events).await,
            LinkState::Connecting { attempt: 4 }
        );
        assert!(nothing(&mut events), "seven states went by; one is told");
    }

    #[tokio::test(start_paused = true)]
    async fn events_never_polled_keeps_one_waiting_stream() {
        let script = Script::new();
        let (_feed, mut events) = open(&script);
        for link in 1..=10 {
            settle().await;
            assert_eq!(script.links(), link, "one link at a time");
            if link < 10 {
                let number = u32::try_from(link).expect("a small number");
                script.link(number).end(LinkEnd::lost("the test hung up"));
            }
        }
        settle().await;
        assert_eq!(script.streams_dropped(), 9);

        assert_eq!(link_state(&mut events).await, up(10));
        script.link(10).push(trade(1));
        assert!(
            matches!(next(&mut events).await, Some(FeedEvent::Market(event)) if event == trade(1))
        );
    }

    #[tokio::test(start_paused = true)]
    async fn close_during_a_connect_ends_the_task_and_the_events() {
        let script = Script::new();
        let _held = script.hold_next();
        let (feed, mut events) = open(&script);
        settle().await;
        assert_eq!(script.connecting(), 1);

        close(&feed).await;
        assert_eq!(script.connecting(), 0, "no connect is left running");
        assert_eq!(next(&mut events).await.map(|_| ()), None);
        assert_eq!(next(&mut events).await.map(|_| ()), None, "ended for good");

        feed.retry();
        timeout(TOO_LONG, feed.clone().close())
            .await
            .expect("a second close returns");
        sleep(Duration::from_hours(1)).await;
        assert_eq!(script.attempts(), [1]);
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_last_feed_during_a_backoff_ends_the_events() {
        let script = Script::new();
        script.fail_next(down());
        let (feed, mut events) = open(&script);
        assert!(matches!(
            link_state(&mut events).await,
            LinkState::Waiting { .. }
        ));

        let other = feed.clone();
        drop(feed);
        assert!(nothing(&mut events), "a clone keeps the feed");
        drop(other);
        assert_eq!(next(&mut events).await.map(|_| ()), None);
        sleep(Duration::from_hours(1)).await;
        assert_eq!(script.attempts(), [1], "the backoff is not waited out");
    }

    #[tokio::test(start_paused = true)]
    async fn close_delivers_the_closed_links_tail_then_ends() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        script.link(1).push(trade(1));
        script.link(1).push(trade(2));

        close(&feed).await;
        assert!(script.link(1).closed());
        for seq in [1, 2] {
            let Some(FeedEvent::Market(event)) = next(&mut events).await else {
                panic!("the tail's event {seq} is delivered");
            };
            assert_eq!(event, trade(seq));
        }
        assert_eq!(next(&mut events).await.map(|_| ()), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_link_up_but_never_read_is_read_out_after_close() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        settle().await;
        script.link(1).push(trade(1));

        close(&feed).await;
        assert_eq!(next(&mut events).await, Some(FeedEvent::Link(up(1))));
        assert_eq!(next(&mut events).await, Some(FeedEvent::Market(trade(1))));
        assert_eq!(next(&mut events).await, None);
    }

    /// A pair's state as the daemon sends it.
    fn told(symbol: &'static str, state: SubscriptionState) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(1),
            kind: ControlKind::Stream {
                subscription: pair(symbol),
                state,
            },
        })
    }

    /// Link `number` of `script`, waited for until it is made.
    async fn made(script: &Script, number: u32) -> ScriptedLink {
        let made = async {
            while script.links() < usize::try_from(number).expect("a link number") {
                settle().await;
            }
        };
        timeout(TOO_LONG, made).await.expect("the link is made");
        script.link(number)
    }

    /// The next request link `number` is sent, which is a subscribe.
    async fn subscribe_sent(script: &Script, number: u32) -> (SubscriptionSpec, Reply<Subscribed>) {
        let link = made(script, number).await;
        let sent = timeout(TOO_LONG, link.next_request()).await;
        match sent.expect("a request is sent") {
            Sent::Subscribe(spec, reply) => (spec, reply),
            Sent::Unsubscribe(spec, _) => panic!("an unsubscribe: {spec:?}"),
        }
    }

    /// The next request link `number` is sent, which is an unsubscribe.
    async fn unsubscribe_sent(script: &Script, number: u32) -> (UnsubscribeSpec, Reply<()>) {
        let link = made(script, number).await;
        let sent = timeout(TOO_LONG, link.next_request()).await;
        match sent.expect("a request is sent") {
            Sent::Unsubscribe(spec, reply) => (spec, reply),
            Sent::Subscribe(spec, _) => panic!("a subscribe: {spec:?}"),
        }
    }

    /// Whether `link` was sent no request that is not yet taken.
    fn nothing_sent(link: &ScriptedLink) -> bool {
        link.next_request().now_or_never().is_none()
    }

    /// What `answer` resolves with.
    async fn resolved(answer: Answer) -> Result<Held, NoAnswer> {
        timeout(TOO_LONG, answer)
            .await
            .expect("the answer resolves")
    }

    /// Everything the feed has to tell once its task has settled.
    async fn told_now(events: &mut FeedEvents) -> Vec<FeedEvent> {
        settle().await;
        std::iter::from_fn(|| events.next().now_or_never().flatten()).collect()
    }

    /// The pair states among `told`, in order.
    fn states(told: &[FeedEvent]) -> Vec<(SubscriptionRef, SubscriptionState)> {
        let state = |event: &FeedEvent| match event {
            FeedEvent::Market(MarketEvent::Control(Control {
                kind:
                    ControlKind::Stream {
                        subscription,
                        state,
                    },
                ..
            })) => Some((subscription.clone(), *state)),
            _ => None,
        };
        told.iter().filter_map(state).collect()
    }

    /// The link states among `told`, in order.
    fn link_states(told: &[FeedEvent]) -> Vec<LinkState> {
        let state = |event: &FeedEvent| match event {
            FeedEvent::Link(state) => Some(state.clone()),
            _ => None,
        };
        told.iter().filter_map(state).collect()
    }

    /// The subscription answers among `told`, in order.
    fn answers(told: &[FeedEvent]) -> Vec<(SubscriptionRef, Result<Held, Refusal>)> {
        let answer = |event: &FeedEvent| match event {
            FeedEvent::Subscription { pair, answer } => Some((pair.clone(), answer.clone())),
            _ => None,
        };
        told.iter().filter_map(answer).collect()
    }

    /// A feed with link 1 up and `symbols` accepted on it, everything told
    /// so far read.
    async fn feed_holding(
        script: &Script,
        symbols: &[&'static str],
    ) -> (Feed<ScriptedConnect>, FeedEvents) {
        let (feed, mut events) = open(script);
        assert_eq!(link_state(&mut events).await, up(1));
        for symbol in symbols {
            let answer = feed.subscribe(spec(symbol));
            subscribe_sent(script, 1).await.1.ok(opened());
            assert_eq!(resolved(answer).await, Ok(held_opened()));
        }
        told_now(&mut events).await;
        (feed, events)
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_resolves_though_events_are_never_polled() {
        let script = Script::new();
        let (feed, _events) = open(&script);

        let answer = feed.subscribe(spec("A"));
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, spec("A"));
        reply.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
        assert_eq!(script.link(1).held(), [pair("A")]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscribe_before_any_link_is_sent_when_one_comes_up() {
        let script = Script::new();
        let held = script.hold_next();
        let (feed, mut events) = open(&script);

        let mut answer = feed.subscribe(spec("A"));
        settle().await;
        assert_eq!(script.links(), 0);
        assert!((&mut answer).now_or_never().is_none(), "no answer yet");
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), DOWN_LINK)],
            "no link is up"
        );

        held.up();
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, spec("A"));
        reply.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
    }

    #[tokio::test(start_paused = true)]
    async fn a_wanted_pair_is_subscribed_again_on_the_next_link() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let _later = feed.subscribe(backfill("B"));
        subscribe_sent(&script, 1).await.1.ok(opened());

        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (first, reply) = subscribe_sent(&script, 2).await;
        reply.ok(opened());
        let (second, reply) = subscribe_sent(&script, 2).await;
        reply.ok(opened());
        assert_eq!(
            [first, second],
            [spec("A"), backfill("B")],
            "no data was given: each is sent as it was given"
        );

        let told = told_now(&mut events).await;
        assert_eq!(link_states(&told).last(), Some(&up(2)));
        assert_eq!(
            answers(&told),
            [(pair("B"), Ok(held_opened()))],
            "an answer that repeats the last told for its spec is not told again"
        );
        assert!(nothing_sent(&script.link(2)));
    }

    #[tokio::test(start_paused = true)]
    async fn relink_ends_the_link_and_connects_again() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        let answer = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        let asked = Instant::now();
        reply.refuse(refusal(Verdict::Relink));

        let told = told_now(&mut events).await;
        assert!(script.link(1).closed(), "the feed ends the link");
        assert_eq!(
            link_states(&told),
            [LinkState::Waiting {
                attempt: 1,
                retry_in: ms(500),
                cause: ConnectCause::Refused(refusal(Verdict::Relink)),
            }]
        );
        assert_eq!(states(&told), [(pair("A"), DOWN_LINK)]);
        assert_eq!(answers(&told), [], "a relink is not the daemon's answer");
        assert_eq!(script.attempts(), [1], "the next connect waits its step");

        sleep(ms(498)).await;
        assert_eq!(script.attempts(), [1], "{:?}", asked.elapsed());
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert!(asked.elapsed() <= ms(501), "{:?}", asked.elapsed());
        assert_eq!(sent, spec("A"));
        reply.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
        let told = told_now(&mut events).await;
        assert_eq!(
            link_states(&told),
            [up(2)],
            "the latest state: the connect before it was try 2"
        );
        assert_eq!(script.attempts(), [1, 2]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_connect_after_a_relink_is_the_second_try() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let _answer = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        let _held = script.hold_next();
        reply.refuse(refusal(Verdict::Relink));
        told_now(&mut events).await;

        sleep(ms(500)).await;
        assert_eq!(
            link_states(&told_now(&mut events).await),
            [LinkState::Connecting { attempt: 2 }]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn retry_during_the_wait_after_a_relink_connects_at_once() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let _answer = feed.subscribe(spec("A"));
        subscribe_sent(&script, 1)
            .await
            .1
            .refuse(refusal(Verdict::Relink));
        told_now(&mut events).await;

        let asked = Instant::now();
        feed.retry();
        subscribe_sent(&script, 2).await;
        assert!(asked.elapsed() <= ms(1), "{:?}", asked.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn a_refused_pair_reads_down_refused_and_its_reason_is_a_subscription_event() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        let answer = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.refuse(refusal(Verdict::Refused));
        assert_eq!(
            resolved(answer).await,
            Err(NoAnswer::Refused(refusal(Verdict::Refused)))
        );

        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade(1));
        let told_so_far = told_now(&mut events).await;
        assert_eq!(states(&told_so_far), [(pair("A"), DOWN_REFUSED)]);
        assert_eq!(
            answers(&told_so_far),
            [(pair("A"), Err(refusal(Verdict::Refused)))]
        );
        assert!(
            matches!(told_so_far.last(), Some(FeedEvent::Market(event)) if *event == trade(1)),
            "data is forwarded, the refused pair's daemon state is not"
        );
        sleep(Duration::from_hours(1)).await;
        assert!(nothing_sent(&script.link(1)), "time does not ask again");
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscribe_too_long_to_send_is_a_refusal_for_good() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        let answer = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.fail(ClientError::RequestTooLong { length: 9, max: 8 });

        let Err(NoAnswer::Refused(refusal)) = resolved(answer).await else {
            panic!("not refused")
        };
        assert_eq!(refusal.code, Code::BadRequest);
        assert_eq!(refusal.verdict, Verdict::Refused);
        sleep(Duration::from_hours(1)).await;
        assert!(nothing_sent(&script.link(1)), "time does not ask again");
    }

    #[tokio::test(start_paused = true)]
    async fn already_so_resolves_held_already() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        // The daemon carries the first subscribe out, and its answer is
        // lost.
        let answer = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.fail(ClientError::timed_out());
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.refuse(refusal(Verdict::AlreadySo));
        assert_eq!(resolved(answer).await, Ok(Held::Already));

        script.link(1).push(told("A", REALTIME));
        let told_so_far = told_now(&mut events).await;
        assert_eq!(answers(&told_so_far), [(pair("A"), Ok(Held::Already))]);
        assert_eq!(
            states(&told_so_far),
            [(pair("A"), REALTIME)],
            "the pair is accepted: what the daemon sends is forwarded"
        );
        sleep(Duration::from_hours(1)).await;
        assert!(
            nothing_sent(&script.link(1)),
            "a held pair is not asked again"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_down_link_reads_down_link_for_every_wanted_pair() {
        let script = Script::new();
        let (_feed, mut events) = feed_holding(&script, &["A", "B"]).await;
        script.link(1).push(told("A", REALTIME));
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), REALTIME)]
        );

        let _held = script.hold_next();
        script.link(1).end(LinkEnd::lost("the test hung up"));
        let told = told_now(&mut events).await;
        assert_eq!(
            states(&told),
            [(pair("A"), DOWN_LINK), (pair("B"), DOWN_LINK)]
        );
        assert_eq!(link_states(&told), [LinkState::Connecting { attempt: 1 }]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unresponsive_link_reads_down_link_and_recovers_with_the_latest_state() {
        let script = Script::new();
        let (_feed, mut events) = feed_holding(&script, &["A"]).await;
        script.link(1).push(told("A", REALTIME));
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), REALTIME)]
        );

        script.link(1).unresponsive();
        let told_silent = told_now(&mut events).await;
        assert_eq!(link_states(&told_silent), [silent(1)]);
        assert_eq!(states(&told_silent), [(pair("A"), DOWN_LINK)]);

        script.link(1).push(told("A", SubscriptionState::Pending));
        script.link(1).push(told("A", DELAYED));
        assert_eq!(
            states(&told_now(&mut events).await),
            [],
            "recorded, not forwarded"
        );

        script.link(1).up();
        let told_up = told_now(&mut events).await;
        assert_eq!(link_states(&told_up), [up(1)]);
        assert_eq!(states(&told_up), [(pair("A"), DELAYED)]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_ended_on_an_accepted_pair_is_subscribed_again() {
        let script = Script::new();
        let (_feed, mut events) = feed_holding(&script, &["A"]).await;

        script.link(1).push(told("A", SubscriptionState::Ended));
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), SubscriptionState::Ended)]
        );
        let ended = Instant::now();
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, spec("A"));
        assert_eq!(ended.elapsed(), ms(500), "on the pair's backoff");
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), DOWN_REFUSED)]
        );
        reply.ok(opened());

        let told = told_now(&mut events).await;
        assert_eq!(answers(&told), [], "the same answer for the same spec");
    }

    #[tokio::test(start_paused = true)]
    async fn an_ended_met_before_the_acceptance_is_subscribed_again() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        let _answer = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        script.link(1).push(told("A", SubscriptionState::Ended));
        told_now(&mut events).await;
        assert!(nothing_sent(&script.link(1)));

        reply.ok(opened());
        let accepted = Instant::now();
        subscribe_sent(&script, 1).await;
        assert!(accepted.elapsed() <= ms(500));
    }

    #[tokio::test(start_paused = true)]
    async fn an_ended_after_a_refused_open_is_not_subscribed_again() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        let _answer = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.refuse(refusal(Verdict::Refused));
        script.link(1).push(told("A", SubscriptionState::Ended));
        told_now(&mut events).await;

        sleep(Duration::from_hours(1)).await;
        assert!(nothing_sent(&script.link(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_subscribe_withdraws_the_first_answer() {
        let script = Script::new();
        let (feed, _events) = open(&script);

        let first = feed.subscribe(spec("A"));
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, spec("A"));
        let second = feed.subscribe(backfill("A"));
        assert_eq!(resolved(first).await, Err(NoAnswer::Withdrawn));
        settle().await;
        assert!(nothing_sent(&script.link(1)), "one request is in flight");

        reply.ok(opened());
        unsubscribe_sent(&script, 1).await.1.ok(());
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, backfill("A"), "the daemon ends holding the second");
        reply.ok(opened());
        assert_eq!(resolved(second).await, Ok(held_opened()));
        assert_eq!(script.link(1).held(), [pair("A")]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unsubscribe_during_a_subscribe_leaves_nothing_held() {
        let script = Script::new();
        let (feed, mut events) = open(&script);

        let answer = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        feed.unsubscribe(&pair("A"));
        assert_eq!(resolved(answer).await, Err(NoAnswer::Withdrawn));
        settle().await;
        assert!(nothing_sent(&script.link(1)), "the answer is waited for");

        reply.ok(opened());
        let (sent, reply) = unsubscribe_sent(&script, 1).await;
        assert_eq!(
            sent,
            UnsubscribeSpec::new(instrument("A"), EventKind::Trade)
        );
        reply.ok(());
        settle().await;
        assert_eq!(script.link(1).held(), []);

        script.link(1).push(told("A", SubscriptionState::Ended));
        let told = told_now(&mut events).await;
        assert_eq!(answers(&told), [], "an unsubscribed pair is told no answer");
        sleep(Duration::from_hours(1)).await;
        assert!(nothing_sent(&script.link(1)), "the pair is never retried");
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscribe_after_close_resolves_withdrawn() {
        let script = Script::new();
        let (feed, _events) = open(&script);
        let waiting = feed.subscribe(spec("A"));
        subscribe_sent(&script, 1).await;

        close(&feed).await;
        assert_eq!(resolved(waiting).await, Err(NoAnswer::Withdrawn));
        assert_eq!(
            resolved(feed.subscribe(spec("B"))).await,
            Err(NoAnswer::Withdrawn)
        );
        feed.unsubscribe(&pair("A"));
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_of_a_replaced_link_changes_nothing() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));

        let mut answer = feed.subscribe(spec("A"));
        let (_, old) = subscribe_sent(&script, 1).await;
        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (_, new) = subscribe_sent(&script, 2).await;

        old.refuse(refusal(Verdict::Refused));
        let told = told_now(&mut events).await;
        assert_eq!(answers(&told), [], "the old link's answer is not told");
        assert!((&mut answer).now_or_never().is_none());
        assert!(nothing_sent(&script.link(2)));

        new.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscribe_left_without_an_answer_is_asked_again_on_the_backoff() {
        let script = Script::new();
        let (feed, _events) = open(&script);
        let answer = feed.subscribe(spec("A"));

        let (_, reply) = subscribe_sent(&script, 1).await;
        let failed = Instant::now();
        reply.fail(ClientError::timed_out());
        let (_, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(failed.elapsed(), ms(500));
        reply.fail(ClientError::Transport(crate::feed::fake::ScriptedError));
        let (_, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(failed.elapsed(), ms(1_500));
        reply.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
    }

    /// A health view of `providers`, each in the state given.
    fn health(providers: &[(&'static str, ProviderState)]) -> HealthView {
        let connected = |(provider, _): &(&'static str, ProviderState)| {
            let id = ProviderId::from_static(provider);
            ProviderSnapshot::new(id, ConnectionState::Connected, 0, 0, 0, 0, 0, 0, 0, 0, None)
        };
        let snapshot = SystemSnapshot::new(
            Timestamp(0),
            providers.iter().map(connected).collect(),
            CacheSnapshot::new(vec![], None),
            vec![],
            vec![],
        );
        let mut view = HealthView::from_snapshot(&snapshot, HealthView::DEFAULT_QUIET_AFTER_NS);
        for told in &mut view.providers {
            let (_, state) = providers
                .iter()
                .find(|(provider, _)| told.provider.as_str() == *provider)
                .expect("a provider of the view");
            told.state = *state;
        }
        view
    }

    /// The provider health among `told`, in order, as provider and state.
    fn provider_states(told: &[FeedEvent]) -> Vec<(String, ProviderState)> {
        let state = |event: &FeedEvent| match event {
            FeedEvent::Provider(ProviderHealth {
                provider, state, ..
            }) => Some((provider.as_str().to_owned(), *state)),
            _ => None,
        };
        told.iter().filter_map(state).collect()
    }

    fn provider(name: &str, state: ProviderState) -> (String, ProviderState) {
        (name.to_owned(), state)
    }

    #[tokio::test(start_paused = true)]
    async fn a_providers_health_is_told_when_it_changes_and_not_when_it_repeats() {
        let script = Script::new();
        let (_feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        settle().await;
        assert_eq!(script.health_asks(), 1, "asked once the link is up");

        let connected = health(&[("alpaca", ProviderState::Connected)]);
        script.link(1).tell_health(connected.clone());
        assert_eq!(
            provider_states(&told_now(&mut events).await),
            [provider("alpaca", ProviderState::Connected)]
        );

        script.link(1).tell_health(connected);
        assert_eq!(provider_states(&told_now(&mut events).await), []);

        script
            .link(1)
            .tell_health(health(&[("alpaca", ProviderState::Disconnected)]));
        assert_eq!(
            provider_states(&told_now(&mut events).await),
            [provider("alpaca", ProviderState::Disconnected)]
        );
        assert_eq!(script.health_asks(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn provider_health_is_the_latest_per_provider() {
        let script = Script::new();
        let (_feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        settle().await;

        for alpaca in [
            ProviderState::Connecting,
            ProviderState::Connected,
            ProviderState::Unauthenticated,
        ] {
            let yahoo = ("yahoo", ProviderState::Connected);
            script
                .link(1)
                .tell_health(health(&[("alpaca", alpaca), yahoo]));
            settle().await;
        }
        assert_eq!(
            provider_states(&told_now(&mut events).await),
            [
                provider("alpaca", ProviderState::Unauthenticated),
                provider("yahoo", ProviderState::Connected)
            ],
            "three views went by; each provider is told once, as it is"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn refused_is_retried_when_its_provider_changes_state() {
        let script = Script::new();
        let (feed, _events) = open(&script);
        let answer = feed.subscribe(spec("A"));
        let unauthenticated = || Refusal::new(Code::Unauthenticated, Verdict::Refused, "no key");
        subscribe_sent(&script, 1).await.1.refuse(unauthenticated());
        let refused = Instant::now();
        assert_eq!(
            resolved(answer).await,
            Err(NoAnswer::Refused(unauthenticated()))
        );
        settle().await;

        let view = |alpaca, yahoo| health(&[("alpaca", alpaca), ("yahoo", yahoo)]);
        let link = script.link(1);
        link.tell_health(view(ProviderState::Connected, ProviderState::Connected));
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, spec("A"));
        assert_eq!(refused.elapsed(), ms(500), "after the pair's first step");
        reply.refuse(unauthenticated());
        sleep(ms(1_000)).await;

        link.tell_health(view(ProviderState::Connected, ProviderState::Disconnected));
        settle().await;
        assert!(
            nothing_sent(&link),
            "another provider's change asks nothing"
        );

        let changed = Instant::now();
        link.tell_health(view(
            ProviderState::Unauthenticated,
            ProviderState::Disconnected,
        ));
        subscribe_sent(&script, 1).await.1.ok(opened());
        assert!(changed.elapsed() <= ms(1), "the pair's wait was over");
        settle().await;
        assert_eq!(link.held(), [pair("A")]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_health_ask_is_asked_again_and_touches_no_pair() {
        let script = Script::new();
        script.fail_health(ClientError::timed_out());
        script.fail_health(ClientError::Refused(refusal(Verdict::Later)));
        let (_feed, mut events) = feed_holding(&script, &["A"]).await;
        let opened_at = Instant::now();
        script.link(1).push(told("A", REALTIME));
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), REALTIME)]
        );
        assert_eq!(script.health_asks(), 1);

        sleep(ms(500)).await;
        assert_eq!(script.health_asks(), 2, "after the first step");
        sleep(ms(1_000)).await;
        assert_eq!(script.health_asks(), 3, "after the second");
        assert!(opened_at.elapsed() <= ms(1_502));

        script
            .link(1)
            .tell_health(health(&[("alpaca", ProviderState::Connected)]));
        let told = told_now(&mut events).await;
        assert_eq!(
            provider_states(&told),
            [provider("alpaca", ProviderState::Connected)]
        );
        assert_eq!(states(&told), [], "no pair reads otherwise");
        assert_eq!(link_states(&told), []);
        sleep(Duration::from_hours(1)).await;
        assert_eq!(script.attempts(), [1], "no relink");
        assert_eq!(script.health_asks(), 3);
        assert!(nothing_sent(&script.link(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_health_stream_that_ends_is_asked_again() {
        let script = Script::new();
        let (_feed, mut events) = feed_holding(&script, &["A"]).await;
        let connected = health(&[("alpaca", ProviderState::Connected)]);
        script.link(1).tell_health(connected.clone());
        assert_eq!(provider_states(&told_now(&mut events).await).len(), 1);

        script.link(1).end_health();
        settle().await;
        assert_eq!(script.health_asks(), 1, "not at once");
        sleep(ms(500)).await;
        assert_eq!(script.health_asks(), 2);

        script.link(1).tell_health(connected);
        settle().await;
        script.link(1).end_health();
        sleep(ms(498)).await;
        assert_eq!(script.health_asks(), 2);
        sleep(ms(3)).await;
        assert_eq!(
            script.health_asks(),
            3,
            "a view starts the waits over: the first step again"
        );

        let told = told_now(&mut events).await;
        assert_eq!(
            provider_states(&told),
            [],
            "the same health on the same link"
        );
        assert_eq!(states(&told), []);
        assert_eq!(link_states(&told), []);
        assert_eq!(script.attempts(), [1], "the link is kept");
        assert!(nothing_sent(&script.link(1)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_link_tells_each_providers_health_afresh() {
        let script = Script::new();
        let (_feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        settle().await;
        let connected = health(&[("alpaca", ProviderState::Connected)]);
        script.link(1).tell_health(connected.clone());
        assert_eq!(provider_states(&told_now(&mut events).await).len(), 1);

        script
            .link(1)
            .tell_health(health(&[("alpaca", ProviderState::Disconnected)]));
        settle().await;
        script.link(1).end(LinkEnd::lost("the test hung up"));
        let told = told_now(&mut events).await;
        assert_eq!(link_states(&told).last(), Some(&up(2)));
        assert_eq!(
            provider_states(&told),
            [],
            "health not read before its link was replaced is not told"
        );
        assert_eq!(script.health_asks(), 2);

        script.link(2).tell_health(connected);
        assert_eq!(
            provider_states(&told_now(&mut events).await),
            [provider("alpaca", ProviderState::Connected)]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn lookup_and_admin_are_unlinked_until_a_link_is_up() {
        let script = Script::new();
        let held = script.hold_next();
        let (feed, mut events) = open(&script);
        settle().await;
        assert!(matches!(feed.lookup(), Err(Unlinked)));
        assert_eq!(feed.admin(), Err(Unlinked));

        held.up();
        until_up(&mut events, 1).await;
        assert!(feed.lookup().is_ok());
        assert_eq!(feed.admin(), Ok(1));

        script.link(1).unresponsive();
        assert_eq!(link_state(&mut events).await, silent(1));
        assert!(feed.lookup().is_ok(), "an unresponsive link is still up");
        assert_eq!(feed.clone().admin(), Ok(1));

        let _held = script.hold_next();
        script.link(1).end(LinkEnd::lost("the test hung up"));
        settle().await;
        assert!(matches!(feed.lookup(), Err(Unlinked)), "between two links");
        assert_eq!(feed.admin(), Err(Unlinked));
    }

    #[tokio::test(start_paused = true)]
    async fn admin_is_the_current_links() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        assert_eq!(feed.admin(), Ok(1));

        script.link(1).end(LinkEnd::lost("the test hung up"));
        while link_state(&mut events).await != up(2) {}
        assert_eq!(feed.admin(), Ok(2));

        close(&feed).await;
        assert_eq!(feed.admin(), Err(Unlinked));
        assert!(matches!(feed.lookup(), Err(Unlinked)));
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_forwards_its_five_calls() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let lookup = feed.lookup().expect("a link is up").clone();

        let query = QuerySpec::new(
            instrument("A"),
            EventKind::Trade,
            Timestamp(1),
            Timestamp(2),
        );
        assert!(
            matches!(lookup.query(&query).await, Err(ClientError::Refused(_))),
            "the scripted client's answer"
        );
        assert!(
            matches!(lookup.cancel_query(7).await, Err(ClientError::Refused(_))),
            "the scripted client's answer"
        );
        let provider = ProviderId::from_static("alpaca");
        assert!(lookup.instruments(Some(&provider)).await.is_ok());
        assert!(lookup.capabilities(&[instrument("A")]).await.is_ok());
        assert!(matches!(
            lookup.snapshot().await,
            Err(ClientError::Transport(_))
        ));
        assert_eq!(
            script.calls(),
            [
                "query",
                "cancel_query",
                "instruments",
                "capabilities",
                "snapshot"
            ]
        );
        assert!(nothing_sent(&script.link(1)), "a lookup subscribes nothing");
    }

    #[tokio::test(start_paused = true)]
    async fn a_lookup_taken_from_an_ended_link_answers_ended() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let old = feed.lookup().expect("a link is up");

        script.link(1).end(LinkEnd::lost("the test hung up"));
        while link_state(&mut events).await != up(2) {}
        assert!(matches!(
            old.instruments(None).await,
            Err(ClientError::Ended(LinkEnd::Lost { .. }))
        ));
        let new = feed.lookup().expect("the next link is up");
        assert!(new.instruments(None).await.is_ok(), "a new one is taken");
    }

    #[tokio::test(start_paused = true)]
    async fn the_feed_holds_no_client_of_a_link_that_is_over() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let _answer = feed.subscribe(spec("A"));
        subscribe_sent(&script, 1).await;
        assert!(script.link(1).clients() >= 1);

        let lookup = feed.lookup().expect("a link is up");
        script.link(1).end(LinkEnd::lost("the test hung up"));
        until_up(&mut events, 2).await;
        settle().await;
        assert_eq!(script.link(1).clients(), 1, "the lookup still held");
        drop(lookup);
        assert_eq!(script.link(1).clients(), 0);

        script.link(2).unresponsive();
        until_up(&mut events, 3).await;
        settle().await;
        assert_eq!(script.link(2).clients(), 0, "a link the feed ended");

        close(&feed).await;
        assert_eq!(script.link(3).clients(), 0, "a closed feed's link");
    }

    /// Answer what the feed still asks of `link` as a daemon that holds pair
    /// `A` as it is, the consumer reading as the feed asks: the specs of the
    /// subscribes the feed sent, and the state the pair was last given, which
    /// is `last` when it was given none.
    async fn held_as_it_is(
        link: &ScriptedLink,
        events: &mut FeedEvents,
        mut last: Option<SubscriptionState>,
    ) -> (Vec<SubscriptionSpec>, Option<SubscriptionState>) {
        let mut asked = Vec::new();
        while let Ok(sent) = timeout(Duration::from_hours(1), link.next_request()).await {
            last = last_state(events).await.or(last);
            match sent {
                Sent::Subscribe(spec, reply) => {
                    asked.push(spec);
                    reply.refuse(refusal(Verdict::AlreadySo));
                }
                Sent::Unsubscribe(spec, _) => panic!("an unsubscribe: {spec:?}"),
            }
            last = last_state(events).await.or(last);
        }
        (asked, last)
    }

    /// The last state a pair is given among what the feed has to tell.
    async fn last_state(events: &mut FeedEvents) -> Option<SubscriptionState> {
        let told = states(&told_now(events).await);
        told.last().map(|(_, state)| *state)
    }

    /// Replace pair `A`'s spec with `next` on link 1, the daemon carrying the
    /// unsubscribe out, which says `Ended` on the stream, and holding `next`
    /// realtime. The consumer reads nothing.
    async fn replace_unread(script: &Script, feed: &Feed<ScriptedConnect>, next: SubscriptionSpec) {
        let link = script.link(1);
        let answer = feed.subscribe(next.clone());
        let (_, reply) = unsubscribe_sent(script, 1).await;
        link.push(told("A", SubscriptionState::Ended));
        reply.ok(());
        let (sent, reply) = subscribe_sent(script, 1).await;
        assert_eq!(sent, next);
        reply.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
        link.push(told("A", REALTIME));
    }

    #[tokio::test(start_paused = true)]
    async fn a_replaced_specs_ended_read_late_asks_again_and_the_pair_reads_the_daemons_latest() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        replace_unread(&script, &feed, backfill("A")).await;
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), SubscriptionState::Ended), (pair("A"), REALTIME)],
            "the replaced subscription's end, then the state of the one in its place"
        );

        let (asked, last) = held_as_it_is(&link, &mut events, Some(REALTIME)).await;
        assert_eq!(
            asked,
            [backfill("A")],
            "asked again once, with the new spec"
        );
        assert_eq!(last, Some(REALTIME), "the daemon's latest");
        assert_eq!(link.held(), [pair("A")]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_replaced_specs_ended_read_before_the_new_specs_answer_converges() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        let second = feed.subscribe(backfill("A"));
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        link.push(told("A", SubscriptionState::Ended));
        reply.ok(());
        let (_, reply) = subscribe_sent(&script, 1).await;
        // The consumer reads the stream after the subscribe is sent.
        assert_eq!(last_state(&mut events).await, Some(DOWN_REFUSED));
        reply.ok(opened());
        assert_eq!(resolved(second).await, Ok(held_opened()));
        assert_eq!(
            last_state(&mut events).await,
            Some(SubscriptionState::Ended),
            "the latest state read for the pair"
        );

        // Asked again, the daemon holds the pair and has said nothing since.
        let (asked, last) = held_as_it_is(&link, &mut events, None).await;
        assert_eq!(asked, [backfill("A")]);
        assert_eq!(
            last,
            Some(SubscriptionState::Pending),
            "held, so not ended: accepted and not yet known to be flowing"
        );
        link.push(told("A", SubscriptionState::Pending));
        link.push(told("A", REALTIME));
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), REALTIME)]
        );
        assert!(nothing_sent(&link));
    }

    #[tokio::test(start_paused = true)]
    async fn two_replaces_read_late_converge_on_the_last_spec() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        replace_unread(&script, &feed, backfill("A")).await;
        replace_unread(&script, &feed, spec("A")).await;
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        let (asked, last) = held_as_it_is(&link, &mut events, Some(REALTIME)).await;
        assert_eq!(asked, [spec("A")], "two ends read, asked again once");
        assert_eq!(last, Some(REALTIME));
        assert_eq!(link.held(), [pair("A")]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unsubscribe_carried_out_unanswered_and_asked_twice_converges() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        // Replace the spec, the consumer reading nothing. The daemon carries
        // the unsubscribe out and says `Ended`, and its answer is lost.
        let second = feed.subscribe(backfill("A"));
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        link.push(told("A", SubscriptionState::Ended));
        reply.fail(ClientError::timed_out());
        // Asked again on the backoff, the daemon holds nothing.
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        reply.refuse(Refusal::new(
            Code::NotSubscribed,
            Verdict::AlreadySo,
            "none",
        ));
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, backfill("A"));
        reply.ok(opened());
        assert_eq!(resolved(second).await, Ok(held_opened()));
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        let (asked, last) = held_as_it_is(&link, &mut events, Some(REALTIME)).await;
        assert_eq!(asked, [backfill("A")]);
        assert_eq!(last, Some(REALTIME));
        assert_eq!(link.held(), [pair("A")]);
    }

    #[tokio::test(start_paused = true)]
    async fn an_unsubscribe_and_a_subscribe_again_read_late_converge() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);

        feed.unsubscribe(&pair("A"));
        let again = feed.subscribe(spec("A"));
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        link.push(told("A", SubscriptionState::Ended));
        reply.ok(());
        subscribe_sent(&script, 1).await.1.ok(opened());
        assert_eq!(resolved(again).await, Ok(held_opened()));
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        let (asked, last) = held_as_it_is(&link, &mut events, Some(REALTIME)).await;
        assert_eq!(asked, [spec("A")]);
        assert_eq!(last, Some(REALTIME));
    }

    #[tokio::test(start_paused = true)]
    async fn the_ended_of_a_pair_unsubscribed_asks_nothing_and_the_pair_reads_nothing_further() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        feed.unsubscribe(&pair("A"));
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        link.push(told("A", SubscriptionState::Ended));
        reply.ok(());
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), SubscriptionState::Ended)],
            "the link's own event, forwarded as it is"
        );

        let asked = timeout(Duration::from_hours(1), link.next_request()).await;
        assert!(asked.is_err(), "nothing is sent for a pair not wanted");
        assert_eq!(states(&told_now(&mut events).await), []);
        assert_eq!(link.held(), []);
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_pair_asked_again_and_already_held_reads_pending_not_the_ended_before() {
        let script = Script::new();
        let (_feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", SubscriptionState::Ended));
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), SubscriptionState::Ended)]
        );

        let (_, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), DOWN_REFUSED)]
        );
        reply.refuse(refusal(Verdict::AlreadySo));
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), SubscriptionState::Pending)],
            "the session holds the pair, so the `Ended` closed an earlier subscription"
        );
        sleep(Duration::from_hours(1)).await;
        assert!(nothing_sent(&link), "a held pair is not asked again");

        // The subscription the session holds ends: that is read, and asked
        // about.
        link.push(told("A", SubscriptionState::Ended));
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), SubscriptionState::Ended)]
        );
        subscribe_sent(&script, 1).await.1.ok(opened());
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_pair_refused_later_then_already_so_reads_the_daemons_latest() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        replace_unread(&script, &feed, backfill("A")).await;
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        // The feed asks again for the `Ended` it read. The daemon is busy:
        // it refuses the ask and goes on holding the pair.
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, backfill("A"));
        reply.refuse(Refusal::new(
            Code::TimedOut,
            Verdict::Later,
            "no answer within the time the daemon allows",
        ));
        let told = told_now(&mut events).await;
        assert_eq!(link.held(), [pair("A")], "the daemon holds the pair");
        assert_eq!(answers(&told), [], "a busy daemon's refusal is no answer");
        let last = states(&told).last().map(|(_, state)| *state);

        // Asked again on the backoff, the daemon holds the pair as it did.
        let (asked, last) = held_as_it_is(&link, &mut events, last).await;
        assert_eq!(asked, [backfill("A")]);
        assert_eq!(link.held(), [pair("A")]);
        assert_eq!(last, Some(REALTIME), "the daemon's latest state");
    }

    #[tokio::test(start_paused = true)]
    async fn an_unsubscribe_and_subscribe_during_a_subscribe_reads_what_the_daemon_sent() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let first = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        let link = script.link(1);
        // The stream is ahead of the answer, and the consumer reads it.
        link.push(told("A", SubscriptionState::Pending));
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(DOWN_REFUSED));

        feed.unsubscribe(&pair("A"));
        let again = feed.subscribe(spec("A"));
        settle().await;
        assert_eq!(resolved(first).await, Err(NoAnswer::Withdrawn));
        // The daemon accepts the one subscribe it was sent, and says nothing
        // more of the pair.
        reply.ok(opened());
        assert_eq!(resolved(again).await, Ok(held_opened()));

        let last = last_state(&mut events).await.or(Some(DOWN_REFUSED));
        let (asked, last) = held_as_it_is(&link, &mut events, last).await;
        assert_eq!(asked, [], "the subscribe in flight was the spec's");
        assert_eq!(link.held(), [pair("A")], "the daemon holds the pair");
        assert_eq!(last, Some(REALTIME), "the pair reads what the daemon sent");
    }

    #[tokio::test(start_paused = true)]
    async fn an_ended_read_between_an_unsubscribe_and_a_subscribe_is_asked_about() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let first = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        let link = script.link(1);
        link.push(told("A", SubscriptionState::Pending));
        feed.unsubscribe(&pair("A"));
        assert_eq!(resolved(first).await, Err(NoAnswer::Withdrawn));
        // The daemon has accepted, its answer on its way, and the pair's
        // provider ends the subscription.
        link.push(told("A", SubscriptionState::Ended));
        assert_eq!(
            states(&told_now(&mut events).await).last(),
            Some(&(pair("A"), SubscriptionState::Ended)),
            "a pair not wanted is forwarded as it is"
        );
        let again = feed.subscribe(spec("A"));
        settle().await;
        reply.ok(opened());
        assert_eq!(resolved(again).await, Ok(held_opened()));
        assert_eq!(
            last_state(&mut events).await,
            Some(SubscriptionState::Ended),
            "the latest state the daemon sent for the pair"
        );

        let asked = timeout(Duration::from_hours(24), link.next_request()).await;
        assert!(
            matches!(asked, Ok(Sent::Subscribe(asked, _)) if asked == spec("A")),
            "the pair ended at the daemon, and is asked for again"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_dropped_answer_leaves_the_spec_wanted_and_the_other_calls_waiting() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let first = feed.subscribe(spec("A"));
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, spec("A"));
        for _ in 0..3 {
            drop(feed.subscribe(spec("A")));
        }
        let last = feed.subscribe(spec("A"));
        settle().await;
        let link = script.link(1);
        assert!(nothing_sent(&link), "one request for the spec");

        reply.ok(opened());
        assert_eq!(resolved(first).await, Ok(held_opened()));
        assert_eq!(resolved(last).await, Ok(held_opened()));
        assert_eq!(
            answers(&told_now(&mut events).await),
            [(pair("A"), Ok(held_opened()))]
        );
        assert_eq!(link.held(), [pair("A")]);
    }

    #[tokio::test(start_paused = true)]
    async fn one_stale_ended_is_asked_about_once_in_a_day() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));
        replace_unread(&script, &feed, backfill("A")).await;
        let mut last = last_state(&mut events).await;
        assert_eq!(last, Some(REALTIME), "the replaced spec's `Ended` is read");

        // The daemon holds the pair throughout, and says nothing more of it.
        let mut asks = 0;
        while let Ok(sent) = timeout(Duration::from_hours(24), link.next_request()).await {
            last = last_state(&mut events).await.or(last);
            match sent {
                Sent::Subscribe(_, reply) => reply.refuse(refusal(Verdict::AlreadySo)),
                Sent::Unsubscribe(spec, _) => panic!("an unsubscribe: {spec:?}"),
            }
            last = last_state(&mut events).await.or(last);
            asks += 1;
            assert!(asks <= 1, "asked {asks} times for one `Ended`");
        }
        assert_eq!(asks, 1);
        assert_eq!(last, Some(REALTIME), "it reads as it did");
        assert_eq!(link.held(), [pair("A")]);
    }

    #[tokio::test(start_paused = true)]
    async fn events_dropped_during_the_wait_after_a_relink_leave_the_next_link_read() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let answer = feed.subscribe(spec("A"));
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.refuse(refusal(Verdict::Relink));
        loop {
            match next(&mut events).await {
                Some(FeedEvent::Link(LinkState::Waiting { .. })) => break,
                Some(_) => {}
                None => panic!("the feed ended before it waited"),
            }
        }
        drop(events);

        subscribe_sent(&script, 2).await.1.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
        let link = script.link(2);
        let read = script.events_read();
        link.push(trade(1));
        link.push(told("A", SubscriptionState::Ended));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, spec("A"), "the ended pair is subscribed again");
        reply.ok(opened());
        assert_eq!(script.events_read(), read + 2, "the task reads the link");
        close(&feed).await;
        assert_eq!(script.streams_dropped(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn events_dropped_during_the_first_connect_leave_each_link_read_until_close() {
        let script = Script::new();
        let held = script.hold_next();
        let (feed, events) = open(&script);
        let answer = feed.subscribe(spec("A"));
        settle().await;
        drop(events);
        held.up();
        subscribe_sent(&script, 1).await.1.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));

        let link = script.link(1);
        link.push(told("A", SubscriptionState::Ended));
        subscribe_sent(&script, 1).await.1.ok(opened());
        link.end(LinkEnd::lost("gone"));
        subscribe_sent(&script, 2).await.1.ok(opened());
        script.link(2).push(told("A", SubscriptionState::Ended));
        let (_, reply) = subscribe_sent(&script, 2).await;

        let waiting = feed.subscribe(backfill("A"));
        close(&feed).await;
        drop(reply);
        assert_eq!(resolved(waiting).await, Err(NoAnswer::Withdrawn));
        assert_eq!(script.streams_dropped(), 2);
        assert_eq!(
            resolved(feed.subscribe(spec("A"))).await,
            Err(NoAnswer::Withdrawn)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_over_ask_answered_already_so_leaves_the_told_answer() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let answer = feed.subscribe(spec("A"));
        subscribe_sent(&script, 1).await.1.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
        let first = told_now(&mut events).await;
        assert_eq!(answers(&first), [(pair("A"), Ok(held_opened()))]);

        let link = script.link(1);
        link.push(told("A", SubscriptionState::Ended));
        told_now(&mut events).await;
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, spec("A"), "the feed asks of its own accord");
        reply.refuse(refusal(Verdict::AlreadySo));

        let after = told_now(&mut events).await;
        assert_eq!(answers(&after), [], "the answer told stands");
        assert_eq!(
            resolved(feed.subscribe(spec("A"))).await,
            Ok(held_opened()),
            "and is what a later subscribe of the spec resolves with"
        );
        assert!(nothing_sent(&link), "a held spec is not asked for");
    }

    #[tokio::test(start_paused = true)]
    async fn an_ended_read_while_a_held_pair_is_asked_again_is_asked_about_once_more() {
        let script = Script::new();
        let (_feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", SubscriptionState::Ended));
        told_now(&mut events).await;

        let (_, reply) = subscribe_sent(&script, 1).await;
        link.push(told("A", SubscriptionState::Ended));
        told_now(&mut events).await;
        reply.refuse(refusal(Verdict::AlreadySo));
        assert_eq!(
            last_state(&mut events).await,
            Some(SubscriptionState::Ended)
        );

        let (asked, last) = held_as_it_is(&link, &mut events, None).await;
        assert_eq!(asked, [spec("A")], "once for the end read since the ask");
        assert_eq!(last, Some(SubscriptionState::Pending));
    }

    #[tokio::test(start_paused = true)]
    async fn a_replaced_specs_answer_is_not_told_for_the_new_spec() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let first = feed.subscribe(spec("A"));
        subscribe_sent(&script, 1).await.1.ok(opened());
        assert_eq!(resolved(first).await, Ok(held_opened()));

        let mut second = feed.subscribe(backfill("A"));
        let (_, _unanswered) = unsubscribe_sent(&script, 1).await;
        let told = told_now(&mut events).await;
        assert!((&mut second).now_or_never().is_none(), "no answer yet");
        assert_eq!(
            answers(&told),
            [],
            "the current spec has no answer: the replaced spec's is told to nobody"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn with_its_events_dropped_an_ended_pair_is_subscribed_again() {
        let script = Script::new();
        let (_feed, events) = feed_holding(&script, &["A"]).await;
        drop(events);
        script.link(1).end(LinkEnd::lost("the test hung up"));
        subscribe_sent(&script, 2).await.1.ok(opened());
        settle().await;

        script.link(2).push(told("A", SubscriptionState::Ended));
        let asked_again = timeout(Duration::from_hours(1), script.link(2).next_request()).await;
        assert!(
            asked_again.is_ok(),
            "poll it, or drop it: an ended pair is subscribed again"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn with_its_events_dropped_the_feed_reads_out_its_links_stream() {
        let script = Script::new();
        let (_feed, events) = open(&script);
        settle().await;
        assert_eq!(script.links(), 1);
        script.link(1).push(trade(1));
        settle().await;
        assert_eq!(
            script.events_read(),
            0,
            "held and not polled: the consumer's"
        );

        drop(events);
        script.link(1).push(trade(2));
        settle().await;
        assert_eq!(script.events_read(), 2, "nothing is left unread");

        script.link(1).end(LinkEnd::lost("the test hung up"));
        settle().await;
        script.link(2).push(trade(1));
        settle().await;
        assert_eq!(script.events_read(), 3, "nor on the link that follows");
        assert_eq!(script.streams_dropped(), 1, "one stream at a time");
    }

    #[tokio::test(start_paused = true)]
    async fn events_dropped_while_read_leave_the_feed_reading_its_link() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        script.link(1).push(trade(1));
        told_now(&mut events).await;
        drop(events);

        script.link(1).push(told("A", SubscriptionState::Ended));
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, spec("A"), "the ended pair is subscribed again");
        reply.ok(opened());
        let answer = feed.subscribe(spec("B"));
        subscribe_sent(&script, 1).await.1.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
        close(&feed).await;
        assert_eq!(script.streams_dropped(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_limit_past_the_clock_keeps_the_feed_alive() {
        let script = Script::new();
        let policy = FeedPolicy {
            unresponsive_limit: Duration::MAX,
            ..FeedPolicy::default()
        };
        let (feed, mut events) = Feed::open(script.connect(), policy);
        assert_eq!(link_state(&mut events).await, up(1));
        script.link(1).unresponsive();
        assert_eq!(link_state(&mut events).await, silent(1));
        script.link(1).up();
        assert_eq!(link_state(&mut events).await, up(1));
        assert!(feed.lookup().is_ok());
    }

    #[tokio::test(start_paused = true)]
    async fn a_backoff_past_the_clock_keeps_the_feed_alive() {
        let script = Script::new();
        script.fail_health(ClientError::timed_out());
        let policy = FeedPolicy {
            backoff_start: Duration::MAX,
            backoff_cap: Duration::MAX,
            ..FeedPolicy::default()
        };
        let (feed, mut events) = Feed::open(script.connect(), policy);
        assert_eq!(link_state(&mut events).await, up(1));
        settle().await;
        let answer = feed.subscribe(spec("A"));
        subscribe_sent(&script, 1).await.1.ok(opened());
        assert_eq!(resolved(answer).await, Ok(held_opened()));
    }

    /// The daemon ends a held pair and the consumer, reading that `Ended`,
    /// subscribes another spec at once. The daemon answers the unsubscribe
    /// of an ended subscription `ok` and tells no second `Ended`. Which of
    /// the consumer's call and the noted end the task takes first is its
    /// select's choice, so the walk is made many times.
    #[tokio::test(start_paused = true)]
    async fn a_replace_on_reading_a_daemon_end_keeps_the_new_specs_end() {
        let mut stuck = 0;
        let mut unsubscribed = 0;
        let rounds = 40;
        for _ in 0..rounds {
            let script = Script::new();
            let (feed, mut events) = feed_holding(&script, &["A"]).await;
            let link = script.link(1);
            link.push(told("A", REALTIME));
            told_now(&mut events).await;

            link.push(told("A", SubscriptionState::Ended));
            let read = events.next().now_or_never().flatten();
            assert!(
                matches!(read, Some(FeedEvent::Market(_))),
                "the end is read: {read:?}"
            );
            let second = feed.subscribe(backfill("A"));
            let sent = timeout(TOO_LONG, link.next_request()).await.expect("sent");
            let reply = match sent {
                Sent::Unsubscribe(_, reply) => {
                    unsubscribed += 1;
                    reply.ok(());
                    subscribe_sent(&script, 1).await.1
                }
                Sent::Subscribe(_, reply) => reply,
            };
            reply.ok(opened());
            assert_eq!(resolved(second).await, Ok(held_opened()));
            link.push(told("A", REALTIME));
            told_now(&mut events).await;

            // The daemon ends the new spec's subscription.
            link.push(told("A", SubscriptionState::Ended));
            let ended = states(&told_now(&mut events).await)
                .iter()
                .any(|(_, state)| *state == SubscriptionState::Ended);
            let asked_again = timeout(Duration::from_hours(1), link.next_request()).await;
            if !ended || asked_again.is_err() {
                stuck += 1;
            }
            close(&feed).await;
        }
        assert_eq!(
            stuck, 0,
            "of {rounds} feeds ({unsubscribed} sent an unsubscribe), {stuck} neither told the \
             new spec's `Ended` nor subscribed it again"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn events_dropped_on_an_ended_links_tail_let_its_stream_go() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let held = script.hold_next();
        script.link(1).end(LinkEnd::lost("the test hung up"));
        settle().await;
        drop(events);
        settle().await;
        assert_eq!(
            script.streams_dropped(),
            1,
            "the ended link's stream is let go once nothing reads it"
        );
        held.up();
        made(&script, 2).await;
        settle().await;
        script.link(2).push(trade(1));
        settle().await;
        assert_eq!(script.events_read(), 1, "the task reads link 2");
        assert_eq!(script.streams_dropped(), 1);
        close(&feed).await;
    }

    #[tokio::test(start_paused = true)]
    async fn events_dropped_before_they_come_to_an_ended_link_let_its_stream_go() {
        let script = Script::new();
        let (feed, events) = open(&script);
        settle().await;
        let held = script.hold_next();
        script.link(1).end(LinkEnd::lost("the test hung up"));
        settle().await;
        drop(events);
        assert_eq!(script.streams_dropped(), 1);
        held.up();
        made(&script, 2).await;
        settle().await;
        script.link(2).push(trade(1));
        settle().await;
        assert_eq!(script.events_read(), 1, "the task reads link 2");
        close(&feed).await;
    }

    /// A daemon whose provider has nothing else asked of it reads `Idle`,
    /// `Connecting` while an open of the pair is in flight, and `Idle` again
    /// once the open is refused for good: each ask of the feed moves the
    /// provider's state twice, and the second move is read after the refusal.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_for_good_is_asked_again_by_the_health_its_own_ask_moved_on_the_backoff() {
        let script = Script::new();
        let (feed, _events) = open(&script);
        let _answer = feed.subscribe(spec("A"));
        let link = made(&script, 1).await;
        settle().await;
        link.tell_health(health(&[("alpaca", ProviderState::Idle)]));
        let refused = || Refusal::new(Code::ProviderRefused, Verdict::Refused, "no such symbol");

        let mut waits = Vec::new();
        let mut refused_at = None::<Instant>;
        while waits.len() < 9 {
            let sent = timeout(TOO_LONG, link.next_request()).await;
            let Sent::Subscribe(_, reply) = sent.expect("the pair is asked for") else {
                panic!("an unsubscribe");
            };
            waits.extend(refused_at.map(|at| at.elapsed()));
            // The daemon's health tick falls during the open.
            sleep(ms(700)).await;
            link.tell_health(health(&[("alpaca", ProviderState::Connecting)]));
            sleep(ms(600)).await;
            reply.refuse(refused());
            refused_at = Some(Instant::now());
            // The next tick: nothing of the provider is asked for.
            sleep(ms(700)).await;
            link.tell_health(health(&[("alpaca", ProviderState::Idle)]));
        }
        assert_eq!(
            waits,
            [
                700, 1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000, 30_000
            ]
            .map(ms),
            "each ask waits the pair's next step after the refusal, or the change"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_links_events_are_told_within_an_epoch_the_consumer_was_told_of() {
        let script = Script::new();
        let (_feed, mut events) = feed_holding(&script, &["A"]).await;
        script.link(1).push(trade(57));
        let told = told_now(&mut events).await;
        assert_eq!(told, [FeedEvent::Market(trade(57))]);

        // The consumer reads nothing while link 1 ends, link 2 comes up,
        // holds the pair, sends a trade, and ends.
        let held = script.hold_next();
        script.link(1).end(LinkEnd::lost("the daemon died"));
        settle().await;
        held.up();
        subscribe_sent(&script, 2).await.1.ok(opened());
        script.link(2).push(trade(1));
        let _third = script.hold_next();
        script.link(2).end(LinkEnd::lost("the daemon died again"));

        let told = told_now(&mut events).await;
        assert_eq!(
            told[..3],
            [
                FeedEvent::Link(up(2)),
                FeedEvent::Market(trade(1)),
                FeedEvent::Link(LinkState::Connecting { attempt: 1 }),
            ],
            "link 2's trade follows its `Up`, and the next state the trade"
        );
        assert_eq!(states(&told[3..]), [(pair("A"), DOWN_LINK)]);
        assert_eq!(told.len(), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn err_is_told_for_a_pair_the_daemon_may_hold_only_once_it_is_unsubscribed() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        let link = script.link(1);
        let mut answer = feed.subscribe(spec("A"));
        subscribe_sent(&script, 1)
            .await
            .1
            .fail(ClientError::timed_out());
        // The daemon carried it out, and says so on the stream.
        link.push(told("A", SubscriptionState::Pending));
        link.push(told("A", REALTIME));
        assert_eq!(
            states(&told_now(&mut events).await),
            [(pair("A"), DOWN_REFUSED)]
        );

        // Asked again, it is refused for good while the session holds the
        // pair: the feed lets the pair go before it tells the refusal.
        let no = refusal(Verdict::Refused);
        subscribe_sent(&script, 1).await.1.refuse(no.clone());
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        assert_eq!(told_now(&mut events).await, [], "nothing is told yet");
        assert!((&mut answer).now_or_never().is_none(), "nor answered");
        link.push(told("A", SubscriptionState::Ended));
        reply.ok(());

        assert_eq!(resolved(answer).await, Err(NoAnswer::Refused(no.clone())));
        assert_eq!(
            told_now(&mut events).await,
            [FeedEvent::Subscription {
                pair: pair("A"),
                answer: Err(no),
            }],
            "the pair reads `Down {{ Refused }}` as it did"
        );
        sleep(Duration::from_hours(1)).await;
        assert!(nothing_sent(&link), "it waits as a refused pair does");
        assert!(nothing(&mut events));
    }

    #[tokio::test(start_paused = true)]
    async fn the_links_schedule_starts_over_when_a_link_that_came_up_ends_for_no_verdict() {
        let script = Script::new();
        for _ in 0..4 {
            script.fail_next(down());
        }
        let (feed, mut events) = open(&script);
        until_up(&mut events, 1).await;
        let _answer = feed.subscribe(spec("A"));
        let waiting = |told: &[FeedEvent]| match link_states(told).last() {
            Some(LinkState::Waiting { retry_in, .. }) => *retry_in,
            other => panic!("not waiting: {other:?}"),
        };

        let relink = || refusal(Verdict::Relink);
        subscribe_sent(&script, 1).await.1.refuse(relink());
        assert_eq!(
            waiting(&told_now(&mut events).await),
            ms(8_000),
            "a link coming up does not start the schedule over: \
             four failed connects, then the link a verdict ended"
        );
        subscribe_sent(&script, 2).await.1.refuse(relink());
        assert_eq!(waiting(&told_now(&mut events).await), ms(16_000));

        // Link 3 ends of its own: link 4 follows at once, and the schedule
        // starts over.
        let (_, reply) = subscribe_sent(&script, 3).await;
        let lost = Instant::now();
        script.link(3).end(LinkEnd::lost("the test hung up"));
        drop(reply);
        subscribe_sent(&script, 4).await.1.refuse(relink());
        assert!(lost.elapsed() <= ms(1), "no wait after a lost link");
        assert_eq!(waiting(&told_now(&mut events).await), ms(500));
    }

    /// A waker that counts how often it is woken.
    struct Woken(AtomicUsize);

    impl Woken {
        fn new() -> Arc<Self> {
            Arc::new(Self(AtomicUsize::new(0)))
        }

        fn times(&self) -> usize {
            self.0.load(Ordering::SeqCst)
        }
    }

    impl ArcWake for Woken {
        fn wake_by_ref(arc_self: &Arc<Self>) {
            arc_self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Park a poll of `events`, which has nothing to tell; do `cause`; let
    /// the feed's task run; and say whether the parked poll was woken, and
    /// what the feed then tells.
    async fn parked(events: &mut FeedEvents, cause: impl FnOnce()) -> (bool, Vec<FeedEvent>) {
        let woken = Woken::new();
        let waker = waker(Arc::clone(&woken));
        let mut cx = Context::from_waker(&waker);
        assert!(
            events.poll_next_unpin(&mut cx).is_pending(),
            "something was left to tell before the cause"
        );
        cause();
        settle().await;
        let said = std::iter::from_fn(|| events.next().now_or_never().flatten()).collect();
        (woken.times() > 0, said)
    }

    #[tokio::test(start_paused = true)]
    async fn a_parked_consumer_is_woken_by_each_kind_of_news() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        told_now(&mut events).await;

        let (woken, said) = parked(&mut events, || link.push(trade(1))).await;
        assert!(woken, "a link's event");
        assert_eq!(said, [FeedEvent::Market(trade(1))]);

        let (woken, said) = parked(&mut events, || link.push(told("A", REALTIME))).await;
        assert!(woken, "a pair's state from the daemon");
        assert_eq!(states(&said), [(pair("A"), REALTIME)]);

        let (woken, said) = parked(&mut events, || link.unresponsive()).await;
        assert!(woken, "an unresponsive link");
        assert_eq!(link_states(&said), [silent(1)]);
        assert_eq!(states(&said), [(pair("A"), DOWN_LINK)]);

        let (woken, said) = parked(&mut events, || link.up()).await;
        assert!(woken, "a link that recovers");
        assert_eq!(link_states(&said), [up(1)]);
        assert_eq!(states(&said), [(pair("A"), REALTIME)]);

        let connected = health(&[("alpaca", ProviderState::Connected)]);
        let (woken, said) = parked(&mut events, || link.tell_health(connected)).await;
        assert!(woken, "a provider's health");
        assert_eq!(provider_states(&said).len(), 1);

        // A pair wanted: its state is the feed's to add.
        let (woken, said) = parked(&mut events, || drop(feed.subscribe(spec("B")))).await;
        assert!(woken, "a pair wanted");
        assert_eq!(states(&said), [(pair("B"), DOWN_REFUSED)]);
        let (_, reply) = subscribe_sent(&script, 1).await;

        // A refusal: an answer and no change of state.
        let later = refusal(Verdict::Later);
        let (woken, said) = parked(&mut events, || reply.refuse(later.clone())).await;
        assert!(woken, "an answer that changes no state");
        assert_eq!(answers(&said), [(pair("B"), Err(later))]);
        assert_eq!(said.len(), 1);

        // The retry is accepted with a state already read: answer and state.
        let (_, reply) = subscribe_sent(&script, 1).await;
        link.push(told("B", REALTIME));
        told_now(&mut events).await;
        let (woken, said) = parked(&mut events, || reply.ok(opened())).await;
        assert!(woken, "an acceptance");
        assert_eq!(answers(&said), [(pair("B"), Ok(held_opened()))]);
        assert_eq!(states(&said), [(pair("B"), REALTIME)]);

        // An `Ended` read, asked about, answered `AlreadySo`: `Pending`.
        link.push(told("B", SubscriptionState::Ended));
        told_now(&mut events).await;
        let (_, reply) = subscribe_sent(&script, 1).await;
        told_now(&mut events).await;
        let already = refusal(Verdict::AlreadySo);
        let (woken, said) = parked(&mut events, || reply.refuse(already)).await;
        assert!(woken, "a pair already held");
        assert_eq!(states(&said), [(pair("B"), SubscriptionState::Pending)]);

        // The link's end, and the next link.
        let held = script.hold_next();
        let lost = LinkEnd::lost("the test hung up");
        let (woken, said) = parked(&mut events, || link.end(lost)).await;
        assert!(woken, "the link's end");
        assert_eq!(link_states(&said), [LinkState::Connecting { attempt: 1 }]);
        let (woken, said) = parked(&mut events, || held.up()).await;
        assert!(woken, "the next link");
        assert_eq!(link_states(&said), [up(2)]);

        // The feed's end.
        let woken = Woken::new();
        let waker = waker(Arc::clone(&woken));
        let mut cx = Context::from_waker(&waker);
        while let Poll::Ready(Some(_)) = events.poll_next_unpin(&mut cx) {}
        close(&feed).await;
        assert!(woken.times() > 0, "the feed's end");
        assert!(ends(&mut events).await, "the events end");
    }

    /// Read `events` to their end: `false` when they do not end within two
    /// hundred events.
    async fn ends(events: &mut FeedEvents) -> bool {
        for _ in 0..200 {
            if next(events).await.is_none() {
                return true;
            }
        }
        false
    }

    #[tokio::test(start_paused = true)]
    async fn requests_in_flight_when_a_link_ends_or_the_feed_closes_are_nobodys_answer() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        let symbols = ["A", "B", "C"];
        let mut calls: Vec<Answer> = symbols.iter().map(|s| feed.subscribe(spec(s))).collect();

        // Link 1: all three in flight; B's is answered `Relink`. The other
        // two replies are kept, and answered once link 2 is up.
        let mut stale = Vec::new();
        for _ in symbols {
            let (sent, reply) = subscribe_sent(&script, 1).await;
            if sent == spec("B") {
                reply.refuse(refusal(Verdict::Relink));
            } else {
                stale.push(reply);
            }
        }
        // Link 2, after the wait: all three asked again, once each. The
        // health ask of link 2 fails as the link ends.
        script.fail_health(ClientError::Ended(LinkEnd::lost("gone")));
        let mut second = Vec::new();
        for _ in symbols {
            second.push(subscribe_sent(&script, 2).await);
        }
        let mut asked: Vec<_> = second.iter().map(|(sent, _)| sent.clone()).collect();
        asked.sort_by_key(|spec| spec.instrument.symbol().to_owned());
        assert_eq!(asked, symbols.map(spec));
        // Link 1's replies come: they are nobody's.
        for reply in stale {
            reply.ok(opened());
        }
        settle().await;
        for call in &mut calls {
            assert!(call.now_or_never().is_none(), "no answer yet");
        }
        assert!(nothing_sent(&script.link(2)));

        // Link 2 ends of its own with all three in flight, its replies kept.
        script.link(2).end(LinkEnd::lost("the test hung up"));
        let mut third = Vec::new();
        for _ in symbols {
            third.push(subscribe_sent(&script, 3).await);
        }
        for (_, reply) in second {
            reply.refuse(refusal(Verdict::Refused));
        }
        settle().await;
        for call in &mut calls {
            let unanswered = call.now_or_never().is_none();
            assert!(unanswered, "link 2's refusals are nobody's");
        }
        // A answered on link 3; B and C in flight when the feed closes.
        let mut held_back = Vec::new();
        for (sent, reply) in third {
            if sent == spec("A") {
                reply.ok(opened());
            } else {
                held_back.push(reply);
            }
        }
        settle().await;
        let more = feed.subscribe(spec("C"));
        close(&feed).await;
        let mut resolved_with = Vec::new();
        for call in calls {
            resolved_with.push(resolved(call).await);
        }
        assert_eq!(
            resolved_with,
            [
                Ok(held_opened()),
                Err(NoAnswer::Withdrawn),
                Err(NoAnswer::Withdrawn)
            ]
        );
        assert_eq!(resolved(more).await, Err(NoAnswer::Withdrawn));
        let late = feed.subscribe(spec("A"));
        assert_eq!(resolved(late).await, Err(NoAnswer::Withdrawn));
        drop(held_back);
        assert!(ends(&mut events).await, "the events end");
        assert_eq!(script.links(), 3, "no link after the close");
    }

    #[tokio::test(start_paused = true)]
    async fn the_last_handle_dropped_with_requests_in_flight_ends_the_feed() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        let first = feed.subscribe(spec("A"));
        let second = feed.clone().subscribe(spec("B"));
        let a = subscribe_sent(&script, 1).await;
        let b = subscribe_sent(&script, 1).await;
        drop(feed);
        assert_eq!(resolved(first).await, Err(NoAnswer::Withdrawn));
        assert_eq!(resolved(second).await, Err(NoAnswer::Withdrawn));
        a.1.ok(opened());
        b.1.ok(opened());
        assert!(ends(&mut events).await, "the events end");
        assert!(script.link(1).closed(), "the link's client is closed");
    }

    /// What a consumer reads of pair `A` on the link's stream.
    #[derive(Debug, PartialEq)]
    enum Read {
        State(SubscriptionState),
        /// A gap whose span is not known.
        Gap,
        /// A trade, by its `source_ts`.
        Data(i64),
    }

    /// The market events among `told`, in order.
    fn reads(told: &[FeedEvent]) -> Vec<Read> {
        let read = |event: &FeedEvent| match event {
            FeedEvent::Market(MarketEvent::Control(Control { kind, .. })) => match kind {
                ControlKind::Stream { state, .. } => Some(Read::State(*state)),
                ControlKind::Gap { span: None, .. } => Some(Read::Gap),
                other => panic!("not read here: {other:?}"),
            },
            FeedEvent::Market(MarketEvent::Trade(trade)) => Some(Read::Data(trade.source_ts.0)),
            _ => None,
        };
        told.iter().filter_map(read).collect()
    }

    /// A trade of pair `A` at `source_ts`.
    fn trade_at(source_ts: i64) -> MarketEvent {
        crate::feed::fake::trade_at(&pair("A"), source_ts)
    }

    /// What an accepted subscribe of [`backfill_from`] opens.
    fn backfill_opened(from: i64) -> Subscribed {
        Subscribed::created(LiveScope::backfill(Timestamp(from)))
    }

    /// Accept the next request of link `number`, which is the subscribe of
    /// pair `A`'s backfill from `from`.
    async fn accept_backfill(script: &Script, number: u32, from: i64) {
        let (sent, reply) = subscribe_sent(script, number).await;
        assert_eq!(sent, backfill_from(from));
        reply.ok(backfill_opened(from));
    }

    /// A feed whose pair `A` backfills from 10 on link 1 and was given a
    /// trade at 250, everything told so far read.
    async fn backfilling(script: &Script) -> (Feed<ScriptedConnect>, FeedEvents) {
        let (feed, mut events) = open(script);
        assert_eq!(link_state(&mut events).await, up(1));
        drop(feed.subscribe(backfill_from(10)));
        accept_backfill(script, 1, 10).await;
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(250));
        let told = told_now(&mut events).await;
        assert_eq!(reads(&told).last(), Some(&Read::Data(250)));
        (feed, events)
    }

    #[tokio::test(start_paused = true)]
    async fn a_feed_replays_a_backfill_on_the_next_link() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        script.link(1).end(LinkEnd::lost("the test hung up"));
        accept_backfill(&script, 2, 251).await;
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(300));

        let told = told_now(&mut events).await;
        assert_eq!(
            reads(&told),
            [
                Read::State(SubscriptionState::Pending),
                Read::Gap,
                Read::Data(300)
            ],
            "the pair's state, the gap, then the subscription's data"
        );
        assert_eq!(
            answers(&told),
            [(pair("A"), Ok(Held::Opened(backfill_opened(251))))],
            "where the replay started is told"
        );
        assert_eq!(script.link(2).subscribes(), [backfill_from(251)]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_feed_whose_events_are_not_read_replays_from_the_same_point() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        script.link(1).end(LinkEnd::lost("the test hung up"));
        accept_backfill(&script, 2, 251).await;
        script.link(2).push(told("A", REALTIME));
        script.link(2).push(trade_at(300));
        settle().await;
        script.link(2).end(LinkEnd::lost("the test hung up"));
        accept_backfill(&script, 3, 251).await;
        assert_eq!(
            script.link(3).subscribes(),
            [backfill_from(251)],
            "nothing was given on link 2"
        );

        script.link(3).push(told("A", SubscriptionState::Pending));
        script.link(3).push(trade_at(400));
        let told = told_now(&mut events).await;
        assert_eq!(
            reads(&told),
            [
                Read::State(SubscriptionState::Pending),
                Read::Gap,
                Read::Data(400)
            ],
            "one gap, and link 2's stream is dropped unread"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_feed_whose_events_are_dropped_replays_as_given() {
        let script = Script::new();
        let (feed, events) = open(&script);
        drop(events);
        drop(feed.subscribe(backfill_from(10)));
        accept_backfill(&script, 1, 10).await;
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(250));
        settle().await;
        assert_eq!(script.events_read(), 2, "read by the feed, given to nobody");

        script.link(1).end(LinkEnd::lost("the test hung up"));
        accept_backfill(&script, 2, 10).await;
        assert_eq!(script.link(2).subscribes(), [backfill_from(10)]);
    }

    #[tokio::test(start_paused = true)]
    async fn the_tail_read_late_is_replayed() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        script.link(1).push(trade_at(260));
        script.link(1).end(LinkEnd::lost("the test hung up"));
        accept_backfill(&script, 2, 251).await;
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(260));
        script.link(2).push(trade_at(300));

        let told = told_now(&mut events).await;
        assert_eq!(
            reads(&told),
            [
                Read::Data(260),
                Read::State(SubscriptionState::Pending),
                Read::Gap,
                Read::Data(260),
                Read::Data(300)
            ],
            "given once from the tail, and again by the replay"
        );
        assert_eq!(
            script.link(2).subscribes(),
            [backfill_from(251)],
            "the point the feed had when the link came up"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_replay_refused_as_too_old_goes_live_and_tells_its_answer() {
        for code in [Code::BackfillTooOld, Code::BackfillNotInPast] {
            let script = Script::new();
            let (_feed, mut events) = backfilling(&script).await;

            script.refuse_next_subscribe(code);
            script.link(1).end(LinkEnd::lost("the test hung up"));
            let started = Instant::now();
            let (sent, reply) = subscribe_sent(&script, 2).await;
            assert_eq!(sent, spec("A").without_seed(), "{code:?}");
            assert_eq!(started.elapsed(), ms(1), "at once: no step of the backoff");
            let live = Subscribed::created(LiveScope::unseeded());
            reply.ok(live);
            script.link(2).push(told("A", SubscriptionState::Pending));
            script.link(2).push(trade_at(300));

            let told = told_now(&mut events).await;
            assert_eq!(
                answers(&told),
                [(pair("A"), Ok(Held::Opened(live)))],
                "{code:?}: the refusal is no answer"
            );
            assert_eq!(
                reads(&told),
                [
                    Read::State(SubscriptionState::Pending),
                    Read::Gap,
                    Read::Data(300)
                ]
            );
            assert_eq!(
                script.link(2).subscribes(),
                [backfill_from(251), spec("A").without_seed()]
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscribe_that_timed_out_and_took_effect_on_a_new_link_tells_the_gap() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (_, reply) = subscribe_sent(&script, 2).await;
        reply.fail(ClientError::TimedOut);
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(251), "the spec settled for the link");
        reply.refuse(refusal(Verdict::AlreadySo));
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(300));

        let told = told_now(&mut events).await;
        assert_eq!(
            reads(&told),
            [
                Read::State(SubscriptionState::Pending),
                Read::Gap,
                Read::Data(300)
            ],
            "the link's session started empty: a subscription was opened"
        );
        assert_eq!(answers(&told), [], "the answer told for the spec stands");
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_pair_asked_again_on_its_link_and_already_held_is_told_no_gap() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        script.link(1).push(told("A", SubscriptionState::Ended));
        assert_eq!(
            reads(&told_now(&mut events).await),
            [Read::State(SubscriptionState::Ended)]
        );
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, backfill_from(10), "the spec settled for the link");
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(300));
        reply.refuse(refusal(Verdict::AlreadySo));

        let told = told_now(&mut events).await;
        assert_eq!(
            reads(&told),
            [
                Read::State(SubscriptionState::Pending),
                Read::State(REALTIME),
                Read::Data(300)
            ],
            "the subscription that was read goes on"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn data_read_before_the_answer_follows_the_gap_and_the_state_follows_the_answer() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(251));
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(300));
        assert_eq!(
            reads(&told_now(&mut events).await),
            [Read::State(DOWN_REFUSED), Read::Gap, Read::Data(300)],
            "no answer yet: the pair reads so, and the gap goes before the data"
        );

        reply.ok(backfill_opened(251));
        script.link(2).push(trade_at(301));
        let told = told_now(&mut events).await;
        assert_eq!(
            reads(&told),
            [Read::State(SubscriptionState::Pending), Read::Data(301)],
            "the state follows the answer, with no second gap"
        );
        assert_eq!(
            answers(&told),
            [(pair("A"), Ok(Held::Opened(backfill_opened(251))))]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_trade_sharing_the_last_given_source_ts_is_not_replayed() {
        // Two trades at 250 and one at 300 in the provider's history; link 1
        // was lost after the first at 250 was given. The daemon replays what
        // is at or after the start it is sent.
        let history = [250_i64, 250, 300];
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(251), "1 ns after the last given");
        let from = sent.scope.backfill_from().expect("a backfill");
        reply.ok(Subscribed::created(sent.scope));
        script.link(2).push(told("A", SubscriptionState::Pending));
        for at in history.into_iter().filter(|at| *at >= from.0) {
            script.link(2).push(trade_at(at));
        }
        assert_eq!(
            reads(&told_now(&mut events).await),
            [
                Read::State(SubscriptionState::Pending),
                Read::Gap,
                Read::Data(300)
            ],
            "the second trade at 250 is not replayed, and nothing later is skipped"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_replaced_specs_data_read_late_is_not_the_new_specs() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        // A live trade of the old spec, not read yet.
        link.push(trade_at(1_000));
        let answer = feed.subscribe(backfill_from(500));
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        reply.ok(());
        accept_backfill(&script, 1, 500).await;
        assert_eq!(
            resolved(answer).await,
            Ok(Held::Opened(backfill_opened(500)))
        );
        // The consumer catches up: the old spec's trade. None of the
        // backfill's history has arrived when the link is lost.
        let told = told_now(&mut events).await;
        assert_eq!(reads(&told), [Read::Data(1_000)]);
        link.end(LinkEnd::lost("the test hung up"));

        let (sent, _reply) = subscribe_sent(&script, 2).await;
        assert_eq!(
            sent,
            backfill_from(500),
            "nothing of the backfill from 500 was given"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_specs_data_counts_once_the_replaced_subscriptions_ended_is_read() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(trade_at(1_000));
        drop(feed.subscribe(backfill_from(500)));
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        link.push(told("A", SubscriptionState::Ended));
        reply.ok(());
        accept_backfill(&script, 1, 500).await;
        link.push(told("A", SubscriptionState::Pending));
        link.push(trade_at(600));

        let told = told_now(&mut events).await;
        assert_eq!(
            reads(&told),
            [
                Read::Data(1_000),
                Read::State(SubscriptionState::Ended),
                Read::State(SubscriptionState::Pending),
                Read::Data(600)
            ]
        );
        link.end(LinkEnd::lost("the test hung up"));
        let (sent, _reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(601), "after the backfill's own trade");
    }

    #[tokio::test(start_paused = true)]
    async fn data_of_a_replaced_spec_that_had_no_answer_is_not_the_new_specs() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        drop(feed.subscribe(spec("A")));
        // The subscribe takes effect, and its answer is lost.
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.fail(ClientError::TimedOut);
        script.link(1).push(trade_at(1_000));

        let answer = feed.subscribe(backfill_from(500));
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        reply.ok(());
        accept_backfill(&script, 1, 500).await;
        assert_eq!(
            resolved(answer).await,
            Ok(Held::Opened(backfill_opened(500)))
        );
        let told = told_now(&mut events).await;
        assert!(reads(&told).contains(&Read::Data(1_000)), "{told:?}");
        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (sent, _reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(500));
    }

    #[tokio::test(start_paused = true)]
    async fn the_tail_of_a_link_that_held_a_replaced_spec_is_not_the_new_specs() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        script.link(1).push(trade_at(1_000));
        script.link(1).end(LinkEnd::lost("the test hung up"));

        // Link 2 holds the old spec, then the new one, before the consumer
        // reads link 1's tail.
        subscribe_sent(&script, 2).await.1.ok(opened());
        let answer = feed.subscribe(backfill_from(500));
        let (_, reply) = unsubscribe_sent(&script, 2).await;
        reply.ok(());
        accept_backfill(&script, 2, 500).await;
        assert_eq!(
            resolved(answer).await,
            Ok(Held::Opened(backfill_opened(500)))
        );
        let told = told_now(&mut events).await;
        assert_eq!(reads(&told).first(), Some(&Read::Data(1_000)), "{told:?}");
        script.link(2).end(LinkEnd::lost("the test hung up"));
        let (sent, _reply) = subscribe_sent(&script, 3).await;
        assert_eq!(sent, backfill_from(500), "link 1 gave the old spec's data");
    }

    #[tokio::test(start_paused = true)]
    async fn a_subscribe_after_an_ended_that_timed_out_and_took_effect_tells_the_gap() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        script.link(1).push(told("A", SubscriptionState::Ended));
        assert_eq!(
            reads(&told_now(&mut events).await),
            [Read::State(SubscriptionState::Ended)]
        );
        // The subscribe opens a new subscription, and its answer is lost.
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.fail(ClientError::TimedOut);
        script.link(1).push(told("A", SubscriptionState::Pending));
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(900));
        let mut told = told_now(&mut events).await;
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.refuse(refusal(Verdict::AlreadySo));
        told.extend(told_now(&mut events).await);
        assert_eq!(
            reads(&told),
            [
                Read::State(DOWN_REFUSED),
                Read::Data(900),
                Read::State(REALTIME),
                Read::Gap
            ],
            "the subscription is known by its answer, and the gap follows the state"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn already_so_after_a_stale_ended_and_a_subscribe_left_unanswered_tells_a_spare_gap() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        // The `Ended` closed no subscription the session holds, and the
        // subscribe that follows it opens nothing: its answer is lost.
        script.link(1).push(told("A", SubscriptionState::Ended));
        told_now(&mut events).await;
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.fail(ClientError::TimedOut);
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(900));
        let mut told = told_now(&mut events).await;
        let (_, reply) = subscribe_sent(&script, 1).await;
        reply.refuse(refusal(Verdict::AlreadySo));
        told.extend(told_now(&mut events).await);
        assert_eq!(
            reads(&told),
            [
                Read::State(DOWN_REFUSED),
                Read::Data(900),
                Read::State(REALTIME),
                Read::Gap
            ],
            "the stream reads as it does when the subscribe opened a subscription"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_second_subscription_on_a_link_whose_first_was_read_unanswered_tells_its_gap() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        // On link 2 a subscribe takes effect with its answer lost, and the
        // daemon ends the subscription it opened.
        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (_, reply) = subscribe_sent(&script, 2).await;
        reply.fail(ClientError::TimedOut);
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(300));
        script.link(2).push(told("A", SubscriptionState::Ended));
        assert_eq!(
            reads(&told_now(&mut events).await),
            [Read::State(DOWN_REFUSED), Read::Gap, Read::Data(300)],
            "the first subscription of link 2"
        );

        // The ask made again is accepted: a second subscription.
        let (sent, reply) = subscribe_sent(&script, 2).await;
        reply.ok(Subscribed::created(sent.scope));
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(500));
        assert_eq!(
            reads(&told_now(&mut events).await),
            [
                Read::State(SubscriptionState::Ended),
                Read::Gap,
                Read::State(SubscriptionState::Pending),
                Read::Data(500)
            ],
            "the first one's end, read before the answer, then the second's gap"
        );
    }

    /// A backfill refused for where it starts was answered: the live
    /// subscription asked in its place, read before its own acceptance, is
    /// the one accepted, and tells the one gap.
    #[tokio::test(start_paused = true)]
    async fn the_fall_back_to_live_tells_one_gap_for_its_subscription() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;
        script.refuse_next_subscribe(Code::BackfillTooOld);
        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, spec("A").without_seed());
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(300));
        let mut all = told_now(&mut events).await;
        assert_eq!(
            reads(&all),
            [Read::State(DOWN_REFUSED), Read::Gap, Read::Data(300)],
            "as on a link with no fall-back"
        );
        reply.ok(Subscribed::created(LiveScope::unseeded()));
        script.link(2).push(trade_at(301));
        all.extend(told_now(&mut events).await);
        let gaps = reads(&all).iter().filter(|r| **r == Read::Gap).count();
        assert_eq!(gaps, 1, "one subscription on link 2: {:?}", reads(&all));
    }

    /// A subscribe accepted for a spec that was replaced while it was in
    /// flight was answered: `AlreadySo` for the spec that took its place
    /// tells no gap.
    #[tokio::test(start_paused = true)]
    async fn already_so_after_a_subscribe_answered_for_a_replaced_spec_tells_no_gap() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        drop(feed.subscribe(spec("A")));
        let (_, first) = subscribe_sent(&script, 1).await;
        // Replaced while in flight; the first subscribe is then answered.
        drop(feed.subscribe(backfill_from(10)));
        settle().await;
        first.ok(opened());
        let (_, unsubscribe) = unsubscribe_sent(&script, 1).await;
        unsubscribe.ok(());
        accept_backfill(&script, 1, 10).await;
        settle().await;
        // The replaced subscription's end, then the new one's state and data.
        script.link(1).push(told("A", SubscriptionState::Ended));
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(100));
        let mut all = told_now(&mut events).await;
        assert_eq!(reads(&all).last(), Some(&Read::Data(100)));
        // The `Ended` read is asked about: the daemon holds the pair.
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, backfill_from(10));
        reply.refuse(refusal(Verdict::AlreadySo));
        script.link(1).push(trade_at(101));
        all.extend(told_now(&mut events).await);
        assert!(
            !reads(&all).contains(&Read::Gap),
            "every subscribe was answered, and one subscription goes on: {:?}",
            reads(&all)
        );
    }

    /// A pair subscribed, unsubscribed and subscribed again before its first
    /// answer is held by the subscribe sent first. Its data moves no resume
    /// point on that link, and is data the pair was given: the next link's
    /// subscription tells the gap.
    #[tokio::test(start_paused = true)]
    async fn a_pair_wanted_again_before_its_first_answer_is_told_the_gap_on_the_next_link() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        drop(feed.subscribe(spec("A")));
        let (_, reply) = subscribe_sent(&script, 1).await;
        feed.unsubscribe(&pair("A"));
        drop(feed.subscribe(spec("A")));
        settle().await;
        reply.ok(opened());
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(100));
        script.link(1).push(trade_at(200));
        let first = told_now(&mut events).await;
        assert_eq!(reads(&first).last(), Some(&Read::Data(200)));
        assert_eq!(script.link(1).subscribes().len(), 1, "one subscription");

        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (_, reply) = subscribe_sent(&script, 2).await;
        reply.ok(opened());
        script.link(2).push(told("A", REALTIME));
        script.link(2).push(trade_at(900));
        let second = told_now(&mut events).await;
        assert!(
            reads(&second).contains(&Read::Gap),
            "no gap between 200 and 900: {:?}",
            reads(&second)
        );
    }

    /// The daemon does not order a subscribe's answer against the stream:
    /// data of the subscription the pair's first subscribe opened is read
    /// before the feed's task has the answer. It is data the pair was
    /// given: the next link's subscription tells the gap.
    #[tokio::test(start_paused = true)]
    async fn data_read_before_the_first_answer_earns_the_next_links_gap() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        drop(feed.subscribe(spec("A")));
        let (_, reply) = subscribe_sent(&script, 1).await;
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(100));
        script.link(1).push(trade_at(110));
        assert_eq!(
            reads(&told_now(&mut events).await),
            [Read::State(DOWN_REFUSED), Read::Data(100), Read::Data(110)],
            "no answer yet, and no data before it: no gap"
        );
        reply.ok(opened());
        assert_eq!(
            reads(&told_now(&mut events).await),
            [Read::State(REALTIME)],
            "the subscription that was read goes on"
        );

        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (_, reply) = subscribe_sent(&script, 2).await;
        reply.ok(opened());
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(300));
        let second = told_now(&mut events).await;
        assert!(
            reads(&second).ends_with(&[
                Read::State(SubscriptionState::Pending),
                Read::Gap,
                Read::Data(300)
            ]),
            "no gap between 110 and 300: {:?}",
            reads(&second)
        );
    }

    /// A backfill's data read before its first answer is not known to be of
    /// a subscription the daemon created for it: the next link is sent the
    /// backfill as it was given, which repeats and skips nothing, and its
    /// subscription tells the gap.
    #[tokio::test(start_paused = true)]
    async fn a_backfills_data_read_before_its_first_answer_earns_the_gap_and_moves_no_resume_point()
    {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        drop(feed.subscribe(backfill_from(10)));
        let (_, reply) = subscribe_sent(&script, 1).await;
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(100));
        script.link(1).push(trade_at(110));
        let first = told_now(&mut events).await;
        assert_eq!(reads(&first).last(), Some(&Read::Data(110)));
        reply.ok(backfill_opened(10));
        told_now(&mut events).await;

        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(10), "as it was given");
        reply.ok(backfill_opened(10));
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(100));
        let second = told_now(&mut events).await;
        assert!(
            reads(&second).ends_with(&[
                Read::State(SubscriptionState::Pending),
                Read::Gap,
                Read::Data(100)
            ]),
            "the pair was given data, and is told no gap: {:?}",
            reads(&second)
        );
    }

    /// A spec takes another's place on one link, and data of the
    /// subscription its subscribe opened is read before the answer. That
    /// data is the pair's: the next link's subscription tells the gap, and
    /// is sent the backfill as it was given.
    #[tokio::test(start_paused = true)]
    async fn data_of_a_replacing_spec_read_before_its_answer_earns_the_next_links_gap() {
        let script = Script::new();
        let (feed, mut events) = feed_holding(&script, &["A"]).await;
        let link = script.link(1);
        link.push(told("A", REALTIME));
        assert_eq!(last_state(&mut events).await, Some(REALTIME));

        drop(feed.subscribe(backfill_from(500)));
        let (_, reply) = unsubscribe_sent(&script, 1).await;
        link.push(told("A", SubscriptionState::Ended));
        reply.ok(());
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, backfill_from(500));
        // The stream runs ahead of the answer.
        link.push(told("A", SubscriptionState::Pending));
        link.push(trade_at(600));
        let ahead = told_now(&mut events).await;
        assert_eq!(reads(&ahead).last(), Some(&Read::Data(600)));
        reply.ok(backfill_opened(500));
        assert_eq!(
            reads(&told_now(&mut events).await),
            [Read::State(SubscriptionState::Pending), Read::Gap],
            "the feed cannot tell that data from the replaced subscription's: a spare gap"
        );

        link.end(LinkEnd::lost("the test hung up"));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(500), "as it was given");
        reply.ok(backfill_opened(500));
        script.link(2).push(told("A", SubscriptionState::Pending));
        script.link(2).push(trade_at(600));
        let second = told_now(&mut events).await;
        assert!(
            reads(&second).ends_with(&[Read::Gap, Read::Data(600)]),
            "the pair was given data, and is told no gap: {:?}",
            reads(&second)
        );
    }

    /// A spec equal to the backfill the feed sent in the wanted spec's
    /// place on the link is another spec: it is asked of the daemon as
    /// given, and its answer resolves.
    #[tokio::test(start_paused = true)]
    async fn a_spec_equal_to_the_backfill_sent_for_the_wanted_one_is_asked_and_answered() {
        let script = Script::new();
        let (feed, mut events) = backfilling(&script).await;
        script.link(1).end(LinkEnd::lost("the test hung up"));
        accept_backfill(&script, 2, 251).await;
        told_now(&mut events).await;

        let answer = feed.subscribe(backfill_from(251));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(251), "as it was given");
        reply.refuse(refusal(Verdict::AlreadySo));
        assert_eq!(resolved(answer).await, Ok(Held::Already));
        let told = told_now(&mut events).await;
        assert_eq!(answers(&told), [(pair("A"), Ok(Held::Already))]);
        assert!(
            !reads(&told).contains(&Read::Gap),
            "one subscription goes on"
        );
    }

    /// The same for a spec equal to the live subscription a refused
    /// backfill fell back to.
    #[tokio::test(start_paused = true)]
    async fn a_spec_equal_to_the_live_one_a_backfill_fell_back_to_is_asked_and_answered() {
        let script = Script::new();
        let (feed, mut events) = backfilling(&script).await;
        script.refuse_next_subscribe(Code::BackfillTooOld);
        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, spec("A").without_seed());
        reply.ok(Subscribed::created(LiveScope::unseeded()));
        told_now(&mut events).await;

        let answer = feed.subscribe(spec("A").without_seed());
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, spec("A").without_seed());
        reply.refuse(refusal(Verdict::AlreadySo));
        assert_eq!(resolved(answer).await, Ok(Held::Already));
        let told = told_now(&mut events).await;
        assert_eq!(answers(&told), [(pair("A"), Ok(Held::Already))]);
    }

    /// The daemon serves a pair by one shared session whose scope its
    /// creator set. A backfill that joins a session another client holds
    /// is served no history of its own, so the data given there moves no
    /// resume point: the next link is sent the backfill from the last data
    /// of a subscription the daemon created for the feed.
    #[tokio::test(start_paused = true)]
    async fn data_given_on_a_joined_subscription_leaves_the_backfill_to_start_where_it_did() {
        let script = Script::new();
        let (_feed, mut events) = backfilling(&script).await;

        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(251));
        // Another client's session holds the pair, live: the subscribe joins.
        let joined = Subscribed::joined(LiveScope::live());
        assert_eq!(joined.history_from(), None, "no history is served");
        reply.ok(joined);
        script.link(2).push(told("A", REALTIME));
        script.link(2).push(trade_at(900));
        let told = told_now(&mut events).await;
        assert_eq!(
            reads(&told),
            [Read::Gap, Read::Data(900)],
            "given, with its gap: nothing between 250 and 900 is"
        );
        assert_eq!(
            answers(&told),
            [(pair("A"), Ok(Held::Opened(joined)))],
            "what the subscribe opened is told"
        );

        script.link(2).end(LinkEnd::lost("the test hung up"));
        let (sent, _reply) = subscribe_sent(&script, 3).await;
        assert_eq!(
            sent,
            backfill_from(251),
            "nothing between 250 and 900 was given: the backfill starts before it"
        );
    }

    /// The same when the spec's first answer is a join: no event of the
    /// history it asks for was given, and the next link is sent it as given.
    #[tokio::test(start_paused = true)]
    async fn a_backfill_first_held_by_a_join_is_sent_as_given_on_the_next_link() {
        let script = Script::new();
        let (feed, mut events) = open(&script);
        assert_eq!(link_state(&mut events).await, up(1));
        drop(feed.subscribe(backfill_from(10)));
        let (sent, reply) = subscribe_sent(&script, 1).await;
        assert_eq!(sent, backfill_from(10));
        reply.ok(Subscribed::joined(LiveScope::live()));
        script.link(1).push(told("A", REALTIME));
        script.link(1).push(trade_at(900));
        let joined = told_now(&mut events).await;
        assert_eq!(reads(&joined), [Read::State(REALTIME), Read::Data(900)]);

        script.link(1).end(LinkEnd::lost("the test hung up"));
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(
            sent,
            backfill_from(10),
            "no event of the history from 10 was given"
        );
        // The daemon creates it here: its data is the spec's own.
        reply.ok(backfill_opened(10));
        script.link(2).push(told("A", REALTIME));
        script.link(2).push(trade_at(40));
        let created = told_now(&mut events).await;
        assert_eq!(
            reads(&created),
            [Read::Gap, Read::Data(40)],
            "the joined subscription's data is data the pair was given"
        );
        script.link(2).end(LinkEnd::lost("the test hung up"));
        let (sent, _reply) = subscribe_sent(&script, 3).await;
        assert_eq!(sent, backfill_from(41), "after the created one's data");
    }

    /// The equal spec is asked as given only while the daemon is known to
    /// hold the pair with the spec sent. A pair that read an `Ended` and
    /// waits to be asked again may or may not be held: the equal spec takes
    /// the wanted one's place as any other does, by an unsubscribe first.
    #[tokio::test(start_paused = true)]
    async fn a_spec_equal_to_the_one_sent_wanted_after_an_ended_is_unsubscribed_then_subscribed() {
        let script = Script::new();
        let (feed, mut events) = backfilling(&script).await;
        script.link(1).end(LinkEnd::lost("the test hung up"));
        accept_backfill(&script, 2, 251).await;
        script.link(2).push(told("A", SubscriptionState::Ended));
        assert_eq!(
            last_state(&mut events).await,
            Some(SubscriptionState::Ended)
        );
        settle().await;
        assert!(nothing_sent(&script.link(2)), "the pair waits its backoff");

        let answer = feed.subscribe(backfill_from(251));
        let (sent, reply) = unsubscribe_sent(&script, 2).await;
        assert_eq!(
            sent,
            UnsubscribeSpec::new(instrument("A"), EventKind::Trade),
            "the daemon may hold the pair with the spec sent"
        );
        reply.ok(());
        let (sent, reply) = subscribe_sent(&script, 2).await;
        assert_eq!(sent, backfill_from(251), "as it was given");
        reply.ok(backfill_opened(251));
        assert_eq!(
            resolved(answer).await,
            Ok(Held::Opened(backfill_opened(251))),
            "the answer is the new subscription's"
        );
    }
}
