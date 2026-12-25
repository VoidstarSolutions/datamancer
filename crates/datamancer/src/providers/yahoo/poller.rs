//! The provider-wide poll task and the live handles onto it.
//!
//! Every live handle of one [`YahooProvider`](super::YahooProvider) shares one
//! poll task, the way the Alpaca providers share one hub: the task owns the
//! routes, one per active pair, keyed by the pair and naming the handle whose
//! session sink the pair's events go to. A round fetches every routed symbol
//! once, whichever handle routes it, spread across the interval, so the
//! spacing, the rate-limit backoff and the failed-round count cover the
//! provider as a whole. A pair's bars and states go only to its own handle's
//! sink; `Connected` and `Disconnected` go to every handle with a route.
//!
//! The task never waits on a sink: each handle's sink is sent to through an
//! [`Outlet`], as each of the hub's routes is, so a session that stops
//! reading stalls no other handle's pair. A full sink is owed what the
//! [delivery module](super::super::delivery#what-a-full-sink-is-owed) says,
//! delivered once it has room.
//!
//! The task starts with the first live handle and ends once no handle
//! remains: each handle, and the subscription it becomes, holds a command
//! sender and the provider's slot only a weak one, so the task's command
//! channel closes when the last of them closes or is dropped.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datamancer_core::{
    CloseOutcome, DisconnectCause, EventKind, Instrument, LiveHandle, LiveSubscription,
    MarketDataState, ProviderEvent, Result, StartError, SubscribeError, Timestamp,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::chart::{Chart, DailyBar};
use super::client::{FailureKind, FetchError, Range, YahooClient};
use super::throttle::MIN_REQUEST_GAP;
use super::{
    DAILY, PROVIDER_ID, YahooSettings, bar_data, data_state, require_enabled, served_class,
};
use crate::providers::after;
use crate::providers::delivery::{
    Outlet, Tails, catch_up_interval, catch_up_tails, leave_tails, sink_closed_before_subscribe,
};
#[cfg(test)]
use crate::providers::runtime::Spawned;
use crate::providers::runtime::{SettingsSource, TaskSlot, Watched, Weak, wall_clock_ts};

/// Consecutive failed rounds before the handles are told the provider is
/// down.
const FAILED_ROUNDS_TO_DISCONNECT: u32 = 3;

// ---------------------------------------------------------------------------
// Slot
// ---------------------------------------------------------------------------

/// A provider's poll task: none until the first live handle, then one that
/// every handle shares. A task that has ended is replaced by the next handle
/// that attaches.
pub(super) struct PollerSlot {
    client: Arc<YahooClient>,
    settings: SettingsSource<YahooSettings>,
    tasks: TaskSlot<Command, Weak>,
}

impl PollerSlot {
    pub(super) fn new(client: Arc<YahooClient>, settings: SettingsSource<YahooSettings>) -> Self {
        // Detached: the task ends when its command channel closes.
        Self::spawning(client, settings, drop)
    }

    /// As [`new`](Self::new), with every poll task the slot spawns kept in
    /// the returned [`Spawned`], for a test to count them and await one's
    /// end.
    #[cfg(test)]
    pub(super) fn recorded(
        client: Arc<YahooClient>,
        settings: SettingsSource<YahooSettings>,
    ) -> (Self, Spawned) {
        let spawned = Spawned::default();
        let slot = Self::spawning(client, settings, spawned.recorder());
        (slot, spawned)
    }

    /// As [`new`](Self::new), handing each poll task to `keep` as it is
    /// spawned.
    fn spawning(
        client: Arc<YahooClient>,
        settings: SettingsSource<YahooSettings>,
        keep: impl Fn(JoinHandle<()>) + Send + Sync + 'static,
    ) -> Self {
        let tasks = TaskSlot::new({
            let client = Arc::clone(&client);
            let settings = settings.clone();
            move |commands| {
                keep(tokio::spawn(
                    Poller::new(Arc::clone(&client), settings.clone(), commands).run(),
                ));
            }
        });
        Self {
            client,
            settings,
            tasks,
        }
    }

    /// A handle onto the shared task, its pairs' events routed to `sink`;
    /// spawns the task if none runs.
    pub(super) fn attach(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<YahooLiveHandle, StartError> {
        let commands = self.tasks.ensure();
        let id = AttachmentId::next();
        commands
            .send(Command::Attach { owner: id, sink })
            .map_err(|_| task_gone())?;
        Ok(YahooLiveHandle {
            client: Arc::clone(&self.client),
            settings: self.settings.clone(),
            attachment: Attachment { commands, id },
        })
    }
}

// ---------------------------------------------------------------------------
// Commands and the live handle
// ---------------------------------------------------------------------------

/// What a start or a subscribe is refused with when the poll task has gone:
/// a fault of the provider, as [`LiveHandle::subscribe`] says.
fn task_gone() -> StartError {
    StartError::Provider {
        message: "the provider's poll task has gone".to_string(),
    }
}

/// Which handle a route belongs to, so a handle's commands and its pairs'
/// events reach only its own sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct AttachmentId(u64);

impl AttachmentId {
    fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

enum Command {
    /// A new handle, whose pairs' events go to `sink`.
    Attach {
        owner: AttachmentId,
        sink: mpsc::Sender<ProviderEvent>,
    },
    /// Route `instrument` to `owner`, with the chart the subscribe fetched.
    Subscribe {
        owner: AttachmentId,
        instrument: Instrument,
        chart: Chart,
        ack: oneshot::Sender<Result<(), SubscribeError>>,
    },
    /// End `owner`'s pair and let its sink go, once it has had all it is
    /// owed; the ack says whether the task still knew the handle.
    Close {
        owner: AttachmentId,
        ack: oneshot::Sender<bool>,
    },
    /// `owner` was dropped: forget its routes and sink.
    Detach { owner: AttachmentId },
}

/// A handle's or a subscription's place in the shared poll task: its
/// command sender and the id its routes carry. Dropped, it tells the task to
/// forget the handle.
struct Attachment {
    commands: mpsc::UnboundedSender<Command>,
    id: AttachmentId,
}

impl Drop for Attachment {
    fn drop(&mut self) {
        // After a close the task has already forgotten the handle, and this
        // is a no-op; without one it stops polling the handle's pair.
        let _ = self.commands.send(Command::Detach { owner: self.id });
    }
}

/// One session's handle onto the shared poll task, not yet subscribed.
pub(super) struct YahooLiveHandle {
    client: Arc<YahooClient>,
    settings: SettingsSource<YahooSettings>,
    attachment: Attachment,
}

/// The daily pair a [`YahooLiveHandle`] subscribed.
struct YahooSubscription {
    attachment: Attachment,
}

#[async_trait]
impl LiveHandle for YahooLiveHandle {
    async fn subscribe(
        self: Box<Self>,
        instrument: Instrument,
        kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
        if kind != DAILY {
            return Err(SubscribeError::UnsupportedEventKind);
        }
        let Attachment { commands, id } = &self.attachment;
        if commands.is_closed() {
            return Err(task_gone().into());
        }
        require_enabled(&self.settings)?;
        let chart = self
            .client
            .fetch(instrument.symbol(), Range::Recent)
            .await?;
        served_class(instrument.symbol(), &chart)?;
        let (ack, acked) = oneshot::channel();
        commands
            .send(Command::Subscribe {
                owner: *id,
                instrument,
                chart,
                ack,
            })
            .map_err(|_| task_gone())?;
        acked.await.map_err(|_| task_gone())??;
        Ok(Box::new(YahooSubscription {
            attachment: self.attachment,
        }))
    }
}

#[async_trait]
impl LiveSubscription for YahooSubscription {
    async fn close(self: Box<Self>) -> CloseOutcome {
        let (ack, acked) = oneshot::channel();
        // A failed send drops the ack sender with the command, so the wait
        // below ends at once.
        let _ = self.attachment.commands.send(Command::Close {
            owner: self.attachment.id,
            ack,
        });
        match acked.await {
            Ok(true) => CloseOutcome::Released,
            Ok(false) | Err(_) => CloseOutcome::AlreadyClosed,
        }
    }
}

// ---------------------------------------------------------------------------
// Poll task
// ---------------------------------------------------------------------------

/// A handle the task knows: the outlet onto its session sink and what that
/// sink was last told about the provider's connection.
struct Owner {
    outlet: Outlet,
    told: LinkReport,
}

/// One active pair, `(instrument, DAILY)`: the handle it is routed to and
/// what that handle's sink was last told for it.
struct PolledPair {
    owner: AttachmentId,
    /// Yahoo's market time of the last bar sent.
    market_time: Option<Timestamp>,
    sent: Option<DailyBar>,
    state_told: Option<MarketDataState>,
    /// What the handle was told of the pair on this connection.
    answer: PolledAnswer,
}

impl PolledPair {
    fn new(owner: AttachmentId) -> Self {
        Self {
            owner,
            market_time: None,
            sent: None,
            state_told: None,
            answer: PolledAnswer::default(),
        }
    }
}

/// What a polled pair was told on the provider's current connection.
#[derive(Debug, Clone, PartialEq)]
enum PairAnswer {
    /// Told nothing yet on this connection.
    Untold,
    /// Told it is active on this connection.
    Acknowledged,
    /// Told on this connection that it is failing as `kind`.
    Failed { kind: FailureKind },
    /// Failing as `kind` since an earlier connection, and owed that report
    /// again on this one: not acknowledged before an outcome of its own.
    FailureUntold { kind: FailureKind },
}

impl PairAnswer {
    /// Acknowledged, unless it already was.
    fn accepted(&mut self) -> Option<ProviderEvent> {
        if *self == Self::Acknowledged {
            return None;
        }
        *self = Self::Acknowledged;
        Some(ProviderEvent::Subscription { active: true })
    }

    /// Told it failed as `kind`, unless it was already told so on this
    /// connection.
    fn refused(&mut self, kind: FailureKind, message: &str) -> Option<ProviderEvent> {
        if let Self::Failed { kind: known } = self
            && *known == kind
        {
            return None;
        }
        *self = Self::Failed { kind };
        Some(ProviderEvent::SubscribeFailed {
            message: message.to_string(),
        })
    }

    /// The connection ended: the next one owes the pair its answer again, a
    /// known failure's report among it.
    fn connection_ended(&mut self) {
        *self = match std::mem::replace(self, Self::Untold) {
            Self::Failed { kind } | Self::FailureUntold { kind } => Self::FailureUntold { kind },
            Self::Untold | Self::Acknowledged => Self::Untold,
        };
    }

    fn is_owed(&self) -> bool {
        matches!(self, Self::Untold | Self::FailureUntold { .. })
    }

    fn failing(&self) -> Option<&FailureKind> {
        match self {
            Self::Failed { kind } | Self::FailureUntold { kind } => Some(kind),
            Self::Untold | Self::Acknowledged => None,
        }
    }
}

/// What a polled pair was told on the provider's current connection, or
/// this round's failed fetch, held unreported over that until the round
/// decides whether to report it.
///
/// [`accepted`](Self::accepted), [`refused`](Self::refused) and
/// [`connection_ended`](Self::connection_ended) drop a held failure first.
/// Each returns what must be sent now, if anything.
#[derive(Debug, Clone, PartialEq)]
enum PolledAnswer {
    /// No failure held.
    Settled(PairAnswer),
    /// The pair's fetch failed as `kind`, for `message`, this round, over
    /// what it was told: while held, the pair is not acknowledged.
    Held {
        kind: FailureKind,
        message: String,
        over: PairAnswer,
    },
}

impl Default for PolledAnswer {
    fn default() -> Self {
        Self::Settled(PairAnswer::Untold)
    }
}

impl PolledAnswer {
    /// What the pair was told, a held failure aside.
    fn told(&self) -> &PairAnswer {
        match self {
            Self::Settled(told) | Self::Held { over: told, .. } => told,
        }
    }

    /// What the pair was told, once a held failure is dropped.
    fn settled(&mut self) -> &mut PairAnswer {
        self.dismiss_unreported();
        match self {
            Self::Settled(told) | Self::Held { over: told, .. } => told,
        }
    }

    /// The connection ended: the next one owes the pair its answer again.
    fn connection_ended(&mut self) {
        self.settled().connection_ended();
    }

    /// The connection answered, with no word on this pair: one owed an
    /// answer is acknowledged; any other is sent nothing.
    fn connection_answered(&mut self) -> Option<ProviderEvent> {
        match self {
            Self::Settled(told @ PairAnswer::Untold) => told.accepted(),
            _ => None,
        }
    }

    /// A fetch of the pair's own succeeded on this connection.
    fn accepted(&mut self) -> Option<ProviderEvent> {
        self.settled().accepted()
    }

    /// The pair failed as `kind` on this connection, for `message`.
    fn refused(&mut self, kind: FailureKind, message: &str) -> Option<ProviderEvent> {
        self.settled().refused(kind, message)
    }

    /// Whether the pair is still owed an answer on this connection; a held
    /// failure leaves it owed what it was owed before.
    fn is_owed(&self) -> bool {
        self.told().is_owed()
    }

    /// The kind of failure the pair is known to be failing with, not a held
    /// one.
    fn failing(&self) -> Option<&FailureKind> {
        self.told().failing()
    }

    /// The pair's fetch failed as `kind`, for `message`: held over what it
    /// was told, in place of any failure already held.
    fn fetch_failed(&mut self, kind: FailureKind, message: String) {
        let over = std::mem::replace(self.settled(), PairAnswer::Untold);
        *self = Self::Held {
            kind,
            message,
            over,
        };
    }

    /// Take the held failure, if any, as its kind and message, leaving what
    /// the pair was told for its report to go against.
    fn take_unreported(&mut self) -> Option<(FailureKind, String)> {
        match std::mem::take(self) {
            Self::Held {
                kind,
                message,
                over,
            } => {
                *self = Self::Settled(over);
                Some((kind, message))
            }
            told @ Self::Settled(_) => {
                *self = told;
                None
            }
        }
    }

    /// Drop the held failure, if any.
    fn dismiss_unreported(&mut self) {
        let _ = self.take_unreported();
    }
}

/// What the provider's connection was last reported as.
#[derive(Clone, Copy, PartialEq, Eq)]
enum LinkReport {
    Untold,
    Connected,
    Down(DisconnectCause),
}

/// Why a wait in the poll task ended.
enum Wake {
    /// Its deadline came.
    Due,
    /// The settings changed, or with no deadline a command was handled.
    Changed,
    /// Every handle has gone.
    Ended,
}

/// How a poll fetch ended.
enum Fetched {
    Answer(std::result::Result<Chart, FetchError>),
    /// No open handle routes the pair any more, and Yahoo had not answered.
    Abandoned,
    /// Every handle has gone.
    Ended,
    /// The settings were disabled while the request was in flight.
    Disabled,
}

/// Outcome of one round's fetches.
#[derive(Default)]
struct Tally {
    succeeded: bool,
    /// The rate limit that ended the round early, if one did.
    limit: Option<Limit>,
    last_error: Option<String>,
    /// The fetches Yahoo gave no answer to since the last it answered.
    silent_in_a_row: u8,
}

impl Tally {
    /// Count a fetch's outcome, answering whether it was silent and ends the
    /// round: the first while nothing in it was `answered`, the second in a
    /// row otherwise.
    fn ends_round(&mut self, silent: bool, answered: bool) -> bool {
        self.silent_in_a_row = if silent {
            self.silent_in_a_row.saturating_add(1)
        } else {
            0
        };
        silent && (!answered || self.silent_in_a_row >= 2)
    }
}

/// How a rate limit ended a round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Limit {
    /// Yahoo answered a fetch with one.
    Answered,
    /// The client's gate refused a fetch without asking Yahoo.
    HeldBack,
}

/// The provider's poll task: owns the routes of every handle.
struct Poller {
    client: Arc<YahooClient>,
    settings: SettingsSource<YahooSettings>,
    watch: Watched<Option<YahooSettings>>,
    commands: mpsc::UnboundedReceiver<Command>,
    owners: BTreeMap<AttachmentId, Owner>,
    /// The active pairs, every one `(instrument, DAILY)`, keyed by the
    /// instrument. The session registry's one-live-session-per-pair rule
    /// keeps one route per pair.
    routes: BTreeMap<Instrument, PolledPair>,
    link: LinkReport,
    /// Start of the last round, or of the polling: the next round is due one
    /// interval after it. `None` while nothing is polled.
    anchor: Option<Instant>,
    /// The symbol last asked for: the next round starts with the one after
    /// it.
    last_asked: Option<Instrument>,
    failed_rounds: u32,
    /// Whether Yahoo answered since the round began, a subscribe's fetch
    /// made during it included: a pair whose own fetch failed in such a
    /// round failed alone and is told so.
    answered_in_round: bool,
    /// What the handles that went with their sinks full still owe them.
    tails: Tails,
    /// Paces the sends of what full sinks are owed while nothing else
    /// reaches them: polled only while something is owed.
    catch_up: tokio::time::Interval,
}

impl Poller {
    /// A poll task's state, before its first command: reads `settings`,
    /// fetches through `client`, and takes `commands`.
    fn new(
        client: Arc<YahooClient>,
        settings: SettingsSource<YahooSettings>,
        commands: mpsc::UnboundedReceiver<Command>,
    ) -> Self {
        Self {
            client,
            watch: settings.read().into_watch(),
            settings,
            commands,
            owners: BTreeMap::new(),
            routes: BTreeMap::new(),
            link: LinkReport::Untold,
            anchor: None,
            last_asked: None,
            failed_rounds: 0,
            answered_in_round: false,
            tails: Tails::new(),
            catch_up: catch_up_interval(),
        }
    }

    async fn run(mut self) {
        loop {
            self.prune();
            if self.settings.current().is_none() {
                self.anchor = None;
                self.failed_rounds = 0;
                self.announce_down(DisconnectCause::Disabled, "provider disabled");
                if matches!(self.wait(None).await, Wake::Ended) {
                    break;
                }
                continue;
            }
            if self.routes.is_empty() {
                self.anchor = None;
                if matches!(self.wait(None).await, Wake::Ended) {
                    break;
                }
                continue;
            }
            let interval = self.client.throttle().interval();
            let planned = after(*self.anchor.get_or_insert_with(Instant::now), interval);
            // A round that ran late moves the next one on rather than leaving
            // it in the past, where it would run at once to catch up.
            let start = self
                .client
                .throttle()
                .not_before(planned.max(Instant::now()));
            match self.wait(Some(start)).await {
                Wake::Due => {}
                Wake::Changed => continue,
                Wake::Ended => break,
            }
            if self.client.throttle().not_before(start) > start {
                // A direct call was rate-limited during the wait: plan the
                // round again, after the hold and at the doubled interval.
                continue;
            }
            if matches!(self.round(start, interval).await, Wake::Ended) {
                break;
            }
        }
        leave_tails(std::mem::take(&mut self.tails));
    }

    /// Forget the handles whose sinks have closed, and their routes, so
    /// nothing is fetched for a session that has gone.
    fn prune(&mut self) {
        self.owners.retain(|_, owner| !owner.outlet.is_closed());
        let owners = &self.owners;
        self.routes
            .retain(|_, route| owners.contains_key(&route.owner));
    }

    /// Wait until `deadline` (forever when `None`), answering commands
    /// meanwhile, ahead of the deadline when both are ready, and sending
    /// full sinks what they are owed as they have room.
    async fn wait(&mut self, deadline: Option<Instant>) -> Wake {
        loop {
            let due = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            let owed = self.owes();
            tokio::select! {
                biased;
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return Wake::Ended;
                    };
                    self.handle(command);
                    if deadline.is_none() {
                        return Wake::Changed;
                    }
                }
                _ = self.watch.changed() => return Wake::Changed,
                () = due => return Wake::Due,
                _ = self.catch_up.tick(), if owed => self.catch_up_all(),
            }
        }
    }

    /// Whether any sink is owed something.
    fn owes(&self) -> bool {
        !self.tails.is_empty() || self.owners.values().any(|owner| owner.outlet.owes())
    }

    /// Send every sink what it is owed, as far as each has room, without
    /// waiting on any; drop the tails that have gone.
    fn catch_up_all(&mut self) {
        for owner in self.owners.values_mut() {
            owner.outlet.catch_up();
        }
        catch_up_tails(&mut self.tails);
    }

    /// Fetch `instrument`'s chart, answering commands while the request is
    /// in flight. A command that leaves no open handle routing the pair
    /// abandons the request, and settings that disable the provider abandon
    /// it too. Full sinks are sent what they are owed meanwhile, as they
    /// have room.
    async fn fetch(&mut self, instrument: &Instrument) -> Fetched {
        let client = Arc::clone(&self.client);
        let fetch = client.fetch(instrument.symbol(), Range::Recent);
        tokio::pin!(fetch);
        loop {
            let owed = self.owes();
            tokio::select! {
                biased;
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return Fetched::Ended;
                    };
                    self.handle(command);
                    if self.served_by(instrument).is_none() {
                        return Fetched::Abandoned;
                    }
                }
                // Disabling stops the polling at once: the answer, if it
                // comes, is not sent.
                _ = self.watch.changed() => {
                    if self.settings.current().is_none() {
                        return Fetched::Disabled;
                    }
                }
                given = &mut fetch => return Fetched::Answer(given),
                _ = self.catch_up.tick(), if owed => self.catch_up_all(),
            }
        }
    }

    fn handle(&mut self, command: Command) {
        match command {
            Command::Attach { owner, sink } => {
                self.owners.insert(
                    owner,
                    Owner {
                        outlet: Outlet::new(sink),
                        told: LinkReport::Untold,
                    },
                );
            }
            Command::Subscribe {
                owner,
                instrument,
                chart,
                ack,
            } => {
                let result = if self.settings.current().is_none() {
                    Err(SubscribeError::ProviderDisabled)
                } else if self
                    .owners
                    .get(&owner)
                    .is_none_or(|known| known.outlet.is_closed())
                {
                    Err(sink_closed_before_subscribe())
                } else {
                    self.subscribed(owner, &instrument, &chart);
                    Ok(())
                };
                let _ = ack.send(result);
            }
            Command::Close { owner, ack } => {
                let known = self.end_owner(owner);
                let _ = ack.send(known);
            }
            Command::Detach { owner } => {
                if let Some(known) = self.owners.remove(&owner) {
                    known.outlet.end(&mut self.tails);
                }
                self.routes.retain(|_, route| route.owner != owner);
            }
        }
    }

    /// Route `instrument` to `owner` and tell its sink so, then send what
    /// `chart` holds for it. A pair taken from another handle, its close
    /// never having arrived, starts afresh, and that handle is first told
    /// its subscription ended: the poller's own defence against a caller
    /// that breaks [`LiveHandle::subscribe`]'s one-subscription-per-pair
    /// precondition, not a contract any provider owes.
    fn subscribed(&mut self, owner: AttachmentId, instrument: &Instrument, chart: &Chart) {
        if let Some(previous) = self
            .routes
            .insert(instrument.clone(), PolledPair::new(owner))
        {
            self.tell(
                previous.owner,
                ProviderEvent::Subscription { active: false },
            );
        }
        // The subscribe is owed its answer: the connect below acknowledges
        // it.
        self.connected();
        self.emit(instrument, chart);
    }

    /// End `owner`'s pair, if it still routes one, on its sink, then let
    /// the sink go: at once, or once a full sink has had all it is owed, its
    /// end among it. `false` when the task no longer knew the handle (its
    /// sink had closed).
    fn end_owner(&mut self, owner: AttachmentId) -> bool {
        let Some(mut known) = self.owners.remove(&owner) else {
            return false;
        };
        let routed = self.routes.len();
        self.routes.retain(|_, route| route.owner != owner);
        if self.routes.len() < routed {
            known
                .outlet
                .deliver(ProviderEvent::Subscription { active: false });
        }
        known.outlet.end(&mut self.tails);
        true
    }

    /// Fetch every routed symbol once from `start`, starting with the one
    /// after the symbol last asked for, each request an even share of
    /// `interval` after the one before went to the client's gate, but never
    /// closer together than [`MIN_REQUEST_GAP`] and never before the one
    /// before was answered.
    ///
    /// Any rate-limit answer ends the round at once, the client having
    /// stretched the interval (see [`YahooClient::fetch`]); a round without
    /// one eases it back (see
    /// [`Throttle::clean_round`](super::throttle::Throttle::clean_round)).
    /// A fetch Yahoo gave no answer to ([`FetchError::is_silent`]) ends the
    /// round too while nothing in it has been answered, so an unreachable
    /// Yahoo costs a round one request whatever the number of symbols, and
    /// so does a second such fetch in a row in a round Yahoo did answer, so
    /// a network lost partway through a round costs it two; the next round
    /// starts with the symbol after the last one asked. One silent fetch
    /// after an answer is that symbol's failure alone, and the round goes on.
    /// A round fails when Yahoo answered none of its requests, nor the fetch
    /// of a subscribe made during it, and only
    /// failed rounds count towards the disconnect. A rate limit is an answer,
    /// and a round the client's gate ended without asking is neither a
    /// failed round nor an answered one. In a round Yahoo did answer, a pair
    /// whose fetch failed is told so on its own, and so is one whose handle
    /// was told the provider is connected and is still owed an answer for
    /// it, whatever the rest of the round did.
    async fn round(&mut self, start: Instant, interval: Duration) -> Wake {
        self.anchor = Some(start);
        let mut symbols: Vec<Instrument> = self.routes.keys().cloned().collect();
        let asked = symbols.partition_point(|instrument| {
            self.last_asked
                .as_ref()
                .is_some_and(|last| instrument <= last)
        });
        symbols.rotate_left(asked);
        let count = u32::try_from(symbols.len()).unwrap_or(u32::MAX);
        let spacing = slot_spacing(interval, count);
        let mut tally = Tally::default();
        let limits_at_start = self.client.throttle().limits();
        for route in self.routes.values_mut() {
            route.answer.dismiss_unreported();
        }
        self.answered_in_round = false;
        let mut next = start;
        for (i, instrument) in symbols.iter().enumerate() {
            let at = self.client.throttle().not_before(next);
            if i > 0 || at > start {
                loop {
                    match self.wait(Some(at)).await {
                        Wake::Due => break,
                        // Settings that leave the provider enabled take
                        // effect from the next round; this one goes on.
                        Wake::Changed if self.settings.current().is_some() => {}
                        // Disabled: the round so far is not counted.
                        other => return other,
                    }
                }
            }
            let Some(owner) = self.served_by(instrument) else {
                continue;
            };
            self.last_asked = Some(instrument.clone());
            next = after(Instant::now(), spacing);
            let answer = match self.fetch(instrument).await {
                Fetched::Answer(answer) => answer,
                Fetched::Abandoned => continue,
                Fetched::Ended => return Wake::Ended,
                // The run loop sees the disabled settings and tells the
                // handles; the round so far is not counted.
                Fetched::Disabled => return Wake::Changed,
            };
            let still_routed = self.served_by(instrument) == Some(owner);
            match answer {
                Ok(chart) => {
                    tally.ends_round(false, true);
                    tally.succeeded = true;
                    if still_routed {
                        self.recovered(instrument);
                    }
                    self.connected();
                    if still_routed {
                        self.accepted(instrument);
                        self.emit(instrument, &chart);
                    }
                }
                // Nothing was asked, so there is nothing to tell the pair.
                Err(FetchError::HeldBack(_)) => {
                    tally.limit = Some(Limit::HeldBack);
                    break;
                }
                Err(err) => {
                    let rate_limited = matches!(err, FetchError::RateLimited(_));
                    let refused = matches!(&err, FetchError::Chart(e) if e.is_refusal())
                        || matches!(err, FetchError::Spelling { .. });
                    let silent = err.is_silent();
                    let text = err.to_string();
                    if still_routed && let Some(route) = self.routes.get_mut(instrument) {
                        route.answer.fetch_failed(err.kind(), text.clone());
                    }
                    tally.last_error = Some(text);
                    if rate_limited || refused {
                        self.connected();
                    }
                    if rate_limited {
                        tally.limit = Some(Limit::Answered);
                        break;
                    }
                    if tally.ends_round(silent, self.answered_in_round) {
                        break;
                    }
                }
            }
        }
        let reachable = self.answered_in_round;
        self.report_round_failures(reachable);
        if tally.succeeded && tally.limit.is_none() {
            self.client.throttle().clean_round(limits_at_start);
        }
        if !reachable
            && tally.limit != Some(Limit::HeldBack)
            && let Some(error) = tally.last_error
        {
            self.failed_rounds += 1;
            if self.failed_rounds >= FAILED_ROUNDS_TO_DISCONNECT {
                self.announce_down(DisconnectCause::Error, &error);
            }
        }
        Wake::Due
    }

    /// Report each pair whose fetch failed this round, if Yahoo answered
    /// the round (the pair failed alone) or the pair's handle was told the
    /// provider is connected and the pair is still owed an answer on that
    /// connection; drop the others, a failed round's failures.
    fn report_round_failures(&mut self, reachable: bool) {
        let connected = self.link == LinkReport::Connected;
        let failures: Vec<(Instrument, FailureKind, String)> = self
            .routes
            .iter_mut()
            .filter_map(|(instrument, route)| {
                let (kind, text) = route.answer.take_unreported()?;
                let owed = connected && route.answer.is_owed();
                (reachable || owed).then(|| (instrument.clone(), kind, text))
            })
            .collect();
        for (instrument, kind, text) in failures {
            self.report_failure(&instrument, kind, &text);
        }
    }

    /// Tell a pair whose fetch failed while Yahoo answered others, once per
    /// distinct kind of failure, a subscription error with the failure's
    /// text, and that its state is no longer known.
    fn report_failure(&mut self, instrument: &Instrument, kind: FailureKind, text: &str) {
        let Some(route) = self.routes.get_mut(instrument) else {
            return;
        };
        let owner = route.owner;
        let was_failing = route.answer.failing().is_some();
        let Some(failed) = route.answer.refused(kind, text) else {
            return;
        };
        if !was_failing {
            tracing::warn!(
                provider = %PROVIDER_ID,
                symbol = instrument.symbol(),
                error = %text,
                "symbol failing"
            );
        }
        let unknown_untold =
            route.state_told.replace(MarketDataState::Unknown) != Some(MarketDataState::Unknown);
        self.tell(owner, failed);
        if unknown_untold {
            self.tell(
                owner,
                ProviderEvent::DataState {
                    state: MarketDataState::Unknown,
                },
            );
        }
    }

    /// A fetch for `instrument` succeeded: this round's failure, if any, is
    /// dropped, and a pair that was failing is logged as recovered.
    fn recovered(&mut self, instrument: &Instrument) {
        let Some(route) = self.routes.get_mut(instrument) else {
            return;
        };
        route.answer.dismiss_unreported();
        if route.answer.failing().is_some() {
            tracing::info!(
                provider = %PROVIDER_ID,
                symbol = instrument.symbol(),
                "symbol recovered"
            );
        }
    }

    /// A fetch of `instrument`'s own succeeded on this connection: its
    /// handle is told the pair is active, unless it already was.
    fn accepted(&mut self, instrument: &Instrument) {
        let Some(route) = self.routes.get_mut(instrument) else {
            return;
        };
        let owner = route.owner;
        if let Some(active) = route.answer.accepted() {
            self.tell(owner, active);
        }
    }

    /// The handle `instrument` is routed to, if its sink is open.
    fn served_by(&self, instrument: &Instrument) -> Option<AttachmentId> {
        let owner = self.routes.get(instrument)?.owner;
        self.owners
            .get(&owner)
            .filter(|known| !known.outlet.is_closed())
            .map(|_| owner)
    }

    fn routed_owners(&self) -> BTreeSet<AttachmentId> {
        self.routes.values().map(|route| route.owner).collect()
    }

    /// Yahoo answered: the provider is up. Clears the failed-round count,
    /// tells every handle with a route that has not been told so since it
    /// was last told otherwise, and then answers each pair as its
    /// [`PolledAnswer::connection_answered`] says: one owed an answer is
    /// acknowledged; one failing, or whose fetch failed this round, waits
    /// for a fetch of its own to succeed.
    fn connected(&mut self) {
        self.answered_in_round = true;
        self.failed_rounds = 0;
        if matches!(self.link, LinkReport::Down(_)) {
            tracing::info!(provider = %PROVIDER_ID, "provider back up");
        }
        self.link = LinkReport::Connected;
        let routed = self.routed_owners();
        for (id, owner) in &mut self.owners {
            if owner.told == LinkReport::Connected || !routed.contains(id) {
                continue;
            }
            owner.told = LinkReport::Connected;
            owner.outlet.deliver(ProviderEvent::Connected);
        }
        for route in self.routes.values_mut() {
            let Some(owner) = self.owners.get_mut(&route.owner) else {
                continue;
            };
            if let Some(active) = route.answer.connection_answered() {
                owner.outlet.deliver(active);
            }
        }
    }

    /// Report the provider down for `cause`, once per cause: every handle
    /// with a route is told so, then each pair told a state other than
    /// `Unknown` is told `Unknown`, as the hub does. Each pair's answer
    /// starts over ([`PolledAnswer::connection_ended`]), and the round's
    /// unreported failure, the round having been cut short, goes with the
    /// connection.
    fn announce_down(&mut self, cause: DisconnectCause, reason: &str) {
        if self.link == LinkReport::Down(cause) {
            return;
        }
        if cause == DisconnectCause::Error {
            tracing::warn!(provider = %PROVIDER_ID, %reason, "provider down");
        } else {
            tracing::info!(provider = %PROVIDER_ID, ?cause, "provider down");
        }
        self.link = LinkReport::Down(cause);
        let routed = self.routed_owners();
        for (id, owner) in &mut self.owners {
            // A handle with no route is sent nothing, so what it was last
            // told stands.
            if !routed.contains(id) {
                continue;
            }
            owner.told = LinkReport::Down(cause);
            owner.outlet.deliver(ProviderEvent::Disconnected {
                reason: reason.to_string(),
                cause,
            });
        }
        for route in self.routes.values_mut() {
            route.answer.connection_ended();
            let Some(owner) = self.owners.get_mut(&route.owner) else {
                continue;
            };
            if let Some(told) = route.state_told.as_mut()
                && *told != MarketDataState::Unknown
            {
                *told = MarketDataState::Unknown;
                owner.outlet.deliver(ProviderEvent::DataState {
                    state: MarketDataState::Unknown,
                });
            }
        }
    }

    /// Send `instrument`'s state if it changed and, if Yahoo's market time
    /// advanced or the answer holds a day after the one last sent, its bars
    /// not yet sent, oldest first, to the handle the pair is routed to: the
    /// last bar alone when none was sent before, otherwise every bar from
    /// the day last sent on that is not the bar last sent. A later day can
    /// appear with no advance when a row held back as unsplit is let through
    /// while nothing trades.
    fn emit(&mut self, instrument: &Instrument, chart: &Chart) {
        let Some(route) = self.routes.get_mut(instrument) else {
            return;
        };
        let owner = route.owner;
        let now = self.client.now();
        let bars = chart.live_bars(now);
        let state = data_state(chart.class, chart.regular_session, chart.market_time, now);
        let state_changed = route.state_told.replace(state) != Some(state);
        let advanced = route
            .market_time
            .is_none_or(|sent| chart.market_time > sent);
        let later_day = route
            .sent
            .as_ref()
            .zip(bars.last())
            .is_some_and(|(sent, last)| last.start > sent.start);
        let unsent: &[DailyBar] = match (&route.sent, advanced || later_day) {
            (_, false) => &[],
            (None, true) => bars.last().map_or(&[], std::slice::from_ref),
            (Some(sent), true) => {
                let from = bars.partition_point(|bar| bar.start < sent.start);
                let rest = &bars[from..];
                // The day last sent leads the rest; skip it if unchanged.
                rest.strip_prefix(std::slice::from_ref(sent))
                    .unwrap_or(rest)
            }
        };
        if let Some(last) = unsent.last() {
            route.market_time = Some(chart.market_time);
            route.sent = Some(last.clone());
        }
        if state_changed {
            self.tell(owner, ProviderEvent::DataState { state });
        }
        for bar in unsent {
            self.tell(
                owner,
                ProviderEvent::Data(bar_data(instrument, bar, wall_clock_ts())),
            );
        }
    }

    /// Send `event` to `owner`'s sink, if the task still knows the handle,
    /// without waiting on it.
    fn tell(&mut self, owner: AttachmentId, event: ProviderEvent) {
        if let Some(known) = self.owners.get_mut(&owner) {
            known.outlet.deliver(event);
        }
    }
}

/// The time between the requests of a round of `count` symbols over
/// `interval`: an even share of it, but never less than [`MIN_REQUEST_GAP`],
/// so a set too large for the interval stretches the round.
pub(super) fn slot_spacing(interval: Duration, count: u32) -> Duration {
    (interval / count.max(1)).max(MIN_REQUEST_GAP)
}

#[cfg(test)]
mod polled_answer_tests {
    use datamancer_core::ProviderEvent;

    use super::{FailureKind, PairAnswer, PolledAnswer};

    /// Three kinds of failure, told apart.
    const ONE: FailureKind = FailureKind::Transport;
    const TWO: FailureKind = FailureKind::Http(500);
    const THREE: FailureKind = FailureKind::TooLarge;

    /// What `answer` told, when it holds no failure.
    fn told(answer: &PolledAnswer) -> Option<&PairAnswer> {
        match answer {
            PolledAnswer::Settled(told) => Some(told),
            PolledAnswer::Held { .. } => None,
        }
    }

    const ACTIVE: ProviderEvent = ProviderEvent::Subscription { active: true };

    fn failed(message: &str) -> ProviderEvent {
        ProviderEvent::SubscribeFailed {
            message: message.to_string(),
        }
    }

    #[test]
    fn a_new_subscription_is_owed_an_answer() {
        let answer = PolledAnswer::default();
        assert_eq!(told(&answer), Some(&PairAnswer::Untold));
        assert!(answer.is_owed());
        assert_eq!(answer.failing(), None);
    }

    #[test]
    fn an_answered_connection_acknowledges_only_an_owed_subscription() {
        let mut owed = PolledAnswer::Settled(PairAnswer::Untold);
        assert_eq!(owed.connection_answered(), Some(ACTIVE));
        assert_eq!(told(&owed), Some(&PairAnswer::Acknowledged));
        assert_eq!(owed.connection_answered(), None, "acknowledged once");

        let mut failing = PolledAnswer::Settled(PairAnswer::FailureUntold { kind: ONE });
        assert_eq!(
            failing.connection_answered(),
            None,
            "a failing subscription waits for its own outcome"
        );
        assert_eq!(
            told(&failing),
            Some(&PairAnswer::FailureUntold { kind: ONE })
        );
    }

    #[test]
    fn a_refusal_is_reported_once_per_kind() {
        let mut answer = PolledAnswer::Settled(PairAnswer::Acknowledged);
        assert_eq!(answer.refused(ONE, "first"), Some(failed("first")));
        assert_eq!(told(&answer), Some(&PairAnswer::Failed { kind: ONE }));
        assert!(!answer.is_owed(), "told it failed");
        assert_eq!(answer.failing(), Some(&ONE));
        assert_eq!(
            answer.refused(ONE, "again"),
            None,
            "the same kind is told once"
        );
        assert_eq!(answer.refused(TWO, "other"), Some(failed("other")));
        assert_eq!(answer.failing(), Some(&TWO));
    }

    #[test]
    fn an_ended_connection_owes_every_subscription_its_answer_again() {
        for answer in [PairAnswer::Untold, PairAnswer::Acknowledged] {
            let mut answer = PolledAnswer::Settled(answer);
            answer.connection_ended();
            assert_eq!(told(&answer), Some(&PairAnswer::Untold));
        }
        let mut failing = PolledAnswer::Settled(PairAnswer::Failed { kind: ONE });
        failing.connection_ended();
        assert_eq!(
            told(&failing),
            Some(&PairAnswer::FailureUntold { kind: ONE }),
            "a known failure survives the outage"
        );
        assert_eq!(
            failing.connection_answered(),
            None,
            "and is not acknowledged before its own outcome"
        );
        assert_eq!(
            failing.refused(ONE, "recurs"),
            Some(failed("recurs")),
            "a failure that recurs is reported again"
        );
    }

    #[test]
    fn a_subscription_is_owed_until_told_on_this_connection() {
        assert!(PolledAnswer::Settled(PairAnswer::Untold).is_owed());
        assert!(
            PolledAnswer::Settled(PairAnswer::FailureUntold { kind: ONE }).is_owed(),
            "a failure not yet reported on this connection is owed"
        );
        assert!(!PolledAnswer::Settled(PairAnswer::Acknowledged).is_owed());
        assert!(
            !PolledAnswer::Settled(PairAnswer::Failed { kind: ONE }).is_owed(),
            "a subscription told it failed is owed nothing"
        );
        assert!(unreported(ONE, "down", PairAnswer::Untold).is_owed());
        assert!(!unreported(TWO, "down", PairAnswer::Failed { kind: ONE }).is_owed());
    }

    fn unreported(kind: FailureKind, message: &str, before: PairAnswer) -> PolledAnswer {
        PolledAnswer::Held {
            kind,
            message: message.to_string(),
            over: before,
        }
    }

    #[test]
    fn a_failed_fetch_is_held_unreported_over_what_was_told() {
        for before in [
            PairAnswer::Untold,
            PairAnswer::Acknowledged,
            PairAnswer::Failed { kind: ONE },
        ] {
            let mut answer = PolledAnswer::Settled(before.clone());
            answer.fetch_failed(TWO, "down".to_string());
            assert_eq!(answer, unreported(TWO, "down", before.clone()));
            assert_ne!(
                told(&answer),
                Some(&PairAnswer::Acknowledged),
                "not acknowledged while held"
            );
            assert_eq!(
                answer.is_owed(),
                PolledAnswer::Settled(before.clone()).is_owed(),
                "owed what it was owed before"
            );
            answer.fetch_failed(THREE, "again".to_string());
            assert_eq!(
                answer,
                unreported(THREE, "again", before),
                "a later failure replaces the held one over the same answer"
            );
        }
    }

    #[test]
    fn an_answered_connection_does_not_acknowledge_an_unreported_failure() {
        for before in [PairAnswer::Untold, PairAnswer::Acknowledged] {
            let mut answer = unreported(ONE, "down", before);
            let held = answer.clone();
            assert_eq!(answer.connection_answered(), None);
            assert_eq!(answer, held, "still held");
        }
    }

    #[test]
    fn taking_an_unreported_failure_returns_to_what_was_told() {
        let mut answer = unreported(ONE, "down", PairAnswer::Acknowledged);
        assert_eq!(answer.take_unreported(), Some((ONE, "down".to_string())));
        assert_eq!(told(&answer), Some(&PairAnswer::Acknowledged));
        assert_eq!(answer.take_unreported(), None, "nothing held now");

        let mut owed = unreported(ONE, "down", PairAnswer::Untold);
        assert_eq!(owed.take_unreported(), Some((ONE, "down".to_string())));
        assert_eq!(
            owed.refused(ONE, "down"),
            Some(failed("down")),
            "the taken failure is reported against what was told"
        );
    }

    #[test]
    fn a_dismissed_unreported_failure_leaves_what_was_told() {
        let failing = PairAnswer::Failed { kind: ONE };
        let mut answer = unreported(TWO, "down", failing.clone());
        answer.dismiss_unreported();
        assert_eq!(told(&answer), Some(&failing));
        assert_eq!(answer.failing(), Some(&ONE));
    }

    #[test]
    fn an_unreported_failure_goes_with_the_connection() {
        let mut acknowledged = unreported(ONE, "down", PairAnswer::Acknowledged);
        acknowledged.connection_ended();
        assert_eq!(told(&acknowledged), Some(&PairAnswer::Untold));

        let mut failing = unreported(TWO, "down", PairAnswer::Failed { kind: ONE });
        failing.connection_ended();
        assert_eq!(
            told(&failing),
            Some(&PairAnswer::FailureUntold { kind: ONE })
        );
    }

    #[test]
    fn an_accepted_or_refused_subscription_settles_an_unreported_failure() {
        let mut accepted = unreported(ONE, "down", PairAnswer::Acknowledged);
        assert_eq!(accepted.accepted(), None, "already told it is active");
        assert_eq!(told(&accepted), Some(&PairAnswer::Acknowledged));

        let mut refused = unreported(ONE, "down", PairAnswer::Failed { kind: ONE });
        assert_eq!(
            refused.refused(ONE, "down"),
            None,
            "already told of this kind"
        );
        assert_eq!(told(&refused), Some(&PairAnswer::Failed { kind: ONE }));
    }
}
