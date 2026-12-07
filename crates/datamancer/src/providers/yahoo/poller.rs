//! The provider-wide poll task and the live handles onto it.
//!
//! Every live handle of one [`YahooProvider`](super::YahooProvider) shares one
//! poll task, the way the Alpaca providers share one hub: the task owns the
//! routes, one per active pair, keyed by the pair and naming the handle whose
//! session sink the pair's events go to. A round fetches every routed symbol
//! once, whichever handle routes it, spread across the interval, so the
//! spacing, the rate-limit backoff and the failed-round count cover the
//! provider as a whole. A pair's bars and states go only to its own handle's
//! sink; `ProviderConnected` and `ProviderDisconnected` go to every handle
//! with a route.
//!
//! The task starts with the first live handle and ends once no handle
//! remains: each handle holds a command sender and the provider's slot only a
//! weak one, so the task's command channel closes when the last handle closes
//! or is dropped.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use datamancer_core::{
    ControlKind, DisconnectCause, Error, EventKind, Instrument, LiveHandle, MarketDataState,
    MarketEvent, Result, Surface, Timestamp,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::chart::{Chart, DailyBar};
use super::client::{FailureKind, FetchError, Range, YahooClient};
use super::throttle::{MIN_REQUEST_GAP, after};
use super::{
    DAILY, PROVIDER_ID, YahooSettings, bar_event, data_state, disabled, require_enabled,
    served_class,
};
use crate::providers::runtime::{SettingsSource, Watched, control_event, wall_clock_ts};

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
    state: std::sync::Mutex<SlotState>,
}

struct SlotState {
    active: Option<ActivePoller>,
    #[cfg(test)]
    spawns: usize,
}

struct ActivePoller {
    /// Weak, so the slot never keeps the task alive: it lives while a handle
    /// does.
    commands: mpsc::WeakUnboundedSender<Command>,
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "observed by the lifecycle test only")
    )]
    task: JoinHandle<()>,
}

impl PollerSlot {
    pub(super) fn new(client: Arc<YahooClient>, settings: SettingsSource<YahooSettings>) -> Self {
        Self {
            client,
            settings,
            state: std::sync::Mutex::new(SlotState {
                active: None,
                #[cfg(test)]
                spawns: 0,
            }),
        }
    }

    /// A handle onto the shared task, its pairs' events routed to `sink`;
    /// spawns the task if none runs.
    pub(super) fn attach(&self, sink: mpsc::Sender<MarketEvent>) -> Result<YahooLiveHandle> {
        let commands = self.ensure();
        let id = HandleId::next();
        commands
            .send(Command::Attach { owner: id, sink })
            .map_err(|_| Error::SessionClosed)?;
        Ok(YahooLiveHandle {
            client: Arc::clone(&self.client),
            settings: self.settings.clone(),
            commands,
            id,
        })
    }

    /// The slot's state. The lock is never held across an await, and the
    /// state is written only after a spawn has returned, so a poisoned lock
    /// still guards a consistent state.
    fn state(&self) -> std::sync::MutexGuard<'_, SlotState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The running task's command sender, spawning the task if none runs or
    /// the last one has ended.
    fn ensure(&self) -> mpsc::UnboundedSender<Command> {
        let mut state = self.state();
        if let Some(active) = &state.active
            && let Some(commands) = active.commands.upgrade()
            && !commands.is_closed()
        {
            return commands;
        }
        let (commands, command_rx) = mpsc::unbounded_channel();
        let poller = Poller {
            client: Arc::clone(&self.client),
            watch: self.settings.read().into_watch(),
            settings: self.settings.clone(),
            commands: command_rx,
            owners: BTreeMap::new(),
            routes: BTreeMap::new(),
            link: Link::Untold,
            anchor: None,
            last_asked: None,
            failed_rounds: 0,
        };
        let task = tokio::spawn(poller.run());
        #[cfg(test)]
        {
            state.spawns += 1;
        }
        state.active = Some(ActivePoller {
            commands: commands.downgrade(),
            task,
        });
        commands
    }

    /// How many poll tasks this slot has spawned (test observability).
    #[cfg(test)]
    pub(super) fn spawns(&self) -> usize {
        self.state().spawns
    }

    /// Take the poll task out of the slot (test observability).
    #[cfg(test)]
    pub(super) fn take_task(&self) -> Option<JoinHandle<()>> {
        self.state().active.take().map(|active| active.task)
    }
}

// ---------------------------------------------------------------------------
// Commands and the live handle
// ---------------------------------------------------------------------------

/// Which handle a route belongs to, so a handle's commands and its pairs'
/// events reach only its own sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct HandleId(u64);

impl HandleId {
    fn next() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        Self(NEXT.fetch_add(1, Ordering::Relaxed))
    }
}

enum Command {
    /// A new handle, whose pairs' events go to `sink`.
    Attach {
        owner: HandleId,
        sink: mpsc::Sender<MarketEvent>,
    },
    /// Route `instrument` to `owner`, with the chart the subscribe fetched.
    Subscribe {
        owner: HandleId,
        instrument: Instrument,
        chart: Chart,
        ack: oneshot::Sender<Result<()>>,
    },
    /// Drop `owner`'s route for `instrument`, if it holds one.
    Unsubscribe {
        owner: HandleId,
        instrument: Instrument,
        ack: oneshot::Sender<()>,
    },
    /// End `owner`'s pairs and drop its sink; the ack, sent once the sink is
    /// dropped, says whether the task still knew the handle.
    Close {
        owner: HandleId,
        ack: oneshot::Sender<bool>,
    },
    /// `owner` was dropped: forget its routes and sink.
    Detach { owner: HandleId },
}

/// One session's handle onto the shared poll task.
pub(super) struct YahooLiveHandle {
    client: Arc<YahooClient>,
    settings: SettingsSource<YahooSettings>,
    commands: mpsc::UnboundedSender<Command>,
    id: HandleId,
}

impl YahooLiveHandle {
    fn command(&self, command: Command) -> Result<()> {
        self.commands
            .send(command)
            .map_err(|_| Error::SessionClosed)
    }
}

impl Drop for YahooLiveHandle {
    fn drop(&mut self) {
        // After a close the task has already forgotten the handle, and this
        // is a no-op; without one it stops polling the handle's pairs.
        let _ = self.commands.send(Command::Detach { owner: self.id });
    }
}

#[async_trait]
impl LiveHandle for YahooLiveHandle {
    async fn subscribe(&self, instrument: Instrument, kind: EventKind) -> Result<()> {
        if kind != DAILY {
            return Err(Error::UnsupportedEventKind {
                kind,
                instrument,
                surface: Surface::Live,
            });
        }
        if self.commands.is_closed() {
            return Err(Error::SessionClosed);
        }
        require_enabled(&self.settings)?;
        let chart = self
            .client
            .fetch(instrument.symbol(), Range::Recent)
            .await?;
        served_class(instrument.symbol(), &chart)?;
        let (ack, acked) = oneshot::channel();
        self.command(Command::Subscribe {
            owner: self.id,
            instrument,
            chart,
            ack,
        })?;
        acked.await.map_err(|_| Error::SessionClosed)?
    }

    async fn unsubscribe(&self, instrument: Instrument, kind: EventKind) -> Result<()> {
        if kind != DAILY {
            // No other kind is ever active, so there is nothing to end.
            if self.commands.is_closed() {
                return Err(Error::SessionClosed);
            }
            return Ok(());
        }
        let (ack, acked) = oneshot::channel();
        self.command(Command::Unsubscribe {
            owner: self.id,
            instrument,
            ack,
        })?;
        acked.await.map_err(|_| Error::SessionClosed)
    }

    async fn close(self: Box<Self>) -> Result<()> {
        let (ack, acked) = oneshot::channel();
        // A failed send drops the ack sender with the command, so the wait
        // below ends at once.
        let _ = self.commands.send(Command::Close {
            owner: self.id,
            ack,
        });
        match acked.await {
            Ok(true) => Ok(()),
            Ok(false) | Err(_) => Err(Error::SessionClosed),
        }
    }
}

// ---------------------------------------------------------------------------
// Poll task
// ---------------------------------------------------------------------------

/// A handle the task knows: its session sink and what that sink was last
/// told about the provider's connection.
struct Owner {
    sink: mpsc::Sender<MarketEvent>,
    told: Link,
}

/// One active pair, `(instrument, DAILY)`: the handle it is routed to and
/// what that handle's sink was last told for it.
struct Route {
    owner: HandleId,
    /// Yahoo's market time of the last bar sent.
    market_time: Option<Timestamp>,
    sent: Option<DailyBar>,
    state_told: Option<MarketDataState>,
    /// The kind of failure last reported for the pair alone, while its
    /// fetches keep failing.
    failing: Option<FailureKind>,
    /// This round's failed fetch, until the round reports it or a fetch
    /// for the pair succeeds.
    pending: Option<FetchError>,
}

impl Route {
    fn new(owner: HandleId) -> Self {
        Self {
            owner,
            market_time: None,
            sent: None,
            state_told: None,
            failing: None,
            pending: None,
        }
    }
}

/// What the provider's connection was last reported as.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Link {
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
    /// No open handle routes the pair any more.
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
    /// Yahoo answered at least once, if only to refuse a symbol or to rate
    /// limit one.
    reached: bool,
    /// The rate limit that ended the round early, if one did.
    limit: Option<Limit>,
    last_error: Option<String>,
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
    owners: BTreeMap<HandleId, Owner>,
    /// The active pairs, every one `(instrument, DAILY)`, keyed by the
    /// instrument. The session registry's one-live-session-per-pair rule
    /// keeps one route per pair.
    routes: BTreeMap<Instrument, Route>,
    link: Link,
    /// Start of the last round, or of the polling: the next round is due one
    /// interval after it. `None` while nothing is polled.
    anchor: Option<Instant>,
    /// The symbol last asked for: the next round starts with the one after
    /// it.
    last_asked: Option<Instrument>,
    failed_rounds: u32,
}

impl Poller {
    async fn run(mut self) {
        loop {
            self.prune();
            if self.settings.current().is_none() {
                self.anchor = None;
                self.failed_rounds = 0;
                self.announce_down(DisconnectCause::Disabled, "provider disabled".to_string())
                    .await;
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
    }

    /// Forget the handles whose sinks have closed, and their routes, so
    /// nothing is fetched for a session that has gone.
    fn prune(&mut self) {
        self.owners.retain(|_, owner| !owner.sink.is_closed());
        let owners = &self.owners;
        self.routes
            .retain(|_, route| owners.contains_key(&route.owner));
    }

    /// Wait until `deadline` (forever when `None`), answering commands
    /// meanwhile, ahead of the deadline when both are ready.
    async fn wait(&mut self, deadline: Option<Instant>) -> Wake {
        loop {
            let due = async {
                match deadline {
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                biased;
                command = self.commands.recv() => {
                    let Some(command) = command else {
                        return Wake::Ended;
                    };
                    self.handle(command).await;
                    if deadline.is_none() {
                        return Wake::Changed;
                    }
                }
                _ = self.watch.changed() => return Wake::Changed,
                () = due => return Wake::Due,
            }
        }
    }

    /// Fetch `instrument`'s chart, answering commands while the request is
    /// in flight. A command that leaves no open handle routing the pair
    /// abandons the request, and so do settings that disable the provider.
    ///
    /// The request is driven while a command is handled too, and an answer
    /// that comes meanwhile is kept until the commands waiting have been
    /// handled: a command can wait for room in a handle's sink for longer
    /// than the request's timeout, and a request not driven for that long
    /// would fail though Yahoo answered it in time.
    async fn fetch(&mut self, instrument: &Instrument) -> Fetched {
        let client = Arc::clone(&self.client);
        let fetch = client.fetch(instrument.symbol(), Range::Recent);
        tokio::pin!(fetch);
        let mut answer = None;
        loop {
            let command = match answer.take() {
                None => tokio::select! {
                    biased;
                    command = self.commands.recv() => command,
                    // Disabling stops the polling at once: the answer, if
                    // it comes, is not sent.
                    _ = self.watch.changed() => {
                        if self.settings.current().is_none() {
                            return Fetched::Disabled;
                        }
                        continue;
                    }
                    given = &mut fetch => return Fetched::Answer(given),
                },
                Some(given) => match self.commands.try_recv() {
                    Ok(command) => {
                        answer = Some(given);
                        Some(command)
                    }
                    // An answer that waited behind a command may find the
                    // provider disabled since: it is not sent.
                    Err(mpsc::error::TryRecvError::Empty) if self.settings.current().is_none() => {
                        return Fetched::Disabled;
                    }
                    Err(mpsc::error::TryRecvError::Empty) => return Fetched::Answer(given),
                    Err(mpsc::error::TryRecvError::Disconnected) => None,
                },
            };
            let Some(command) = command else {
                return Fetched::Ended;
            };
            {
                let handling = self.handle(command);
                tokio::pin!(handling);
                loop {
                    tokio::select! {
                        biased;
                        () = &mut handling => break,
                        given = &mut fetch, if answer.is_none() => answer = Some(given),
                    }
                }
            }
            if self.served_by(instrument).is_none() {
                return Fetched::Abandoned;
            }
        }
    }

    async fn handle(&mut self, command: Command) {
        match command {
            Command::Attach { owner, sink } => {
                self.owners.insert(
                    owner,
                    Owner {
                        sink,
                        told: Link::Untold,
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
                    Err(disabled())
                } else if self
                    .owners
                    .get(&owner)
                    .is_none_or(|known| known.sink.is_closed())
                {
                    Err(Error::SessionClosed)
                } else {
                    self.subscribed(owner, instrument, &chart).await;
                    Ok(())
                };
                let _ = ack.send(result);
            }
            Command::Unsubscribe {
                owner,
                instrument,
                ack,
            } => {
                let held = self
                    .routes
                    .get(&instrument)
                    .is_some_and(|route| route.owner == owner);
                if held {
                    self.routes.remove(&instrument);
                    self.tell(owner, subscription_changed(instrument, false))
                        .await;
                }
                let _ = ack.send(());
            }
            Command::Close { owner, ack } => {
                let known = self.end_owner(owner).await;
                let _ = ack.send(known);
            }
            Command::Detach { owner } => {
                self.owners.remove(&owner);
                self.routes.retain(|_, route| route.owner != owner);
            }
        }
    }

    /// Route `instrument` to `owner` and tell its sink so, then send what
    /// `chart` holds for it. A handle re-subscribing its own pair keeps what
    /// its sink was told; a pair taken from another handle starts afresh.
    async fn subscribed(&mut self, owner: HandleId, instrument: Instrument, chart: &Chart) {
        match self.routes.entry(instrument.clone()) {
            Entry::Occupied(entry) if entry.get().owner == owner => {}
            Entry::Occupied(mut entry) => *entry.get_mut() = Route::new(owner),
            Entry::Vacant(entry) => {
                entry.insert(Route::new(owner));
            }
        }
        self.connected().await;
        self.tell(owner, subscription_changed(instrument.clone(), true))
            .await;
        self.recovered(&instrument);
        self.emit(&instrument, chart).await;
    }

    /// End `owner`'s pairs on its sink, then drop the sink. `false` when the
    /// task no longer knew the handle (its sink had closed).
    async fn end_owner(&mut self, owner: HandleId) -> bool {
        let Some(known) = self.owners.remove(&owner) else {
            return false;
        };
        let ended: Vec<Instrument> = self
            .routes
            .extract_if(.., |_, route| route.owner == owner)
            .map(|(instrument, _)| instrument)
            .collect();
        for instrument in ended {
            let _ = known
                .sink
                .send(subscription_changed(instrument, false))
                .await;
        }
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
    /// A round fails when Yahoo answered none of its requests, and only
    /// failed rounds count towards the disconnect. A rate limit is an answer,
    /// and a round the client's gate ended without asking is neither a
    /// failed round nor an answered one. In a round Yahoo did answer, a pair
    /// whose fetch failed is told so on its own.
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
            route.pending = None;
        }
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
                    tally.succeeded = true;
                    self.connected().await;
                    if still_routed {
                        self.recovered(instrument);
                        self.emit(instrument, &chart).await;
                    }
                }
                // Nothing was asked, so there is nothing to tell the pair.
                Err(FetchError::HeldBack(_)) => {
                    tally.limit = Some(Limit::HeldBack);
                    break;
                }
                Err(err) => {
                    let rate_limited = matches!(err, FetchError::RateLimited(_));
                    let refused = matches!(&err, FetchError::Chart(e) if e.is_refusal());
                    if rate_limited || refused {
                        tally.reached = true;
                        self.connected().await;
                    }
                    tally.last_error = Some(err.to_string());
                    if still_routed && let Some(route) = self.routes.get_mut(instrument) {
                        route.pending = Some(err);
                    }
                    if rate_limited {
                        tally.limit = Some(Limit::Answered);
                        break;
                    }
                }
            }
        }
        let reachable = tally.succeeded || tally.reached;
        let failures: Vec<(Instrument, FetchError)> = self
            .routes
            .iter_mut()
            .filter_map(|(instrument, route)| Some((instrument.clone(), route.pending.take()?)))
            .collect();
        if reachable {
            // Yahoo answered this round, so a pair that failed failed alone.
            for (instrument, err) in failures {
                self.report_failure(instrument, &err).await;
            }
        }
        if tally.succeeded && tally.limit.is_none() {
            self.client.throttle().clean_round(limits_at_start);
        }
        if !reachable
            && tally.limit != Some(Limit::HeldBack)
            && let Some(error) = tally.last_error
        {
            self.failed_rounds += 1;
            if self.failed_rounds >= FAILED_ROUNDS_TO_DISCONNECT {
                self.announce_down(DisconnectCause::Error, error).await;
            }
        }
        Wake::Due
    }

    /// Tell a pair whose fetch failed while Yahoo answered others, once per
    /// distinct kind of failure, a subscription error with the failure's
    /// text, and that its state is no longer known.
    async fn report_failure(&mut self, instrument: Instrument, err: &FetchError) {
        let Some(route) = self.routes.get_mut(&instrument) else {
            return;
        };
        let owner = route.owner;
        let kind = err.kind();
        if route.failing.as_ref() == Some(&kind) {
            return;
        }
        let text = err.to_string();
        if route.failing.replace(kind).is_none() {
            tracing::warn!(
                provider = PROVIDER_ID,
                symbol = instrument.symbol(),
                error = %text,
                "symbol failing"
            );
        }
        let unknown_untold =
            route.state_told.replace(MarketDataState::Unknown) != Some(MarketDataState::Unknown);
        self.tell(
            owner,
            control_event(ControlKind::subscription_error(
                PROVIDER_ID,
                instrument.clone(),
                DAILY,
                text,
            )),
        )
        .await;
        if unknown_untold {
            self.tell(owner, state_event(instrument, MarketDataState::Unknown))
                .await;
        }
    }

    /// A fetch for `instrument` succeeded: it is no longer failing.
    fn recovered(&mut self, instrument: &Instrument) {
        let Some(route) = self.routes.get_mut(instrument) else {
            return;
        };
        route.pending = None;
        if route.failing.take().is_some() {
            tracing::info!(
                provider = PROVIDER_ID,
                symbol = instrument.symbol(),
                "symbol recovered"
            );
        }
    }

    /// The handle `instrument` is routed to, if its sink is open.
    fn served_by(&self, instrument: &Instrument) -> Option<HandleId> {
        let owner = self.routes.get(instrument)?.owner;
        self.owners
            .get(&owner)
            .filter(|known| !known.sink.is_closed())
            .map(|_| owner)
    }

    fn routed_owners(&self) -> BTreeSet<HandleId> {
        self.routes.values().map(|route| route.owner).collect()
    }

    /// Yahoo answered: the provider is up. Clears the failed-round count and
    /// tells every handle with a route that has not been told so since it
    /// was last told otherwise.
    async fn connected(&mut self) {
        self.failed_rounds = 0;
        if matches!(self.link, Link::Down(_)) {
            tracing::info!(provider = PROVIDER_ID, "provider back up");
        }
        self.link = Link::Connected;
        let routed = self.routed_owners();
        for (id, owner) in &mut self.owners {
            if owner.told == Link::Connected || !routed.contains(id) {
                continue;
            }
            owner.told = Link::Connected;
            let _ = owner
                .sink
                .send(control_event(ControlKind::ProviderConnected {
                    provider: PROVIDER_ID.to_string(),
                }))
                .await;
        }
    }

    /// Report the provider down for `cause`, once per cause: every handle
    /// with a route is told so, then each pair told a state other than
    /// `Unknown` is told `Unknown`, as the hub does.
    async fn announce_down(&mut self, cause: DisconnectCause, reason: String) {
        if self.link == Link::Down(cause) {
            return;
        }
        if cause == DisconnectCause::Error {
            tracing::warn!(provider = PROVIDER_ID, %reason, "provider down");
        } else {
            tracing::info!(provider = PROVIDER_ID, ?cause, "provider down");
        }
        self.link = Link::Down(cause);
        let routed = self.routed_owners();
        for (id, owner) in &mut self.owners {
            // A handle with no route is sent nothing, so what it was last
            // told stands.
            if !routed.contains(id) {
                continue;
            }
            owner.told = Link::Down(cause);
            let _ = owner
                .sink
                .send(control_event(ControlKind::ProviderDisconnected {
                    provider: PROVIDER_ID.to_string(),
                    reason: reason.clone(),
                    cause,
                }))
                .await;
        }
        for (instrument, route) in &mut self.routes {
            let Some(owner) = self.owners.get(&route.owner) else {
                continue;
            };
            if let Some(told) = route.state_told.as_mut()
                && *told != MarketDataState::Unknown
            {
                *told = MarketDataState::Unknown;
                let _ = owner
                    .sink
                    .send(state_event(instrument.clone(), MarketDataState::Unknown))
                    .await;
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
    async fn emit(&mut self, instrument: &Instrument, chart: &Chart) {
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
            self.tell(owner, state_event(instrument.clone(), state))
                .await;
        }
        for bar in unsent {
            self.tell(owner, bar_event(instrument, bar, wall_clock_ts()))
                .await;
        }
    }

    /// Send `event` to `owner`'s sink, if the task still knows the handle.
    async fn tell(&self, owner: HandleId, event: MarketEvent) {
        if let Some(known) = self.owners.get(&owner) {
            let _ = known.sink.send(event).await;
        }
    }
}

fn subscription_changed(instrument: Instrument, active: bool) -> MarketEvent {
    control_event(ControlKind::SubscriptionChanged {
        provider: PROVIDER_ID.to_string(),
        instrument,
        kind: DAILY,
        active,
    })
}

fn state_event(instrument: Instrument, state: MarketDataState) -> MarketEvent {
    control_event(ControlKind::MarketDataState {
        instrument,
        kind: DAILY,
        state,
    })
}

/// The time between the requests of a round of `count` symbols over
/// `interval`: an even share of it, but never less than [`MIN_REQUEST_GAP`],
/// so a set too large for the interval stretches the round.
pub(super) fn slot_spacing(interval: Duration, count: u32) -> Duration {
    (interval / count.max(1)).max(MIN_REQUEST_GAP)
}
