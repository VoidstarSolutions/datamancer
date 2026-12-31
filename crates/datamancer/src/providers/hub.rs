//! The streaming hub behind an Alpaca provider's live sessions.
//!
//! A provider spawns one hub task (through its [`HubSlot`]) and hands every
//! session a [`SharedLiveHandle`] onto it. The hub owns the one upstream
//! connection: it connects through the provider's [`Connector`], applies the
//! aggregate subscription set, routes each event to the sink of the session
//! that owns its `(instrument, kind)`, and handles parking, backoff and
//! reconnects. The upstream reports each pair's data state as an event; the
//! hub forwards it to that pair's route once per change per connection.
//! The hub records the pairs the venue may hold on its connection, and after
//! every command, every session's sink that closes, every retry and every
//! connect it reconciles them with its routes, which is the one way every
//! pair leaves the venue: a pair no route still wants is removed upstream,
//! however its route went, a close included, and a removal the venue
//! refuses is tried again on the backoff schedule while the link is up.
//! Each route hears its subscription go active once per connection, when a
//! re-subscribe or a later subscribe applies the set with it in; a refused
//! re-subscribe is each route's failed subscribe, and the hub keeps
//! re-applying the set on its backoff schedule while the link is up.
//! Every call on the upstream is bounded: a connect, an add, a removal or a
//! close the server leaves unanswered ends the connection as a dead link,
//! never as a refusal of the key.
//! The hub never waits on a route: each route sends through an [`Outlet`],
//! so a route whose sink is full stalls no other, and is owed what the
//! [delivery module](super::delivery#what-a-full-sink-is-owed) says, sent
//! before its next event once it has room, or sooner, as the hub tries again
//! while anything is owed; a route that ends owing its sink something leaves
//! that behind as a tail, sent the same way (see [`Route`]), and still sent
//! once the hub has exited, for up to
//! [`TAIL_AT_EXIT_WAIT`](super::delivery::TAIL_AT_EXIT_WAIT).
//! The hub takes Alpaca's parsed symbols and streamed kinds as they are;
//! what differs between the providers sits behind [`Connector`],
//! [`Upstream`] and [`SubscriptionSet`], and the loop is generic over them,
//! so the per-message path stays monomorphic.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use datamancer_core::{
    CloseOutcome, CredentialStanding, DisconnectCause, EventKind, Instrument, MarketDataState,
    ProviderData, ProviderEvent, ProviderId, Result, SubscribeError,
};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::after;
use super::alpaca_common::{AlpacaInstrument, StreamedKind};
use super::answer::Answer;
use super::credentials::{
    CredentialsSource, KeyIdentity, KeyShape, KeyStanding, PresentCredentials, ProviderKey,
    Refusals,
};
#[cfg(test)]
use super::delivery::{Backlog, TAIL_AT_EXIT_WAIT};
use super::delivery::{
    Outlet, Tails, catch_up_interval, catch_up_tails, leave_tails, sink_closed_before_subscribe,
};
#[cfg(test)]
use super::runtime::Spawned;
use super::runtime::{SettingsSource, Strong, TaskSlot, WatchRead, Watched};
use crate::session::ReconnectPolicy;

/// How a failure's [`Classify::classify`] reads a failed connect, a refused
/// re-subscribe or a failed stream, and so what the hub does about it. A
/// rejected key from a watched source parks the hub (retrying cannot help,
/// provisioning can; [`Disconnected`] says what ends a park); one
/// from a static source, and everything transient, backs off. A connect
/// refused in a way that may be either a rejected key or a key another
/// connection holds ([`Self::RejectedOrBusy`]) is retried
/// [`CONNECT_REFUSALS_BEFORE_PARK`] times before the park, since the busy
/// case clears once that other connection closes; a clear rejection parks
/// at once. A session's subscribe the upstream refuses is only answered by
/// its class and never parks the hub; the hub's own re-subscribe, on a
/// fresh connection or a retry of it, refused as a rejected credential,
/// ends that connection like a failed stream.
/// Which of an upstream's failures are which is the failure type's to say,
/// in its [`Classify`] impl.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StreamFailure {
    /// The key is rejected.
    Unauthenticated,
    /// The key is rejected, or another connection on it holds the
    /// slot: the upstream cannot say which. Handled as a rejection, except
    /// that a connect refused so is retried before the park.
    RejectedOrBusy,
    /// Anything else: it may clear on its own.
    Transient,
}

impl StreamFailure {
    /// Whether the failure is, or may be, a rejection of the key, which is
    /// what the routes hear, and what parks a watched source.
    fn rejects_key(self) -> bool {
        matches!(self, Self::Unauthenticated | Self::RejectedOrBusy)
    }
}

/// Why the hub has no connection, which says what ends the wait besides a
/// settings change, and what a subscribe arriving meanwhile is refused
/// with: a credential park, and a backoff after a rejected credential, are
/// `SubscribeError::Unauthenticated`, a disable is
/// `SubscribeError::ProviderDisabled`, any other backoff is
/// `SubscribeError::Provider`. An unsubscribe arriving meanwhile is
/// applied and succeeds.
#[derive(Debug, Clone, Copy)]
enum Disconnected {
    /// Parked until the settings re-enable the provider; a key the
    /// credential source gives meanwhile, or its clear, is judged where it
    /// arrives, the park going on.
    Disabled,
    /// Parked until a watched credential source delivers its first value.
    MissingCredentials,
    /// Parked until a watched credential source rotates a rejected key,
    /// or can rotate no more.
    RejectedCredentials,
    /// Sleeping out a backoff until `until` before the next connect, after
    /// a failure the routes heard as `cause`; after a rejected key, only
    /// until a watched credential source delivers a value, if it does first.
    /// After any other failure a key given meanwhile, or its clear, is
    /// judged where it arrives, the sleep going on.
    Reconnecting {
        until: Instant,
        cause: DisconnectCause,
    },
}

impl Disconnected {
    /// The error a subscribe is refused with while in this state.
    fn refusal(self) -> SubscribeError {
        match self {
            Self::Disabled => SubscribeError::ProviderDisabled,
            Self::MissingCredentials => SubscribeError::Unauthenticated {
                message: "waiting for credentials".to_string(),
            },
            Self::RejectedCredentials => SubscribeError::Unauthenticated {
                message: "waiting for new credentials after auth rejection".to_string(),
            },
            Self::Reconnecting {
                cause: DisconnectCause::Unauthenticated,
                ..
            } => SubscribeError::Unauthenticated {
                message: "credentials rejected; retrying after a backoff".to_string(),
            },
            Self::Reconnecting { .. } => SubscribeError::Provider {
                message: "provider is reconnecting".to_string(),
            },
        }
    }

    /// Resolves once the wait in this state is over, with what the hub does
    /// next: a credential park by what the watched credential source `rx`
    /// does, a value it delivers ending the park as [`Next::KeyDelivered`],
    /// a backoff by the clock, or, after a rejected key, by such a value if
    /// it lands first, since it is what the refusal waits on. A rejected
    /// key whose source can rotate no more is retried like a static one;
    /// credentials that never came cannot come once their sender is gone,
    /// so that park goes on. Where a delivery does not end the wait (a
    /// disable, any other backoff) it resolves with the value instead, for
    /// the hub to judge before it waits again; a disable otherwise pends,
    /// only a settings change ending it.
    async fn ended<K: ProviderKey>(self, rx: &mut CredentialsRx<K>) -> Waited<K> {
        match self {
            Self::Disabled => Waited::Given(rx.changed().await),
            Self::MissingCredentials => {
                rx.changed().await;
                Waited::Over(Next::KeyDelivered)
            }
            Self::RejectedCredentials => Waited::Over(match rx.changed_or_gone().await {
                Some(_) => Next::KeyDelivered,
                None => Next::BackOff {
                    cause: DisconnectCause::Unauthenticated,
                },
            }),
            Self::Reconnecting {
                until,
                cause: DisconnectCause::Unauthenticated,
            } => tokio::select! {
                () = tokio::time::sleep_until(until) => Waited::Over(Next::Reconnect),
                _ = rx.changed() => Waited::Over(Next::KeyDelivered),
            },
            Self::Reconnecting { until, .. } => tokio::select! {
                () = tokio::time::sleep_until(until) => Waited::Over(Next::Reconnect),
                given = rx.changed() => Waited::Given(given),
            },
        }
    }

    /// What the routes are told on entering this state, once, unless they
    /// last heard the same cause; `None` where the failure that led here
    /// has told them already.
    const fn announcement(self) -> Option<(DisconnectCause, &'static str)> {
        match self {
            Self::Disabled => Some((DisconnectCause::Disabled, "provider disabled")),
            Self::MissingCredentials => {
                Some((DisconnectCause::Unauthenticated, "credentials missing"))
            }
            Self::RejectedCredentials | Self::Reconnecting { .. } => None,
        }
    }
}

/// What a wait in a [`Disconnected`] state came to.
enum Waited<K> {
    /// The wait is over: what the hub does next.
    Over(Next),
    /// The credential source delivered this value, marked seen, during a
    /// wait it does not end.
    Given(Option<K>),
}

/// A provider's aggregate subscription set, as its upstream takes it. It
/// holds only parsed [`AlpacaInstrument`]s, each with a [`StreamedKind`]: a
/// handle parses the instrument and the kind before the hub hears of them,
/// so no route, and no set, holds a symbol that did not parse or a kind the
/// stream does not carry.
pub(super) trait SubscriptionSet: Clone + Send + Sync + 'static {
    /// The set holding no pair.
    fn empty() -> Self;
    /// Whether the set holds no pair.
    fn is_empty(&self) -> bool;
    /// Add one `(symbol, kind)` pair; one already held stays as it is.
    fn insert(&mut self, symbol: &AlpacaInstrument, kind: StreamedKind);
}

/// How a failure reads, as a [`StreamFailure`], which says what the hub
/// does about it. A property of the failure type, so every upstream that
/// fails the same way classifies the same way.
pub(super) trait Classify {
    /// Whether this failure is a rejected credential, one that may be a
    /// rejected credential or a busy one, or transient.
    fn classify(&self) -> StreamFailure;
}

/// One event an upstream yields, with where the hub sends it.
#[derive(Debug, Clone, PartialEq)]
pub(super) enum UpstreamEvent {
    /// Data, for the route of the pair its instrument and kind name.
    Data(ProviderData),
    /// The data state of `pair`, for that pair's route.
    State {
        /// The pair whose data the state is of.
        pair: (Instrument, EventKind),
        /// The data's state.
        state: MarketDataState,
    },
    /// A venue error that names no pair, for every route.
    VenueError {
        /// The venue's text for the error.
        message: String,
    },
}

/// One connected upstream: the calls the hub makes on it.
///
/// The upstream is the one producer of a pair's data state: it reports a
/// pair's [`MarketDataState`] among the events [`next_events`] yields, when
/// it learns it, again whenever it changes, and again after every [`add`]
/// for each pair of the applied set whose state it knows. It may repeat a
/// state. It reports nothing for a pair while it does not know, and
/// [`MarketDataState::Unknown`] only for a state it cannot name.
///
/// [`next_events`]: Upstream::next_events
/// [`add`]: Upstream::add
pub(super) trait Upstream: Send {
    /// The subscription set this upstream takes.
    type Subs: SubscriptionSet;
    /// What a failed call returns.
    type Failure: std::error::Error + Classify + Send + Sync + 'static;
    /// Apply the aggregate subscription set `subs`.
    ///
    /// Once applied, the upstream reports the state of every pair in `subs`
    /// whose state it knows, pairs it already held included. The hub keeps
    /// no pair's state of its own, so a route newly installed on a pair
    /// already live learns its state only from that report; the hub does not
    /// tell a route the same state twice.
    fn add(
        &mut self,
        subs: &Self::Subs,
    ) -> impl Future<Output = std::result::Result<(), Self::Failure>> + Send;
    /// Remove the pairs in `removal`.
    fn remove(
        &mut self,
        removal: &Self::Subs,
    ) -> impl Future<Output = std::result::Result<(), Self::Failure>> + Send;
    /// The next message, translated into 0..N events.
    ///
    /// Among them may be a pair's state, as an [`UpstreamEvent::State`],
    /// reported as the trait's doc says. The hub sends it to that pair's
    /// route only, as a [`ProviderEvent::DataState`], once per change per
    /// connection, and drops it when no route holds the pair.
    ///
    /// The hub races this future against its other work and drops it
    /// whenever another branch wins, so dropping it mid-await must not lose
    /// a message or a state report.
    fn next_events(
        &mut self,
    ) -> impl Future<Output = std::result::Result<Vec<UpstreamEvent>, Self::Failure>> + Send;
    /// Close the connection.
    fn shut_down(self) -> impl Future<Output = ()> + Send;
}

/// What differs between providers: how to open the upstream. The sources
/// the hub reads are data, not behaviour, and come with the slot as
/// [`HubSources`]; how a failure reads is the failure type's own.
pub(super) trait Connector: Send + Sync + 'static {
    /// The provider id the hub names in the errors it answers a session's
    /// command with and in its log lines.
    const PROVIDER_ID: ProviderId;
    /// The provider's credential type.
    type Key: ProviderKey;
    /// The runtime settings a connect reads.
    type Settings: Clone + Send + Sync + 'static;
    /// The connected upstream; its `Failure` is what a failed connect
    /// returns too.
    type Upstream: Upstream;
    /// Open the upstream with `settings` and `credentials`.
    fn connect(
        &self,
        settings: &Self::Settings,
        credentials: PresentCredentials<Self::Key>,
    ) -> impl Future<Output = std::result::Result<Self::Upstream, FailureOf<Self>>> + Send;
}

/// The failure type of a connector's upstream.
pub(super) type FailureOf<C> = <<C as Connector>::Upstream as Upstream>::Failure;

/// What the hub reads from its provider's configuration: where the settings
/// and credentials come from, and how to back off between failed connects.
#[derive(Clone)]
pub(super) struct HubSources<S, K> {
    /// Where the settings come from; `None` parks the hub disabled.
    pub(super) settings: SettingsSource<S>,
    /// Where the credentials come from; none yet parks the hub.
    pub(super) credentials: CredentialsSource<K>,
    /// Where the hub records whether a watched source's key stands
    /// rejected, for the provider to report: accepted once the source gives
    /// a key, new or the same one again, or a key it gave connects;
    /// rejected once a connect, a subscribe or the stream refuses it, or
    /// once the source has no key to give. Untracked for any other source.
    pub(super) standing: KeyStanding,
    /// The backoff policy between failed connects.
    pub(super) reconnect: ReconnectPolicy,
}

// ---------------------------------------------------------------------------
// Hub slot
// ---------------------------------------------------------------------------

/// A provider's hub task slot, holding its sender [`Strong`]ly, so the hub
/// lives as long as the provider. Its commands carry a parsed
/// [`AlpacaInstrument`] and its [`StreamedKind`].
pub(super) type HubSlot = TaskSlot<HubCommand, Strong>;

/// A slot with no hub running, shared by the provider and each of its live
/// handles; a hub it spawns connects through `connector` and reads
/// `sources`.
pub(super) fn hub_slot<C: Connector>(
    connector: C,
    sources: HubSources<C::Settings, C::Key>,
) -> Arc<HubSlot> {
    // Detached: the hub ends when its command channel closes.
    spawning_hub_slot(connector, sources, drop)
}

/// As [`hub_slot`], with every hub it spawns kept in the returned
/// [`Spawned`], for a test to count them and await one's end.
#[cfg(test)]
pub(super) fn recorded_hub_slot<C: Connector>(
    connector: C,
    sources: HubSources<C::Settings, C::Key>,
) -> (Arc<HubSlot>, Spawned) {
    let spawned = Spawned::default();
    let slot = spawning_hub_slot(connector, sources, spawned.recorder());
    (slot, spawned)
}

/// As [`hub_slot`], handing each hub's task to `keep` as it is spawned.
fn spawning_hub_slot<C: Connector>(
    connector: C,
    sources: HubSources<C::Settings, C::Key>,
    keep: impl Fn(JoinHandle<()>) + Send + Sync + 'static,
) -> Arc<HubSlot> {
    let connector = Arc::new(connector);
    Arc::new(TaskSlot::new(move |cmd_rx| {
        keep(tokio::spawn(run_hub(
            Arc::clone(&connector),
            sources.clone(),
            cmd_rx,
        )));
    }))
}

impl HubSlot {
    /// A session's handle onto the hub, with its events routed to `sink`;
    /// spawns the hub if none runs or the last one has ended.
    pub(super) fn attach(&self, sink: mpsc::Sender<ProviderEvent>) -> SharedLiveHandle {
        SharedLiveHandle::new(self.ensure(), sink)
    }
}

// ---------------------------------------------------------------------------
// Hub command channel and live handle
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub(super) enum HubCommand {
    Subscribe {
        symbol: AlpacaInstrument,
        kind: StreamedKind,
        owner: RouteOwner,
        sink: mpsc::Sender<ProviderEvent>,
        ack: oneshot::Sender<Result<(), SubscribeError>>,
    },
    /// Answered once the hub has dropped `owner`'s route, or found it has
    /// none for the pair.
    Unsubscribe {
        symbol: AlpacaInstrument,
        kind: StreamedKind,
        owner: RouteOwner,
        ack: oneshot::Sender<()>,
    },
    /// `owner`'s subscription was dropped without a close: remove its pair
    /// as a close would, answering nobody. Ignored when `owner` has no
    /// route for the pair.
    Release {
        symbol: AlpacaInstrument,
        kind: StreamedKind,
        owner: RouteOwner,
    },
}

/// Which handle a route belongs to, so a handle's commands reach only its
/// own route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RouteOwner(u64);

impl RouteOwner {
    /// An id no other handle has.
    fn next() -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        Self(NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed))
    }
}

/// One session's handle onto the shared hub, not yet subscribed: it holds
/// the session's sink until [`Self::subscribe`] carries it to the hub. The
/// socket itself belongs to the hub, never to a handle. It takes a parsed
/// [`AlpacaInstrument`], never a bare instrument, so whoever holds one has
/// parsed the instrument it subscribes.
pub(super) struct SharedLiveHandle {
    cmd_tx: mpsc::Sender<HubCommand>,
    sink: mpsc::Sender<ProviderEvent>,
}

impl SharedLiveHandle {
    /// A handle onto a hub that commands it over `cmd_tx` and has its
    /// events routed to `sink`.
    fn new(cmd_tx: mpsc::Sender<HubCommand>, sink: mpsc::Sender<ProviderEvent>) -> Self {
        Self { cmd_tx, sink }
    }

    /// Subscribe `(symbol, kind)`, routing its events to the session's
    /// sink, as [`LiveHandle::subscribe`](datamancer_core::LiveHandle::subscribe) says.
    ///
    /// The sink moves to the hub, so while the pair is routed the hub's
    /// route is its only strong sender: the sink closes when the hub drops
    /// the route, however the hub ends, a panic included, and the session
    /// sees its stream end rather than going silent.
    pub(super) async fn subscribe(
        self,
        symbol: AlpacaInstrument,
        kind: StreamedKind,
    ) -> Result<HubSubscription, SubscribeError> {
        let owner = RouteOwner::next();
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(HubCommand::Subscribe {
                symbol: symbol.clone(),
                kind,
                owner,
                sink: self.sink,
                ack: tx,
            })
            .await
            .map_err(|_| hub_gone())?;
        let release = Release::arm(self.cmd_tx, owner, (symbol, kind));
        match rx.await.unwrap_or_else(|_| Err(hub_gone())) {
            Ok(()) => Ok(HubSubscription { release }),
            Err(refusal) => {
                release.disarm();
                Err(refusal)
            }
        }
    }
}

/// What a subscribe is refused with when the provider's hub has gone: a
/// fault of the provider, as [`LiveHandle::subscribe`](datamancer_core::LiveHandle::subscribe)
/// says, which a retry on a fresh handle, and so a fresh hub, may clear.
fn hub_gone() -> SubscribeError {
    SubscribeError::Provider {
        message: "the provider's stream task has gone".to_string(),
    }
}

/// The pair a [`SharedLiveHandle`] subscribed, routed by the hub to its
/// session's sink until [`Self::close`], or until it is dropped, which has
/// the hub release the pair.
#[derive(Debug)]
pub(super) struct HubSubscription {
    release: Release,
}

impl HubSubscription {
    /// Have the hub remove the pair upstream and drop its route, as
    /// [`LiveSubscription::close`](datamancer_core::LiveSubscription::close)
    /// says. The hub itself is shared; its lifetime is tied to the provider,
    /// not any one session.
    pub(super) async fn close(self) -> CloseOutcome {
        let (tx, rx) = oneshot::channel();
        if self.release.unsubscribe(tx).await && rx.await.is_ok() {
            CloseOutcome::Released
        } else {
            CloseOutcome::AlreadyClosed
        }
    }
}

/// The release a subscription owes the hub for its pair, from the moment
/// its subscribe is in the hub's channel: a [`HubCommand::Release`] sent
/// when the guard drops, so a subscribe or close dropped part-way, as when
/// the open running it is cancelled, still releases the pair. The hub
/// ignores a release for a pair it no longer routes to its owner.
/// [`Self::disarm`] and [`Self::unsubscribe`] consume the guard, so a
/// release once disarmed is never sent and is never armed again.
///
/// A drop sends at once when the channel has room, else from a task spawned
/// on the current runtime. With the channel full and no runtime to spawn
/// on, nothing can send it: the hub then lets the pair go once it sees the
/// session's sink close.
#[derive(Debug)]
struct Release(Option<ReleaseTo>);

/// Whom a [`Release`] is owed to, and for what.
#[derive(Debug)]
struct ReleaseTo {
    cmd_tx: mpsc::Sender<HubCommand>,
    owner: RouteOwner,
    pair: (AlpacaInstrument, StreamedKind),
}

impl Release {
    /// The release `owner` owes the hub behind `cmd_tx` for `pair`.
    fn arm(
        cmd_tx: mpsc::Sender<HubCommand>,
        owner: RouteOwner,
        pair: (AlpacaInstrument, StreamedKind),
    ) -> Self {
        Self(Some(ReleaseTo {
            cmd_tx,
            owner,
            pair,
        }))
    }

    /// Owe nothing: the subscribe was refused, or the hub has the pair's
    /// unsubscribe.
    fn disarm(mut self) {
        self.0 = None;
    }

    /// Hand the hub the pair's unsubscribe, answered on `ack`, in place of
    /// the release, which stays owed until the unsubscribe is in the
    /// channel. `false` when the hub has gone and took no unsubscribe.
    async fn unsubscribe(self, ack: oneshot::Sender<()>) -> bool {
        if let Some(ReleaseTo {
            cmd_tx,
            owner,
            pair: (symbol, kind),
        }) = &self.0
            && cmd_tx
                .send(HubCommand::Unsubscribe {
                    symbol: symbol.clone(),
                    kind: *kind,
                    owner: *owner,
                    ack,
                })
                .await
                .is_err()
        {
            return false;
        }
        self.disarm();
        true
    }
}

impl Drop for Release {
    fn drop(&mut self) {
        let Some(ReleaseTo {
            cmd_tx,
            owner,
            pair: (symbol, kind),
        }) = self.0.take()
        else {
            return;
        };
        let release = HubCommand::Release {
            symbol,
            kind,
            owner,
        };
        if let Err(mpsc::error::TrySendError::Full(release)) = cmd_tx.try_send(release)
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                let _ = cmd_tx.send(release).await;
            });
        }
    }
}

// ---------------------------------------------------------------------------
// Hub task
// ---------------------------------------------------------------------------

/// A live session's route: the handle it belongs to, its pair as the
/// upstream takes it, the outlet onto the sink its events go to, and what
/// that sink was [`RouteHeard`] on the current connection.
///
/// The hub never waits on a sink: every event is [`deliver`](Self::deliver)ed
/// through the route's [`Outlet`], so one session that stops draining its
/// sink stalls no other route, no command and no read of the upstream.
pub(super) struct Route {
    owner: RouteOwner,
    symbol: AlpacaInstrument,
    kind: StreamedKind,
    outlet: Outlet,
    heard: RouteHeard,
}

impl Route {
    /// A route of `owner`'s for `(symbol, kind)` to `sink`, not yet told
    /// anything.
    fn new(
        owner: RouteOwner,
        (symbol, kind): (AlpacaInstrument, StreamedKind),
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Self {
        Self {
            owner,
            symbol,
            kind,
            outlet: Outlet::new(sink),
            heard: RouteHeard::default(),
        }
    }

    /// Send `ev` to the sink without waiting (see [`Outlet::deliver`]). A
    /// closed sink takes nothing; [`reconcile`] drops its route.
    fn deliver(&mut self, ev: ProviderEvent) {
        self.outlet.deliver(ev);
    }

    /// The route's last word as it goes: what it owes, then that its
    /// subscription ended. What the sink has no room for is kept in `tails`
    /// until it has, so a session that lost data before its route ended
    /// still hears the gap, and the end.
    fn end(mut self, tails: &mut Tails) {
        self.deliver(ProviderEvent::Subscription { active: false });
        self.outlet.end(tails);
    }
}

/// What a route's sink was told on the current connection: whether the link
/// is up, what its subscription was answered, and the last state the
/// upstream reported for its pair. A disconnect replaces it whole, so the
/// next connection tells every route the link is up, answers it again and
/// tells a state it reports again.
#[derive(Debug, Default)]
struct RouteHeard {
    link: LinkHeard,
    answer: Answer,
    state: Option<MarketDataState>,
}

/// Whether a route's sink was told the link is up on the current
/// connection.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum LinkHeard {
    /// Told nothing of the link on this connection.
    #[default]
    Untold,
    /// Told [`ProviderEvent::Connected`] on this connection.
    Connected,
}

impl RouteHeard {
    /// The link is up: `Connected`, unless the sink was told so already on
    /// this connection.
    fn connected(&mut self) -> Option<ProviderEvent> {
        if self.link == LinkHeard::Connected {
            return None;
        }
        self.link = LinkHeard::Connected;
        Some(ProviderEvent::Connected)
    }
}

/// The routes of the live sessions, keyed by the pair each owns.
pub(super) type Routes = HashMap<(Instrument, EventKind), Route>;

/// The pairs the venue may hold on one connection, keyed as their routes
/// are: each pair of a set sent with an add, whether the venue accepted the
/// add or refused it, since a refused add may still have been applied,
/// until a removal of it succeeds.
type Applied = HashMap<(Instrument, EventKind), (AlpacaInstrument, StreamedKind)>;

/// One connected upstream and the pairs the venue may hold on it. A fresh
/// connection holds nothing at the venue, so the record lives and ends with
/// the connection.
struct Connection<U> {
    upstream: U,
    applied: Applied,
    /// The pairs no route wants whose removal the venue has refused on this
    /// connection and the hub has warned of, so a retry refused again logs
    /// at debug.
    release_refused: HashSet<(Instrument, EventKind)>,
    /// When the link will have held (see [`Ladder::steady_after`]); `None`
    /// where that lies past the clock's range, so it never does.
    steady_at: Option<Instant>,
}

impl<U> Connection<U> {
    /// `upstream`, just connected, holding nothing at the venue, holding
    /// once it has stayed up `steady_after`.
    fn new(upstream: U, steady_after: Duration) -> Self {
        Self {
            upstream,
            applied: HashMap::new(),
            release_refused: HashSet::new(),
            steady_at: Instant::now().checked_add(steady_after),
        }
    }

    /// Whether the link has stayed up long enough to have held.
    fn has_held(&self) -> bool {
        self.steady_at.is_some_and(|at| at <= Instant::now())
    }

    /// When the link will have held, while that is still to come.
    fn holds_at(&self) -> Option<Instant> {
        self.steady_at.filter(|at| *at > Instant::now())
    }
}

/// The credentials watch of one connect cycle.
type CredentialsRx<K> = Watched<Option<K>>;
/// The settings watch of one connect cycle.
type SettingsRx<S> = Watched<Option<S>>;

/// What the hub does once a connection, or the attempt at one, is over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Next {
    /// Resolve the sources again and connect.
    Reconnect,
    /// As [`Self::Reconnect`], after the credential source delivered a
    /// value while the hub was parked waiting for one, backing off after a
    /// rejected key, or connected, which the watch has already marked seen:
    /// the next cycle judges it as a delivery, at its read or, finding the
    /// provider disabled, before it parks.
    KeyDelivered,
    /// Sleep out the current backoff, after a failure the routes heard as
    /// `cause`, then connect.
    BackOff { cause: DisconnectCause },
    /// Retry a connect refused as a rejected or busy key
    /// ([`KeyRefused::Retry`]):
    /// sleep out the current backoff, but no less than
    /// [`REFUSED_CONNECT_RETRY_FLOOR`], then connect; a key delivered
    /// meanwhile ends the sleep at once.
    RetryRefusedKey,
    /// The provider and every handle are gone: exit.
    Exit,
}

/// Where a connection failed, for the log line and the disconnect reason.
#[derive(Debug, Clone, Copy)]
enum FailurePoint {
    /// The connect itself.
    Connect,
    /// The re-subscribe of the aggregate set on a fresh connection.
    Resubscribe,
    /// The connected stream.
    Stream,
}

impl FailurePoint {
    /// The warning logged for a failure here.
    fn log_message(self) -> &'static str {
        match self {
            Self::Connect => "market-data stream connect failed",
            Self::Resubscribe => "market-data stream re-subscribe refused",
            Self::Stream => "market-data stream failed",
        }
    }

    /// The reason the [`ProviderEvent::Disconnected`] the routes are sent
    /// carries for a failure here, with the error's `chain`.
    fn reason(self, chain: &str) -> String {
        match self {
            Self::Connect => format!("connect failed: {chain}"),
            Self::Resubscribe => format!("re-subscribe refused: {chain}"),
            Self::Stream => format!("websocket: {chain}"),
        }
    }
}

/// The longest the hub waits on any one call to the upstream: a connect,
/// an add, a removal or a close. The Yahoo client's per-request timeout,
/// and well inside [`LIVE_TURN_LIMIT`](crate::LIVE_TURN_LIMIT), so a hung
/// removal ends its connection before a successor's open gives up on the
/// teardown.
const UPSTREAM_CALL_LIMIT: Duration = Duration::from_secs(10);

/// A call the hub makes on the upstream and bounds by
/// [`UPSTREAM_CALL_LIMIT`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UpstreamCall {
    Connect,
    Add,
    Remove,
}

impl std::fmt::Display for UpstreamCall {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Connect => "connect",
            Self::Add => "add_subscriptions",
            Self::Remove => "remove_subscriptions",
        })
    }
}

/// How a bounded upstream call failed: the upstream said no, or said
/// nothing within [`UPSTREAM_CALL_LIMIT`], which is a dead link, not a
/// refusal.
enum CallFailed<F> {
    Refused(F),
    Silent(UpstreamCall),
}

/// Await `fut`, the upstream's `call`, for at most
/// [`UPSTREAM_CALL_LIMIT`]; past it the call is dropped, and with it
/// whatever it held of the socket.
async fn within<T, F>(
    call: UpstreamCall,
    fut: impl Future<Output = std::result::Result<T, F>>,
) -> std::result::Result<T, CallFailed<F>> {
    match tokio::time::timeout(UPSTREAM_CALL_LIMIT, fut).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(failure)) => Err(CallFailed::Refused(failure)),
        Err(_) => Err(CallFailed::Silent(call)),
    }
}

/// Close `upstream`, giving up after [`UPSTREAM_CALL_LIMIT`]: a close the
/// server never answers drops the socket instead.
async fn close<C: Connector>(upstream: C::Upstream) {
    if tokio::time::timeout(UPSTREAM_CALL_LIMIT, upstream.shut_down())
        .await
        .is_err()
    {
        tracing::warn!(
            provider = %C::PROVIDER_ID,
            "market-data stream close timed out; dropped the socket"
        );
    }
}

/// Why a connection, or the attempt at one, ended: what the routes are
/// told and what the hub does next. [`Hub::end_connection`] is where every
/// ending is told, before the socket closes.
enum Ending {
    /// The credentials watch delivered a new key: reconnect with it.
    CredentialsRotated,
    /// The credentials watch was cleared: reconnect into the park that
    /// waits for a key.
    CredentialsCleared,
    /// The settings watch delivered new settings: reconnect with them.
    SettingsChanged,
    /// The settings watch disabled the provider: reconnect into the park.
    Disabled,
    /// The connect, the re-subscribe or the stream failed as `failure`,
    /// with the error's `chain`, as [`words`] gives it.
    Failed {
        point: FailurePoint,
        failure: StreamFailure,
        chain: String,
    },
    /// The server answered no call within [`UPSTREAM_CALL_LIMIT`]: a dead
    /// link, never a refusal of the key.
    Silent(UpstreamCall),
}

impl Ending {
    /// A failure at `point`, classified.
    fn failed<C: Connector>(point: FailurePoint, err: &FailureOf<C>) -> Self {
        Self::Failed {
            point,
            failure: err.classify(),
            chain: words::<C>(err),
        }
    }

    /// The cause and reason the routes are told.
    fn announcement(&self) -> (DisconnectCause, String) {
        match self {
            Self::CredentialsRotated => (DisconnectCause::Error, "credentials rotated".to_string()),
            Self::CredentialsCleared => (
                DisconnectCause::Unauthenticated,
                "credentials cleared".to_string(),
            ),
            Self::SettingsChanged => (DisconnectCause::Error, "settings changed".to_string()),
            Self::Disabled => (DisconnectCause::Disabled, "provider disabled".to_string()),
            Self::Failed {
                point,
                failure,
                chain,
            } => (
                if failure.rejects_key() {
                    DisconnectCause::Unauthenticated
                } else {
                    DisconnectCause::Error
                },
                point.reason(chain),
            ),
            Self::Silent(call) => (
                DisconnectCause::Error,
                format!("{call} timed out after {} s", UPSTREAM_CALL_LIMIT.as_secs()),
            ),
        }
    }
}

/// How many connects in a row refused as [`StreamFailure::RejectedOrBusy`]
/// from a watched source the hub retries after a backoff before it parks:
/// a key another connection holds is refused that way and clears once that
/// closes. A connect refused as a clear rejection is not retried.
const CONNECT_REFUSALS_BEFORE_PARK: u32 = 2;

/// The shortest wait before a retry of a connect refused as a rejected or
/// busy key ahead of the park, whatever the ladder picks: a key another connection
/// holds is freed only once that connection's socket has closed, which
/// takes time.
const REFUSED_CONNECT_RETRY_FLOOR: Duration = Duration::from_secs(1);

/// The hub's hold on its credentials across connect cycles: the key it
/// connects with and the last one the source gave, by identity, never the
/// secret; the connects in a row refused as a rejected or busy key, up to
/// the park (see [`CONNECT_REFUSALS_BEFORE_PARK`]); and, for a watched
/// source, the one judgement of whether its key stands rejected: the
/// [`KeyStanding`] the provider reports and the source's [`Refusals`],
/// written one after the other by [`Self::judge`], both before any route
/// hears of the event, so the record holds a key's refusal only while the
/// key, refused since it was last given or connected, stands rejected. Each transition makes the writes it implies
/// and says what the hub does next where that is the key's to say.
#[derive(Debug)]
struct KeyCycle {
    /// The identity of the key the current cycle connects with, when it is
    /// one the source gave (not the environment's).
    connecting_with: Option<KeyIdentity>,
    /// The identity of the last key the source gave, kept across cycles
    /// until the source is cleared, so a read can tell a new key from the
    /// one already tried.
    last_key: Option<KeyIdentity>,
    /// The connects in a row refused as a rejected or busy key from a
    /// watched source.
    refusals: u32,
    /// Whether the key stands rejected, as the provider reports it; only
    /// written for a watched source.
    standing: KeyStanding,
    /// Where a watched source's owner reads each key refused; `None` for
    /// any other source, whose key the hub does not judge, so the
    /// provider's standing stays untracked.
    watched: Option<Refusals>,
}

/// What the hub does about credentials refused as rejected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyRefused {
    /// A connect refused as a rejected or busy key within its retries:
    /// retry it after the backoff,
    /// no sooner than [`REFUSED_CONNECT_RETRY_FLOOR`], or at once with a new
    /// key delivered meanwhile.
    Retry,
    /// Park until the credentials rotate.
    Park,
    /// Back off: the source can rotate no more.
    BackOff,
}

/// What a connection's end made of the key, once [`KeyCycle::ended`] has
/// made its writes: the only way to tell the routes of the end
/// ([`Hub::broadcast_ended`]), so they cannot hear it first.
#[must_use]
#[derive(Debug)]
struct EndedKey {
    /// What to do about the key refused as rejected, if it was.
    refused: Option<KeyRefused>,
}

impl EndedKey {
    /// What to do about the refused key, the routes having heard the end.
    fn into_refused(self) -> Option<KeyRefused> {
        self.refused
    }
}

impl KeyCycle {
    /// A cycle that reports through `standing`, and judges the key only
    /// for a watched source, whose refusals go to `watched`.
    fn new(standing: KeyStanding, watched: Option<Refusals>) -> Self {
        Self {
            connecting_with: None,
            last_key: None,
            refusals: 0,
            standing,
            watched,
        }
    }

    /// Judge the key the cycle connects with, when a watched source gave
    /// it: a refused key stands rejected and its refusal is recorded, any
    /// other stands accepted and its refusal is forgotten. The standing and
    /// the record are two writes, one after the other, both made before any
    /// route hears of the event. Nothing for
    /// another source or the environment's key.
    fn judge(&self, refused: bool) {
        let (Some(watched), Some(identity)) = (&self.watched, self.connecting_with) else {
            return;
        };
        if refused {
            self.standing.set(CredentialStanding::Rejected);
            watched.record(identity, super::runtime::wall_clock_ts());
        } else {
            self.standing.set(CredentialStanding::Accepted);
            watched.forget(&identity);
        }
    }

    /// Take `credentials` as the key this cycle connects with; `changed`
    /// says whether the source delivered a value since the last read,
    /// however the hub came to hear of it. A key delivered, the same one
    /// again included, or a new key starts the refusals over, since a key
    /// resent once its other connection has closed is no longer refused,
    /// and a key the source gave so stands accepted, its refusal
    /// forgotten, until it is refused again.
    fn read<K: ProviderKey>(&mut self, credentials: &PresentCredentials<K>, changed: bool) {
        self.take(
            match credentials {
                PresentCredentials::Creds(key) => Some(KeyIdentity::of(key)),
                PresentCredentials::Env => None,
            },
            changed,
        );
    }

    /// The source gave `key`, or was cleared, while the hub waits on
    /// something else (a disable, a backoff after a failure that did not
    /// reject the key): judged where it arrives, as a read that saw the
    /// delivery would, while the wait goes on. A key stands accepted and
    /// its refusal is forgotten; a clear is [`Self::cleared`], so the key
    /// stands rejected at once. The watch has marked the delivery seen, so
    /// the next read takes the same key as no new delivery, and finding
    /// the source still empty makes the same writes again, changing
    /// nothing.
    fn given_while_waiting<K: ProviderKey>(&mut self, key: Option<&K>) {
        match key {
            Some(key) => self.take(Some(KeyIdentity::of(key)), true),
            None => self.cleared(),
        }
    }

    /// Take the key named by `identity` (`None` for the environment's) as
    /// the one this cycle connects with; `changed` as [`Self::read`] says.
    fn take(&mut self, identity: Option<KeyIdentity>, changed: bool) {
        self.connecting_with = identity;
        let new_key = self
            .connecting_with
            .is_some_and(|key| self.last_key != Some(key));
        if new_key {
            self.last_key = self.connecting_with;
        }
        if changed || new_key {
            self.refusals = 0;
            self.judge(false);
        }
    }

    /// The source holds no key, read so or cleared while connected or
    /// while the hub waits: with no key to connect with the key stands
    /// rejected, so health reads the provider unauthenticated unless it is
    /// disabled; the refusals start over, and the next key the source
    /// gives, the same one included, is a fresh provisioning.
    /// No refusal is recorded: no key was refused.
    fn cleared(&mut self) {
        self.last_key = None;
        self.refusals = 0;
        if self.watched.is_some() {
            self.standing.set(CredentialStanding::Rejected);
        }
    }

    /// A connect succeeded: the refusals start over, and a key the source
    /// gave stands accepted, its refusal forgotten, a key refused before
    /// included, though no route may be left to hear the connect.
    fn connected(&mut self) {
        self.refusals = 0;
        self.judge(false);
    }

    /// The key the cycle connects with was refused: it stands rejected, and
    /// a watched source's owner reads the refusal, both written before the
    /// routes hear of it, so a status read once health shows it finds it.
    fn reject(&self) {
        self.judge(true);
    }

    /// A session's subscribe was refused as a rejected key on a link whose
    /// connect succeeded: the key is rejected ([`Self::reject`]) until a
    /// connect succeeds or the source gives a key again. The link stays up
    /// and the hub serves on, so the refusal does not count toward the
    /// park. Written before the route hears the answer.
    fn refused_on_link(&mut self) {
        self.reject();
    }

    /// A connection, or the attempt at one, ended as `ending`, from a
    /// source that `may_change`: make every write the end implies for the
    /// key, which a reader of the standing must see before the routes hear
    /// of the end, so a status read once health shows it finds it. A key
    /// refused as rejected is handled as [`Self::refused`] says; a connect
    /// that ended otherwise, failed for another reason or never answered,
    /// breaks the run of refusals; a clear is [`Self::cleared`].
    ///
    /// The routes hear the end only through [`Hub::broadcast_ended`], which
    /// takes the [`EndedKey`] this returns.
    fn ended(&mut self, ending: &Ending, may_change: bool) -> EndedKey {
        let refused = match ending {
            Ending::Failed { point, failure, .. } if failure.rejects_key() => {
                Some(self.refused(*point, *failure, may_change))
            }
            Ending::Failed {
                point: FailurePoint::Connect,
                ..
            }
            | Ending::Silent(UpstreamCall::Connect) => {
                self.refusals = 0;
                None
            }
            Ending::CredentialsCleared => {
                self.cleared();
                None
            }
            _ => None,
        };
        EndedKey { refused }
    }

    /// The key was refused as `failure`, a rejection or maybe one, at
    /// `point`, from a source that `may_change`; say what to do about it. A
    /// connect refused as [`StreamFailure::RejectedOrBusy`] is retried, the
    /// first [`CONNECT_REFUSALS_BEFORE_PARK`] in a row, then parked on; a
    /// connect refused as a clear rejection, and a refused re-subscribe or
    /// stream, park at once; any of them backs off when the source can
    /// rotate no more. A refused connect that backs off, or is a clear
    /// rejection, breaks a run of retried ones. Every refusal, a retried
    /// one included, rejects the key ([`Self::reject`]), since the routes
    /// hear it as one.
    fn refused(
        &mut self,
        point: FailurePoint,
        failure: StreamFailure,
        may_change: bool,
    ) -> KeyRefused {
        let connect = matches!(point, FailurePoint::Connect);
        let refused = if !may_change {
            if connect {
                self.refusals = 0;
            }
            KeyRefused::BackOff
        } else if connect && failure == StreamFailure::RejectedOrBusy {
            self.refusals = self.refusals.saturating_add(1);
            if self.refusals <= CONNECT_REFUSALS_BEFORE_PARK {
                KeyRefused::Retry
            } else {
                KeyRefused::Park
            }
        } else {
            if connect {
                self.refusals = 0;
            }
            KeyRefused::Park
        };
        self.reject();
        refused
    }
}

/// The backoff between failures: it starts at the policy's initial wait,
/// doubles after each failure up to its maximum, and starts over once a
/// link has held. It takes the policy's values as they are: the policy's
/// setters have applied the floor, and its accessors the cap.
#[derive(Debug, Clone, Copy)]
struct Ladder {
    next: Duration,
    initial: Duration,
    max: Duration,
    jitter: bool,
    /// How long a link stays up before it has held: the policy's
    /// [`ReconnectPolicy::steady_after`].
    steady_after: Duration,
}

impl Ladder {
    /// The ladder `policy` sets, at its first rung.
    fn new(policy: &ReconnectPolicy) -> Self {
        Self {
            next: policy.initial(),
            initial: policy.initial(),
            max: policy.max(),
            jitter: policy.jitter(),
            steady_after: policy.steady_after(),
        }
    }

    /// The sleep the current rung calls for: the whole of it, or with the
    /// policy's jitter a uniform pick, in whole milliseconds, between
    /// [`ReconnectPolicy::MIN_BACKOFF`] and the rung, so no wait is ever
    /// under the floor. Jitter: with many
    /// providers reconnecting after a shared upstream blip it avoids
    /// synchronized retry storms; without it every one retries on the same
    /// exponential ladder.
    fn delay(&self) -> Duration {
        if self.jitter {
            let millis = |d: Duration| u64::try_from(d.as_millis()).unwrap_or(u64::MAX);
            let floor = millis(ReconnectPolicy::MIN_BACKOFF);
            Duration::from_millis(fastrand::u64(floor..=millis(self.next).max(floor)))
        } else {
            self.next
        }
    }

    /// Double the wait for the next time, up to the maximum.
    fn climb(&mut self) {
        self.next = self.next.saturating_mul(2).min(self.max);
    }

    /// Start over at the initial wait.
    fn reset(&mut self) {
        self.next = self.initial;
    }
}

/// One hub task: the connector and sources it connects with, the command
/// channel its handles reach it over, and the state that outlives any one
/// connection.
struct Hub<C: Connector> {
    connector: Arc<C>,
    sources: HubSources<C::Settings, C::Key>,
    cmd_rx: mpsc::Receiver<HubCommand>,
    /// The live sessions' routes, keyed by the pair each owns; the session
    /// registry's at-most-one-live-session-per-pair rule keeps this a
    /// function. Their pairs are the aggregate subscription set, the pairs
    /// the hub wants at the venue (see [`reconcile`]).
    routes: Routes,
    /// The backoff, climbing after each failed connect and each refused
    /// retry, started over once a link has held (see [`Hub::settle`]).
    ladder: Ladder,
    /// The cause the routes last heard a disconnect for, until the next
    /// connect, so a park's cause (a disable, missing credentials) is told
    /// once however the hub comes to it.
    routes_heard: Option<DisconnectCause>,
    /// The credentials watch of the current cycle, taken at its read.
    cred_rx: CredentialsRx<C::Key>,
    /// The key the hub connects with and what has become of it. Never the
    /// key itself: the hub keeps no copy of a secret past the connect.
    keys: KeyCycle,
    /// The settings watch of the current cycle, taken at its read.
    settings_rx: SettingsRx<C::Settings>,
    /// What the routes that ended with their sinks full still owe them.
    tails: Tails,
    /// Paces the sends of what full sinks are owed while nothing else
    /// reaches them: armed only while something is owed.
    catch_up: tokio::time::Interval,
}

/// Run a provider's hub: connect, serve, and connect again, until the
/// provider and every handle are gone. A tail still owed then is handed to
/// a task of its own, so the hub's exit waits on no sink and the sink still
/// hears its end.
async fn run_hub<C: Connector>(
    connector: Arc<C>,
    sources: HubSources<C::Settings, C::Key>,
    cmd_rx: mpsc::Receiver<HubCommand>,
) {
    let mut hub = Hub {
        ladder: Ladder::new(&sources.reconnect),
        keys: KeyCycle::new(
            sources.standing.clone(),
            sources.credentials.refusals().cloned(),
        ),
        connector,
        sources,
        cmd_rx,
        routes: HashMap::new(),
        routes_heard: None,
        cred_rx: Watched(None),
        settings_rx: Watched(None),
        tails: Tails::new(),
        catch_up: catch_up_interval(),
    };
    let mut next = Next::Reconnect;
    loop {
        next = match next {
            Next::Reconnect => hub.cycle(false).await,
            Next::KeyDelivered => hub.cycle(true).await,
            Next::BackOff { cause } => hub.back_off(cause, Duration::ZERO).await,
            Next::RetryRefusedKey => {
                hub.back_off(
                    DisconnectCause::Unauthenticated,
                    REFUSED_CONNECT_RETRY_FLOOR,
                )
                .await
            }
            Next::Exit => {
                leave_tails(std::mem::take(&mut hub.tails));
                return;
            }
        };
    }
}

impl<C: Connector> Hub<C> {
    /// One connect cycle: resolve the sources, connect, apply the aggregate
    /// subscription set and serve the stream until it ends, parking or
    /// backing off as its end demands. `delivered` says the credential
    /// source delivered a value the watch has already marked seen, while
    /// the hub was parked, backing off or connected
    /// ([`Next::KeyDelivered`]).
    async fn cycle(&mut self, delivered: bool) -> Next {
        let settings = match self.sources.settings.read() {
            WatchRead::Value { value, rx } => {
                self.settings_rx = rx;
                value
            }
            // Disabled: park until the settings watch delivers a value. A
            // delivery already marked seen is judged now, as the read that
            // would have seen it does, so the key it gave stands as given
            // while the hub is disabled; the next cycle's read then finds
            // nothing new. A delivery not yet marked seen is judged where
            // the park hears it.
            WatchRead::Empty(rx) => {
                self.settings_rx = rx;
                if delivered {
                    self.read_credentials(true);
                }
                return self.idle(Disconnected::Disabled).await;
            }
        };
        // Whether the source delivered a value since the last read, the same
        // key included: while the hub parked waiting for one, or while it
        // backed off or connected.
        let changed = delivered | self.cred_rx.take_change();
        // No credentials yet: wait for provisioning instead of hammering bad
        // auth, then resolve again.
        let Some(credentials) = self.read_credentials(changed) else {
            return self.idle(Disconnected::MissingCredentials).await;
        };

        let connect = self.connector.connect(&settings, credentials);
        let mut conn = match within(UpstreamCall::Connect, connect).await {
            Ok(upstream) => {
                self.keys.connected();
                self.routes_heard = None;
                tell_connected(&mut self.routes);
                Connection::new(upstream, self.ladder.steady_after)
            }
            Err(CallFailed::Refused(err)) => {
                let ending = Ending::failed::<C>(FailurePoint::Connect, &err);
                return self.end_connection(None, ending).await;
            }
            Err(CallFailed::Silent(call)) => {
                return self.end_connection(None, Ending::Silent(call)).await;
            }
        };

        // Re-apply the subscription set on the fresh socket. A refusal that
        // is not a rejected credential keeps the stream up, since a
        // reconnect would only be refused again, and `serve` re-applies the
        // set on the backoff schedule until it applies.
        if let Err(ending) = self.reapply(&mut conn).await {
            return self.end_connection(Some(conn.upstream), ending).await;
        }

        self.serve(conn).await
    }

    /// Read the credential source, taking the watch the next change
    /// arrives on, and judge its key as [`KeyCycle::read`] does with
    /// `changed`, or as [`KeyCycle::cleared`] when it holds none, which is
    /// `None`.
    fn read_credentials(&mut self, changed: bool) -> Option<PresentCredentials<C::Key>> {
        match self.sources.credentials.read() {
            WatchRead::Value { value, rx } => {
                self.cred_rx = rx;
                self.keys.read(&value, changed);
                Some(value)
            }
            WatchRead::Empty(rx) => {
                self.cred_rx = rx;
                self.keys.cleared();
                None
            }
        }
    }

    /// Reconcile the venue with the routes and apply the aggregate
    /// subscription set on `conn`. Applied, the hub settles (see
    /// [`Self::settle`]) and every route not yet acknowledged on this
    /// connection is told it is active. A refusal as a rejected credential
    /// is returned as the connection's ending, its routes told their
    /// subscribe failed only once the key is judged
    /// ([`Self::broadcast_ended`]); any other refusal tells every route not
    /// yet told so that its subscribe failed and leaves the link up, `Ok`,
    /// for a later re-apply to retry. A call the server never answers ends
    /// the connection too.
    async fn reapply(&mut self, conn: &mut Connection<C::Upstream>) -> Result<(), Ending> {
        reconcile::<C>(&mut self.routes, conn)
            .await
            .map_err(Ending::Silent)?;
        match add_set::<C>(&self.routes, conn).await {
            Ok(()) => {
                self.settle(conn);
                announce_routes(&mut self.routes);
                Ok(())
            }
            Err(CallFailed::Silent(call)) => Err(Ending::Silent(call)),
            Err(CallFailed::Refused(err)) => {
                if err.classify().rejects_key() {
                    return Err(Ending::failed::<C>(FailurePoint::Resubscribe, &err));
                }
                let chain = words::<C>(&err);
                refuse_routes(&mut self.routes, &chain);
                tracing::warn!(
                    provider = %C::PROVIDER_ID,
                    error = %chain,
                    "{}; retrying after a backoff",
                    FailurePoint::Resubscribe.log_message()
                );
                Ok(())
            }
        }
    }

    /// Whether any route's last answer on this connection is a failed
    /// subscribe, which the hub keeps re-applying the set for.
    fn any_failed(&self) -> bool {
        self.routes
            .values()
            .any(|route| route.heard.answer == Answer::Failed)
    }

    /// Whether the venue may hold on `conn` a pair no route wants, its
    /// removal refused, which the hub keeps reconciling for.
    fn any_unwanted(&self, conn: &Connection<C::Upstream>) -> bool {
        conn.applied
            .keys()
            .any(|key| !self.routes.contains_key(key))
    }

    /// Serve the connected `upstream`: its messages, the handles' commands
    /// and the credential and settings watches, until the connection ends.
    ///
    /// While any route's last answer is a failed subscribe, or the venue
    /// may hold a pair no route wants, its removal refused, the hub retries
    /// after each backoff: it reconciles the venue, and re-applies the set
    /// (see [`Self::reapply`]) if a subscribe is failing. The ladder climbs
    /// with each retry and starts over once the link has held with nothing
    /// left to retry (see [`Self::settle`]).
    /// Every route's sink is watched: once one closes, its session gone,
    /// the venue is reconciled, so its pair leaves the venue whether or not
    /// the session's release reached the hub. A call on the upstream that
    /// the server never answers ends the connection.
    async fn serve(&mut self, mut conn: Connection<C::Upstream>) -> Next {
        let mut retry_at: Option<Instant> = None;
        loop {
            let owed = self.owes();
            let routed = !self.routes.is_empty();
            retry_at = (self.any_failed() || self.any_unwanted(&conn))
                .then(|| retry_at.unwrap_or_else(|| after(Instant::now(), self.ladder.delay())));
            let holds_at = conn.holds_at();
            tokio::select! {
                _ = self.catch_up.tick(), if owed => self.catch_up_all(),
                () = a_sink_closes(&self.routes), if routed => {
                    if let Err(call) = reconcile::<C>(&mut self.routes, &mut conn).await {
                        let ending = Ending::Silent(call);
                        return self.end_connection(Some(conn.upstream), ending).await;
                    }
                    self.settle(&conn);
                }
                () = tokio::time::sleep_until(retry_at.unwrap_or_else(Instant::now)),
                    if retry_at.is_some() =>
                {
                    retry_at = None;
                    self.ladder.climb();
                    if self.any_failed() {
                        if let Err(ending) = self.reapply(&mut conn).await {
                            return self.end_connection(Some(conn.upstream), ending).await;
                        }
                    } else if let Err(call) = reconcile::<C>(&mut self.routes, &mut conn).await {
                        let ending = Ending::Silent(call);
                        return self.end_connection(Some(conn.upstream), ending).await;
                    }
                    self.settle(&conn);
                }
                () = tokio::time::sleep_until(holds_at.unwrap_or_else(Instant::now)),
                    if holds_at.is_some() => self.settle(&conn),
                cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = cmd else {
                        // The provider and every handle are gone; no command
                        // can ever arrive again. Close the websocket and exit.
                        close::<C>(conn.upstream).await;
                        return Next::Exit;
                    };
                    match handle_route_command::<C>(
                        &mut self.routes,
                        &mut self.tails,
                        &mut self.keys,
                        &mut conn,
                        cmd,
                    )
                    .await
                    {
                        Ok(()) => self.settle(&conn),
                        Err(call) => {
                            let ending = Ending::Silent(call);
                            return self.end_connection(Some(conn.upstream), ending).await;
                        }
                    }
                }
                next = conn.upstream.next_events() => {
                    match next {
                        Ok(events) => {
                            for mut ev in events {
                                if let UpstreamEvent::VenueError { message } = &mut ev {
                                    *message = KeyShape::of::<C::Key>().told(|| std::mem::take(message));
                                }
                                route_event(&mut self.routes, ev);
                            }
                        }
                        Err(err) => {
                            let ending = Ending::failed::<C>(FailurePoint::Stream, &err);
                            return self.end_connection(Some(conn.upstream), ending).await;
                        }
                    }
                }
                creds = self.cred_rx.changed() => {
                    let ending = if creds.is_some() {
                        Ending::CredentialsRotated
                    } else {
                        Ending::CredentialsCleared
                    };
                    return self.end_connection(Some(conn.upstream), ending).await;
                }
                settings = self.settings_rx.changed() => {
                    let ending = if settings.is_some() {
                        Ending::SettingsChanged
                    } else {
                        Ending::Disabled
                    };
                    return self.end_connection(Some(conn.upstream), ending).await;
                }
            }
        }
    }

    /// End a connection, or the attempt at one, as `ending` says: log it,
    /// tell every route how the provider disconnected, then close the
    /// socket, if there is one, so the routes hear the gap before anything
    /// that follows it. A rejected credential from a watched source parks
    /// until the credentials rotate (retrying cannot help, provisioning
    /// can), and is recorded against its key, except a refused connect
    /// within its retries (see [`KeyCycle::refused`]); any other failure
    /// backs off (a static source cannot rotate, and anything else may
    /// clear on its own), a silent server among them; every other ending
    /// reconnects at once, a rotation with its key taken as delivered.
    async fn end_connection(&mut self, upstream: Option<C::Upstream>, ending: Ending) -> Next {
        let (cause, reason) = ending.announcement();
        let key = self.keys.ended(&ending, self.cred_rx.may_change());
        if let Ending::Failed {
            point,
            failure,
            chain,
        } = &ending
        {
            tracing::warn!(
                provider = %C::PROVIDER_ID,
                ?failure,
                error = %chain,
                "{}",
                point.log_message()
            );
        } else if let Ending::Silent(_) = ending {
            tracing::warn!(provider = %C::PROVIDER_ID, "{reason}");
        } else {
            tracing::info!(provider = %C::PROVIDER_ID, "{reason}; reconnecting");
        }
        let refused = self.broadcast_ended(key, &ending, cause, reason);
        if let Some(upstream) = upstream {
            match ending {
                // The stream has already failed, or the server has stopped
                // answering: nothing to close cleanly.
                Ending::Failed {
                    point: FailurePoint::Stream,
                    ..
                }
                | Ending::Silent(_) => drop(upstream),
                _ => close::<C>(upstream).await,
            }
        }
        match (refused, ending) {
            (Some(KeyRefused::Park), _) => self.idle(Disconnected::RejectedCredentials).await,
            (Some(KeyRefused::Retry), _) => Next::RetryRefusedKey,
            (Some(KeyRefused::BackOff), _) | (None, Ending::Failed { .. } | Ending::Silent(_)) => {
                Next::BackOff { cause }
            }
            (None, Ending::CredentialsRotated) => Next::KeyDelivered,
            (None, _) => Next::Reconnect,
        }
    }

    /// Whether any sink, a live route's or an ended one's, is owed what it
    /// had no room for.
    fn owes(&self) -> bool {
        !self.tails.is_empty() || self.routes.values().any(|route| route.outlet.owes())
    }

    /// Send every sink what it is owed, as far as each has room, without
    /// waiting on any; drop the tails that have gone.
    fn catch_up_all(&mut self) {
        for route in self.routes.values_mut() {
            route.outlet.catch_up();
        }
        catch_up_tails(&mut self.tails);
    }

    /// Start the backoff ladder over once `conn` has held and nothing on
    /// it is failing or unwanted: the next failure is then a new one, where
    /// a link that drops sooner, or still has something to retry, keeps the
    /// ladder climbing.
    fn settle(&mut self, conn: &Connection<C::Upstream>) {
        if conn.has_held() && !self.any_failed() && !self.any_unwanted(conn) {
            self.ladder.reset();
        }
    }

    /// Tell every route a connection ended as `ending`, as
    /// [`Self::broadcast_disconnected`] does, once [`KeyCycle::ended`] has
    /// made the writes `key` stands for, so a status read once health shows
    /// the end finds them, however long the close that follows takes. A
    /// refused re-subscribe first tells every route not yet told so that its
    /// subscribe failed. Returns what to do about a refused key.
    fn broadcast_ended(
        &mut self,
        key: EndedKey,
        ending: &Ending,
        cause: DisconnectCause,
        reason: String,
    ) -> Option<KeyRefused> {
        if let Ending::Failed {
            point: FailurePoint::Resubscribe,
            chain,
            ..
        } = ending
        {
            refuse_routes(&mut self.routes, chain);
        }
        self.broadcast_disconnected(cause, reason);
        key.into_refused()
    }

    /// Tell every route the provider disconnected with `cause`, for
    /// `reason`, then end what each route was told on the connection: a
    /// route told a state other than `Unknown` is told `Unknown`, in the
    /// pair's own control, so the end reaches every consumer that holds the
    /// last state per pair, whether or not it hears connection controls. The
    /// next connection starts from a fresh [`RouteHeard`]. A connection's
    /// end is told through [`Self::broadcast_ended`]; this alone tells a
    /// park entered with no connection left to end.
    fn broadcast_disconnected(&mut self, cause: DisconnectCause, reason: String) {
        self.routes_heard = Some(cause);
        broadcast(
            &mut self.routes,
            &ProviderEvent::Disconnected { reason, cause },
        );
        for route in self.routes.values_mut() {
            let ended = std::mem::take(&mut route.heard);
            if ended
                .state
                .is_some_and(|told| told != MarketDataState::Unknown)
            {
                route.deliver(ProviderEvent::DataState {
                    state: MarketDataState::Unknown,
                });
            }
        }
    }

    /// Wait, with no connection, until what ends `why` or a settings change,
    /// answering every command meanwhile as `why` says. The next cycle
    /// resolves the sources again; a value still missing lands back here
    /// rather than spinning. With every sender gone the hub still answers
    /// commands, so its shutdown (every handle dropped) still works.
    async fn idle(&mut self, why: Disconnected) -> Next {
        if let Some((cause, reason)) = why.announcement()
            && self.routes_heard != Some(cause)
        {
            tracing::info!(provider = %C::PROVIDER_ID, "{reason}");
            self.broadcast_disconnected(cause, reason.to_string());
        }
        loop {
            let owed = self.owes();
            tokio::select! {
                _ = self.catch_up.tick(), if owed => self.catch_up_all(),
                waited = why.ended(&mut self.cred_rx) => match waited {
                    Waited::Over(next) => return next,
                    Waited::Given(key) => self.keys.given_while_waiting(key.as_ref()),
                },
                _ = self.settings_rx.changed() => return Next::Reconnect,
                cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = cmd else {
                        return Next::Exit;
                    };
                    self.handle_disconnected_command(cmd, why);
                }
            }
        }
    }

    /// Sleep out the current backoff, doubling it for the next time, and
    /// answer commands meanwhile without cutting the sleep short: a command
    /// is no reason to try the server again sooner. A settings change is,
    /// being a reconfiguration rather than a retry: it ends the sleep and
    /// the next cycle connects with the new settings, or parks disabled.
    /// After a rejected key a credentials delivery is too, being what the
    /// refusal waits on; any other backoff sleeps through one.
    ///
    /// `cause` is how the routes heard the failure that led here, which a
    /// subscribe meanwhile is refused as. The wait is never under
    /// `at_least` ([`Next::RetryRefusedKey`]).
    async fn back_off(&mut self, cause: DisconnectCause, at_least: Duration) -> Next {
        let wait = self.ladder.delay().max(at_least);
        let until = after(Instant::now(), wait);
        self.ladder.climb();
        self.idle(Disconnected::Reconnecting { until, cause }).await
    }

    /// Answer a command that arrives while there is no connection. A
    /// subscribe is refused as `why` says, so the session sees a clear
    /// error rather than stalling. An unsubscribe has no socket to reach,
    /// so it is applied here, to the routes, and answered `Ok`: a session
    /// that closes while the hub is parked or backing off takes its pair
    /// with it, rather than leaving it for the next connect to subscribe
    /// for nobody, against the account's symbol limit, until another
    /// session takes the pair.
    fn handle_disconnected_command(&mut self, cmd: HubCommand, why: Disconnected) {
        match cmd {
            HubCommand::Subscribe { ack, .. } => {
                let _ = ack.send(Err(why.refusal()));
            }
            HubCommand::Unsubscribe {
                symbol,
                kind,
                owner,
                ack,
            } => {
                end_route(
                    &mut self.routes,
                    &mut self.tails,
                    owner,
                    route_key(&symbol, kind),
                );
                let _ = ack.send(());
            }
            HubCommand::Release {
                symbol,
                kind,
                owner,
            } => end_route(
                &mut self.routes,
                &mut self.tails,
                owner,
                route_key(&symbol, kind),
            ),
        }
    }
}

/// Route one event the upstream yielded: data to the sink owning its
/// `(instrument, kind)`, and nowhere when no route holds it; a pair's state
/// to that pair's route as [`tell_state`] decides; a venue error to
/// every active sink, so each session sees provider-level changes.
pub(super) fn route_event(routes: &mut Routes, ev: UpstreamEvent) {
    match ev {
        UpstreamEvent::Data(data) => {
            if let Some(route) = routes.get_mut(&data_route_key(&data)) {
                route.deliver(ProviderEvent::Data(data));
            }
        }
        UpstreamEvent::State { pair, state } => tell_state(routes, &pair, state),
        UpstreamEvent::VenueError { message } => {
            broadcast(routes, &ProviderEvent::Error { message });
        }
    }
}

/// Tell the route of exactly `key` that its data is `state`, unless that
/// route was told the same state on this connection; record it as told. A
/// report for a pair no route holds is dropped.
fn tell_state(routes: &mut Routes, key: &(Instrument, EventKind), state: MarketDataState) {
    let Some(route) = routes.get_mut(key) else {
        return;
    };
    if route.heard.state == Some(state) {
        return;
    }
    route.heard.state = Some(state);
    route.deliver(ProviderEvent::DataState { state });
}

/// The key of the route for `(symbol, kind)`.
fn route_key(symbol: &AlpacaInstrument, kind: StreamedKind) -> (Instrument, EventKind) {
    (symbol.instrument().clone(), kind.event_kind())
}

/// The `(instrument, kind)` pair `data` belongs to.
fn data_route_key(data: &ProviderData) -> (Instrument, EventKind) {
    (data.instrument().clone(), data.kind())
}

/// The error a subscribe is answered with when the upstream refuses to add
/// it.
fn subscribe_refused<C: Connector>(failure: &FailureOf<C>) -> SubscribeError {
    let message = format!("add_subscriptions: {}", words::<C>(failure));
    if failure.classify().rejects_key() {
        SubscribeError::Unauthenticated { message }
    } else {
        SubscribeError::Provider { message }
    }
}

/// The notice the routes are told when the upstream refuses to remove a
/// closing route's pair: a [`ProviderEvent::Error`], told the closing route
/// ahead of its end and every other route too, since the session closing
/// may no longer read its sink. The close itself still succeeds, the hub
/// keeping the pair's release.
fn close_refused<C: Connector>(failure: &FailureOf<C>) -> ProviderEvent {
    let message = format!("remove_subscriptions: {}", words::<C>(failure));
    ProviderEvent::Error { message }
}

/// The pairs of every route.
fn routed_set<C: Connector>(routes: &Routes) -> <C::Upstream as Upstream>::Subs {
    let mut subs = <C::Upstream as Upstream>::Subs::empty();
    for route in routes.values() {
        subs.insert(&route.symbol, route.kind);
    }
    subs
}

/// Bring the venue in line with the routes: drop the routes whose sessions
/// have gone, their sinks closed, then remove upstream every pair the venue
/// may hold on `conn` that no route still wants. This is how every pair
/// leaves the venue, whichever way its route went: a close, a release, a
/// takeover, a refused subscribe, a sink found closed.
///
/// Returns [`Reconciled::RemovalRefused`] with the failure of a removal the
/// upstream refused, logged (at warn the first time a pair's release is
/// refused, at debug as a retry is refused again), its pairs kept in
/// `conn`, for the hub to try again on its backoff schedule while the link
/// is up (see [`Hub::serve`]), or sooner at the next reconcile.
/// The refused set is tried again whole, not split per pair: Alpaca answers
/// a removal per message, not per symbol, so a refusal says nothing of
/// which pair it was for.
///
/// # Errors
///
/// [`UpstreamCall::Remove`] when the server never answers the removal: the
/// link is dead, and its pairs leave the venue with the connection.
async fn reconcile<C: Connector>(
    routes: &mut Routes,
    conn: &mut Connection<C::Upstream>,
) -> std::result::Result<Reconciled<FailureOf<C>>, UpstreamCall> {
    routes.retain(|_, route| !route.outlet.is_closed());
    let mut removal = <C::Upstream as Upstream>::Subs::empty();
    let mut unwanted = HashSet::new();
    for (key, (symbol, kind)) in &conn.applied {
        if !routes.contains_key(key) {
            removal.insert(symbol, *kind);
            unwanted.insert(key.clone());
        }
    }
    conn.release_refused.retain(|key| unwanted.contains(key));
    if removal.is_empty() {
        return Ok(Reconciled::Clean);
    }
    match within(UpstreamCall::Remove, conn.upstream.remove(&removal)).await {
        Ok(()) => {
            conn.applied.retain(|key, _| routes.contains_key(key));
            Ok(Reconciled::Clean)
        }
        Err(CallFailed::Refused(failure)) => {
            const REFUSED: &str =
                "removing the pairs no session wants failed; retrying after a backoff";
            let error = words::<C>(&failure);
            if unwanted.is_subset(&conn.release_refused) {
                tracing::debug!(provider = %C::PROVIDER_ID, %error, "{REFUSED}");
            } else {
                tracing::warn!(provider = %C::PROVIDER_ID, %error, "{REFUSED}");
                conn.release_refused.extend(unwanted);
            }
            Ok(Reconciled::RemovalRefused(failure))
        }
        Err(CallFailed::Silent(call)) => Err(call),
    }
}

/// How a [`reconcile`] that the server answered left the venue.
enum Reconciled<F> {
    /// Every pair no route wants has left the venue, or there was none.
    Clean,
    /// The upstream refused the removal: its pairs stay on the venue, kept
    /// in the connection for a later reconcile to try again.
    RemovalRefused(F),
}

/// How [`subscribe_route`] answered a subscribe.
enum Subscribed {
    /// The aggregate set, the new route among it, is applied.
    Added,
    /// The upstream refused the add, the link still up; the new route is
    /// dropped.
    Refused(SubscribeError),
    /// The server never answered a call, so the link is dead: the subscribe
    /// is answered with `error`, a fault of the provider, its route
    /// dropped, and `call` ends the connection.
    LinkDead {
        error: SubscribeError,
        call: UpstreamCall,
    },
}

/// Send the venue the aggregate set of `routes` with an add, recording each
/// of its pairs as one the venue may hold, whether it accepts the add or
/// not. An empty set is applied as it is, with no add.
async fn add_set<C: Connector>(
    routes: &Routes,
    conn: &mut Connection<C::Upstream>,
) -> std::result::Result<(), CallFailed<FailureOf<C>>> {
    let subs = routed_set::<C>(routes);
    if subs.is_empty() {
        return Ok(());
    }
    for (key, route) in routes {
        conn.applied
            .insert(key.clone(), (route.symbol.clone(), route.kind));
    }
    within(UpstreamCall::Add, conn.upstream.add(&subs)).await
}

/// Apply one session's subscribe, unsubscribe or release on the connected
/// socket and answer it: edit the routes, reconcile the venue with them,
/// then, for a subscribe, add the aggregate set, so a pair no route wants
/// leaves the venue before the add needs its room.
///
/// # Errors
///
/// The call the server never answered, which ends the connection. The
/// command is answered first: a subscribe as a fault of the provider, its
/// route dropped; a close as released, since its pair leaves the venue
/// with the connection.
async fn handle_route_command<C: Connector>(
    routes: &mut Routes,
    tails: &mut Tails,
    keys: &mut KeyCycle,
    conn: &mut Connection<C::Upstream>,
    cmd: HubCommand,
) -> std::result::Result<(), UpstreamCall> {
    match cmd {
        HubCommand::Subscribe {
            symbol,
            kind,
            owner,
            sink,
            ack,
        } => {
            if sink.is_closed() {
                let reconciled = reconcile::<C>(routes, conn).await;
                let _ = ack.send(Err(sink_closed_before_subscribe()));
                reconciled?;
                return Ok(());
            }
            let key = route_key(&symbol, kind);
            if let Some(left_behind) =
                routes.insert(key.clone(), Route::new(owner, (symbol, kind), sink))
            {
                left_behind.end(tails);
            }
            let (res, link) = match subscribe_route::<C>(routes, keys, conn, &key).await {
                Subscribed::Added => (Ok(()), Ok(())),
                Subscribed::Refused(error) => (Err(error), Ok(())),
                Subscribed::LinkDead { error, call } => (Err(error), Err(call)),
            };
            let applied = res.is_ok();
            if ack.send(res).is_err() && applied {
                // No subscription reached the session, so the pair goes now;
                // a release that follows for it finds no route.
                end_route(routes, tails, owner, key);
                reconcile::<C>(routes, conn).await?;
            }
            link
        }
        HubCommand::Unsubscribe {
            symbol,
            kind,
            owner,
            ack,
        } => {
            let key = route_key(&symbol, kind);
            let closing = take_route(routes, owner, key.clone());
            let reconciled = reconcile::<C>(routes, conn).await;
            if let Some(mut route) = closing {
                if let Ok(Reconciled::RemovalRefused(failure)) = &reconciled
                    && conn.applied.contains_key(&key)
                    && !routes.contains_key(&key)
                {
                    let notice = close_refused::<C>(failure);
                    broadcast(routes, &notice);
                    route.deliver(notice);
                }
                route.end(tails);
            }
            let _ = ack.send(());
            reconciled?;
            Ok(())
        }
        HubCommand::Release {
            symbol,
            kind,
            owner,
        } => {
            end_route(routes, tails, owner, route_key(&symbol, kind));
            reconcile::<C>(routes, conn).await?;
            Ok(())
        }
    }
}

/// Reconcile the venue, then subscribe upstream the aggregate set of
/// `routes`, the new route on `key` among them. A route another handle
/// left behind on `key`, its close never having arrived, has already been
/// told its subscription ended and gone: the hub's own defence against a
/// caller that breaks
/// [`LiveHandle::subscribe`](datamancer_core::LiveHandle::subscribe)'s
/// one-subscription-per-pair precondition, not a contract any provider
/// owes. If the upstream refuses, the new route is dropped again, so a
/// reconnect does not apply a subscription the server rejected, and the
/// venue is reconciled again, so a pair the refused add may have applied
/// leaves it before the refusal is answered; a refusal as a rejected key
/// is made of `keys` first (see [`KeyCycle::refused_on_link`]). A call the
/// server never answers is [`Subscribed::LinkDead`], the new route
/// dropped: the link is dead, and the subscribe a fault of the provider,
/// since a silent server is not one that said no.
async fn subscribe_route<C: Connector>(
    routes: &mut Routes,
    keys: &mut KeyCycle,
    conn: &mut Connection<C::Upstream>,
    key: &(Instrument, EventKind),
) -> Subscribed {
    let failed = match reconcile::<C>(routes, conn).await {
        Err(call) => CallFailed::Silent(call),
        Ok(_) => match add_set::<C>(routes, conn).await {
            Ok(()) => {
                // The set it applied holds every route, so each one not yet
                // told the link is up and its subscription active, this one
                // among them, is told.
                tell_connected(routes);
                announce_routes(routes);
                return Subscribed::Added;
            }
            Err(failed) => failed,
        },
    };
    // The new route has been told nothing yet, so it goes as it is.
    routes.remove(key);
    match failed {
        CallFailed::Refused(failure) => {
            if failure.classify().rejects_key() {
                keys.refused_on_link();
            }
            let error = subscribe_refused::<C>(&failure);
            match reconcile::<C>(routes, conn).await {
                Ok(_) => Subscribed::Refused(error),
                Err(call) => Subscribed::LinkDead { error, call },
            }
        }
        CallFailed::Silent(call) => {
            let message = format!("{call}: timed out");
            let error = SubscribeError::Provider { message };
            Subscribed::LinkDead { error, call }
        }
    }
}

/// Resolves once the sink of any route has closed, its session gone; pends
/// while there is no route.
async fn a_sink_closes(routes: &Routes) {
    let closing: Vec<_> = routes
        .values()
        .map(|route| Box::pin(route.outlet.closed()))
        .collect();
    if closing.is_empty() {
        std::future::pending::<()>().await;
    }
    futures::future::select_all(closing).await;
}

/// Drop `owner`'s route for `key` and tell its sink that the subscription
/// ended. A route another handle owns stays.
fn end_route(
    routes: &mut Routes,
    tails: &mut Tails,
    owner: RouteOwner,
    key: (Instrument, EventKind),
) {
    if let Some(route) = take_route(routes, owner, key) {
        route.end(tails);
    }
}

/// Take `owner`'s route for `key` out of `routes`, not yet told its end;
/// `None` when `owner` has no route for the pair.
fn take_route(
    routes: &mut Routes,
    owner: RouteOwner,
    key: (Instrument, EventKind),
) -> Option<Route> {
    match routes.entry(key) {
        Entry::Occupied(entry) if entry.get().owner == owner => Some(entry.remove()),
        _ => None,
    }
}

/// Deliver `ev` to every route.
fn broadcast(routes: &mut Routes, ev: &ProviderEvent) {
    for route in routes.values_mut() {
        route.deliver(ev.clone());
    }
}

/// The link is up: every route not yet told so on this connection is told
/// `Connected`, on the connect and for a route subscribed after it.
fn tell_connected(routes: &mut Routes) {
    for route in routes.values_mut() {
        if let Some(connected) = route.heard.connected() {
            route.deliver(connected);
        }
    }
}

/// The aggregate set is applied, so every route's subscription is accepted:
/// each not yet acknowledged on this connection is told it is active (a new
/// subscribe's route, every route after a reconnect's re-apply, and each one
/// a refused re-apply failed).
fn announce_routes(routes: &mut Routes) {
    for route in routes.values_mut() {
        if let Some(active) = route.heard.answer.accepted() {
            route.deliver(active);
        }
    }
}

/// The aggregate set's re-subscribe was refused with the error `chain`:
/// every route not yet told so on this connection is told its subscribe
/// failed.
fn refuse_routes(routes: &mut Routes, chain: &str) {
    let message = format!("re-subscribe failed: {chain}");
    for route in routes.values_mut() {
        if let Some(failed) = route.heard.answer.refused(&message) {
            route.deliver(failed);
        }
    }
}

/// What is told and logged of `failure`: its [`error_chain`], as
/// [`KeyShape::told`] lets it be.
fn words<C: Connector>(failure: &FailureOf<C>) -> String {
    KeyShape::of::<C::Key>().told(|| error_chain(failure))
}

/// Walk a `std::error::Error` source chain to a single string, so a wrapped
/// websocket or I/O cause lands in the control's reason and the log line
/// rather than only the outer variant's text.
pub(super) fn error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut parts = vec![err.to_string()];
    let mut src = err.source();
    while let Some(e) = src {
        parts.push(e.to_string());
        src = e.source();
    }
    parts.join(" -> ")
}

#[cfg(test)]
pub(super) mod tests {
    use std::collections::{BTreeSet, VecDeque};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use datamancer_core::{
        BarInterval, MarketDataState, Price, ProviderBar, ProviderData, ProviderId, ProviderTrade,
        Quantity, Timestamp,
    };
    use tokio::sync::watch;

    use super::*;
    use crate::providers::credentials::tests::SingleKey;
    use crate::providers::credentials::{AlpacaCredentials, Refusals};

    /// The fake connector's failure, carrying how it classifies.
    #[derive(Debug, Clone, Copy)]
    pub(in crate::providers) struct Refused(pub(in crate::providers) StreamFailure);

    impl std::fmt::Display for Refused {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "refused ({:?})", self.0)
        }
    }

    impl std::error::Error for Refused {}

    impl Classify for Refused {
        fn classify(&self) -> StreamFailure {
            self.0
        }
    }

    /// A subscription set that is just the pairs it holds.
    #[derive(Debug, Clone, Default)]
    pub(in crate::providers) struct PairSet(BTreeSet<(Instrument, EventKind)>);

    impl SubscriptionSet for PairSet {
        fn empty() -> Self {
            Self::default()
        }

        fn is_empty(&self) -> bool {
            self.0.is_empty()
        }

        fn insert(&mut self, symbol: &AlpacaInstrument, kind: StreamedKind) {
            self.0.insert(route_key(symbol, kind));
        }
    }

    /// How a [`FakeUpstream`]'s `shut_down` ends.
    #[derive(Debug, Clone, Copy, Default)]
    enum ShutDown {
        /// At once.
        #[default]
        Returns,
        /// After yielding once, as a real websocket close, network I/O,
        /// does.
        Yields,
        /// Never, as a close the network holds.
        Hangs,
        /// In a panic, taking the hub task down with it.
        Panics,
    }

    /// Records the upstream calls the hub makes; refuses the first `add`
    /// with `refuse_first_add` and every `add` with `refuse_add`, and yields
    /// `events` in order, then pends.
    #[derive(Default)]
    pub(in crate::providers) struct FakeUpstream {
        /// How many times `add` was called, readable after the upstream
        /// moves into the hub.
        adds: Arc<AtomicUsize>,
        /// How many times `remove` was called, readable after the upstream
        /// moves into the hub.
        removes: Arc<AtomicUsize>,
        /// Every removal the hub asked for, in order, readable after the
        /// upstream moves into the hub.
        removals: Arc<std::sync::Mutex<Vec<PairSet>>>,
        refuse_add: Option<Refused>,
        /// Refuse every `remove` with this.
        refuse_remove: Option<Refused>,
        /// Refuse the first `add` only, with this.
        refuse_first_add: Option<Refused>,
        /// Refuse the first `remove` only, with this.
        refuse_first_remove: Option<Refused>,
        /// Refuse the second `remove` only, with this, the first refused by
        /// `refuse_first_remove`.
        refuse_second_remove: Option<Refused>,
        /// Refuse every `remove` as transient while the test holds this
        /// `true`.
        refuses_removes_while: Option<Arc<AtomicBool>>,
        events: VecDeque<std::result::Result<Vec<UpstreamEvent>, Refused>>,
        /// Yield nothing before the first `add`, so a route is there to hear
        /// `events`.
        quiet_before_add: bool,
        /// Once `events` runs out, what the test sends here, in order: the
        /// upstream's reports, a pair's state among them, at a moment the
        /// test picks. Without it the upstream reports nothing.
        reports: Option<mpsc::UnboundedReceiver<UpstreamEvent>>,
        /// How `shut_down` ends.
        shut_down: ShutDown,
        /// Answer this many adds, then never return from another, as a
        /// server gone silent.
        silent_after_adds: Option<usize>,
        /// Whether `remove` never returns, as a server gone silent.
        hangs_on_remove: bool,
        /// The most pairs the venue holds at once, as an account's symbol
        /// limit: an add that would exceed it is refused whole.
        limit: Option<usize>,
        /// The pairs the venue holds.
        held: BTreeSet<(Instrument, EventKind)>,
        /// Once `events` runs out, fail the stream this long after the
        /// first `next_events`, as a link the server drops.
        fails_after: Option<Duration>,
        /// When the stream fails, fixed at the first `next_events` so a
        /// call the hub cuts short does not put it off.
        fails_at: Option<Instant>,
    }

    impl FakeUpstream {
        /// An upstream whose `next_events` pends forever.
        pub(in crate::providers) fn idle() -> Self {
            Self::default()
        }

        /// An upstream whose first `next_events` fails with `refused`.
        fn failing_with(refused: Refused) -> Self {
            Self {
                events: VecDeque::from([Err(refused)]),
                ..Self::default()
            }
        }

        /// An upstream whose stream fails `after` its first `next_events`.
        fn failing_after(after: Duration) -> Self {
            Self {
                fails_after: Some(after),
                ..Self::default()
            }
        }

        /// An idle upstream that refuses every `add` with `refused`.
        pub(in crate::providers) fn refusing_adds(refused: Refused) -> Self {
            Self {
                refuse_add: Some(refused),
                ..Self::default()
            }
        }

        /// An idle upstream that yields what the returned sender sends, as
        /// it is sent.
        fn reporting() -> (Self, mpsc::UnboundedSender<UpstreamEvent>) {
            let (tx, rx) = mpsc::unbounded_channel();
            let upstream = Self {
                reports: Some(rx),
                ..Self::default()
            };
            (upstream, tx)
        }

        /// The counter of `add` calls, to keep after the upstream moves.
        fn add_count(&self) -> Arc<AtomicUsize> {
            Arc::clone(&self.adds)
        }
    }

    impl Upstream for FakeUpstream {
        type Subs = PairSet;
        type Failure = Refused;

        async fn add(&mut self, subs: &PairSet) -> std::result::Result<(), Refused> {
            let answered = self.adds.fetch_add(1, Ordering::SeqCst);
            if self
                .silent_after_adds
                .is_some_and(|answers| answered >= answers)
            {
                std::future::pending::<()>().await;
            }
            if let Some(limit) = self.limit {
                let after: BTreeSet<_> = self.held.union(&subs.0).cloned().collect();
                if after.len() > limit {
                    return Err(Refused(StreamFailure::Transient));
                }
                self.held = after;
            }
            match self.refuse_first_add.take().or(self.refuse_add) {
                Some(refused) => Err(refused),
                None => Ok(()),
            }
        }

        async fn remove(&mut self, removal: &PairSet) -> std::result::Result<(), Refused> {
            self.removes.fetch_add(1, Ordering::SeqCst);
            self.removals
                .lock()
                .expect("removals poisoned")
                .push(removal.clone());
            if self.hangs_on_remove {
                std::future::pending::<()>().await;
            }
            if self
                .refuses_removes_while
                .as_ref()
                .is_some_and(|refusing| refusing.load(Ordering::SeqCst))
            {
                return Err(Refused(StreamFailure::Transient));
            }
            if self.refuse_first_remove.is_none()
                && self.refuse_second_remove.is_none()
                && self.refuse_remove.is_none()
            {
                for pair in &removal.0 {
                    self.held.remove(pair);
                }
            }
            let once = self
                .refuse_first_remove
                .take()
                .or_else(|| self.refuse_second_remove.take());
            match once.or(self.refuse_remove) {
                Some(refused) => Err(refused),
                None => Ok(()),
            }
        }

        async fn next_events(&mut self) -> std::result::Result<Vec<UpstreamEvent>, Refused> {
            if self.quiet_before_add && self.adds.load(Ordering::SeqCst) == 0 {
                std::future::pending::<()>().await;
            }
            if let Some(next) = self.events.pop_front() {
                return next;
            }
            if let Some(after) = self.fails_after {
                let at = *self.fails_at.get_or_insert_with(|| Instant::now() + after);
                tokio::time::sleep_until(at).await;
                return Err(Refused(StreamFailure::Transient));
            }
            if let Some(reports) = &mut self.reports {
                return match reports.recv().await {
                    Some(ev) => Ok(vec![ev]),
                    None => std::future::pending().await,
                };
            }
            std::future::pending().await
        }

        async fn shut_down(self) {
            match self.shut_down {
                ShutDown::Returns => {}
                ShutDown::Yields => tokio::task::yield_now().await,
                ShutDown::Hangs => std::future::pending::<()>().await,
                ShutDown::Panics => panic!("the scripted shut-down panics"),
            }
        }
    }

    /// A connector that answers each connect from a script.
    pub(in crate::providers) struct FakeConnector {
        connects: std::sync::Mutex<VecDeque<std::result::Result<FakeUpstream, Refused>>>,
        connect_count: Arc<AtomicUsize>,
        /// When the hub called `connect`, each time.
        connect_times: Arc<std::sync::Mutex<Vec<Instant>>>,
        /// Panic on the first `connect`, taking that hub task down with it;
        /// a hub spawned after it connects as scripted.
        panics_once: AtomicBool,
        /// Whether every `connect` yields once before resolving, as a real
        /// connect, network I/O, does.
        yields_in_connect: bool,
    }

    impl FakeConnector {
        /// Once the script runs out, `connect` pends forever.
        pub(in crate::providers) fn scripted(
            connects: Vec<std::result::Result<FakeUpstream, Refused>>,
        ) -> Self {
            Self {
                connects: std::sync::Mutex::new(connects.into()),
                connect_count: Arc::default(),
                connect_times: Arc::default(),
                panics_once: AtomicBool::new(false),
                yields_in_connect: false,
            }
        }

        fn never_connects() -> Self {
            Self::scripted(vec![])
        }

        /// A connector whose first `connect` panics, so that hub task ends at
        /// once; the next hub's connect pends forever.
        fn panicking_once() -> Self {
            Self {
                panics_once: AtomicBool::new(true),
                ..Self::never_connects()
            }
        }

        /// How many times the hub has called `connect`, readable after the
        /// connector moves into the hub.
        pub(in crate::providers) fn connect_count(&self) -> Arc<AtomicUsize> {
            Arc::clone(&self.connect_count)
        }

        /// When the hub has called `connect`, readable after the connector
        /// moves into the hub.
        fn connect_times(&self) -> Arc<std::sync::Mutex<Vec<Instant>>> {
            Arc::clone(&self.connect_times)
        }
    }

    /// Static settings, `Env` credentials, and a backoff that starts at one
    /// second with no jitter, so a backoff sleep is never zero.
    fn static_sources() -> HubSources<(), AlpacaCredentials> {
        HubSources {
            settings: SettingsSource::Static(()),
            credentials: CredentialsSource::Env,
            standing: KeyStanding::default(),
            reconnect: ReconnectPolicy::default()
                .with_initial(Duration::from_secs(1))
                .with_max(Duration::from_secs(30))
                .with_jitter(false),
        }
    }

    /// As `static_sources`, but credentials come from a `Watch` source that
    /// starts provisioned; the sender rotates them.
    fn watched_credentials() -> (
        watch::Sender<Option<AlpacaCredentials>>,
        HubSources<(), AlpacaCredentials>,
    ) {
        let (creds_tx, creds_rx) = watch::channel(Some(test_credentials()));
        let sources = HubSources {
            credentials: CredentialsSource::watch(creds_rx),
            ..static_sources()
        };
        (creds_tx, sources)
    }

    /// `sources`, with settings from a `Watch` source that starts enabled;
    /// the sender changes or disables them.
    fn with_watched_settings(
        sources: HubSources<(), AlpacaCredentials>,
    ) -> (watch::Sender<Option<()>>, HubSources<(), AlpacaCredentials>) {
        let (settings_tx, settings_rx) = watch::channel(Some(()));
        let sources = HubSources {
            settings: SettingsSource::Watch(settings_rx),
            ..sources
        };
        (settings_tx, sources)
    }

    impl Connector for FakeConnector {
        const PROVIDER_ID: ProviderId = ProviderId::from_static("fake");
        type Key = AlpacaCredentials;
        type Settings = ();
        type Upstream = FakeUpstream;

        fn connect(
            &self,
            _settings: &(),
            _credentials: PresentCredentials<AlpacaCredentials>,
        ) -> impl Future<Output = std::result::Result<FakeUpstream, Refused>> + Send {
            assert!(
                !self.panics_once.swap(false, Ordering::SeqCst),
                "the scripted connect panics"
            );
            self.connect_count.fetch_add(1, Ordering::SeqCst);
            self.connect_times
                .lock()
                .expect("connect times poisoned")
                .push(Instant::now());
            let next = self
                .connects
                .lock()
                .expect("connect script poisoned")
                .pop_front();
            let yields = self.yields_in_connect;
            async move {
                if yields {
                    tokio::task::yield_now().await;
                }
                match next {
                    Some(result) => result,
                    None => std::future::pending().await,
                }
            }
        }
    }

    /// Spawn a hub on `connector` reading `sources`: its task and its command
    /// sender.
    fn spawn_hub<C: Connector>(
        connector: C,
        sources: HubSources<C::Settings, C::Key>,
    ) -> (JoinHandle<()>, mpsc::Sender<HubCommand>) {
        let (slot, spawned) = recorded_hub_slot(connector, sources);
        let cmd_tx = slot.ensure();
        // The test holds the hub's only sender: the hub ends once it drops it.
        drop(slot);
        let task = spawned.take_last().expect("the hub was spawned");
        (task, cmd_tx)
    }

    /// A session's handle onto the fake provider's hub at `cmd_tx`, with its
    /// events routed to `sink`.
    fn fake_handle(
        cmd_tx: mpsc::Sender<HubCommand>,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> SharedLiveHandle {
        SharedLiveHandle::new(cmd_tx, sink)
    }

    pub(in crate::providers) fn test_credentials() -> AlpacaCredentials {
        AlpacaCredentials {
            key_id: "test-key".to_string(),
            secret: datamancer_provider::Secret::new("test-secret".to_string()),
        }
    }

    fn instrument(symbol: &str) -> Instrument {
        Instrument::new(FakeConnector::PROVIDER_ID, symbol).unwrap()
    }

    fn aapl() -> Instrument {
        instrument("AAPL")
    }

    /// `symbol`'s instrument, parsed as an Alpaca stock symbol, as a handle
    /// takes it.
    fn parsed(symbol: &str) -> AlpacaInstrument {
        AlpacaInstrument::stock(&instrument(symbol)).expect("a stock symbol")
    }

    /// Every non-data event queued on `rx`, in order; a data event there is
    /// a test error.
    fn control_kinds(rx: &mut mpsc::Receiver<ProviderEvent>) -> Vec<ProviderEvent> {
        let mut kinds = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            match ev {
                ProviderEvent::Data(data) => panic!("expected a control, got {data:?}"),
                other => kinds.push(other),
            }
        }
        kinds
    }

    /// The causes of the `Disconnected` events queued on `rx`, in order,
    /// dropping every other event.
    fn disconnect_causes(rx: &mut mpsc::Receiver<ProviderEvent>) -> Vec<DisconnectCause> {
        control_kinds(rx)
            .into_iter()
            .filter_map(|ev| match ev {
                ProviderEvent::Disconnected { cause, .. } => Some(cause),
                _ => None,
            })
            .collect()
    }

    /// A hub connected once with one route on AAPL trades, its sources with
    /// watched settings and credentials so a test can force a reconnect or
    /// a disable, and the connects the script answers after the first.
    struct ConnectedHub {
        settings_tx: watch::Sender<Option<()>>,
        creds_tx: watch::Sender<Option<AlpacaCredentials>>,
        connects: Arc<AtomicUsize>,
        cmd_tx: mpsc::Sender<HubCommand>,
        subscription: HubSubscription,
        rx: mpsc::Receiver<ProviderEvent>,
    }

    impl ConnectedHub {
        /// Connect on an idle upstream and subscribe AAPL trades; `later`
        /// answers the connects after that one. The route's queue is drained
        /// of the connect's controls.
        async fn with_later_connects(
            later: Vec<std::result::Result<FakeUpstream, Refused>>,
        ) -> (JoinHandle<()>, Self) {
            Self::on(FakeUpstream::idle(), later).await
        }

        /// As `with_later_connects`, but the first connection is `first`.
        async fn on(
            first: FakeUpstream,
            later: Vec<std::result::Result<FakeUpstream, Refused>>,
        ) -> (JoinHandle<()>, Self) {
            let (creds_tx, sources) = watched_credentials();
            let (settings_tx, sources) = with_watched_settings(sources);
            let mut connects = vec![Ok(first)];
            connects.extend(later);
            let connector = FakeConnector::scripted(connects);
            let connect_count = connector.connect_count();
            let (hub, cmd_tx) = spawn_hub(connector, sources);
            let (sink, mut rx) = mpsc::channel(8);
            let handle = fake_handle(cmd_tx.clone(), sink);
            let subscription = handle
                .subscribe(parsed("AAPL"), StreamedKind::Trades)
                .await
                .expect("subscribes on the first connection");
            assert_eq!(connect_count.load(Ordering::SeqCst), 1);
            control_kinds(&mut rx);
            let connected = Self {
                settings_tx,
                creds_tx,
                connects: connect_count,
                cmd_tx,
                subscription,
                rx,
            };
            (hub, connected)
        }

        fn connects(&self) -> usize {
            self.connects.load(Ordering::SeqCst)
        }

        /// Rotate the credentials, which reconnects the hub, and let it run
        /// into the next scripted connect.
        async fn rotate_credentials(&self) {
            self.creds_tx.send(Some(test_credentials())).unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        /// Change the settings, which reconnects the hub, and let it run into
        /// the next scripted connect.
        async fn change_settings(&self) {
            self.settings_tx.send(Some(())).unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        /// A second session's subscribe, to SPY trades, as the hub answers it
        /// now.
        async fn another_subscribe(&self) -> Result<(), SubscribeError> {
            let (sink, _rx) = mpsc::channel(8);
            let other = fake_handle(self.cmd_tx.clone(), sink);
            other
                .subscribe(parsed("SPY"), StreamedKind::Trades)
                .await
                .map(drop)
        }
    }

    /// The reasons of the `Disconnected` events queued on `rx`, with their
    /// causes, in order, dropping every other event.
    fn disconnects(rx: &mut mpsc::Receiver<ProviderEvent>) -> Vec<(DisconnectCause, String)> {
        control_kinds(rx)
            .into_iter()
            .filter_map(|ev| match ev {
                ProviderEvent::Disconnected { cause, reason } => Some((cause, reason)),
                _ => None,
            })
            .collect()
    }

    /// A connect the server never answers is given up after the call bound:
    /// the routes hear the link is dead, and the hub connects again once
    /// its backoff elapses.
    #[tokio::test(start_paused = true)]
    async fn a_connect_the_server_never_answers_backs_off() {
        let (_hub, mut hub) = ConnectedHub::with_later_connects(vec![]).await;
        let start = Instant::now();
        hub.change_settings().await;
        assert_eq!(
            disconnects(&mut hub.rx),
            [(DisconnectCause::Error, "settings changed".to_string())]
        );
        tokio::time::sleep_until(start + Duration::from_millis(9_900)).await;
        assert_eq!(hub.connects(), 2, "the connect is still waited on");
        assert!(disconnects(&mut hub.rx).is_empty(), "nothing heard yet");

        tokio::time::sleep_until(start + Duration::from_millis(10_050)).await;
        assert_eq!(
            disconnects(&mut hub.rx),
            [(
                DisconnectCause::Error,
                "connect timed out after 10 s".to_string()
            )]
        );
        tokio::time::sleep_until(start + Duration::from_millis(10_900)).await;
        assert_eq!(hub.connects(), 2, "the hub waits out its backoff");
        tokio::time::sleep_until(start + Duration::from_millis(11_100)).await;
        assert_eq!(hub.connects(), 3, "then connects again");
    }

    /// A subscribe sent while the connect hangs is answered within the call
    /// bound and a backoff, not held behind the connect for good.
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_waits_no_longer_than_the_bound_behind_a_silent_connect() {
        let (_hub, cmd_tx) = spawn_hub(FakeConnector::never_connects(), static_sources());
        let (sink, _rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let answer = tokio::time::timeout(
            Duration::from_secs(11),
            handle.subscribe(parsed("AAPL"), StreamedKind::Trades),
        )
        .await
        .expect("the subscribe is answered by 11 s");
        assert!(
            matches!(
                answer,
                Err(SubscribeError::Provider { ref message })
                    if message == "provider is reconnecting"
            ),
            "{answer:?}"
        );
    }

    /// An add the server never answers fails that subscribe as timed out
    /// and ends the connection: the routes hear the link is dead, and the
    /// next connection applies the set again, without the failed pair.
    #[tokio::test(start_paused = true)]
    async fn an_add_the_server_never_answers_ends_the_connection() {
        let next = FakeUpstream::idle();
        let adds = next.add_count();
        let (_hub, mut hub) = ConnectedHub::on(
            FakeUpstream {
                silent_after_adds: Some(1),
                ..FakeUpstream::idle()
            },
            vec![Ok(next)],
        )
        .await;
        let (sink, _spy_rx) = mpsc::channel(8);
        let answer = tokio::time::timeout(
            Duration::from_secs(11),
            fake_handle(hub.cmd_tx.clone(), sink).subscribe(parsed("SPY"), StreamedKind::Trades),
        )
        .await
        .expect("the subscribe is answered by 11 s");
        assert!(
            matches!(
                answer,
                Err(SubscribeError::Provider { ref message })
                    if message == "add_subscriptions: timed out"
            ),
            "{answer:?}"
        );
        assert_eq!(
            disconnects(&mut hub.rx),
            [(
                DisconnectCause::Error,
                "add_subscriptions timed out after 10 s".to_string()
            )]
        );

        tokio::time::sleep(Duration::from_millis(1_100)).await;
        assert_eq!(hub.connects(), 2, "the hub reconnected after its backoff");
        assert_eq!(adds.load(Ordering::SeqCst), 1, "the set applied again");
        assert!(
            control_kinds(&mut hub.rx).contains(&ProviderEvent::Subscription { active: true }),
            "the existing route is active again"
        );
    }

    /// A removal the server never answers ends the connection, the close
    /// answered `Ok`: the routes left hear the removal timed out, its pair
    /// leaves the venue with the connection, and the next connection
    /// applies nothing.
    #[tokio::test(start_paused = true)]
    async fn a_remove_the_server_never_answers_ends_the_connection() {
        let next = FakeUpstream::idle();
        let adds = next.add_count();
        let (_hub, hub) = ConnectedHub::on(
            FakeUpstream {
                hangs_on_remove: true,
                ..FakeUpstream::idle()
            },
            vec![Ok(next)],
        )
        .await;
        let connects = Arc::clone(&hub.connects);
        let ConnectedHub {
            subscription,
            rx: _rx,
            cmd_tx,
            settings_tx: _settings_tx,
            creds_tx: _creds_tx,
            ..
        } = hub;
        // Another session's route stays, to hear how the connection ended.
        let (sink, mut spy_rx) = mpsc::channel(8);
        let spy = fake_handle(cmd_tx.clone(), sink)
            .subscribe(parsed("SPY"), StreamedKind::Trades)
            .await
            .expect("SPY subscribes");
        control_kinds(&mut spy_rx);
        let closed = tokio::time::timeout(Duration::from_secs(11), subscription.close())
            .await
            .expect("the close is answered by 11 s");
        assert_eq!(closed, CloseOutcome::Released);
        assert_eq!(
            disconnects(&mut spy_rx),
            [(
                DisconnectCause::Error,
                format!(
                    "remove_subscriptions timed out after {} s",
                    UPSTREAM_CALL_LIMIT.as_secs()
                )
            )],
            "the routes heard the link is dead"
        );
        // That session goes too, while the hub backs off.
        drop(spy);
        drop(spy_rx);

        tokio::time::sleep(Duration::from_millis(1_100)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            2,
            "the hub reconnected after its backoff"
        );
        assert_eq!(adds.load(Ordering::SeqCst), 0, "nothing to subscribe");
    }

    /// A close the server never answers is given up after the call bound,
    /// the socket dropped, so a settings change still reconnects.
    #[tokio::test(start_paused = true)]
    async fn a_shut_down_the_server_never_answers_drops_the_socket() {
        let (_hub, hub) = ConnectedHub::on(
            FakeUpstream {
                shut_down: ShutDown::Hangs,
                ..FakeUpstream::idle()
            },
            vec![Ok(FakeUpstream::idle())],
        )
        .await;
        let start = Instant::now();
        hub.settings_tx.send(Some(())).unwrap();
        tokio::time::sleep_until(start + Duration::from_millis(9_990)).await;
        assert_eq!(hub.connects(), 1, "the hub waits out the bound");
        tokio::time::sleep_until(start + Duration::from_millis(10_010)).await;
        assert_eq!(hub.connects(), 2, "the hub reconnected by 10 s");
    }

    /// A subscribe that lands while the hub sleeps out a backoff is refused
    /// at once as reconnecting rather than queued behind the next connect.
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_during_backoff_is_refused_as_reconnecting() {
        let (hub, cmd_tx) = spawn_hub(
            FakeConnector::scripted(vec![Err(Refused(StreamFailure::Transient))]),
            static_sources(),
        );
        let (sink, _rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        tokio::task::yield_now().await; // the hub reaches its backoff sleep
        let err = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            SubscribeError::Provider { ref message, .. } if message == "provider is reconnecting"
        ));
        drop(hub);
    }

    /// A key pair from a static source that the upstream rejects backs the
    /// hub off, and a subscribe meanwhile is refused as unauthenticated,
    /// naming the provider, rather than told to wait for a reconnect.
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_after_a_rejected_static_key_is_unauthenticated() {
        let (_hub, cmd_tx) = spawn_hub(
            FakeConnector::scripted(vec![Err(Refused(StreamFailure::Unauthenticated))]),
            static_sources(),
        );
        let (sink, _rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        tokio::task::yield_now().await; // the hub reaches its backoff sleep
        let err = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .unwrap_err();
        assert!(
            matches!(err, SubscribeError::Unauthenticated { .. }),
            "{err:?}"
        );
    }

    /// The refusal follows the last failure: a transient one after a
    /// rejected key is refused as reconnecting again.
    #[tokio::test(start_paused = true)]
    async fn a_transient_failure_after_a_rejected_key_reads_as_reconnecting() {
        let connector = FakeConnector::scripted(vec![
            Err(Refused(StreamFailure::Unauthenticated)),
            Err(Refused(StreamFailure::Transient)),
        ]);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, static_sources());
        let (sink, _rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the retry failed too");
        let err = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                SubscribeError::Provider { ref message, .. } if message == "provider is reconnecting"
            ),
            "{err:?}"
        );
    }

    /// A watched source with `refusals` to read what the hub records in it.
    fn reporting_credentials(
        refusals: &Refusals,
    ) -> (
        watch::Sender<Option<AlpacaCredentials>>,
        HubSources<(), AlpacaCredentials>,
    ) {
        let (creds_tx, keys) = watch::channel(Some(test_credentials()));
        let sources = HubSources {
            credentials: CredentialsSource::Watch {
                keys,
                refusals: refusals.clone(),
            },
            ..static_sources()
        };
        (creds_tx, sources)
    }

    /// Connects as the [`FakeConnector`] it wraps, keyed by one API key,
    /// and notes the identity of the key each connect is given.
    struct SingleKeyConnector {
        inner: FakeConnector,
        given: Arc<std::sync::Mutex<Vec<KeyIdentity>>>,
    }

    impl Connector for SingleKeyConnector {
        const PROVIDER_ID: ProviderId = FakeConnector::PROVIDER_ID;
        type Key = SingleKey;
        type Settings = ();
        type Upstream = FakeUpstream;

        fn connect(
            &self,
            settings: &(),
            credentials: PresentCredentials<SingleKey>,
        ) -> impl Future<Output = std::result::Result<FakeUpstream, Refused>> + Send {
            let PresentCredentials::Creds(key) = credentials else {
                panic!("a watched source gives a key");
            };
            self.given.lock().unwrap().push(KeyIdentity::of(&key));
            self.inner.connect(settings, PresentCredentials::Env)
        }
    }

    /// A provider may quote a key cut short in any of its words, so nothing
    /// the hub tells of one keyed by a single secret holds them: a failed
    /// connect, subscribe or stream, whatever its class, or a venue error.
    #[tokio::test(start_paused = true)]
    async fn no_word_of_a_provider_shows_part_of_a_single_key() {
        let mut scripts = vec![(
            "venue error",
            vec![Ok(FakeUpstream {
                events: VecDeque::from([Ok(vec![UpstreamEvent::VenueError {
                    message: Refused(StreamFailure::Transient).to_string(),
                }])]),
                quiet_before_add: true,
                ..FakeUpstream::idle()
            })],
        )];
        for class in [
            StreamFailure::Unauthenticated,
            StreamFailure::RejectedOrBusy,
            StreamFailure::Transient,
        ] {
            let refused = Refused(class);
            let failing = |refused| {
                Ok(FakeUpstream {
                    quiet_before_add: true,
                    ..FakeUpstream::failing_with(refused)
                })
            };
            scripts.push(("stream failed", vec![failing(refused)]));
            // A stream that rejects the key would park the hub short of the
            // connect.
            let dropped = failing(Refused(StreamFailure::Transient));
            scripts.push(("connect failed", vec![dropped, Err(refused)]));
            scripts.push(("subscribe", vec![Ok(FakeUpstream::refusing_adds(refused))]));
        }
        for (what, script) in scripts {
            let (_keys_tx, keys) = watch::channel(Some(SingleKey::new("db-AbCdEfGhIjKl")));
            let sources = HubSources {
                settings: SettingsSource::Static(()),
                credentials: CredentialsSource::watch(keys),
                standing: KeyStanding::default(),
                reconnect: static_sources().reconnect,
            };
            let (scripted, given) = (script.len(), Arc::default());
            let connector = SingleKeyConnector {
                inner: FakeConnector::scripted(script),
                given: Arc::clone(&given),
            };
            let (_hub, cmd_tx) = spawn_hub(connector, sources);
            let (sink, mut rx) = mpsc::channel(32);
            let handle = fake_handle(cmd_tx, sink);
            let answer = handle.subscribe(parsed("SPY"), StreamedKind::Trades).await;
            tokio::time::sleep(Duration::from_mins(1)).await;
            let told = format!("{:?} {:?}", answer.as_ref().err(), control_kinds(&mut rx));
            let connects = given.lock().unwrap().len();
            assert!(connects >= scripted, "{what}: only {connects} connects ran");
            assert!(told.contains("may quote the key"), "{what}: {told}");
            assert!(
                !told.contains("refused ("),
                "{what}: the provider's words: {told}"
            );
        }
    }

    /// A provider keyed by one API key runs on the hub as one keyed by a
    /// pair does: it parks with no key, connects with the first it is
    /// given, parks when a key is rejected, recording which, and connects
    /// with the next.
    #[tokio::test(start_paused = true)]
    async fn a_single_key_parks_and_rotates_like_a_pair() {
        let settled = || tokio::time::sleep(Duration::from_mins(1));
        let refusals = Refusals::new();
        let (keys_tx, keys) = watch::channel(None);
        let standing = KeyStanding::default();
        let sources = HubSources {
            settings: SettingsSource::Static(()),
            credentials: CredentialsSource::Watch {
                keys,
                refusals: refusals.clone(),
            },
            standing: standing.clone(),
            reconnect: static_sources().reconnect,
        };
        let given = Arc::default();
        let connector = SingleKeyConnector {
            inner: FakeConnector::scripted(vec![
                Ok(FakeUpstream::idle()),
                Err(Refused(StreamFailure::Unauthenticated)),
                Ok(FakeUpstream::idle()),
            ]),
            given: Arc::clone(&given),
        };
        let [first, rejected, next] = ["db-first", "db-rejected", "db-next"].map(SingleKey::new);
        let [first_id, rejected_id, next_id] = [&first, &rejected, &next].map(KeyIdentity::of);
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);

        settled().await;
        assert!(given.lock().unwrap().is_empty(), "parked with no key");
        assert_eq!(standing.get(), CredentialStanding::Rejected);

        keys_tx.send(Some(first)).unwrap();
        settled().await;
        assert_eq!(*given.lock().unwrap(), [first_id]);
        assert_eq!(standing.get(), CredentialStanding::Accepted);

        keys_tx.send(Some(rejected)).unwrap();
        settled().await;
        assert_eq!(
            *given.lock().unwrap(),
            [first_id, rejected_id],
            "parked on the rejected key, not retrying it"
        );
        assert_eq!(standing.get(), CredentialStanding::Rejected);
        assert!(refusals.refused_at(&rejected_id).is_some());
        assert!(refusals.refused_at(&first_id).is_none());

        keys_tx.send(Some(next)).unwrap();
        settled().await;
        assert_eq!(*given.lock().unwrap(), [first_id, rejected_id, next_id]);
        assert_eq!(standing.get(), CredentialStanding::Accepted);
    }

    /// A stream that refuses the watched key records that key, and when,
    /// where the source's owner reads it; so does a refused connect, its
    /// retries and the park that follows them included.
    #[tokio::test(start_paused = true)]
    async fn a_refused_watched_key_is_recorded_for_the_sources_owner() {
        for (mut script, parked_by) in [
            (
                vec![Ok(FakeUpstream::failing_with(Refused(
                    StreamFailure::Unauthenticated,
                )))],
                Duration::from_millis(10),
            ),
            (refused_into_the_park(), retries_run_out()),
        ] {
            let refusals = Refusals::new();
            let (_creds_tx, sources) = reporting_credentials(&refusals);
            assert!(
                refusals
                    .refused_at(&KeyIdentity::of(&test_credentials()))
                    .is_none()
            );
            script.push(Ok(FakeUpstream::idle()));
            let connector = FakeConnector::scripted(script);
            let (_hub, _cmd_tx) = spawn_hub(connector, sources);
            tokio::time::sleep(parked_by).await;
            let at = refusals
                .refused_at(&KeyIdentity::of(&test_credentials()))
                .expect("the refusal is recorded");
            assert!(at.0 > 0, "stamped with the wall clock");
        }
    }

    /// A refusal is on record by the time the routes hear of it, however
    /// long the refused connection takes to close.
    #[tokio::test(start_paused = true)]
    async fn a_refusal_is_recorded_before_the_routes_hear_of_it() {
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let (_settings_tx, sources) = with_watched_settings(sources);
        let held_open = FakeUpstream {
            shut_down: ShutDown::Hangs,
            ..FakeUpstream::refusing_adds(Refused(StreamFailure::Unauthenticated))
        };
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::idle()), Ok(held_open)]);
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, mut rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes on the first connection");
        control_kinds(&mut rx);
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            disconnect_causes(&mut rx).contains(&DisconnectCause::Unauthenticated),
            "the routes heard of the refused re-subscribe"
        );
        assert!(
            refusals
                .refused_at(&KeyIdentity::of(&test_credentials()))
                .is_some(),
            "the refusal is on record while the connection still closes"
        );
    }

    /// A re-subscribe refused as a rejected key is judged before the routes
    /// hear the refusal (`SubscribeFailed`), so a session that reads it finds
    /// the key already standing rejected. Captures the standing, and what the
    /// route's sink holds, at the hub's own log line for the refusal, which
    /// `end_connection` writes after `KeyCycle::ended` and before the routes
    /// hear the end: the key must stand rejected there, and the route must
    /// not have heard the refusal yet.
    #[tokio::test(start_paused = true)]
    async fn resubscribe_refusal_is_judged_before_the_routes_hear() {
        use tracing_subscriber::layer::SubscriberExt;
        type AtLog = Arc<std::sync::Mutex<Option<(CredentialStanding, usize)>>>;
        struct Probe {
            at_log: AtLog,
            standing: KeyStanding,
            sink: mpsc::Sender<ProviderEvent>,
        }
        impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Probe {
            fn on_event(
                &self,
                event: &tracing::Event<'_>,
                _: tracing_subscriber::layer::Context<'_, S>,
            ) {
                #[derive(Default)]
                struct Msg(String);
                impl tracing::field::Visit for Msg {
                    fn record_debug(
                        &mut self,
                        field: &tracing::field::Field,
                        value: &dyn std::fmt::Debug,
                    ) {
                        if field.name() == "message" {
                            self.0 = format!("{value:?}");
                        }
                    }
                }
                let mut msg = Msg::default();
                event.record(&mut msg);
                if msg.0 == FailurePoint::Resubscribe.log_message() {
                    let queued = self.sink.max_capacity() - self.sink.capacity();
                    *self.at_log.lock().unwrap() = Some((self.standing.get(), queued));
                }
            }
        }
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let (_settings_tx, sources) = with_watched_settings(sources);
        let standing = sources.standing.clone();
        let held_open = FakeUpstream {
            shut_down: ShutDown::Hangs,
            ..FakeUpstream::refusing_adds(Refused(StreamFailure::Unauthenticated))
        };
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::idle()), Ok(held_open)]);
        let (sink, mut rx) = mpsc::channel(8);
        let at_log = AtLog::default();
        let _default = crate::test_support::capture(tracing_subscriber::registry().with(Probe {
            at_log: at_log.clone(),
            standing: standing.clone(),
            sink: sink.clone(),
        }));
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes on the first connection");
        control_kinds(&mut rx);
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        let heard = control_kinds(&mut rx);
        let (standing_at_log, queued_at_log) =
            at_log.lock().unwrap().expect("the hub logged the refusal");
        let failed_at = heard
            .iter()
            .position(|ev| matches!(ev, ProviderEvent::SubscribeFailed { .. }))
            .expect("the route heard the refused re-subscribe");
        assert!(
            queued_at_log <= failed_at,
            "the route heard SubscribeFailed (an unauthenticated re-subscribe) \
             before the hub logged the refusal: {heard:?}"
        );
        assert_eq!(
            standing_at_log,
            CredentialStanding::Rejected,
            "the key still stood {standing_at_log:?} as the routes were about \
             to hear the refusal: {heard:?}"
        );
    }

    /// A failure that is no refusal of the key records nothing.
    #[tokio::test(start_paused = true)]
    async fn a_transient_failure_records_no_refusal() {
        let refusals = Refusals::new();
        let (_creds_tx, sources) = reporting_credentials(&refusals);
        let connector = FakeConnector::scripted(vec![
            Ok(FakeUpstream::failing_with(Refused(
                StreamFailure::Transient,
            ))),
            Err(Refused(StreamFailure::Transient)),
        ]);
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert!(
            refusals
                .refused_at(&KeyIdentity::of(&test_credentials()))
                .is_none()
        );
    }

    /// A connect that succeeds with a watched key supersedes that key's
    /// recorded refusal, a refused connect retried into it included, so the
    /// source's owner no longer reads it refused; another key's refusal
    /// stays.
    #[tokio::test(start_paused = true)]
    async fn a_key_that_connects_after_a_refusal_is_no_longer_recorded_refused() {
        let refusals = Refusals::new();
        let other = KeyIdentity::of(&other_credentials());
        refusals.record(other, Timestamp(1));
        let (_creds_tx, sources) = reporting_credentials(&refusals);
        let mut script = refused_connects(1);
        script.push(Ok(FakeUpstream::idle()));
        let connector = FakeConnector::scripted(script);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_millis(10)).await;
        let key = KeyIdentity::of(&test_credentials());
        assert!(
            refusals.refused_at(&key).is_some(),
            "the refusal is recorded"
        );
        tokio::time::sleep(retries_run_out()).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the retry connected");
        assert_eq!(refusals.refused_at(&key), None, "the connect superseded it");
        assert_eq!(refusals.refused_at(&other), Some(Timestamp(1)));
    }

    /// A parked key given again, the same key, whose connect then fails for
    /// another reason: the resend stands it accepted and forgets its
    /// refusal together, so health and `provider-status` agree though no
    /// connect succeeds.
    #[tokio::test(start_paused = true)]
    async fn same_key_resent_while_parked_standing_and_record_agree() {
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let standing = sources.standing.clone();
        let mut script = refused_into_the_park();
        script.push(Err(Refused(StreamFailure::Transient)));
        let connector = FakeConnector::scripted(script);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        let key = KeyIdentity::of(&test_credentials());
        assert_eq!(standing.get(), CredentialStanding::Rejected, "parked");
        assert!(refusals.refused_at(&key).is_some(), "recorded");
        let parked = connects.load(Ordering::SeqCst);

        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_mins(1)).await;
        assert!(
            connects.load(Ordering::SeqCst) > parked,
            "the resend tried to connect"
        );
        assert_eq!(standing.get(), CredentialStanding::Accepted, "given again");
        assert_eq!(
            refusals.refused_at(&key),
            None,
            "the record forgets the refusal with the standing"
        );
    }

    /// A parked key given again while the provider is disabled: per
    /// `HubSources::standing` ("accepted once the source gives a key, new or
    /// the same one again") and `Refusals` (the source giving a key, the
    /// same one again included, supersedes its refusal), the resend stands
    /// the key accepted and drops its refusal at once, though the hub stays
    /// disabled.
    #[tokio::test(start_paused = true)]
    async fn same_key_resent_while_disabled_drops_its_refusal() {
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let (settings_tx, sources) = with_watched_settings(sources);
        let standing = sources.standing.clone();
        let connector = FakeConnector::scripted(refused_into_the_park());
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        let key = KeyIdentity::of(&test_credentials());
        assert_eq!(standing.get(), CredentialStanding::Rejected, "parked");
        assert!(refusals.refused_at(&key).is_some(), "recorded");

        settings_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_secs(1)).await;
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_mins(1)).await;
        assert_eq!(standing.get(), CredentialStanding::Accepted, "given again");
        assert_eq!(
            refusals.refused_at(&key),
            None,
            "the record drops the refusal of a key given again"
        );
    }

    /// A parked key given again in the same poll as a disable stands
    /// accepted with its refusal dropped, as it does when the disable lands
    /// first (`same_key_resent_while_disabled_drops_its_refusal`), whichever
    /// the parked hub hears first: its `select!` picks a ready arm at
    /// random, so the race is run several times.
    #[tokio::test(start_paused = true)]
    async fn same_key_resent_with_a_disable_drops_its_refusal() {
        for round in 0..20 {
            let refusals = Refusals::new();
            let (creds_tx, sources) = reporting_credentials(&refusals);
            let (settings_tx, sources) = with_watched_settings(sources);
            let standing = sources.standing.clone();
            let connector = FakeConnector::scripted(refused_into_the_park());
            let (_hub, _cmd_tx) = spawn_hub(connector, sources);
            tokio::time::sleep(Duration::from_hours(1)).await;
            let key = KeyIdentity::of(&test_credentials());
            assert_eq!(standing.get(), CredentialStanding::Rejected, "parked");

            creds_tx.send(Some(test_credentials())).unwrap();
            settings_tx.send(None).unwrap();
            tokio::time::sleep(Duration::from_mins(1)).await;
            assert_eq!(
                standing.get(),
                CredentialStanding::Accepted,
                "round {round}: given again"
            );
            assert_eq!(refusals.refused_at(&key), None, "round {round}: dropped");
        }
    }

    /// Clearing the source while the hub is disabled stands the key
    /// rejected at once, the source having no key to give, though the hub
    /// stays disabled.
    #[tokio::test(start_paused = true)]
    async fn credentials_cleared_mid_wait_stand_rejected() {
        // Disabled.
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let (settings_tx, sources) = with_watched_settings(sources);
        let standing = sources.standing.clone();
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::idle())]);
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(standing.get(), CredentialStanding::Accepted, "connected");
        settings_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        creds_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_mins(1)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "disabled: the source has no key to give"
        );
    }

    /// As `credentials_cleared_mid_wait_stand_rejected`, during a backoff
    /// after a transient stream failure.
    #[tokio::test(start_paused = true)]
    async fn credentials_cleared_mid_backoff_stand_rejected() {
        // Transient backoff (static_sources: 1 s initial).
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let standing = sources.standing.clone();
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::failing_after(
            Duration::from_millis(100),
        ))]);
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_millis(200)).await;
        creds_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "backing off: the source has no key to give"
        );
    }

    /// A key refused on the link, given again during the backoff after the
    /// link then fails for another reason: judged at once, accepted with
    /// its refusal dropped, while the backoff still runs to its end.
    #[tokio::test(start_paused = true)]
    async fn same_key_resent_during_a_transient_backoff_is_judged_at_once() {
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let key = KeyIdentity::of(&test_credentials());
        let standing = sources.standing.clone();
        let connector = FakeConnector::scripted(vec![
            Ok(FakeUpstream {
                refuse_add: Some(Refused(StreamFailure::Unauthenticated)),
                fails_after: Some(Duration::from_millis(100)),
                ..FakeUpstream::default()
            }),
            Ok(FakeUpstream::idle()),
        ]);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, _rx) = mpsc::channel(8);
        let err = fake_handle(cmd_tx.clone(), sink)
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect_err("the subscribe is refused");
        assert!(matches!(err, SubscribeError::Unauthenticated { .. }));
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "backing off");
        assert_eq!(standing.get(), CredentialStanding::Rejected, "refused");
        assert!(refusals.refused_at(&key).is_some(), "recorded");

        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(standing.get(), CredentialStanding::Accepted, "given again");
        assert_eq!(refusals.refused_at(&key), None, "its refusal dropped");
        assert_eq!(connects.load(Ordering::SeqCst), 1, "still backing off");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the backoff ran out");
        assert_eq!(standing.get(), CredentialStanding::Accepted, "connected");
    }

    /// A key other than [`test_credentials`].
    fn other_credentials() -> AlpacaCredentials {
        AlpacaCredentials {
            key_id: "other-key".to_string(),
            secret: datamancer_provider::Secret::new("other-secret".to_string()),
        }
    }

    /// `n` connects refused as a rejected or busy credential, the refusal
    /// the hub retries before it parks.
    fn refused_connects(n: u32) -> Vec<std::result::Result<FakeUpstream, Refused>> {
        (0..n)
            .map(|_| Err(Refused(StreamFailure::RejectedOrBusy)))
            .collect()
    }

    /// The connects that run a watched key into its park: the connect and
    /// every retry of it refused.
    fn refused_into_the_park() -> Vec<std::result::Result<FakeUpstream, Refused>> {
        refused_connects(CONNECT_REFUSALS_BEFORE_PARK + 1)
    }

    /// When, after a refused connect, its last retry comes on the ladder of
    /// [`static_sources`], which has no jitter and stays under its maximum.
    fn last_retry_at() -> Duration {
        Duration::from_millis(last_retry_at_ms())
    }

    /// [`last_retry_at`], in milliseconds.
    fn last_retry_at_ms() -> u64 {
        let initial = u64::try_from(static_sources().reconnect.initial().as_millis()).unwrap();
        (0..CONNECT_REFUSALS_BEFORE_PARK)
            .map(|rung| initial << rung)
            .sum()
    }

    /// Long enough for the retries of a refused connect to run out into
    /// the park.
    fn retries_run_out() -> Duration {
        last_retry_at() + Duration::from_secs(1)
    }

    /// A connect refused as a rejected or busy credential from a watched
    /// source is retried after a backoff, [`CONNECT_REFUSALS_BEFORE_PARK`]
    /// times, before the hub parks: the routes hear each refusal and a
    /// subscribe meanwhile is told the hub retries. The first refusal
    /// already rejects the key and is recorded for the source's owner, and a
    /// rotation after the park connects again.
    #[tokio::test(start_paused = true)]
    async fn a_refused_connect_backs_off_twice_then_parks() {
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let standing = sources.standing.clone();
        let mut script = refused_into_the_park();
        script.push(Ok(FakeUpstream::idle()));
        let connector = FakeConnector::scripted(script);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let subscribe = || {
            let (sink, _rx) = mpsc::channel(8);
            fake_handle(cmd_tx.clone(), sink).subscribe(parsed("AAPL"), StreamedKind::Trades)
        };
        let key = KeyIdentity::of(&test_credentials());

        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1);
        let first = refusals
            .refused_at(&key)
            .expect("the first refusal is recorded, ahead of its retries");
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "the first refusal rejects the key"
        );
        let refused = subscribe().await;
        assert!(
            matches!(
                refused,
                Err(SubscribeError::Unauthenticated { ref message, .. })
                    if message == "credentials rejected; retrying after a backoff"
            ),
            "{refused:?}"
        );
        tokio::time::sleep(Duration::from_millis(last_retry_at_ms() - 20)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the first retry");
        assert!(
            refusals.refused_at(&key).is_some_and(|at| at >= first),
            "the retried refusal is recorded too"
        );
        assert_eq!(standing.get(), CredentialStanding::Rejected);

        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            3,
            "parked after the second retry"
        );
        assert!(
            refusals.refused_at(&key).is_some(),
            "the refusal stays recorded at the park"
        );
        let refused = subscribe().await;
        assert!(
            matches!(
                refused,
                Err(SubscribeError::Unauthenticated { ref message, .. })
                    if message == "waiting for new credentials after auth rejection"
            ),
            "{refused:?}"
        );
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            4,
            "a rotation connects again"
        );
    }

    /// A connect refused as a clear rejection of a watched key parks at
    /// once, with no retry, and records the refusal; a rotation then
    /// connects again.
    #[tokio::test(start_paused = true)]
    async fn a_clearly_rejected_connect_parks_without_retrying() {
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let connector = FakeConnector::scripted(vec![
            Err(Refused(StreamFailure::Unauthenticated)),
            Ok(FakeUpstream::idle()),
        ]);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "parked, not retried");
        assert!(
            refusals
                .refused_at(&KeyIdentity::of(&test_credentials()))
                .is_some(),
            "the park records the refusal"
        );
        let (sink, _rx) = mpsc::channel(8);
        let refused = fake_handle(cmd_tx.clone(), sink)
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await;
        assert!(
            matches!(
                refused,
                Err(SubscribeError::Unauthenticated { ref message, .. })
                    if message == "waiting for new credentials after auth rejection"
            ),
            "{refused:?}"
        );
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            2,
            "a rotation connects again"
        );
    }

    /// A new key starts the retries of a refused connect over: the old key
    /// refused and retried once, then another key refused, retried
    /// [`CONNECT_REFUSALS_BEFORE_PARK`] times, and parked. Each key's
    /// refusal is recorded against that key.
    #[tokio::test(start_paused = true)]
    async fn a_new_key_starts_the_connect_retries_over() {
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let connector = FakeConnector::scripted(refused_connects(5));
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the old key, twice");

        creds_tx.send(Some(other_credentials())).unwrap();
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            5,
            "the new key, retried twice, then parked"
        );
        assert!(
            refusals
                .refused_at(&KeyIdentity::of(&other_credentials()))
                .is_some(),
            "the new key's refusals are recorded"
        );
        assert!(
            refusals
                .refused_at(&KeyIdentity::of(&test_credentials()))
                .is_some(),
            "the old key's refusals are recorded, though it never reached a park"
        );
    }

    /// Under the default policy, whose ladder starts under a second, each
    /// retry of a connect refused as a rejected or busy key waits at least a
    /// second,
    /// time for a socket another connection holds the key on to close.
    #[tokio::test(start_paused = true)]
    async fn a_refused_connect_waits_at_least_a_second_before_each_retry() {
        let (_creds_tx, sources) = watched_credentials();
        let sources = HubSources {
            reconnect: ReconnectPolicy::default(),
            ..sources
        };
        let connector = FakeConnector::scripted(refused_into_the_park());
        let times = connector.connect_times();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;

        let times = times.lock().expect("connect times poisoned").clone();
        assert_eq!(times.len(), refused_into_the_park().len(), "{times:?}");
        for pair in times.windows(2) {
            let wait = pair[1] - pair[0];
            assert!(wait >= Duration::from_secs(1), "a retry after {wait:?}");
        }
    }

    /// A connect that fails for any other reason waits its ladder's rung,
    /// under a second at the default policy's first.
    #[tokio::test(start_paused = true)]
    async fn a_transient_connect_failure_waits_the_ladders_rung() {
        let (_creds_tx, sources) = watched_credentials();
        let sources = HubSources {
            reconnect: ReconnectPolicy::default(),
            ..sources
        };
        let connector = FakeConnector::scripted(vec![Err(Refused(StreamFailure::Transient))]);
        let times = connector.connect_times();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_secs(1)).await;

        let times = times.lock().expect("connect times poisoned").clone();
        assert_eq!(times.len(), 2, "retried within the first rung: {times:?}");
        assert!(times[1] - times[0] <= Duration::from_millis(500));
    }

    /// A key refused on the link (a session's subscribe refused
    /// as a rejected credential) and then given again, the same key, while
    /// the hub is connected: per `HubSources::standing` ("accepted once the
    /// source gives a key, new or the same one again") and `KeyCycle::read`
    /// ("`changed` says whether the source delivered a value since the last
    /// read, however the hub came to hear of it") the resend accepts it and
    /// forgets its refusal. The connect that follows never answers, so no
    /// connect accepts it either.
    #[tokio::test(start_paused = true)]
    async fn same_key_given_again_while_connected_after_refused_on_link_is_accepted() {
        let refusals = Refusals::new();
        let (creds_tx, sources) = reporting_credentials(&refusals);
        let key = KeyIdentity::of(&test_credentials());
        let standing = sources.standing.clone();
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::refusing_adds(Refused(
            StreamFailure::Unauthenticated,
        )))]);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, _rx) = mpsc::channel(8);
        let err = fake_handle(cmd_tx.clone(), sink)
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect_err("the subscribe is refused");
        assert!(matches!(err, SubscribeError::Unauthenticated { .. }));
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "refused on the link"
        );
        assert!(refusals.refused_at(&key).is_some(), "recorded");

        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the resend reconnects");
        assert_eq!(
            standing.get(),
            CredentialStanding::Accepted,
            "the same key given again while connected still reads rejected"
        );
        assert_eq!(
            refusals.refused_at(&key),
            None,
            "the same key given again still reads refused"
        );
    }

    /// A new key provisioned while the hub sleeps out the backoff before a
    /// retry of a refused connect is a new key: the provider reports it
    /// accepted at once, not once the backoff ends.
    #[tokio::test(start_paused = true)]
    async fn a_new_key_during_a_retry_backoff_is_accepted() {
        let (creds_tx, sources) = watched_credentials();
        let sources = HubSources {
            reconnect: ReconnectPolicy::default()
                .with_initial(Duration::from_secs(20))
                .with_max(Duration::from_secs(30))
                .with_jitter(false),
            ..sources
        };
        let standing = sources.standing.clone();
        let mut script = refused_connects(1);
        script.push(Ok(FakeUpstream::idle()));
        let connector = FakeConnector::scripted(script);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "the first connect refused"
        );

        creds_tx.send(Some(other_credentials())).unwrap();
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Accepted,
            "a new key held for 5 s still reads rejected (connects so far: {})",
            connects.load(Ordering::SeqCst)
        );
    }

    /// A source with no key stands rejected; a key it gives where it had
    /// none no longer does, before any session asks for anything.
    #[tokio::test(start_paused = true)]
    async fn a_new_key_does_not_stand_rejected() {
        let (creds_tx, keys) = watch::channel(None);
        let sources = HubSources {
            credentials: CredentialsSource::watch(keys),
            ..static_sources()
        };
        let standing = sources.standing.clone();
        assert_eq!(
            standing.get(),
            CredentialStanding::Untracked,
            "the hub has not run"
        );
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::idle())]);
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "no key to connect with"
        );

        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Accepted,
            "the first key"
        );
    }

    /// A rotation to the key already connected with reconnects, and a
    /// refusal of that connect, though retried, stands rejected.
    #[tokio::test(start_paused = true)]
    async fn a_rotation_to_the_same_key_refused_stands_rejected() {
        let (creds_tx, sources) = watched_credentials();
        let standing = sources.standing.clone();
        let mut script = vec![Ok(FakeUpstream::idle())];
        script.extend(refused_connects(1));
        let connector = FakeConnector::scripted(script);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Accepted,
            "the key connected"
        );

        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            2,
            "the rotation reconnects"
        );
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "the refusal stands"
        );
    }

    /// A connect that succeeds with a key the source gave clears its
    /// rejection, the key refused before included, whether or not any
    /// route hears the connect.
    #[tokio::test(start_paused = true)]
    async fn a_connect_that_succeeds_clears_the_rejection() {
        let (_creds_tx, sources) = watched_credentials();
        let standing = sources.standing.clone();
        let mut script = refused_connects(1);
        script.push(Ok(FakeUpstream::idle()));
        let connector = FakeConnector::scripted(script);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "the first connect refused"
        );

        tokio::time::sleep(retries_run_out()).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the retry connected");
        assert_eq!(
            standing.get(),
            CredentialStanding::Accepted,
            "the connect cleared it"
        );
    }

    /// Credentials cleared and then given again, the same key, no longer
    /// stand rejected: a source emptied and filled again is a new
    /// provisioning, so a rejection of that key recorded before it no
    /// longer stands. The clear itself leaves no key, which stands
    /// rejected.
    #[tokio::test(start_paused = true)]
    async fn the_same_key_given_again_after_a_clear_does_not_stand_rejected() {
        let (creds_tx, sources) = watched_credentials();
        let standing = sources.standing.clone();
        let connector = FakeConnector::scripted(refused_into_the_park());
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        let parked = connects.load(Ordering::SeqCst);
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "parked on the refusal"
        );

        creds_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "no key after the clear"
        );
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            parked + 1,
            "the key given again connects"
        );
        assert_eq!(
            standing.get(),
            CredentialStanding::Accepted,
            "the key given again is not rejected"
        );
    }

    /// The same key given again while the hub is parked on its refusal no
    /// longer stands rejected: once its other connection has closed, the
    /// key it held is no longer refused.
    #[tokio::test(start_paused = true)]
    async fn the_same_key_given_again_while_parked_does_not_stand_rejected() {
        let (creds_tx, sources) = watched_credentials();
        let standing = sources.standing.clone();
        let mut script = refused_into_the_park();
        script.push(Ok(FakeUpstream::idle()));
        let connector = FakeConnector::scripted(script);
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "parked on the refusal"
        );

        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            standing.get(),
            CredentialStanding::Accepted,
            "the key given again"
        );
    }

    /// A key the source delivers again, the same one, starts the retries of
    /// a refused connect over: once its other connection has closed, the
    /// key it held is no longer refused, so the refusal after the resend
    /// backs off rather than parking at once.
    #[tokio::test(start_paused = true)]
    async fn a_resent_key_starts_the_connect_retries_over() {
        let (creds_tx, sources) = watched_credentials();
        let mut script = refused_connects(CONNECT_REFUSALS_BEFORE_PARK + 2);
        script.push(Ok(FakeUpstream::idle()));
        let connector = FakeConnector::scripted(script);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            3,
            "parked after the second retry"
        );

        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 4, "the resend connects");
        let (sink, _rx) = mpsc::channel(8);
        let refused = fake_handle(cmd_tx.clone(), sink)
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await;
        assert!(
            matches!(
                refused,
                Err(SubscribeError::Unauthenticated { ref message, .. })
                    if message == "credentials rejected; retrying after a backoff"
            ),
            "the refusal after the resend backs off: {refused:?}"
        );
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            5,
            "the retry after the resend connected"
        );
    }

    /// A mid-stream rejection of the credentials parks the hub: it does not
    /// reconnect on its own, however long it waits, until they rotate.
    #[tokio::test(start_paused = true)]
    async fn a_mid_stream_auth_rejection_parks_until_credentials_rotate() {
        let (creds_tx, sources) = watched_credentials();
        let connector = FakeConnector::scripted(vec![
            Ok(FakeUpstream::failing_with(Refused(
                StreamFailure::Unauthenticated,
            ))),
            Ok(FakeUpstream::idle()),
        ]);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            1,
            "a parked hub does not reconnect on its own"
        );
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            2,
            "a rotation reconnects it"
        );
    }

    /// A connect refused as unauthenticated with credentials that cannot
    /// rotate does not park: the routes hear an unauthenticated disconnect,
    /// and the hub connects again once its backoff elapses.
    #[tokio::test(start_paused = true)]
    async fn an_unauthenticated_connect_with_unwatched_credentials_backs_off() {
        // A watched settings source, so a settings change can force the
        // reconnect after the route is in place.
        let (settings_tx, sources) = with_watched_settings(static_sources());
        assert!(matches!(sources.credentials, CredentialsSource::Env));
        let connector = FakeConnector::scripted(vec![
            Ok(FakeUpstream::idle()),
            Err(Refused(StreamFailure::Unauthenticated)),
        ]);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, mut rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes on the first connection");

        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the hub reconnected");
        assert_eq!(
            disconnect_causes(&mut rx),
            [DisconnectCause::Error, DisconnectCause::Unauthenticated],
            "the settings change, then the refused connect"
        );

        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            2,
            "the hub waits out its backoff"
        );
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            3,
            "the hub retries after its backoff instead of parking"
        );
    }

    /// A re-subscribe after a reconnect that the server refuses as a rejected
    /// credential is one: the routes hear an unauthenticated disconnect and,
    /// the credentials being watched, the hub parks until they rotate, as it
    /// does when the connect or the stream fails that way.
    #[tokio::test(start_paused = true)]
    async fn a_re_subscribe_refused_as_unauthenticated_parks_until_credentials_rotate() {
        let (_hub, mut hub) = ConnectedHub::with_later_connects(vec![
            Ok(FakeUpstream::refusing_adds(Refused(
                StreamFailure::Unauthenticated,
            ))),
            Ok(FakeUpstream::idle()),
        ])
        .await;
        hub.rotate_credentials().await;
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(hub.connects(), 2, "parked: no reconnect on its own");
        assert_eq!(
            disconnect_causes(&mut hub.rx),
            [DisconnectCause::Error, DisconnectCause::Unauthenticated],
            "the rotation, then the refused re-subscribe"
        );
        assert!(
            matches!(
                hub.another_subscribe().await,
                Err(SubscribeError::Unauthenticated { ref message, .. })
                    if message == "waiting for new credentials after auth rejection"
            ),
            "the park refuses the subscribe, not the upstream"
        );
        hub.rotate_credentials().await;
        assert_eq!(hub.connects(), 3, "a rotation reconnects it");
    }

    /// With credentials that cannot rotate, a re-subscribe refused as a
    /// rejected credential backs off like any other failure: the connects
    /// climb the backoff ladder instead of retrying at the initial delay
    /// forever, since a connect that succeeds only to have its re-subscribe
    /// refused has not succeeded.
    #[tokio::test(start_paused = true)]
    async fn a_re_subscribe_refused_as_unauthenticated_climbs_the_backoff_ladder() {
        let (settings_tx, sources) = with_watched_settings(static_sources());
        assert!(matches!(sources.credentials, CredentialsSource::Env));
        let mut connects = vec![Ok(FakeUpstream::idle())];
        connects.extend((0..60).map(|_| {
            Ok(FakeUpstream::refusing_adds(Refused(
                StreamFailure::Unauthenticated,
            )))
        }));
        let connector = FakeConnector::scripted(connects);
        let count = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, _rx) = mpsc::channel(1024);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes on the first connection");

        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(Duration::from_mins(2)).await;
        // The ladder 1, 2, 4, 8, 16, 30, 30 s puts the reconnects at 0, 1, 3,
        // 7, 15, 31, 61 and 91 s: eight of them, nine connects with the
        // first; retrying at the initial delay would make sixty.
        assert_eq!(
            count.load(Ordering::SeqCst),
            9,
            "the backoff climbs its ladder"
        );
    }

    /// A re-subscribe refused for a transient reason leaves the stream up but
    /// has not subscribed it: a stream that then drops has not succeeded
    /// either, so the connects climb the backoff ladder rather than retry at
    /// the initial delay forever.
    #[tokio::test(start_paused = true)]
    async fn a_transient_re_subscribe_refusal_does_not_reset_the_backoff() {
        let (settings_tx, sources) = with_watched_settings(static_sources());
        let mut connects = vec![Ok(FakeUpstream::idle())];
        connects.extend((0..120).map(|_| {
            Ok(FakeUpstream {
                events: VecDeque::from([Err(Refused(StreamFailure::Transient))]),
                ..FakeUpstream::refusing_adds(Refused(StreamFailure::Transient))
            })
        }));
        let connector = FakeConnector::scripted(connects);
        let count = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, _rx) = mpsc::channel(2048);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes on the first connection");

        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(Duration::from_mins(2)).await;
        assert_eq!(
            count.load(Ordering::SeqCst),
            9,
            "the backoff climbs its ladder"
        );
    }

    /// A session's subscribe applies the whole aggregate set, so one that
    /// succeeds on a fresh connection whose own re-subscribe was refused has
    /// the set applied after all; once the link has then held for the
    /// policy's maximum, the backoff ladder starts over.
    #[tokio::test(start_paused = true)]
    async fn an_applied_set_resets_the_ladder_once_the_link_has_held() {
        let (_hub, mut hub) = ConnectedHub::with_later_connects(vec![
            Err(Refused(StreamFailure::Transient)),
            Err(Refused(StreamFailure::Transient)),
            Ok(FakeUpstream {
                refuse_first_add: Some(Refused(StreamFailure::Transient)),
                ..FakeUpstream::idle()
            }),
            Err(Refused(StreamFailure::Transient)),
            Ok(FakeUpstream::idle()),
        ])
        .await;
        // Two failed connects climb the ladder to four seconds; the third
        // connects but has its re-subscribe refused, so the ladder stays.
        hub.change_settings().await;
        tokio::time::sleep(Duration::from_millis(3_100)).await;
        assert_eq!(hub.connects(), 4, "connected with the re-subscribe refused");
        control_kinds(&mut hub.rx);
        hub.another_subscribe()
            .await
            .expect("the subscribe applies the set");

        // The link holds past the policy's thirty-second maximum, so the
        // next failed connect sleeps the initial second, not four.
        tokio::time::sleep(Duration::from_secs(31)).await;
        hub.change_settings().await;
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert_eq!(
            hub.connects(),
            6,
            "the ladder started over once the link held"
        );
    }

    /// A link that applies the set and then drops before it has held has
    /// not succeeded: the waits before each reconnect climb the ladder to
    /// the maximum instead of starting over at every connect.
    #[tokio::test(start_paused = true)]
    async fn a_link_that_drops_before_it_holds_keeps_climbing_the_ladder() {
        let connector = FakeConnector::scripted(
            (0..7)
                .map(|_| Ok(FakeUpstream::failing_after(Duration::from_secs(5))))
                .collect(),
        );
        let times = connector.connect_times();
        let (_hub, cmd_tx) = spawn_hub(connector, static_sources());
        let (sink, _rx) = mpsc::channel(1024);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes on the first connection");

        tokio::time::sleep(Duration::from_mins(3)).await;
        let times = times.lock().expect("connect times poisoned").clone();
        // The waits after each of the seven scripted links; the connect
        // after the script runs out hangs until the call bound.
        let waits: Vec<u128> = times
            .windows(2)
            .take(7)
            .map(|pair| {
                pair[1]
                    .duration_since(pair[0])
                    .as_millis()
                    .saturating_sub(5_000)
            })
            .collect();
        assert_eq!(
            waits,
            [1_000, 2_000, 4_000, 8_000, 16_000, 30_000, 30_000],
            "each wait after a drop climbs the ladder"
        );
    }

    /// A link that stays up the policy's maximum has held: when it then
    /// fails, the ladder has started over at the initial wait.
    #[tokio::test(start_paused = true)]
    async fn a_link_that_held_starts_the_ladder_over() {
        let connector = FakeConnector::scripted(vec![
            Err(Refused(StreamFailure::Transient)),
            Err(Refused(StreamFailure::Transient)),
            Ok(FakeUpstream::failing_after(Duration::from_secs(31))),
            Ok(FakeUpstream::idle()),
        ]);
        let times = connector.connect_times();
        let (_hub, _cmd_tx) = spawn_hub(connector, static_sources());

        tokio::time::sleep(Duration::from_mins(1)).await;
        let times = times.lock().expect("connect times poisoned").clone();
        // Connects at 0, 1 and 3 s climb the ladder to four seconds; the
        // third lives 31 s, so the fourth comes one second after it fails.
        assert_eq!(times.len(), 4, "{times:?}");
        assert_eq!(
            times[3].duration_since(times[2]),
            Duration::from_secs(32),
            "the wait after a link that held is the initial one"
        );
    }

    /// A zero initial backoff still waits the floor, so a refused connect
    /// is not retried in a hot loop.
    #[tokio::test(start_paused = true)]
    async fn a_zero_initial_backoff_waits_the_floor() {
        let sources = HubSources {
            reconnect: ReconnectPolicy::default()
                .with_initial(Duration::ZERO)
                .with_max(Duration::from_secs(30))
                .with_jitter(false),
            ..static_sources()
        };
        let connector = FakeConnector::scripted(vec![Err(Refused(StreamFailure::Transient))]);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);

        tokio::time::sleep(Duration::from_millis(99)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            1,
            "no retry inside the floor"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the retry at the floor");
    }

    /// With jitter, as with none, a zero initial backoff never waits under
    /// the floor.
    #[test]
    fn a_jittered_wait_is_never_under_the_floor() {
        let ladder = Ladder::new(
            &ReconnectPolicy::default()
                .with_initial(Duration::ZERO)
                .with_max(Duration::from_secs(30)),
        );
        for _ in 0..1_000 {
            let delay = ladder.delay();
            assert!(
                delay >= Duration::from_millis(100),
                "a jittered wait of {delay:?} is under the floor"
            );
        }
    }

    /// The ladder holds a link as steady after the policy's own threshold,
    /// the maximum unless set.
    #[test]
    fn a_link_holds_after_the_policys_threshold() {
        let policy = ReconnectPolicy::default()
            .with_initial(Duration::from_secs(1))
            .with_max(Duration::from_secs(30));
        assert_eq!(Ladder::new(&policy).steady_after, Duration::from_secs(30));
        let policy = policy.with_steady_after(Duration::from_secs(5));
        assert_eq!(Ladder::new(&policy).steady_after, Duration::from_secs(5));
    }

    /// The maximum is the caller's promise: one below the initial backoff
    /// caps every wait, the first included.
    #[tokio::test(start_paused = true)]
    async fn a_maximum_below_the_initial_caps_every_wait() {
        let sources = HubSources {
            reconnect: ReconnectPolicy::default()
                .with_initial(Duration::from_secs(5))
                .with_max(Duration::from_secs(1))
                .with_jitter(false),
            ..static_sources()
        };
        let connector = FakeConnector::scripted(vec![Err(Refused(StreamFailure::Transient))]);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);

        tokio::time::sleep(Duration::from_millis(999)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            1,
            "no retry before the cap"
        );
        tokio::time::sleep(Duration::from_millis(2)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the retry at the cap");
    }

    /// A policy built with `Duration::MAX` as its maximum (and so its
    /// initial wait clamped there) is accepted by `new`, whose doc promises
    /// only a floor and a cap; the hub must still back off rather than panic
    /// on `Instant + wait`.
    #[tokio::test(start_paused = true)]
    async fn a_huge_maximum_backs_off_without_panicking() {
        let sources = HubSources {
            reconnect: ReconnectPolicy::default()
                .with_initial(Duration::MAX)
                .with_max(Duration::MAX)
                .with_jitter(false),
            ..static_sources()
        };
        let connector = FakeConnector::scripted(vec![Err(Refused(StreamFailure::Transient))]);
        let connects = connector.connect_count();
        let (hub, _cmd_tx) = spawn_hub(connector, sources);

        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "connected once");
        assert!(
            !hub.is_finished(),
            "the hub task ended (panicked) backing off: {:?}",
            if hub.is_finished() {
                Some(hub.await)
            } else {
                None
            }
        );
    }

    /// A re-subscribe refused for any other reason is each route's failed
    /// subscribe and leaves the stream up: a reconnect would only be refused
    /// again.
    #[tokio::test(start_paused = true)]
    async fn a_re_subscribe_refused_otherwise_leaves_the_stream_up() {
        let (_hub, mut hub) = ConnectedHub::with_later_connects(vec![Ok(
            FakeUpstream::refusing_adds(Refused(StreamFailure::Transient)),
        )])
        .await;
        hub.change_settings().await;
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(hub.connects(), 2, "no reconnect");
        let Err(SubscribeError::Provider { message, .. }) = hub.another_subscribe().await else {
            panic!("a connected hub answers a refused subscribe as a provider error");
        };
        assert!(
            message.starts_with("add_subscriptions:"),
            "the subscribe reached the upstream, which refused it: {message}"
        );
        let kinds = control_kinds(&mut hub.rx);
        assert!(
            matches!(
                kinds.as_slice(),
                [
                    ProviderEvent::Disconnected { cause: DisconnectCause::Error, .. },
                    ProviderEvent::Connected,
                    ProviderEvent::SubscribeFailed { message },
                ] if message.starts_with("re-subscribe failed:")
            ),
            "{kinds:?}"
        );
    }

    /// A re-subscribe refused for a reason other than a rejected credential
    /// is retried on the backoff schedule while the link stays up: once the
    /// venue accepts the set, each failed route is told it is active and its
    /// data flows, with no session subscribing again.
    #[tokio::test(start_paused = true)]
    async fn a_refused_re_subscribe_is_retried_while_the_link_is_up() {
        let (reporting, reports) = FakeUpstream::reporting();
        let second = FakeUpstream {
            refuse_first_add: Some(Refused(StreamFailure::Transient)),
            ..reporting
        };
        let adds = second.add_count();
        let (_hub, mut hub) = ConnectedHub::with_later_connects(vec![Ok(second)]).await;
        hub.change_settings().await;
        let kinds = control_kinds(&mut hub.rx);
        assert!(
            matches!(
                kinds.as_slice(),
                [
                    ProviderEvent::Disconnected { .. },
                    ProviderEvent::Connected,
                    ProviderEvent::SubscribeFailed { .. },
                ]
            ),
            "{kinds:?}"
        );

        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(hub.connects(), 2, "the link stayed up");
        assert_eq!(adds.load(Ordering::SeqCst), 2, "retried once, applied");
        let kinds = control_kinds(&mut hub.rx);
        assert_eq!(kinds, [ProviderEvent::Subscription { active: true }]);
        reports.send(UpstreamEvent::Data(trade_of("AAPL"))).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            matches!(
                hub.rx.try_recv(),
                Ok(ProviderEvent::Data(ProviderData::Trade(t))) if t.instrument == aapl()
            ),
            "the route's data flows"
        );
    }

    /// A retry of the set refused as a rejected credential ends the link and
    /// parks until the credentials rotate, as a re-subscribe refused so on
    /// the connect does.
    #[tokio::test(start_paused = true)]
    async fn a_retry_refused_as_unauthenticated_parks_until_credentials_rotate() {
        let second = FakeUpstream {
            refuse_first_add: Some(Refused(StreamFailure::Transient)),
            ..FakeUpstream::refusing_adds(Refused(StreamFailure::Unauthenticated))
        };
        let (_hub, mut hub) =
            ConnectedHub::with_later_connects(vec![Ok(second), Ok(FakeUpstream::idle())]).await;
        hub.change_settings().await;
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(hub.connects(), 2, "parked, not reconnecting");
        assert_eq!(
            disconnect_causes(&mut hub.rx),
            [DisconnectCause::Error, DisconnectCause::Unauthenticated]
        );
        hub.rotate_credentials().await;
        assert_eq!(hub.connects(), 3, "a rotation reconnects it");
    }

    /// A hub parked on rejected credentials still hears a disable: the routes
    /// get a disabled disconnect, a subscribe answers disabled, and a
    /// re-enable connects again.
    #[tokio::test(start_paused = true)]
    async fn a_parked_hub_notices_a_disable() {
        let mut later = refused_into_the_park();
        later.push(Ok(FakeUpstream::idle()));
        let (_hub, mut hub) = ConnectedHub::with_later_connects(later).await;
        hub.rotate_credentials().await;
        tokio::time::sleep(retries_run_out()).await;
        assert_eq!(hub.connects(), 4);
        assert_eq!(
            disconnect_causes(&mut hub.rx),
            [
                DisconnectCause::Error,
                DisconnectCause::Unauthenticated,
                DisconnectCause::Unauthenticated,
                DisconnectCause::Unauthenticated,
            ],
            "the rotation, then the refused connect and its two retries"
        );

        hub.settings_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            disconnect_causes(&mut hub.rx),
            [DisconnectCause::Disabled],
            "the disable reaches the routes of a parked hub"
        );
        assert!(
            matches!(
                hub.another_subscribe().await,
                Err(SubscribeError::ProviderDisabled)
            ),
            "a subscribe answers disabled, not rejected credentials"
        );
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(hub.connects(), 4, "disabled: no connect");

        hub.change_settings().await;
        assert_eq!(hub.connects(), 5, "re-enabled: connects again");
    }

    /// Watched credentials whose sender is gone can never rotate, so a
    /// rejection with them backs off and retries like one with static
    /// credentials, rather than parking for a rotation that cannot come.
    #[tokio::test(start_paused = true)]
    async fn a_rejection_with_the_credentials_sender_gone_backs_off() {
        let (creds_tx, sources) = watched_credentials();
        drop(creds_tx);
        let connector = FakeConnector::scripted(vec![
            Err(Refused(StreamFailure::Unauthenticated)),
            Ok(FakeUpstream::idle()),
        ]);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            2,
            "no rotation can come: the hub backed off and retried"
        );
        let (sink, _rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("the retry connected");
    }

    /// A disable undone while the connection is still closing is a gap the
    /// routes hear about: the first connection's end is told before the
    /// second's start, whatever the settings say by the time the next cycle
    /// reads them.
    #[tokio::test(start_paused = true)]
    async fn a_disable_undone_during_shut_down_still_tells_the_routes_of_the_gap() {
        let (settings_tx, sources) = with_watched_settings(static_sources());
        let first = FakeUpstream {
            shut_down: ShutDown::Yields,
            ..FakeUpstream::idle()
        };
        let connector = FakeConnector::scripted(vec![Ok(first), Ok(FakeUpstream::idle())]);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, mut rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes on the first connection");
        control_kinds(&mut rx);

        settings_tx.send(None).unwrap();
        // The hub takes its settings arm and is inside the shut-down when
        // the re-enable lands.
        tokio::task::yield_now().await;
        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the hub reconnected");
        let kinds = control_kinds(&mut rx);
        assert!(
            matches!(
                kinds.as_slice(),
                [
                    ProviderEvent::Disconnected {
                        cause: DisconnectCause::Disabled,
                        ..
                    },
                    ProviderEvent::Connected,
                    ProviderEvent::Subscription { active: true },
                ]
            ),
            "the first connection's end is told before the second's start: {kinds:?}"
        );
    }

    /// Watched credentials whose sender goes away while the connect is in
    /// flight can rotate no more either: the rejection that follows backs
    /// off and retries, rather than parking for a rotation that cannot come.
    #[tokio::test(start_paused = true)]
    async fn a_rejection_with_the_sender_gone_mid_connect_backs_off() {
        let (creds_tx, sources) = watched_credentials();
        let connector = FakeConnector {
            yields_in_connect: true,
            ..FakeConnector::scripted(vec![
                Err(Refused(StreamFailure::Unauthenticated)),
                Ok(FakeUpstream::idle()),
            ])
        };
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        // The hub has read its sources and is inside the connect.
        tokio::task::yield_now().await;
        assert_eq!(connects.load(Ordering::SeqCst), 1);
        drop(creds_tx);
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            2,
            "no rotation can come: the hub backed off and retried"
        );
        let (sink, _rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("the retry connected");
    }

    /// Watched credentials whose sender goes away while the hub is parked on
    /// their rejection can rotate no more: the park gives way to a backoff
    /// and a retry, as when the sender was gone before the rejection.
    #[tokio::test(start_paused = true)]
    async fn a_park_on_rejected_credentials_backs_off_once_the_sender_goes() {
        let (creds_tx, sources) = watched_credentials();
        let mut script = refused_into_the_park();
        script.push(Ok(FakeUpstream::idle()));
        let connector = FakeConnector::scripted(script);
        let connects = connector.connect_count();
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            3,
            "parked on the rejected credentials"
        );
        drop(creds_tx);
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            4,
            "no rotation can come: the hub backed off and retried"
        );
        let (sink, _rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("the retry connected");
    }

    /// Watched credentials whose sender goes away while the hub waits for
    /// their first value can never arrive: the park goes on, rather than
    /// giving way to a backoff as a rejected pair does.
    #[tokio::test(start_paused = true)]
    async fn a_park_on_missing_credentials_goes_on_once_the_sender_goes() {
        let (creds_tx, creds_rx) = watch::channel(None);
        let sources = HubSources {
            credentials: CredentialsSource::watch(creds_rx),
            ..static_sources()
        };
        let (_hub, cmd_tx) = spawn_hub(FakeConnector::never_connects(), sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        drop(creds_tx);
        // Inside the first backoff a hub that had given way would answer as
        // reconnecting.
        tokio::time::sleep(Duration::from_millis(10)).await;
        let (sink, _rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let refused = handle.subscribe(parsed("AAPL"), StreamedKind::Trades).await;
        assert!(
            matches!(
                refused,
                Err(SubscribeError::Unauthenticated { ref message, .. }) if message == "waiting for credentials"
            ),
            "{refused:?}"
        );
    }

    /// Watched credentials that arrive while the hub waits for their first
    /// value end the park: the hub connects with them at once.
    #[tokio::test(start_paused = true)]
    async fn a_park_on_missing_credentials_ends_when_they_arrive() {
        let (creds_tx, creds_rx) = watch::channel(None);
        let sources = HubSources {
            credentials: CredentialsSource::watch(creds_rx),
            ..static_sources()
        };
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::idle())]);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 0, "parked: no connect");
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "provisioned: connects");
    }

    /// A rotation that lands during a backoff after a transient failure
    /// does not cut the sleep short: the next connect comes when the backoff
    /// is over.
    #[tokio::test(start_paused = true)]
    async fn a_rotation_during_a_backoff_does_not_end_it() {
        let (creds_tx, sources) = watched_credentials();
        let connector = FakeConnector::scripted(vec![
            Err(Refused(StreamFailure::Transient)),
            Ok(FakeUpstream::idle()),
        ]);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "backing off");
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "still backing off");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the backoff ran out");
    }

    /// A rotation that landed before its sender went away is a rotation the
    /// hub has: a rejection that would park reconnects with it at once,
    /// rather than sleeping a backoff for a pair it already holds.
    #[tokio::test(start_paused = true)]
    async fn a_rotation_landed_before_the_sender_went_is_used_at_once() {
        let (creds_tx, sources) = watched_credentials();
        let mut script = refused_into_the_park();
        script.push(Ok(FakeUpstream::idle()));
        let connector = FakeConnector {
            yields_in_connect: true,
            ..FakeConnector::scripted(script)
        };
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        // The hub has read its sources and is inside the last retry.
        tokio::time::sleep(Duration::from_millis(last_retry_at_ms() - 1)).await;
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert_eq!(connects.load(Ordering::SeqCst), 3);
        creds_tx.send(Some(test_credentials())).unwrap();
        drop(creds_tx);
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            4,
            "the rotation that already landed is used at once"
        );
    }

    /// A disable that lands in the same poll as a credentials rotation still
    /// reaches the routes: whichever wake the parked hub takes, the routes
    /// hear the disabled disconnect once before the hub parks disabled.
    #[tokio::test(start_paused = true)]
    async fn a_disable_landing_with_a_rotation_reaches_the_routes() {
        // The parked hub's select! picks a ready arm at random, so the race
        // is run several times; one silent disable fails the test.
        for _ in 0..20 {
            let mut later = refused_into_the_park();
            later.push(Ok(FakeUpstream::idle()));
            let (_hub, mut hub) = ConnectedHub::with_later_connects(later).await;
            hub.rotate_credentials().await;
            tokio::time::sleep(retries_run_out()).await;
            assert_eq!(hub.connects(), 4, "parked on the rejected credentials");
            control_kinds(&mut hub.rx);

            hub.creds_tx.send(Some(test_credentials())).unwrap();
            hub.settings_tx.send(None).unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(
                matches!(
                    hub.another_subscribe().await,
                    Err(SubscribeError::ProviderDisabled)
                ),
                "the hub parked disabled"
            );
            assert_eq!(
                disconnect_causes(&mut hub.rx),
                [DisconnectCause::Disabled],
                "the disable reached the routes, once"
            );
        }
    }

    /// A disable that lands while the hub backs off reaches the routes too,
    /// and ends the backoff: the next cycle parks disabled, where a subscribe
    /// answers disabled, and a re-enable connects again.
    #[tokio::test(start_paused = true)]
    async fn a_backing_off_hub_notices_a_disable() {
        let (_hub, mut hub) = ConnectedHub::with_later_connects(vec![
            Err(Refused(StreamFailure::Transient)),
            Ok(FakeUpstream::idle()),
        ])
        .await;
        hub.change_settings().await;
        assert_eq!(hub.connects(), 2, "the reconnect failed; backing off");
        control_kinds(&mut hub.rx);

        hub.settings_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            disconnect_causes(&mut hub.rx),
            [DisconnectCause::Disabled],
            "the disable reaches the routes of a backing-off hub"
        );
        assert!(
            matches!(
                hub.another_subscribe().await,
                Err(SubscribeError::ProviderDisabled)
            ),
            "a subscribe answers disabled, not reconnecting"
        );
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(hub.connects(), 2, "disabled: no connect");

        hub.change_settings().await;
        assert_eq!(hub.connects(), 3, "re-enabled: connects again");
    }

    /// A session that closes while the hub backs off takes its pair with it:
    /// the route is dropped and told, the next connect does not subscribe the
    /// pair for nobody, and the backoff runs out as it would have.
    #[tokio::test(start_paused = true)]
    async fn a_close_during_backoff_drops_the_pair_and_keeps_the_backoff() {
        let third = FakeUpstream::idle();
        let adds = third.add_count();
        let (_hub, mut hub) = ConnectedHub::with_later_connects(vec![
            Err(Refused(StreamFailure::Transient)),
            Ok(third),
        ])
        .await;
        hub.change_settings().await;
        assert_eq!(hub.connects(), 2, "the reconnect failed; backing off");
        control_kinds(&mut hub.rx);

        let ConnectedHub {
            subscription,
            mut rx,
            connects,
            ..
        } = hub;
        // Well into the one-second backoff, so a sleep the command cut short
        // or restarted would end outside the window checked below.
        tokio::time::sleep(Duration::from_millis(600)).await;
        assert_eq!(
            subscription.close().await,
            CloseOutcome::Released,
            "a close while backing off is applied"
        );
        assert!(
            matches!(
                control_kinds(&mut rx).as_slice(),
                [ProviderEvent::Subscription { active: false }]
            ),
            "the route is told its subscription ended"
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            2,
            "the command did not cut the backoff short"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            3,
            "the backoff ran out when it would have"
        );
        assert_eq!(
            adds.load(Ordering::SeqCst),
            0,
            "nothing left to re-subscribe"
        );
    }

    /// A session that closes while the hub is parked takes its pair with it
    /// too, so the connect after a rotation subscribes nothing for it.
    #[tokio::test(start_paused = true)]
    async fn a_close_during_a_park_drops_the_pair() {
        let third = FakeUpstream::idle();
        let adds = third.add_count();
        let mut later = refused_into_the_park();
        later.push(Ok(third));
        let (_hub, hub) = ConnectedHub::with_later_connects(later).await;
        hub.rotate_credentials().await;
        tokio::time::sleep(retries_run_out()).await;
        assert_eq!(hub.connects(), 4, "the reconnect was refused; parked");

        let ConnectedHub {
            subscription,
            mut rx,
            creds_tx,
            connects,
            ..
        } = hub;
        control_kinds(&mut rx);
        assert_eq!(
            subscription.close().await,
            CloseOutcome::Released,
            "a close while parked is applied"
        );
        assert!(
            matches!(
                control_kinds(&mut rx).as_slice(),
                [ProviderEvent::Subscription { active: false }]
            ),
            "the route is told its subscription ended"
        );
        creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            5,
            "a rotation reconnects it"
        );
        assert_eq!(
            adds.load(Ordering::SeqCst),
            0,
            "nothing left to re-subscribe"
        );
    }

    /// An unsubscribe the upstream refuses is told as the same notice,
    /// whatever the failure's class: a refused release is no rejection of
    /// the key.
    #[test]
    fn a_refused_unsubscribe_is_one_notice_of_any_class() {
        for class in [
            StreamFailure::Transient,
            StreamFailure::RejectedOrBusy,
            StreamFailure::Unauthenticated,
        ] {
            let refused = close_refused::<FakeConnector>(&Refused(class));
            assert!(
                matches!(
                    &refused,
                    ProviderEvent::Error { message }
                        if message.starts_with("remove_subscriptions: ")
                ),
                "{class:?}: {refused:?}"
            );
        }
    }

    /// A session that closes while the connected upstream refuses its
    /// unsubscribe hears its close succeed, and still leaves the set
    /// once its sink is gone: the next connect subscribes nothing for it.
    #[tokio::test(start_paused = true)]
    async fn a_closed_session_whose_unsubscribe_was_refused_leaves_the_set() {
        let next = FakeUpstream::idle();
        let adds = next.add_count();
        let (_hub, hub) = ConnectedHub::on(
            FakeUpstream {
                refuse_remove: Some(Refused(StreamFailure::Transient)),
                ..FakeUpstream::idle()
            },
            vec![Ok(next)],
        )
        .await;
        let ConnectedHub {
            subscription,
            rx,
            settings_tx,
            connects,
            ..
        } = hub;
        assert_eq!(subscription.close().await, CloseOutcome::Released);
        drop(rx);

        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the hub reconnected");
        assert_eq!(
            adds.load(Ordering::SeqCst),
            0,
            "nobody listens, so nothing is subscribed"
        );
    }

    /// A close the venue refuses succeeds and ends its route at once: the
    /// session hears the refusal as a notice, then its subscription end and
    /// nothing after it, and the pair leaves the
    /// venue on the hub's retries while the link is up, with no later
    /// command or reconnect to prompt it, though the session still listens.
    #[tokio::test(start_paused = true)]
    async fn a_refused_close_ends_the_route_and_leaves_on_the_retry() {
        let first = FakeUpstream {
            refuse_first_remove: Some(Refused(StreamFailure::Transient)),
            refuse_second_remove: Some(Refused(StreamFailure::Transient)),
            ..FakeUpstream::idle()
        };
        let removes = Arc::clone(&first.removes);
        let (_hub, hub) = ConnectedHub::on(first, vec![]).await;
        let ConnectedHub {
            subscription,
            mut rx,
            cmd_tx: _cmd_tx,
            settings_tx: _settings_tx,
            creds_tx: _creds_tx,
            connects,
        } = hub;
        assert_eq!(subscription.close().await, CloseOutcome::Released);
        let told = control_kinds(&mut rx);
        assert!(
            matches!(
                told.as_slice(),
                [
                    ProviderEvent::Error { message },
                    ProviderEvent::Subscription { active: false },
                ] if message.starts_with("remove_subscriptions: ")
            ),
            "the session heard the notice, then its subscription end at once: {told:?}"
        );
        assert_eq!(removes.load(Ordering::SeqCst), 1, "the close's removal");

        tokio::time::sleep(Duration::from_millis(1_010)).await;
        assert_eq!(removes.load(Ordering::SeqCst), 2, "the first retry");
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(removes.load(Ordering::SeqCst), 3, "the second retry");
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(removes.load(Ordering::SeqCst), 3, "the pair left the venue");
        assert_eq!(connects.load(Ordering::SeqCst), 1, "no reconnect");
        assert!(control_kinds(&mut rx).is_empty(), "nothing after the end");
    }

    /// The notice of a refused close reaches the provider's other sessions
    /// too, since the session closing may no longer read its sink.
    #[tokio::test(start_paused = true)]
    async fn a_refused_close_is_told_to_the_other_routes() {
        let (_hub, hub) = ConnectedHub::on(
            FakeUpstream {
                refuse_remove: Some(Refused(StreamFailure::Transient)),
                ..FakeUpstream::idle()
            },
            vec![],
        )
        .await;
        let ConnectedHub {
            subscription,
            rx: _rx,
            cmd_tx,
            settings_tx: _settings_tx,
            creds_tx: _creds_tx,
            ..
        } = hub;
        let (sink, mut other) = mpsc::channel(8);
        let _other = fake_handle(cmd_tx, sink)
            .subscribe(parsed("MSFT"), StreamedKind::Trades)
            .await
            .expect("subscribes on the connection");
        control_kinds(&mut other);
        assert_eq!(subscription.close().await, CloseOutcome::Released);
        let told = control_kinds(&mut other);
        assert!(
            matches!(
                told.as_slice(),
                [ProviderEvent::Error { message }] if message.starts_with("remove_subscriptions: ")
            ),
            "{told:?}"
        );
    }

    /// A close the venue refuses, from a session whose stream lives on, is
    /// not applied again on the next connect: its route has ended.
    #[tokio::test(start_paused = true)]
    async fn a_refused_close_is_not_applied_on_the_next_connect() {
        let next = FakeUpstream::idle();
        let adds = next.add_count();
        let (_hub, hub) = ConnectedHub::on(
            FakeUpstream {
                refuse_remove: Some(Refused(StreamFailure::Transient)),
                ..FakeUpstream::idle()
            },
            vec![Ok(next)],
        )
        .await;
        let ConnectedHub {
            subscription,
            rx: _rx,
            cmd_tx: _cmd_tx,
            settings_tx,
            connects,
            ..
        } = hub;
        assert_eq!(subscription.close().await, CloseOutcome::Released);
        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the hub reconnected");
        assert_eq!(adds.load(Ordering::SeqCst), 0, "nothing to subscribe");
    }

    /// A close the connected upstream refuses leaves the pair's release with
    /// the hub: its retry removes the pair upstream on the backoff schedule,
    /// not at the session's going, with no other command or reconnect to
    /// prompt it, and the retries stop once the pair has left.
    #[tokio::test(start_paused = true)]
    async fn a_refused_close_leaves_on_the_retry_after_its_session_goes() {
        let first = FakeUpstream {
            refuse_first_remove: Some(Refused(StreamFailure::Transient)),
            ..FakeUpstream::idle()
        };
        let removes = Arc::clone(&first.removes);
        let (_hub, hub) = ConnectedHub::on(first, vec![]).await;
        let ConnectedHub {
            subscription,
            rx,
            cmd_tx: _cmd_tx,
            settings_tx: _settings_tx,
            creds_tx: _creds_tx,
            connects,
        } = hub;
        assert_eq!(subscription.close().await, CloseOutcome::Released);
        assert_eq!(removes.load(Ordering::SeqCst), 1, "the close's removal");
        drop(rx);

        // Short of the hub's first retry, a second after the refusal.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            removes.load(Ordering::SeqCst),
            1,
            "the session's going prompts no removal: its route had ended"
        );
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "no reconnect");
        assert_eq!(
            removes.load(Ordering::SeqCst),
            2,
            "the hub's first retry removed the pair, and the retries stopped"
        );
    }

    /// Every pair the hub asked `removals` to remove, in order.
    fn removed_pairs(removals: &std::sync::Mutex<Vec<PairSet>>) -> Vec<(Instrument, EventKind)> {
        removals
            .lock()
            .expect("removals poisoned")
            .iter()
            .flat_map(|removal| removal.0.iter().cloned())
            .collect()
    }

    /// A session whose release never reached the hub, as when its command
    /// channel was full with no runtime to send the release from, still
    /// leaves the venue: once its sink's receiver is gone, the hub removes
    /// the pair upstream, with no command or reconnect to prompt it.
    #[tokio::test(start_paused = true)]
    async fn a_session_whose_release_was_lost_leaves_the_venue_once_it_goes() {
        let first = FakeUpstream::idle();
        let removals = Arc::clone(&first.removals);
        let (_hub, hub) = ConnectedHub::on(first, vec![]).await;
        let ConnectedHub {
            subscription,
            rx,
            cmd_tx: _cmd_tx,
            settings_tx: _settings_tx,
            creds_tx: _creds_tx,
            connects,
        } = hub;
        // The release is lost: the guard goes and nothing reaches the hub.
        subscription.release.disarm();
        drop(rx);

        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "no reconnect");
        assert_eq!(
            removed_pairs(&removals),
            [(aapl(), EventKind::Trade)],
            "the hub removed the pair once its session went"
        );
    }

    /// A removal the venue refuses of a gone session's pair is tried again
    /// on the backoff schedule while nothing else happens on the
    /// connection, so the pair does not stay subscribed upstream for the
    /// life of the connection once the session's sink receiver is gone.
    #[tokio::test(start_paused = true)]
    async fn a_refused_removal_is_tried_again_on_a_quiet_connection() {
        let first = FakeUpstream {
            refuse_first_remove: Some(Refused(StreamFailure::Transient)),
            ..FakeUpstream::idle()
        };
        let removes = Arc::clone(&first.removes);
        let (_hub, hub) = ConnectedHub::on(first, vec![]).await;
        let ConnectedHub {
            subscription,
            rx,
            cmd_tx: _cmd_tx,
            settings_tx: _settings_tx,
            creds_tx: _creds_tx,
            connects,
        } = hub;
        subscription.release.disarm();
        drop(rx);

        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "no reconnect");
        assert!(
            removes.load(Ordering::SeqCst) >= 2,
            "the refused removal was tried again: {} remove call(s) in an hour",
            removes.load(Ordering::SeqCst)
        );
    }

    /// A refused close whose first retry is refused too has the pair leave
    /// the venue on the next retry, with nothing else happening on the
    /// connection, and the retries stop.
    #[tokio::test(start_paused = true)]
    async fn a_refused_close_whose_removal_is_refused_leaves_on_retry() {
        let first = FakeUpstream {
            refuse_first_remove: Some(Refused(StreamFailure::Transient)),
            refuse_second_remove: Some(Refused(StreamFailure::Transient)),
            ..FakeUpstream::idle()
        };
        let removals = Arc::clone(&first.removals);
        let (_hub, hub) = ConnectedHub::on(first, vec![]).await;
        let ConnectedHub {
            subscription,
            rx,
            cmd_tx: _cmd_tx,
            settings_tx: _settings_tx,
            creds_tx: _creds_tx,
            connects,
        } = hub;
        assert_eq!(subscription.close().await, CloseOutcome::Released);
        drop(rx);

        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 1, "no reconnect");
        assert_eq!(
            removed_pairs(&removals),
            vec![(aapl(), EventKind::Trade); 3],
            "the close, the refused first retry, the second retry"
        );
    }

    /// A refused removal climbs the backoff ladder while the hub retries
    /// it; once the pair has left the venue with another session's close on
    /// a link that has held, the ladder starts over, so the next failure
    /// waits the initial rung rather than the rung the retries climbed to.
    #[tokio::test(start_paused = true)]
    async fn a_close_that_ends_the_retries_starts_the_ladder_over() {
        let refusing = Arc::new(AtomicBool::new(true));
        let first = FakeUpstream {
            refuses_removes_while: Some(Arc::clone(&refusing)),
            fails_after: Some(Duration::from_secs(100)),
            ..FakeUpstream::idle()
        };
        let start = Instant::now();
        let (_hub, hub) = ConnectedHub::on(first, vec![Ok(FakeUpstream::idle())]).await;
        let ConnectedHub {
            subscription,
            rx: _rx,
            cmd_tx,
            settings_tx: _settings_tx,
            creds_tx: _creds_tx,
            connects,
        } = hub;
        let (sink, _spy_rx) = mpsc::channel(8);
        let spy = fake_handle(cmd_tx.clone(), sink)
            .subscribe(parsed("SPY"), StreamedKind::Trades)
            .await
            .expect("SPY subscribes");
        assert_eq!(subscription.close().await, CloseOutcome::Released);

        // Retried at 1, 3, 7, 15 and 31 s, the ladder climbing to its
        // maximum, past the link's having held at 30 s.
        tokio::time::sleep_until(start + Duration::from_secs(40)).await;
        refusing.store(false, Ordering::SeqCst);
        assert_eq!(
            spy.close().await,
            CloseOutcome::Released,
            "the close takes both pairs"
        );

        // The stream fails at 100 s; the reconnect waits the initial rung.
        tokio::time::sleep_until(start + Duration::from_millis(101_500)).await;
        assert_eq!(
            connects.load(Ordering::SeqCst),
            2,
            "the reconnect waited the initial rung"
        );
    }

    /// A session that goes, its release lost, while the hub retries a set
    /// the venue refused has its pair removed upstream, not dropped from the
    /// retried set unremoved: a refused add may still have applied it.
    #[tokio::test(start_paused = true)]
    async fn a_session_gone_while_its_set_is_retried_leaves_the_venue() {
        let second = FakeUpstream {
            refuse_first_add: Some(Refused(StreamFailure::Transient)),
            ..FakeUpstream::idle()
        };
        let removals = Arc::clone(&second.removals);
        let adds = second.add_count();
        let (_hub, hub) = ConnectedHub::with_later_connects(vec![Ok(second)]).await;
        let (sink, spy_rx) = mpsc::channel(8);
        let spy = fake_handle(hub.cmd_tx.clone(), sink)
            .subscribe(parsed("SPY"), StreamedKind::Trades)
            .await
            .expect("SPY subscribes on the first connection");
        // The re-subscribe of AAPL and SPY is refused, though the venue
        // applied it all the same.
        hub.change_settings().await;
        assert_eq!(adds.load(Ordering::SeqCst), 1, "the refused re-subscribe");
        // SPY's session goes, its release lost.
        spy.release.disarm();
        drop(spy_rx);

        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(hub.connects(), 2, "the link stayed up");
        assert_eq!(adds.load(Ordering::SeqCst), 2, "retried once, applied");
        assert_eq!(
            removed_pairs(&removals),
            [(instrument("SPY"), EventKind::Trade)],
            "SPY left the venue, AAPL stayed"
        );
    }

    /// A hub that panics closes the sinks of its sessions, so each one sees
    /// its stream end instead of going silent while it reads as connected.
    #[tokio::test(start_paused = true)]
    async fn a_panicked_hub_ends_its_sessions_streams() {
        let (settings_tx, sources) = with_watched_settings(static_sources());
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream {
            shut_down: ShutDown::Panics,
            ..FakeUpstream::idle()
        })]);
        let (hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, mut rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes on the first connection");

        settings_tx.send(Some(())).unwrap();
        assert!(hub.await.expect_err("the hub panicked").is_panic());
        let ended = tokio::time::timeout(Duration::from_secs(1), async {
            while rx.recv().await.is_some() {}
        })
        .await;
        assert!(ended.is_ok(), "the session's stream ended");
        drop(subscription);
    }

    /// A hub that panicked has closed every handle it had: a subscription
    /// answers its close with `AlreadyClosed`, as the `LiveSubscription::close`
    /// contract says, and a handle not yet subscribed is refused as a fault
    /// of the provider, as `LiveHandle::subscribe`'s contract says.
    #[tokio::test(start_paused = true)]
    async fn after_the_hub_panicked_a_close_is_closed_and_a_subscribe_a_provider_fault() {
        let (settings_tx, sources) = with_watched_settings(static_sources());
        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream {
            shut_down: ShutDown::Panics,
            ..FakeUpstream::idle()
        })]);
        let (hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, _rx) = mpsc::channel(8);
        let routed = fake_handle(cmd_tx.clone(), sink)
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes on the first connection");
        let (idle_sink, _idle_rx) = mpsc::channel(8);
        let idle = fake_handle(cmd_tx, idle_sink);

        settings_tx.send(Some(())).unwrap();
        assert!(hub.await.expect_err("the hub panicked").is_panic());
        assert_eq!(routed.close().await, CloseOutcome::AlreadyClosed);
        let idle = idle.subscribe(parsed("SPY"), StreamedKind::Trades).await;
        assert!(
            matches!(idle, Err(SubscribeError::Provider { .. })),
            "{idle:?}"
        );
    }

    /// Credentials cleared while connected end the connection as
    /// unauthenticated, once, and the park that follows says why.
    #[tokio::test(start_paused = true)]
    async fn clearing_the_credentials_while_connected_is_unauthenticated() {
        let (_hub, mut hub) = ConnectedHub::with_later_connects(vec![]).await;
        hub.creds_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            disconnect_causes(&mut hub.rx),
            [DisconnectCause::Unauthenticated]
        );
        assert_eq!(hub.connects(), 1, "parked until credentials arrive");
        assert!(matches!(
            hub.another_subscribe().await,
            Err(SubscribeError::Unauthenticated { ref message, .. }) if message == "waiting for credentials"
        ));
    }

    /// Credentials cleared and provisioned again while the connection shuts
    /// down still show the routes the gap: they hear the disconnect before
    /// the reconnect.
    #[tokio::test(start_paused = true)]
    async fn credentials_cleared_and_restored_during_shut_down_still_show_the_gap() {
        let (_hub, mut hub) = ConnectedHub::on(
            FakeUpstream {
                shut_down: ShutDown::Yields,
                ..FakeUpstream::idle()
            },
            vec![Ok(FakeUpstream::idle())],
        )
        .await;
        hub.creds_tx.send(None).unwrap();
        tokio::task::yield_now().await; // the hub takes the clear and shuts down
        hub.creds_tx.send(Some(test_credentials())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(hub.connects(), 2, "the hub reconnected with the new pair");
        assert_eq!(
            disconnect_causes(&mut hub.rx),
            [DisconnectCause::Unauthenticated],
            "the routes heard the gap"
        );
    }

    /// A subscribe from a session whose stream is already gone subscribes
    /// nothing upstream and is answered as a fault of the provider, never
    /// `Ok` for a pair no add carried.
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_whose_sink_is_closed_sends_nothing_upstream() {
        let first = FakeUpstream::idle();
        let adds = first.add_count();
        let (_hub, cmd_tx) = spawn_hub(FakeConnector::scripted(vec![Ok(first)]), static_sources());
        let (sink, rx) = mpsc::channel(8);
        drop(rx);
        let handle = fake_handle(cmd_tx, sink);
        assert!(matches!(
            handle.subscribe(parsed("AAPL"), StreamedKind::Trades).await,
            Err(SubscribeError::Provider { .. })
        ));
        assert_eq!(adds.load(Ordering::SeqCst), 0, "no add for nobody");
    }

    /// A session closing after a successor took its pair, its close not
    /// having arrived before, removes nothing of the successor's: the route
    /// is the successor's, and so is the pair the next connect applies.
    #[tokio::test(start_paused = true)]
    async fn a_predecessors_late_close_leaves_its_successors_route() {
        let next = FakeUpstream::idle();
        let adds = next.add_count();
        let (_hub, hub) = ConnectedHub::with_later_connects(vec![Ok(next)]).await;
        let ConnectedHub {
            subscription: predecessor,
            cmd_tx,
            settings_tx,
            connects,
            ..
        } = hub;
        let (sink, mut rx) = mpsc::channel(8);
        let successor = fake_handle(cmd_tx, sink);
        let _subscription = successor
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("the successor takes the pair");
        control_kinds(&mut rx);

        settings_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            predecessor.close().await,
            CloseOutcome::Released,
            "the close releases"
        );
        assert_eq!(
            disconnect_causes(&mut rx),
            [DisconnectCause::Disabled],
            "the successor hears the disable and nothing of the close"
        );
        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 2, "the hub reconnected");
        assert_eq!(
            adds.load(Ordering::SeqCst),
            1,
            "the successor's pair is applied"
        );
    }

    /// A backoff near the top of `u64` stops at the policy's maximum
    /// instead of overflowing when it doubles.
    #[tokio::test(start_paused = true)]
    async fn a_backoff_near_the_top_of_u64_does_not_overflow() {
        let sources = HubSources {
            reconnect: ReconnectPolicy::default()
                .with_initial(Duration::from_millis(u64::MAX / 2 + 1))
                .with_max(Duration::from_millis(u64::MAX))
                .with_jitter(false),
            ..static_sources()
        };
        let (hub, _cmd_tx) = spawn_hub(
            FakeConnector::scripted(vec![Err(Refused(StreamFailure::Transient))]),
            sources,
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(!hub.is_finished(), "the hub is sleeping out its backoff");
    }

    /// A spawn that panics while the slot is locked (here: outside a tokio
    /// runtime) poisons the lock but leaves the state consistent, so the
    /// slot still serves: the next `ensure` inside a runtime spawns the hub.
    #[test]
    fn a_panicking_spawn_does_not_poison_the_slot() {
        use std::panic::{AssertUnwindSafe, catch_unwind};
        let (slot, spawned) = recorded_hub_slot(FakeConnector::never_connects(), static_sources());
        let outside = catch_unwind(AssertUnwindSafe(|| slot.ensure()));
        assert!(outside.is_err(), "a spawn outside a runtime panics");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let cmd_tx = slot.ensure();
            assert!(!cmd_tx.is_closed());
            assert_eq!(spawned.count(), 1);
        });
    }

    /// A hub whose task has ended, here by a panic inside its connector, is
    /// not handed out again: the next `ensure` spawns a fresh hub, so a slot
    /// is either idle or holds a hub that takes commands.
    #[tokio::test]
    async fn a_dead_hub_is_respawned_by_the_next_ensure() {
        let (slot, spawned) = recorded_hub_slot(FakeConnector::panicking_once(), static_sources());
        let dead = slot.ensure();
        while !dead.is_closed() {
            tokio::task::yield_now().await;
        }
        let live = slot.ensure();
        assert!(!live.same_channel(&dead), "a fresh hub, not the dead one");
        assert!(!live.is_closed());
        assert_eq!(spawned.count(), 2);
    }

    #[test]
    fn an_idle_slot_spawns_once_and_reuses_its_hub() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let (slot, spawned) =
                recorded_hub_slot(FakeConnector::never_connects(), static_sources());
            let a = slot.ensure();
            let b = slot.ensure();
            assert!(a.same_channel(&b), "a running hub is reused");
            assert_eq!(spawned.count(), 1);
        });
    }

    /// Data routes to the one sink owning its pair and nowhere else; a pair
    /// nobody subscribed to is dropped rather than misrouted; a connection
    /// event fans out to every sink, and the link coming up is told to each
    /// once per connection.
    #[tokio::test]
    async fn routing_sends_data_by_pair_and_fans_out_connection_events() {
        let trade = |symbol: &str| UpstreamEvent::Data(trade_of(symbol));
        let mut routes = HashMap::new();
        let (aapl_tx, mut aapl_rx) = mpsc::channel(8);
        let (spy_tx, mut spy_rx) = mpsc::channel(8);
        routes.insert(
            (instrument("AAPL"), EventKind::Trade),
            route((parsed("AAPL"), StreamedKind::Trades), aapl_tx),
        );
        routes.insert(
            (instrument("SPY"), EventKind::Quote),
            route((parsed("SPY"), StreamedKind::Quotes), spy_tx),
        );

        route_event(&mut routes, trade("AAPL"));
        assert!(matches!(
            aapl_rx.try_recv(),
            Ok(ProviderEvent::Data(ProviderData::Trade(t))) if t.instrument.symbol() == "AAPL"
        ));
        assert!(
            spy_rx.try_recv().is_err(),
            "SPY quote sink must not see an AAPL trade"
        );

        // SPY trades have no subscriber (only SPY quotes do): dropped.
        route_event(&mut routes, trade("SPY"));
        assert!(aapl_rx.try_recv().is_err());
        assert!(spy_rx.try_recv().is_err());

        route_event(
            &mut routes,
            UpstreamEvent::VenueError {
                message: "venue".to_string(),
            },
        );
        for rx in [&mut aapl_rx, &mut spy_rx] {
            assert!(
                matches!(rx.try_recv(), Ok(ProviderEvent::Error { message }) if message == "venue")
            );
        }

        tell_connected(&mut routes);
        tell_connected(&mut routes);
        for rx in [&mut aapl_rx, &mut spy_rx] {
            assert!(matches!(rx.try_recv(), Ok(ProviderEvent::Connected)));
            assert!(rx.try_recv().is_err(), "told the link is up once");
        }
    }

    /// The messages of the `Error` events queued on `rx`.
    pub(in crate::providers) fn error_messages(
        rx: &mut mpsc::Receiver<ProviderEvent>,
    ) -> Vec<String> {
        let mut messages = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            match ev {
                ProviderEvent::Error { message } => messages.push(message),
                other => panic!("expected an Error, got {other:?}"),
            }
        }
        messages
    }

    /// A route of `pair` to `sink`, owned by a handle of its own.
    fn route(pair: (AlpacaInstrument, StreamedKind), sink: mpsc::Sender<ProviderEvent>) -> Route {
        Route {
            heard: RouteHeard {
                answer: Answer::Acknowledged,
                ..RouteHeard::default()
            },
            ..Route::new(RouteOwner::next(), pair, sink)
        }
    }

    /// Two routes on distinct pairs, and the receivers of their sinks.
    pub(in crate::providers) fn two_routes() -> (
        Routes,
        mpsc::Receiver<ProviderEvent>,
        mpsc::Receiver<ProviderEvent>,
    ) {
        let (a_tx, a_rx) = mpsc::channel(8);
        let (b_tx, b_rx) = mpsc::channel(8);
        let mut routes = HashMap::new();
        routes.insert(
            (instrument("AAPL"), EventKind::Trade),
            route((parsed("AAPL"), StreamedKind::Trades), a_tx),
        );
        routes.insert(
            (instrument("SPY"), EventKind::Quote),
            route((parsed("SPY"), StreamedKind::Quotes), b_tx),
        );
        (routes, a_rx, b_rx)
    }

    #[test]
    fn data_route_key_matches_pair() {
        let now = Timestamp(1);
        let bar = ProviderData::Bar(ProviderBar {
            instrument: instrument("AAPL"),
            interval: BarInterval::OneDay,
            source_ts: now,
            rx_ts: now,
            open: Price::ZERO,
            high: Price::ZERO,
            low: Price::ZERO,
            close: Price::ZERO,
            volume: Quantity::ZERO,
        });
        assert_eq!(
            data_route_key(&bar),
            (instrument("AAPL"), EventKind::Bar(BarInterval::OneDay))
        );
        assert_eq!(
            data_route_key(&trade_of("SPY")),
            (instrument("SPY"), EventKind::Trade)
        );
    }

    /// A connected hub's route state, served one command at a time.
    struct FakeHub {
        cmd_tx: mpsc::Sender<HubCommand>,
        cmd_rx: mpsc::Receiver<HubCommand>,
        routes: Routes,
        tails: Tails,
        keys: KeyCycle,
        conn: Connection<FakeUpstream>,
    }

    impl FakeHub {
        fn new() -> Self {
            let (cmd_tx, cmd_rx) = mpsc::channel(8);
            Self {
                cmd_tx,
                cmd_rx,
                routes: HashMap::new(),
                tails: Tails::new(),
                keys: KeyCycle::new(KeyStanding::default(), None),
                conn: Connection::new(FakeUpstream::idle(), Duration::from_secs(30)),
            }
        }

        /// A session's handle onto this hub and the receiver of its sink.
        fn handle(&self) -> (SharedLiveHandle, mpsc::Receiver<ProviderEvent>) {
            let (sink, rx) = mpsc::channel(8);
            (fake_handle(self.cmd_tx.clone(), sink), rx)
        }

        async fn serve_one(&mut self) {
            let cmd = self.cmd_rx.recv().await.expect("a command");
            handle_route_command::<FakeConnector>(
                &mut self.routes,
                &mut self.tails,
                &mut self.keys,
                &mut self.conn,
                cmd,
            )
            .await
            .expect("the fake upstream answers every call");
        }
    }

    /// A session whose stream went before its close, its route pruned
    /// meanwhile by another session's subscribe, still has its pair taken
    /// off the live socket when it closes.
    #[tokio::test]
    async fn a_close_after_its_route_was_pruned_still_removes_the_pair() {
        let mut hub = FakeHub::new();
        let (a, a_rx) = hub.handle();
        let (b, _b_rx) = hub.handle();
        let (res, ()) = tokio::join!(
            a.subscribe(parsed("AAPL"), StreamedKind::Trades),
            hub.serve_one()
        );
        let a = res.expect("a subscribes");
        drop(a_rx);
        let (res, ()) = tokio::join!(
            b.subscribe(parsed("SPY"), StreamedKind::Trades),
            hub.serve_one()
        );
        let _b = res.expect("b subscribes, pruning a's route");
        let (res, ()) = tokio::join!(a.close(), hub.serve_one());
        assert_eq!(res, CloseOutcome::Released, "a's close releases");
        let removed = removed_pairs(&hub.conn.upstream.removals);
        assert!(
            removed.contains(&(aapl(), EventKind::Trade)),
            "AAPL trades were removed upstream: {removed:?}"
        );
    }

    /// A close whose pair a successor now routes is answered `Released` and
    /// removes nothing of the successor's, though the reconcile it runs is
    /// refused another pair's removal: the venue holds the pair for the
    /// successor, not for the close.
    #[tokio::test]
    async fn a_close_whose_pair_leaves_in_the_same_reconcile_releases() {
        let symbol = parsed("AAPL");
        let mut hub = FakeHub::new();
        let (predecessor, _predecessor_rx) = hub.handle();
        let (gone, gone_rx) = hub.handle();
        let (successor, _successor_rx) = hub.handle();
        let (res, ()) = tokio::join!(
            predecessor.subscribe(symbol.clone(), StreamedKind::Trades),
            hub.serve_one()
        );
        let predecessor = res.expect("the predecessor subscribes");
        let (res, ()) = tokio::join!(
            gone.subscribe(parsed("SPY"), StreamedKind::Trades),
            hub.serve_one()
        );
        let _gone = res.expect("SPY subscribes");
        drop(gone_rx);
        hub.conn.upstream.refuse_remove = Some(Refused(StreamFailure::Transient));
        let (res, ()) = tokio::join!(
            successor.subscribe(symbol, StreamedKind::Trades),
            hub.serve_one()
        );
        let _successor = res.expect("the successor takes the pair");

        let (res, ()) = tokio::join!(predecessor.close(), hub.serve_one());
        assert_eq!(res, CloseOutcome::Released, "the close releases");
        assert!(
            !removed_pairs(&hub.conn.upstream.removals).contains(&(aapl(), EventKind::Trade)),
            "nothing of the successor's was removed"
        );
        assert_eq!(
            hub.routes.keys().cloned().collect::<Vec<_>>(),
            [(aapl(), EventKind::Trade)],
            "the successor's route stays"
        );
    }

    /// A subscribe at the account's symbol limit, once a gone session's
    /// pair is the one holding the slot, is served: the gone session's pair
    /// leaves the venue before the add needs its room.
    #[tokio::test]
    async fn a_gone_sessions_pair_frees_its_slot_before_the_next_add() {
        let mut hub = FakeHub::new();
        hub.conn.upstream.limit = Some(1);
        let (a, a_rx) = hub.handle();
        let (b, _b_rx) = hub.handle();
        let (res, ()) = tokio::join!(
            a.subscribe(parsed("AAPL"), StreamedKind::Trades),
            hub.serve_one()
        );
        let a = res.expect("a subscribes");
        // a's session goes; its release has not reached the hub.
        drop(a_rx);
        let (res, ()) = tokio::join!(
            b.subscribe(parsed("SPY"), StreamedKind::Trades),
            hub.serve_one()
        );
        assert!(
            res.is_ok(),
            "b's subscribe was refused though a's slot was free: {:?}; venue now holds {:?}",
            res.err(),
            hub.conn.upstream.held
        );
        drop(a);
    }

    /// A subscribe the upstream refuses also clears a route an earlier
    /// session left behind, so nothing re-applies the pair on a reconnect.
    #[tokio::test]
    async fn a_refused_subscribe_clears_a_route_left_behind() {
        let symbol = parsed("AAPL");
        let mut hub = FakeHub::new();
        let (left_behind, _left_rx) = hub.handle();
        let (successor, _successor_rx) = hub.handle();
        let (subscribed, ()) = tokio::join!(
            left_behind.subscribe(symbol.clone(), StreamedKind::Trades),
            hub.serve_one()
        );
        // Held, never closed: a caller breaking the one-subscription rule.
        let _held = subscribed.expect("the first session subscribes");

        hub.conn.upstream.refuse_add = Some(Refused(StreamFailure::Transient));
        let (refused, ()) = tokio::join!(
            successor.subscribe(symbol, StreamedKind::Trades),
            hub.serve_one()
        );
        assert!(refused.is_err(), "the upstream refused the successor");
        assert!(hub.routes.is_empty());
    }

    /// A subscribe that takes over a pair another handle still routes tells
    /// that route its subscription ended before it goes, rather than
    /// dropping it silently.
    #[tokio::test]
    async fn a_route_taken_over_hears_its_subscription_end() {
        let mut hub = FakeHub::new();
        let (left_behind, mut left_rx) = hub.handle();
        let (successor, mut successor_rx) = hub.handle();
        let (res, ()) = tokio::join!(
            left_behind.subscribe(parsed("AAPL"), StreamedKind::Trades),
            hub.serve_one()
        );
        // Held, never closed: a caller breaking the one-subscription rule.
        let _held = res.expect("the first session subscribes");
        control_kinds(&mut left_rx);

        let (res, ()) = tokio::join!(
            successor.subscribe(parsed("AAPL"), StreamedKind::Trades),
            hub.serve_one()
        );
        res.expect("the successor takes the pair");
        assert_eq!(
            control_kinds(&mut left_rx),
            [ProviderEvent::Subscription { active: false }]
        );
        assert!(
            !control_kinds(&mut successor_rx)
                .contains(&ProviderEvent::Subscription { active: false }),
            "the successor's own route is active"
        );
    }

    /// A first subscribe the upstream refuses leaves no route, and no pair to
    /// re-apply on the next connect.
    #[tokio::test]
    async fn a_refused_first_subscribe_leaves_nothing_behind() {
        let symbol = parsed("AAPL");
        let mut hub = FakeHub::new();
        let (session, _rx) = hub.handle();
        hub.conn.upstream.refuse_add = Some(Refused(StreamFailure::Transient));
        let (refused, ()) = tokio::join!(
            session.subscribe(symbol.clone(), StreamedKind::Trades),
            hub.serve_one()
        );
        assert!(refused.is_err(), "the upstream refused the subscribe");
        assert!(hub.routes.is_empty());
    }

    /// A subscribe the upstream rejects as a bad credential is answered as
    /// unauthenticated, like a subscribe to a parked hub.
    #[tokio::test]
    async fn a_subscribe_the_upstream_rejects_as_unauthenticated_says_so() {
        let mut hub = FakeHub::new();
        hub.conn.upstream.refuse_add = Some(Refused(StreamFailure::Unauthenticated));
        let (handle, _rx) = hub.handle();
        let (res, ()) = tokio::join!(
            handle.subscribe(parsed("AAPL"), StreamedKind::Trades),
            hub.serve_one()
        );
        assert!(
            matches!(res, Err(SubscribeError::Unauthenticated { ref message })
                if message.starts_with("add_subscriptions:")),
            "{res:?}"
        );
    }

    /// A subscribe refused as a rejected key on a connected link rejects
    /// the key and records its refusal, both written before the session
    /// hears the refusal; any other refusal leaves the key as it was.
    #[tokio::test]
    async fn a_subscribe_refused_as_a_rejected_key_rejects_the_key() {
        for (failure, standing_after, recorded) in [
            (
                StreamFailure::Unauthenticated,
                CredentialStanding::Rejected,
                true,
            ),
            (
                StreamFailure::Transient,
                CredentialStanding::Accepted,
                false,
            ),
        ] {
            let mut hub = FakeHub::new();
            let standing = KeyStanding::default();
            let refusals = Refusals::new();
            hub.keys = KeyCycle::new(standing.clone(), Some(refusals.clone()));
            hub.keys
                .read(&PresentCredentials::Creds(test_credentials()), true);
            hub.keys.connected();
            assert_eq!(
                standing.get(),
                CredentialStanding::Accepted,
                "connected with a key the source gave"
            );
            hub.conn.upstream.refuse_add = Some(Refused(failure));
            let (handle, _rx) = hub.handle();
            let (res, ()) = tokio::join!(
                async {
                    let res = handle.subscribe(parsed("AAPL"), StreamedKind::Trades).await;
                    let key = KeyIdentity::of(&test_credentials());
                    (
                        res.is_err(),
                        standing.get(),
                        refusals.refused_at(&key).is_some(),
                    )
                },
                hub.serve_one()
            );
            assert_eq!(res, (true, standing_after, recorded), "{failure:?}");
        }
    }

    /// Any other refusal stays a provider error.
    #[tokio::test]
    async fn a_subscribe_the_upstream_refuses_otherwise_is_a_provider_error() {
        let mut hub = FakeHub::new();
        hub.conn.upstream.refuse_add = Some(Refused(StreamFailure::Transient));
        let (handle, _rx) = hub.handle();
        let (res, ()) = tokio::join!(
            handle.subscribe(parsed("AAPL"), StreamedKind::Trades),
            hub.serve_one()
        );
        assert!(matches!(res, Err(SubscribeError::Provider { .. })));
    }

    /// How long a test waits to show that nothing more arrives.
    const QUIET_WAIT: Duration = Duration::from_secs(30);

    /// A trade of `symbol`.
    fn trade_of(symbol: &str) -> ProviderData {
        trade_data_at(symbol, 1)
    }

    /// A trade of `symbol` at source time `ts`.
    fn trade_data_at(symbol: &str, ts: i64) -> ProviderData {
        ProviderData::Trade(ProviderTrade {
            instrument: instrument(symbol),
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(1),
            price: Price::from_f64_round(1.0),
            size: Quantity::from_units(1),
        })
    }

    /// The upstream's trade of `symbol` at source time `ts`.
    fn trade_at(symbol: &str, ts: i64) -> UpstreamEvent {
        UpstreamEvent::Data(trade_data_at(symbol, ts))
    }

    /// The source time of each data event in `events`, and the label of
    /// every other.
    fn by_time(events: Vec<ProviderEvent>) -> Vec<String> {
        events
            .into_iter()
            .map(|ev| match ev {
                ProviderEvent::Data(data) => format!("data {}", data.source_ts().0),
                ProviderEvent::Gap { span } => {
                    format!("gap {}..{}", span.from_source_ts.0, span.to_source_ts.0)
                }
                ProviderEvent::DataState { state } => format!("state {state:?}"),
                ProviderEvent::Error { message } => format!("error {message}"),
                ProviderEvent::Connected => "connected".to_string(),
                ProviderEvent::Disconnected { .. } => "disconnected".to_string(),
                ProviderEvent::Subscription { active } => format!("active {active}"),
                ProviderEvent::SubscribeFailed { message } => format!("failed {message}"),
            })
            .collect()
    }

    /// Everything queued on `rx`, in order.
    fn drain(rx: &mut mpsc::Receiver<ProviderEvent>) -> Vec<ProviderEvent> {
        let mut events = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            events.push(ev);
        }
        events
    }

    /// A route whose sink is full drops its data into a gap, kept where the
    /// loss began and widened by each later loss, and owes its controls, the
    /// newest of each class replacing an older one at the back; once the sink
    /// has room, what it is owed goes in that order, then the next event.
    #[test]
    fn a_full_route_owes_its_controls_and_a_gap_then_catches_up() {
        let (tx, mut rx) = mpsc::channel(2);
        let mut routes = HashMap::new();
        routes.insert(
            (aapl(), EventKind::Trade),
            route((parsed("AAPL"), StreamedKind::Trades), tx),
        );
        let state = |state| state_report("AAPL", EventKind::Trade, state);
        let error = |message: &str| UpstreamEvent::VenueError {
            message: message.to_string(),
        };
        for ev in [
            trade_at("AAPL", 1),
            trade_at("AAPL", 2),
            // The sink is full from here.
            trade_at("AAPL", 5),
            state(MarketDataState::Delayed),
            error("first"),
            trade_at("AAPL", 3),
            state(MarketDataState::Realtime),
        ] {
            route_event(&mut routes, ev);
        }
        assert_eq!(by_time(drain(&mut rx)), ["data 1", "data 2"]);

        route_event(&mut routes, trade_at("AAPL", 9));
        assert_eq!(
            by_time(drain(&mut rx)),
            ["gap 3..6", "error first"],
            "the gap spans both trades lost before the controls; the rest waits"
        );

        route_event(&mut routes, trade_at("AAPL", 10));
        assert_eq!(
            by_time(drain(&mut rx)),
            ["state Realtime", "gap 9..10"],
            "the newest state, then the trade lost after it"
        );

        route_event(&mut routes, trade_at("AAPL", 11));
        assert_eq!(by_time(drain(&mut rx)), ["gap 10..11", "data 11"]);
    }

    /// A full route owes a subscription one answer, the latest: an
    /// acknowledgement replaces an owed subscribe failure, and a failure an
    /// owed acknowledgement, at the back.
    #[test]
    fn a_full_route_owes_its_subscription_only_the_latest_answer() {
        let failed = || ProviderEvent::SubscribeFailed {
            message: "refused".to_string(),
        };
        let active = || ProviderEvent::Subscription { active: true };
        for (first, latest, expected) in [
            (failed(), active(), "active true"),
            (active(), failed(), "failed refused"),
        ] {
            let mut backlog = Backlog::default();
            backlog.keep(first);
            backlog.keep(ProviderEvent::Connected);
            backlog.keep(latest);
            assert_eq!(by_time(backlog.owed()), ["connected", expected]);
        }
    }

    /// A full route owed a disconnect, a connect and a disconnect hears
    /// connect, disconnect, as [`Backlog`] says; one owed a disconnect and
    /// then a connect hears both, so its session still counts the
    /// down-to-up transition among its reconnects.
    #[test]
    fn a_full_route_owed_a_reconnect_hears_its_disconnect() {
        let down = || ProviderEvent::Disconnected {
            reason: "websocket: reset".to_string(),
            cause: DisconnectCause::Error,
        };
        let mut backlog = Backlog::default();
        backlog.keep(down());
        backlog.keep(ProviderEvent::Connected);
        backlog.keep(down());
        assert_eq!(by_time(backlog.owed()), ["connected", "disconnected"]);

        let mut backlog = Backlog::default();
        backlog.keep(down());
        backlog.keep(ProviderEvent::Connected);
        assert_eq!(by_time(backlog.owed()), ["disconnected", "connected"]);
    }

    /// A session on AAPL trades of the hub `cmd_tx` commands, with a sink of
    /// three that holds `connected`, `active` and the trade at 1, the
    /// upstream `reports` having sent the trade at 2 too, which it lost.
    async fn a_full_session(
        cmd_tx: &mpsc::Sender<HubCommand>,
        reports: &mpsc::UnboundedSender<UpstreamEvent>,
    ) -> (HubSubscription, mpsc::Receiver<ProviderEvent>) {
        let (sink, rx) = mpsc::channel(3);
        let subscription = fake_handle(cmd_tx.clone(), sink)
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes");
        reports.send(trade_at("AAPL", 1)).unwrap();
        reports.send(trade_at("AAPL", 2)).unwrap();
        settle().await;
        (subscription, rx)
    }

    /// A disconnect that finds a sink full reaches it once the sink drains,
    /// though the hub then sits parked and the route hears nothing new.
    #[tokio::test(start_paused = true)]
    async fn a_disconnect_owed_to_a_full_route_arrives_while_the_hub_is_parked() {
        let (first, reports) = FakeUpstream::reporting();
        let (_hub, settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (sink, mut rx) = mpsc::channel(3);
        let handle = fake_handle(cmd_tx.clone(), sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes");
        reports
            .send(state_report(
                "AAPL",
                EventKind::Trade,
                MarketDataState::Realtime,
            ))
            .unwrap();
        reports.send(trade_at("AAPL", 1)).unwrap();
        reports.send(trade_at("AAPL", 2)).unwrap();
        settle().await;

        settings_tx.send(None).unwrap();
        settle().await;
        assert_eq!(
            by_time(drain(&mut rx)),
            ["connected", "active true", "state Realtime"]
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(
            by_time(drain(&mut rx)),
            ["gap 1..3", "disconnected", "state Unknown"],
            "the parked hub still delivers what the route is owed"
        );
    }

    /// A route taken over while its sink is full still tells its session,
    /// once the sink drains, of the data it lost and that it ended.
    #[tokio::test(start_paused = true)]
    async fn a_full_route_taken_over_still_hears_its_tail() {
        let (first, reports) = FakeUpstream::reporting();
        let (_hub, _settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (_left_behind, mut rx) = a_full_session(&cmd_tx, &reports).await;
        let (_successor, _successor_rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        assert_eq!(
            by_time(drain(&mut rx)),
            ["connected", "active true", "data 1"]
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(by_time(drain(&mut rx)), ["gap 2..3", "active false"]);
    }

    /// A close of a full route still tells its session, once the sink
    /// drains, of the data it lost and that it ended.
    #[tokio::test(start_paused = true)]
    async fn a_full_route_closed_still_hears_its_tail() {
        let (first, reports) = FakeUpstream::reporting();
        let (_hub, _settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (subscription, mut rx) = a_full_session(&cmd_tx, &reports).await;
        assert_eq!(subscription.close().await, CloseOutcome::Released, "closes");
        assert_eq!(
            by_time(drain(&mut rx)),
            ["connected", "active true", "data 1"]
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(by_time(drain(&mut rx)), ["gap 2..3", "active false"]);
    }

    /// One route whose sink is never read stalls nothing: the hub still
    /// subscribes it, still routes every event of another route, and still
    /// answers either route's close.
    #[tokio::test(start_paused = true)]
    async fn one_full_route_does_not_stall_the_hub() {
        let (first, reports) = FakeUpstream::reporting();
        let (_hub, _settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (stuck_sink, _stuck_rx) = mpsc::channel(1);
        let stuck = fake_handle(cmd_tx.clone(), stuck_sink);
        let stuck = tokio::time::timeout(
            Duration::from_secs(5),
            stuck.subscribe(parsed("AAPL"), StreamedKind::Trades),
        )
        .await
        .expect("a route with a full sink is still subscribed")
        .expect("subscribes");
        let (other, mut other_rx) = subscribed(&cmd_tx, ("SPY", StreamedKind::Trades)).await;
        drain(&mut other_rx);

        for ts in 1..=10 {
            reports.send(trade_at("AAPL", ts)).unwrap();
            reports.send(trade_at("SPY", ts)).unwrap();
        }
        settle().await;
        assert_eq!(
            by_time(drain(&mut other_rx)),
            (1..=10).map(|ts| format!("data {ts}")).collect::<Vec<_>>(),
            "the other route hears every trade"
        );
        let other = tokio::time::timeout(Duration::from_secs(5), other.close())
            .await
            .expect("the hub answers");
        assert_eq!(other, CloseOutcome::Released, "the close releases");
        let stuck = tokio::time::timeout(Duration::from_secs(5), stuck.close())
            .await
            .expect("the hub ends a full route without waiting on it");
        assert_eq!(
            stuck,
            CloseOutcome::Released,
            "the full route's close releases"
        );
    }

    /// The upstream's trade of AAPL.
    fn aapl_trade() -> UpstreamEvent {
        UpstreamEvent::Data(trade_of("AAPL"))
    }

    /// What `rx` holds, in order: an event as a short label, a data state
    /// with its state, a data event as `data`.
    fn labels(rx: &mut mpsc::Receiver<ProviderEvent>) -> Vec<String> {
        let mut labels = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            labels.push(match ev {
                ProviderEvent::DataState { state } => format!("state {state:?}"),
                ProviderEvent::Subscription { active: true } => "active".to_string(),
                ProviderEvent::Connected => "connected".to_string(),
                ProviderEvent::Disconnected { .. } => "disconnected".to_string(),
                ProviderEvent::Data(_) => "data".to_string(),
                other => format!("{other:?}"),
            });
        }
        labels
    }

    /// A hub with watched settings, so a test can force a reconnect, that
    /// connects on `first` and then on `second`: the settings sender and the
    /// hub's command sender.
    fn reconnectable_hub(
        first: FakeUpstream,
        second: FakeUpstream,
    ) -> (
        JoinHandle<()>,
        watch::Sender<Option<()>>,
        mpsc::Sender<HubCommand>,
    ) {
        let (_creds_tx, sources) = watched_credentials();
        let (settings_tx, sources) = with_watched_settings(sources);
        let connector = FakeConnector::scripted(vec![Ok(first), Ok(second)]);
        let (hub, cmd_tx) = spawn_hub(connector, sources);
        (hub, settings_tx, cmd_tx)
    }

    /// The upstream's report that the data of `symbol`'s `kind` is `state`.
    fn state_report(symbol: &str, kind: EventKind, state: MarketDataState) -> UpstreamEvent {
        UpstreamEvent::State {
            pair: (instrument(symbol), kind),
            state,
        }
    }

    /// A session on `pair` of the hub `cmd_tx` commands, subscribed: its
    /// subscription and the receiver of its sink.
    async fn subscribed(
        cmd_tx: &mpsc::Sender<HubCommand>,
        (symbol, kind): (&str, StreamedKind),
    ) -> (HubSubscription, mpsc::Receiver<ProviderEvent>) {
        let (sink, rx) = mpsc::channel(16);
        let subscription = fake_handle(cmd_tx.clone(), sink)
            .subscribe(parsed(symbol), kind)
            .await
            .expect("subscribes");
        (subscription, rx)
    }

    /// Let the hub serve what the test just sent.
    async fn settle() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    /// A state the upstream reports for a subscribed pair reaches that
    /// pair's route once, after its pair went active; the same state
    /// reported again tells it nothing, and a different one is told.
    #[tokio::test(start_paused = true)]
    async fn a_reported_state_reaches_its_pair_once_per_change() {
        let (first, reports) = FakeUpstream::reporting();
        let (_hub, _settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (_handle, mut rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        reports
            .send(state_report(
                "AAPL",
                EventKind::Trade,
                MarketDataState::Delayed,
            ))
            .unwrap();
        settle().await;
        assert_eq!(labels(&mut rx), ["connected", "active", "state Delayed"]);

        reports
            .send(state_report(
                "AAPL",
                EventKind::Trade,
                MarketDataState::Delayed,
            ))
            .unwrap();
        reports.send(aapl_trade()).unwrap();
        settle().await;
        assert_eq!(labels(&mut rx), ["data"], "a repeated state is dropped");

        reports
            .send(state_report(
                "AAPL",
                EventKind::Trade,
                MarketDataState::DelayedFrozen,
            ))
            .unwrap();
        settle().await;
        assert_eq!(labels(&mut rx), ["state DelayedFrozen"]);
    }

    /// A report for a pair nobody subscribed, or for a subscribed
    /// instrument's other kind, reaches no route.
    #[tokio::test(start_paused = true)]
    async fn a_state_for_an_unrouted_pair_reaches_no_route() {
        let (first, reports) = FakeUpstream::reporting();
        let (_hub, _settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (_aapl, mut aapl_rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        let (_spy, mut spy_rx) = subscribed(&cmd_tx, ("SPY", StreamedKind::Quotes)).await;
        control_kinds(&mut aapl_rx);
        control_kinds(&mut spy_rx);
        for report in [
            state_report("SPY", EventKind::Trade, MarketDataState::Delayed),
            state_report("AAPL", EventKind::Quote, MarketDataState::Delayed),
            state_report("MSFT", EventKind::Trade, MarketDataState::Delayed),
        ] {
            reports.send(report).unwrap();
        }
        settle().await;
        assert_eq!(labels(&mut aapl_rx), Vec::<String>::new());
        assert_eq!(labels(&mut spy_rx), Vec::<String>::new());
    }

    /// A new connection forgets what the last one told: the same state
    /// reported on it is told again, once.
    #[tokio::test(start_paused = true)]
    async fn a_reconnect_tells_the_same_state_again_once() {
        let (first, first_reports) = FakeUpstream::reporting();
        let (second, second_reports) = FakeUpstream::reporting();
        let (_hub, settings_tx, cmd_tx) = reconnectable_hub(first, second);
        let (_handle, mut rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        let delayed = || state_report("AAPL", EventKind::Trade, MarketDataState::Delayed);
        first_reports.send(delayed()).unwrap();
        settle().await;
        assert_eq!(labels(&mut rx), ["connected", "active", "state Delayed"]);

        settings_tx.send(Some(())).unwrap();
        settle().await;
        second_reports.send(delayed()).unwrap();
        second_reports.send(delayed()).unwrap();
        settle().await;
        assert_eq!(
            labels(&mut rx),
            [
                "disconnected",
                "state Unknown",
                "connected",
                "active",
                "state Delayed"
            ]
        );
    }

    /// A pair's state ends with its connection, in the pair's own control:
    /// a disconnect tells each pair told a state that it is now unknown,
    /// once, and tells nothing to a pair told none or told `Unknown`.
    #[tokio::test(start_paused = true)]
    async fn a_disconnect_ends_each_told_state_with_unknown() {
        let (first, reports) = FakeUpstream::reporting();
        let (_hub, settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (_told, mut told_rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        let (_untold, mut untold_rx) = subscribed(&cmd_tx, ("SPY", StreamedKind::Trades)).await;
        let (_unknown, mut unknown_rx) = subscribed(&cmd_tx, ("MSFT", StreamedKind::Trades)).await;
        reports
            .send(state_report(
                "AAPL",
                EventKind::Trade,
                MarketDataState::Realtime,
            ))
            .unwrap();
        reports
            .send(state_report(
                "MSFT",
                EventKind::Trade,
                MarketDataState::Unknown,
            ))
            .unwrap();
        settle().await;
        labels(&mut told_rx);
        labels(&mut untold_rx);
        labels(&mut unknown_rx);

        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(QUIET_WAIT).await;
        assert_eq!(
            labels(&mut told_rx),
            ["disconnected", "state Unknown", "connected", "active"]
        );
        assert_eq!(
            labels(&mut untold_rx),
            ["disconnected", "connected", "active"]
        );
        assert_eq!(
            labels(&mut unknown_rx),
            ["disconnected", "connected", "active"]
        );
    }

    /// A pair whose upstream reports no state hears none, on the first
    /// connection or after a reconnect, however long it waits.
    #[tokio::test(start_paused = true)]
    async fn a_pair_whose_upstream_reports_nothing_hears_no_state() {
        let (_hub, settings_tx, cmd_tx) =
            reconnectable_hub(FakeUpstream::idle(), FakeUpstream::idle());
        let (_handle, mut rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        tokio::time::sleep(QUIET_WAIT).await;
        assert_eq!(labels(&mut rx), ["connected", "active"]);

        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(QUIET_WAIT).await;
        assert_eq!(labels(&mut rx), ["disconnected", "connected", "active"]);
    }

    /// Two kinds of one instrument each hear only their own pair's report.
    #[tokio::test(start_paused = true)]
    async fn every_pair_of_an_instrument_hears_only_its_own_state() {
        let (first, reports) = FakeUpstream::reporting();
        let (_hub, _settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (_trades_handle, mut trades) =
            subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        let (_quotes_handle, mut quotes) =
            subscribed(&cmd_tx, ("AAPL", StreamedKind::Quotes)).await;
        control_kinds(&mut trades);
        control_kinds(&mut quotes);
        reports
            .send(state_report(
                "AAPL",
                EventKind::Trade,
                MarketDataState::Delayed,
            ))
            .unwrap();
        reports
            .send(state_report(
                "AAPL",
                EventKind::Quote,
                MarketDataState::Realtime,
            ))
            .unwrap();
        settle().await;
        assert_eq!(labels(&mut trades), ["state Delayed"]);
        assert_eq!(labels(&mut quotes), ["state Realtime"]);
    }

    /// A reconnect that has the set applied again tells every live route its
    /// subscription is active again, once, after the connect.
    #[tokio::test(start_paused = true)]
    async fn a_reconnect_tells_every_route_its_subscription_is_active_again() {
        let (_hub, settings_tx, cmd_tx) =
            reconnectable_hub(FakeUpstream::idle(), FakeUpstream::idle());
        let (_aapl, mut aapl_rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        let (_spy, mut spy_rx) = subscribed(&cmd_tx, ("SPY", StreamedKind::Quotes)).await;
        labels(&mut aapl_rx);
        labels(&mut spy_rx);

        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(QUIET_WAIT).await;
        for rx in [&mut aapl_rx, &mut spy_rx] {
            assert_eq!(labels(rx), ["disconnected", "connected", "active"]);
        }
    }

    /// A reconnect whose re-applied set the upstream refuses tells every
    /// route its subscribe failed; a subscribe that applies the set before
    /// the hub's own retry does tells each of them its subscription is
    /// active, once.
    #[tokio::test(start_paused = true)]
    async fn a_refused_re_apply_fails_each_route_until_a_subscribe_applies_the_set() {
        let second = FakeUpstream {
            refuse_first_add: Some(Refused(StreamFailure::Transient)),
            ..FakeUpstream::idle()
        };
        let (_hub, settings_tx, cmd_tx) = reconnectable_hub(FakeUpstream::idle(), second);
        let (_aapl, mut aapl_rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        let (_spy, mut spy_rx) = subscribed(&cmd_tx, ("SPY", StreamedKind::Quotes)).await;
        labels(&mut aapl_rx);
        labels(&mut spy_rx);

        settings_tx.send(Some(())).unwrap();
        // Inside the one-second backoff the hub's retry waits out.
        tokio::time::sleep(Duration::from_millis(100)).await;
        for rx in [&mut aapl_rx, &mut spy_rx] {
            let events = control_kinds(rx);
            assert!(
                matches!(
                    events.as_slice(),
                    [
                        ProviderEvent::Disconnected { .. },
                        ProviderEvent::Connected,
                        ProviderEvent::SubscribeFailed { message },
                    ] if message.starts_with("re-subscribe failed:")
                ),
                "{events:?}"
            );
        }

        let (_msft, mut msft_rx) = subscribed(&cmd_tx, ("MSFT", StreamedKind::Trades)).await;
        settle().await;
        assert_eq!(labels(&mut msft_rx), ["connected", "active"]);
        for rx in [&mut aapl_rx, &mut spy_rx] {
            assert_eq!(labels(rx), ["active"]);
        }
        let (_qqq, _qqq_rx) = subscribed(&cmd_tx, ("QQQ", StreamedKind::Trades)).await;
        settle().await;
        for rx in [&mut aapl_rx, &mut spy_rx, &mut msft_rx] {
            assert_eq!(labels(rx), Vec::<String>::new(), "told once");
        }
    }

    /// A reconnect whose re-applied set the venue refuses as a rejected
    /// credential still tells each route what became of its subscription
    /// after that connect, as `LiveHandle::subscribe` promises.
    #[tokio::test(start_paused = true)]
    async fn an_unauthenticated_re_apply_tells_each_route_its_subscribe_failed() {
        let second = FakeUpstream::refusing_adds(Refused(StreamFailure::Unauthenticated));
        let (_hub, settings_tx, cmd_tx) = reconnectable_hub(FakeUpstream::idle(), second);
        let (_aapl, mut aapl_rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        labels(&mut aapl_rx);

        settings_tx.send(Some(())).unwrap();
        tokio::time::sleep(QUIET_WAIT).await;
        let got = labels(&mut aapl_rx);
        let after_connect = got.iter().skip_while(|l| *l != "connected").nth(1);
        assert!(
            after_connect.is_some_and(|l| *l == "active"
                || l.starts_with("SubscribeFailed")
                || l.starts_with("Subscription { active: false")),
            "after the second connect the route is owed an ack, a failure or an end; got {got:?}"
        );
    }

    /// A shaped handle refuses a symbol not of its feed's shape before the
    /// hub hears of it: no hub is spawned and nothing connects. A
    /// well-shaped subscribe on another handle of the same provider
    /// afterwards connects and is served.
    #[tokio::test]
    async fn a_refused_shape_opens_no_connection() {
        use datamancer_core::LiveHandle;

        use crate::providers::alpaca_common::ShapedHandle;

        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::idle())]);
        let connects = connector.connect_count();
        let (slot, spawned) = recorded_hub_slot(connector, static_sources());
        let shaped = |sink| {
            Box::new(ShapedHandle::new(
                Arc::clone(&slot),
                sink,
                crate::providers::alpaca_common::Feed::Stock,
            ))
        };
        let (sink, _rx) = mpsc::channel(8);

        let err = shaped(sink)
            .subscribe(instrument("*"), EventKind::Trade)
            .await
            .expect_err("refused");
        assert!(
            matches!(err, SubscribeError::ProviderRefused { .. }),
            "{err:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(connects.load(Ordering::SeqCst), 0, "nothing connected");
        assert_eq!(spawned.count(), 0, "no hub spawned");

        let (sink, mut rx) = mpsc::channel(8);
        let _subscription = shaped(sink)
            .subscribe(aapl(), EventKind::Trade)
            .await
            .expect("a well-shaped symbol is served");
        assert_eq!(connects.load(Ordering::SeqCst), 1);
        assert!(
            control_kinds(&mut rx).contains(&ProviderEvent::Connected),
            "the route hears the connect"
        );
    }

    /// The pairs a [`VenueUpstream`] holds subscribed.
    type VenueHeld = Arc<std::sync::Mutex<BTreeSet<(Instrument, EventKind)>>>;

    /// The pairs an upstream holds subscribed, as the venue sees them:
    /// `add` subscribes every pair of the set it is given, adding to what
    /// it holds, and `remove` takes pairs out. The first `add` waits until
    /// the test opens `gate`, and tells `entered` it has begun; the first
    /// `remove` waits likewise on `remove_gate`, telling `removing`. With
    /// `refuse_later_adds`, every `add` after the first is refused.
    #[derive(Default)]
    struct VenueUpstream {
        held: VenueHeld,
        entered: Option<oneshot::Sender<()>>,
        gate: Option<oneshot::Receiver<()>>,
        removing: Option<oneshot::Sender<()>>,
        remove_gate: Option<oneshot::Receiver<()>>,
        refuse_later_adds: bool,
        added: bool,
    }

    impl Upstream for VenueUpstream {
        type Subs = PairSet;
        type Failure = Refused;

        async fn add(&mut self, subs: &PairSet) -> std::result::Result<(), Refused> {
            if let Some(entered) = self.entered.take() {
                let _ = entered.send(());
            }
            if let Some(gate) = self.gate.take() {
                let _ = gate.await;
            }
            if self.refuse_later_adds && self.added {
                return Err(Refused(StreamFailure::Transient));
            }
            self.added = true;
            self.held.lock().unwrap().extend(subs.0.iter().cloned());
            Ok(())
        }

        async fn remove(&mut self, removal: &PairSet) -> std::result::Result<(), Refused> {
            if let Some(removing) = self.removing.take() {
                let _ = removing.send(());
            }
            if let Some(gate) = self.remove_gate.take() {
                let _ = gate.await;
            }
            let mut held = self.held.lock().unwrap();
            for pair in &removal.0 {
                held.remove(pair);
            }
            Ok(())
        }

        async fn next_events(&mut self) -> std::result::Result<Vec<UpstreamEvent>, Refused> {
            std::future::pending().await
        }

        async fn shut_down(self) {}
    }

    /// Connects once, to the one [`VenueUpstream`] it holds.
    struct VenueConnector(std::sync::Mutex<Option<VenueUpstream>>);

    impl Connector for VenueConnector {
        const PROVIDER_ID: ProviderId = ProviderId::from_static("fake");
        type Key = AlpacaCredentials;
        type Settings = ();
        type Upstream = VenueUpstream;

        fn connect(
            &self,
            _settings: &(),
            _credentials: PresentCredentials<AlpacaCredentials>,
        ) -> impl Future<Output = std::result::Result<VenueUpstream, Refused>> + Send {
            let next = self.0.lock().unwrap().take();
            async move {
                match next {
                    Some(upstream) => Ok(upstream),
                    None => std::future::pending().await,
                }
            }
        }
    }

    /// A hub that connects once, to a [`VenueUpstream`] given `entered` and
    /// `gate`: the hub's command sender and the pairs the venue holds.
    fn venue_hub(
        entered: Option<oneshot::Sender<()>>,
        gate: Option<oneshot::Receiver<()>>,
    ) -> (mpsc::Sender<HubCommand>, VenueHeld) {
        venue_hub_on(VenueUpstream {
            entered,
            gate,
            ..VenueUpstream::default()
        })
    }

    /// A hub that connects once, to `venue`: the hub's command sender and
    /// the pairs the venue holds.
    fn venue_hub_on(venue: VenueUpstream) -> (mpsc::Sender<HubCommand>, VenueHeld) {
        let held = Arc::clone(&venue.held);
        let connector = VenueConnector(std::sync::Mutex::new(Some(venue)));
        (hub_slot(connector, static_sources()).ensure(), held)
    }

    /// Run another session's subscribe and close through the hub after
    /// what came before, then check the venue no longer holds AAPL.
    async fn assert_aapl_left_the_venue(cmd_tx: &mpsc::Sender<HubCommand>, held: &VenueHeld) {
        let (spy, _spy_rx) = subscribed(cmd_tx, ("SPY", StreamedKind::Trades)).await;
        assert_eq!(spy.close().await, CloseOutcome::Released, "SPY closes");
        assert_aapl_left_once_settled(held).await;
    }

    /// Send the hub `cmd_tx` commands a subscribe to AAPL trades from a new
    /// handle, without waiting for its answer: the receiver of its sink and
    /// the answer.
    async fn send_aapl_subscribe(
        cmd_tx: &mpsc::Sender<HubCommand>,
    ) -> (
        mpsc::Receiver<ProviderEvent>,
        oneshot::Receiver<Result<(), SubscribeError>>,
    ) {
        let (sink, sink_rx) = mpsc::channel(8);
        let (ack, answer) = oneshot::channel();
        cmd_tx
            .send(HubCommand::Subscribe {
                symbol: parsed("AAPL"),
                kind: StreamedKind::Trades,
                owner: RouteOwner::next(),
                sink,
                ack,
            })
            .await
            .unwrap();
        (sink_rx, answer)
    }

    /// Let the hub settle what came before, then check the venue no longer
    /// holds AAPL.
    async fn assert_aapl_left_once_settled(held: &VenueHeld) {
        tokio::time::sleep(Duration::from_mins(1)).await;

        let held = held.lock().unwrap().clone();
        assert!(
            !held.contains(&(aapl(), EventKind::Trade)),
            "AAPL is still subscribed upstream with no session: {held:?}"
        );
    }

    /// A subscribe whose session goes away while the venue is still
    /// applying it leaves nothing subscribed upstream: its handle was
    /// dropped before the subscribe returned, so, as a handle dropped
    /// unsubscribed, it holds nothing there, and no session will ever close
    /// the pair.
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_whose_session_goes_mid_apply_leaves_nothing_upstream() {
        let (entered_tx, entered_rx) = oneshot::channel();
        let (gate_tx, gate_rx) = oneshot::channel();
        let (cmd_tx, held) = venue_hub(Some(entered_tx), Some(gate_rx));

        // The session opening AAPL goes away (its open was cancelled) while
        // the venue applies the subscribe.
        let opening = tokio::spawn({
            let cmd_tx = cmd_tx.clone();
            async move {
                let (sink, _rx) = mpsc::channel(8);
                fake_handle(cmd_tx, sink)
                    .subscribe(parsed("AAPL"), StreamedKind::Trades)
                    .await
                    .map(drop)
            }
        });
        entered_rx
            .await
            .expect("the venue began applying the subscribe");
        opening.abort();
        let _ = opening.await;
        gate_tx.send(()).unwrap();

        assert_aapl_left_the_venue(&cmd_tx, &held).await;
    }

    /// A subscribe answered after its session has gone, the answer never
    /// taken, leaves nothing subscribed upstream once the hub finds the
    /// session's sink closed: no subscription was ever handed out, so no
    /// close will come for the pair.
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_answered_after_its_session_went_leaves_nothing_upstream() {
        let (cmd_tx, held) = venue_hub(None, None);

        // The session opening AAPL goes after the hub has answered its
        // subscribe, before it took the answer.
        let (sink_rx, answer) = send_aapl_subscribe(&cmd_tx).await;
        while held.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }
        drop((sink_rx, answer));

        assert_aapl_left_the_venue(&cmd_tx, &held).await;
    }

    /// A subscription dropped without a close, its sink's receiver gone,
    /// releases its pair upstream with nothing else reaching the hub, as
    /// [`LiveSubscription`](datamancer_core::LiveSubscription) says.
    #[tokio::test(start_paused = true)]
    async fn a_subscription_dropped_without_close_leaves_the_venue() {
        let (cmd_tx, held) = venue_hub(None, None);
        let (subscription, rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        assert!(held.lock().unwrap().contains(&(aapl(), EventKind::Trade)));

        drop((subscription, rx));
        assert_aapl_left_once_settled(&held).await;
    }

    /// Fill the hub's command channel without letting the hub run, as a
    /// hub busy with other sessions' commands leaves it.
    fn fill_commands(cmd_tx: &mpsc::Sender<HubCommand>) {
        while cmd_tx
            .try_send(HubCommand::Release {
                symbol: parsed("SPY"),
                kind: StreamedKind::Trades,
                owner: RouteOwner::next(),
            })
            .is_ok()
        {}
    }

    /// A subscription whose close is cancelled before the close reached the
    /// hub has gone without a close, and once its sink's receiver is gone
    /// its pair leaves the venue, as
    /// [`LiveSubscription`](datamancer_core::LiveSubscription) says of a
    /// subscription dropped without one, with nothing else reaching the hub.
    #[tokio::test(start_paused = true)]
    async fn a_subscription_whose_close_is_cancelled_leaves_the_venue() {
        let (cmd_tx, held) = venue_hub(None, None);
        let (subscription, rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        fill_commands(&cmd_tx);

        // The close waits for room in the channel, and is cancelled there.
        let cancelled = tokio::time::timeout(Duration::ZERO, subscription.close()).await;
        assert!(cancelled.is_err(), "the close waited for room");
        drop(rx);
        assert_aapl_left_once_settled(&held).await;
    }

    /// A subscribe cancelled after the hub answered it, before the answer
    /// was taken, as when the open that ran it is cancelled, leaves nothing
    /// subscribed upstream once its sink's receiver is gone, with nothing
    /// else reaching the hub: no subscription reached the session to be
    /// closed or dropped.
    #[tokio::test(start_paused = true)]
    async fn a_subscribe_cancelled_after_its_answer_leaves_the_venue() {
        let (cmd_tx, held) = venue_hub(None, None);
        let (sink, sink_rx) = mpsc::channel(16);
        let mut opening = Box::pin(
            fake_handle(cmd_tx.clone(), sink).subscribe(parsed("AAPL"), StreamedKind::Trades),
        );
        let pending = tokio::time::timeout(Duration::ZERO, &mut opening).await;
        assert!(pending.is_err(), "the subscribe waits for its answer");
        while held.lock().unwrap().is_empty() {
            tokio::task::yield_now().await;
        }

        drop((opening, sink_rx));
        assert_aapl_left_once_settled(&held).await;
    }

    /// A release that reaches the hub after its pair's next subscribe, as
    /// one from a cancelled subscribe that waited for room in the channel
    /// can, leaves the newer subscription routed and upstream.
    #[tokio::test(start_paused = true)]
    async fn a_late_release_leaves_its_pairs_newer_subscription() {
        let (cmd_tx, held) = venue_hub(None, None);
        let earlier = RouteOwner::next();
        let (_newer, mut rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        control_kinds(&mut rx);

        cmd_tx
            .send(HubCommand::Release {
                symbol: parsed("AAPL"),
                kind: StreamedKind::Trades,
                owner: earlier,
            })
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_mins(1)).await;

        assert!(held.lock().unwrap().contains(&(aapl(), EventKind::Trade)));
        assert!(
            !control_kinds(&mut rx).contains(&ProviderEvent::Subscription { active: false }),
            "the newer subscription is still active"
        );
    }

    /// A subscription dropped without a close, its sink's receiver gone,
    /// releases its pair upstream, as
    /// [`LiveSubscription`](datamancer_core::LiveSubscription) says, even
    /// when its release reaches the hub after the pair's next subscribe, as
    /// one that waited for room in the channel can, and that subscribe's
    /// session went before the hub served it.
    #[tokio::test(start_paused = true)]
    async fn a_late_release_behind_a_next_subscribe_that_went_leaves_the_venue() {
        let (cmd_tx, held) = venue_hub(None, None);
        let (earlier, earlier_rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        assert!(held.lock().unwrap().contains(&(aapl(), EventKind::Trade)));

        // The pair's next subscribe reaches the hub first; its session has
        // gone by the time the hub serves it.
        let (next_rx, answer) = send_aapl_subscribe(&cmd_tx).await;
        drop(next_rx);
        // Then the earlier subscription's release.
        drop((earlier, earlier_rx));

        assert!(
            answer.await.unwrap().is_err(),
            "the next subscribe was refused: its session had gone"
        );
        assert_aapl_left_once_settled(&held).await;
    }

    /// A subscription dropped without a close releases its pair upstream,
    /// as [`LiveSubscription`](datamancer_core::LiveSubscription) says, even
    /// when its release reaches the hub after the pair's next subscribe and
    /// the upstream refused that subscribe.
    #[tokio::test(start_paused = true)]
    async fn a_late_release_behind_a_next_subscribe_refused_leaves_the_venue() {
        let (cmd_tx, held) = venue_hub_on(VenueUpstream {
            refuse_later_adds: true,
            ..VenueUpstream::default()
        });
        let (earlier, earlier_rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        assert!(held.lock().unwrap().contains(&(aapl(), EventKind::Trade)));

        // The pair's next subscribe reaches the hub first, and the upstream
        // refuses it.
        let (_next_rx, answer) = send_aapl_subscribe(&cmd_tx).await;
        // Then the earlier subscription's release.
        drop((earlier, earlier_rx));

        assert!(
            answer.await.unwrap().is_err(),
            "the upstream refused the next subscribe"
        );
        assert_aapl_left_once_settled(&held).await;
    }

    /// As above, when the next subscribe's session goes while the hub is
    /// removing the pair of another session that went: the release still
    /// takes the pair off the venue.
    #[tokio::test(start_paused = true)]
    async fn a_late_release_behind_a_next_subscribe_that_went_mid_removal_leaves_the_venue() {
        let (removing_tx, removing_rx) = oneshot::channel();
        let (gate_tx, gate_rx) = oneshot::channel();
        let (cmd_tx, held) = venue_hub_on(VenueUpstream {
            removing: Some(removing_tx),
            remove_gate: Some(gate_rx),
            ..VenueUpstream::default()
        });
        let (earlier, earlier_rx) = subscribed(&cmd_tx, ("AAPL", StreamedKind::Trades)).await;
        let (other, other_rx) = subscribed(&cmd_tx, ("SPY", StreamedKind::Trades)).await;

        // The pair's next subscribe reaches the hub first, behind it the
        // releases of the earlier subscription and of another session that
        // went, whose pair the hub removes first.
        let (next_rx, answer) = send_aapl_subscribe(&cmd_tx).await;
        drop((other, other_rx));
        drop((earlier, earlier_rx));

        // The next subscribe's session goes during that removal.
        removing_rx.await.expect("the hub removes SPY");
        drop(next_rx);
        gate_tx.send(()).unwrap();

        let _ = answer.await.unwrap();
        assert_aapl_left_once_settled(&held).await;
    }

    /// A close answered `Released` while its sink was full still ends the
    /// subscription on the sink: once the sink has room it hears the gap and
    /// `Subscription { active: false }`, even when the provider and every
    /// other handle go before then, and only then does the sink close.
    #[tokio::test(start_paused = true)]
    async fn a_closed_full_route_hears_its_end_though_the_hub_then_goes() {
        let (first, reports) = FakeUpstream::reporting();
        let (hub, _settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (subscription, mut rx) = a_full_session(&cmd_tx, &reports).await;
        assert_eq!(subscription.close().await, CloseOutcome::Released, "closes");
        drop(cmd_tx);
        tokio::time::timeout(Duration::from_secs(5), hub)
            .await
            .expect("the hub ends once nothing can command it")
            .expect("the hub did not panic");
        let mut seen = Vec::new();
        while let Some(ev) = rx.recv().await {
            seen.push(ev);
        }
        assert_eq!(
            by_time(seen),
            [
                "connected",
                "active true",
                "data 1",
                "gap 2..3",
                "active false"
            ],
            "the sink closed before its owed end reached it"
        );
    }

    /// A tail left at the hub's exit waits for its sink to have room for
    /// [`TAIL_AT_EXIT_WAIT`] and no longer: a sink nobody reads then closes
    /// without what it was owed.
    #[tokio::test(start_paused = true)]
    async fn a_tail_left_at_exit_is_dropped_once_its_wait_runs_out() {
        let (first, reports) = FakeUpstream::reporting();
        let (hub, _settings_tx, cmd_tx) = reconnectable_hub(first, FakeUpstream::idle());
        let (subscription, mut rx) = a_full_session(&cmd_tx, &reports).await;
        assert_eq!(subscription.close().await, CloseOutcome::Released, "closes");
        drop(cmd_tx);
        hub.await.expect("the hub did not panic");

        tokio::time::sleep(TAIL_AT_EXIT_WAIT.saturating_sub(Duration::from_millis(10))).await;
        assert!(!rx.is_closed(), "the tail still waits for room");
        settle().await;
        settle().await;
        assert!(rx.is_closed(), "the tail stopped waiting");
        assert_eq!(
            by_time(drain(&mut rx)),
            ["connected", "active true", "data 1"],
            "what the tail was owed is dropped"
        );
    }

    /// A subscribe for a kind the stream does not carry is refused as
    /// `UnsupportedEventKind`, as `LiveHandle::subscribe` says, rather than
    /// acknowledged active with nothing subscribed upstream.
    #[tokio::test]
    async fn a_subscribe_for_a_kind_the_stream_does_not_carry_is_unsupported() {
        use datamancer_core::{BarInterval, LiveHandle};

        use crate::providers::alpaca_common::{ShapedHandle, SymbolLists};

        let connector = FakeConnector::scripted(vec![Ok(FakeUpstream::idle())]);
        let slot = hub_slot(connector, static_sources());
        let (sink, mut rx) = mpsc::channel(8);
        let handle = Box::new(ShapedHandle::new(
            Arc::clone(&slot),
            sink,
            crate::providers::alpaca_common::Feed::Stock,
        ));
        let kind = EventKind::Bar(BarInterval::OneHour);
        assert!(!SymbolLists::carries(kind), "the stream does not carry it");
        let answer = handle.subscribe(aapl(), kind).await;
        let told = drain(&mut rx);
        assert!(
            matches!(answer, Err(SubscribeError::UnsupportedEventKind)),
            "answered {answer:?}, the sink told {:?}",
            by_time(told)
        );
    }

    /// Refusals with a transient connect failure between each are not in a
    /// row (see [`CONNECT_REFUSALS_BEFORE_PARK`]): each failure starts the
    /// count over, so the third refusal is retried, not parked on, and the
    /// connect after it succeeds. Each refusal is still recorded, until that
    /// connect supersedes it.
    #[tokio::test(start_paused = true)]
    async fn refusals_not_in_a_row_do_not_park() {
        let refusals = Refusals::new();
        let (_creds_tx, sources) = reporting_credentials(&refusals);
        let script = vec![
            Err(Refused(StreamFailure::RejectedOrBusy)),
            Err(Refused(StreamFailure::Transient)),
            Err(Refused(StreamFailure::RejectedOrBusy)),
            Err(Refused(StreamFailure::Transient)),
            Err(Refused(StreamFailure::RejectedOrBusy)),
            Ok(FakeUpstream::idle()),
        ];
        let connector = FakeConnector::scripted(script);
        let connects = connector.connect_count();
        let (_hub, _cmd_tx) = spawn_hub(connector, sources);
        let key = KeyIdentity::of(&test_credentials());
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert!(
            refusals.refused_at(&key).is_some(),
            "every refusal is recorded, whether or not it parks"
        );
        tokio::time::sleep(Duration::from_hours(1)).await;
        assert_eq!(refusals.refused_at(&key), None, "the connect superseded it");
        assert_eq!(
            connects.load(Ordering::SeqCst),
            6,
            "parked on the third refusal though none came two in a row"
        );
    }

    /// A source cleared while connected stands rejected by the time the
    /// routes hear the clear, however long the close that follows takes:
    /// with no key, health reads the provider unauthenticated.
    #[tokio::test(start_paused = true)]
    async fn a_cleared_source_stands_rejected_once_the_routes_hear_it() {
        let (creds_tx, sources) = watched_credentials();
        let standing = sources.standing.clone();
        let first = FakeUpstream {
            shut_down: ShutDown::Hangs,
            ..FakeUpstream::idle()
        };
        let connector = FakeConnector::scripted(vec![Ok(first)]);
        let (_hub, cmd_tx) = spawn_hub(connector, sources);
        let (sink, mut rx) = mpsc::channel(8);
        let handle = fake_handle(cmd_tx, sink);
        let _subscription = handle
            .subscribe(parsed("AAPL"), StreamedKind::Trades)
            .await
            .expect("subscribes");
        control_kinds(&mut rx);
        assert_eq!(
            standing.get(),
            CredentialStanding::Accepted,
            "the key connected"
        );

        creds_tx.send(None).unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            disconnect_causes(&mut rx),
            [DisconnectCause::Unauthenticated],
            "the routes heard the clear"
        );
        assert_eq!(
            standing.get(),
            CredentialStanding::Rejected,
            "the source has no key and the routes heard it"
        );
    }
}
