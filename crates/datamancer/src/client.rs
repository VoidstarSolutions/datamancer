//! Client sessions, authoritative sessions, and the multiplex controller.
//!
//! Phase 2 introduces the **client session** as the primary consumer handle: it
//! holds a mutable set of `(instrument, kind)` subscriptions and presents **one
//! multiplexed stream** combining them. The authoritative per-`(instrument,
//! kind)` session is the deterministic singleton that owns the provider
//! connection and stamps `seq` at the source; client sessions (and the retained
//! single-pair [`crate::Session`] on its live path) are **refcounted
//! referrers** onto it.
//!
//! # Ordering
//!
//! The multiplex **interleaves** — it does not merge-sort. The ordering key is
//! `(instrument, kind, seq)`, and order is promised for data events only:
//! their `seq` never decreases *within* each `(instrument, kind)`
//! subscription (source-stamped, from Phase 1), arrival-order across
//! subscriptions. A control takes no `seq`; it sits where it was delivered.
//! There is no cross-subscription order to compute, which is what makes the
//! interleave cheap. A `Gap` names its subscription.
//!
//! # Lifecycle
//!
//! The authoritative session lives while at least one referrer holds a
//! [`SubscriberGuard`]. The authoritative controller holds a **`Weak`** view of
//! its own liveness — it never pins a strong `Arc<AuthoritativeSession>` (that
//! would deadlock refcounted teardown) and instead treats **fan-out-map
//! emptiness** as the teardown trigger. When the last referrer drops, the
//! controller runs upstream `unsubscribe` + `close` and exits, and the
//! `Arc<AuthoritativeSession>` drop clears the registry slot.

use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context, Poll};
use std::time::Duration;

use datamancer_core::{
    AuthoritativeSessionSnapshot, ClientSessionId, Control, ControlKind, DisconnectCause,
    DownCause, Error, EventKind, GapSpan, Instrument, LiveScope, MarketDataState, MarketEvent,
    ProviderEvent, Result, Seq, StreamConnection, SubscribeError, Subscribed, SubscriptionRef,
    SubscriptionState, Timestamp,
};
use futures::stream::FuturesUnordered;
use futures::{FutureExt as _, StreamExt as _};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::{JoinError, JoinSet};
use tokio_stream::StreamMap;
use tokio_stream::wrappers::ReceiverStream;

use crate::session::{
    Caller, ClientSessionRegistry, Datamancer, EventStream, LiveSessionRegistry,
    PersistenceOptions, SessionCommand, default_buffer, wall_clock_ts, widen,
};

// ---------------------------------------------------------------------------
// Authoritative session
// ---------------------------------------------------------------------------

/// Identifies one fan-out subscriber on an [`AuthoritativeSession`]. Allocated
/// from the session's `AtomicU64`; meaningful only within that session.
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
pub(crate) struct SubscriberId(pub(crate) u64);

/// The deterministic per-`(instrument, kind)` singleton. Owns the provider
/// connection lifecycle (via its controller), stamps `seq` at the source, tees
/// to the tap log once, and fans the stamped stream out to every referrer.
///
/// Held behind `Arc`; refcounted by [`SubscriberGuard`]s. The registry stores a
/// `Weak` so a stale slot is distinguishable from a live one. This type absorbs
/// the former `RegistrySentinel`: its `Drop` clears the registry slot when no
/// successor has taken it.
pub(crate) struct AuthoritativeSession {
    // `instrument`/`kind`/`stats` are read by the Phase 3 diagnostics snapshot
    // (it iterates the registry); Phase 2 only writes them.
    pub(crate) instrument: Instrument,
    pub(crate) kind: EventKind,
    /// The session's actual scope, shared across every referrer. A second opener
    /// attaches to this (its requested scope is not re-applied), so referrer
    /// handles must report *this*, not their own requested value.
    pub(crate) scope: LiveScope,
    /// The session's current persistence options, shared across every referrer
    /// and the source of truth for the synchronous getter. Updated by
    /// [`Self::set_persistence`]; a second opener never re-applies its own
    /// requested options, so a referrer must report this rather than a stale
    /// per-handle copy.
    persistence: std::sync::Mutex<PersistenceOptions>,
    /// Command channel to the authoritative controller (`AddSubscriber`,
    /// `SetPersistence`).
    cmd_tx: mpsc::Sender<SessionCommand>,
    /// Subscriber-removal channel. Unbounded so the synchronous
    /// [`SubscriberGuard::drop`] can signal removal without blocking.
    remove_tx: mpsc::UnboundedSender<SubscriberId>,
    next_subscriber_id: AtomicU64,
    pub(crate) stats: Arc<LiveStats>,
    /// The live sessions, where this one holds its pair's slot and, once its
    /// provider has ended its subscription, is listed as released while
    /// referrers still hold it.
    registry: LiveSessionRegistry,
    key: (Instrument, EventKind),
    /// Why the session's open failed, its live start or its subscribe, set
    /// before its command channel closes, so a joiner that finds it closed
    /// answers with the provider's error.
    open_failure: std::sync::OnceLock<SubscribeError>,
}

impl AuthoritativeSession {
    #[allow(
        clippy::too_many_arguments,
        reason = "internal constructor wiring the authoritative session's collaborators"
    )]
    pub(crate) fn new(
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        persistence: PersistenceOptions,
        cmd_tx: mpsc::Sender<SessionCommand>,
        remove_tx: mpsc::UnboundedSender<SubscriberId>,
        stats: Arc<LiveStats>,
        registry: LiveSessionRegistry,
    ) -> Self {
        Self {
            key: (instrument.clone(), kind),
            instrument,
            kind,
            scope,
            persistence: std::sync::Mutex::new(persistence),
            cmd_tx,
            remove_tx,
            next_subscriber_id: AtomicU64::new(0),
            stats,
            registry,
            open_failure: std::sync::OnceLock::new(),
        }
    }

    /// Record that the session's open failed with `failure`, before its
    /// command channel closes, and take the session out of its pair's slot if
    /// it still holds it. Only the first record holds. Subscribers queued to
    /// join it already hold the session and are told `failure`; a later opener
    /// finds the slot empty and opens afresh.
    pub(crate) fn record_open_failure(&self, failure: &SubscribeError) {
        let _ = self.open_failure.set(failure.clone());
        self.leave_slot();
    }

    /// The error the session's open failed with, for a joiner that found it
    /// closed; `None` if it opened, or has not failed yet.
    pub(crate) fn open_failure(&self) -> Option<Error> {
        self.open_failure.get().cloned().map(|failure| {
            failure.into_error(&SubscriptionRef {
                instrument: self.instrument.clone(),
                kind: self.kind,
            })
        })
    }

    /// Allocate a fresh subscriber id. Used to pre-seed the opener into the
    /// fan-out *before* the controller is spawned, so events emitted during a
    /// creation-time backfill are never fanned out to an empty set.
    pub(crate) fn alloc_subscriber_id(&self) -> SubscriberId {
        SubscriberId(self.next_subscriber_id.fetch_add(1, Ordering::Relaxed))
    }

    /// Register a new fan-out subscriber, returning its id and the receiver the
    /// referrer drains. An unseeded one that joins while the seed is pending
    /// starts after the seed's slot. Fails with [`Error::SessionClosed`] if the
    /// controller has already torn down.
    pub(crate) async fn add_subscriber(&self, seeded: bool) -> Result<NewSubscriber> {
        let id = SubscriberId(self.next_subscriber_id.fetch_add(1, Ordering::Relaxed));
        let (tx, rx) = mpsc::channel(default_buffer());
        let (ack, ack_rx) = oneshot::channel();
        self.cmd_tx
            .send(SessionCommand::AddSubscriber {
                id,
                sender: tx,
                seeded,
                ack,
            })
            .await
            .map_err(|_| Error::SessionClosed)?;
        let state = ack_rx.await.map_err(|_| Error::SessionClosed)?;
        Ok(NewSubscriber {
            id,
            rx,
            forgotten: state.forgotten,
            backfill_in_flight: state.backfill_in_flight,
            seed_pending: state.seed_pending,
        })
    }

    /// Signal removal of a subscriber. Best-effort and non-blocking — invoked
    /// from [`SubscriberGuard::drop`].
    fn remove_subscriber(&self, id: SubscriberId) {
        let _ = self.remove_tx.send(id);
    }

    /// Take this session out of its pair's slot, if it still holds it, so the
    /// pair's next opener opens the pair afresh. A successor in the slot is
    /// left alone. The referrers that hold this session keep it.
    pub(crate) fn leave_slot(&self) {
        self.registry
            .lock()
            .expect("live-session registry mutex poisoned")
            .vacate(&self.key, self);
    }

    /// Take this session, whose provider ended its subscription, out of its
    /// pair's slot (see [`Self::leave_slot`]) and list it among the released
    /// sessions, where the snapshot still reads it for as long as referrers
    /// hold it. One step under the registry's lock, so no snapshot finds it
    /// in neither listing.
    pub(crate) fn leave_slot_ended(self: &Arc<Self>) {
        self.registry
            .lock()
            .expect("live-session registry mutex poisoned")
            .release(&self.key, self);
    }

    /// Whether the session forwards nothing more: its teardown has begun, or
    /// its controller is gone.
    fn is_closed(&self) -> bool {
        self.stats.forwarding_stopped() || self.cmd_tx.is_closed()
    }

    /// Replace the authoritative session's persistence options. Shared across
    /// all referrers (the tap-log tee is a property of the singleton). On
    /// success the shared copy is updated so every referrer's `persistence()`
    /// getter reflects it.
    pub(crate) async fn set_persistence(&self, options: PersistenceOptions) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(SessionCommand::SetPersistence(options, tx))
            .await
            .map_err(|_| Error::SessionClosed)?;
        rx.await.map_err(|_| Error::SessionClosed)??;
        *self.persistence.lock().expect("persistence mutex poisoned") = options;
        Ok(())
    }

    /// The session's current persistence options (shared across referrers).
    pub(crate) fn persistence(&self) -> PersistenceOptions {
        *self.persistence.lock().expect("persistence mutex poisoned")
    }
}

impl Drop for AuthoritativeSession {
    fn drop(&mut self) {
        // The folded `RegistrySentinel` logic: by the time this fires the strong
        // count for this allocation is 0. If the slot still points at a `Weak`
        // whose `strong_count() == 0`, it is still ours (no successor took it) —
        // remove it. A successor's entry is a different allocation with
        // `strong_count() >= 1`; leave it alone.
        if let Ok(mut map) = self.registry.lock() {
            map.prune(&self.key);
        }
    }
}

/// RAII referrer onto an [`AuthoritativeSession`]. Holds a strong `Arc` (keeping
/// the registry slot non-stale) and the subscriber id. On drop it queues a
/// `RemoveSubscriber`; when the authoritative fan-out empties, the controller
/// tears the upstream connection down.
pub(crate) struct SubscriberGuard {
    authoritative: Arc<AuthoritativeSession>,
    id: SubscriberId,
}

impl SubscriberGuard {
    pub(crate) fn new(authoritative: Arc<AuthoritativeSession>, id: SubscriberId) -> Self {
        Self { authoritative, id }
    }
}

impl Drop for SubscriberGuard {
    fn drop(&mut self) {
        self.authoritative.remove_subscriber(self.id);
    }
}

/// Resolves once an attached sink has room.
async fn sink_room(sink: &ClientSink) {
    if let ClientSink::Attached(tx) = sink {
        let _ = tx.reserve().await;
    }
}

/// How long closing waits for a consumer to take what it is owed.
const CLOSE_DELIVERY_WAIT: Duration = Duration::from_secs(2);

/// A subscriber the controller has added.
pub(crate) struct NewSubscriber {
    pub(crate) id: SubscriberId,
    pub(crate) rx: mpsc::Receiver<MarketEvent>,
    /// Its referrer's forgotten-state count ([`FanOut::add`]).
    pub(crate) forgotten: Arc<AtomicU64>,
    pub(crate) backfill_in_flight: bool,
    pub(crate) seed_pending: bool,
}

/// One subscription a client holds.
pub(crate) struct Held {
    /// The client's place in the pair's session; dropping it releases it.
    guard: SubscriberGuard,
    /// The scope and persistence the subscribe asked for.
    asked: (LiveScope, PersistenceOptions),
    /// What the subscribe opened.
    outcome: Subscribed,
}

impl Held {
    /// Whether the subscription has ended: its provider ended it, or the
    /// pair's shared session has ended under it.
    fn ended(&self) -> bool {
        let session = &self.guard.authoritative;
        session.is_closed() || session.stats.subscription_ended()
    }

    pub(crate) fn new(
        guard: SubscriberGuard,
        scope: LiveScope,
        options: PersistenceOptions,
        outcome: Subscribed,
    ) -> Self {
        Self {
            guard,
            asked: (scope, options),
            outcome,
        }
    }
}

/// One subscriber registered on an [`AuthoritativeSession`].
pub(crate) struct Attached {
    pub(crate) session: Arc<AuthoritativeSession>,
    pub(crate) guard: SubscriberGuard,
    pub(crate) rx: mpsc::Receiver<MarketEvent>,
    /// Its referrer's forgotten-state count ([`FanOut::add`]).
    pub(crate) forgotten: Arc<AtomicU64>,
    pub(crate) outcome: Subscribed,
}

impl Attached {
    pub(crate) fn joined(session: Arc<AuthoritativeSession>, subscriber: NewSubscriber) -> Self {
        let mut outcome = Subscribed::joined(session.scope);
        if subscriber.backfill_in_flight {
            outcome = outcome.with_backfill_in_flight();
        }
        if subscriber.seed_pending {
            outcome = outcome.with_seed_pending();
        }
        Self {
            guard: SubscriberGuard::new(session.clone(), subscriber.id),
            rx: subscriber.rx,
            forgotten: subscriber.forgotten,
            outcome,
            session,
        }
    }
}

// ---------------------------------------------------------------------------
// Live stats (per-pair atomics; Phase 3 reads these)
// ---------------------------------------------------------------------------

/// Per-pair, per-field atomic counters on an [`AuthoritativeSession`].
///
/// Lock-free reads for the Phase 3 diagnostics plane; **no composite-consistency
/// guarantee** across fields (each is read independently). Phase 2 only updates
/// them; Phase 3 adds the snapshot readers.
pub(crate) struct LiveStats {
    has_seq: AtomicBool,
    last_seq: AtomicU64,
    has_ts: AtomicBool,
    last_source_ts: AtomicI64,
    last_rx_ts: AtomicI64,
    gap_count: AtomicU64,
    fanout_lost: AtomicU64,
    /// Recent gap spans (bounded ring; cold mutex, written only on Gap).
    recent_gaps: std::sync::Mutex<VecDeque<GapSpan>>,
    has_gap_rx: AtomicBool,
    last_gap_rx_ts: AtomicI64,
    backfilling: AtomicBool,
    /// The session has stopped forwarding and is tearing down.
    forwarding_stopped: AtomicBool,
    /// Live fan-out subscriber count (referrers actually attached). Distinct
    /// from the registry `Arc` strong count, which over-counts (a single
    /// referrer holds several strong `Arc<AuthoritativeSession>`).
    subscribers: AtomicU64,
    /// This substream's connection phase from its in-band connect/disconnect
    /// controls (cold mutex, written only on those controls).
    connection: std::sync::Mutex<StreamConnection>,
    /// The subscription's one state, kept from the provider's live events at
    /// receipt, and since when it has held: the session's opening until the
    /// first move, then the receipt that moved it.
    subscription: std::sync::Mutex<(HeldState, Timestamp)>,
}

/// A subscription's state, and the data state its provider last told, which
/// the subscription takes when it comes up.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct HeldState {
    state: SubscriptionState,
    data: MarketDataState,
}

impl HeldState {
    /// Fold one event the provider sent on the live sink. Returns the new
    /// state when it changed.
    ///
    /// A connect makes it `Pending`; an acknowledgement or live data brings
    /// it `Up` with the last data state told, `Unknown` before one; a data
    /// state moves an `Up` one; a failed subscribe or a disconnect takes it
    /// `Down` with the provider's cause; the venue's end makes it `Ended`,
    /// which nothing moves again. A gap or a venue error leaves it as it is.
    pub(crate) fn fold(&mut self, ev: &ProviderEvent) -> Option<SubscriptionState> {
        if self.state == SubscriptionState::Ended {
            if let ProviderEvent::DataState { state } = ev {
                self.data = *state;
            }
            return None;
        }
        let next = match ev {
            ProviderEvent::Connected => SubscriptionState::Pending,
            ProviderEvent::Subscription { active: true } | ProviderEvent::Data(_) => {
                SubscriptionState::Up { data: self.data }
            }
            ProviderEvent::DataState { state } => {
                self.data = *state;
                match self.state {
                    SubscriptionState::Up { .. } => SubscriptionState::Up { data: *state },
                    other => other,
                }
            }
            ProviderEvent::SubscribeFailed { .. } => SubscriptionState::Down {
                cause: DownCause::Provider(DisconnectCause::Error),
            },
            ProviderEvent::Disconnected { cause, .. } => SubscriptionState::Down {
                cause: DownCause::Provider(*cause),
            },
            ProviderEvent::Subscription { active: false } => SubscriptionState::Ended,
            ProviderEvent::Gap { .. } | ProviderEvent::Error { .. } => self.state,
        };
        (next != self.state).then(|| {
            self.state = next;
            next
        })
    }

    /// The state.
    pub(crate) fn state(self) -> SubscriptionState {
        self.state
    }
}

/// Whether `state` is `Down` on a [fault](DownCause::is_fault).
fn is_outage(state: SubscriptionState) -> bool {
    matches!(state, SubscriptionState::Down { cause } if cause.is_fault())
}

/// Bounded per-pair recent-gap detail (oldest evicted).
const RECENT_GAPS_CAP: usize = 8;

/// What a connect/disconnect control did to a substream's phase
/// ([`LiveStats::record_connection`]); the controller folds the provider-level
/// consequences (`ever_connected`, `reconnects`) from it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnectionChange {
    /// No transition: a duplicate connect, a repeated disconnect, or a control
    /// that is not connection evidence.
    None,
    /// `Pending`/`Down` → `Up`; `reconnect` when it was `Down`.
    Connected { reconnect: bool },
    /// `Pending`/`Up` → `Down`.
    Disconnected,
}

impl LiveStats {
    /// Stats for a session opened at `opened_at` (wall clock), its
    /// subscription `Pending` since then.
    pub(crate) fn new(opened_at: Timestamp) -> Self {
        Self {
            has_seq: AtomicBool::new(false),
            last_seq: AtomicU64::new(0),
            has_ts: AtomicBool::new(false),
            last_source_ts: AtomicI64::new(0),
            last_rx_ts: AtomicI64::new(0),
            gap_count: AtomicU64::new(0),
            fanout_lost: AtomicU64::new(0),
            recent_gaps: std::sync::Mutex::new(VecDeque::new()),
            has_gap_rx: AtomicBool::new(false),
            last_gap_rx_ts: AtomicI64::new(0),
            backfilling: AtomicBool::new(false),
            forwarding_stopped: AtomicBool::new(false),
            subscribers: AtomicU64::new(0),
            connection: std::sync::Mutex::new(StreamConnection::Pending),
            subscription: std::sync::Mutex::new((HeldState::default(), opened_at)),
        }
    }

    /// Fold one event the provider sent on the live sink, received at `at`,
    /// into the subscription's state; the new state when it changed (see
    /// [`HeldState::fold`]). A move to another state records `at` as when
    /// the state began, and so does a `Down` whose cause turns from a
    /// deliberate disable to a fault or back; any other change within a
    /// state (a new fault while `Down`, a new data state while `Up`) keeps
    /// it, so a `Down` on a fault reads from the start of its outage.
    pub(crate) fn fold_state(
        &self,
        ev: &ProviderEvent,
        at: Timestamp,
    ) -> Option<SubscriptionState> {
        let mut slot = self
            .subscription
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let (held, since) = &mut *slot;
        let before = held.state();
        let next = held.fold(ev)?;
        if std::mem::discriminant(&before) != std::mem::discriminant(&next)
            || is_outage(before) != is_outage(next)
        {
            *since = at;
        }
        Some(next)
    }

    /// The subscription's state as received.
    pub(crate) fn subscription_state(&self) -> SubscriptionState {
        self.held_state().0
    }

    /// Whether the subscription's state is `Ended`: over for good.
    pub(crate) fn subscription_ended(&self) -> bool {
        self.subscription_state() == SubscriptionState::Ended
    }

    /// The subscription's state as received, and since when it has held
    /// (the session's opening until the first move), read together.
    pub(crate) fn held_state(&self) -> (SubscriptionState, Timestamp) {
        let slot = self
            .subscription
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        (slot.0.state(), slot.1)
    }

    /// This pair's snapshot, `subscriber_refcount` sampled by the caller.
    pub(crate) fn snapshot(
        &self,
        instrument: Instrument,
        kind: EventKind,
        subscriber_refcount: u32,
    ) -> AuthoritativeSessionSnapshot {
        let (state, state_since) = self.held_state();
        AuthoritativeSessionSnapshot::new(
            instrument,
            kind,
            subscriber_refcount,
            self.gap_count(),
            state,
            state_since,
        )
        .with_seq_position(self.seq_position())
        .with_timestamps(self.last_source_ts(), self.last_rx_ts())
        .with_gaps(self.recent_gaps(), self.last_gap_rx_ts())
        .with_backfilling(self.backfilling())
        .with_connection(self.connection())
        .with_fanout_lost(self.fanout_lost())
    }

    /// Count `lost` more data events the fan-out dropped on full referrer
    /// channels ([`FanOut::fanout`]).
    pub(crate) fn record_fanout_lost(&self, lost: u64) {
        if lost > 0 {
            self.fanout_lost.fetch_add(lost, Ordering::Relaxed);
        }
    }

    /// Data events the fan-out has dropped on full referrer channels.
    pub(crate) fn fanout_lost(&self) -> u64 {
        self.fanout_lost.load(Ordering::Relaxed)
    }

    /// Record the current fan-out subscriber count (set after each add/remove).
    pub(crate) fn set_subscribers(&self, n: usize) {
        self.subscribers
            .store(u64::try_from(n).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// Current fan-out subscriber count.
    pub(crate) fn subscriber_count(&self) -> u64 {
        self.subscribers.load(Ordering::Relaxed)
    }

    /// Record one fan-out event: advance the last-`seq`/timestamps and bump the
    /// gap counter on a `ControlKind::Gap`.
    pub(crate) fn record_event(&self, ev: &MarketEvent) {
        self.record_seq(ev);
        match ev {
            MarketEvent::Trade(_) | MarketEvent::Quote(_) | MarketEvent::Bar(_) => {
                if let (Some(source), Some(rx)) = (data_source_ts(ev), data_rx_ts(ev)) {
                    self.last_source_ts.store(source.0, Ordering::Relaxed);
                    self.last_rx_ts.store(rx.0, Ordering::Relaxed);
                    self.has_ts.store(true, Ordering::Relaxed);
                }
            }
            MarketEvent::Control(c) => match &c.kind {
                ControlKind::Gap { span, .. } => {
                    self.gap_count.fetch_add(1, Ordering::Relaxed);
                    // Per-pair stats are a live session's, whose controls
                    // are raised at the wall clock.
                    self.last_gap_rx_ts.fetch_max(c.at.0, Ordering::Relaxed);
                    self.has_gap_rx.store(true, Ordering::Relaxed);
                    if let Some(span) = span
                        && let Ok(mut ring) = self.recent_gaps.lock()
                    {
                        if ring.len() == RECENT_GAPS_CAP {
                            ring.pop_front();
                        }
                        ring.push_back(span.clone());
                    }
                }
                // The connection phase and the subscription's state are
                // recorded at receipt (`record_connection`, `fold_state`), not
                // at delivery: an event held in the backfill ring must still
                // count, and one the ring evicts must not be lost.
                ControlKind::Stream { .. } | ControlKind::SessionClosing => {}
            },
            _ => {}
        }
    }

    /// Record one replayed event: its `seq` position, and a control as
    /// [`Self::record_event`] does, with no data timestamps.
    pub(crate) fn record_replay(&self, ev: &MarketEvent) {
        if matches!(ev, MarketEvent::Control(_)) {
            self.record_event(ev);
        } else {
            self.record_seq(ev);
        }
    }

    /// Record the pure-live latest-value seed: its `seq` position only. The
    /// seed is a `Provider::latest` snapshot, not a live arrival, so it leaves
    /// the last timestamps (and the latency derived from them) unset until the
    /// first live data event.
    pub(crate) fn record_seed(&self, ev: &MarketEvent) {
        self.record_seq(ev);
    }

    fn record_seq(&self, ev: &MarketEvent) {
        if let Some(seq) = ev.seq() {
            self.last_seq.store(seq.0, Ordering::Relaxed);
            self.has_seq.store(true, Ordering::Relaxed);
        }
    }

    /// Last source-stamped `seq` seen, or `None` before any event.
    pub(crate) fn seq_position(&self) -> Option<Seq> {
        self.has_seq
            .load(Ordering::Relaxed)
            .then(|| Seq(self.last_seq.load(Ordering::Relaxed)))
    }

    /// Last live data-event `source_ts`, or `None` before any live data event
    /// (the latest-value seed is not one; see [`Self::record_seed`]).
    pub(crate) fn last_source_ts(&self) -> Option<Timestamp> {
        self.has_ts
            .load(Ordering::Relaxed)
            .then(|| Timestamp(self.last_source_ts.load(Ordering::Relaxed)))
    }

    /// Last live data-event `rx_ts`, or `None` before any live data event.
    pub(crate) fn last_rx_ts(&self) -> Option<Timestamp> {
        self.has_ts
            .load(Ordering::Relaxed)
            .then(|| Timestamp(self.last_rx_ts.load(Ordering::Relaxed)))
    }

    /// Cumulative `ControlKind::Gap` count for this symbol.
    pub(crate) fn gap_count(&self) -> u64 {
        self.gap_count.load(Ordering::Relaxed)
    }

    /// Recent gap spans, oldest first (bounded at `RECENT_GAPS_CAP`).
    pub(crate) fn recent_gaps(&self) -> Vec<GapSpan> {
        self.recent_gaps
            .lock()
            .map(|ring| ring.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Wall-clock receipt of the most recent gap, or `None` before any.
    pub(crate) fn last_gap_rx_ts(&self) -> Option<Timestamp> {
        self.has_gap_rx
            .load(Ordering::Relaxed)
            .then(|| Timestamp(self.last_gap_rx_ts.load(Ordering::Relaxed)))
    }

    /// Whether a historical→live backfill is currently in progress.
    pub(crate) fn backfilling(&self) -> bool {
        self.backfilling.load(Ordering::Relaxed)
    }

    /// Mark the session as forwarding nothing more (set as teardown begins).
    pub(crate) fn stop_forwarding(&self) {
        self.forwarding_stopped.store(true, Ordering::Relaxed);
    }

    fn forwarding_stopped(&self) -> bool {
        self.forwarding_stopped.load(Ordering::Relaxed)
    }

    /// Mark backfill in progress (set by `run_backfill`, cleared at the seam
    /// flush and on every backfill exit path).
    pub(crate) fn set_backfilling(&self, active: bool) {
        self.backfilling.store(active, Ordering::Relaxed);
    }

    /// Record a provider connect/disconnect **at receipt** (`at`) and report
    /// the phase transition it caused. This is the one record of the
    /// substream's connection; the provider's state is derived from it at
    /// snapshot time, so there is no parallel counter to drift.
    ///
    /// Transitions: `Pending`/`Down` → `Up` on a connect (a reconnect when it
    /// was `Down`); `Pending`/`Up` → `Down` on a disconnect. A connect while
    /// already `Up` is a duplicate and changes nothing. A disconnect while
    /// already `Down` keeps `since` (the outage start) and adopts the newer
    /// `cause`, so a connect failure reclassified as an auth rejection shows
    /// as one without restarting the clock. Other events are not connection
    /// evidence and return [`ConnectionChange::None`].
    pub(crate) fn record_connection(&self, ev: &ProviderEvent, at: Timestamp) -> ConnectionChange {
        let Ok(mut slot) = self.connection.lock() else {
            return ConnectionChange::None;
        };
        match (ev, *slot) {
            (ProviderEvent::Connected, StreamConnection::Up { .. }) => ConnectionChange::None,
            (ProviderEvent::Connected, previous) => {
                *slot = StreamConnection::Up { since: at };
                ConnectionChange::Connected {
                    reconnect: matches!(previous, StreamConnection::Down { .. }),
                }
            }
            (ProviderEvent::Disconnected { cause, .. }, StreamConnection::Down { since, .. }) => {
                *slot = StreamConnection::Down {
                    since,
                    cause: *cause,
                };
                ConnectionChange::None
            }
            (ProviderEvent::Disconnected { cause, .. }, _) => {
                *slot = StreamConnection::Down {
                    since: at,
                    cause: *cause,
                };
                ConnectionChange::Disconnected
            }
            _ => ConnectionChange::None,
        }
    }

    /// This substream's connection phase (`Pending` before any connect).
    pub(crate) fn connection(&self) -> StreamConnection {
        self.connection
            .lock()
            .map_or(StreamConnection::Pending, |slot| *slot)
    }
}

fn data_source_ts(ev: &MarketEvent) -> Option<Timestamp> {
    match ev {
        MarketEvent::Trade(t) => Some(t.source_ts),
        MarketEvent::Quote(q) => Some(q.source_ts),
        MarketEvent::Bar(b) => Some(b.source_ts),
        _ => None,
    }
}

fn data_rx_ts(ev: &MarketEvent) -> Option<Timestamp> {
    match ev {
        MarketEvent::Trade(t) => Some(t.rx_ts),
        MarketEvent::Quote(q) => Some(q.rx_ts),
        MarketEvent::Bar(b) => Some(b.rx_ts),
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Client stats (per-client resume-buffer + subscription view; Phase 3 reads)
// ---------------------------------------------------------------------------

/// Per-client-session introspection state, written by the [`ClientController`]
/// and read (sampled) by the Phase 3 diagnostics snapshot. Held strong by the
/// controller; the registry keeps a `Weak`, so a finished controller drops out
/// automatically (see [`Drop`]).
pub(crate) struct ClientStats {
    id: ClientSessionId,
    /// Resume-buffer capacity (events) — the builder knob, constant per client.
    capacity: usize,
    /// Current per-client resume-buffer occupancy: the detached ring, or the
    /// backlog owed to an attached consumer.
    occupancy: AtomicUsize,
    /// Cumulative data events evicted from the resume buffer (overflow).
    dropped_events: AtomicU64,
    /// Cumulative owed states the client will never be sent.
    forgotten_states: AtomicU64,
    /// Current subscription set, mirrored from the controller's `entries`.
    subscriptions: std::sync::Mutex<Vec<(Instrument, EventKind)>>,
    registry: ClientSessionRegistry,
}

impl ClientStats {
    pub(crate) fn new(
        id: ClientSessionId,
        capacity: usize,
        registry: ClientSessionRegistry,
    ) -> Self {
        Self {
            id,
            capacity,
            occupancy: AtomicUsize::new(0),
            dropped_events: AtomicU64::new(0),
            forgotten_states: AtomicU64::new(0),
            subscriptions: std::sync::Mutex::new(Vec::new()),
            registry,
        }
    }

    /// Record what the client lost: data events evicted on resume-buffer
    /// overflow, and owed states it will never be sent.
    pub(crate) fn record_lost(&self, lost: Lost) {
        if lost.events > 0 {
            self.dropped_events
                .fetch_add(lost.events, Ordering::Relaxed);
        }
        if lost.states > 0 {
            self.forgotten_states
                .fetch_add(lost.states, Ordering::Relaxed);
        }
    }

    /// Set the current resume-buffer occupancy.
    pub(crate) fn set_occupancy(&self, n: usize) {
        self.occupancy.store(n, Ordering::Relaxed);
    }

    /// Mirror the controller's current subscription set.
    pub(crate) fn set_subscriptions(&self, subs: Vec<(Instrument, EventKind)>) {
        if let Ok(mut slot) = self.subscriptions.lock() {
            *slot = subs;
        }
    }

    pub(crate) fn id(&self) -> ClientSessionId {
        self.id
    }

    /// A point-in-time [`datamancer_core::ResumeBufferSnapshot`] for this client.
    pub(crate) fn resume_buffer_snapshot(&self) -> datamancer_core::ResumeBufferSnapshot {
        datamancer_core::ResumeBufferSnapshot::new(
            self.capacity,
            self.occupancy.load(Ordering::Relaxed),
            self.dropped_events.load(Ordering::Relaxed),
        )
        .with_forgotten_states(self.forgotten_states.load(Ordering::Relaxed))
    }

    /// The current subscription set as serializable refs.
    pub(crate) fn subscription_refs(&self) -> Vec<SubscriptionRef> {
        self.subscriptions
            .lock()
            .map(|s| {
                s.iter()
                    .map(|(instrument, kind)| SubscriptionRef {
                        instrument: instrument.clone(),
                        kind: *kind,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }
}

impl Drop for ClientStats {
    fn drop(&mut self) {
        if let Ok(mut map) = self.registry.lock() {
            map.remove(&self.id);
        }
    }
}

// ---------------------------------------------------------------------------
// Fan-out (lives inside the authoritative controller)
// ---------------------------------------------------------------------------

/// What one lifetime of a subscription is owed: the `Gap` of the data it
/// lost, its last state and, once it has ended, its `Ended`. A lifetime runs
/// from a state to the `Ended` that closes it; what is owed after that end
/// belongs to the next lifetime of the pair.
#[derive(Default)]
struct Owing {
    pending: GapAndState<PendingGap, Kept>,
    end: Option<Kept>,
}

/// An owed state or end, and whether a dropped stream was sent it: one a
/// retaken stream is owed again. Replacing or forgetting one that was sent
/// is no miss; only one the consumer was never sent counts.
struct Kept {
    control: Control,
    sent_before: bool,
}

impl Kept {
    /// One the consumer was never sent.
    fn fresh(control: Control) -> Self {
        Self {
            control,
            sent_before: false,
        }
    }

    /// One a dropped stream was sent.
    fn sent(control: Control) -> Self {
        Self {
            control,
            sent_before: true,
        }
    }

    /// Whether dropping `kept` misses one the consumer was never sent.
    fn missed(kept: Option<Self>) -> bool {
        kept.is_some_and(|kept| !kept.sent_before)
    }
}

impl Owing {
    /// Replace the owed end with `end`; whether the replaced one was never
    /// sent.
    fn replace_end(&mut self, end: Option<Control>) -> bool {
        Kept::missed(std::mem::replace(&mut self.end, end.map(Kept::fresh)))
    }

    fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.end.is_none()
    }

    fn len(&self) -> usize {
        self.pending.len() + usize::from(self.end.is_some())
    }
}

/// A pending `Gap` and an owed state, in the order they go out
/// ([`Lifetime`] states the order).
#[derive(Default)]
pub(crate) enum GapAndState<G, S> {
    #[default]
    Neither,
    Gap(G),
    State(S),
    GapThenState(G, S),
    StateThenGap(S, G),
}

/// What a [`GapAndState`] hands out next.
pub(crate) enum Next<G, S> {
    Gap(G),
    State(S),
}

/// A pending loss that a later loss folds into.
pub(crate) trait Widen {
    fn widen(&mut self, more: Self);
}

impl<G, S> GapAndState<G, S> {
    /// `gap`, then `state`.
    fn gap_then_state(gap: Option<G>, state: Option<S>) -> Self {
        match (gap, state) {
            (None, None) => Self::Neither,
            (Some(gap), None) => Self::Gap(gap),
            (None, Some(state)) => Self::State(state),
            (Some(gap), Some(state)) => Self::GapThenState(gap, state),
        }
    }

    /// Owe `state` after any pending `Gap`; the state it replaces.
    pub(crate) fn owe_state(&mut self, state: S) -> Option<S> {
        let (gap, replaced) = self.take_both();
        *self = Self::gap_then_state(gap, Some(state));
        replaced
    }

    /// Owe `state` ahead of any pending `Gap`; the state it replaces.
    fn owe_state_first(&mut self, state: S) -> Option<S> {
        let (gap, replaced) = self.take_both();
        *self = match gap {
            Some(gap) => Self::StateThenGap(state, gap),
            None => Self::State(state),
        };
        replaced
    }

    pub(crate) fn take_state(&mut self) -> Option<S> {
        let (gap, state) = self.take_both();
        *self = Self::gap_then_state(gap, None);
        state
    }

    /// Take what goes out next.
    pub(crate) fn take_next(&mut self) -> Option<Next<G, S>> {
        match std::mem::take(self) {
            Self::Neither => None,
            Self::Gap(gap) => Some(Next::Gap(gap)),
            Self::State(state) => Some(Next::State(state)),
            Self::GapThenState(gap, state) => {
                *self = Self::State(state);
                Some(Next::Gap(gap))
            }
            Self::StateThenGap(state, gap) => {
                *self = Self::Gap(gap);
                Some(Next::State(state))
            }
        }
    }

    pub(crate) fn gap(&self) -> Option<&G> {
        match self {
            Self::Gap(gap) | Self::GapThenState(gap, _) | Self::StateThenGap(_, gap) => Some(gap),
            Self::Neither | Self::State(_) => None,
        }
    }

    pub(crate) fn state(&self) -> Option<&S> {
        match self {
            Self::State(state) | Self::GapThenState(_, state) | Self::StateThenGap(state, _) => {
                Some(state)
            }
            Self::Neither | Self::Gap(_) => None,
        }
    }

    #[cfg(test)]
    pub(crate) fn into_gap(mut self) -> Option<G> {
        self.take_both().0
    }

    pub(crate) fn is_empty(&self) -> bool {
        matches!(self, Self::Neither)
    }

    fn len(&self) -> usize {
        usize::from(self.gap().is_some()) + usize::from(self.state().is_some())
    }

    fn take_both(&mut self) -> (Option<G>, Option<S>) {
        match std::mem::take(self) {
            Self::Neither => (None, None),
            Self::Gap(gap) => (Some(gap), None),
            Self::State(state) => (None, Some(state)),
            Self::GapThenState(gap, state) | Self::StateThenGap(state, gap) => {
                (Some(gap), Some(state))
            }
        }
    }
}

impl<G: Widen, S> GapAndState<G, S> {
    /// Fold `more` into the pending `Gap`, or raise it, after any owed
    /// state.
    pub(crate) fn owe_gap(&mut self, more: G) {
        *self = match std::mem::take(self) {
            Self::Neither => Self::Gap(more),
            Self::State(state) => Self::StateThenGap(state, more),
            Self::Gap(mut gap) => {
                gap.widen(more);
                Self::Gap(gap)
            }
            Self::GapThenState(mut gap, state) => {
                gap.widen(more);
                Self::GapThenState(gap, state)
            }
            Self::StateThenGap(state, mut gap) => {
                gap.widen(more);
                Self::StateThenGap(state, gap)
            }
        };
    }
}

/// One lifetime of a subscription, by what the consumer was told of it,
/// which sets the order it is owed in.
///
/// The order is the client's own: the contract in [`crate::resume`]
/// promises only what a consumer can observe, and this order keeps those
/// promises without being one of them. It turns on what a stream was sent
/// of the lifetime, which the consumer cannot see. The tests that pin it
/// test this behaviour; a change here is a change to them, not to the
/// contract, as long as the guarantees still hold.
enum Lifetime {
    /// The consumer may already know its state: it fell behind on a stream
    /// it is reading (its channel full), and that stream was sent the state
    /// or anything under it. Owed: once it has ended, its `Gap`, then its
    /// `Ended` (the latest state goes untold, [`Lifetime::take_state_at_end`]);
    /// while open, its latest state and its `Gap`. With no `Gap` pending
    /// from before the latest state, loss after it goes after it, since it
    /// happened under it: a consumer that drains slowly while data keeps
    /// overflowing learns the state before the later loss. A `Gap` pending
    /// from before the latest state goes ahead of it, as one widened `Gap`
    /// that also covers any loss after it.
    Told(Owing),
    /// The consumer has been told nothing of it: a stream never taken, or a
    /// lifetime begun after an end it is owed. Owed: its latest state, then
    /// its `Gap`, then its `Ended`. One that lost nothing and ended goes as
    /// its end alone, and behind an `Ended` still owed it folds into it: one
    /// `Ended`, the newer, goes for both ([`Owed::owe_end`]). Once the
    /// `Ended` it is owed behind is sent, it is a [`Lifetime::Queued`]: its
    /// end would follow that one with nothing between.
    Untold(Owing),
    /// Owed again to a retaken stream ([`SentTo::owed_again`]), the dropped
    /// stream having been sent anything of it: its `Gap { span: None }`,
    /// then its latest state, told even when it has ended, then its
    /// `Ended`. With no state of it sent, only a repeated `Gap` after it had
    /// ended, there is no state to tell: `Gap`, then `Ended`.
    Rejoined(Owing),
    /// Its first state was queued by the client ([`Owed::queue`]), with
    /// nothing owed before it: the `Pending` of a subscribe it accepted, or
    /// the state of a lifetime it ends itself (on unsubscribe, say) that the
    /// stream was told none of. So is an untold lifetime once the `Ended` it
    /// was owed behind is sent ([`Owed::next`]): nothing is owed before it
    /// any more. The lifetime's state goes ahead of its `Ended`, never
    /// folded into it.
    Queued(Owing),
}

impl Lifetime {
    fn owing(&self) -> &Owing {
        match self {
            Self::Told(owing)
            | Self::Untold(owing)
            | Self::Rejoined(owing)
            | Self::Queued(owing) => owing,
        }
    }

    fn owing_mut(&mut self) -> &mut Owing {
        match self {
            Self::Told(owing)
            | Self::Untold(owing)
            | Self::Rejoined(owing)
            | Self::Queued(owing) => owing,
        }
    }

    /// Owe `state`; the state it replaces.
    fn owe_state(&mut self, state: Kept) -> Option<Kept> {
        match self {
            Self::Untold(owing) | Self::Queued(owing) => owing.pending.owe_state_first(state),
            Self::Told(owing) | Self::Rejoined(owing) => owing.pending.owe_state(state),
        }
    }

    /// Take the owed state an end owed now leaves untold.
    fn take_state_at_end(&mut self) -> Option<Kept> {
        match self {
            Self::Told(owing) => owing.pending.take_state(),
            Self::Untold(owing) if owing.pending.gap().is_none() => owing.pending.take_state(),
            Self::Untold(_) | Self::Rejoined(_) | Self::Queued(_) => None,
        }
    }
}

/// What one subscription is owed past a full channel or a detached ring,
/// per lifetime of the subscription, oldest first; every lifetime but the
/// last has ended.
///
/// Each lifetime goes out whole, in [`Lifetime`]'s order, before the next:
/// what is owed after an `Ended` follows that end. The next event the
/// stream would have been sent follows what is owed.
#[derive(Default)]
struct Owed {
    lifetimes: VecDeque<Lifetime>,
    /// Owed states a told lifetime's end left untold that the consumer was
    /// never sent.
    untold: u64,
}

impl Owed {
    /// Nothing owed yet to a consumer that has been told the subscription's
    /// current lifetime: what it is owed next continues that lifetime.
    fn told() -> Self {
        Self {
            lifetimes: VecDeque::from([Lifetime::Told(Owing::default())]),
            ..Self::default()
        }
    }

    /// Owe `ev`, which did not reach the consumer: a state is owed to its
    /// lifetime, data and a `Gap` fold into its lifetime's `Gap`, and any
    /// other control is not the subscription's to be owed. Returns how many
    /// owed states it replaced that the consumer was never sent: it will
    /// not be told those.
    fn owe(&mut self, ev: &MarketEvent) -> u64 {
        if let MarketEvent::Control(
            control @ Control {
                kind: ControlKind::Stream { .. },
                ..
            },
        ) = ev
        {
            if is_end(control) {
                self.owe_end(control.clone())
            } else {
                self.owe_state(control.clone())
            }
        } else {
            if let Some((subscription, span)) = gap_coords(ev) {
                self.owe_gap(PendingGap { subscription, span });
            }
            0
        }
    }

    /// The lifetime still open; when the last has ended, a new one, which
    /// the consumer has not been told.
    fn open(&mut self) -> &mut Lifetime {
        if self
            .lifetimes
            .back()
            .is_none_or(|last| last.owing().end.is_some())
        {
            self.lifetimes.push_back(Lifetime::Untold(Owing::default()));
        }
        self.lifetimes.back_mut().expect("just ensured")
    }

    fn owe_gap(&mut self, more: PendingGap) {
        self.open().owing_mut().pending.owe_gap(more);
    }

    fn owe_state(&mut self, state: Control) -> u64 {
        u64::from(Kept::missed(self.open().owe_state(Kept::fresh(state))))
    }

    /// Close the open lifetime with `end`. One left with nothing owed folds
    /// its end into the end before it, when one is owed.
    fn owe_end(&mut self, end: Control) -> u64 {
        let Some(last) = self.lifetimes.back_mut() else {
            self.lifetimes.push_back(Lifetime::Untold(Owing {
                end: Some(Kept::fresh(end)),
                ..Owing::default()
            }));
            return 0;
        };
        if last.owing().end.is_some() {
            return u64::from(last.owing_mut().replace_end(Some(end)));
        }
        let missed = u64::from(Kept::missed(last.take_state_at_end()));
        let last = last.owing_mut();
        let forgotten = if last.pending.gap().is_some() {
            self.untold += missed;
            0
        } else {
            missed
        };
        if last.is_empty() && self.lifetimes.len() > 1 {
            self.lifetimes.pop_back();
        }
        let last = self.lifetimes.back_mut().expect("one is left").owing_mut();
        forgotten + u64::from(last.replace_end(Some(end)))
    }

    /// Queue `control`, a state the client tells of a lifetime itself, its
    /// opening `Pending` or one ahead of its end, or that end. Returns how
    /// many states it folded that the consumer was never sent.
    fn queue(&mut self, control: Control) -> u64 {
        if is_end(&control) {
            self.owe_end(control)
        } else if self.lifetimes.is_empty() {
            self.lifetimes.push_back(Lifetime::Queued(Owing {
                pending: GapAndState::State(Kept::fresh(control)),
                end: None,
            }));
            0
        } else {
            self.owe_state(control)
        }
    }

    /// Close what is owed ahead of an `Ended` that is not owed but follows
    /// it, as [`Self::owe_end`] would, keeping no end of its own in front of
    /// that one. Returns how many owed states and ends it dropped that the
    /// consumer was never sent.
    fn close_before_end(&mut self) -> u64 {
        let mut forgotten = 0;
        while let Some(last) = self.lifetimes.back_mut() {
            forgotten += u64::from(Kept::missed(last.take_state_at_end()));
            let last = last.owing_mut();
            forgotten += u64::from(last.replace_end(None));
            if !last.is_empty() {
                break;
            }
            self.lifetimes.pop_back();
        }
        forgotten
    }

    /// Drop the state the open lifetime owes when it is `sent`, the last
    /// state the consumer was sent, of that same told lifetime: a state is
    /// sent only when it changes. Its pending `Gap` is still owed.
    fn drop_told_state(&mut self, sent: SubscriptionState) {
        let Some(Lifetime::Told(owing)) = self.lifetimes.back_mut() else {
            return;
        };
        if owing.end.is_none()
            && owing
                .pending
                .state()
                .is_some_and(|kept| control_state(&kept.control) == Some(sent))
        {
            owing.pending.take_state();
        }
    }

    /// How many events are owed.
    fn len(&self) -> usize {
        self.lifetimes.iter().map(|l| l.owing().len()).sum()
    }

    fn is_empty(&self) -> bool {
        self.lifetimes.iter().all(|l| l.owing().is_empty())
    }
}

impl Iterator for Owed {
    type Item = MarketEvent;

    /// Take the next owed event, in flush order. The lifetime is told once
    /// anything of it is (a rejoined one once its state is), and gone once
    /// its end is. An untold lifetime behind that end is then owed as a
    /// [`Lifetime::Queued`]: its state goes ahead of its own end, which
    /// would else follow the end just taken.
    fn next(&mut self) -> Option<MarketEvent> {
        let first = self.lifetimes.front_mut()?;
        let owing = first.owing_mut();
        let Some(next) = owing.pending.take_next() else {
            let end = owing.end.take()?;
            self.lifetimes.pop_front();
            if let Some(behind @ Lifetime::Untold(_)) = self.lifetimes.front_mut() {
                *behind = Lifetime::Queued(std::mem::take(behind.owing_mut()));
            }
            return Some(MarketEvent::Control(end.control));
        };
        let (ev, state_sent) = match next {
            Next::Gap(gap) => (gap.to_event(), false),
            Next::State(state) => (MarketEvent::Control(state.control), true),
        };
        if state_sent || matches!(first, Lifetime::Untold(_) | Lifetime::Queued(_)) {
            *first = Lifetime::Told(std::mem::take(first.owing_mut()));
        }
        Some(ev)
    }
}

/// A referrer's bounded channel plus what a full channel left owed to it:
/// its subscription's [`Owed`], which goes out ahead of its next event once
/// the channel has room.
struct Referrer {
    tx: mpsc::Sender<MarketEvent>,
    owed: Owed,
    /// This referrer does not pace a replay.
    unpaced: bool,
    /// The replay's current wait is on this referrer.
    blocking: bool,
    /// How long the replay has waited on this referrer since it last freed a
    /// slot.
    stalled: Duration,
    /// How long, in all, the replay has waited on this referrer while another
    /// referrer had room.
    held_back: Duration,
    /// Its channel's free slots when the replay's current wait began.
    free_at_wait: usize,
    /// It joined unseeded while the seed was pending; [`FanOut::seed_settled`]
    /// ends the wait. Meanwhile its loss widens into the one pending `Gap`
    /// of its lifetime, told after the state it joined at.
    awaits_seed: bool,
    /// The last state it was sent, if any: at its add, or since.
    sent_state: Option<SubscriptionState>,
    /// Owed states it forgot that its consumer was never sent. The client
    /// behind it adds them to its `forgotten_states` as it reads its
    /// substream; a taker of the session with no client behind it leaves
    /// them uncounted.
    forgotten: Arc<AtomicU64>,
}

impl Referrer {
    fn new(tx: mpsc::Sender<MarketEvent>) -> Self {
        Self {
            tx,
            owed: Owed::told(),
            unpaced: false,
            blocking: false,
            stalled: Duration::ZERO,
            held_back: Duration::ZERO,
            free_at_wait: 0,
            awaits_seed: false,
            sent_state: None,
            forgotten: Arc::default(),
        }
    }

    /// Whether anything is owed to it.
    fn owes(&self) -> bool {
        !self.owed.is_empty()
    }

    /// Slots the next event takes: its own, and one for each event still
    /// owed.
    fn slots_needed(&self) -> usize {
        1 + self.owed.len()
    }

    /// Record `ev`, which the full channel refused (see [`Owed::owe`]); a
    /// state owed back to the one it was last sent is owed no more. The
    /// owed states it forgets, at once or left untold by an end, count in
    /// [`Self::forgotten`]: what is owed here is never drained by a ring.
    /// Returns how many data events it lost: data folds into the owed
    /// `Gap`, and the consumer never reads it.
    fn owe(&mut self, ev: &MarketEvent) -> u64 {
        let forgotten = self.owed.owe(ev) + std::mem::take(&mut self.owed.untold);
        if forgotten > 0 {
            self.forgotten.fetch_add(forgotten, Ordering::Relaxed);
        }
        if let Some(sent) = self.sent_state {
            self.owed.drop_told_state(sent);
        }
        u64::from(matches!(
            ev,
            MarketEvent::Trade(_) | MarketEvent::Quote(_) | MarketEvent::Bar(_)
        ))
    }

    /// Whether what is owed to it can go out: not while it waits on the
    /// seed.
    fn flushes(&self) -> bool {
        !self.awaits_seed && self.owes()
    }

    /// Send what is owed, in flush order (see [`Owed`]), until nothing is
    /// or the channel refuses.
    fn send_owed(&mut self) -> std::result::Result<(), Refused> {
        while !self.owed.is_empty() {
            let permit = self.tx.try_reserve()?;
            let Some(ev) = self.owed.next() else {
                break;
            };
            if let Some((_, state)) = stream_state(&ev) {
                self.sent_state = Some(state);
            }
            permit.send(ev);
        }
        Ok(())
    }

    /// Note `ev` as sent to it: a state becomes the one it was last sent.
    fn note_sent(&mut self, ev: &MarketEvent) {
        if let Some((_, state)) = stream_state(ev) {
            self.sent_state = Some(state);
        }
    }

    /// Whether its channel is short of the slots the next event takes.
    fn short(&self) -> bool {
        self.tx.capacity() < self.slots_needed()
    }
}

/// Accumulated, undelivered loss for one backed-up referrer. `FanOut` is
/// per-`(instrument, kind)`, so this is a single subscription's span.
struct PendingGap {
    subscription: SubscriptionRef,
    /// `None` once a loss of unknown span is folded in.
    span: Option<GapSpan>,
}

impl Widen for PendingGap {
    fn widen(&mut self, more: Self) {
        widen(&mut self.span, more.span);
    }
}

impl PendingGap {
    fn to_event(&self) -> MarketEvent {
        gap_event(self.subscription.clone(), self.span.clone())
    }
}

/// The `Gap` of `subscription`, raised now by the wall clock: a fan-out
/// serves a live session, and the span alone carries source time.
fn gap_event(subscription: SubscriptionRef, span: Option<GapSpan>) -> MarketEvent {
    MarketEvent::Control(Control {
        at: wall_clock_ts(),
        kind: ControlKind::Gap { subscription, span },
    })
}

/// Extract `(subscription, span)` for an event that can be represented as a
/// subscription's `Gap`. Data events span `[ts, ts+1)`; an already-`Gap`
/// control contributes its embedded span. Other controls return `None`.
fn gap_coords(ev: &MarketEvent) -> Option<(SubscriptionRef, Option<GapSpan>)> {
    match ev {
        MarketEvent::Control(Control {
            kind: ControlKind::Gap { subscription, span },
            ..
        }) => Some((subscription.clone(), span.clone())),
        MarketEvent::Trade(_) | MarketEvent::Quote(_) | MarketEvent::Bar(_) => {
            let subscription = data_subscription(ev)?;
            let ts = data_source_ts(ev)?;
            Some((
                subscription,
                Some(GapSpan::new(ts, Timestamp(ts.0.saturating_add(1)))),
            ))
        }
        _ => None,
    }
}

/// Why a referrer's channel refused a send.
enum Refused {
    Full,
    Closed,
}

impl<T> From<mpsc::error::TrySendError<T>> for Refused {
    fn from(e: mpsc::error::TrySendError<T>) -> Self {
        match e {
            mpsc::error::TrySendError::Full(_) => Self::Full,
            mpsc::error::TrySendError::Closed(_) => Self::Closed,
        }
    }
}

/// The authoritative controller's consumer-facing side: one bounded channel per
/// referrer. The controller **`try_send`s** so a slow/wedged referrer never
/// stalls the provider, and its co-subscribers only within the rules below. A
/// referrer that closes its channel is removed. A referrer whose bounded channel
/// is full is owed what it missed ([`Owed`]): a dropped data event folds
/// into its lifetime's pending `Gap`, and a dropped state is kept until a
/// newer one of its lifetime replaces it (see [`Owed::owe`]).
/// What is owed reaches it ahead of its next event: in the live phase as
/// soon as its channel has room, during a replay ahead of the next replayed
/// event.
///
/// A backfill's replay comes at fetch speed, so the controller paces it:
///
/// 1. A replay, history or seam flush, sends only when every pacing referrer
///    has room.
/// 2. A referrer stops pacing on either of two 30 s clocks
///    ([`next_wait`](Self::next_wait)). One counts the time since it last freed
///    a slot. The other sums the waits on it that began with another referrer
///    already having room, and nothing resets it. Both belong to the referrer,
///    so a resubscribe, which adds a new one, starts again from zero.
/// 3. A seam flush that has lost a whole ring stops pacing for referrers full at
///    that moment ([`stop_pacing_full`](Self::stop_pacing_full)).
///
/// A referrer that stops pacing gets a `Gap`.
pub(crate) struct FanOut {
    subscribers: HashMap<SubscriberId, Referrer>,
    /// Referrers sent the subscription's `Ended`, their channels dropped so
    /// that `Ended` is the last message each gets; their places are kept
    /// until they leave.
    ended: HashSet<SubscriberId>,
    /// Ends a [`next_wait`](Self::next_wait) when the referrers pacing a replay
    /// change.
    pacers_changed: Arc<Notify>,
    /// Some referrer had room when the replay's current wait began.
    room_at_wait: bool,
    /// The subscription's current state: the last `Stream` control
    /// delivered, sent to each new subscriber first so its stream opens with
    /// the state.
    state: Option<MarketEvent>,
    /// Set once the first subscriber is added. Distinguishes "never had a
    /// subscriber yet" (do not tear down) from "last subscriber left".
    had_subscriber: bool,
    /// A referrer may be owed a `Gap` or a control (see [`Self::owed_room`]).
    owing: bool,
}

impl FanOut {
    pub(crate) fn new() -> Self {
        Self {
            subscribers: HashMap::new(),
            ended: HashSet::new(),
            pacers_changed: Arc::new(Notify::new()),
            room_at_wait: false,
            state: None,
            had_subscriber: false,
            owing: false,
        }
    }

    /// A fan-out whose first referrer, the creator of the session of the
    /// pair `(instrument, kind)`, is queued the subscription's opening
    /// `state`: its first event, before any history. Returned with that
    /// referrer's forgotten-state count (see [`Self::add`]).
    pub(crate) fn opened(
        id: SubscriberId,
        sender: mpsc::Sender<MarketEvent>,
        (instrument, kind): &(Instrument, EventKind),
        state: SubscriptionState,
    ) -> (Self, Arc<AtomicU64>) {
        let mut fanout = Self::new();
        let forgotten = fanout.add(id, sender, false);
        fanout.fanout(&MarketEvent::Control(Control {
            at: wall_clock_ts(),
            kind: ControlKind::Stream {
                subscription: SubscriptionRef {
                    instrument: instrument.clone(),
                    kind: *kind,
                },
                state,
            },
        }));
        (fanout, forgotten)
    }

    /// Add a referrer, sending it the subscription's current state first.
    /// One that `awaits_seed` is passed nothing further until
    /// [`Self::seed_settled`] sends it what it was owed meanwhile. Returns
    /// the count of owed states it forgets that it was never sent.
    pub(crate) fn add(
        &mut self,
        id: SubscriberId,
        sender: mpsc::Sender<MarketEvent>,
        awaits_seed: bool,
    ) -> Arc<AtomicU64> {
        self.had_subscriber = true;
        if let Some(state) = &self.state {
            let _ = sender.try_send(state.clone());
        }
        let referrer = Referrer {
            awaits_seed,
            sent_state: self.current_state(),
            ..Referrer::new(sender)
        };
        let forgotten = referrer.forgotten.clone();
        self.subscribers.insert(id, referrer);
        self.pacers_changed.notify_one();
        self.close_ended();
        forgotten
    }

    /// Once the subscription has ended, drop the channel of every referrer
    /// sent its `Ended`, keeping its place: nothing follows an `Ended`, and
    /// the closed channel tells the referrer so.
    fn close_ended(&mut self) {
        if self.current_state() != Some(SubscriptionState::Ended) {
            return;
        }
        let sent: Vec<SubscriberId> = self
            .subscribers
            .iter()
            .filter(|(_, r)| !r.awaits_seed && !r.owes())
            .map(|(id, _)| *id)
            .collect();
        for id in sent {
            self.subscribers.remove(&id);
            self.ended.insert(id);
        }
    }

    /// The seed was delivered, resolved empty, or is about to be beaten by a
    /// data event: every referrer that waited is sent what it is owed.
    pub(crate) fn seed_settled(&mut self) {
        for referrer in self.subscribers.values_mut() {
            if !std::mem::take(&mut referrer.awaits_seed) {
                continue;
            }
            if matches!(referrer.send_owed(), Err(Refused::Full)) {
                self.owing = true;
            }
        }
        self.close_ended();
    }

    /// Charge `waited` to the referrers the last wait was blocked on and stop
    /// those that reach `limit` on either clock from pacing: its stall, which
    /// a slot freed during the wait clears, and its held-back time, charged
    /// when another referrer had room as the wait began and never cleared.
    /// `None` when every pacing referrer has room.
    ///
    /// Otherwise the next wait, blocked on the pacing referrers short of room.
    /// It resolves when a referrer short of room gets it, pacing or not, when
    /// the referrers pacing the replay change, or when a blocking referrer
    /// reaches `limit`. Any of those can change whom the replay waits on, so
    /// the caller asks again.
    pub(crate) fn next_wait(
        &mut self,
        waited: Duration,
        limit: Duration,
    ) -> Option<impl Future<Output = ()> + Send + 'static> {
        let room_at_wait = std::mem::take(&mut self.room_at_wait);
        let mut pacer_short = false;
        for referrer in self.subscribers.values_mut() {
            let free = referrer.tx.capacity();
            let short = free < referrer.slots_needed();
            if referrer.blocking {
                if free > referrer.free_at_wait {
                    referrer.stalled = Duration::ZERO;
                } else {
                    referrer.stalled += waited;
                }
                if room_at_wait {
                    referrer.held_back += waited;
                }
                referrer.unpaced |= referrer.stalled >= limit || referrer.held_back >= limit;
            }
            let closed = referrer.tx.is_closed();
            self.room_at_wait |= !closed && !short;
            referrer.blocking = !closed && short;
            referrer.free_at_wait = free;
            pacer_short |= referrer.blocking && !referrer.unpaced;
        }
        if !pacer_short {
            for referrer in self.subscribers.values_mut() {
                referrer.blocking = false;
            }
            return None;
        }
        let short: Vec<_> = self
            .subscribers
            .values()
            .filter(|r| r.blocking)
            .map(|r| (r.tx.clone(), r.slots_needed()))
            .collect();
        for referrer in self.subscribers.values_mut() {
            referrer.blocking &= !referrer.unpaced;
        }
        let timer = self
            .subscribers
            .values()
            .filter(|r| r.blocking)
            .map(|r| {
                let held_back = if self.room_at_wait {
                    r.held_back
                } else {
                    Duration::ZERO
                };
                limit.saturating_sub(r.stalled.max(held_back))
            })
            .min();
        let pacers_changed = self.pacers_changed.clone();
        Some(async move {
            let mut room: FuturesUnordered<_> = short
                .iter()
                .map(|(tx, slots)| tx.reserve_many(*slots))
                .collect();
            tokio::select! {
                _ = room.next() => {}
                () = pacers_changed.notified() => {}
                () = tokio::time::sleep(timer.unwrap_or_default()), if timer.is_some() => {}
            }
        })
    }

    /// A wait that ends when a referrer owed a `Gap` or a control has room for
    /// one event; `None` when nothing is owed. The caller then calls
    /// [`Self::flush_owed`].
    pub(crate) fn owed_room(&mut self) -> Option<impl Future<Output = ()> + Send + 'static> {
        if !self.owing {
            return None;
        }
        let owing: Vec<_> = self
            .subscribers
            .values()
            .filter(|r| r.flushes())
            .map(|r| r.tx.clone())
            .collect();
        if owing.is_empty() {
            self.owing = false;
            return None;
        }
        Some(async move {
            let mut room: FuturesUnordered<_> = owing.iter().map(mpsc::Sender::reserve).collect();
            room.next().await;
        })
    }

    /// Send each referrer what it is owed, as far as its channel has room.
    pub(crate) fn flush_owed(&mut self) {
        let mut dead: Vec<SubscriberId> = Vec::new();
        for (id, r) in &mut self.subscribers {
            if r.flushes() && matches!(r.send_owed(), Err(Refused::Closed)) {
                dead.push(*id);
            }
        }
        for id in dead {
            self.subscribers.remove(&id);
        }
        self.owing = self.subscribers.values().any(Referrer::flushes);
        self.close_ended();
    }

    /// Referrers full now stop pacing this session's replay.
    pub(crate) fn stop_pacing_full(&mut self) {
        for referrer in self.subscribers.values_mut() {
            referrer.unpaced |= referrer.short();
        }
        self.pacers_changed.notify_one();
    }

    pub(crate) fn remove(&mut self, id: SubscriberId) {
        self.subscribers.remove(&id);
        self.ended.remove(&id);
        self.pacers_changed.notify_one();
    }

    /// Remove every referrer whose receiver is gone.
    pub(crate) fn remove_closed(&mut self) {
        let before = self.subscribers.len();
        self.subscribers.retain(|_, r| !r.tx.is_closed());
        if self.subscribers.len() != before {
            self.pacers_changed.notify_one();
        }
    }

    /// True once a subscriber has been added and the fan-out is now empty —
    /// the refcounted-teardown trigger.
    pub(crate) fn should_teardown(&self) -> bool {
        self.had_subscriber && self.subscribers.is_empty() && self.ended.is_empty()
    }

    /// Number of attached referrers — the true subscriber count (the registry
    /// `Arc` strong count over-counts).
    pub(crate) fn subscriber_count(&self) -> usize {
        self.subscribers.len() + self.ended.len()
    }

    /// The subscription's current state: the last one fanned out.
    pub(crate) fn current_state(&self) -> Option<SubscriptionState> {
        self.state
            .as_ref()
            .and_then(stream_state)
            .map(|(_, state)| state)
    }

    /// Deliver one fully-stamped event to every referrer, holding a `Stream`
    /// control as the subscription's current state (see [`Self::state`]).
    /// A referrer waiting on the seed is owed a `Gap` or a state, and passed
    /// nothing.
    /// Removes any referrer whose channel has closed. Returns how many data
    /// events full channels lost, summed over referrers.
    pub(crate) fn fanout(&mut self, ev: &MarketEvent) -> u64 {
        if let MarketEvent::Control(Control {
            kind: ControlKind::Stream { .. },
            ..
        }) = ev
        {
            self.state = Some(ev.clone());
        }
        let mut dead: Vec<SubscriberId> = Vec::new();
        let mut lost = 0;
        for (id, r) in &mut self.subscribers {
            if r.awaits_seed {
                if matches!(
                    ev,
                    MarketEvent::Control(Control {
                        kind: ControlKind::Gap { .. } | ControlKind::Stream { .. },
                        ..
                    })
                ) {
                    r.owe(ev);
                }
                continue;
            }
            // What a full channel left owed goes first. If the channel is still
            // full, this event is owed too, and nothing waits: neither a
            // co-subscriber nor the provider stalls on a slow referrer.
            if r.owes() {
                match r.send_owed() {
                    Ok(()) => {}
                    Err(Refused::Full) => {
                        lost += r.owe(ev);
                        self.owing = true;
                        continue;
                    }
                    Err(Refused::Closed) => {
                        dead.push(*id);
                        continue;
                    }
                }
            }
            match r.tx.try_send(ev.clone()) {
                Ok(()) => r.note_sent(ev),
                Err(mpsc::error::TrySendError::Full(_)) => {
                    lost += r.owe(ev);
                    self.owing = true;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => dead.push(*id),
            }
        }
        for id in dead {
            self.subscribers.remove(&id);
        }
        self.close_ended();
        lost
    }
}

// ---------------------------------------------------------------------------
// Per-client resume ring (per-instrument gap accounting)
// ---------------------------------------------------------------------------

/// One affected subscription's eviction record on flush: `(subscription,
/// span)`.
#[cfg(test)]
type SubscriptionGap = (SubscriptionRef, Option<GapSpan>);

/// The drained contents of a [`ClientRing`]: per-subscription gaps and the
/// surviving events.
#[cfg(test)]
type RingParts = (Vec<SubscriptionGap>, VecDeque<MarketEvent>);

/// The subscription and state of `ev`, if it is a `Stream` control.
fn stream_state(ev: &MarketEvent) -> Option<(&SubscriptionRef, SubscriptionState)> {
    match ev {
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

/// The state `control` tells, if it is a `Stream` control.
fn control_state(control: &Control) -> Option<SubscriptionState> {
    match control.kind {
        ControlKind::Stream { state, .. } => Some(state),
        _ => None,
    }
}

/// Whether `control` is a subscription's `Ended` state.
fn is_end(control: &Control) -> bool {
    matches!(
        control.kind,
        ControlKind::Stream {
            state: SubscriptionState::Ended,
            ..
        }
    )
}

/// What a client lost while it was behind, counted apart: the data events
/// it missed, and the owed states it will never be sent.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Lost {
    /// Data events (trades, quotes, bars) evicted before delivery.
    pub(crate) events: u64,
    /// Owed states replaced or closed before they were sent.
    pub(crate) states: u64,
}

impl Lost {
    fn events(events: u64) -> Self {
        Self { events, states: 0 }
    }

    fn states(states: u64) -> Self {
        Self { events: 0, states }
    }
}

impl std::ops::AddAssign for Lost {
    fn add_assign(&mut self, other: Self) {
        self.events += other.events;
        self.states += other.states;
    }
}

/// Bounded per-client FIFO with **per-subscription** loss accounting.
///
/// A single per-client ring backs the multiplexed stream, but overflow must not
/// conflate losses across subscriptions: what it evicts is owed to its own
/// subscription ([`Owed`]). Evicted data, or an evicted `ControlKind::Gap`,
/// extends the subscription's pending `Gap`, which records the first-evicted
/// `seq` (the hole start). An evicted `Stream` state is not lost: the ring
/// keeps, per lifetime of the subscription, its last state and its `Ended`.
/// Other evicted controls are gone.
///
/// On flush each subscription is handed what it is owed, lifetime by
/// lifetime in [`Lifetime`]'s order, the subscriptions in the order they were
/// first owed; then the survivors follow in arrival order. Nothing is
/// renumbered (events are already source-stamped). A ring behind a dropped
/// stream starts owing what a retaken stream is owed again for it
/// ([`SentTo::owed_again`]); for a subscription the dropped stream was sent
/// nothing of, the ring's first lifetime is one the consumer has not been
/// told, so it opens with its state.
///
/// A kept state that lost no data is forgotten once the `Ended` state that
/// ended its lifetime has reached the ring: when the ring evicts that end,
/// or still holds it at the flush with none of the subscription's events
/// ahead of it. A later subscription of the pair starts its `seq` over, and
/// the ended one's state must not open it; data that survives is handed over
/// after its own state. An end, kept or surviving, is handed over unless it
/// follows a kept end with nothing owed between them: it folds into that
/// one. What was kept after it comes after it.
pub(crate) struct ClientRing {
    capacity: usize,
    buf: VecDeque<MarketEvent>,
    /// What each subscription is owed by the ring's evictions.
    owed: HashMap<SubscriptionRef, Owed>,
    /// The subscriptions in `owed`, in the order they were first owed.
    order: Vec<SubscriptionRef>,
}

impl ClientRing {
    /// A ring for a consumer that has been told nothing.
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            buf: VecDeque::new(),
            owed: HashMap::new(),
            order: Vec::new(),
        }
    }

    /// A ring behind a dropped stream that was `sent` what it was: it starts
    /// owing each subscription what a retaken stream is owed again for it.
    fn after(capacity: usize, sent: Sent) -> Self {
        let mut ring = Self::new(capacity);
        for (subscription, sent) in sent.take() {
            let owed = sent.owed_again(&subscription);
            if !owed.is_empty() {
                ring.order.push(subscription.clone());
                ring.owed.insert(subscription, owed);
            }
        }
        ring
    }

    /// A ring for a consumer told the current lifetime of each of
    /// `subscriptions`, owing nothing of it yet.
    #[cfg(test)]
    fn told(capacity: usize, subscriptions: impl IntoIterator<Item = SubscriptionRef>) -> Self {
        let mut ring = Self::new(capacity);
        for subscription in subscriptions {
            ring.order.push(subscription.clone());
            ring.owed.insert(subscription, Owed::told());
        }
        ring
    }

    /// Push one event, evicting the oldest on overflow. Returns what the
    /// client lost by the eviction: nothing when nothing was evicted or the
    /// evicted event is a `Gap` or a `Stream` state the ring keeps for the
    /// flush; the evicted event when it is data; and the kept states it made
    /// the ring forget.
    pub(crate) fn push(&mut self, ev: MarketEvent) -> Lost {
        let lost = if self.buf.len() == self.capacity {
            self.buf
                .pop_front()
                .map_or(Lost::default(), |event| self.note_drop(&event))
        } else {
            Lost::default()
        };
        self.buf.push_back(ev);
        lost
    }

    /// Current buffered event count.
    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }

    /// Owe the evicted event to its subscription (see [`Owed::owe`]).
    ///
    /// Returns what the client lost by this eviction. A state that is the
    /// first its subscription keeps forgets none, since the flush still
    /// delivers it; one that replaces a kept one forgets the older, and an
    /// end also forgets the kept state it made the ring forget. A `Gap`
    /// folds into the owed `Gap` and loses nothing. Any other event is
    /// itself lost.
    fn note_drop(&mut self, ev: &MarketEvent) -> Lost {
        let Some(subscription) = owed_to(ev) else {
            return Lost::events(1);
        };
        let owed = match self.owed.entry(subscription) {
            Entry::Occupied(owed) => owed.into_mut(),
            Entry::Vacant(vacant) => {
                self.order.push(vacant.key().clone());
                vacant.insert(Owed::default())
            }
        };
        let replaced = owed.owe(ev);
        match ev {
            MarketEvent::Control(Control {
                kind: ControlKind::Gap { .. },
                ..
            }) => Lost::default(),
            _ if stream_state(ev).is_some() => Lost::states(replaced),
            _ => Lost::events(1),
        }
    }

    /// What the ring hands a re-attaching consumer: what each subscription
    /// is owed, in flush order, then the survivors in arrival order. A `Gap`
    /// is handed over in the lifetime it was lost in: one of a subscription
    /// that ended while the client was detached goes out before that end,
    /// one of a later subscription of the pair after it.
    ///
    /// When a subscription's first survivor is an `Ended`, what is owed
    /// ahead of it is closed by it (see [`Owed::close_before_end`]): a kept
    /// state that lost no data opens nothing and is not handed over, nor is
    /// a kept end with nothing owed between it and that one. A kept state
    /// with its subscription's events surviving ahead of the end is that
    /// data's state, so it is handed over. Returns, beside the events, how
    /// many forgotten states the client has missed.
    fn drain(mut self) -> (VecDeque<MarketEvent>, u64) {
        let mut forgotten = 0;
        let mut seen = HashSet::new();
        for ev in &self.buf {
            let Some(subscription) = owed_to(ev) else {
                continue;
            };
            if seen.insert(subscription)
                && let Some((subscription, SubscriptionState::Ended)) = stream_state(ev)
                && let Some(owed) = self.owed.get_mut(subscription)
            {
                forgotten += owed.close_before_end();
            }
        }
        let mut drained = VecDeque::new();
        for subscription in &self.order {
            if let Some(owed) = self.owed.remove(subscription) {
                forgotten += owed.untold;
                drained.extend(owed);
            }
        }
        drained.extend(self.buf);
        (drained, forgotten)
    }

    /// `(gaps, events)`. Gaps are `(subscription, span)` in the order their
    /// subscriptions were first owed; events are the survivors in arrival
    /// order.
    #[cfg(test)]
    fn into_parts(mut self) -> RingParts {
        let gaps = self
            .order
            .iter()
            .filter_map(|subscription| self.owed.remove(subscription))
            .flat_map(|owed| {
                owed.lifetimes
                    .into_iter()
                    .filter_map(|mut l| std::mem::take(&mut l.owing_mut().pending).into_gap())
            })
            .map(|gap| (gap.subscription, gap.span))
            .collect();
        (gaps, self.buf)
    }
}

/// The subscription `ev` is about, which it is owed to when evicted: a
/// state's, a `Gap`'s or a data event's. `None` for another control, which
/// is not owed.
fn owed_to(ev: &MarketEvent) -> Option<SubscriptionRef> {
    match ev {
        MarketEvent::Control(control) => control.kind.subscription().cloned(),
        _ => data_subscription(ev),
    }
}

/// The subscription a data event belongs to.
fn data_subscription(ev: &MarketEvent) -> Option<SubscriptionRef> {
    let (instrument, kind) = match ev {
        MarketEvent::Trade(t) => (&t.instrument, EventKind::Trade),
        MarketEvent::Quote(q) => (&q.instrument, EventKind::Quote),
        MarketEvent::Bar(b) => (&b.instrument, EventKind::Bar(b.interval)),
        _ => return None,
    };
    Some(SubscriptionRef {
        instrument: instrument.clone(),
        kind,
    })
}

// ---------------------------------------------------------------------------
// Client controller (the multiplex)
// ---------------------------------------------------------------------------

/// Item type for an interleaved substream: a stamped event, then a terminal
/// `Ended` marker when the authoritative substream closes (so the controller can
/// distinguish a closed substream from a merely idle one).
enum SubMsg {
    Event(MarketEvent),
    Ended,
}

/// Commands to the [`ClientController`] task.
enum ClientCommand {
    Pair((Instrument, EventKind), PairCommand),
    Take(oneshot::Sender<Result<mpsc::Receiver<MarketEvent>>>),
    Subscriptions(oneshot::Sender<Vec<(Instrument, EventKind)>>),
    Close(oneshot::Sender<()>),
}

/// The client-facing delivery side: an attached consumer channel, or a detached
/// per-client resume ring buffering until the next take.
enum ClientSink {
    Attached(mpsc::Sender<MarketEvent>),
    Detached(ClientRing),
}

impl ClientSink {
    /// The taken stream's sender, unless the stream is gone.
    fn open_sender(&self) -> Option<&mpsc::Sender<MarketEvent>> {
        match self {
            Self::Attached(tx) if !tx.is_closed() => Some(tx),
            _ => None,
        }
    }
}

type SubStream = std::pin::Pin<Box<dyn futures::Stream<Item = SubMsg> + Send>>;

/// The multiplex task. Owns the subscription set, the interleave, the
/// per-client resume buffer, and what each subscription is owed.
///
/// A subscribe is checked here and opened by a task of its own
/// ([`Self::begin_subscribe`]), so an open that waits, on the pair's previous
/// session's teardown or on the provider, holds up no other pair. A command
/// for the pair being opened waits its turn behind the open
/// ([`Opening::queued`]). While its open is in flight a pair is in `opening`;
/// once it has opened, its [`Held`] is in `entries`. An ended subscription
/// being opened afresh is in both.
struct ClientController {
    dm: Datamancer,
    cmd_rx: mpsc::Receiver<ClientCommand>,
    streams: StreamMap<(Instrument, EventKind), SubStream>,
    /// One referrer guard per subscription; dropping it releases the
    /// referrer.
    entries: HashMap<(Instrument, EventKind), Held>,
    /// Per pair opened afresh while the substream of an ended lifetime is
    /// still routed, what waits behind it ([`Parked`]).
    parked: HashMap<(Instrument, EventKind), Parked>,
    /// The pairs whose open is in flight, each with one task in `opens`: at
    /// most [`default_buffer`] whose callers still wait.
    opening: HashMap<(Instrument, EventKind), Opening>,
    /// The opens in flight. Dropped with the controller, it aborts them, so
    /// no open outlives its client.
    opens: JoinSet<OpenReport>,
    /// The [`Opening::order`] of the next open.
    open_order: u64,
    sink: ClientSink,
    /// Events owed to the sink ahead of the substreams. The run loop delivers
    /// them as the sink has room.
    backlog: Backlog,
    ring_capacity: usize,
    routed: LastRouted,
    /// Per-client introspection state read by the diagnostics snapshot.
    stats: Arc<ClientStats>,
    /// Which subscriptions, and which of their lifetimes, the taken stream
    /// has been sent anything for. Dropped, it may have left any of it
    /// unread, and the next stream opens like a new joiner
    /// ([`SentTo::owed_again`]).
    sent: Sent,
}

/// Events owed to the sink ahead of the substreams, in the order they go
/// out: a drained ring and `SessionClosing`, and, per subscription, the
/// client-local states and `Ended`s queued for it, owed as [`Owed`] folds
/// them, at the place the first of them was queued.
///
/// Folding keeps what is queued bounded by the subscriptions, not by how
/// often they are opened and ended: every `Ended` is owed, folded so, and so
/// is the state queued ahead of it when the stream is owed no end before it.
#[derive(Default)]
struct Backlog {
    queue: VecDeque<Backlogged>,
    local: HashMap<SubscriptionRef, Owed>,
}

/// One place in a [`Backlog`].
enum Backlogged {
    Event(MarketEvent),
    /// What is queued for the subscription in [`Backlog::local`], which
    /// holds something for it while this is queued.
    Local(SubscriptionRef),
}

impl Backlog {
    fn push_back(&mut self, ev: MarketEvent) {
        self.queue.push_back(Backlogged::Event(ev));
    }

    /// Put `events` ahead of everything queued.
    fn put_ahead(&mut self, events: VecDeque<MarketEvent>) {
        let mut queue: VecDeque<_> = events.into_iter().map(Backlogged::Event).collect();
        queue.append(&mut self.queue);
        self.queue = queue;
    }

    /// Queue `control`, a subscription's client-local state or `Ended`
    /// (see [`Owed::queue`]). Returns how many states it folded that the
    /// consumer was never sent.
    fn queue_local(&mut self, control: Control) -> u64 {
        let Some(subscription) = control.kind.subscription().cloned() else {
            return 0;
        };
        let owed = match self.local.entry(subscription) {
            Entry::Occupied(owed) => owed.into_mut(),
            Entry::Vacant(vacant) => {
                self.queue
                    .push_back(Backlogged::Local(vacant.key().clone()));
                vacant.insert(Owed::default())
            }
        };
        owed.queue(control)
    }

    fn pop_front(&mut self) -> Option<MarketEvent> {
        loop {
            let subscription = match self.queue.pop_front()? {
                Backlogged::Event(ev) => return Some(ev),
                Backlogged::Local(subscription) => subscription,
            };
            let Some(owed) = self.local.get_mut(&subscription) else {
                continue;
            };
            let ev = owed.next();
            if ev.is_none() || owed.is_empty() {
                self.local.remove(&subscription);
            } else {
                self.queue.push_front(Backlogged::Local(subscription));
            }
            if ev.is_some() {
                return ev;
            }
        }
    }

    fn len(&self) -> usize {
        let local: usize = self.local.values().map(Owed::len).sum();
        self.queue.len() - self.local.len() + local
    }

    fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}

/// The lifetimes of a pair opened afresh while an ended one's substream is
/// still routed, each waiting for the one before it to end.
///
/// `lifetimes` holds, oldest first, each older lifetime's subscription with
/// the substream routed once it ends: the next lifetime's, the last being the
/// substream of the pair's entry. The substream routed is the first one's. A
/// subscription here is let go once its substream ends: its `Ended` is then
/// its last message. A pair whose open is in flight is not here for it: its
/// new lifetime has no substream until the open finishes ([`Opening`]).
#[derive(Default)]
struct Parked {
    lifetimes: VecDeque<(Held, SubStream)>,
}

/// An open in flight: a subscribe the client accepted and has not answered.
struct Opening {
    /// The scope and persistence the subscribe asked for.
    asked: (LiveScope, PersistenceOptions),
    /// Whether the stream has been told the new lifetime's `Pending`. Not
    /// while the substream of an ended lifetime of the pair is still routed:
    /// that lifetime's rest and its `Ended` come first.
    told: bool,
    /// Its place among the client's opens, in the order they were started.
    order: u64,
    /// Whether the subscribe's caller still waits for the answer. Once it
    /// has gone the open comes to no subscription, whatever it reports.
    caller: Waited,
    /// The commands for the pair that wait for the open, in the order they
    /// came. Dropped when the client shuts down, they answer that the
    /// session is closed.
    queued: VecDeque<PairCommand>,
}

/// A command for one pair ([`ClientCommand::Pair`]), which waits while an
/// open of the pair is in flight.
enum PairCommand {
    Subscribe {
        scope: LiveScope,
        options: PersistenceOptions,
        reply: oneshot::Sender<Result<Subscribed>>,
        caller: Waited,
    },
    Unsubscribe {
        reply: oneshot::Sender<Result<()>>,
    },
}

impl PairCommand {
    /// Whether this is a subscribe whose caller has gone. An unsubscribe
    /// stands, awaited or not.
    fn is_abandoned(&self) -> bool {
        matches!(self, Self::Subscribe { reply, .. } if reply.is_closed())
    }

    /// Answer the command with `refusal`; it is not run.
    fn refuse(self, refusal: Error) {
        match self {
            Self::Subscribe { reply, .. } => {
                let _ = reply.send(Err(refusal));
            }
            Self::Unsubscribe { reply } => {
                let _ = reply.send(Err(refusal));
            }
        }
    }
}

/// How an open ended.
enum OpenOutcome {
    Done(Result<Attached>),
    /// The subscribe's caller went away first, so the open was dropped
    /// unfinished.
    Abandoned,
}

/// What the task of an open hands back to its controller.
struct OpenReport {
    key: (Instrument, EventKind),
    reply: oneshot::Sender<Result<Subscribed>>,
    outcome: OpenOutcome,
}

/// Open `key`'s pair at `dm`, unless the caller waiting on `reply` goes away
/// first.
async fn open(
    dm: Datamancer,
    key: (Instrument, EventKind),
    (scope, options): (LiveScope, PersistenceOptions),
    mut reply: oneshot::Sender<Result<Subscribed>>,
) -> OpenReport {
    let outcome = tokio::select! {
        biased;
        () = reply.closed() => OpenOutcome::Abandoned,
        opened = dm.authoritative(key.0.clone(), key.1, scope, options, Caller::Client) => {
            OpenOutcome::Done(opened)
        }
    };
    OpenReport {
        key,
        reply,
        outcome,
    }
}

/// The last state the client routed or queued for a pair.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Routed {
    /// The `Pending` the client told for its current lifetime, when it
    /// accepted the subscribe; its session's substream has told no state of
    /// it.
    Opening,
    /// A state its session told of its current lifetime, other than
    /// `Ended`, or one queued in the session's place at an unsubscribe.
    State,
    /// Its `Ended`.
    Ended,
    /// The last lifetime's `Ended`, with a new lifetime's substream routed
    /// since and nothing of it told yet.
    AfterEnd,
}

/// Per pair, its [`Routed`]. A pair whose last is its `Ended` is not told
/// another until a state of a new lifetime is.
#[derive(Default)]
struct LastRouted(HashMap<(Instrument, EventKind), Routed>);

impl LastRouted {
    fn last(&self, key: &(Instrument, EventKind)) -> Option<Routed> {
        self.0.get(key).copied()
    }

    fn set(&mut self, key: &(Instrument, EventKind), routed: Routed) -> Option<Routed> {
        if let Some(last) = self.0.get_mut(key) {
            Some(std::mem::replace(last, routed))
        } else {
            self.0.insert(key.clone(), routed)
        }
    }

    /// The client told the `Pending` that opens the pair's next lifetime.
    fn opening(&mut self, key: &(Instrument, EventKind)) {
        self.set(key, Routed::Opening);
    }

    /// A state of the pair's current lifetime other than `Ended` was told.
    fn state_told(&mut self, key: &(Instrument, EventKind)) {
        self.set(key, Routed::State);
    }

    /// The pair's `Ended` was told; whether the last state told before it
    /// was not already an `Ended`.
    fn end_told(&mut self, key: &(Instrument, EventKind)) -> bool {
        !matches!(
            self.set(key, Routed::Ended),
            Some(Routed::Ended | Routed::AfterEnd)
        )
    }

    /// The substream of the pair's next lifetime is routed, told nothing
    /// yet.
    fn begin_lifetime(&mut self, key: &(Instrument, EventKind)) {
        if let Some(last @ Routed::Ended) = self.0.get_mut(key) {
            *last = Routed::AfterEnd;
        }
    }
}

/// Which subscriptions a stream has been sent anything for, in the order of
/// their first.
///
/// The record is bounded by the subscriptions the stream was sent anything
/// for: of the lifetimes of a subscription that have ended, only the newest
/// is kept, by its `Ended`, which replaces any older one. What a stream is
/// sent again for a dropped one is recorded like anything else it is sent,
/// so a stream dropped unread after it owes it again at the next retake.
#[derive(Default)]
struct Sent {
    subscriptions: HashMap<SubscriptionRef, SentTo>,
    order: Vec<SubscriptionRef>,
}

/// Which lifetimes of one subscription a stream has been sent anything for:
/// not what it was sent of them last, nor what it read. A retaken stream is
/// owed again from this alone ([`Self::owed_again`]).
enum SentTo {
    /// It was sent the `Ended` of a lifetime that has ended.
    Ended {
        end: Control,
        /// It was sent anything of that lifetime before its `Ended`.
        after_more: bool,
        open: Option<Opened>,
    },
    /// It was sent anything of the lifetime still open, and no end before.
    Open(Opened),
}

/// What a stream was sent of the lifetime still open.
#[derive(Default)]
struct Opened {
    /// The state the lifetime is in as of the last it was sent, once it was
    /// sent one.
    state: Option<Control>,
}

impl SentTo {
    /// Whether it was sent anything of the lifetime still open.
    fn is_open(&self) -> bool {
        matches!(self, Self::Open(_) | Self::Ended { open: Some(_), .. })
    }

    /// What it was sent of the lifetime still open, begun empty when it was
    /// sent nothing of it yet.
    fn open_mut(&mut self) -> &mut Opened {
        match self {
            Self::Ended { open, .. } => open.get_or_insert_default(),
            Self::Open(opened) => opened,
        }
    }

    /// What a stream taken again is owed for the subscription ahead of what
    /// was buffered since (the loss rule of [`crate::resume`]).
    ///
    /// For a subscription the dropped stream was sent an `Ended` of, the
    /// newest such `Ended` goes first, even when the pair is subscribed
    /// again. When the dropped stream was sent anything of that lifetime
    /// before its `Ended`, a `Gap { span: None }` goes before the `Ended`,
    /// for what may have been left unread. Each lifetime still open at the
    /// drop that the dropped stream was sent anything of is then owed again
    /// as a [`Lifetime::Rejoined`], even when it has ended since. A
    /// subscription the dropped stream was sent nothing of is not owed here:
    /// it opens with its state, as for any joiner. The buffered events
    /// follow in [`Owed`]'s order.
    fn owed_again(self, subscription: &SubscriptionRef) -> Owed {
        let unread = || PendingGap {
            subscription: subscription.clone(),
            span: None,
        };
        let mut lifetimes = VecDeque::new();
        let open = match self {
            Self::Ended {
                end,
                after_more,
                open,
            } => {
                lifetimes.push_back(Lifetime::Told(Owing {
                    pending: GapAndState::gap_then_state(after_more.then(unread), None),
                    end: Some(Kept::sent(end)),
                }));
                open
            }
            Self::Open(opened) => Some(opened),
        };
        if let Some(Opened { state }) = open {
            lifetimes.push_back(Lifetime::Rejoined(Owing {
                pending: GapAndState::gap_then_state(Some(unread()), state.map(Kept::sent)),
                end: None,
            }));
        }
        Owed {
            lifetimes,
            ..Owed::default()
        }
    }
}

/// What sending one event tells [`Sent`].
enum Sending {
    Ended(Control),
    State(Control),
    Other,
}

impl Sent {
    /// What [`Self::note`] takes once `ev` is sent: its subscription and
    /// what it tells, or `None` when it tells nothing new.
    fn noting(&self, ev: &MarketEvent) -> Option<(SubscriptionRef, Sending)> {
        let subscription = match ev {
            MarketEvent::Control(
                control @ Control {
                    kind:
                        ControlKind::Stream {
                            subscription,
                            state,
                        },
                    ..
                },
            ) => {
                let sending = if *state == SubscriptionState::Ended {
                    Sending::Ended(control.clone())
                } else {
                    Sending::State(control.clone())
                };
                return Some((subscription.clone(), sending));
            }
            _ => owed_to(ev),
        }?;
        let open = self
            .subscriptions
            .get(&subscription)
            .is_some_and(SentTo::is_open);
        (!open).then_some((subscription, Sending::Other))
    }

    /// Note what was sent, from [`Self::noting`].
    fn note(&mut self, noting: Option<(SubscriptionRef, Sending)>) {
        let Some((subscription, sending)) = noting else {
            return;
        };
        let before = self.subscriptions.remove(&subscription);
        if before.is_none() {
            self.order.push(subscription.clone());
        }
        let sent = if let Sending::Ended(end) = sending {
            SentTo::Ended {
                end,
                after_more: before.as_ref().is_some_and(SentTo::is_open),
                open: None,
            }
        } else {
            let mut sent = before.unwrap_or(SentTo::Open(Opened::default()));
            let opened = sent.open_mut();
            if let Sending::State(state) = sending {
                opened.state = Some(state);
            }
            sent
        };
        self.subscriptions.insert(subscription, sent);
    }

    fn is_empty(&self) -> bool {
        self.order.is_empty()
    }

    /// What each subscription was sent, in the order of their first.
    fn take(mut self) -> Vec<(SubscriptionRef, SentTo)> {
        self.order
            .into_iter()
            .filter_map(|subscription| {
                let sent = self.subscriptions.remove(&subscription)?;
                Some((subscription, sent))
            })
            .collect()
    }
}

/// A referrer's forgotten-state count, held for the client's `stats` by
/// its substream. Dropped with the substream, however it goes (read to
/// its end, or let go unread), it moves what the count holds then, so no
/// forgotten state is lost with an unread substream. States the referrer
/// forgets after that, once the client has let the pair go, are not
/// counted.
struct ForgottenCount {
    count: Arc<AtomicU64>,
    stats: Arc<ClientStats>,
}

impl ForgottenCount {
    /// Move the count so far into `stats`.
    fn record(&self) {
        self.stats
            .record_lost(Lost::states(self.count.swap(0, Ordering::Relaxed)));
    }
}

impl Drop for ForgottenCount {
    fn drop(&mut self) {
        self.record();
    }
}

/// The substream of `rx`, adding the owed states its referrer forgot
/// (`forgotten`) to the client's `stats` as it is read, and when it is
/// dropped ([`ForgottenCount`]).
fn substream(
    rx: mpsc::Receiver<MarketEvent>,
    forgotten: Arc<AtomicU64>,
    stats: Arc<ClientStats>,
) -> SubStream {
    let count = ForgottenCount {
        count: forgotten,
        stats,
    };
    Box::pin(
        ReceiverStream::new(rx)
            .map(move |ev| {
                count.record();
                SubMsg::Event(ev)
            })
            .chain(futures::stream::once(async { SubMsg::Ended })),
    )
}

impl ClientController {
    /// A controller with the `initial` subscription, if any, its stream not
    /// yet taken, listed in the client registry.
    fn new(
        dm: Datamancer,
        cmd_rx: mpsc::Receiver<ClientCommand>,
        ring_capacity: usize,
        initial: Option<InitialSubscription>,
    ) -> Self {
        let id = ClientSessionId::next();
        let registry = dm.client_registry();
        let stats = Arc::new(ClientStats::new(id, ring_capacity, registry.clone()));
        let mut entries = HashMap::new();
        let mut streams = StreamMap::new();
        if let Some((key, held, rx, forgotten)) = initial {
            entries.insert(key.clone(), held);
            streams.insert(key, substream(rx, forgotten, stats.clone()));
        }
        stats.set_subscriptions(entries.keys().cloned().collect());
        if let Ok(mut map) = registry.lock() {
            map.insert(id, Arc::downgrade(&stats));
        }
        Self {
            dm,
            cmd_rx,
            streams,
            entries,
            parked: HashMap::new(),
            opening: HashMap::new(),
            opens: JoinSet::new(),
            open_order: 0,
            sink: ClientSink::Detached(ClientRing::new(ring_capacity)),
            backlog: Backlog::default(),
            ring_capacity,
            routed: LastRouted::default(),
            stats,
            sent: Sent::default(),
        }
    }

    /// A controller with no subscriptions and a ring of `ring_capacity`,
    /// its stream not yet taken and its command channel closed.
    #[cfg(test)]
    fn detached(ring_capacity: usize) -> Self {
        let dm = crate::Datamancer::builder().build().expect("a bare build");
        let (_, cmd_rx) = mpsc::channel(1);
        Self::new(dm, cmd_rx, ring_capacity, None)
    }

    async fn run(mut self) {
        loop {
            let ready = self.sink_ready();
            let backlogged = !self.backlog.is_empty();
            tokio::select! {
                () = sink_room(&self.sink), if !ready => {}
                () = std::future::ready(()), if ready && backlogged => {
                    if let Some(ev) = self.backlog.pop_front() {
                        self.deliver(ev).await;
                        self.sync_occupancy();
                    }
                }
                maybe = self.streams.next(), if ready && !backlogged && !self.streams.is_empty() => {
                    if let Some((key, msg)) = maybe {
                        match msg {
                            SubMsg::Event(ev) => self.route(ev).await,
                            SubMsg::Ended => self.handle_substream_end(&key),
                        }
                    }
                }
                Some(joined) = self.opens.join_next(), if !self.opens.is_empty() => {
                    self.settle_open(joined);
                }
                cmd = self.cmd_rx.recv() => {
                    let Some(cmd) = cmd else {
                        // Handle dropped without an explicit close: shut down.
                        self.emit_session_closing().await;
                        break;
                    };
                    if !self.handle_command(cmd).await {
                        break;
                    }
                }
            }
        }
        // Dropping `entries` releases every SubscriberGuard -> authoritative
        // teardown when each was the last referrer.
    }

    /// Whether the sink can take an event without waiting.
    fn sink_ready(&self) -> bool {
        match &self.sink {
            ClientSink::Attached(tx) => tx.capacity() > 0 || tx.is_closed(),
            ClientSink::Detached(_) => true,
        }
    }

    /// Returns false when the controller should exit.
    async fn handle_command(&mut self, cmd: ClientCommand) -> bool {
        match cmd {
            ClientCommand::Pair(key, command) => {
                self.run_or_queue(key, command);
                true
            }
            ClientCommand::Take(reply) => {
                // What was queued since the stream was dropped reaches the
                // ring before it drains, as the loop would have delivered
                // it, so the drain sees a subscription's end whether or not
                // the loop has yet found the stream dropped.
                if self.sink.open_sender().is_none() {
                    while let Some(ev) = self.backlog.pop_front() {
                        self.deliver(ev).await;
                    }
                }
                match self.prepare_attach() {
                    Ok((rx, prior)) => {
                        let _ = reply.send(Ok(rx));
                        // A stream dropped before it was refused an event
                        // left no ring: the new stream opens like a new
                        // joiner all the same (see `SentTo::owed_again`).
                        let prior =
                            prior.or_else(|| (!self.sent.is_empty()).then(|| self.retake_ring()));
                        if let Some(ring) = prior {
                            self.flush_ring(ring);
                        }
                    }
                    Err(e) => {
                        let _ = reply.send(Err(e));
                    }
                }
                true
            }
            ClientCommand::Subscriptions(reply) => {
                let _ = reply.send(self.subscribed_pairs());
                true
            }
            ClientCommand::Close(reply) => {
                self.emit_session_closing().await;
                let _ = reply.send(());
                false
            }
        }
    }

    /// Run a command for `key`, or queue it behind the pair's open in
    /// flight. One past what the queues may hold together, less the queued
    /// subscribes whose callers have gone, is refused at once as
    /// [`Error::SessionBusy`].
    fn run_or_queue(&mut self, key: (Instrument, EventKind), command: PairCommand) {
        if self.opening.contains_key(&key) && self.queues_full() {
            self.drop_abandoned_subscribes();
            if self.queues_full() {
                command.refuse(Error::SessionBusy);
                return;
            }
        }
        match self.opening.get_mut(&key) {
            Some(opening) => opening.queued.push_back(command),
            None => self.run_pair_command(key, command),
        }
    }

    /// Whether as many commands wait behind the opens in flight, over all of
    /// them, as may: [`default_buffer`], as many as the command channel holds.
    fn queues_full(&self) -> bool {
        let queued: usize = self.opening.values().map(|o| o.queued.len()).sum();
        queued >= default_buffer()
    }

    /// Drop the queued subscribes, of every pair, that nobody waits for:
    /// their turn would skip them.
    fn drop_abandoned_subscribes(&mut self) {
        for opening in self.opening.values_mut() {
            opening.queued.retain(|command| !command.is_abandoned());
        }
    }

    /// Run a command for `key`, which has no open in flight.
    fn run_pair_command(&mut self, key: (Instrument, EventKind), command: PairCommand) {
        match command {
            PairCommand::Subscribe {
                scope,
                options,
                reply,
                caller,
            } => {
                // Nobody can receive the answer any more, so the subscribe
                // would only be undone: do not make it at the provider.
                if !reply.is_closed() {
                    self.begin_subscribe(key, (scope, options), reply, caller);
                }
            }
            PairCommand::Unsubscribe { reply } => {
                let _ = reply.send(self.unsubscribe(key.0, key.1));
            }
        }
    }

    /// Run the commands that waited for the open of `key`, in order. Once one
    /// of them starts another open of the pair, the rest wait for that one.
    fn run_queued(&mut self, key: &(Instrument, EventKind), mut queued: VecDeque<PairCommand>) {
        while let Some(command) = queued.pop_front() {
            self.run_pair_command(key.clone(), command);
            if let Some(opening) = self.opening.get_mut(key) {
                opening.queued = queued;
                return;
            }
        }
    }

    /// Check a subscribe and start its open. A refusal is answered at once
    /// and the stream is told nothing of it. An accepted one puts the pair in
    /// the set and opens its lifetime on the stream ([`Self::tell_pending`]);
    /// its answer comes when the open reports ([`Self::finish_open`]).
    fn begin_subscribe(
        &mut self,
        key: (Instrument, EventKind),
        asked: (LiveScope, PersistenceOptions),
        reply: oneshot::Sender<Result<Subscribed>>,
        caller: Waited,
    ) {
        if let Err(refusal) = self.check_subscribe(&key, asked.0, asked.1) {
            let _ = reply.send(Err(refusal));
            return;
        }
        let order = self.open_order;
        self.open_order += 1;
        self.opening.insert(
            key.clone(),
            Opening {
                asked,
                told: false,
                order,
                caller,
                queued: VecDeque::new(),
            },
        );
        self.sync_subscriptions();
        self.tell_pending(&key);
        self.opens.spawn(open(self.dm.clone(), key, asked, reply));
    }

    /// Whether a subscribe of `key` may be opened: the client holds no
    /// subscription of it that has not ended, it would be admitted, and the
    /// client has fewer than [`default_buffer`] opens in flight whose callers
    /// still wait. One past that is refused as [`Error::SessionBusy`]; none
    /// waits for another.
    fn check_subscribe(
        &self,
        key: &(Instrument, EventKind),
        scope: LiveScope,
        options: PersistenceOptions,
    ) -> Result<()> {
        let (instrument, kind) = key;
        if let Some(held) = self.entries.get(key)
            && !held.ended()
        {
            return Err(if held.asked == (scope, options) {
                Error::DuplicateSubscription {
                    instrument: instrument.clone(),
                    kind: *kind,
                    held: held.outcome,
                }
            } else {
                Error::SubscriptionDiffers {
                    instrument: instrument.clone(),
                    kind: *kind,
                }
            });
        }
        self.dm
            .admit_live(instrument, *kind, scope, options, Caller::Client)?;
        if self.opens_waited_for() >= default_buffer() {
            return Err(Error::SessionBusy);
        }
        Ok(())
    }

    /// The opens in flight whose callers still wait. One whose caller has
    /// gone comes to no subscription and is let go when it reports.
    fn opens_waited_for(&self) -> usize {
        let waited = |opening: &&Opening| !opening.caller.gone();
        self.opening.values().filter(waited).count()
    }

    /// Tell the stream the `Pending` that opens the lifetime of `key`'s open
    /// in flight, if it has one that is not told yet. While the substream of
    /// an ended lifetime of the pair is still routed it is not told: an
    /// `Ended` always comes between two lifetimes, so it waits until that
    /// substream ends.
    fn tell_pending(&mut self, key: &(Instrument, EventKind)) {
        if self.streams.contains_key(key) {
            return;
        }
        let Some(opening) = self.opening.get_mut(key) else {
            return;
        };
        if std::mem::replace(&mut opening.told, true) {
            return;
        }
        self.queue_local(state_control(&key.0, key.1, SubscriptionState::Pending));
        self.routed.opening(key);
    }

    /// Settle an open whose task has ended. A panic in it is raised here, as
    /// it would be had the controller opened the pair itself. No cancelled
    /// open comes here: only [`Self::end_opens`] cancels them, and it lets go
    /// of their tasks.
    fn settle_open(&mut self, joined: std::result::Result<OpenReport, JoinError>) {
        match joined {
            Ok(report) => self.finish_open(report),
            Err(failed) => {
                if let Ok(panic) = failed.try_into_panic() {
                    std::panic::resume_unwind(panic);
                }
            }
        }
    }

    /// Answer an open's subscribe and record what the open came to, then run
    /// the commands that waited for it. A subscription whose caller can no
    /// longer be told of it is let go.
    fn finish_open(&mut self, report: OpenReport) {
        let OpenReport {
            key,
            reply,
            outcome,
        } = report;
        let Some(opening) = self.opening.remove(&key) else {
            return;
        };
        match outcome {
            OpenOutcome::Done(Ok(attached)) => {
                // Held only once answered: `hold` lets an ended subscription
                // go, which one nobody waits for must leave as it was.
                if reply.send(Ok(attached.outcome)).is_ok() {
                    self.hold(key.clone(), opening.asked, attached);
                } else {
                    drop(attached);
                    self.open_failed(&key, &opening);
                }
            }
            OpenOutcome::Done(Err(failure)) => {
                self.open_failed(&key, &opening);
                let _ = reply.send(Err(failure));
            }
            OpenOutcome::Abandoned => self.open_failed(&key, &opening),
        }
        self.run_queued(&key, opening.queued);
    }

    /// Hold the pair opened as `attached`, and route its substream, or park
    /// it behind an ended lifetime's. An ended subscription is let go only
    /// here, once the pair has opened afresh.
    fn hold(
        &mut self,
        key: (Instrument, EventKind),
        (scope, options): (LiveScope, PersistenceOptions),
        attached: Attached,
    ) {
        let Attached {
            guard,
            rx,
            forgotten,
            outcome,
            ..
        } = attached;
        let fresh = substream(rx, forgotten, self.stats.clone());
        let ended = self
            .entries
            .insert(key.clone(), Held::new(guard, scope, options, outcome));
        match ended {
            // The ended subscription's substream is still routed: the new
            // one waits behind it, so the stream tells the old one's rest
            // and its end first.
            Some(ended) if self.streams.contains_key(&key) => {
                let parked = self.parked.entry(key).or_default();
                parked.lifetimes.push_back((ended, fresh));
            }
            ended => {
                drop(ended);
                self.route_next(key, fresh);
            }
        }
        self.sync_subscriptions();
    }

    /// The open of `key` came to nothing: end the lifetime its `Pending`
    /// opened, if that was told. An ended subscription the pair still holds
    /// stays as it was.
    fn open_failed(&mut self, key: &(Instrument, EventKind), opening: &Opening) {
        if opening.told {
            self.end_subscription(key);
        }
        self.sync_subscriptions();
    }

    /// Route `next`, the substream of the pair's next lifetime, which begins
    /// told nothing.
    fn route_next(&mut self, key: (Instrument, EventKind), next: SubStream) {
        self.routed.begin_lifetime(&key);
        self.streams.insert(key, next);
    }

    fn unsubscribe(&mut self, instrument: Instrument, kind: EventKind) -> Result<()> {
        let key = (instrument.clone(), kind);
        let Some(entry) = self.entries.remove(&key) else {
            return Err(Error::NotSubscribed { instrument, kind });
        };
        // Drop the guard (-> RemoveSubscriber -> maybe authoritative teardown)
        // and the substream, then end the subscription on the client's stream.
        // This end is client-local: the authoritative session stays up for
        // other clients.
        // With lifetimes waiting, the substream routed is the oldest's, and
        // the newer ones were told nothing: the lifetime ended here is the
        // newest waiting one. Once the oldest's `Ended` is told, the stream
        // is owed no end before it, so its state goes out ahead of its own
        // `Ended`; else it folds into that owed end.
        let routed = self.streams.remove(&key);
        let unread = match self.parked.remove(&key) {
            Some(mut parked) => {
                self.routed.begin_lifetime(&key);
                parked.lifetimes.pop_back().map(|(_, newest)| newest)
            }
            None => routed,
        };
        drop(entry);
        self.sync_subscriptions();
        // A stream told this lifetime's `Ended` is told nothing more of it.
        if self.routed.last(&key) != Some(Routed::Ended) {
            self.tell_unread_state(&key, unread);
        }
        self.end_subscription(&key);
        Ok(())
    }

    /// A subscription ended before the stream was told any state of its
    /// lifetime, the client's own `Pending` included: its first event on the
    /// stream is its state, so a state is queued ahead of its `Ended`,
    /// whatever the session has fanned out by now: the last state its
    /// substream holds unread, which holds at least the one the subscriber
    /// was sent first. Its unread data is not told: the consumer asked to
    /// stop.
    fn tell_unread_state(&mut self, key: &(Instrument, EventKind), unread: Option<SubStream>) {
        if matches!(self.routed.last(key), Some(Routed::Opening | Routed::State)) {
            return;
        }
        let mut last = None;
        if let Some(mut unread) = unread {
            for ev in ready_events(&mut unread) {
                match ev {
                    MarketEvent::Control(control) if is_end(&control) => break,
                    MarketEvent::Control(
                        control @ Control {
                            kind: ControlKind::Stream { .. },
                            ..
                        },
                    ) => last = Some(control),
                    _ => {}
                }
            }
        }
        if let Some(state) = last {
            self.queue_local(state);
            self.routed.state_told(key);
        }
    }

    /// A substream closed without an explicit unsubscribe: its session sent
    /// it the subscription's `Ended`, or tore down, or removed it. The
    /// subscription is ended on the client's stream, unless that `Ended`
    /// was its last event. A lifetime waiting behind it is routed next. Else
    /// one its provider ended stays in the set until it is unsubscribed or
    /// subscribed again, and any other is dropped; a new lifetime being
    /// opened is then told `Pending`. If the key is already gone (explicit
    /// unsubscribe handled it), this is a no-op.
    fn handle_substream_end(&mut self, key: &(Instrument, EventKind)) {
        self.streams.remove(key);
        if let Some(parked) = self.parked.get_mut(key) {
            let (ended, next) = parked
                .lifetimes
                .pop_front()
                .expect("a parked pair holds a lifetime");
            if parked.lifetimes.is_empty() {
                self.parked.remove(key);
            }
            drop(ended);
            self.end_subscription(key);
            self.route_next(key.clone(), next);
            return;
        }
        let Some(entry) = self.entries.get(key) else {
            return;
        };
        if !entry.guard.authoritative.stats.subscription_ended() {
            self.entries.remove(key);
            self.sync_subscriptions();
        }
        self.end_subscription(key);
        self.tell_pending(key);
    }

    /// Tell the client's stream the subscription of `key` has `Ended`,
    /// unless the last state it was told of the pair is an `Ended`: its
    /// session told it, or the stream was told no state of this lifetime
    /// after the last one's end, so it tells nothing of it.
    fn end_subscription(&mut self, key: &(Instrument, EventKind)) {
        if self.routed.end_told(key) {
            self.queue_local(state_control(&key.0, key.1, SubscriptionState::Ended));
        }
    }

    /// Route one substream event into the per-client stream. A
    /// subscription's `Stream` state and `Gap` ride through unchanged, and
    /// `SessionClosing` from a substream is suppressed (the client emits its
    /// own on `close`).
    /// **No `seq` stamping, no sorting** — arrival order across substreams;
    /// `seq` is already source-stamped.
    async fn route(&mut self, ev: MarketEvent) {
        if self.note_routed(&ev) {
            self.deliver(ev).await;
        }
    }

    /// Note what routing `ev` tells of its subscription; whether it is
    /// routed at all. A session's first state is not when it is the `Pending`
    /// the client has told already: a state equal to the one already sent is
    /// not sent again.
    fn note_routed(&mut self, ev: &MarketEvent) -> bool {
        if let MarketEvent::Control(c) = ev {
            match &c.kind {
                ControlKind::SessionClosing => return false,
                ControlKind::Stream {
                    subscription,
                    state,
                } => {
                    let key = (subscription.instrument.clone(), subscription.kind);
                    if *state == SubscriptionState::Ended {
                        self.routed.end_told(&key);
                    } else {
                        let told = *state == SubscriptionState::Pending
                            && self.routed.last(&key) == Some(Routed::Opening);
                        self.routed.state_told(&key);
                        return !told;
                    }
                }
                ControlKind::Gap { .. } => {}
            }
        }
        true
    }

    /// Queue a client-local control (see [`Backlog::queue_local`]): the
    /// `Pending` that opens a subscription's lifetime, its `Ended`, or the
    /// state queued directly ahead of that when the stream was told none of
    /// the lifetime.
    fn queue_local(&mut self, control: Control) {
        let folded = self.backlog.queue_local(control);
        self.stats.record_lost(Lost::states(folded));
        self.sync_occupancy();
    }

    /// Deliver one event to the client sink (emit-only — never tee; the tap-log
    /// tee already ran once at the authoritative source). On a gone/closed
    /// consumer the sink flips to a detached per-client ring.
    async fn deliver(&mut self, ev: MarketEvent) {
        let ev = if let Some(tx) = self.sink.open_sender() {
            let noting = self.sent.noting(&ev);
            match tx.send(ev).await {
                Ok(()) => {
                    self.sent.note(noting);
                    return;
                }
                Err(mpsc::error::SendError(ev)) => ev,
            }
        } else {
            ev
        };
        if matches!(self.sink, ClientSink::Attached(_)) {
            self.sink = ClientSink::Detached(self.retake_ring());
        }
        let (lost, occupancy) = if let ClientSink::Detached(ring) = &mut self.sink {
            (ring.push(ev), ring.len())
        } else {
            (Lost::default(), 0)
        };
        self.stats.record_lost(lost);
        self.stats.set_occupancy(occupancy);
    }

    /// A ring behind the dropped stream, owing what the next one is owed
    /// again for it ([`SentTo::owed_again`]); the record starts over.
    fn retake_ring(&mut self) -> ClientRing {
        ClientRing::after(self.ring_capacity, std::mem::take(&mut self.sent))
    }

    fn prepare_attach(&mut self) -> Result<(mpsc::Receiver<MarketEvent>, Option<ClientRing>)> {
        if self.sink.open_sender().is_some() {
            return Err(Error::EventsAlreadyTaken);
        }
        let (tx, rx) = mpsc::channel(default_buffer());
        let prior = std::mem::replace(&mut self.sink, ClientSink::Attached(tx));
        // The drained ring moves to the backlog (`flush_ring`).
        // (Its cumulative loss counts are retained on `ClientStats`.)
        Ok((
            rx,
            match prior {
                ClientSink::Detached(ring) => Some(ring),
                ClientSink::Attached(_) => None,
            },
        ))
    }

    /// The pairs in the client's set: those it holds, and those being opened
    /// for a caller that still waits. A pair being opened for a caller that
    /// has gone is not in it: its open comes to no subscription
    /// ([`Self::finish_open`]).
    fn subscribed_pairs(&self) -> Vec<(Instrument, EventKind)> {
        let opening = self
            .opening
            .iter()
            .filter(|(key, opening)| !opening.caller.gone() && !self.entries.contains_key(*key))
            .map(|(key, _)| key);
        self.entries.keys().chain(opening).cloned().collect()
    }

    /// Mirror the current subscription set onto [`ClientStats`] for the snapshot.
    fn sync_subscriptions(&self) {
        self.stats.set_subscriptions(self.subscribed_pairs());
    }

    /// Drain a detached ring on re-attach: what each subscription is owed
    /// (its `Gap`, its last `Ended`, its last state), then survivors in
    /// arrival order. Replayed data keeps its source-stamped `seq`.
    fn flush_ring(&mut self, ring: ClientRing) {
        let (drained, forgotten) = ring.drain();
        self.stats.record_lost(Lost::states(forgotten));
        self.backlog.put_ahead(drained);
        self.sync_occupancy();
    }

    /// Report the events owed to an attached consumer as the resume buffer's
    /// occupancy. A detached client's occupancy is its ring.
    fn sync_occupancy(&self) {
        if matches!(self.sink, ClientSink::Attached(_)) {
            self.stats.set_occupancy(self.backlog.len());
        }
    }

    /// Cancel every open in flight and end the lifetime each told `Pending`
    /// opened, in the order the opens were started. The callers waiting on
    /// them, and on the commands behind them, are answered that the session
    /// is closed.
    fn end_opens(&mut self) {
        // Dropping the set aborts its tasks, and releases a subscription one
        // of them opened that was not yet held.
        self.opens = JoinSet::new();
        let mut ended: Vec<_> = self.opening.drain().collect();
        ended.sort_unstable_by_key(|(_, opening)| opening.order);
        for (key, opening) in &ended {
            if opening.told {
                self.end_subscription(key);
            }
        }
        self.sync_subscriptions();
    }

    /// End the opens in flight, then hand the backlog and a terminal
    /// `SessionClosing` to the consumer, for up to [`CLOSE_DELIVERY_WAIT`] in
    /// all. What it has not taken by then is lost.
    async fn emit_session_closing(&mut self) {
        self.end_opens();
        self.backlog.push_back(MarketEvent::Control(Control {
            at: wall_clock_ts(),
            kind: ControlKind::SessionClosing,
        }));
        let deadline = tokio::time::Instant::now() + CLOSE_DELIVERY_WAIT;
        while let Some(ev) = self.backlog.pop_front() {
            if let Some(tx) = self.sink.open_sender() {
                let noting = self.sent.noting(&ev);
                match tokio::time::timeout_at(deadline, tx.send(ev)).await {
                    Ok(Ok(())) => self.sent.note(noting),
                    Ok(Err(mpsc::error::SendError(ev))) => self.deliver(ev).await,
                    Err(_) => return,
                }
            } else {
                self.deliver(ev).await;
            }
        }
    }
}

/// The events `stream` holds ready, up to its end. Polled outside the task's
/// budget, which would otherwise hide one it holds.
fn ready_events(stream: &mut SubStream) -> impl Iterator<Item = MarketEvent> + '_ {
    std::iter::from_fn(
        || match tokio::task::unconstrained(stream.next()).now_or_never() {
            Some(Some(SubMsg::Event(ev))) => Some(ev),
            _ => None,
        },
    )
}

/// The client-local control telling that the subscription of `instrument` and
/// `kind` is in `state`.
fn state_control(instrument: &Instrument, kind: EventKind, state: SubscriptionState) -> Control {
    Control {
        at: wall_clock_ts(),
        kind: ControlKind::Stream {
            subscription: SubscriptionRef {
                instrument: instrument.clone(),
                kind,
            },
            state,
        },
    }
}

// ---------------------------------------------------------------------------
// Client handle + public ClientSession
// ---------------------------------------------------------------------------

/// An initial subscription handed to [`spawn_client`]: the pair, what holds
/// it, and the authoritative substream receiver.
type InitialSubscription = (
    (Instrument, EventKind),
    Held,
    mpsc::Receiver<MarketEvent>,
    Arc<AtomicU64>,
);

/// The answer to a command a [`ClientSession`] has queued. The command took
/// its place in its pair's order when it was queued, not when this is
/// awaited.
///
/// # Cancel safety
///
/// Dropping this does not withdraw an unsubscribe. Dropping it before the
/// session has answered a subscribe undoes that subscribe: one the session
/// has not started is never made, and one it is opening, or has just opened,
/// is let go. A stream told the subscription's
/// [`Pending`](SubscriptionState::Pending) is then told its
/// [`Ended`](SubscriptionState::Ended), and an ended subscription the pair
/// was being opened afresh over stays as it was. Once the session has
/// answered, the subscription stays, awaited or not. A drop does not tell the
/// two apart, so a caller that gives up on a subscribe and must know calls
/// [`withdraw`](Self::withdraw), which leaves each command as a drop does: a
/// subscribe not yet answered is undone, and an unsubscribe still takes
/// effect.
///
/// # Errors
///
/// Resolves to the command's own errors, among them [`Error::SessionBusy`],
/// which states its causes. Resolves to [`Error::SessionClosed`] if the
/// session shut down before answering, or if this is polled again after it
/// resolved.
#[derive(Debug)]
#[must_use = "dropping the answer loses it, and undoes a subscribe not yet answered"]
pub struct Queued<T>(Option<Answer<T>>);

/// The answer a [`Queued`] waits for, with its caller's [`Waiting`].
#[derive(Debug)]
struct Answer<T> {
    receiver: oneshot::Receiver<Result<T>>,
    /// Held after the receiver, so dropped after it.
    _caller: Waiting,
}

/// A command's caller, for as long as it waits for the answer: held by the
/// future the caller awaits, after the answer's receiver, so it is dropped
/// with that future and never before the receiver.
#[derive(Debug, Default)]
struct Waiting(Arc<()>);

impl Waiting {
    /// What tells the session whether this caller still waits.
    fn watch(&self) -> Waited {
        Waited(Arc::downgrade(&self.0))
    }
}

/// Whether a command's caller still waits for its answer ([`Waiting`]).
/// The session reads it at any time, where the answer's sender, held by the
/// task of an open, is out of its reach.
struct Waited(Weak<()>);

impl Waited {
    /// Whether the caller has gone. It can then no longer take an answer
    /// not yet sent.
    fn gone(&self) -> bool {
        self.0.strong_count() == 0
    }
}

impl<T> Queued<T> {
    /// The command `command` makes for `pair`, and its answer.
    fn of(
        pair: (Instrument, EventKind),
        command: impl FnOnce(oneshot::Sender<Result<T>>, Waited) -> PairCommand,
    ) -> (ClientCommand, Self) {
        let (tx, receiver) = oneshot::channel();
        let caller = Waiting::default();
        let command = ClientCommand::Pair(pair, command(tx, caller.watch()));
        let answer = Answer {
            receiver,
            _caller: caller,
        };
        (command, Self(Some(answer)))
    }

    /// Give up waiting, and return the answer if the session had given one.
    ///
    /// An answer stands: a subscribe that succeeded holds its pair. `None` if
    /// the session had not answered: a subscribe is then undone and holds
    /// nothing, and an unsubscribe still takes effect, unless the session
    /// shuts down first. No answer comes after this.
    ///
    /// If this had already resolved, its answer was taken before, and this
    /// returns [`Error::SessionClosed`], as polling it again does. That
    /// changes nothing: a subscribe that succeeded still holds its pair.
    #[must_use = "a subscribe that was answered still holds its pair"]
    pub fn withdraw(self) -> Option<Result<T>> {
        let Some(mut answer) = self.0 else {
            return Some(Err(Error::SessionClosed));
        };
        // Closed before it is read, so an answer either is here or never comes.
        answer.receiver.close();
        answer.receiver.try_recv().ok()
    }
}

impl<T> Future for Queued<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(answer) = self.0.as_mut() else {
            return Poll::Ready(Err(Error::SessionClosed));
        };
        let answer = std::task::ready!(Pin::new(&mut answer.receiver).poll(cx));
        self.0 = None;
        Poll::Ready(answer.map_err(|_| Error::SessionClosed)?)
    }
}

/// A subscribe of a pair, and its answer.
fn subscribe_command(
    instrument: Instrument,
    kind: EventKind,
    scope: LiveScope,
    options: PersistenceOptions,
) -> (ClientCommand, Queued<Subscribed>) {
    let pair = (instrument, kind);
    Queued::of(pair, |reply, caller| PairCommand::Subscribe {
        scope,
        options,
        reply,
        caller,
    })
}

/// An unsubscribe of a pair, and its answer.
fn unsubscribe_command(instrument: Instrument, kind: EventKind) -> (ClientCommand, Queued<()>) {
    let pair = (instrument, kind);
    Queued::of(pair, |reply, _| PairCommand::Unsubscribe { reply })
}

/// Internal handle to a spawned [`ClientController`]. Shared by the public
/// [`ClientSession`] and the retained single-pair [`crate::Session`] on its live
/// path.
pub(crate) struct ClientHandle {
    cmd_tx: mpsc::Sender<ClientCommand>,
    id: ClientSessionId,
}

impl ClientHandle {
    pub(crate) fn id(&self) -> ClientSessionId {
        self.id
    }

    pub(crate) async fn take_events(&self) -> Result<EventStream> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::Take(tx))
            .await
            .map_err(|_| Error::SessionClosed)?;
        let receiver = rx.await.map_err(|_| Error::SessionClosed)??;
        Ok(EventStream::new(receiver))
    }

    /// Hand a pair's `command` to the session without waiting, and return its
    /// `answer`.
    fn queue<T>(&self, (command, answer): (ClientCommand, Queued<T>)) -> Result<Queued<T>> {
        match self.cmd_tx.try_send(command) {
            Ok(()) => Ok(answer),
            Err(mpsc::error::TrySendError::Full(_)) => Err(Error::SessionBusy),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(Error::SessionClosed),
        }
    }

    /// Hand a pair's `command` to the session once it has room, and wait for
    /// its `answer`.
    async fn run<T>(&self, (command, answer): (ClientCommand, Queued<T>)) -> Result<T> {
        self.cmd_tx
            .send(command)
            .await
            .map_err(|_| Error::SessionClosed)?;
        answer.await
    }

    pub(crate) fn queue_subscribe(
        &self,
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
    ) -> Result<Queued<Subscribed>> {
        self.queue(subscribe_command(instrument, kind, scope, options))
    }

    pub(crate) fn queue_unsubscribe(
        &self,
        instrument: Instrument,
        kind: EventKind,
    ) -> Result<Queued<()>> {
        self.queue(unsubscribe_command(instrument, kind))
    }

    pub(crate) async fn subscribe(
        &self,
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
    ) -> Result<Subscribed> {
        self.run(subscribe_command(instrument, kind, scope, options))
            .await
    }

    pub(crate) async fn unsubscribe(&self, instrument: Instrument, kind: EventKind) -> Result<()> {
        self.run(unsubscribe_command(instrument, kind)).await
    }

    pub(crate) async fn subscriptions(&self) -> Vec<(Instrument, EventKind)> {
        let (tx, rx) = oneshot::channel();
        if self
            .cmd_tx
            .send(ClientCommand::Subscriptions(tx))
            .await
            .is_err()
        {
            return Vec::new();
        }
        rx.await.unwrap_or_default()
    }

    pub(crate) async fn close(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        let _ = self.cmd_tx.send(ClientCommand::Close(tx)).await;
        let _ = rx.await;
        Ok(())
    }
}

/// Spawn a [`ClientController`] with an optional initial subscription, used by
/// the single-pair live [`crate::Session`] (which carries its own
/// authoritative referrer); a bare [`ClientSession`] starts empty.
pub(crate) fn spawn_client(
    dm: Datamancer,
    ring_capacity: usize,
    initial: Option<InitialSubscription>,
) -> ClientHandle {
    let (cmd_tx, cmd_rx) = mpsc::channel(default_buffer());
    let controller = ClientController::new(dm, cmd_rx, ring_capacity, initial);
    let id = controller.stats.id();
    tokio::spawn(controller.run());
    ClientHandle { cmd_tx, id }
}

/// The primary consumer handle: a mutable set of `(instrument, kind)`
/// subscriptions presented as **one multiplexed stream**. Single-owner; not
/// `Clone`, mirroring [`crate::Session`].
///
/// Determinism is **per `(instrument, kind)` pair only**: each pair's
/// substream is [`Seq`]-monotonic (source-stamped); there is no
/// ordering across pairs (arrival order), not even between one instrument's
/// trades and quotes. Subscriptions are unbounded: pure-live, or a backfill
/// seamed into the live tail.
pub struct ClientSession {
    handle: ClientHandle,
}

impl ClientSession {
    pub(crate) fn new(handle: ClientHandle) -> Self {
        Self { handle }
    }

    /// Add a subscription to this client's set and return what it opened.
    ///
    /// The pair's authoritative session is created with the first subscriber's
    /// `scope` and every later subscriber joins it as is.
    ///
    /// The subscribe is checked at once, or, while the pair is being opened
    /// by an earlier subscribe, once that open and the commands queued before
    /// this one are done. One the check refuses tells the stream nothing
    /// ([Errors](#errors) marks those refusals). One it accepts is in
    /// [`subscriptions`](Self::subscriptions) while the pair opens, and the
    /// events of the client's other pairs go on meanwhile. What the stream is
    /// told of it, and of an open that fails or is cancelled, is in the
    /// guarantees of [`crate::resume`].
    ///
    /// The answer is not ordered against what the stream has delivered: when
    /// this returns, a state the stream is owed may still be on its way.
    /// An error does not say whether the stream was told of this subscribe:
    /// a refusal at the check tells it nothing, and a failed open is told as
    /// the guarantees say. Either way every `Pending` the stream was told of
    /// the pair is followed by its [`SubscriptionState::Ended`], and the pair
    /// can be subscribed again without reading on to it.
    ///
    /// A subscribe that creates the session waits up to
    /// [`LIVE_TURN_LIMIT`](crate::LIVE_TURN_LIMIT) for the pair's previous
    /// session, if one is still tearing down, to finish; past that limit it
    /// fails with [`Error::TeardownPending`] and can be retried.
    ///
    /// A subscription this client holds that has ended (its provider ended
    /// it, or its session ended under it) is opened afresh at once, without
    /// waiting on the old one or on the consumer. An open that fails or is
    /// cancelled leaves the ended subscription as it was: what is left of it
    /// is still told, and, if its provider ended it, it is still in
    /// [`subscriptions`](Self::subscriptions).
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe. Dropping this future before the session has answered
    /// cancels the open and leaves no new subscription; a stream told
    /// `Pending` is told `Ended`. Dropping it after the session has answered,
    /// which the caller cannot tell apart, leaves the subscription in place:
    /// after a timeout, check [`subscriptions`](Self::subscriptions) or
    /// [`unsubscribe`](Self::unsubscribe) the pair.
    ///
    /// # Errors
    ///
    /// Those marked *(check)* are the check's refusals. What it looked at can
    /// change before the pair is open, and a provider can refuse for a like
    /// reason, so an accepted subscribe can fail with some of them too, as a
    /// failed open.
    ///
    /// - [`Error::DuplicateSubscription`] *(check)* — this client already
    ///   holds `(instrument, kind)`, not ended, and asked for it with this
    ///   `scope` and `options`; the error carries what that subscription
    ///   opened.
    /// - [`Error::SubscriptionDiffers`] *(check)* — this client holds
    ///   `(instrument, kind)`, not ended, and asked for it with another
    ///   `scope` or `options`.
    /// - [`Error::UnknownProvider`] *(check)* — no registered provider has the
    ///   instrument's [`provider`](Instrument::provider) id.
    /// - [`Error::PersistenceRequired`] *(check)* — `options` needs a cache
    ///   or tap log that is not configured, on a joiner as on a creator.
    /// - [`Error::BackfillTooOld`] *(check)* — a backfill starts before the
    ///   limit set by
    ///   [`DatamancerBuilder::max_client_backfill`](crate::DatamancerBuilder::max_client_backfill),
    ///   on a joiner as on a creator.
    /// - [`Error::BackfillFromNotInPast`] *(check)* — this subscribe would
    ///   create a session whose backfill starts at or past the live edge. A
    ///   joiner is not checked.
    /// - [`Error::Unauthenticated`] — the provider has no credentials, or
    ///   rejected the ones it has; new credentials are needed first.
    /// - [`Error::UnsupportedEventKind`] *(check)* — this subscribe would
    ///   create a session and that provider lacks a surface the scope needs
    ///   (live, plus history under backfill). A joiner is not checked: a
    ///   [`LiveScope::LiveBackfill`] subscribe on a pair a live-only provider
    ///   already holds under [`LiveScope::Live`] answers
    ///   [`Subscribed::Joined`] with that `Live` session.
    /// - [`Error::ProviderDisabled`] *(check)* — the session's provider is
    ///   disabled, whether this subscribe would create or join.
    /// - [`Error::Provider`] — the provider failed the subscribe; it may
    ///   succeed later.
    /// - [`Error::ProviderRefused`] — the provider refused the subscribe for
    ///   good.
    ///
    ///   A subscribe that joins a session whose own open then fails is told
    ///   that open's error. A provider's subscribe refusal arrives as it is,
    ///   any [`SubscribeError`] variant, so a joiner not checked for
    ///   [`Error::UnsupportedEventKind`] may still be told it by the
    ///   provider. A failed live start arrives as
    ///   [`Error::Unauthenticated`], [`Error::ProviderDisabled`],
    ///   [`Error::ProviderRefused`] or [`Error::Provider`] as it is, and any
    ///   other as [`Error::Provider`] with its text.
    /// - [`Error::TeardownPending`] — the pair's previous session was still
    ///   tearing down after [`LIVE_TURN_LIMIT`](crate::LIVE_TURN_LIMIT); a
    ///   retry is safe.
    /// - [`Error::PairClosed`] — the pair's session tore down each time this
    ///   subscribe went to join it. This client's session is still usable
    ///   and a retry is safe.
    /// - [`Error::SessionBusy`] *(check)* — too many opens are in flight; or,
    ///   refused before the check, the pair is being opened and too many
    ///   commands wait, which tells the stream nothing either.
    /// - [`Error::SessionClosed`] — the controller has shut down.
    pub async fn subscribe(
        &self,
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
    ) -> Result<Subscribed> {
        self.handle
            .subscribe(instrument, kind, scope, options)
            .await
    }

    /// Queue a subscribe without waiting, so a caller can fix the order of a
    /// pair's commands without waiting for each to finish. On `Ok` the
    /// subscribe has its place in its pair's order: the commands for one pair
    /// run in the order queued, and different pairs open concurrently. The
    /// returned [`Queued`]
    /// resolves to what [`subscribe`](Self::subscribe) returns, errors
    /// included; it undoes the subscribe if it is dropped before the session
    /// has answered.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to subscribe to.
    /// * `kind` - which of its event kinds.
    /// * `scope` - live only, or a backfill seamed into the live tail.
    /// * `options` - whether the subscription reads the cache and writes the
    ///   tap log.
    ///
    /// # Errors
    ///
    /// Nothing was queued:
    ///
    /// - [`Error::SessionBusy`] — the session's command queue is full. The
    ///   [`Queued`] can also resolve to it, for the causes
    ///   [`subscribe`](Self::subscribe) names.
    /// - [`Error::SessionClosed`] — the controller has shut down.
    pub fn queue_subscribe(
        &self,
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
    ) -> Result<Queued<Subscribed>> {
        self.handle
            .queue_subscribe(instrument, kind, scope, options)
    }

    /// Remove a subscription. Emits a client-local [`ControlKind::Stream`]
    /// with [`SubscriptionState::Ended`] for the subscription, unless its
    /// session already ended it.
    ///
    /// One for a pair being opened waits for that open and the commands
    /// queued before it, then acts on what they left. To cancel the open
    /// instead, drop the subscribe.
    ///
    /// # Errors
    ///
    /// - [`Error::NotSubscribed`] — the pair is not in this client's set.
    /// - [`Error::SessionBusy`] — the pair is being opened and too many
    ///   commands wait.
    /// - [`Error::SessionClosed`] — the controller has shut down.
    pub async fn unsubscribe(&self, instrument: Instrument, kind: EventKind) -> Result<()> {
        self.handle.unsubscribe(instrument, kind).await
    }

    /// Queue an unsubscribe without waiting; see
    /// [`queue_subscribe`](Self::queue_subscribe). On `Ok` the returned
    /// [`Queued`] resolves to what [`unsubscribe`](Self::unsubscribe) returns,
    /// errors included, after the open if the pair is being opened; dropping
    /// it leaves the unsubscribe in place.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to unsubscribe from.
    /// * `kind` - which of its event kinds.
    ///
    /// # Errors
    ///
    /// Nothing was queued:
    ///
    /// - [`Error::SessionBusy`] — the session's command queue is full. The
    ///   [`Queued`] can also resolve to it, for the cause
    ///   [`unsubscribe`](Self::unsubscribe) names.
    /// - [`Error::SessionClosed`] — the controller has shut down.
    pub fn queue_unsubscribe(&self, instrument: Instrument, kind: EventKind) -> Result<Queued<()>> {
        self.handle.queue_unsubscribe(instrument, kind)
    }

    /// Take the multiplexed event stream. Multi-shot: dropping the stream
    /// detaches the consumer (events buffer into the per-client resume
    /// ring, bounded by
    /// [`DatamancerBuilder::resume_buffer_events`](crate::DatamancerBuilder::resume_buffer_events));
    /// a later call re-attaches. Events still unread in a dropped stream's
    /// channel are lost, and how many is not known, so the next stream opens
    /// like a new joiner, then gets what each subscription is owed and the
    /// buffered events. The order they go out in, and what a retaken stream
    /// is told again, is set by the
    /// [resume contract](crate::resume); the ordering of the stream itself is on
    /// [`MarketEvent`]. Drain before dropping to keep the events.
    ///
    /// # Errors
    ///
    /// - [`Error::EventsAlreadyTaken`] — a previous stream is still open.
    /// - [`Error::SessionClosed`] — the controller has shut down.
    pub async fn take_events(&self) -> Result<EventStream> {
        self.handle.take_events().await
    }

    /// The current subscription set (for introspection). It includes a pair
    /// being opened, which leaves it if the open fails, and as soon as the
    /// subscribe is dropped unanswered: asked after that drop, this lists
    /// the pair only if the subscription stayed. A
    /// subscription its provider ended stays in it, as does its place in the
    /// pair's session, until it is [`unsubscribe`](Self::unsubscribe)d or
    /// opened afresh.
    pub async fn subscriptions(&self) -> Vec<(Instrument, EventKind)> {
        self.handle.subscriptions().await
    }

    /// This client session's process-scoped id.
    #[must_use]
    pub fn id(&self) -> ClientSessionId {
        self.handle.id()
    }

    /// Explicit termination. Cancels every open in flight, telling the stream
    /// [`SubscriptionState::Ended`] for one it was told `Pending` of, and
    /// emits a single `Control::SessionClosing`, then tears down every
    /// subscription (releasing the authoritative refcounts). A [`Queued`]
    /// still unanswered resolves to [`Error::SessionClosed`]. A consumer that
    /// has not read what it is owed within two seconds loses the rest, the
    /// terminal control included.
    ///
    /// # Errors
    ///
    /// Currently infallible; the `Result` shape is reserved for future
    /// flush-error reporting.
    pub async fn close(self) -> Result<()> {
        self.handle.close().await
    }
}

#[cfg(test)]
mod live_stats_tests {
    use super::LiveStats;
    use datamancer_core::{
        Control, ControlKind, DisconnectCause, DownCause, EventKind, GapSpan, Instrument,
        MarketDataState, MarketEvent, Price, ProviderEvent, ProviderId, Seq, SubscriptionRef,
        SubscriptionState, Timestamp, Trade,
    };

    use super::HeldState;

    fn trade(ts: i64, seq: u64) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("t"), "X"),
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(ts + 5),
            seq: Seq(seq),
            price: Price::from_f64_round(1.0),
            size: datamancer_core::Quantity::from_units(1),
        })
    }

    fn gap() -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(0),
            kind: ControlKind::Gap {
                subscription: SubscriptionRef {
                    instrument: Instrument::from_static(ProviderId::from_static("t"), "X"),
                    kind: EventKind::Trade,
                },
                span: Some(GapSpan::new(Timestamp(1), Timestamp(2))),
            },
        })
    }

    #[test]
    fn starts_empty() {
        let s = LiveStats::new(Timestamp(0));
        assert_eq!(s.seq_position(), None);
        assert_eq!(s.last_source_ts(), None);
        assert_eq!(s.last_rx_ts(), None);
        assert_eq!(s.gap_count(), 0);
    }

    #[test]
    fn records_data_and_gaps() {
        let s = LiveStats::new(Timestamp(0));
        s.record_event(&trade(100, 0));
        s.record_event(&trade(200, 1));
        assert_eq!(s.seq_position(), Some(Seq(1)));
        assert_eq!(s.last_source_ts(), Some(Timestamp(200)));
        assert_eq!(s.last_rx_ts(), Some(Timestamp(205)));
        assert_eq!(s.gap_count(), 0);
        s.record_event(&gap());
        assert_eq!(s.gap_count(), 1);
        // A gap takes no seq slot.
        assert_eq!(s.seq_position(), Some(Seq(1)));
    }

    #[test]
    fn a_replayed_event_records_position_and_gaps_but_no_timestamps() {
        let s = LiveStats::new(Timestamp(0));
        s.record_replay(&trade(100, 3));
        assert_eq!(s.seq_position(), Some(Seq(3)));
        assert_eq!(s.last_source_ts(), None);
        assert_eq!(s.last_rx_ts(), None);
        s.record_replay(&gap());
        assert_eq!(s.gap_count(), 1);
    }

    #[test]
    fn live_stats_retain_bounded_recent_gap_spans() {
        let stats = LiveStats::new(Timestamp(0));
        for i in 0..10_i64 {
            stats.record_event(&MarketEvent::Control(Control {
                at: Timestamp(1_000 + i),
                kind: ControlKind::Gap {
                    subscription: SubscriptionRef {
                        instrument: Instrument::from_static(ProviderId::from_static("p"), "X"),
                        kind: EventKind::Trade,
                    },
                    span: Some(GapSpan::new(Timestamp(i), Timestamp(i + 1))),
                },
            }));
        }
        let spans = stats.recent_gaps();
        assert_eq!(spans.len(), 8); // RECENT_GAPS_CAP — oldest two evicted
        assert_eq!(spans[0].from_source_ts, Timestamp(2));
        assert_eq!(stats.last_gap_rx_ts(), Some(Timestamp(1_009)));
        assert_eq!(stats.gap_count(), 10);
    }

    #[test]
    fn the_last_gap_time_never_moves_back() {
        let stats = LiveStats::new(Timestamp(0));
        let gap_at = |at: i64| {
            MarketEvent::Control(Control {
                at: Timestamp(at),
                kind: ControlKind::Gap {
                    subscription: SubscriptionRef {
                        instrument: Instrument::from_static(ProviderId::from_static("p"), "X"),
                        kind: EventKind::Trade,
                    },
                    span: None,
                },
            })
        };
        stats.record_event(&gap_at(1_009));
        stats.record_event(&gap_at(1_005));
        assert_eq!(stats.last_gap_rx_ts(), Some(Timestamp(1_009)));
    }

    /// The states `inputs` move a fresh subscription through, one per
    /// input, `None` where an input changes nothing.
    fn folded(inputs: &[ProviderEvent]) -> Vec<Option<SubscriptionState>> {
        let mut held = HeldState::default();
        inputs.iter().map(|ev| held.fold(ev)).collect()
    }

    #[test]
    fn an_ended_subscription_stays_ended() {
        let up = SubscriptionState::Up {
            data: MarketDataState::Delayed,
        };
        assert_eq!(
            folded(&[
                ProviderEvent::Subscription { active: false },
                ProviderEvent::Connected,
                ProviderEvent::DataState {
                    state: MarketDataState::Delayed,
                },
                ProviderEvent::Subscription { active: true },
            ]),
            [Some(SubscriptionState::Ended), None, None, None]
        );
        let mut held = HeldState::default();
        held.fold(&ProviderEvent::DataState {
            state: MarketDataState::Delayed,
        });
        assert_eq!(
            held.fold(&ProviderEvent::Subscription { active: true }),
            Some(up)
        );
    }

    #[test]
    fn a_gap_or_a_venue_error_leaves_the_state() {
        let span = GapSpan::new(Timestamp(1), Timestamp(2));
        assert_eq!(
            folded(&[
                ProviderEvent::Gap { span },
                ProviderEvent::Error {
                    message: "x".into(),
                },
                ProviderEvent::Disconnected {
                    reason: "x".into(),
                    cause: DisconnectCause::Disabled,
                },
                ProviderEvent::Error {
                    message: "x".into(),
                },
            ]),
            [
                None,
                None,
                Some(SubscriptionState::Down {
                    cause: DownCause::Provider(DisconnectCause::Disabled),
                }),
                None,
            ]
        );
    }

    /// A provider disabled at 100 (not a fault), then re-enabled, whose
    /// reconnect fails at 200 with no `Connected` between, as the hub's
    /// failed connect sends: the stream is `Stale` since 200, when the
    /// fault began, not since the disable.
    #[test]
    fn stale_since_is_when_the_fault_began_not_the_disable() {
        use datamancer_core::{CacheSnapshot, HealthView, Liveness, SystemSnapshot};
        let stats = LiveStats::new(Timestamp(0));
        stats.fold_state(&ProviderEvent::Connected, Timestamp(10));
        stats.fold_state(&ProviderEvent::Subscription { active: true }, Timestamp(20));
        stats.fold_state(
            &ProviderEvent::Disconnected {
                reason: "provider disabled".into(),
                cause: DisconnectCause::Disabled,
            },
            Timestamp(100),
        );
        stats.fold_state(
            &ProviderEvent::Disconnected {
                reason: "connect failed".into(),
                cause: DisconnectCause::Error,
            },
            Timestamp(200),
        );
        let snap = stats.snapshot(
            Instrument::from_static(ProviderId::from_static("t"), "X"),
            EventKind::Trade,
            1,
        );
        let system = SystemSnapshot::new(
            Timestamp(300),
            vec![],
            CacheSnapshot::new(vec![], None),
            vec![snap],
            vec![],
        );
        let view = HealthView::from_snapshot(&system, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(
            view.streams[0].liveness,
            Liveness::Stale {
                since: Timestamp(200)
            }
        );
    }

    #[test]
    fn a_poisoned_stats_lock_still_folds_states() {
        let stats = std::sync::Arc::new(LiveStats::new(Timestamp(0)));
        let holder = std::sync::Arc::clone(&stats);
        let _ = std::thread::spawn(move || {
            let _slot = holder.subscription.lock().unwrap();
            panic!("poison the subscription lock");
        })
        .join();
        assert!(stats.subscription.is_poisoned());
        let down = ProviderEvent::Disconnected {
            cause: DisconnectCause::Error,
            reason: String::new(),
        };
        assert!(stats.fold_state(&down, Timestamp(1)).is_some());
        assert_eq!(
            stats.held_state().0,
            SubscriptionState::Down {
                cause: DownCause::Provider(DisconnectCause::Error)
            }
        );
    }

    #[test]
    fn backfilling_flag_sets_and_clears() {
        let stats = LiveStats::new(Timestamp(0));
        assert!(!stats.backfilling());
        stats.set_backfilling(true);
        assert!(stats.backfilling());
        stats.set_backfilling(false);
        assert!(!stats.backfilling());
    }
}

#[cfg(test)]
mod end_opens_tests {
    use super::{ClientController, PairCommand, Waiting};
    use crate::PersistenceOptions;
    use crate::session::quiet_provider::QuietProvider;
    use datamancer_core::{EventKind, Instrument, LiveScope, ProviderId};
    use tokio::sync::{mpsc, oneshot};

    /// The sessions of `controller`'s datamancer, and the subscriptions
    /// requested from its provider.
    fn open_count(controller: &ClientController) -> (usize, u32) {
        let snapshot = controller.dm.snapshot_live();
        (
            snapshot.authoritative_sessions.len(),
            snapshot.providers[0].active_subscriptions,
        )
    }

    /// An open that has finished with its report not yet joined is let go
    /// with the rest, while the controller still delivers the close.
    #[tokio::test(start_paused = true)]
    async fn an_open_finished_but_not_joined_is_let_go() {
        let dm = crate::Datamancer::builder()
            .provider(Box::new(QuietProvider::new()))
            .build()
            .unwrap();
        let (_cmd_tx, cmd_rx) = mpsc::channel(1);
        let mut controller = ClientController::new(dm, cmd_rx, 8, None);
        let (reply, answer) = oneshot::channel();
        let waiting = Waiting::default();
        controller.run_or_queue(
            (
                Instrument::from_static(ProviderId::from_static("p"), "AAPL"),
                EventKind::Trade,
            ),
            PairCommand::Subscribe {
                scope: LiveScope::unseeded(),
                options: PersistenceOptions::none(),
                reply,
                caller: waiting.watch(),
            },
        );
        let settle = std::time::Duration::from_millis(100);
        tokio::time::sleep(settle).await;
        assert_eq!(open_count(&controller), (1, 1), "the open has finished");

        controller.end_opens();
        tokio::time::timeout(settle, answer)
            .await
            .expect("the caller is told while the close is delivered")
            .expect_err("the open is not answered");
        tokio::time::sleep(settle).await;
        assert_eq!(open_count(&controller), (0, 0));
        assert!(controller.subscribed_pairs().is_empty());
    }
}

#[cfg(test)]
mod client_ring_tests {
    use super::{ClientRing, Lost};
    use datamancer_core::{
        Control, ControlKind, EventKind, GapSpan, Instrument, MarketDataState, MarketEvent, Price,
        ProviderId, Seq, SubscriptionRef, SubscriptionState, Timestamp, Trade,
    };

    fn inst(symbol: &str) -> Instrument {
        Instrument::new(ProviderId::from_static("p"), symbol).unwrap()
    }

    fn trades(symbol: &str) -> SubscriptionRef {
        SubscriptionRef {
            instrument: inst(symbol),
            kind: EventKind::Trade,
        }
    }

    fn trade(symbol: &str, ts: i64, seq: u64) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: inst(symbol),
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(ts),
            seq: Seq(seq),
            price: Price::from_f64_round(1.0),
            size: datamancer_core::Quantity::from_units(1),
        })
    }

    fn gap(symbol: &str, from: i64, to: i64) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(from),
            kind: ControlKind::Gap {
                subscription: trades(symbol),
                span: Some(GapSpan::new(Timestamp(from), Timestamp(to))),
            },
        })
    }

    #[test]
    fn under_capacity_records_no_gaps() {
        let mut ring = ClientRing::new(4);
        ring.push(trade("AAPL", 100, 0));
        ring.push(trade("MSFT", 200, 1));
        let (gaps, events) = ring.into_parts();
        assert!(gaps.is_empty());
        assert_eq!(events.len(), 2);
    }

    #[test]
    fn overflow_accounts_per_subscription() {
        // Capacity 2; interleave two instruments and overflow so each loses one.
        let mut ring = ClientRing::new(2);
        ring.push(trade("AAPL", 100, 0)); // evicted
        ring.push(trade("MSFT", 200, 1)); // evicted
        ring.push(trade("AAPL", 300, 2));
        ring.push(trade("MSFT", 400, 3));
        let (gaps, events) = ring.into_parts();
        // Two affected subscriptions -> two spans, in first-owed order.
        assert_eq!(
            gaps,
            [
                (
                    trades("AAPL"),
                    Some(GapSpan::new(Timestamp(100), Timestamp(101)))
                ),
                (
                    trades("MSFT"),
                    Some(GapSpan::new(Timestamp(200), Timestamp(201)))
                ),
            ]
        );
        assert_eq!(events.len(), 2);
    }

    /// Two kinds on one instrument lose data apart: each has its own `Gap`.
    #[test]
    fn two_kinds_on_one_instrument_have_a_gap_each() {
        let mut ring = ClientRing::new(1);
        ring.push(trade("AAPL", 100, 0));
        let mut bar = trade("AAPL", 200, 5);
        if let MarketEvent::Trade(t) = &bar {
            bar = MarketEvent::Bar(datamancer_core::Bar {
                instrument: t.instrument.clone(),
                interval: datamancer_core::BarInterval::OneMinute,
                source_ts: t.source_ts,
                rx_ts: t.rx_ts,
                seq: t.seq,
                open: t.price,
                high: t.price,
                low: t.price,
                close: t.price,
                volume: t.size,
            });
        }
        ring.push(bar);
        ring.push(trade("AAPL", 300, 1));
        let (gaps, _) = ring.into_parts();
        let kinds: Vec<EventKind> = gaps.iter().map(|(s, _)| s.kind).collect();
        assert_eq!(
            kinds,
            [
                EventKind::Trade,
                EventKind::Bar(datamancer_core::BarInterval::OneMinute)
            ]
        );
    }

    /// An instrument's trades and quotes overflowing one ring are two
    /// subscriptions, each owed a `Gap` of its own span, in the order they
    /// first lost data.
    #[test]
    fn trades_and_quotes_of_one_instrument_have_a_gap_each() {
        let quote = |ts: i64, seq: u64| {
            MarketEvent::Quote(datamancer_core::Quote {
                instrument: inst("AAPL"),
                source_ts: Timestamp(ts),
                rx_ts: Timestamp(ts),
                seq: Seq(seq),
                bid: Price::from_f64_round(1.0),
                bid_size: datamancer_core::Quantity::from_units(1),
                ask: Price::from_f64_round(1.0),
                ask_size: datamancer_core::Quantity::from_units(1),
            })
        };
        let mut ring = ClientRing::new(2);
        ring.push(trade("AAPL", 100, 0)); // evicted
        ring.push(quote(150, 0)); // evicted
        ring.push(trade("AAPL", 200, 1)); // evicted
        ring.push(quote(250, 1));
        ring.push(trade("AAPL", 300, 2));
        let (gaps, events) = ring.into_parts();
        assert_eq!(
            gaps,
            [
                (
                    trades("AAPL"),
                    Some(GapSpan::new(Timestamp(100), Timestamp(201)))
                ),
                (
                    SubscriptionRef {
                        instrument: inst("AAPL"),
                        kind: EventKind::Quote,
                    },
                    Some(GapSpan::new(Timestamp(150), Timestamp(151)))
                ),
            ]
        );
        assert_eq!(events.len(), 2);
    }

    /// The dropped stream was last sent a subscription's end, which the
    /// retaken stream is owed again; while it is detached a next
    /// subscription of the pair comes up and ends with no data, and a third
    /// comes up. The ring evicts the second's state but still holds its
    /// end. The drain hands over that end in place of the one owed again,
    /// as it does when the ring evicts the end too: a lifetime that lost
    /// nothing and ended is told only its end, and an `Ended` is never told
    /// twice in a row. The end owed again is no miss.
    #[test]
    fn a_ring_after_a_sent_end_hands_over_one_end_for_a_held_one() {
        let mut ring = ClientRing::after(2, sent_of([aapl(5, SubscriptionState::Ended)]));
        let mut lost = Lost::default();
        for ev in [
            aapl(20, up(MarketDataState::Delayed)),
            aapl(25, SubscriptionState::Ended),
            aapl(30, up(MarketDataState::Delayed)),
        ] {
            lost += ring.push(ev);
        }
        let (events, forgotten) = ring.drain();
        lost += Lost::states(forgotten);
        let tags: Vec<i64> = events.iter().map(tag).collect();
        assert_eq!(tags, [25, 30]);
        assert_eq!(
            lost,
            Lost::states(1),
            "the second subscription's state, and no data"
        );
    }

    /// What a stream was sent, once it was sent `events` in order.
    fn sent_of(events: impl IntoIterator<Item = MarketEvent>) -> super::Sent {
        let mut sent = super::Sent::default();
        for ev in events {
            let noting = sent.noting(&ev);
            sent.note(noting);
        }
        sent
    }

    /// A state of the subscription of `symbol` and `kind`, raised at `at`,
    /// which tells it apart in the drained events.
    fn state(symbol: &str, kind: EventKind, at: i64, state: SubscriptionState) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(at),
            kind: ControlKind::Stream {
                subscription: SubscriptionRef {
                    instrument: inst(symbol),
                    kind,
                },
                state,
            },
        })
    }

    fn up(data: MarketDataState) -> SubscriptionState {
        SubscriptionState::Up { data }
    }

    /// AAPL trades' state, raised at `at`.
    fn aapl(at: i64, of: SubscriptionState) -> MarketEvent {
        state("AAPL", EventKind::Trade, at, of)
    }

    /// A data event's `seq`, a spanned `Gap`'s start (its `at` is the wall
    /// clock), or another control's time.
    fn tag(ev: &MarketEvent) -> i64 {
        match ev {
            MarketEvent::Control(Control {
                kind: ControlKind::Gap {
                    span: Some(span), ..
                },
                ..
            }) => span.from_source_ts.0,
            MarketEvent::Control(c) => c.at.0,
            _ => i64::try_from(ev.seq().unwrap().0).unwrap(),
        }
    }

    /// What a drained ring hands the consumer, as `(tag, what)`, by
    /// [`tag`].
    fn drained(ring: ClientRing) -> Vec<(i64, String)> {
        ring.drain()
            .0
            .into_iter()
            .map(|ev| (tag(&ev), describe(&ev)))
            .collect()
    }

    /// What `ev` is, for an assertion.
    fn describe(ev: &MarketEvent) -> String {
        match ev {
            MarketEvent::Control(c) => match &c.kind {
                ControlKind::Gap { subscription, .. } => {
                    format!("gap {}", subscription.instrument.symbol())
                }
                ControlKind::Stream {
                    subscription,
                    state,
                } => format!(
                    "state {} {:?} {state:?}",
                    subscription.instrument.symbol(),
                    subscription.kind
                ),
                other @ ControlKind::SessionClosing => format!("{other:?}"),
            },
            _ => "data".to_string(),
        }
    }

    /// A detached ring that overflows on a busy subscription evicts its
    /// state, which came first; the flush still hands over the last state
    /// ahead of the survivors. Every print lost arrived under that state,
    /// so a consumer gets the state first, then the `Gap`, whether it was
    /// told the subscription or not.
    #[test]
    fn an_overflowing_ring_keeps_a_subscriptions_last_state() {
        let overflow = |mut ring: ClientRing| {
            ring.push(aapl(0, up(MarketDataState::Delayed)));
            for seq in 1..=4 {
                ring.push(trade("AAPL", 100 * i64::try_from(seq).unwrap(), seq));
            }
            drained(ring)
        };
        let state = (0, "state AAPL Trade Up { data: Delayed }".to_string());
        let gap = (100, "gap AAPL".to_string());
        let expected = [state, gap, (3, "data".to_string()), (4, "data".to_string())];
        assert_eq!(overflow(ClientRing::new(2)), expected);
        assert_eq!(overflow(ClientRing::told(2, [trades("AAPL")])), expected);
    }

    /// A subscription ends and a new one of its pair begins while the client
    /// is detached. Once the ring evicts the first subscription's end, the
    /// state it kept from that subscription is forgotten: the drain hands
    /// over the end, then the second subscription's events.
    #[test]
    fn an_ended_subscriptions_kept_state_does_not_open_the_next_one() {
        let mut ring = ClientRing::new(3);
        ring.push(aapl(10, SubscriptionState::Pending));
        ring.push(aapl(11, up(MarketDataState::Realtime)));
        ring.push(aapl(14, up(MarketDataState::Delayed)));
        // The client's own unsubscribe.
        ring.push(aapl(15, SubscriptionState::Ended));
        // Second subscription, a new authoritative session from seq 0.
        ring.push(aapl(20, SubscriptionState::Pending));
        ring.push(aapl(21, up(MarketDataState::Delayed)));
        ring.push(trade("AAPL", 100, 2));
        let tags: Vec<i64> = drained(ring).into_iter().map(|(tag, _)| tag).collect();
        assert_eq!(tags, [15, 20, 21, 2]);
    }

    /// Two subscriptions of a pair end while the client is detached, the
    /// second losing no data. The drain hands over only the last end: the
    /// consumer is never told `Ended` twice in a row.
    #[test]
    fn a_ring_does_not_hand_over_two_ends_in_a_row() {
        let mut ring = ClientRing::new(1);
        ring.push(aapl(10, up(MarketDataState::Delayed)));
        ring.push(aapl(15, SubscriptionState::Ended));
        ring.push(aapl(20, up(MarketDataState::Delayed)));
        ring.push(aapl(25, SubscriptionState::Ended));
        let tags: Vec<i64> = drained(ring).into_iter().map(|(tag, _)| tag).collect();
        assert_eq!(tags, [25]);
    }

    /// A subscription the consumer was told nothing of comes up, loses
    /// data and ends while it is detached, and the ring evicts all of it.
    /// The drain tells its state first, then its `Gap`, then its end.
    #[test]
    fn an_untold_subscription_is_told_its_state_before_its_loss_and_end() {
        let mut ring = ClientRing::new(1);
        ring.push(aapl(10, up(MarketDataState::Delayed)));
        ring.push(trade("AAPL", 300, 0));
        ring.push(trade("AAPL", 301, 1));
        ring.push(aapl(25, SubscriptionState::Ended));
        ring.push(trade("MSFT", 400, 0));
        let tags: Vec<i64> = drained(ring).into_iter().map(|(tag, _)| tag).collect();
        assert_eq!(tags, [10, 300, 25, 0]);
    }

    /// The dropped stream was last sent a subscription's end; a next
    /// subscription of the pair comes up and ends with no data while it is
    /// detached. The drain hands over one end only: the evicted one folds
    /// into the end owed again.
    #[test]
    fn a_ring_after_a_sent_end_hands_over_one_end() {
        let mut ring = ClientRing::after(1, sent_of([aapl(5, SubscriptionState::Ended)]));
        ring.push(aapl(20, up(MarketDataState::Delayed)));
        ring.push(aapl(25, SubscriptionState::Ended));
        ring.push(trade("MSFT", 300, 0));
        let tags: Vec<i64> = drained(ring).into_iter().map(|(tag, _)| tag).collect();
        assert_eq!(tags, [25, 0]);
    }

    /// A second subscription of a pair loses data while the client is
    /// detached, after the first ended. Its state and `Gap` are handed over
    /// after the first's end and before its own.
    #[test]
    fn a_later_subscriptions_loss_is_handed_over_after_the_end_before_it() {
        let mut ring = ClientRing::new(1);
        ring.push(aapl(10, up(MarketDataState::Delayed)));
        ring.push(aapl(15, SubscriptionState::Ended));
        ring.push(aapl(20, up(MarketDataState::Realtime)));
        ring.push(trade("AAPL", 300, 0));
        ring.push(aapl(25, SubscriptionState::Ended));
        assert_eq!(
            drained(ring),
            [
                (15, "state AAPL Trade Ended".to_string()),
                (20, "state AAPL Trade Up { data: Realtime }".to_string()),
                (300, "gap AAPL".to_string()),
                (25, "state AAPL Trade Ended".to_string()),
            ]
        );
    }

    /// A state the dropped stream was sent, owed again at a retake, is
    /// still told after the `Gap` when the ring's first survivor of its
    /// subscription is the end, so the end follows a state the new stream
    /// was told; the ring evicted nothing, so nothing is counted as missed.
    #[test]
    fn a_state_owed_again_at_a_retake_is_told_before_the_end_that_follows() {
        let sent = sent_of([aapl(11, up(MarketDataState::Realtime))]);
        let mut ring = ClientRing::after(8, sent);
        // Detached after the drop, the old subscription ends and a new one starts.
        ring.push(aapl(15, SubscriptionState::Ended));
        ring.push(aapl(20, SubscriptionState::Pending));
        ring.push(trade("AAPL", 100, 0));
        let (events, missed) = ring.drain();
        let told: Vec<String> = events.iter().map(describe).collect();
        assert_eq!(
            told,
            [
                "gap AAPL",
                "state AAPL Trade Up { data: Realtime }",
                "state AAPL Trade Ended",
                "state AAPL Trade Pending",
                "data",
            ]
        );
        assert_eq!(missed, 0, "the ring evicted nothing");
    }

    /// A dropped stream sent a subscription's `Ended` and then something of
    /// the pair's next subscription is owed again, at a retake, a `Gap` of
    /// unknown span for what it was sent of the ended one before its end,
    /// then that end, then the next one's `Gap` and its state; and for a
    /// subscription it was last sent the `Ended` of, that `Gap` and end.
    #[test]
    fn a_retake_owes_the_end_then_the_open_lifetimes_gap_and_state() {
        let sent = sent_of([
            aapl(10, up(MarketDataState::Delayed)),
            trade("AAPL", 100, 0),
            aapl(15, SubscriptionState::Ended),
            aapl(20, SubscriptionState::Pending),
            state("MSFT", EventKind::Trade, 30, up(MarketDataState::Delayed)),
            state("MSFT", EventKind::Trade, 35, SubscriptionState::Ended),
        ]);
        let (events, missed) = ClientRing::after(4, sent).drain();
        let what: Vec<String> = events
            .iter()
            .map(|ev| match ev {
                MarketEvent::Control(Control {
                    kind:
                        ControlKind::Stream {
                            subscription,
                            state,
                        },
                    ..
                }) => format!("{} {state:?}", subscription.instrument.symbol()),
                MarketEvent::Control(Control {
                    kind: ControlKind::Gap { subscription, span },
                    ..
                }) => format!("{} gap {span:?}", subscription.instrument.symbol()),
                other => format!("{other:?}"),
            })
            .collect();
        assert_eq!(
            what,
            [
                "AAPL gap None",
                "AAPL Ended",
                "AAPL gap None",
                "AAPL Pending",
                "MSFT gap None",
                "MSFT Ended",
            ]
        );
        assert_eq!(missed, 0);
    }

    /// Of two evicted states of one subscription the later is kept, each
    /// subscription keeps its own, and each is handed over in the order its
    /// subscription was first owed, its `Gap` before its state for a
    /// consumer already told the subscription.
    #[test]
    fn a_ring_keeps_the_last_state_of_each_subscription() {
        let mut ring = ClientRing::told(1, [trades("AAPL")]);
        ring.push(aapl(0, SubscriptionState::Pending));
        ring.push(trade("AAPL", 100, 1));
        ring.push(aapl(2, up(MarketDataState::Realtime)));
        ring.push(state(
            "AAPL",
            EventKind::Quote,
            0,
            up(MarketDataState::Delayed),
        ));
        ring.push(trade("AAPL", 300, 3));
        assert_eq!(
            drained(ring),
            [
                (100, "gap AAPL".to_string()),
                (2, "state AAPL Trade Up { data: Realtime }".to_string()),
                (0, "state AAPL Quote Up { data: Delayed }".to_string()),
                (3, "data".to_string()),
            ]
        );
    }

    /// A told subscription whose state is evicted with no `Gap` pending,
    /// then its data: every print lost arrived under that state, so the
    /// state is handed over before the `Gap`.
    #[test]
    fn a_ring_hands_over_an_evicted_state_before_the_loss_after_it() {
        let mut ring = ClientRing::told(1, [trades("AAPL")]);
        ring.push(aapl(0, SubscriptionState::Pending));
        ring.push(trade("AAPL", 100, 1));
        ring.push(trade("AAPL", 200, 2));
        assert_eq!(
            drained(ring),
            [
                (0, "state AAPL Trade Pending".to_string()),
                (100, "gap AAPL".to_string()),
                (2, "data".to_string()),
            ]
        );
    }

    /// A told subscription that lost data, then had its state evicted,
    /// then lost more: the one widened `Gap` covers loss from before the
    /// state, so it is handed over first.
    #[test]
    fn a_ring_hands_over_a_gap_pending_at_an_evicted_state_first() {
        let mut ring = ClientRing::told(1, [trades("AAPL")]);
        ring.push(trade("AAPL", 100, 1));
        ring.push(aapl(2, SubscriptionState::Pending));
        ring.push(trade("AAPL", 300, 3));
        ring.push(trade("AAPL", 400, 4));
        assert_eq!(
            drained(ring),
            [
                (100, "gap AAPL".to_string()),
                (2, "state AAPL Trade Pending".to_string()),
                (4, "data".to_string()),
            ]
        );
    }

    /// A subscription the client was told, and that ended while it was
    /// detached, loses its evicted state when the end itself is still in
    /// the ring at the flush and none of its data survives ahead of the end,
    /// and the client is counted as having missed it.
    #[test]
    fn an_ended_subscriptions_evicted_state_is_gone_when_its_end_survives() {
        let mut ring = ClientRing::told(1, [trades("AAPL")]);
        let mut lost = Lost::default();
        for ev in [
            aapl(0, up(MarketDataState::Delayed)),
            trade("AAPL", 100, 1),
            trade("AAPL", 200, 2),
            aapl(3, SubscriptionState::Ended),
        ] {
            lost += ring.push(ev);
        }
        let (events, forgotten) = ring.drain();
        lost += Lost::states(forgotten);
        let ups = events
            .iter()
            .filter(|ev| {
                matches!(
                    ev,
                    MarketEvent::Control(Control {
                        kind: ControlKind::Stream {
                            state: SubscriptionState::Up { .. },
                            ..
                        },
                        ..
                    })
                )
            })
            .count();
        assert_eq!(
            ups, 0,
            "the ended subscription's evicted state was delivered"
        );
        assert_eq!(
            lost,
            Lost {
                events: 2,
                states: 1
            },
            "the evicted trades, and apart from them the forgotten state"
        );
    }

    /// An evicted `Ended` is kept and handed over: a subscription the
    /// ring evicted the end of is still told it ended, with no earlier state
    /// of it after the end.
    #[test]
    fn an_evicted_end_is_handed_over() {
        let mut ring = ClientRing::new(1);
        ring.push(aapl(0, up(MarketDataState::Delayed)));
        ring.push(aapl(1, SubscriptionState::Ended));
        ring.push(trade("MSFT", 100, 0));
        assert_eq!(
            drained(ring),
            [
                (1, "state AAPL Trade Ended".to_string()),
                (0, "data".to_string()),
            ]
        );
    }

    /// An end kept from one subscription comes before a later subscription
    /// of the pair: the later one's kept state is not replaced by the end
    /// and does not replace it, and the consumer's last word on the pair is
    /// the later subscription's state.
    #[test]
    fn a_kept_end_comes_before_the_next_subscriptions_state() {
        let mut ring = ClientRing::new(1);
        ring.push(aapl(3, up(MarketDataState::Delayed)));
        ring.push(aapl(4, SubscriptionState::Ended));
        ring.push(aapl(0, SubscriptionState::Pending));
        ring.push(trade("MSFT", 100, 0));
        assert_eq!(
            drained(ring),
            [
                (4, "state AAPL Trade Ended".to_string()),
                (0, "state AAPL Trade Pending".to_string()),
                (0, "data".to_string()),
            ]
        );
    }

    /// Data `seq` never decreases within a subscription through the ring's
    /// evictions and re-attaches, however states, `Gap`s and two
    /// subscriptions' data interleave. Controls take no `seq`, so the owed
    /// `Gap` and states handed over ahead of the survivors leave the order of
    /// data alone.
    #[test]
    fn data_seq_never_falls_through_eviction_and_reattach() {
        for seed in 0..32_u64 {
            let mut random = seed;
            let mut next = || {
                random = random
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                random >> 33
            };
            let mut ring = ClientRing::new(3);
            let mut got = Vec::new();
            let mut seqs = [0, 0];
            for at in 0..300 {
                let symbol = ["AAPL", "MSFT"][usize::from(next() % 2 == 0)];
                let which = usize::from(symbol == "MSFT");
                match next() % 8 {
                    0 => {
                        ring.push(state(
                            symbol,
                            EventKind::Trade,
                            at,
                            up(MarketDataState::Delayed),
                        ));
                    }
                    1 => {
                        ring.push(state(
                            symbol,
                            EventKind::Trade,
                            at,
                            SubscriptionState::Pending,
                        ));
                    }
                    2 => {
                        ring.push(gap(symbol, at, at + 1));
                    }
                    3 => {
                        got.extend(ring.drain().0);
                        ring = ClientRing::new(3);
                    }
                    _ => {
                        ring.push(trade(symbol, at, seqs[which]));
                        seqs[which] += 1;
                    }
                }
            }
            got.extend(ring.drain().0);
            for symbol in ["AAPL", "MSFT"] {
                let seqs: Vec<u64> = got
                    .iter()
                    .filter(
                        |ev| matches!(ev, MarketEvent::Trade(t) if t.instrument == inst(symbol)),
                    )
                    .filter_map(MarketEvent::seq)
                    .map(|s| s.0)
                    .collect();
                assert!(
                    seqs.windows(2).all(|w| w[0] < w[1]),
                    "seed {seed} {symbol}: {seqs:?}"
                );
            }
        }
    }

    /// A pair ends, is subscribed again, takes a trade and ends again while
    /// the client is detached. The ring evicts the first end and the second
    /// subscription's state, and the trade survives: the drain hands over
    /// the state before the trade, so the trade never follows the old end.
    #[test]
    fn a_resubscriptions_surviving_data_is_handed_over_after_its_state() {
        let mut ring = ClientRing::new(2);
        ring.push(aapl(0, SubscriptionState::Ended));
        ring.push(aapl(1, SubscriptionState::Pending));
        ring.push(trade("AAPL", 2, 0));
        ring.push(aapl(3, SubscriptionState::Ended));
        let (events, _) = ring.drain();
        let events: Vec<MarketEvent> = events.into_iter().collect();
        let trade_at = events
            .iter()
            .position(|e| matches!(e, MarketEvent::Trade(_)))
            .unwrap();
        let before = &events[trade_at - 1];
        assert!(
            matches!(
                before,
                MarketEvent::Control(Control {
                    kind: ControlKind::Stream {
                        state: SubscriptionState::Pending,
                        ..
                    },
                    ..
                })
            ),
            "the new subscription's trade follows its own state: {events:#?}"
        );
    }

    /// A kept state the ring later forgets, when it evicts its
    /// subscription's end, is never delivered, so that eviction counts it
    /// as a forgotten state, not as missed data: every pushed event is
    /// either drained or counted lost.
    #[test]
    fn a_forgotten_kept_state_is_counted_as_forgotten_not_dropped() {
        let mut ring = ClientRing::new(1);
        let pushed = [
            aapl(0, SubscriptionState::Pending),
            aapl(1, up(MarketDataState::Delayed)),
            aapl(2, SubscriptionState::Ended),
            aapl(3, SubscriptionState::Pending),
        ];
        let total = pushed.len() as u64;
        let mut lost = Lost::default();
        for ev in pushed {
            lost += ring.push(ev);
        }
        let (events, forgotten) = ring.drain();
        lost += Lost::states(forgotten);
        let delivered = events.len() as u64;
        assert_eq!(lost.events, 0, "no data was pushed, so none was dropped");
        assert_eq!(
            delivered + lost.states,
            total,
            "pushed {total}, delivered {delivered}, counted lost {lost:?}"
        );
    }

    /// ADVERSARIAL: `ResumeBufferSnapshot::dropped_events` counts data events
    /// missed to overflow eviction and `forgotten_states` owed states never
    /// sent. An evicted `Gap` is neither (it folds into the owed `Gap` and is
    /// told), so its eviction must count nothing.
    #[test]
    fn an_evicted_gap_is_not_counted_dropped() {
        let mut ring = ClientRing::new(1);
        let mut lost = ring.push(gap("AAPL", 100, 201));
        lost += ring.push(trade("AAPL", 300, 6)); // evicts the gap control
        let (_events, forgotten) = ring.drain();
        lost += Lost::states(forgotten);
        assert_eq!(lost, Lost::default(), "no data event or state was lost");
    }

    #[test]
    fn evicted_gap_control_folds_into_its_subscription() {
        let mut ring = ClientRing::new(1);
        ring.push(gap("AAPL", 100, 201));
        ring.push(trade("AAPL", 300, 6)); // evicts the gap control
        let (gaps, events) = ring.into_parts();
        assert_eq!(
            gaps,
            [(
                trades("AAPL"),
                Some(GapSpan::new(Timestamp(100), Timestamp(201)))
            )]
        );
        assert_eq!(events.len(), 1);
    }

    /// A loss of unknown span makes its subscription's whole span unknown.
    #[test]
    fn an_evicted_gap_of_unknown_span_leaves_the_span_unknown() {
        let mut ring = ClientRing::new(1);
        ring.push(trade("AAPL", 100, 4));
        ring.push(MarketEvent::Control(Control {
            at: Timestamp(0),
            kind: ControlKind::Gap {
                subscription: trades("AAPL"),
                span: None,
            },
        }));
        ring.push(trade("AAPL", 300, 6));
        let (gaps, _) = ring.into_parts();
        assert_eq!(gaps, [(trades("AAPL"), None)]);
    }

    /// A client controller with no subscriptions, its stream not yet taken.
    fn controller() -> super::ClientController {
        super::ClientController::detached(8)
    }

    /// Take the controller's stream, as `ClientSession::take_events` does.
    async fn take(
        controller: &mut super::ClientController,
    ) -> tokio::sync::mpsc::Receiver<MarketEvent> {
        let (reply, rx) = tokio::sync::oneshot::channel();
        assert!(
            controller
                .handle_command(super::ClientCommand::Take(reply))
                .await
        );
        rx.await.unwrap().unwrap()
    }

    /// Hand the backlog to the sink, as the run loop does once it has room.
    async fn deliver_backlog(controller: &mut super::ClientController) {
        while let Some(ev) = controller.backlog.pop_front() {
            controller.deliver(ev).await;
        }
    }

    fn read_all(rx: &mut tokio::sync::mpsc::Receiver<MarketEvent>) -> Vec<i64> {
        let mut tags = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            tags.push(tag(&ev));
        }
        tags
    }

    /// The first stream is sent a subscription's `Ended`. The second is
    /// taken and dropped before the controller sends it the end owed again.
    /// The third is sent that end, and so is the fourth after the third is
    /// dropped: what is owed again is repeated at every retake.
    #[tokio::test]
    async fn an_end_owed_again_is_repeated_at_every_retake() {
        let mut controller = controller();
        let mut first = take(&mut controller).await;
        controller.deliver(aapl(5, SubscriptionState::Ended)).await;
        assert_eq!(read_all(&mut first), [5]);
        drop(first);

        // Taken and dropped before the run loop sent it anything.
        let second = take(&mut controller).await;
        drop(second);

        let mut third = take(&mut controller).await;
        deliver_backlog(&mut controller).await;
        assert_eq!(read_all(&mut third), [5], "the end, repeated");
        drop(third);

        let mut fourth = take(&mut controller).await;
        deliver_backlog(&mut controller).await;
        assert_eq!(read_all(&mut fourth), [5], "the end, repeated again");
    }

    /// The first stream is sent a subscription's data and then its `Ended`,
    /// and its consumer reads the state and the first print only before it
    /// drops the stream: the second print is lost unread. The stream taken
    /// next must tell that loss with a `Gap` ("Every loss is a `Gap` naming
    /// its subscription"), as it does when the subscription is still open.
    #[tokio::test]
    async fn a_retake_tells_the_unread_loss_of_a_lifetime_that_ended() {
        for ends in [false, true] {
            let mut controller = controller();
            let mut first = take(&mut controller).await;
            controller
                .deliver(aapl(1, up(MarketDataState::Realtime)))
                .await;
            controller.deliver(trade("AAPL", 100, 0)).await;
            controller.deliver(trade("AAPL", 101, 1)).await;
            if ends {
                controller.deliver(aapl(5, SubscriptionState::Ended)).await;
            }
            // Read the state and print 0; print 1 (and the end) stay unread.
            first.try_recv().unwrap();
            first.try_recv().unwrap();
            drop(first);

            let mut second = take(&mut controller).await;
            deliver_backlog(&mut controller).await;
            let mut told = Vec::new();
            while let Ok(ev) = second.try_recv() {
                told.push(describe(&ev));
            }
            assert!(
                told.iter().any(|t| t == "gap AAPL"),
                "ends={ends}: print 1 was lost unread, and the retake told {told:?}"
            );
        }
    }

    /// Every event the stream has ready, described.
    fn described(rx: &mut tokio::sync::mpsc::Receiver<MarketEvent>) -> Vec<String> {
        std::iter::from_fn(|| rx.try_recv().ok())
            .map(|ev| describe(&ev))
            .collect()
    }

    /// A pair unsubscribed before its opening state was routed, with
    /// thousands of events already queued for a consumer that has stopped
    /// reading: the state queued ahead of the `Ended` is kept, so the stream
    /// never reads an `Ended` with no state before it.
    #[tokio::test]
    async fn a_state_ahead_of_an_end_is_kept_behind_any_backlog() {
        let mut controller = controller();
        let filler = trade("MSFT", 1, 0);
        while controller.backlog.len() < 4096 {
            controller.backlog.push_back(filler.clone());
        }
        let key = (inst("AAPL"), EventKind::Trade);
        let unread: super::SubStream = Box::pin(futures::stream::iter([super::SubMsg::Event(
            aapl(1, SubscriptionState::Pending),
        )]));
        controller.tell_unread_state(&key, Some(unread));
        controller.end_subscription(&key);
        let told: Vec<_> = std::iter::from_fn(|| controller.backlog.pop_front())
            .filter(|ev| *ev != filler)
            .map(|ev| describe(&ev))
            .collect();
        assert_eq!(told, ["state AAPL Trade Pending", "state AAPL Trade Ended"]);
    }

    /// The `Pending` of a pair's next lifetime is queued behind the `Ended`
    /// of the one before, and that lifetime then ends. Once the earlier
    /// `Ended` has gone out, the lifetime's `Pending` goes ahead of its own
    /// `Ended`; while the earlier `Ended` is still queued, the lifetime folds
    /// into it.
    #[test]
    fn a_lifetime_queued_behind_an_end_folds_into_it_only_while_it_is_owed() {
        fn queue(backlog: &mut super::Backlog, at: i64, state: SubscriptionState) {
            let MarketEvent::Control(control) = aapl(at, state) else {
                unreachable!("a state is a control");
            };
            backlog.queue_local(control);
        }
        for (end_sent, told) in [(true, vec![1, 2, 3, 4]), (false, vec![1, 4])] {
            let mut backlog = super::Backlog::default();
            queue(&mut backlog, 1, SubscriptionState::Pending);
            queue(&mut backlog, 2, SubscriptionState::Ended);
            queue(&mut backlog, 3, SubscriptionState::Pending);
            let mut tags = Vec::new();
            if end_sent {
                tags.extend(
                    (0..2)
                        .filter_map(|_| backlog.pop_front())
                        .map(|ev| tag(&ev)),
                );
            }
            queue(&mut backlog, 4, SubscriptionState::Ended);
            tags.extend(std::iter::from_fn(|| backlog.pop_front()).map(|ev| tag(&ev)));
            assert_eq!(tags, told, "end_sent={end_sent}");
        }
    }

    /// A consumer that never reads while its client subscribes and
    /// unsubscribes one pair many times: each lifetime ends before any state
    /// of it is routed, and each one after the first, told nothing and
    /// having lost nothing, folds into the end before it. The backlog holds
    /// one pair's worth, and reads the first state, then one `Ended`.
    #[tokio::test]
    async fn a_subscribe_loop_on_an_unread_stream_keeps_one_pairs_worth() {
        let mut controller = controller();
        let _stream = take(&mut controller).await;
        let key = (inst("AAPL"), EventKind::Trade);
        for at in 0..10_000 {
            controller.routed.begin_lifetime(&key);
            let unread: super::SubStream = Box::pin(futures::stream::iter([super::SubMsg::Event(
                aapl(at, SubscriptionState::Pending),
            )]));
            controller.tell_unread_state(&key, Some(unread));
            controller.end_subscription(&key);
            assert!(controller.backlog.len() <= 2, "lifetime {at}");
        }
        let told: Vec<_> = std::iter::from_fn(|| controller.backlog.pop_front())
            .map(|ev| describe(&ev))
            .collect();
        assert_eq!(told, ["state AAPL Trade Pending", "state AAPL Trade Ended"]);
    }

    /// A first stream sent a subscription's state, a print and its `Ended`,
    /// of which its consumer reads the state only before dropping it.
    async fn ended_unread() -> super::ClientController {
        let mut controller = controller();
        let mut first = take(&mut controller).await;
        controller
            .deliver(aapl(1, up(MarketDataState::Realtime)))
            .await;
        controller.deliver(trade("AAPL", 100, 0)).await;
        controller.deliver(aapl(5, SubscriptionState::Ended)).await;
        first.try_recv().unwrap();
        drop(first);
        controller
    }

    /// The second stream is sent the `Gap` and the `Ended` owed again for
    /// the first, and dropped unread. The third opens like a new joiner of
    /// what the second was sent: the same `Gap`, then the same `Ended`.
    #[tokio::test]
    async fn a_retake_after_a_retake_dropped_unread_repeats_the_gap_and_end() {
        let mut controller = ended_unread().await;
        let second = take(&mut controller).await;
        deliver_backlog(&mut controller).await;
        assert_eq!(second.len(), 2, "sent the Gap and the Ended, unread");
        drop(second);

        let mut third = take(&mut controller).await;
        deliver_backlog(&mut controller).await;
        assert_eq!(
            described(&mut third),
            ["gap AAPL", "state AAPL Trade Ended"],
            "the print lost unread and the seq restart are told again"
        );
    }

    /// The second stream is sent the `Gap` owed again for the first and
    /// dropped before the `Ended` after it. The third is told the `Gap` and
    /// the `Ended`, not a state as if the lifetime were open, and so is a
    /// fourth taken after the third is dropped unread.
    #[tokio::test]
    async fn a_retake_dropped_between_the_repeated_gap_and_end_repeats_both() {
        let mut controller = ended_unread().await;
        let second = take(&mut controller).await;
        let gap = controller.backlog.pop_front().unwrap();
        controller.deliver(gap).await;
        drop(second);

        let mut third = take(&mut controller).await;
        deliver_backlog(&mut controller).await;
        assert_eq!(
            described(&mut third),
            ["gap AAPL", "state AAPL Trade Ended"]
        );
        drop(third);

        let mut fourth = take(&mut controller).await;
        deliver_backlog(&mut controller).await;
        assert_eq!(
            described(&mut fourth),
            ["gap AAPL", "state AAPL Trade Ended"]
        );
    }

    /// The second stream is sent only the `Gap` owed again for the first,
    /// and dropped before the `Ended` after it. The third is told that
    /// `Gap` and that `Ended`, and then, of the lifetime opened next, its
    /// own state and data: the repeated `Gap` opened no lifetime of its own.
    #[tokio::test]
    async fn a_retake_after_only_a_repeated_gap_tells_it_and_the_end_once() {
        let mut controller = ended_unread().await;
        let second = take(&mut controller).await;
        let gap = controller.backlog.pop_front().unwrap();
        controller.deliver(gap).await;
        drop(second);

        let mut third = take(&mut controller).await;
        deliver_backlog(&mut controller).await;
        assert_eq!(
            described(&mut third),
            ["gap AAPL", "state AAPL Trade Ended"]
        );

        let next = aapl(7, up(MarketDataState::Realtime));
        let next_state = describe(&next);
        controller.deliver(next).await;
        controller.deliver(trade("AAPL", 8, 0)).await;
        assert_eq!(described(&mut third), [next_state.as_str(), "data"]);
    }

    /// The first stream is sent a state and dropped. The second is sent only
    /// the `Gap` that opens the lifetime it rejoins, and dropped before that
    /// lifetime's state. The state, then a print, then the `Ended` overflow
    /// the ring before the third stream is taken: the third is told the
    /// `Gap`, the state it was never sent, then the `Ended`.
    #[tokio::test]
    async fn a_retaken_stream_is_told_the_state_of_a_lifetime_it_rejoined() {
        let mut controller = super::ClientController::detached(1);
        let state = aapl(1, up(MarketDataState::Realtime));
        let state_told = describe(&state);
        let first = take(&mut controller).await;
        controller.deliver(state).await;
        drop(first);

        let second = take(&mut controller).await;
        let gap = controller.backlog.pop_front().unwrap();
        controller.deliver(gap).await;
        drop(second);
        deliver_backlog(&mut controller).await;
        controller.deliver(trade("AAPL", 2, 0)).await;
        controller.deliver(aapl(3, SubscriptionState::Ended)).await;

        let mut third = take(&mut controller).await;
        deliver_backlog(&mut controller).await;
        assert_eq!(
            described(&mut third),
            ["gap AAPL", state_told.as_str(), "state AAPL Trade Ended"]
        );
    }

    /// A tiny deterministic generator.
    struct Lcg(u64);

    impl Lcg {
        fn below(&mut self, n: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % n
        }
    }

    /// Random runs of one subscription's lifetimes against random reads,
    /// drops and retakes of the client's stream, checked against the
    /// promises on `ControlKind::Stream`, `ClientSession::take_events` and
    /// the README's loss rule. Some runs drop two streams in a row that were
    /// sent something and read nothing, so the loss check covers a retake
    /// after a retake dropped unread.
    #[tokio::test]
    async fn random_retakes_keep_the_stream_promises() {
        const RUNS: u64 = 4000;
        let mut failures = Vec::new();
        let mut two_unread = 0;
        for seed in 0..RUNS {
            match retake_run(seed).await {
                Ok(reached) => two_unread += u64::from(reached),
                Err(e) => failures.push(format!("seed {seed}: {e}")),
            }
        }
        assert!(
            failures.is_empty(),
            "{} of {RUNS} runs broke a promise; first: {:#?}",
            failures.len(),
            &failures[..failures.len().min(2)]
        );
        assert!(
            two_unread >= RUNS / 10,
            "only {two_unread} of {RUNS} runs dropped two streams unread in a row"
        );
    }

    /// A lifetime that ended after a print its consumer did not read, then
    /// two retaken streams dropped unread in a row: the stream taken last
    /// still tells the print's loss.
    #[tokio::test]
    async fn a_loss_is_told_after_two_retakes_dropped_unread() {
        let mut run = RetakeRun::new(8);
        run.take().await;
        run.emit(Emit::Open(up(MarketDataState::Realtime))).await;
        run.emit(Emit::Data).await;
        run.emit(Emit::End).await;
        run.read(1);
        for _ in 0..3 {
            run.drop_stream();
            run.take().await;
        }
        assert!(
            run.two_unread,
            "the run dropped two streams unread in a row"
        );
        run.finish().await.unwrap();
    }

    /// What one event is, for the run's logs.
    #[derive(Clone, Debug, PartialEq)]
    enum Seen {
        State(i64, SubscriptionState),
        Data(u64),
        Gap,
    }

    fn seen(ev: &MarketEvent) -> Seen {
        match ev {
            MarketEvent::Control(Control {
                at,
                kind: ControlKind::Stream { state, .. },
            }) => Seen::State(at.0, *state),
            MarketEvent::Control(Control {
                kind: ControlKind::Gap { .. },
                ..
            }) => Seen::Gap,
            _ => Seen::Data(ev.seq().unwrap().0),
        }
    }

    /// Up to `limit` events the stream has ready.
    fn drain(rx: &mut tokio::sync::mpsc::Receiver<MarketEvent>, limit: u64) -> Vec<Seen> {
        std::iter::from_fn(|| rx.try_recv().ok())
            .take(usize::try_from(limit).unwrap())
            .map(|ev| seen(&ev))
            .collect()
    }

    /// One source event of a run.
    enum Emit {
        /// A new lifetime, in this state.
        Open(SubscriptionState),
        Data,
        /// The open lifetime's state changes.
        Change,
        End,
    }

    /// A run of one subscription's lifetimes against reads, drops and
    /// retakes of the client's stream, with what each stream was sent and
    /// what the consumer read.
    struct RetakeRun {
        controller: super::ClientController,
        stream: Option<tokio::sync::mpsc::Receiver<MarketEvent>>,
        /// Per stream: everything it was sent (read or not).
        sent_logs: Vec<Vec<Seen>>,
        /// Everything the consumer read, across streams, in order.
        read: Vec<Seen>,
        /// What the consumer read of the current stream.
        read_here: usize,
        /// Streams in a row dropped with something sent and nothing read.
        unread_drops: usize,
        /// Whether two streams in a row were.
        two_unread: bool,
        clock: i64,
        open: Option<SubscriptionState>,
        lifetime: u64,
        n: u64,
        emitted_data: Vec<u64>,
        last_state: Option<SubscriptionState>,
    }

    impl RetakeRun {
        fn new(cap: usize) -> Self {
            Self {
                controller: super::ClientController::detached(cap),
                stream: None,
                sent_logs: Vec::new(),
                read: Vec::new(),
                read_here: 0,
                unread_drops: 0,
                two_unread: false,
                clock: 0,
                open: None,
                lifetime: 0,
                n: 0,
                emitted_data: Vec::new(),
                last_state: None,
            }
        }

        async fn emit(&mut self, what: Emit) {
            self.clock += 1;
            let ev = match what {
                Emit::Open(s) => {
                    self.lifetime += 1;
                    self.n = 0;
                    self.open = Some(s);
                    self.last_state = Some(s);
                    aapl(self.clock, s)
                }
                Emit::Data => {
                    let seq = self.lifetime * 1000 + self.n;
                    self.n += 1;
                    self.emitted_data.push(seq);
                    trade("AAPL", self.clock, seq)
                }
                Emit::Change => {
                    let next = if self.open == Some(up(MarketDataState::Realtime)) {
                        up(MarketDataState::Delayed)
                    } else {
                        up(MarketDataState::Realtime)
                    };
                    self.open = Some(next);
                    self.last_state = Some(next);
                    aapl(self.clock, next)
                }
                Emit::End => {
                    self.open = None;
                    self.last_state = Some(SubscriptionState::Ended);
                    aapl(self.clock, SubscriptionState::Ended)
                }
            };
            deliver_backlog(&mut self.controller).await;
            self.controller.deliver(ev).await;
        }

        /// The consumer reads up to `limit` events of the current stream.
        fn read(&mut self, limit: u64) {
            if let Some(rx) = self.stream.as_mut() {
                let got = drain(rx, limit);
                self.read_here += got.len();
                self.sent_logs
                    .last_mut()
                    .unwrap()
                    .extend(got.iter().cloned());
                self.read.extend(got);
            }
        }

        /// The consumer drops the current stream, leaving the rest unread.
        fn drop_stream(&mut self) {
            if let Some(mut rx) = self.stream.take() {
                let unread = drain(&mut rx, u64::MAX);
                if self.read_here == 0 && !unread.is_empty() {
                    self.unread_drops += 1;
                    self.two_unread |= self.unread_drops >= 2;
                } else {
                    self.unread_drops = 0;
                }
                self.sent_logs.last_mut().unwrap().extend(unread);
            }
        }

        async fn take(&mut self) {
            if self.stream.is_none() {
                self.stream = Some(take(&mut self.controller).await);
                self.sent_logs.push(Vec::new());
                self.read_here = 0;
                deliver_backlog(&mut self.controller).await;
            }
        }

        /// Drop whatever stream is open, take one more, read it all and
        /// check the promises.
        async fn finish(mut self) -> Result<(), String> {
            self.drop_stream();
            self.take().await;
            self.read(u64::MAX);
            check_streams(&self.sent_logs)?;
            check_held_and_gaps(
                &self.read,
                &self.sent_logs,
                &self.emitted_data,
                self.last_state,
            )
        }
    }

    /// One random run; whether it dropped two streams unread in a row.
    async fn retake_run(seed: u64) -> Result<bool, String> {
        let mut rng = Lcg(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let mut run = RetakeRun::new([1usize, 2, 3, 8][usize::try_from(seed % 4).unwrap()]);
        for _ in 0..80 {
            match rng.below(10) {
                0..=5 => {
                    let what = match run.open {
                        None if rng.below(2) == 0 => Emit::Open(SubscriptionState::Pending),
                        None => Emit::Open(up(MarketDataState::Realtime)),
                        Some(_) => match rng.below(10) {
                            0..=5 => Emit::Data,
                            6..=8 => Emit::Change,
                            _ => Emit::End,
                        },
                    };
                    run.emit(what).await;
                }
                6 | 7 => {
                    let limit = rng.below(6);
                    run.read(limit);
                }
                8 => run.drop_stream(),
                _ => run.take().await,
            }
        }
        let reached = run.two_unread;
        run.finish().await.map(|()| reached)
    }

    /// Per stream: no `Ended` twice in a row, and no data under no state.
    fn check_streams(sent_logs: &[Vec<Seen>]) -> Result<(), String> {
        for (k, log) in sent_logs.iter().enumerate() {
            let mut prev_end = false;
            let mut under_state = false;
            for (j, s) in log.iter().enumerate() {
                match s {
                    Seen::State(_, SubscriptionState::Ended) => {
                        if prev_end {
                            return Err(format!("stream {k} told Ended twice in a row: {log:?}"));
                        }
                        prev_end = true;
                        under_state = false;
                    }
                    Seen::State(..) => {
                        prev_end = false;
                        under_state = true;
                    }
                    Seen::Data(_) => {
                        if !under_state {
                            return Err(format!(
                                "stream {k} sent data at {j} under no state: {log:?}"
                            ));
                        }
                        prev_end = false;
                    }
                    Seen::Gap => prev_end = false,
                }
            }
        }
        Ok(())
    }

    fn check_held_and_gaps(
        read: &[Seen],
        sent_logs: &[Vec<Seen>],
        emitted_data: &[u64],
        last_state: Option<SubscriptionState>,
    ) -> Result<(), String> {
        // The consumer ends holding the source's last state.
        let held = read.iter().rev().find_map(|s| match s {
            Seen::State(_, st) => Some(*st),
            _ => None,
        });
        if held != last_state {
            return Err(format!(
                "consumer holds {held:?}, source's last state is {last_state:?}; read {read:?}; sent {sent_logs:?}"
            ));
        }
        // Every data event emitted is read, or a `Gap` is read after the
        // last thing read of its lifetime.
        for seq in emitted_data {
            if read.contains(&Seen::Data(*seq)) {
                continue;
            }
            let lt = seq / 1000;
            let lo = read
                .iter()
                .rposition(|s| matches!(s, Seen::Data(d) if d / 1000 == lt && d < seq))
                .map_or(0, |p| p + 1);
            let hi = read
                .iter()
                .position(|s| matches!(s, Seen::Data(d) if d / 1000 == lt && d > seq))
                .unwrap_or(read.len());
            if lo > hi || !read[lo..hi].contains(&Seen::Gap) {
                return Err(format!(
                    "data {seq} lost with no Gap after it; read {read:?}; sent {sent_logs:?}"
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod fanout_tests {
    use std::time::Duration;

    use futures::FutureExt as _;

    use super::{FanOut, LiveStats, SubscriberId, wall_clock_ts};
    use datamancer_core::{
        Control, ControlKind, DisconnectCause, DownCause, EventKind, GapSpan, Instrument,
        MarketDataState, MarketEvent, Price, ProviderId, Seq, SubscriptionRef, SubscriptionState,
        Timestamp, Trade,
    };
    use tokio::sync::mpsc;

    const LIMIT: Duration = Duration::from_secs(30);

    fn inst(symbol: &str) -> Instrument {
        Instrument::new(ProviderId::from_static("p"), symbol).unwrap()
    }

    fn trade(ts: i64, seq: u64) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: inst("AAPL"),
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(ts),
            seq: Seq(seq),
            price: Price::from_f64_round(1.0),
            size: datamancer_core::Quantity::from_units(1),
        })
    }

    #[test]
    fn full_channel_surfaces_loss_as_gap_not_silent_drop() {
        // A slow referrer's full channel must not silently lose data: the dropped
        // event becomes a per-instrument Gap, delivered ahead of resumed events.
        let mut fo = FanOut::new();
        let (tx, mut rx) = mpsc::channel(1);
        fo.add(SubscriberId(1), tx, false);

        fo.fanout(&trade(100, 0)); // delivered; the single slot is now full
        fo.fanout(&trade(200, 1)); // channel full -> recorded as pending loss

        // Drain the delivered event, freeing the slot.
        assert_eq!(rx.try_recv().unwrap().seq(), Some(Seq(0)));

        // The next fan-out flushes the owed Gap before anything else.
        fo.fanout(&trade(300, 2));
        match rx.try_recv().unwrap() {
            MarketEvent::Control(c) => match c.kind {
                ControlKind::Gap { subscription, span } => {
                    assert_eq!(subscription, aapl_trades());
                    assert_eq!(span.map(|s| s.from_source_ts), Some(Timestamp(200)));
                }
                other => panic!("expected Gap, got {other:?}"),
            },
            other => panic!("expected a ControlKind::Gap, got {other:?}"),
        }
    }

    /// An evicted span's `Gap` is raised at the wall clock, like a data
    /// event's `rx_ts`: its span alone carries source time.
    #[test]
    fn an_evicted_spans_gap_is_raised_at_the_clock_not_its_span_start() {
        let mut fo = FanOut::new();
        let (tx, mut rx) = mpsc::channel(1);
        fo.add(SubscriberId(1), tx, false);
        fo.fanout(&trade(100, 0));
        fo.fanout(&trade(200, 1));
        let _ = rx.try_recv().unwrap();
        let before = wall_clock_ts();
        fo.fanout(&trade(300, 2));
        let MarketEvent::Control(c) = rx.try_recv().unwrap() else {
            panic!("expected the owed Gap");
        };
        assert!(matches!(c.kind, ControlKind::Gap { span: Some(_), .. }));
        assert!(
            c.at >= before && c.at <= wall_clock_ts(),
            "raised at the clock, not at the span start 200: {:?}",
            c.at
        );
    }

    /// The next of a fixed pseudo-random sequence, for interleavings a test
    /// tries by the hundred.
    fn next_random(state: &mut u64) -> u64 {
        *state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *state >> 33
    }

    /// Data `seq` never decreases through a full referrer channel and what it
    /// is owed, however states, `Gap`s and data interleave with the reader's
    /// pace. Controls take no `seq`, so a `Gap` or a state that goes out
    /// ahead of an older owed one leaves the order of data alone.
    #[test]
    fn data_seq_never_falls_through_a_full_channel() {
        for seed in 0..32 {
            let mut random = seed;
            let mut fanout = FanOut::new();
            let (tx, mut rx) = mpsc::channel(2);
            fanout.add(SubscriberId(1), tx, false);
            let mut got = Vec::new();
            let mut seq = 0;
            for at in 0..300 {
                match next_random(&mut random) % 8 {
                    0 => {
                        fanout.fanout(&pending(at));
                    }
                    1 => {
                        fanout.fanout(&down(at));
                    }
                    2 => {
                        fanout.fanout(&up(at, MarketDataState::Delayed));
                    }
                    3 => {
                        fanout.fanout(&control(
                            at,
                            ControlKind::Gap {
                                subscription: aapl_trades(),
                                span: Some(GapSpan::new(Timestamp(at), Timestamp(at + 1))),
                            },
                        ));
                    }
                    4 => {
                        for _ in 0..next_random(&mut random) % 3 {
                            got.extend(rx.try_recv().ok());
                        }
                        fanout.flush_owed();
                    }
                    _ => {
                        fanout.fanout(&trade(at, seq));
                        seq += 1;
                    }
                }
            }
            loop {
                let before = got.len();
                got.extend(std::iter::from_fn(|| rx.try_recv().ok()));
                fanout.flush_owed();
                got.extend(std::iter::from_fn(|| rx.try_recv().ok()));
                if got.len() == before {
                    break;
                }
            }
            let seqs: Vec<u64> = got
                .iter()
                .filter_map(MarketEvent::seq)
                .map(|s| s.0)
                .collect();
            assert!(
                seqs.windows(2).all(|w| w[0] < w[1]),
                "seed {seed}: {seqs:?}"
            );
            assert!(
                got.iter().any(|ev| matches!(
                    ev,
                    MarketEvent::Control(Control {
                        kind: ControlKind::Gap { .. },
                        ..
                    })
                )),
                "seed {seed}: nothing was owed"
            );
        }
    }

    /// A control raised at `at`, which tells it apart in what a referrer
    /// receives.
    fn control(at: i64, kind: ControlKind) -> MarketEvent {
        MarketEvent::Control(datamancer_core::Control {
            at: Timestamp(at),
            kind,
        })
    }

    fn aapl_trades() -> SubscriptionRef {
        SubscriptionRef {
            instrument: inst("AAPL"),
            kind: EventKind::Trade,
        }
    }

    fn stream(at: i64, state: SubscriptionState) -> MarketEvent {
        control(
            at,
            ControlKind::Stream {
                subscription: aapl_trades(),
                state,
            },
        )
    }

    fn pending(at: i64) -> MarketEvent {
        stream(at, SubscriptionState::Pending)
    }

    fn up(at: i64, data: MarketDataState) -> MarketEvent {
        stream(at, SubscriptionState::Up { data })
    }

    fn down(at: i64) -> MarketEvent {
        stream(
            at,
            SubscriptionState::Down {
                cause: DownCause::Provider(DisconnectCause::Error),
            },
        )
    }

    fn ended(at: i64) -> MarketEvent {
        stream(at, SubscriptionState::Ended)
    }

    /// A fan-out with one referrer whose channel holds `depth` events and is
    /// full, plus the receiver and a sender for filling it again.
    fn full_referrer(depth: usize) -> (FanOut, mpsc::Receiver<MarketEvent>) {
        let (tx, rx) = mpsc::channel(depth);
        for _ in 0..depth {
            tx.try_send(trade(1, 0)).unwrap();
        }
        let mut fanout = FanOut::new();
        fanout.add(SubscriberId(1), tx, false);
        (fanout, rx)
    }

    /// Empty the channel, fan `next` out, and return what the referrer then
    /// receives as `(tag, what)` (see [`received`]).
    fn drain_then(
        fanout: &mut FanOut,
        rx: &mut mpsc::Receiver<MarketEvent>,
        next: &MarketEvent,
    ) -> Vec<(i64, &'static str)> {
        while rx.try_recv().is_ok() {}
        fanout.fanout(next);
        received(rx)
    }

    /// A data event's `seq`, a spanned `Gap`'s start (its `at` is the wall
    /// clock), or another control's time.
    fn tag(ev: &MarketEvent) -> i64 {
        match ev {
            MarketEvent::Control(Control {
                kind: ControlKind::Gap {
                    span: Some(span), ..
                },
                ..
            }) => span.from_source_ts.0,
            MarketEvent::Control(c) => c.at.0,
            _ => i64::try_from(ev.seq().unwrap().0).unwrap(),
        }
    }

    /// What `rx` holds, as `(tag, what)`, by [`tag`].
    fn received(rx: &mut mpsc::Receiver<MarketEvent>) -> Vec<(i64, &'static str)> {
        let mut got = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            let what = match &ev {
                MarketEvent::Control(c) => match c.kind {
                    ControlKind::Gap { .. } => "gap",
                    ControlKind::Stream { state, .. } => match state {
                        SubscriptionState::Pending => "pending",
                        SubscriptionState::Up {
                            data: MarketDataState::Realtime,
                        } => "realtime",
                        SubscriptionState::Up {
                            data: MarketDataState::Delayed,
                        } => "delayed",
                        SubscriptionState::Up { .. } => "up",
                        SubscriptionState::Down { .. } => "down",
                        SubscriptionState::Ended => "ended",
                    },
                    ControlKind::SessionClosing => "closing",
                },
                _ => "data",
            };
            got.push((tag(&ev), what));
        }
        got
    }

    /// A joiner is sent the subscription's current state first, and only
    /// that.
    #[test]
    fn a_joiner_is_sent_the_current_state() {
        let mut fanout = FanOut::new();
        let (tx, _rx) = mpsc::channel(8);
        fanout.add(SubscriberId(1), tx, false);
        fanout.fanout(&pending(0));
        fanout.fanout(&up(1, MarketDataState::Unknown));
        fanout.fanout(&up(2, MarketDataState::Delayed));
        fanout.fanout(&trade(3, 3));
        let (joiner, mut joiner_rx) = mpsc::channel(8);
        fanout.add(SubscriberId(2), joiner, false);
        assert_eq!(received(&mut joiner_rx), [(2, "delayed")]);
    }

    /// A joiner of a subscription that has had no state yet is sent nothing
    /// at its add.
    #[test]
    fn a_joiner_before_any_state_is_sent_nothing() {
        let mut fanout = FanOut::new();
        let (joiner, mut joiner_rx) = mpsc::channel(8);
        fanout.add(SubscriberId(1), joiner, false);
        assert!(received(&mut joiner_rx).is_empty());
    }

    /// A joiner waiting on the seed is sent the state at its add, and again
    /// when the seed settles if it changed meanwhile; an unchanged one is not
    /// sent twice.
    #[test]
    fn a_seed_waiter_is_sent_the_state_it_missed() {
        let mut fanout = FanOut::new();
        let (tx, _rx) = mpsc::channel(8);
        fanout.add(SubscriberId(1), tx, false);
        fanout.fanout(&up(1, MarketDataState::Realtime));
        let (waiter, mut waiter_rx) = mpsc::channel(8);
        fanout.add(SubscriberId(2), waiter, true);
        assert_eq!(received(&mut waiter_rx), [(1, "realtime")]);
        fanout.fanout(&down(2));
        fanout.fanout(&pending(3));
        assert!(received(&mut waiter_rx).is_empty(), "it waits on the seed");
        fanout.seed_settled();
        assert_eq!(received(&mut waiter_rx), [(3, "pending")]);

        let (still, mut still_rx) = mpsc::channel(8);
        fanout.add(SubscriberId(3), still, true);
        assert_eq!(received(&mut still_rx), [(3, "pending")]);
        fanout.seed_settled();
        assert!(received(&mut still_rx).is_empty(), "nothing changed");
    }

    /// A state is sent only when it changes: a seed waiter sent `realtime`
    /// at its add is not sent `realtime` again when the state went down and
    /// came back while it waited.
    #[test]
    fn a_seed_waiter_is_not_sent_an_unchanged_state_twice() {
        let mut fanout = FanOut::new();
        let (tx, _rx) = mpsc::channel(8);
        fanout.add(SubscriberId(1), tx, false);
        fanout.fanout(&up(1, MarketDataState::Realtime));
        let (waiter, mut waiter_rx) = mpsc::channel(8);
        fanout.add(SubscriberId(2), waiter, true);
        assert_eq!(received(&mut waiter_rx), [(1, "realtime")]);
        fanout.fanout(&down(2));
        fanout.fanout(&up(3, MarketDataState::Realtime));
        fanout.seed_settled();
        assert!(
            received(&mut waiter_rx).is_empty(),
            "the waiter already holds `realtime`"
        );
    }

    fn spanned_gap(from: i64, to: i64) -> MarketEvent {
        control(
            0,
            ControlKind::Gap {
                subscription: aapl_trades(),
                span: Some(GapSpan::new(Timestamp(from), Timestamp(to))),
            },
        )
    }

    /// A joiner waiting on the seed is owed a `Gap` raised while it waits,
    /// and told it when the seed settles, after the state it joined at.
    #[test]
    fn a_seed_waiter_is_told_a_gap_raised_meanwhile() {
        let mut fanout = FanOut::new();
        let (tx, _rx) = mpsc::channel(8);
        fanout.add(SubscriberId(1), tx, false);
        fanout.fanout(&up(1, MarketDataState::Realtime));
        let (waiter, mut waiter_rx) = mpsc::channel(8);
        fanout.add(SubscriberId(2), waiter, true);
        fanout.fanout(&spanned_gap(10, 20));
        assert_eq!(received(&mut waiter_rx), [(1, "realtime")]);
        fanout.seed_settled();
        assert_eq!(received(&mut waiter_rx), [(10, "gap")]);
    }

    /// A seed waiter is owed the state the subscription changed to while it
    /// waited, and a `Gap` raised under that state goes after it, as its
    /// co-subscriber read them.
    #[test]
    fn a_seed_waiter_is_told_a_changed_state_before_the_gap_raised_under_it() {
        let mut fanout = FanOut::new();
        let (tx, mut rx) = mpsc::channel(8);
        fanout.add(SubscriberId(1), tx, false);
        fanout.fanout(&up(1, MarketDataState::Realtime));
        let (waiter, mut waiter_rx) = mpsc::channel(8);
        fanout.add(SubscriberId(2), waiter, true);
        fanout.fanout(&down(2));
        fanout.fanout(&spanned_gap(10, 20));
        fanout.seed_settled();
        assert_eq!(
            received(&mut rx),
            [(1, "realtime"), (2, "down"), (10, "gap")]
        );
        assert_eq!(
            received(&mut waiter_rx),
            [(1, "realtime"), (2, "down"), (10, "gap")]
        );
    }

    /// A seed waiter is told a `Gap` raised while it waited, but not a
    /// state that changed and came back to the one it was sent: a state is
    /// sent only when it changes.
    #[test]
    fn a_seed_waiter_is_told_the_gap_but_not_a_state_that_came_back() {
        let mut fanout = FanOut::new();
        let (tx, mut rx) = mpsc::channel(8);
        fanout.add(SubscriberId(1), tx, false);
        fanout.fanout(&up(1, MarketDataState::Realtime));
        let (waiter, mut waiter_rx) = mpsc::channel(8);
        fanout.add(SubscriberId(2), waiter, true);
        fanout.fanout(&down(2));
        fanout.fanout(&spanned_gap(10, 20));
        fanout.fanout(&up(3, MarketDataState::Realtime));
        fanout.seed_settled();
        assert_eq!(
            received(&mut rx),
            [(1, "realtime"), (2, "down"), (10, "gap"), (3, "realtime")]
        );
        assert_eq!(received(&mut waiter_rx), [(1, "realtime"), (10, "gap")]);
    }

    /// A `Gap` raised while a joiner waits on the seed goes out before the
    /// `Ended` that followed it: nothing follows an `Ended`.
    #[test]
    fn a_seed_waiter_is_told_a_gap_before_the_end_that_followed_it() {
        let mut fanout = FanOut::new();
        let (tx, _rx) = mpsc::channel(8);
        fanout.add(SubscriberId(1), tx, false);
        fanout.fanout(&up(1, MarketDataState::Realtime));
        let (waiter, mut waiter_rx) = mpsc::channel(8);
        fanout.add(SubscriberId(2), waiter, true);
        fanout.fanout(&spanned_gap(10, 20));
        fanout.fanout(&spanned_gap(30, 40));
        fanout.fanout(&ended(2));
        fanout.seed_settled();
        assert_eq!(
            received(&mut waiter_rx),
            [(1, "realtime"), (10, "gap"), (2, "ended")]
        );
    }

    /// The data a full referrer's channel refuses is counted as fan-out
    /// loss; a refused control is not, since it is owed, not lost.
    #[test]
    fn data_a_full_referrer_refuses_is_counted_as_fan_out_loss() {
        let (mut fanout, _rx) = full_referrer(2);
        let lost: u64 = (0..3).map(|_| fanout.fanout(&trade(1, 0))).sum();
        assert_eq!(lost, 3);
        assert_eq!(fanout.fanout(&spanned_gap(10, 20)), 0);
        assert_eq!(fanout.fanout(&up(5, MarketDataState::Realtime)), 0);

        let stats = LiveStats::new(Timestamp(0));
        stats.record_fanout_lost(lost);
        stats.record_fanout_lost(2);
        assert_eq!(stats.fanout_lost(), 5);
        let snapshot = stats.snapshot(inst("AAPL"), EventKind::Trade, 1);
        assert_eq!(snapshot.fanout_lost, 5);
    }

    #[test]
    fn a_control_dropped_on_a_full_channel_comes_before_the_next_event() {
        let (mut fanout, mut rx) = full_referrer(2);
        fanout.fanout(&down(2));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(3, 3)),
            [(2, "down"), (3, "data")]
        );
        let (mut fanout, mut rx) = full_referrer(2);
        fanout.fanout(&ended(2));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(3, 3)),
            [(2, "ended"), (3, "data")]
        );
    }

    /// A referrer whose channel stays full across two states of its
    /// subscription is owed one, the newer.
    #[test]
    fn a_newer_owed_state_replaces_the_older() {
        let (mut fanout, mut rx) = full_referrer(2);
        fanout.fanout(&up(2, MarketDataState::Delayed));
        fanout.fanout(&down(3));
        fanout.fanout(&up(4, MarketDataState::Realtime));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(5, 5)),
            [(4, "realtime"), (5, "data")]
        );
    }

    /// A consumer whose channel is full while its subscription goes `Down`
    /// then `Up` is told, once it drains, the last state: a state control
    /// can be lost, the state cannot.
    #[test]
    fn a_full_consumer_is_told_the_last_state_when_it_drains() {
        let (mut fanout, mut rx) = full_referrer(2);
        fanout.fanout(&down(2));
        fanout.fanout(&up(3, MarketDataState::Realtime));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(4, 4)),
            [(3, "realtime"), (4, "data")]
        );
    }

    /// An owed `Ended` is never replaced by a later state: both are owed,
    /// the end first.
    #[test]
    fn an_owed_end_is_never_replaced_by_a_later_state() {
        let (mut fanout, mut rx) = full_referrer(3);
        fanout.fanout(&ended(2));
        fanout.fanout(&pending(3));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(4, 4)),
            [(2, "ended"), (3, "pending"), (4, "data")]
        );
    }

    /// What a subscription is owed goes out in one order: the pending `Gap`,
    /// the last `Ended`, the last state, then the next event.
    #[test]
    fn owed_goes_out_gap_then_end_then_state_then_the_next_event() {
        let (mut fanout, mut rx) = full_referrer(4);
        fanout.fanout(&up(2, MarketDataState::Delayed));
        fanout.fanout(&trade(3, 3));
        fanout.fanout(&ended(4));
        fanout.fanout(&pending(5));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(6, 6)),
            [(3, "gap"), (4, "ended"), (5, "pending"), (6, "data")]
        );
    }

    /// Data lost after an owed `Ended` belongs to the next lifetime: its
    /// `Gap` goes out after that end and after the state that opened it.
    #[test]
    fn a_loss_after_an_owed_end_goes_out_after_it() {
        let (mut fanout, mut rx) = full_referrer(4);
        fanout.fanout(&up(2, MarketDataState::Delayed));
        fanout.fanout(&ended(3));
        fanout.fanout(&pending(4));
        fanout.fanout(&trade(5, 5));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(6, 6)),
            [(3, "ended"), (4, "pending"), (5, "gap"), (6, "data")]
        );
    }

    /// A `Gap` pending when a state is refused covers loss from before that
    /// state: the one widened `Gap` goes first.
    #[test]
    fn a_gap_pending_when_a_state_is_owed_goes_first() {
        let (mut fanout, mut rx) = full_referrer(4);
        fanout.fanout(&trade(2, 2));
        fanout.fanout(&down(3));
        fanout.fanout(&trade(4, 4));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(5, 5)),
            [(2, "gap"), (3, "down"), (5, "data")]
        );
    }

    /// With no `Gap` pending when a state is refused, every print lost after
    /// it arrived under it: the state goes before that loss, though no `Gap`
    /// has gone out yet.
    #[test]
    fn an_owed_state_goes_before_the_first_gap_raised_after_it() {
        let (mut fanout, mut rx) = full_referrer(4);
        fanout.fanout(&down(2));
        fanout.fanout(&trade(3, 3));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(5, 5)),
            [(2, "down"), (3, "gap"), (5, "data")]
        );
    }

    #[test]
    fn owed_controls_left_over_wait_for_the_next_room() {
        let (mut fanout, mut rx) = full_referrer(1);
        fanout.fanout(&trade(2, 2));
        fanout.fanout(&down(3));
        // Room for the Gap only: the state stays owed, and the event folds
        // into a new Gap, raised after the state, so the state goes first
        // at the next room.
        assert_eq!(drain_then(&mut fanout, &mut rx, &trade(4, 4)), [(2, "gap")]);
        while rx.try_recv().is_ok() {}
        fanout.flush_owed();
        assert_eq!(received(&mut rx), [(3, "down")]);
        fanout.flush_owed();
        assert_eq!(received(&mut rx), [(4, "gap")]);
    }

    /// Once a subscription's `Gap` has gone out, its owed state still goes
    /// out before a `Gap` raised after it: a channel drained one slot at a time
    /// while data keeps overflowing never holds the state back behind fresh
    /// gaps.
    #[test]
    fn an_owed_state_goes_before_a_gap_raised_after_it() {
        let (mut fanout, mut rx) = full_referrer(1);
        fanout.fanout(&trade(2, 2));
        while rx.try_recv().is_ok() {}
        fanout.fanout(&down(3));
        fanout.fanout(&trade(4, 4));
        let mut got = received(&mut rx);
        for _ in 0..2 {
            fanout.flush_owed();
            got.extend(received(&mut rx));
        }
        assert_eq!(got, [(2, "gap"), (3, "down"), (4, "gap")]);
    }

    #[tokio::test]
    async fn what_is_owed_goes_out_once_the_channel_has_room() {
        let (mut fanout, mut rx) = full_referrer(2);
        fanout.fanout(&trade(2, 2));
        fanout.fanout(&down(3));
        let room = fanout.owed_room().expect("something is owed");
        while rx.try_recv().is_ok() {}
        tokio::time::timeout(Duration::from_secs(1), room)
            .await
            .expect("room was not seen");
        fanout.flush_owed();
        let got: Vec<_> = std::iter::from_fn(|| rx.try_recv().ok())
            .map(|ev| tag(&ev))
            .collect();
        assert_eq!(got, [2, 3], "the Gap, then the state");
        assert!(fanout.owed_room().is_none(), "nothing is owed");
    }

    #[tokio::test]
    async fn a_closed_referrer_that_owes_is_removed_by_the_flush() {
        let (mut fanout, rx) = full_referrer(2);
        fanout.fanout(&down(2));
        let room = fanout.owed_room().expect("something is owed");
        drop(rx);
        tokio::time::timeout(Duration::from_secs(1), room)
            .await
            .expect("a closed channel ends the wait");
        fanout.flush_owed();
        assert_eq!(fanout.subscriber_count(), 0);
        assert!(fanout.owed_room().is_none(), "nothing is owed");
    }

    #[tokio::test]
    async fn a_referrer_owed_a_control_needs_room_for_it() {
        let (mut fanout, mut rx) = full_referrer(2);
        fanout.fanout(&down(2));
        rx.recv().await;
        assert!(
            fanout.next_wait(Duration::ZERO, LIMIT).is_some(),
            "the control takes the only free slot"
        );
        rx.recv().await;
        assert!(fanout.next_wait(Duration::ZERO, LIMIT).is_none());
    }

    #[tokio::test]
    async fn a_referrer_owed_a_gap_needs_room_for_two() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(2);
        let mut fanout = FanOut::new();
        fanout.add(SubscriberId(1), tx, false);
        let trade = |ts| {
            datamancer_core::MarketEvent::Trade(datamancer_core::Trade {
                instrument: datamancer_core::Instrument::from_static(
                    datamancer_core::ProviderId::from_static("fake"),
                    "AAPL",
                ),
                source_ts: datamancer_core::Timestamp(ts),
                rx_ts: datamancer_core::Timestamp(ts),
                seq: datamancer_core::Seq(0),
                price: datamancer_core::Price(1),
                size: datamancer_core::Quantity::from_raw(1),
            })
        };
        for ts in 1..=3 {
            fanout.fanout(&trade(ts));
        }
        rx.recv().await;
        assert!(
            fanout.next_wait(Duration::ZERO, LIMIT).is_some(),
            "the Gap takes the only free slot"
        );
        rx.recv().await;
        assert!(fanout.next_wait(Duration::ZERO, LIMIT).is_none());
    }

    #[tokio::test]
    async fn a_slot_free_before_the_wait_is_not_progress() {
        let (mut fanout, mut rx) = full_referrer(2);
        fanout.fanout(&trade(3, 3));
        rx.recv().await;
        assert!(
            fanout.next_wait(Duration::ZERO, LIMIT).is_some(),
            "the Gap takes the only free slot"
        );
        assert!(
            fanout.next_wait(LIMIT, LIMIT).is_none(),
            "a full wait with nothing read is the limit"
        );
    }

    /// The timer on the wait `next_wait` plans: how long it runs with nothing
    /// else happening, `None` if that is forever.
    async fn timer(fanout: &mut FanOut, waited: Duration) -> Option<Duration> {
        let _ = fanout.pacers_changed.notified().now_or_never();
        let wait = fanout.next_wait(waited, LIMIT).expect("a wait");
        let started = tokio::time::Instant::now();
        tokio::time::timeout(Duration::from_hours(1), wait)
            .await
            .ok()
            .map(|()| started.elapsed())
    }

    /// A full channel and one with room, both added to a new fan-out.
    fn stopped_and_reading() -> (
        FanOut,
        tokio::sync::mpsc::Receiver<datamancer_core::MarketEvent>,
        tokio::sync::mpsc::Receiver<datamancer_core::MarketEvent>,
    ) {
        let (full_tx, full_rx) = tokio::sync::mpsc::channel(1);
        let (room_tx, room_rx) = tokio::sync::mpsc::channel(1);
        full_tx.try_send(trade(1, 1)).unwrap();
        let mut fanout = FanOut::new();
        fanout.add(SubscriberId(1), full_tx, false);
        fanout.add(SubscriberId(2), room_tx, false);
        (fanout, full_rx, room_rx)
    }

    #[tokio::test(start_paused = true)]
    async fn a_lone_full_referrer_stops_pacing_at_the_limit_in_total() {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        tx.try_send(trade(1, 1)).unwrap();
        let mut fanout = FanOut::new();
        fanout.add(SubscriberId(1), tx, false);
        assert_eq!(timer(&mut fanout, Duration::ZERO).await, Some(LIMIT));
        assert_eq!(
            timer(&mut fanout, Duration::from_secs(20)).await,
            Some(Duration::from_secs(10))
        );
        assert!(fanout.next_wait(Duration::from_secs(10), LIMIT).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_referrer_stops_pacing_at_the_limit_in_total() {
        let (mut fanout, _full, _room) = stopped_and_reading();
        assert_eq!(timer(&mut fanout, Duration::ZERO).await, Some(LIMIT));
        assert_eq!(
            timer(&mut fanout, Duration::from_secs(20)).await,
            Some(Duration::from_secs(10))
        );
        assert!(fanout.next_wait(Duration::from_secs(10), LIMIT).is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn a_join_is_not_charged_for_the_wait_before_it() {
        let (tx, _rx) = tokio::sync::mpsc::channel(1);
        tx.try_send(trade(1, 1)).unwrap();
        let mut fanout = FanOut::new();
        fanout.add(SubscriberId(1), tx, false);
        assert_eq!(timer(&mut fanout, Duration::ZERO).await, Some(LIMIT));
        let (joiner, _joiner_rx) = tokio::sync::mpsc::channel(1);
        joiner.try_send(trade(1, 1)).unwrap();
        fanout.add(SubscriberId(2), joiner, false);
        assert_eq!(
            timer(&mut fanout, Duration::from_secs(20)).await,
            Some(Duration::from_secs(10))
        );
        assert_eq!(
            timer(&mut fanout, Duration::from_secs(10)).await,
            Some(Duration::from_secs(20)),
            "the joiner is charged from its join"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_unpaced_referrer_is_not_waited_on() {
        let (full_tx, _full) = tokio::sync::mpsc::channel(2);
        let (room_tx, _room) = tokio::sync::mpsc::channel(1);
        full_tx.try_send(trade(1, 1)).unwrap();
        full_tx.try_send(trade(1, 1)).unwrap();
        let mut fanout = FanOut::new();
        fanout.add(SubscriberId(1), full_tx, false);
        fanout.add(SubscriberId(2), room_tx, false);
        assert_eq!(timer(&mut fanout, Duration::ZERO).await, Some(LIMIT));
        assert!(
            fanout.next_wait(LIMIT, LIMIT).is_none(),
            "the first is charged out"
        );
        // The other fills; the replay waits on it alone, from zero.
        fanout.fanout(&trade(2, 2));
        assert_eq!(timer(&mut fanout, Duration::ZERO).await, Some(LIMIT));
    }

    /// Read `rx` and flush what is owed, a few rounds over, as `(tag,
    /// what)` (see [`received`]).
    fn read_owed(
        fanout: &mut FanOut,
        rx: &mut mpsc::Receiver<MarketEvent>,
    ) -> Vec<(i64, &'static str)> {
        let mut got = Vec::new();
        for _ in 0..4 {
            got.extend(received(rx));
            fanout.flush_owed();
        }
        got
    }

    /// A state owed while the channel is full, then owed back to the one
    /// the referrer was last sent, is not sent again: a state is sent only
    /// when it changes.
    #[test]
    fn a_state_that_went_and_came_back_while_full_is_not_sent_again() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut fanout = FanOut::new();
        fanout.add(SubscriberId(1), tx, false);
        fanout.fanout(&pending(0));
        assert_eq!(received(&mut rx), [(0, "pending")]);
        fanout.fanout(&up(1, MarketDataState::Realtime)); // the channel is full
        fanout.fanout(&down(2));
        fanout.fanout(&up(3, MarketDataState::Realtime));
        assert_eq!(read_owed(&mut fanout, &mut rx), [(1, "realtime")]);
    }

    /// Data lost under a state that went and came back is still told by its
    /// `Gap`; the state equal to the one sent is not sent again.
    #[test]
    fn a_state_that_came_back_after_lost_data_is_not_sent_again_but_the_gap_is() {
        let (tx, mut rx) = mpsc::channel(1);
        let mut fanout = FanOut::new();
        fanout.add(SubscriberId(1), tx, false);
        fanout.fanout(&up(1, MarketDataState::Realtime));
        fanout.fanout(&trade(10, 0)); // the channel is full: lost
        fanout.fanout(&down(2));
        fanout.fanout(&up(3, MarketDataState::Realtime));
        assert_eq!(
            read_owed(&mut fanout, &mut rx),
            [(1, "realtime"), (10, "gap")]
        );
    }

    #[tokio::test]
    async fn room_for_one_of_two_short_referrers_ends_the_wait() {
        let (first_tx, mut first_rx) = tokio::sync::mpsc::channel(1);
        let (second_tx, _second_rx) = tokio::sync::mpsc::channel(1);
        first_tx.try_send(trade(1, 1)).unwrap();
        second_tx.try_send(trade(1, 1)).unwrap();
        let mut fanout = FanOut::new();
        fanout.add(SubscriberId(1), first_tx, false);
        fanout.add(SubscriberId(2), second_tx, false);
        let _ = fanout.pacers_changed.notified().now_or_never();
        let wait = fanout.next_wait(Duration::ZERO, LIMIT).expect("a wait");
        first_rx.recv().await;
        tokio::time::timeout(Duration::from_secs(1), wait)
            .await
            .expect("a wake-up was lost");
    }
}
