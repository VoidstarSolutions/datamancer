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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use datamancer_core::{
    ClientSessionId, Control, ControlKind, DisconnectCause, DownCause, Error, ErrorOrigin,
    EventKind, FanoutId, GapSpan, Instrument, LiveScope, MarketDataState, MarketEvent,
    ProviderEvent, ProviderId, Result, Seq, StreamConnection, SubscribeError, Subscribed,
    SubscriptionRef, SubscriptionState, Timestamp,
};
use futures::StreamExt as _;
use futures::stream::FuturesUnordered;
use tokio::sync::{Notify, mpsc, oneshot};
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
        key: (Instrument, EventKind),
    ) -> Self {
        Self {
            instrument,
            kind,
            scope,
            persistence: std::sync::Mutex::new(persistence),
            cmd_tx,
            remove_tx,
            next_subscriber_id: AtomicU64::new(0),
            stats,
            registry,
            key,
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
        let mut map = self
            .registry
            .lock()
            .expect("live-session registry mutex poisoned");
        if map
            .get(&self.key)
            .is_some_and(|slot| std::ptr::eq(slot.as_ptr(), self))
        {
            map.remove(&self.key);
        }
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
            backfill_in_flight: state.backfill_in_flight,
            seed_pending: state.seed_pending,
        })
    }

    /// Signal removal of a subscriber. Best-effort and non-blocking — invoked
    /// from [`SubscriberGuard::drop`].
    fn remove_subscriber(&self, id: SubscriberId) {
        let _ = self.remove_tx.send(id);
    }

    /// Whether the session forwards nothing more: its teardown has begun, or
    /// its controller is gone.
    fn is_closed(&self) -> bool {
        self.stats.ended() || self.cmd_tx.is_closed()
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
        if let Ok(mut map) = self.registry.lock()
            && let Some(weak) = map.get(&self.key)
            && weak.strong_count() == 0
        {
            map.remove(&self.key);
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

/// How many client-local controls may wait behind a drained ring.
const CONTROL_BACKLOG: usize = 1024;

/// A subscriber the controller has added.
pub(crate) struct NewSubscriber {
    pub(crate) id: SubscriberId,
    pub(crate) rx: mpsc::Receiver<MarketEvent>,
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
    /// Whether the pair's shared session has ended under this subscription.
    fn ended(&self) -> bool {
        self.guard.authoritative.is_closed()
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
    /// Recent gap spans (bounded ring; cold mutex, written only on Gap).
    recent_gaps: std::sync::Mutex<VecDeque<GapSpan>>,
    has_gap_rx: AtomicBool,
    last_gap_rx_ts: AtomicI64,
    backfilling: AtomicBool,
    /// The session has stopped forwarding and is tearing down.
    ended: AtomicBool,
    /// Live fan-out subscriber count (referrers actually attached). Distinct
    /// from the registry `Arc` strong count, which over-counts (a single
    /// referrer holds several strong `Arc<AuthoritativeSession>`).
    subscribers: AtomicU64,
    /// This substream's connection phase from its in-band connect/disconnect
    /// controls (cold mutex, written only on those controls).
    connection: std::sync::Mutex<StreamConnection>,
    /// The subscription's one state, kept from the provider's live events at
    /// receipt.
    subscription: std::sync::Mutex<HeldState>,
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
    pub(crate) fn new() -> Self {
        Self {
            has_seq: AtomicBool::new(false),
            last_seq: AtomicU64::new(0),
            has_ts: AtomicBool::new(false),
            last_source_ts: AtomicI64::new(0),
            last_rx_ts: AtomicI64::new(0),
            gap_count: AtomicU64::new(0),
            recent_gaps: std::sync::Mutex::new(VecDeque::new()),
            has_gap_rx: AtomicBool::new(false),
            last_gap_rx_ts: AtomicI64::new(0),
            backfilling: AtomicBool::new(false),
            ended: AtomicBool::new(false),
            subscribers: AtomicU64::new(0),
            connection: std::sync::Mutex::new(StreamConnection::Pending),
            subscription: std::sync::Mutex::new(HeldState::default()),
        }
    }

    /// Fold one event the provider sent on the live sink into the
    /// subscription's state, at receipt; the new state when it changed (see
    /// [`HeldState::fold`]).
    pub(crate) fn fold_state(&self, ev: &ProviderEvent) -> Option<SubscriptionState> {
        self.subscription.lock().ok()?.fold(ev)
    }

    /// The subscription's state as received.
    pub(crate) fn subscription_state(&self) -> SubscriptionState {
        self.subscription
            .lock()
            .map_or_else(|_| SubscriptionState::default(), |held| held.state())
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
    /// gap counter on a `Control::Gap`.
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
                    self.last_gap_rx_ts.store(c.at.0, Ordering::Relaxed);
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
                // count, and one the ring evicts must not be lost. A
                // `ProviderError` is the provider's `last_error`, not
                // per-stream evidence.
                ControlKind::Stream { .. }
                | ControlKind::ProviderError { .. }
                | ControlKind::SessionClosing => {}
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

    /// Cumulative `Control::Gap` count for this symbol.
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
    pub(crate) fn mark_ended(&self) {
        self.ended.store(true, Ordering::Relaxed);
    }

    fn ended(&self) -> bool {
        self.ended.load(Ordering::Relaxed)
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
    /// Cumulative events evicted from the resume buffer (overflow).
    dropped_events: AtomicU64,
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
            subscriptions: std::sync::Mutex::new(Vec::new()),
            registry,
        }
    }

    /// Record `n` evicted events (resume-buffer overflow).
    pub(crate) fn record_drops(&self, n: u64) {
        if n > 0 {
            self.dropped_events.fetch_add(n, Ordering::Relaxed);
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

/// Subscription errors a referrer is owed at most, the newest kept.
const OWED_ERROR_CAP: usize = 64;

/// A subscription's owed states, each the `Stream` control that carries it
/// (a control takes no `seq`, so nothing in it ties it to a place in the
/// order): its last `Ended` and its last other state since. An end replaces
/// an earlier owed end and drops the owed state, which came before it with
/// no data between them, so nothing was delivered under it; a later state
/// replaces only the owed state, never the end. The end goes out first, then
/// the state. A backfill's pending ring folds a held state into a later end
/// the same way.
#[derive(Default)]
pub(crate) struct OwedStates {
    ended: Option<Control>,
    state: Option<Control>,
}

impl OwedStates {
    /// Owe `state`, a `Stream` control of the subscription. Returns how many
    /// owed states it replaced: the consumer will not be told those.
    pub(crate) fn owe(&mut self, state: Control) -> u64 {
        if is_end(&state) {
            u64::from(self.state.take().is_some()) + u64::from(self.ended.replace(state).is_some())
        } else {
            u64::from(self.state.replace(state).is_some())
        }
    }

    /// Forget the owed state, but not the end; whether there was one.
    fn forget_state(&mut self) -> bool {
        self.state.take().is_some()
    }

    /// The next owed state, in flush order.
    fn next(&self) -> Option<&Control> {
        self.ended.as_ref().or(self.state.as_ref())
    }

    /// Take the next owed state, in flush order.
    pub(crate) fn take(&mut self) -> Option<Control> {
        self.ended.take().or_else(|| self.state.take())
    }

    /// How many states are owed.
    fn len(&self) -> usize {
        usize::from(self.ended.is_some()) + usize::from(self.state.is_some())
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.ended.is_none() && self.state.is_none()
    }
}

/// What one subscription is owed past a full channel or a detached ring: the
/// `Gap` of the data it lost, its last `Ended` and its last other state. A
/// state control can be lost; the state cannot. They go out in that order,
/// ahead of the subscription's next event.
#[derive(Default)]
struct Owed {
    gap: Option<PendingGap>,
    states: OwedStates,
}

impl Owed {
    /// Owe `ev`, which did not reach the consumer: a state is owed, data and a
    /// `Gap` fold into the pending `Gap`, and any other control is not the
    /// subscription's to be owed. Returns how many owed states it replaced.
    fn owe(&mut self, ev: &MarketEvent) -> u64 {
        if let MarketEvent::Control(
            control @ Control {
                kind: ControlKind::Stream { .. },
                ..
            },
        ) = ev
        {
            self.states.owe(control.clone())
        } else {
            absorb_drop(&mut self.gap, ev);
            0
        }
    }

    /// How many events are owed.
    fn len(&self) -> usize {
        usize::from(self.gap.is_some()) + self.states.len()
    }

    fn is_empty(&self) -> bool {
        self.gap.is_none() && self.states.is_empty()
    }

    /// The owed events, in flush order.
    fn into_events(self) -> impl Iterator<Item = MarketEvent> {
        let Self { gap, mut states } = self;
        gap.map(|gap| gap.to_event())
            .into_iter()
            .chain(std::iter::from_fn(move || {
                states.take().map(MarketEvent::Control)
            }))
    }
}

/// A referrer's bounded channel plus what a full channel left owed to it:
/// its subscription's [`Owed`], then the provider errors it missed, which go
/// out ahead of its next event once the channel has room.
struct Referrer {
    tx: mpsc::Sender<MarketEvent>,
    owed: Owed,
    /// Provider errors dropped on a full channel, oldest first: a fan-out
    /// error replaces its provider's older one, and of subscription errors,
    /// which have no copy elsewhere, the newest [`OWED_ERROR_CAP`] are kept.
    errors: Vec<MarketEvent>,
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
    /// This referrer joined unseeded while the seed was pending: it is passed
    /// nothing until [`FanOut::seed_settled`].
    awaits_seed: bool,
    /// The [`FanOut::state_changes`] count sent to it at its add.
    state_changes: u64,
}

impl Referrer {
    fn new(tx: mpsc::Sender<MarketEvent>) -> Self {
        Self {
            tx,
            owed: Owed::default(),
            errors: Vec::new(),
            unpaced: false,
            blocking: false,
            stalled: Duration::ZERO,
            held_back: Duration::ZERO,
            free_at_wait: 0,
            awaits_seed: false,
            state_changes: 0,
        }
    }

    /// Whether anything is owed to it.
    fn owes(&self) -> bool {
        !self.owed.is_empty() || !self.errors.is_empty()
    }

    /// Slots the next event takes: its own, and one for each event still
    /// owed.
    fn slots_needed(&self) -> usize {
        1 + self.owed.len() + self.errors.len()
    }

    /// Record `ev`, which the full channel refused: a provider error is kept
    /// among the owed errors, anything else is owed to the subscription (see
    /// [`Owed::owe`]).
    fn owe(&mut self, ev: &MarketEvent) {
        let MarketEvent::Control(Control {
            kind: ControlKind::ProviderError {
                provider, origin, ..
            },
            ..
        }) = ev
        else {
            self.owed.owe(ev);
            return;
        };
        if let ErrorOrigin::Fanout(_) = origin {
            self.errors
                .retain(|owed| fanout(owed).is_none_or(|(owed, _)| owed != provider));
        }
        self.errors.push(ev.clone());
        if self.errors.iter().filter(|ev| fanout(ev).is_none()).count() > OWED_ERROR_CAP
            && let Some(oldest) = self.errors.iter().position(|ev| fanout(ev).is_none())
        {
            self.errors.remove(oldest);
        }
    }

    /// Send what is owed, the pending `Gap`, then the last `Ended`, then the
    /// last state, then the errors, until nothing is or the channel refuses.
    fn send_owed(&mut self) -> std::result::Result<(), Refused> {
        if let Some(gap) = &self.owed.gap {
            self.tx.try_send(gap.to_event()).map_err(Refused::from)?;
            self.owed.gap = None;
        }
        while let Some(state) = self.owed.states.next() {
            self.tx
                .try_send(MarketEvent::Control(state.clone()))
                .map_err(Refused::from)?;
            self.owed.states.take();
        }
        while let Some(error) = self.errors.first() {
            self.tx.try_send(error.clone()).map_err(Refused::from)?;
            self.errors.remove(0);
        }
        Ok(())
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

impl PendingGap {
    fn to_event(&self) -> MarketEvent {
        gap_event(self.subscription.clone(), self.span.clone())
    }
}

/// The `Gap` of `subscription`, raised at its span's start, or at the wall
/// clock when its span is not known.
fn gap_event(subscription: SubscriptionRef, span: Option<GapSpan>) -> MarketEvent {
    let at = span
        .as_ref()
        .map_or_else(wall_clock_ts, |span| span.from_source_ts);
    MarketEvent::Control(Control {
        at,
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

impl From<mpsc::error::TrySendError<MarketEvent>> for Refused {
    fn from(e: mpsc::error::TrySendError<MarketEvent>) -> Self {
        match e {
            mpsc::error::TrySendError::Full(_) => Self::Full,
            mpsc::error::TrySendError::Closed(_) => Self::Closed,
        }
    }
}

/// Fold a dropped event into a referrer's pending gap (starting one if needed).
/// A drop with no per-instrument identity is not recorded here.
fn absorb_drop(pending: &mut Option<PendingGap>, ev: &MarketEvent) {
    let Some((subscription, span)) = gap_coords(ev) else {
        return;
    };
    match pending {
        Some(p) => widen(&mut p.span, span),
        None => *pending = Some(PendingGap { subscription, span }),
    }
}

/// The authoritative controller's consumer-facing side: one bounded channel per
/// referrer. The controller **`try_send`s** so a slow/wedged referrer never
/// stalls the provider, and its co-subscribers only within the rules below. A
/// referrer that closes its channel is removed. A referrer whose bounded channel
/// is full is owed what it missed ([`Owed`]): a dropped data event folds
/// into a pending `Gap`, and a dropped state is kept until a newer one
/// replaces it, though never an `Ended`; a dropped provider error is kept
/// as before (see [`Referrer::owe`]).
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
    /// Ends a [`next_wait`](Self::next_wait) when the referrers pacing a replay
    /// change.
    pacers_changed: Arc<Notify>,
    /// Some referrer had room when the replay's current wait began.
    room_at_wait: bool,
    /// The subscription's current state: the last `Stream` control
    /// delivered, a real, source-stamped event, sent to each new subscriber
    /// first so its stream opens with the state. A failed history fetch's
    /// error, fanned out by [`Self::fanout_passing`], is not the
    /// subscription's state and never held here.
    state: Option<MarketEvent>,
    /// How many times [`Self::state`] has been set.
    state_changes: u64,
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
            pacers_changed: Arc::new(Notify::new()),
            room_at_wait: false,
            state: None,
            state_changes: 0,
            had_subscriber: false,
            owing: false,
        }
    }

    /// Add a referrer, sending it the subscription's current state first.
    /// One that `awaits_seed` is passed nothing further until
    /// [`Self::seed_settled`] sends it the state again, if it changed.
    pub(crate) fn add(
        &mut self,
        id: SubscriberId,
        sender: mpsc::Sender<MarketEvent>,
        awaits_seed: bool,
    ) {
        self.had_subscriber = true;
        if let Some(state) = &self.state {
            let _ = sender.try_send(state.clone());
        }
        self.subscribers.insert(
            id,
            Referrer {
                awaits_seed,
                state_changes: self.state_changes,
                ..Referrer::new(sender)
            },
        );
        self.pacers_changed.notify_one();
    }

    /// The seed was delivered, resolved empty, or is about to be beaten by a
    /// data event: every referrer is passed what follows. One that waited is
    /// first sent the subscription's current state, if it changed while it
    /// waited.
    pub(crate) fn seed_settled(&mut self) {
        for referrer in self.subscribers.values_mut() {
            if !std::mem::take(&mut referrer.awaits_seed) {
                continue;
            }
            if referrer.state_changes != self.state_changes
                && let Some(state) = &self.state
                && let Err(mpsc::error::TrySendError::Full(state)) =
                    referrer.tx.try_send(state.clone())
            {
                referrer.owe(&state);
                self.owing = true;
            }
        }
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
            .filter(|r| r.owes())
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
            if r.owes() && matches!(r.send_owed(), Err(Refused::Closed)) {
                dead.push(*id);
            }
        }
        for id in dead {
            self.subscribers.remove(&id);
        }
        self.owing = self.subscribers.values().any(Referrer::owes);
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
        self.had_subscriber && self.subscribers.is_empty()
    }

    /// Number of attached referrers — the true subscriber count (the registry
    /// `Arc` strong count over-counts).
    pub(crate) fn subscriber_count(&self) -> usize {
        self.subscribers.len()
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
    /// Removes any referrer whose channel has closed.
    pub(crate) fn fanout(&mut self, ev: &MarketEvent) {
        if let MarketEvent::Control(Control {
            kind: ControlKind::Stream { .. },
            ..
        }) = ev
        {
            self.state = Some(ev.clone());
            self.state_changes += 1;
        }
        self.fanout_passing(ev);
    }

    /// Deliver one fully-stamped event to every referrer, like
    /// [`Self::fanout`], without holding it as the subscription's state: for
    /// an event that is no state of the subscription, such as a failed
    /// history fetch's error.
    pub(crate) fn fanout_passing(&mut self, ev: &MarketEvent) {
        let mut dead: Vec<SubscriberId> = Vec::new();
        for (id, r) in &mut self.subscribers {
            if r.awaits_seed {
                continue;
            }
            // What a full channel left owed goes first. If the channel is still
            // full, this event is owed too, and nothing waits: neither a
            // co-subscriber nor the provider stalls on a slow referrer.
            if r.owes() {
                match r.send_owed() {
                    Ok(()) => {}
                    Err(Refused::Full) => {
                        r.owe(ev);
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
                Ok(()) => {}
                Err(mpsc::error::TrySendError::Full(_)) => {
                    r.owe(ev);
                    self.owing = true;
                }
                Err(mpsc::error::TrySendError::Closed(_)) => dead.push(*id),
            }
        }
        for id in dead {
            self.subscribers.remove(&id);
        }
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

/// The provider and fan-out of `ev`, if it is a fan-out provider error.
fn fanout(ev: &MarketEvent) -> Option<(&ProviderId, FanoutId)> {
    match ev {
        MarketEvent::Control(Control {
            kind:
                ControlKind::ProviderError {
                    provider,
                    origin: ErrorOrigin::Fanout(id),
                    ..
                },
            ..
        }) => Some((provider, *id)),
        _ => None,
    }
}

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

/// What a [`ClientRing::push`] evicted.
pub(crate) struct Evicted {
    /// The evicted event.
    event: MarketEvent,
    /// How many events the client has missed by it: none for a `Stream`
    /// state the ring keeps for the flush, and one more than its own when
    /// it also made the ring forget a kept state.
    missed: u64,
}

/// Bounded per-client FIFO with **per-subscription** loss accounting.
///
/// A single per-client ring backs the multiplexed stream, but overflow must not
/// conflate losses across subscriptions: what it evicts is owed to its own
/// subscription ([`Owed`]). Evicted data, or an evicted `Control::Gap`,
/// extends the subscription's pending `Gap`, which records the first-evicted
/// `seq` (the hole start). An evicted `Stream` state is not lost: the ring
/// keeps the subscription's last `Ended` and its last other state. Other
/// evicted controls are gone.
///
/// On flush each subscription is handed what it is owed, its `Gap`, then its
/// `Ended`, then its state, the subscriptions in the order they were first
/// owed; then the survivors follow in arrival order. Nothing is renumbered
/// (events are already source-stamped).
///
/// A kept state is forgotten once the `Ended` state that ended its
/// subscription has reached the ring: when the ring evicts that end, or
/// still holds it at the flush with none of the subscription's events ahead
/// of it. A later subscription of the pair starts its `seq` over, and the
/// ended one's state must not open it; data that survives is handed over
/// after its own state. A kept end is always handed over, and a later
/// subscription's kept state comes after it.
pub(crate) struct ClientRing {
    capacity: usize,
    buf: VecDeque<MarketEvent>,
    /// What each subscription is owed by the ring's evictions.
    owed: HashMap<SubscriptionRef, Owed>,
    /// The subscriptions in `owed`, in the order they were first owed.
    order: Vec<SubscriptionRef>,
}

impl ClientRing {
    pub(crate) fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            buf: VecDeque::new(),
            owed: HashMap::new(),
            order: Vec::new(),
        }
    }

    /// Push one event; returns the oldest if this evicted it (overflow).
    pub(crate) fn push(&mut self, ev: MarketEvent) -> Option<Evicted> {
        let evicted = if self.buf.len() == self.capacity {
            self.buf.pop_front()
        } else {
            None
        };
        let evicted = evicted.map(|event| {
            let missed = self.note_drop(&event);
            Evicted { event, missed }
        });
        self.buf.push_back(ev);
        evicted
    }

    /// Remove the buffered copy of fan-out `id` from `provider`, if any.
    fn remove_fanout(&mut self, provider: &ProviderId, id: FanoutId) -> bool {
        let found = self
            .buf
            .iter()
            .position(|ev| fanout(ev) == Some((provider, id)));
        found.and_then(|i| self.buf.remove(i)).is_some()
    }

    /// Current buffered event count.
    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }

    /// Owe the evicted event to its subscription (see [`Owed::owe`]).
    ///
    /// Returns how many events the client has missed by this eviction. A
    /// state that is the first its subscription keeps counts none, since the
    /// flush still delivers it; one that replaces a kept one counts the
    /// older, and an end also counts the kept state it made the ring forget.
    /// Any other event counts itself.
    fn note_drop(&mut self, ev: &MarketEvent) -> u64 {
        let Some(subscription) = owed_to(ev) else {
            return 1;
        };
        let owed = match self.owed.entry(subscription) {
            Entry::Occupied(owed) => owed.into_mut(),
            Entry::Vacant(vacant) => {
                self.order.push(vacant.key().clone());
                vacant.insert(Owed::default())
            }
        };
        let replaced = owed.owe(ev);
        if stream_state(ev).is_some() {
            replaced
        } else {
            1
        }
    }

    /// What the ring hands a re-attaching consumer: what each subscription
    /// is owed, in flush order, then the survivors in arrival order. A `Gap`
    /// outlives a subscription that ended while the client was detached, so
    /// a pair subscribed again in that time can be handed the earlier
    /// subscription's `Gap` among the later one's events.
    ///
    /// A kept state whose subscription ended in a survivor, with no event of
    /// that subscription surviving before the end, is not handed over: the
    /// ring evicts in arrival order, so that state came before the end and
    /// opens nothing. A kept state with its subscription's events surviving
    /// ahead of the end is that data's state, so it is handed over. Returns,
    /// beside the events, how many forgotten states the client has missed.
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
                forgotten += u64::from(owed.states.forget_state());
            }
        }
        let mut drained = VecDeque::new();
        for subscription in &self.order {
            if let Some(owed) = self.owed.remove(subscription) {
                drained.extend(owed.into_events());
            }
        }
        drained.extend(self.buf);
        (drained, forgotten)
    }

    /// Owe each of `subscriptions` a `Gap` of unknown span: a dropped stream
    /// may have left any of its events unread. Not counted as missed, since
    /// how many were is not known.
    fn owe_unread(&mut self, subscriptions: Vec<SubscriptionRef>) {
        for subscription in subscriptions {
            self.note_drop(&gap_event(subscription, None));
        }
    }

    /// `(gaps, events)`. Gaps are `(subscription, span)` in the order their
    /// subscriptions were first owed; events are the survivors in arrival
    /// order.
    #[cfg(test)]
    fn into_parts(mut self) -> RingParts {
        let gaps = self
            .order
            .iter()
            .filter_map(|subscription| self.owed.remove(subscription)?.gap)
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

/// The fan-out ids one provider's errors were last delivered under, newest
/// kept: at most `cap` of them, the oldest forgotten first.
///
/// The window is wide, not exact. A copy can wait in a backfill's pending
/// ring (`ring_capacity` events, the resume buffer's size), then in its
/// referrer's channel ([`default_buffer`] events), then in the detached ring
/// (`ring_capacity`), and `cap` is their sum. While it waits the client's other subscriptions
/// go on delivering newer fan-outs, with no bound on how many: a copy that
/// arrives after `cap` newer ones from its provider is no longer recognised
/// and is delivered again.
struct DeliveredFanouts {
    ids: HashSet<FanoutId>,
    /// The same ids, oldest first.
    order: VecDeque<FanoutId>,
    cap: usize,
}

impl DeliveredFanouts {
    fn new(ring_capacity: usize) -> Self {
        Self {
            ids: HashSet::new(),
            order: VecDeque::new(),
            cap: ring_capacity
                .saturating_mul(2)
                .saturating_add(default_buffer())
                .saturating_add(1),
        }
    }

    /// Remember `id`; `false` if it was already remembered.
    fn insert(&mut self, id: FanoutId) -> bool {
        if !self.ids.insert(id) {
            return false;
        }
        self.order.push_back(id);
        while self.order.len() > self.cap {
            if let Some(oldest) = self.order.pop_front() {
                self.ids.remove(&oldest);
            }
        }
        true
    }

    /// Forget `id`, so its next copy is delivered.
    fn forget(&mut self, id: FanoutId) {
        if self.ids.remove(&id) {
            self.order.retain(|known| *known != id);
        }
    }
}

/// Commands to the [`ClientController`] task.
enum ClientCommand {
    Subscribe {
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
        reply: oneshot::Sender<Result<Subscribed>>,
    },
    Unsubscribe {
        instrument: Instrument,
        kind: EventKind,
        reply: oneshot::Sender<Result<()>>,
    },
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

type SubStream = std::pin::Pin<Box<dyn futures::Stream<Item = SubMsg> + Send>>;

/// The multiplex task. Owns the subscription set, the interleave, the
/// per-client resume buffer, and the connection-scoped control coalescer.
struct ClientController {
    dm: Datamancer,
    cmd_rx: mpsc::Receiver<ClientCommand>,
    streams: StreamMap<(Instrument, EventKind), SubStream>,
    /// One referrer guard per subscription; dropping it releases the
    /// referrer.
    entries: HashMap<(Instrument, EventKind), Held>,
    sink: ClientSink,
    /// Events owed to the sink ahead of the substreams: a drained ring and the
    /// client's own controls. The run loop delivers them as the sink has room.
    backlog: VecDeque<MarketEvent>,
    ring_capacity: usize,
    /// How many events the last flushed ring handed the backlog. A drained
    /// ring may exceed `ring_capacity` (a gap per instrument, a kept state per
    /// pair), so client-local controls are bounded on top of whichever is
    /// larger.
    flushed: usize,
    /// The subscriptions whose `Ended` state has been routed: their end is
    /// told, and the client does not tell it again.
    ended: HashSet<(Instrument, EventKind)>,
    /// The fan-out ids delivered per provider: a substream can carry an old
    /// copy later, including one it joined with in flight.
    delivered_fanouts: HashMap<ProviderId, DeliveredFanouts>,
    /// Per-client introspection state read by the diagnostics snapshot.
    stats: Arc<ClientStats>,
    /// The subscriptions the taken stream has been sent anything for, in the
    /// order of their first. Dropped, the stream may have left any of their
    /// events unread, so the next stream opens with a `Gap` of unknown span
    /// for each.
    sent: Sent,
}

/// The subscriptions a stream has been sent anything for, each once, in
/// the order of their first.
#[derive(Default)]
struct Sent {
    seen: HashSet<SubscriptionRef>,
    order: Vec<SubscriptionRef>,
}

impl Sent {
    /// The subscription `ev` names, if the stream has not been sent anything
    /// for it yet: what [`Self::note`] takes once `ev` is sent.
    fn first_of(&self, ev: &MarketEvent) -> Option<SubscriptionRef> {
        let subscription = match ev {
            MarketEvent::Control(control) => control.kind.subscription().cloned(),
            _ => data_subscription(ev),
        }?;
        (!self.seen.contains(&subscription)).then_some(subscription)
    }

    /// Note that the stream was sent something for `first`, from
    /// [`Self::first_of`].
    fn note(&mut self, first: Option<SubscriptionRef>) {
        if let Some(subscription) = first
            && self.seen.insert(subscription.clone())
        {
            self.order.push(subscription);
        }
    }

    /// The subscriptions sent anything, in the order of their first,
    /// forgetting them.
    fn take(&mut self) -> Vec<SubscriptionRef> {
        self.seen.clear();
        std::mem::take(&mut self.order)
    }
}

fn substream(rx: mpsc::Receiver<MarketEvent>) -> SubStream {
    Box::pin(
        ReceiverStream::new(rx)
            .map(SubMsg::Event)
            .chain(futures::stream::once(async { SubMsg::Ended })),
    )
}

impl ClientController {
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
            ClientCommand::Subscribe {
                instrument,
                kind,
                scope,
                options,
                reply,
            } => {
                // Nobody can receive the answer any more, so the subscribe
                // would only be undone: do not make it at the provider.
                if reply.is_closed() {
                    return true;
                }
                let res = self
                    .subscribe(instrument.clone(), kind, scope, options)
                    .await;
                if matches!(reply.send(res), Err(Ok(_))) {
                    let _ = self.unsubscribe(instrument, kind);
                }
                true
            }
            ClientCommand::Unsubscribe {
                instrument,
                kind,
                reply,
            } => {
                let res = self.unsubscribe(instrument, kind);
                let _ = reply.send(res);
                true
            }
            ClientCommand::Take(reply) => {
                // What was queued while detached reaches the ring before it
                // drains, as the loop would have delivered it, so the drain
                // sees a subscription's end however the loop was scheduled.
                if matches!(self.sink, ClientSink::Detached(_)) {
                    while let Some(ev) = self.backlog.pop_front() {
                        self.deliver(ev).await;
                    }
                }
                match self.prepare_attach() {
                    Ok((rx, prior)) => {
                        let _ = reply.send(Ok(rx));
                        // The dropped stream may have left anything it was
                        // sent unread: each of its subscriptions is owed a
                        // `Gap` of unknown span, ahead of what the ring holds.
                        let unread = self.sent.take();
                        let prior = if unread.is_empty() {
                            prior
                        } else {
                            let mut ring =
                                prior.unwrap_or_else(|| ClientRing::new(self.ring_capacity));
                            ring.owe_unread(unread);
                            Some(ring)
                        };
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
                let _ = reply.send(self.entries.keys().cloned().collect());
                true
            }
            ClientCommand::Close(reply) => {
                self.emit_session_closing().await;
                let _ = reply.send(());
                false
            }
        }
    }

    async fn subscribe(
        &mut self,
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
    ) -> Result<Subscribed> {
        let key = (instrument.clone(), kind);
        if let Some(held) = self.entries.get(&key) {
            // The entry outlives its session until the stream has delivered
            // the pair's last events and its end. Until then the pair is
            // neither held nor free to open again.
            if held.ended() {
                return Err(Error::PairClosed { instrument, kind });
            }
            return Err(if held.asked == (scope, options) {
                Error::DuplicateSubscription {
                    instrument,
                    kind,
                    held: held.outcome,
                }
            } else {
                Error::SubscriptionDiffers { instrument, kind }
            });
        }
        let Attached {
            guard, rx, outcome, ..
        } = self
            .dm
            .authoritative(instrument.clone(), kind, scope, options, Caller::Client)
            .await?;
        self.ended.remove(&key);
        self.entries
            .insert(key.clone(), Held::new(guard, scope, options, outcome));
        self.streams.insert(key, substream(rx));
        self.sync_subscriptions();
        Ok(outcome)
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
        drop(entry);
        self.streams.remove(&key);
        self.sync_subscriptions();
        self.end_subscription(&key);
        Ok(())
    }

    /// A substream closed without an explicit unsubscribe (authoritative
    /// teardown or fan-out removal). End the subscription on the client's
    /// stream and drop the entry. If the key is already gone (explicit
    /// unsubscribe handled it), this is a no-op.
    fn handle_substream_end(&mut self, key: &(Instrument, EventKind)) {
        let Some(entry) = self.entries.remove(key) else {
            return;
        };
        drop(entry);
        self.sync_subscriptions();
        self.end_subscription(key);
    }

    /// Tell the client's stream the subscription of `key` has `Ended`,
    /// unless its session already told it.
    fn end_subscription(&mut self, key: &(Instrument, EventKind)) {
        if !self.ended.remove(key) {
            self.queue_control(stream_ended(&key.0, key.1));
        }
    }

    /// Route one substream event into the per-client stream. A
    /// subscription's `Stream` state and `Gap` ride through unchanged, the
    /// copies of one fan-out error are delivered once, and `SessionClosing`
    /// from a substream is suppressed (the client emits its own on `close`).
    /// **No `seq` stamping, no sorting** — arrival order across substreams;
    /// `seq` is already source-stamped.
    async fn route(&mut self, ev: MarketEvent) {
        if let MarketEvent::Control(c) = &ev {
            match &c.kind {
                ControlKind::SessionClosing => return,
                ControlKind::Stream {
                    subscription,
                    state: SubscriptionState::Ended,
                } => {
                    self.ended
                        .insert((subscription.instrument.clone(), subscription.kind));
                }
                ControlKind::ProviderError {
                    provider,
                    origin: ErrorOrigin::Fanout(id),
                    ..
                } => {
                    if !self
                        .delivered_fanouts
                        .entry(provider.clone())
                        .or_insert_with(|| DeliveredFanouts::new(self.ring_capacity))
                        .insert(*id)
                    {
                        // A copy still in the detached ring is not delivered
                        // yet: carry this newer copy in its place, so the one
                        // copy the ring holds is the last to be evicted.
                        let ClientSink::Detached(ring) = &mut self.sink else {
                            return;
                        };
                        if !ring.remove_fanout(provider, *id) {
                            return;
                        }
                    }
                }
                ControlKind::ProviderError { .. }
                | ControlKind::Stream { .. }
                | ControlKind::Gap { .. } => {}
            }
        }
        self.deliver(ev).await;
    }

    /// Queue a client-local control. Past [`CONTROL_BACKLOG`] on top of a
    /// drained ring the consumer has stopped reading, and the control is lost.
    fn queue_control(&mut self, ev: MarketEvent) {
        let drained = self.ring_capacity.max(self.flushed);
        if self.backlog.len() < drained.saturating_add(CONTROL_BACKLOG) {
            self.backlog.push_back(ev);
            self.sync_occupancy();
        }
    }

    /// Deliver one event to the client sink (emit-only — never tee; the tap-log
    /// tee already ran once at the authoritative source). On a gone/closed
    /// consumer the sink flips to a detached per-client ring.
    async fn deliver(&mut self, ev: MarketEvent) {
        let ev = match &self.sink {
            ClientSink::Attached(tx) if !tx.is_closed() => {
                let first = self.sent.first_of(&ev);
                match tx.send(ev).await {
                    Ok(()) => {
                        self.sent.note(first);
                        return;
                    }
                    Err(mpsc::error::SendError(ev)) => ev,
                }
            }
            _ => ev,
        };
        if matches!(self.sink, ClientSink::Attached(_)) {
            self.sink = ClientSink::Detached(ClientRing::new(self.ring_capacity));
        }
        let (missed, occupancy) = if let ClientSink::Detached(ring) = &mut self.sink {
            let evicted = ring.push(ev);
            // A fan-out error the ring evicts was never delivered: forget its
            // id, so a later copy on another subscription is delivered.
            if let Some((provider, id)) = evicted.as_ref().and_then(|e| fanout(&e.event))
                && let Some(delivered) = self.delivered_fanouts.get_mut(provider)
            {
                delivered.forget(id);
            }
            (evicted.map_or(0, |e| e.missed), ring.len())
        } else {
            (0, 0)
        };
        self.stats.record_drops(missed);
        self.stats.set_occupancy(occupancy);
    }

    fn prepare_attach(&mut self) -> Result<(mpsc::Receiver<MarketEvent>, Option<ClientRing>)> {
        if let ClientSink::Attached(tx) = &self.sink
            && !tx.is_closed()
        {
            return Err(Error::EventsAlreadyTaken);
        }
        let (tx, rx) = mpsc::channel(default_buffer());
        let prior = std::mem::replace(&mut self.sink, ClientSink::Attached(tx));
        // The drained ring moves to the backlog, which `flush_ring` counts.
        // (Its cumulative `dropped_events` is retained on `ClientStats`.)
        Ok((
            rx,
            match prior {
                ClientSink::Detached(ring) => Some(ring),
                ClientSink::Attached(_) => None,
            },
        ))
    }

    /// Mirror the current subscription set onto [`ClientStats`] for the snapshot.
    fn sync_subscriptions(&self) {
        self.stats
            .set_subscriptions(self.entries.keys().cloned().collect());
    }

    /// Drain a detached ring on re-attach: what each subscription is owed
    /// (its `Gap`, its last `Ended`, its last state), then survivors in
    /// arrival order. Replayed data keeps its source-stamped `seq`.
    fn flush_ring(&mut self, ring: ClientRing) {
        let (mut drained, forgotten) = ring.drain();
        self.stats.record_drops(forgotten);
        self.flushed = drained.len();
        drained.append(&mut self.backlog);
        self.backlog = drained;
        self.sync_occupancy();
    }

    /// Report the events owed to an attached consumer as the resume buffer's
    /// occupancy. A detached client's occupancy is its ring.
    fn sync_occupancy(&self) {
        if matches!(self.sink, ClientSink::Attached(_)) {
            self.stats.set_occupancy(self.backlog.len());
        }
    }

    /// Hand the backlog and a terminal `SessionClosing` to the consumer, for up
    /// to [`CLOSE_DELIVERY_WAIT`] in all. What it has not taken by then is lost.
    async fn emit_session_closing(&mut self) {
        self.backlog.push_back(MarketEvent::Control(Control {
            at: wall_clock_ts(),
            kind: ControlKind::SessionClosing,
        }));
        let deadline = tokio::time::Instant::now() + CLOSE_DELIVERY_WAIT;
        while let Some(ev) = self.backlog.pop_front() {
            match &self.sink {
                ClientSink::Attached(tx) if !tx.is_closed() => {
                    let first = self.sent.first_of(&ev);
                    match tokio::time::timeout_at(deadline, tx.send(ev)).await {
                        Ok(Ok(())) => self.sent.note(first),
                        Ok(Err(mpsc::error::SendError(ev))) => self.deliver(ev).await,
                        Err(_) => return,
                    }
                }
                _ => self.deliver(ev).await,
            }
        }
    }
}

/// The client-local `Ended` state of the subscription of `instrument` and
/// `kind`.
fn stream_ended(instrument: &Instrument, kind: EventKind) -> MarketEvent {
    MarketEvent::Control(Control {
        at: wall_clock_ts(),
        kind: ControlKind::Stream {
            subscription: SubscriptionRef {
                instrument: instrument.clone(),
                kind,
            },
            state: SubscriptionState::Ended,
        },
    })
}

// ---------------------------------------------------------------------------
// Client handle + public ClientSession
// ---------------------------------------------------------------------------

/// An initial subscription handed to [`spawn_client`]: the pair, what holds
/// it, and the authoritative substream receiver.
type InitialSubscription = ((Instrument, EventKind), Held, mpsc::Receiver<MarketEvent>);

/// The answer to a command a [`ClientSession`] has queued. The command took
/// its place in the session's order when it was queued, not when this is
/// awaited.
///
/// # Cancel safety
///
/// Dropping this does not withdraw an unsubscribe. Dropping it before the
/// session has answered a subscribe undoes that subscribe: one the session
/// has not started is never made, and one it is making is removed again.
/// Once the session has answered, the subscription stays, awaited or not.
/// The two cannot be told apart from outside, so a caller that gives up on a
/// subscribe checks [`ClientSession::subscriptions`] or unsubscribes the
/// pair.
///
/// # Errors
///
/// Resolves to the command's own errors, or [`Error::SessionClosed`] if the
/// session shut down before answering, or if this is polled again after it
/// resolved.
#[derive(Debug)]
#[must_use = "dropping the answer loses it, and undoes a subscribe not yet answered"]
pub struct Queued<T>(Option<oneshot::Receiver<Result<T>>>);

impl<T> Queued<T> {
    /// Hand `command` to the session on `queue` without waiting, and return
    /// its answer.
    fn of(
        queue: &mpsc::Sender<ClientCommand>,
        command: impl FnOnce(oneshot::Sender<Result<T>>) -> ClientCommand,
    ) -> Result<Self> {
        let (tx, rx) = oneshot::channel();
        match queue.try_send(command(tx)) {
            Ok(()) => Ok(Self(Some(rx))),
            Err(mpsc::error::TrySendError::Full(_)) => Err(Error::SessionBusy),
            Err(mpsc::error::TrySendError::Closed(_)) => Err(Error::SessionClosed),
        }
    }
}

impl<T> Future for Queued<T> {
    type Output = Result<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(answer) = self.0.as_mut() else {
            return Poll::Ready(Err(Error::SessionClosed));
        };
        let answer = std::task::ready!(Pin::new(answer).poll(cx));
        self.0 = None;
        Poll::Ready(answer.map_err(|_| Error::SessionClosed)?)
    }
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

    pub(crate) fn queue_subscribe(
        &self,
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
    ) -> Result<Queued<Subscribed>> {
        Queued::of(&self.cmd_tx, |reply| ClientCommand::Subscribe {
            instrument,
            kind,
            scope,
            options,
            reply,
        })
    }

    pub(crate) fn queue_unsubscribe(
        &self,
        instrument: Instrument,
        kind: EventKind,
    ) -> Result<Queued<()>> {
        Queued::of(&self.cmd_tx, |reply| ClientCommand::Unsubscribe {
            instrument,
            kind,
            reply,
        })
    }

    pub(crate) async fn subscribe(
        &self,
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
    ) -> Result<Subscribed> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::Subscribe {
                instrument,
                kind,
                scope,
                options,
                reply: tx,
            })
            .await
            .map_err(|_| Error::SessionClosed)?;
        rx.await.map_err(|_| Error::SessionClosed)?
    }

    pub(crate) async fn unsubscribe(&self, instrument: Instrument, kind: EventKind) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ClientCommand::Unsubscribe {
                instrument,
                kind,
                reply: tx,
            })
            .await
            .map_err(|_| Error::SessionClosed)?;
        rx.await.map_err(|_| Error::SessionClosed)?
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
    let mut entries = HashMap::new();
    let mut streams = StreamMap::new();
    if let Some((key, held, rx)) = initial {
        entries.insert(key.clone(), held);
        streams.insert(key, substream(rx));
    }
    let id = ClientSessionId::next();
    let registry = dm.client_registry();
    let stats = Arc::new(ClientStats::new(id, ring_capacity, registry.clone()));
    stats.set_subscriptions(entries.keys().cloned().collect());
    if let Ok(mut map) = registry.lock() {
        map.insert(id, Arc::downgrade(&stats));
    }
    let controller = ClientController {
        dm,
        cmd_rx,
        streams,
        entries,
        sink: ClientSink::Detached(ClientRing::new(ring_capacity)),
        backlog: VecDeque::new(),
        ring_capacity,
        flushed: 0,
        ended: HashSet::new(),
        delivered_fanouts: HashMap::new(),
        stats,
        sent: Sent::default(),
    };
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
    /// A subscribe that creates the session waits up to
    /// [`LIVE_TURN_LIMIT`](crate::LIVE_TURN_LIMIT) for the pair's previous
    /// session, if one is still tearing down, to finish; past that limit it
    /// fails with [`Error::TeardownPending`] and can be retried.
    ///
    /// # Cancel safety
    ///
    /// Not cancel safe. Dropping this future before the session has answered
    /// leaves no subscription. Dropping it after the session has answered,
    /// which the caller cannot tell apart, leaves the subscription in place:
    /// after a timeout, check [`subscriptions`](Self::subscriptions) or
    /// [`unsubscribe`](Self::unsubscribe) the pair.
    ///
    /// # Errors
    ///
    /// - [`Error::DuplicateSubscription`] — this client already holds
    ///   `(instrument, kind)` and asked for it with this `scope` and
    ///   `options`; the error carries what that subscription opened.
    /// - [`Error::SubscriptionDiffers`] — this client holds
    ///   `(instrument, kind)` and asked for it with another `scope` or
    ///   `options`.
    /// - [`Error::UnknownProvider`] — no registered provider has the
    ///   instrument's [`provider`](Instrument::provider) id.
    /// - [`Error::PersistenceRequired`] — `options` needs a cache or tap log
    ///   that is not configured, on a joiner as on a creator.
    /// - [`Error::BackfillTooOld`] — a backfill starts before the limit set by
    ///   [`DatamancerBuilder::max_client_backfill`](crate::DatamancerBuilder::max_client_backfill),
    ///   on a joiner as on a creator.
    /// - [`Error::BackfillFromNotInPast`] — this subscribe would create a
    ///   session whose backfill starts at or past the live edge. A joiner is
    ///   not checked.
    /// - [`Error::Unauthenticated`] — the provider has no credentials, or
    ///   rejected the ones it has; new credentials are needed first.
    /// - [`Error::UnsupportedEventKind`] — this subscribe would create a
    ///   session and that provider lacks a surface the scope needs (live, plus
    ///   history under backfill). A joiner is not checked: a
    ///   [`LiveScope::LiveBackfill`] subscribe on a pair a live-only provider
    ///   already holds under [`LiveScope::Live`] answers
    ///   [`Subscribed::Joined`] with that `Live` session.
    /// - [`Error::ProviderDisabled`] — the session's provider is disabled,
    ///   whether this subscribe would create or join.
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
    ///   subscribe went to join it, or the session behind a subscription this
    ///   client held has ended and its end is not yet read from the client's
    ///   stream. This client's session is still usable and a retry is safe;
    ///   in the second case it succeeds once the stream has delivered the
    ///   pair's [`SubscriptionState::Ended`].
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

    /// Queue a subscribe without waiting, so a caller can fix the order of
    /// its commands without waiting for each to finish. On `Ok` the subscribe
    /// has its place in the session's order, and the returned [`Queued`]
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
    /// - [`Error::SessionBusy`] — the session cannot take one more command
    ///   until it has answered one.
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
    /// # Errors
    ///
    /// - [`Error::NotSubscribed`] — the pair is not in this client's set.
    /// - [`Error::SessionClosed`] — the controller has shut down.
    pub async fn unsubscribe(&self, instrument: Instrument, kind: EventKind) -> Result<()> {
        self.handle.unsubscribe(instrument, kind).await
    }

    /// Queue an unsubscribe without waiting; see
    /// [`queue_subscribe`](Self::queue_subscribe). On `Ok` the returned
    /// [`Queued`] resolves to what [`unsubscribe`](Self::unsubscribe) returns,
    /// errors included; dropping it leaves the unsubscribe in place.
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
    /// - [`Error::SessionBusy`] — the session cannot take one more command
    ///   until it has answered one.
    /// - [`Error::SessionClosed`] — the controller has shut down.
    pub fn queue_unsubscribe(&self, instrument: Instrument, kind: EventKind) -> Result<Queued<()>> {
        self.handle.queue_unsubscribe(instrument, kind)
    }

    /// Take the multiplexed event stream. Multi-shot: dropping the stream
    /// detaches the consumer (events buffer into the per-client resume ring); a
    /// later call re-attaches, first surfacing one `Gap` per affected instrument
    /// for anything the buffer evicted and each subscription's last evicted
    /// state ([`ControlKind::Stream`]), in `seq` order (the ordering and its
    /// exceptions are on [`MarketEvent`]). Events still unread in a dropped
    /// stream's channel are lost, and how many is not known: the next stream
    /// opens with a `Gap` of unknown span for each subscription the dropped
    /// one had been sent anything for, and goes on past their `seq` slots.
    /// Drain before dropping to keep them. A lost state is not told again
    /// until it changes.
    ///
    /// # Errors
    ///
    /// - [`Error::EventsAlreadyTaken`] — a previous stream is still open.
    /// - [`Error::SessionClosed`] — the controller has shut down.
    pub async fn take_events(&self) -> Result<EventStream> {
        self.handle.take_events().await
    }

    /// The current subscription set (for introspection).
    pub async fn subscriptions(&self) -> Vec<(Instrument, EventKind)> {
        self.handle.subscriptions().await
    }

    /// This client session's process-scoped id.
    #[must_use]
    pub fn id(&self) -> ClientSessionId {
        self.handle.id()
    }

    /// Explicit termination. Emits a single `Control::SessionClosing` then tears
    /// down every subscription (releasing the authoritative refcounts). A
    /// consumer that has not read what it is owed within two seconds loses the
    /// rest, the terminal control included.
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
        let s = LiveStats::new();
        assert_eq!(s.seq_position(), None);
        assert_eq!(s.last_source_ts(), None);
        assert_eq!(s.last_rx_ts(), None);
        assert_eq!(s.gap_count(), 0);
    }

    #[test]
    fn records_data_and_gaps() {
        let s = LiveStats::new();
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
        let s = LiveStats::new();
        s.record_replay(&trade(100, 3));
        assert_eq!(s.seq_position(), Some(Seq(3)));
        assert_eq!(s.last_source_ts(), None);
        assert_eq!(s.last_rx_ts(), None);
        s.record_replay(&gap());
        assert_eq!(s.gap_count(), 1);
    }

    #[test]
    fn live_stats_retain_bounded_recent_gap_spans() {
        let stats = LiveStats::new();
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

    #[test]
    fn backfilling_flag_sets_and_clears() {
        let stats = LiveStats::new();
        assert!(!stats.backfilling());
        stats.set_backfilling(true);
        assert!(stats.backfilling());
        stats.set_backfilling(false);
        assert!(!stats.backfilling());
    }
}

#[cfg(test)]
mod client_ring_tests {
    use super::ClientRing;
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

    /// A data event's `seq`, or a control's time.
    fn tag(ev: &MarketEvent) -> i64 {
        match ev {
            MarketEvent::Control(c) => c.at.0,
            _ => i64::try_from(ev.seq().unwrap().0).unwrap(),
        }
    }

    /// What a drained ring hands the consumer, as `(tag, what)`: a data
    /// event's `seq`, or a control's time.
    fn drained(ring: ClientRing) -> Vec<(i64, String)> {
        ring.drain()
            .0
            .into_iter()
            .map(|ev| {
                let what = match &ev {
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
                        other => format!("{other:?}"),
                    },
                    _ => "data".to_string(),
                };
                (tag(&ev), what)
            })
            .collect()
    }

    /// A detached ring that overflows on a busy subscription evicts its
    /// state, which came first; the flush still hands over the last state,
    /// after the `Gap` and ahead of the survivors.
    #[test]
    fn an_overflowing_ring_keeps_a_subscriptions_last_state() {
        let mut ring = ClientRing::new(2);
        ring.push(aapl(0, up(MarketDataState::Delayed)));
        for seq in 1..=4 {
            ring.push(trade("AAPL", 100 * i64::try_from(seq).unwrap(), seq));
        }
        assert_eq!(
            drained(ring),
            [
                (100, "gap AAPL".to_string()),
                (0, "state AAPL Trade Up { data: Delayed }".to_string()),
                (3, "data".to_string()),
                (4, "data".to_string()),
            ]
        );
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

    /// Of two evicted states of one subscription the later is kept, each
    /// subscription keeps its own, and each is handed over in the order its
    /// subscription was first owed, its `Gap` before its state.
    #[test]
    fn a_ring_keeps_the_last_state_of_each_subscription() {
        let mut ring = ClientRing::new(1);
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

    /// A subscription that ended while the client was detached loses its
    /// evicted state when the end itself is still in the ring at the flush
    /// and none of its data survives ahead of the end, and the client is
    /// counted as having missed it.
    #[test]
    fn an_ended_subscriptions_evicted_state_is_gone_when_its_end_survives() {
        let mut ring = ClientRing::new(1);
        let mut missed = 0;
        for ev in [
            aapl(0, up(MarketDataState::Delayed)),
            trade("AAPL", 100, 1),
            trade("AAPL", 200, 2),
            aapl(3, SubscriptionState::Ended),
        ] {
            missed += ring.push(ev).map_or(0, |e| e.missed);
        }
        let (events, forgotten) = ring.drain();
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
            missed + forgotten,
            3,
            "the evicted trades and the forgotten state"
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
    /// subscription's end, is never delivered, so that eviction counts it:
    /// every pushed event is either drained or counted as missed.
    #[test]
    fn a_forgotten_kept_state_is_counted_as_missed() {
        let mut ring = ClientRing::new(1);
        let pushed = [
            aapl(0, SubscriptionState::Pending),
            aapl(1, up(MarketDataState::Delayed)),
            aapl(2, SubscriptionState::Ended),
            aapl(3, SubscriptionState::Pending),
        ];
        let total = pushed.len() as u64;
        let mut missed = 0;
        for ev in pushed {
            missed += ring.push(ev).map_or(0, |e| e.missed);
        }
        let (events, forgotten) = ring.drain();
        let delivered = events.len() as u64;
        let missed = missed + forgotten;
        assert_eq!(
            delivered + missed,
            total,
            "pushed {total}, delivered {delivered}, counted missed {missed}"
        );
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
}

#[cfg(test)]
mod delivered_fanouts_tests {
    use datamancer_core::{ControlKind, ErrorOrigin, FanoutId, ProviderId};

    use super::DeliveredFanouts;

    fn fresh_id() -> FanoutId {
        match ControlKind::fanout_error(ProviderId::from_static("p"), "e") {
            ControlKind::ProviderError {
                origin: ErrorOrigin::Fanout(id),
                ..
            } => id,
            other => panic!("not a fan-out: {other:?}"),
        }
    }

    /// The window holds its cap and no more: the oldest id is forgotten once
    /// one more than the cap has been delivered, and the rest are still known.
    #[test]
    fn the_window_forgets_its_oldest_id_past_the_cap() {
        let mut delivered = DeliveredFanouts::new(0);
        let cap = delivered.cap;
        let ids: Vec<FanoutId> = (0..=cap).map(|_| fresh_id()).collect();
        for id in &ids {
            assert!(delivered.insert(*id));
        }

        assert_eq!(delivered.ids.len(), cap);
        assert_eq!(delivered.order.len(), cap);
        assert!(!delivered.insert(ids[1]), "the second id is still known");
        assert!(delivered.insert(ids[0]), "the oldest id was forgotten");
    }

    /// A forgotten id is new again, and takes the newest place in the window.
    #[test]
    fn a_forgotten_id_is_new_again() {
        let mut delivered = DeliveredFanouts::new(0);
        let id = fresh_id();
        assert!(delivered.insert(id));
        delivered.forget(id);
        assert!(delivered.order.is_empty());
        assert!(delivered.insert(id));
        for _ in 1..delivered.cap {
            delivered.insert(fresh_id());
        }
        assert!(!delivered.insert(id), "still inside the window");
    }
}

#[cfg(test)]
mod fanout_tests {
    use std::time::Duration;

    use futures::FutureExt as _;

    use super::{FanOut, OWED_ERROR_CAP, SubscriberId};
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
            other => panic!("expected a Control::Gap, got {other:?}"),
        }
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
                    0 => fanout.fanout(&pending(at)),
                    1 => fanout.fanout(&down(at)),
                    2 => fanout.fanout(&up(at, MarketDataState::Delayed)),
                    3 => fanout.fanout(&control(
                        at,
                        ControlKind::Gap {
                            subscription: aapl_trades(),
                            span: Some(GapSpan::new(Timestamp(at), Timestamp(at + 1))),
                        },
                    )),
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

    /// A data event's `seq`, or a control's time.
    fn tag(ev: &MarketEvent) -> i64 {
        match ev {
            MarketEvent::Control(c) => c.at.0,
            _ => i64::try_from(ev.seq().unwrap().0).unwrap(),
        }
    }

    /// What `rx` holds, as `(tag, what)`: a data event's `seq`, or a
    /// control's time.
    fn received(rx: &mut mpsc::Receiver<MarketEvent>) -> Vec<(i64, &'static str)> {
        let mut got = Vec::new();
        while let Ok(ev) = rx.try_recv() {
            let what = match &ev {
                MarketEvent::Control(c) => match c.kind {
                    ControlKind::Gap { .. } => "gap",
                    ControlKind::ProviderError { .. } => "error",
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
        fanout.fanout(&ended(3));
        fanout.fanout(&pending(4));
        fanout.fanout(&trade(5, 5));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(6, 6)),
            [(5, "gap"), (3, "ended"), (4, "pending"), (6, "data")]
        );
    }

    #[test]
    fn an_owed_gap_comes_before_an_owed_state() {
        let (mut fanout, mut rx) = full_referrer(4);
        fanout.fanout(&trade(2, 2));
        fanout.fanout(&down(3));
        fanout.fanout(&trade(4, 4));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(5, 5)),
            [(2, "gap"), (3, "down"), (5, "data")]
        );
        let (mut fanout, mut rx) = full_referrer(4);
        fanout.fanout(&down(2));
        fanout.fanout(&trade(3, 3));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(5, 5)),
            [(3, "gap"), (2, "down"), (5, "data")]
        );
    }

    fn provider_error(at: i64) -> MarketEvent {
        control(
            at,
            ControlKind::fanout_error(ProviderId::from_static("p"), "re-subscribe failed"),
        )
    }

    /// Owed errors come after the owed state, and a fan-out error replaces
    /// its provider's older one.
    #[test]
    fn an_owed_error_leaves_the_owed_state() {
        let (mut fanout, mut rx) = full_referrer(4);
        fanout.fanout(&down(2));
        fanout.fanout(&pending(3));
        fanout.fanout(&provider_error(4));
        fanout.fanout(&provider_error(5));
        assert_eq!(
            drain_then(&mut fanout, &mut rx, &trade(6, 6)),
            [(3, "pending"), (5, "error"), (6, "data")]
        );
    }

    /// A referrer that has stopped reading is owed the newest
    /// [`OWED_ERROR_CAP`] subscription errors, and the state beside them.
    #[test]
    fn a_stalled_referrer_is_owed_only_the_newest_subscription_errors() {
        let (mut fanout, _rx) = full_referrer(2);
        fanout.fanout(&down(2));
        for seq in 3..=202 {
            fanout.fanout(&control(
                seq,
                ControlKind::subscription_error(inst("AAPL"), EventKind::Trade, "fetch failed"),
            ));
        }
        let referrer = &fanout.subscribers[&SubscriberId(1)];
        let errors: Vec<i64> = referrer.errors.iter().map(tag).collect();
        let newest = (203 - i64::try_from(OWED_ERROR_CAP).unwrap())..=202;
        assert_eq!(
            referrer.owed.states.next().map(|state| state.at),
            Some(Timestamp(2)),
            "the state stays owed"
        );
        assert!(errors.iter().copied().eq(newest), "{errors:?}");
    }

    #[test]
    fn owed_controls_left_over_wait_for_the_next_room() {
        let (mut fanout, mut rx) = full_referrer(1);
        fanout.fanout(&trade(2, 2));
        fanout.fanout(&down(3));
        // Room for the Gap only: the state stays owed, and the event folds
        // into a new Gap, which goes first at the next room.
        assert_eq!(drain_then(&mut fanout, &mut rx, &trade(4, 4)), [(2, "gap")]);
        while rx.try_recv().is_ok() {}
        fanout.flush_owed();
        assert_eq!(received(&mut rx), [(4, "gap")]);
        fanout.flush_owed();
        assert_eq!(received(&mut rx), [(3, "down")]);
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
