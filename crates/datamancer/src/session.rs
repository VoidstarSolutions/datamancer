//! Sessions and the top-level [`Datamancer`] orchestrator.
//!
//! A [`Session`] is a live subscription to exactly one `(instrument, kind)`
//! pair, with one [`LiveScope`] — pure live, or live with a historical
//! backfill. Construction is eager: the provider subscription starts
//! immediately so the session begins capturing events even if the consumer
//! hasn't taken the [`EventStream`] yet.
//!
//! A bounded range of history is a [`Query`] ([`Datamancer::query`]), whose
//! stream yields results and ends; its lifecycle is on that type.
//!
//! The multiplexing handle is [`ClientSession`] (a mutable subscription set
//! behind one interleaved stream; see `client.rs`). Both it and
//! [`Session`] are refcounted **referrers** onto a shared per-`(instrument,
//! kind)` authoritative session, which owns the provider connection and stamps
//! that pair's `seq` once at the source before any sink. `seq` is therefore
//! identical across every consumer of a pair; the multiplex keeps the ordering
//! key `(instrument, kind, seq)`, interleaves pairs in arrival order, and never
//! re-stamps. A query has a controller of its own, with one consumer, and does
//! not participate in the registry.
//!
//! # Lifecycle
//!
//! [`Session::take_events`] is **multi-shot**: dropping the stream detaches
//! the consumer while the session keeps running (and recording, when
//! configured); a later call re-attaches, first surfacing a single
//! [`ControlKind::Gap`] for anything the bounded resume buffer had to evict.
//! The `Session` handle anchors the session's lifetime — dropping
//! it (or calling [`Session::close`]) tears the session down even while a
//! stream is held.
//!
//! [`LiveScope::backfill`] runs a real backfill over `[from, B)` through the
//! historical read-through machinery, buffering live arrivals and splicing
//! them in after the backfill output. `B` is the local wall clock sampled once
//! the provider confirmed the live subscription. A healthy seam emits no
//! synthetic control; `Gap` appears only for real, known loss, whose causes
//! the [`resume`](crate::resume) module docs list.
//!
//! Recording (write-through to persistence) is a separate axis. It defaults
//! to whatever was passed at construction and can be toggled at runtime via
//! [`Session::set_persistence`].
//!
//! # Auto-cleanup
//!
//! A session is alive while the `Session` handle is held. Dropping the handle
//! unsubscribes upstream and shuts down; dropping just the `EventStream` only
//! detaches the consumer.
//!
//! Explicit [`Session::close`] is always available for forced termination.

use crate::accounting::ProviderAccounting;
use crate::client_session::{
    Attached, AuthoritativeSession, ClientHandle, ClientSession, ClientStats, FanOut, GapAndState,
    Held, LiveStats, Next, SubscriberGuard, SubscriberId, Widen, spawn_client,
};
use crate::fetch_locks::{FetchLocks, KeyedLocks};
use crate::query::{Query, QueryIo, QueryRequest, Stop, cancellation};

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Weak};
use std::time::Duration;

use datamancer_core::{
    Adjustment, Bar, BarInterval, CacheKey, CacheSnapshot, ClientSessionSnapshot, CloseOutcome,
    Control, ControlKind, CredentialStanding, Error, EventKind, GapSpan, HealthView,
    HistoricalCache, HistoryRequest, Instrument, InstrumentCatalog, InstrumentEntry,
    InstrumentInfo, Interruption, LiveScope, LiveSubscription, MarketEvent, Provider, ProviderBar,
    ProviderData, ProviderEvent, ProviderId, ProviderNotes, ProviderQuote, ProviderSnapshot,
    ProviderTrade, Quote, ReplayRequest, Result, Seq, SubscribeError, Subscribed, SubscriptionRef,
    SubscriptionState, Surface, SurfaceOutcome, SystemSnapshot, TapLog, Timestamp, Trade,
};
use futures::StreamExt;
use futures::stream::Stream;
use tokio::sync::mpsc::error::{SendTimeoutError, TrySendError};
use tokio::sync::{Notify, OwnedMutexGuard, Semaphore, mpsc, oneshot};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::Instant;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// What an open asks for, as admission sees it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Asked {
    /// A bounded range of history: a query.
    Range,
    /// A live subscription.
    Live(LiveScope),
}

impl Asked {
    /// The surfaces the open fetches from when it creates its session.
    fn surfaces(self) -> &'static [Surface] {
        match self {
            Self::Range => &[Surface::History],
            Self::Live(LiveScope::LiveBackfill { .. }) => &[Surface::Live, Surface::History],
            Self::Live(_) => &[Surface::Live],
        }
    }

    /// Where a live backfill starts; `None` for pure live and for a query.
    fn backfill_from(self) -> Option<Timestamp> {
        match self {
            Self::Live(scope) => scope.backfill_from(),
            Self::Range => None,
        }
    }
}

/// Whether an open creates a session or joins one already open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Door {
    /// Creates what it opens: every query, and a live open that finds the
    /// pair unclaimed.
    Create,
    /// Joins the live session already open for the pair.
    Join,
}

/// Who asked for an open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Caller {
    /// A client session, bound by
    /// [`DatamancerBuilder::max_client_backfill`] and
    /// [`DatamancerBuilder::max_concurrent_client_backfills`].
    Client,
    /// The embedder or operator, through [`Datamancer::session`] or
    /// [`Datamancer::query`].
    Operator,
}

/// How a session or a query interacts with the configured persistence layer.
///
/// The two cache axes compose into the full historical option space; the
/// `write_tap_log` axis is orthogonal and governs live capture only:
///
/// | `read_cache` | `write_cache` | mode      | behavior                                    |
/// |--------------|---------------|-----------|---------------------------------------------|
/// | `false`      | `false`       | ephemeral | always hit the provider, store nothing      |
/// | `true`       | `true`        | cached    | serve covered ranges, fetch & store gaps    |
/// | `true`       | `false`       | read-only | serve cache + fetch gaps, don't persist     |
/// | `false`      | `true`        | refresh   | ignore coverage, re-fetch range, overwrite  |
///
/// `write_tap_log` is independent of the cache mode above: when set on a live
/// session, the data events it receives live, and its seed, are teed to the
/// configured [`crate::TapLog`]. History a backfill replays is not. During a
/// backfill, live arrivals reach the tap log at the seam; an arrival the seam
/// ring evicts, or one still buffered when the session closes before the seam,
/// is not logged and leaves no mark in the log.
///
/// `#[non_exhaustive]`: later work (resume) adds axes additively. Construct via
/// the presets and `with_tap_log`, or mutate the public fields on an owned value.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct PersistenceOptions {
    /// A query or a backfill: serve covered subranges from the cache and fetch
    /// only the gaps. When false, always fetch the full range from the provider.
    pub read_cache: bool,
    /// A query or a backfill: write fetched gap data back to the cache, except
    /// what is too recent to be final, which the next request fetches again. A
    /// failed write is logged and does not end the query or the backfill.
    pub write_cache: bool,
    /// Live: tee live data events to the configured tap log. A query writes
    /// nothing to the tap log, but the option still requires one to be
    /// configured: without it the query is refused with
    /// [`Error::PersistenceRequired`].
    pub write_tap_log: bool,
}

impl PersistenceOptions {
    /// No persistence: always hit the provider, store nothing.
    #[must_use]
    pub const fn none() -> Self {
        Self {
            read_cache: false,
            write_cache: false,
            write_tap_log: false,
        }
    }

    /// Read-through cache: serve covered ranges, fetch and store only gaps.
    #[must_use]
    pub const fn cached() -> Self {
        Self {
            read_cache: true,
            write_cache: true,
            write_tap_log: false,
        }
    }

    /// Serve from cache and fetch gaps for this run, but do not persist them.
    #[must_use]
    pub const fn read_only() -> Self {
        Self {
            read_cache: true,
            write_cache: false,
            write_tap_log: false,
        }
    }

    /// Ignore cached coverage, re-fetch the whole range, overwrite the cache.
    #[must_use]
    pub const fn refresh() -> Self {
        Self {
            read_cache: false,
            write_cache: true,
            write_tap_log: false,
        }
    }

    /// Return a copy with the live tap-log axis set to `on`.
    #[must_use]
    pub const fn with_tap_log(mut self, on: bool) -> Self {
        self.write_tap_log = on;
        self
    }

    /// True if either axis touches the historical cache.
    #[must_use]
    pub const fn uses_cache(self) -> bool {
        self.read_cache || self.write_cache
    }
}

/// Top-level entry point. Owns provider instances and optional persistence,
/// then hands them to per-session controllers.
///
/// Construct via [`DatamancerBuilder`]; once built, `Datamancer` is `Arc`-
/// shareable across tasks.
#[derive(Clone)]
pub struct Datamancer {
    inner: Arc<DatamancerInner>,
}

struct DatamancerInner {
    /// How far back a client session's backfill may start; `None` for no limit.
    max_client_backfill: Option<Duration>,
    /// One permit per client backfill fetching history at once; `None` for no
    /// limit.
    client_backfill_permits: Option<Arc<Semaphore>>,
    providers: Vec<Arc<dyn Provider>>,
    tap_log: Option<Arc<dyn TapLog>>,
    historical_cache: Option<Arc<dyn HistoricalCache>>,
    /// Live-session registry (see [`AuthoritativeSession`]).
    live_sessions: LiveSessionRegistry,
    resume_buffer_events: usize,
    /// Single source of truth for the corporate-action adjustment mode.
    /// Stamped into every `HistoryRequest` (so the provider fetches adjusted)
    /// and every `CacheKey` (so the cache segregates by mode). Never set
    /// independently on the provider or cache instances.
    adjustment: Adjustment,
    /// Per-`CacheKey` single-flight registry: at most one slot-holding query
    /// per key, which lets its slot go when it stalls. `refresh()` queries and
    /// backfills take no slot (see `fetch_locks`).
    fetch_locks: FetchLocks,
    /// One turn at the provider per live pair: a pair's session holds it from
    /// before its subscribe until its unsubscribe has returned, so the pair's
    /// next session subscribes only after that.
    live_turns: KeyedLocks<(Instrument, EventKind)>,
    /// Notified each time a live session claims its pair's slot.
    slot_claimed: tokio::sync::Notify,
    /// Per-provider call/throughput accounting, keyed by provider id. Cloned
    /// into each controller so the cold-site and stream-derived counters land
    /// on the same handle the diagnostics snapshot reads.
    provider_accounting: HashMap<datamancer_core::ProviderId, Arc<ProviderAccounting>>,
    /// Registry of active multiplexing client sessions: each controller holds
    /// the strong `Arc<ClientStats>` and the registry a `Weak`, so a finished
    /// controller drops out automatically. Read by the diagnostics snapshot.
    client_sessions: ClientSessionRegistry,
}

impl DatamancerInner {
    /// The accounting handle for `provider_id`, creating nothing — every
    /// registered provider gets a handle at build time, so an unknown id
    /// (only test fakes routed outside the registry) falls back to a detached
    /// handle whose counters are never read.
    fn accounting_for(&self, provider_id: &ProviderId) -> Arc<ProviderAccounting> {
        self.provider_accounting
            .get(provider_id)
            .map_or_else(|| Arc::new(ProviderAccounting::default()), Arc::clone)
    }
}

pub(crate) type LiveSessionRegistry = Arc<std::sync::Mutex<LiveSessions>>;

/// The live sessions, under one lock, so a session moves from its pair's slot
/// to the released listing in one step and a snapshot reads both at once. A
/// session is in at most one listing, and is released only once it has left
/// its slot.
#[derive(Default)]
pub(crate) struct LiveSessions {
    /// Each pair's current session, the one its next opener joins.
    slots: HashMap<(Instrument, EventKind), Weak<AuthoritativeSession>>,
    /// Sessions whose provider ended their subscription and that left their
    /// pair's slot, listed until their last referrer lets them go.
    released: Vec<Weak<AuthoritativeSession>>,
}

impl LiveSessions {
    /// `key`'s current session, if one holds its slot.
    ///
    /// The caller drops the returned `Arc` after the registry's lock: the
    /// last one runs the session's `Drop`, which takes that lock.
    pub(crate) fn current(
        &self,
        key: &(Instrument, EventKind),
    ) -> Option<Arc<AuthoritativeSession>> {
        self.slots.get(key).and_then(Weak::upgrade)
    }

    /// Whether a session holds `key`'s slot.
    pub(crate) fn occupied(&self, key: &(Instrument, EventKind)) -> bool {
        self.slots
            .get(key)
            .is_some_and(|slot| slot.strong_count() > 0)
    }

    /// Put `session` in `key`'s slot unless one holds it already; that one,
    /// to join, if so. Dropped after the lock, as [`Self::current`]'s is.
    pub(crate) fn claim(
        &mut self,
        key: &(Instrument, EventKind),
        session: &Arc<AuthoritativeSession>,
    ) -> Option<Arc<AuthoritativeSession>> {
        if let Some(winner) = self.current(key) {
            return Some(winner);
        }
        self.slots.insert(key.clone(), Arc::downgrade(session));
        None
    }

    /// Empty `key`'s slot if `session` holds it; a successor is left alone.
    pub(crate) fn vacate(&mut self, key: &(Instrument, EventKind), session: &AuthoritativeSession) {
        if self
            .slots
            .get(key)
            .is_some_and(|slot| std::ptr::eq(slot.as_ptr(), session))
        {
            self.slots.remove(key);
        }
    }

    /// Take `session`, whose provider ended its subscription, out of `key`'s
    /// slot and list it as released.
    pub(crate) fn release(
        &mut self,
        key: &(Instrument, EventKind),
        session: &Arc<AuthoritativeSession>,
    ) {
        self.vacate(key, session);
        self.released.push(Arc::downgrade(session));
    }

    /// Forget the sessions no referrer holds any more: `key`'s slot, if its
    /// session is gone, and every released one that is gone.
    pub(crate) fn prune(&mut self, key: &(Instrument, EventKind)) {
        if self
            .slots
            .get(key)
            .is_some_and(|slot| slot.strong_count() == 0)
        {
            self.slots.remove(key);
        }
        self.released.retain(|weak| weak.strong_count() > 0);
    }

    /// Every listed session still held: the pairs' current ones, then the
    /// released ones. Dropped after the lock, as [`Self::current`]'s is.
    pub(crate) fn sample(&self) -> Vec<Arc<AuthoritativeSession>> {
        self.slots
            .values()
            .chain(&self.released)
            .filter_map(Weak::upgrade)
            .collect()
    }
}

pub(crate) type ClientSessionRegistry =
    Arc<std::sync::Mutex<HashMap<datamancer_core::ClientSessionId, Weak<ClientStats>>>>;

impl Datamancer {
    #[must_use]
    pub fn builder() -> DatamancerBuilder {
        DatamancerBuilder::default()
    }

    /// Open a live session for one `(instrument, kind)` pair. A bounded range
    /// of history is a [`query`](Self::query).
    ///
    /// Eager: the live subscription begins before this returns.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument, which names its provider.
    /// * `kind` - which of its event kinds.
    /// * `scope` - whether to seed, and how much history to backfill. It
    ///   applies when this open creates the pair's session. An open that
    ///   joins one already open gets that session's scope, which
    ///   [`Session::scope`] and [`Session::subscribed`] report; of its own it
    ///   keeps only whether it declined the seed ([`LiveScope::unseeded`]).
    ///   A joiner that did not decline is given the session's seed when one
    ///   is still pending.
    /// * `options` - how the session uses the cache and the tap log. They
    ///   apply when this open creates the pair's session. An open that joins
    ///   one keeps that session's options, which [`Session::persistence`]
    ///   reports and [`Session::set_persistence`] changes for every holder.
    ///
    /// # Errors
    ///
    /// Fail-fast, checked in this order, on:
    /// - [`Error::UnknownProvider`] — no registered provider has the
    ///   instrument's [`provider`](Instrument::provider) id.
    /// - [`Error::PersistenceRequired`] — `options` needs a cache or tap log
    ///   that is not configured.
    /// - [`Error::BackfillFromNotInPast`] — the backfill would start at or
    ///   past the live edge. An open that joins a session already open is not
    ///   checked.
    /// - [`Error::UnsupportedEventKind`] — that provider lacks a surface the
    ///   scope needs. An open that joins a session already open is not
    ///   checked.
    /// - [`Error::ProviderDisabled`] — the instrument's provider is disabled.
    /// - [`Error::Unauthenticated`] — an open that creates the pair's
    ///   session: the provider has no credentials, or rejected the ones it
    ///   has; new credentials are needed first.
    /// - [`Error::Provider`] or [`Error::ProviderRefused`] — an open that
    ///   creates the pair's session: the provider failed the subscribe, or
    ///   refused it for good.
    ///
    ///   An open that joins a session whose own open then fails is told
    ///   that open's error. A provider's subscribe refusal arrives as it is,
    ///   any [`SubscribeError`] variant, so a joiner not checked for
    ///   [`Error::UnsupportedEventKind`] may still be told it by the
    ///   provider. A failed live start arrives as
    ///   [`Error::Unauthenticated`], [`Error::ProviderDisabled`],
    ///   [`Error::ProviderRefused`] or [`Error::Provider`] as it is, and any
    ///   other as [`Error::Provider`] with its text.
    /// - [`Error::TeardownPending`] — an open that creates the pair's
    ///   session: the pair's previous session was still tearing down after
    ///   [`LIVE_TURN_LIMIT`]. It can be retried.
    /// - [`Error::PairClosed`] — the pair's session tore down each time
    ///   this open went to join it. It can be retried.
    ///
    /// # Panics
    ///
    /// Panics if the internal live-session registry mutex is poisoned —
    /// indicates a prior panic inside a registry-holding code path.
    pub async fn session(
        &self,
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
    ) -> Result<Session> {
        // Live sessions are refcounted referrers onto the shared authoritative
        // session: a second opener for the same pair shares it. The single-pair
        // `Session` is implemented as a one-subscription client referrer.
        let Attached {
            session: authoritative,
            guard,
            rx,
            forgotten,
            outcome,
        } = self
            .authoritative(instrument.clone(), kind, scope, options, Caller::Operator)
            .await?;
        let handle = spawn_client(
            self.clone(),
            self.inner.resume_buffer_events,
            Some((
                (instrument, kind),
                Held::new(guard, scope, options, outcome),
                rx,
                forgotten,
            )),
        );
        Ok(Session {
            handle,
            authoritative,
            outcome,
        })
    }

    /// Read one `(instrument, kind)` pair's data over a bounded range of
    /// source time, `[request.from, request.to)`.
    ///
    /// Eager: the read begins when this returns, and waits for the consumer
    /// once the stream's bounded buffer is full. A query is separate from the
    /// pair's live session: it numbers its own events from `seq` 0, and does
    /// not count as a subscription. A range with `from == to` is empty, and
    /// asks nothing of the provider.
    ///
    /// An identical query may wait for this one while it fetches and stores,
    /// and for a bounded time more if this one is left unread; see
    /// [`Query`'s *Identical queries*](Query#identical-queries).
    ///
    /// An error found once the read is under way is the stream's; see
    /// [`Query`].
    ///
    /// # Arguments
    ///
    /// * `request` - the pair, the range and how to use the cache.
    ///
    /// # Errors
    ///
    /// Fail-fast, checked in this order, on:
    /// - [`Error::InvertedRange`] — `from` is after `to`.
    /// - [`Error::UnknownProvider`] — no registered provider has the
    ///   instrument's [`provider`](Instrument::provider) id.
    /// - [`Error::PersistenceRequired`] — the request's `persistence` needs a
    ///   cache or tap log that is not configured.
    /// - [`Error::UnsupportedEventKind`] — that provider does not serve the
    ///   kind on [`Surface::History`].
    /// - [`Error::ProviderDisabled`] — that provider is disabled and
    ///   `persistence` does not read the cache. A query that reads the cache
    ///   opens anyway: it serves what is cached up to the first uncached
    ///   stretch, where its stream yields this error.
    #[expect(
        clippy::unused_async,
        reason = "an open is async across the API, as `session` is"
    )]
    pub async fn query(&self, request: QueryRequest) -> Result<Query> {
        let read = request.clone();
        let QueryRequest {
            instrument,
            kind,
            from,
            to,
            persistence,
        } = request;
        if from > to {
            return Err(Error::InvertedRange { from, to });
        }
        let provider = self.registered(instrument.provider())?.clone();
        self.admit(
            provider.as_ref(),
            &instrument,
            kind,
            Asked::Range,
            persistence,
            Door::Create,
            Caller::Operator,
        )?;
        let accounting = self.inner.accounting_for(&provider.id());
        let (cancel, cancelled) = cancellation();
        let (results_tx, results_rx) = mpsc::channel(default_buffer());
        let controller = Controller {
            inner: SessionInner {
                instrument,
                kind,
                persistence,
                adjustment: self.inner.adjustment,
            },
            provider,
            historical_cache: self.inner.historical_cache.clone(),
            consumer: Consumer::Query(QueryConsumer {
                results: results_tx,
                fetch_locks: self.inner.fetch_locks.clone(),
                fetch_slot: None,
            }),
            next_seq: 0,
            accounting,
        };
        let task = tokio::spawn(controller.run_historical(QueryIo::new(cancelled), from, to));
        Ok(Query::new(read, results_rx, task, cancel))
    }

    /// Create-or-share the authoritative session for a live `(instrument, kind)`
    /// pair and register one subscriber. The lock is held across probe-and-decide
    /// so two concurrent openers cannot both create; the share path adds a
    /// subscriber to the existing session, the create path starts a fresh
    /// provider connection.
    pub(crate) async fn authoritative(
        &self,
        instrument: Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
        caller: Caller,
    ) -> Result<Attached> {
        let key = (instrument.clone(), kind);
        // A session found in the slot can have torn down since: its creator
        // gave up, say, while another joiner still holds it there. Each
        // attempt that meets one clears it from the slot, so the next finds a
        // live session or creates one.
        for _ in 0..JOIN_ATTEMPTS {
            let existing = self
                .inner
                .live_sessions
                .lock()
                .expect("live-session registry mutex poisoned")
                .current(&key);
            if let Some(existing) = existing {
                match self.join_live(existing, scope, options, caller).await {
                    Err(Error::SessionClosed) => {}
                    joined => return joined,
                }
            }

            let provider = self.registered(instrument.provider())?.clone();
            self.admit(
                provider.as_ref(),
                &instrument,
                kind,
                Asked::Live(scope),
                options,
                Door::Create,
                caller,
            )?;

            // Another opener claimed the slot while this one waited for the
            // pair's turn: look again, and join it.
            let Some(turn) = self.live_turn(&key).await? else {
                continue;
            };
            match self
                .create_authoritative(provider, key.clone(), scope, options, caller, turn)
                .await
            {
                // The racing winner it joined had torn down; look again.
                Err(Error::SessionClosed) => {}
                created => return created,
            }
        }
        Err(Error::PairClosed { instrument, kind })
    }

    /// Take `key`'s turn at `provider`, waiting up to [`LIVE_TURN_LIMIT`] for
    /// the pair's previous session to finish tearing down: its unsubscribe
    /// there, then its tap-log flush. `None` if another opener claimed the
    /// pair's slot meanwhile: that session holds the turn now, and is the
    /// one to join.
    ///
    /// The turn is taken before the slot is claimed, so each opener waits on
    /// the previous session for itself and none waits on another opener's
    /// wait.
    async fn live_turn(
        &self,
        key: &(Instrument, EventKind),
    ) -> Result<Option<OwnedMutexGuard<()>>> {
        let deadline = tokio::time::Instant::now() + LIVE_TURN_LIMIT;
        loop {
            let claimed = self.inner.slot_claimed.notified();
            tokio::pin!(claimed);
            claimed.as_mut().enable();
            let occupied = self
                .inner
                .live_sessions
                .lock()
                .expect("live-session registry mutex poisoned")
                .occupied(key);
            if occupied {
                return Ok(None);
            }
            tokio::select! {
                turn = self.inner.live_turns.acquire(key) => return Ok(Some(turn)),
                () = &mut claimed => {}
                () = tokio::time::sleep_until(deadline) => {
                    return Err(Error::TeardownPending {
                        instrument: key.0.clone(),
                        kind: key.1,
                        waited: LIVE_TURN_LIMIT,
                    });
                }
            }
        }
    }

    /// Join the live `session` found in its pair's slot. Admission never
    /// answers `SessionClosed`; it comes from adding the subscriber alone,
    /// when the session tore down after it was found, or when its provider
    /// ended its subscription meanwhile: such a session serves only the
    /// referrers it has, and refuses the joiner. Either is taken out of the
    /// slot, if it still holds it, so the pair's next opener opens the pair
    /// afresh rather than find a session that can take no subscriber. A
    /// session whose open failed answers with that failure instead, which is
    /// not retried.
    async fn join_live(
        &self,
        session: Arc<AuthoritativeSession>,
        scope: LiveScope,
        options: PersistenceOptions,
        caller: Caller,
    ) -> Result<Attached> {
        let joined = self
            .join(Arc::clone(&session), scope, options, caller)
            .await;
        if matches!(joined, Err(Error::SessionClosed)) {
            session.leave_slot();
            if let Some(failure) = session.open_failure() {
                return Err(failure);
            }
        }
        joined
    }

    /// Admit `existing`'s pair for one more subscriber, then add it.
    async fn join(
        &self,
        existing: Arc<AuthoritativeSession>,
        scope: LiveScope,
        options: PersistenceOptions,
        caller: Caller,
    ) -> Result<Attached> {
        let provider = self.registered(existing.instrument.provider())?;
        self.admit(
            provider.as_ref(),
            &existing.instrument,
            existing.kind,
            Asked::Live(scope),
            options,
            Door::Join,
            caller,
        )?;
        let seeded = !matches!(scope, LiveScope::Live { seed: false, .. });
        let subscriber = existing.add_subscriber(seeded).await?;
        Ok(Attached::joined(existing, subscriber))
    }

    /// The one admission step for every open, live sessions and queries.
    ///
    /// # Errors
    ///
    /// In order:
    /// - [`Error::PersistenceRequired`] — always checked.
    /// - [`Error::BackfillTooOld`] — a client's backfill, created or joined.
    /// - [`Error::BackfillFromNotInPast`] — a created live backfill.
    /// - [`Error::UnsupportedEventKind`] — a created session or a query; a
    ///   join is not checked.
    /// - [`Error::ProviderDisabled`] — always, except a query whose options
    ///   read the cache.
    #[allow(
        clippy::too_many_arguments,
        reason = "admission reads every one of these inputs"
    )]
    fn admit(
        &self,
        provider: &dyn Provider,
        instrument: &Instrument,
        kind: EventKind,
        asked: Asked,
        options: PersistenceOptions,
        door: Door,
        caller: Caller,
    ) -> Result<()> {
        self.check_persistence(options)?;
        if caller == Caller::Client {
            self.check_client_backfill(asked)?;
        }
        if door == Door::Create {
            check_backfill_start(asked)?;
            if let Some(&surface) = asked
                .surfaces()
                .iter()
                .find(|s| !provider.supports(instrument, kind, **s))
            {
                return Err(Error::UnsupportedEventKind {
                    kind,
                    instrument: instrument.clone(),
                    surface,
                });
            }
        }
        let served_from_cache = asked == Asked::Range && options.read_cache;
        if !served_from_cache && !provider.enabled() {
            return Err(Error::ProviderDisabled {
                provider: provider.id(),
            });
        }
        Ok(())
    }

    /// Whether [`Self::authoritative`] would admit this live open, without
    /// waiting and without changing anything. It is admitted as a join when
    /// a session holds the pair's slot, and as a creation when none does.
    /// The answer is as of the call: the slot and the provider can change
    /// before the open.
    ///
    /// # Errors
    ///
    /// [`Error::UnknownProvider`] if no registered provider has the
    /// instrument's provider id; then as [`Self::admit`].
    ///
    /// # Panics
    ///
    /// Panics if the internal live-session registry mutex is poisoned.
    pub(crate) fn admit_live(
        &self,
        instrument: &Instrument,
        kind: EventKind,
        scope: LiveScope,
        options: PersistenceOptions,
        caller: Caller,
    ) -> Result<()> {
        let provider = self.registered(instrument.provider())?;
        let occupied = self
            .inner
            .live_sessions
            .lock()
            .expect("live-session registry mutex poisoned")
            .occupied(&(instrument.clone(), kind));
        let door = if occupied { Door::Join } else { Door::Create };
        self.admit(
            provider.as_ref(),
            instrument,
            kind,
            Asked::Live(scope),
            options,
            door,
            caller,
        )
    }

    /// The permits a backfill `caller` creates waits for; only a client's are
    /// limited.
    fn backfill_permits(&self, caller: Caller) -> Option<Arc<Semaphore>> {
        match caller {
            Caller::Client => self.inner.client_backfill_permits.clone(),
            Caller::Operator => None,
        }
    }

    /// Refuse a backfill older than the configured client limit.
    fn check_client_backfill(&self, asked: Asked) -> Result<()> {
        if let (Some(limit), Some(from)) = (self.inner.max_client_backfill, asked.backfill_from()) {
            let limit = i64::try_from(limit.as_nanos()).unwrap_or(i64::MAX);
            let oldest = Timestamp(wall_clock_ts().0.saturating_sub(limit));
            if from < oldest {
                return Err(Error::BackfillTooOld { from, oldest });
            }
        }
        Ok(())
    }

    fn check_persistence(&self, options: PersistenceOptions) -> Result<()> {
        check_persistence(
            options,
            self.inner.historical_cache.as_ref(),
            self.inner.tap_log.as_ref(),
        )
    }

    async fn create_authoritative(
        &self,
        provider: Arc<dyn Provider>,
        key: (Instrument, EventKind),
        scope: LiveScope,
        options: PersistenceOptions,
        caller: Caller,
        live_turn: OwnedMutexGuard<()>,
    ) -> Result<Attached> {
        let (instrument, kind) = key.clone();
        let accounting = self.inner.accounting_for(&provider.id());
        let (cmd_tx, cmd_rx) = mpsc::channel::<SessionCommand>(default_buffer());
        let (remove_tx, remove_rx) = mpsc::unbounded_channel::<SubscriberId>();
        let stats = Arc::new(LiveStats::new(wall_clock_ts()));
        let authoritative = Arc::new(AuthoritativeSession::new(
            instrument.clone(),
            kind,
            scope,
            options,
            cmd_tx,
            remove_tx,
            stats.clone(),
            self.inner.live_sessions.clone(),
        ));

        // Re-check under the lock and either defer to a racing winner or claim
        // the slot. Our `authoritative` has spawned nothing yet, so discarding
        // it on a lost race is free. The guard is dropped before any await.
        let winner = self
            .inner
            .live_sessions
            .lock()
            .expect("live-session registry mutex poisoned")
            .claim(&key, &authoritative);
        if let Some(winner) = winner {
            return self.join_live(winner, scope, options, caller).await;
        }
        // Openers still waiting for the pair's turn join this session.
        self.inner.slot_claimed.notify_waiters();

        // Pre-seed the opener as the first fan-out subscriber *before* spawning
        // the controller, so events emitted during a creation-time backfill (a
        // covered cache segment can stream immediately) are never lost to an
        // empty fan-out. Later referrers join via `AddSubscriber`.
        let first_id = authoritative.alloc_subscriber_id();
        let (first_tx, first_rx) = mpsc::channel::<MarketEvent>(default_buffer());
        let opening_state = stats.subscription_state();
        let (fanout, forgotten) = FanOut::opened(first_id, first_tx, &key, opening_state);

        // Start the provider connection and spawn the controller.
        let inner = SessionInner {
            instrument: instrument.clone(),
            kind,
            persistence: options,
            adjustment: self.inner.adjustment,
        };
        let (provider_tx, provider_rx) = mpsc::channel::<ProviderEvent>(default_buffer());
        let opening = PendingOpen::spawn(
            provider.clone(),
            provider_tx,
            key.clone(),
            scope,
            accounting.clone(),
            live_turn,
        );
        // A seeded session fires a non-gating "latest value" fetch concurrently
        // with the live connect. The result is injected as the first data event
        // (immediate UI feedback) unless a real live value wins the race, in
        // which case run_live discards it.
        let seed_rx = matches!(scope, LiveScope::Live { seed: true, .. })
            .then(|| Self::spawn_latest_seed(provider.clone(), instrument.clone(), kind));
        // A failed open leaves no controller and no substream behind, so the
        // provider's error is recorded on the provider here (`last_error`,
        // and the auth-rejection flag for `Error::Unauthenticated`);
        // otherwise a provider that never connects would have nothing to
        // report.
        let (live, backfill, live_turn) = match opening.outcome().await {
            Ok(opened) => opened,
            Err(failed) => {
                if let Some(failure) = failed.joiners_failure() {
                    authoritative.record_open_failure(failure);
                }
                let providers = matches!(failed, OpenFailed::Provider(_));
                let error = failed.into_error(&SubscriptionRef { instrument, kind });
                if providers {
                    accounting.record_open_failure(&error, wall_clock_ts());
                }
                return Err(error);
            }
        };
        let controller = Controller {
            inner,
            provider: provider.clone(),
            historical_cache: self.inner.historical_cache.clone(),
            consumer: Consumer::Referrers(Box::new(Referrers {
                fanout,
                tap_log: self.inner.tap_log.clone(),
                ring_capacity: self.inner.resume_buffer_events,
                stats,
                data_forwarded: false,
                backfill_permits: self.backfill_permits(caller),
                seed_pending: false,
                upstream: Some(Upstream {
                    live,
                    rx: provider_rx,
                    seed: seed_rx,
                    fetch: None,
                    tap_log: self.inner.tap_log.clone(),
                    session: Arc::downgrade(&authoritative),
                    turn: live_turn,
                }),
                provider_ended: Arc::new(Notify::new()),
            })),
            next_seq: 0,
            accounting: accounting.clone(),
        };
        tokio::spawn(controller.run_live(backfill, cmd_rx, remove_rx));

        Ok(Attached {
            guard: SubscriberGuard::new(authoritative.clone(), first_id),
            session: authoritative,
            rx: first_rx,
            forgotten,
            outcome: Subscribed::created(scope),
        })
    }

    /// Spawn the non-gating `Provider::latest` fetch for a seeded session
    /// and return the receiver half. Fires concurrently with the live connect;
    /// `run_live` injects the result as the first data event unless a real
    /// live value wins the race first. A fetch that fails, or does not
    /// answer within [`LIVE_TURN_LIMIT`], resolves empty.
    fn spawn_latest_seed(
        provider: Arc<dyn Provider>,
        instrument: Instrument,
        kind: EventKind,
    ) -> oneshot::Receiver<Option<ProviderData>> {
        let (seed_tx, seed_rx) = oneshot::channel();
        tokio::spawn(async move {
            let latest = tokio::time::timeout(LIVE_TURN_LIMIT, provider.latest(&instrument, kind));
            let seed = match latest.await {
                Ok(Ok(seed)) => seed,
                Ok(Err(e)) => {
                    tracing::debug!(
                        instrument = %instrument,
                        error = %e,
                        "latest() fetch failed; no live seed"
                    );
                    None
                }
                Err(_) => {
                    tracing::debug!(
                        instrument = %instrument,
                        "latest() fetch did not answer in time; no live seed"
                    );
                    None
                }
            };
            // Receiver may already be gone (fast teardown / live won the
            // race); a failed send is expected and ignored.
            let _ = seed_tx.send(seed);
        });
        seed_rx
    }

    /// Open a new multiplexing [`ClientSession`] with an empty subscription set.
    #[must_use]
    pub fn client_session(&self) -> ClientSession {
        let handle = spawn_client(self.clone(), self.inner.resume_buffer_events, None);
        ClientSession::new(handle)
    }

    /// The client-session registry, for [`spawn_client`] to register a new
    /// controller's [`ClientStats`] under.
    pub(crate) fn client_registry(&self) -> ClientSessionRegistry {
        self.inner.client_sessions.clone()
    }

    /// Assemble a consolidated, serializable [`SystemSnapshot`] of runtime state:
    /// provider accounting, the cache catalog, and live session state
    /// (authoritative + client sessions).
    ///
    /// **Sampled, not transactional.** Per-pair fields are read from `Relaxed`
    /// atomics; the registry mutex is held only long enough to clone handles and
    /// is **never** held across an `.await` (the `catalog()` call awaits first,
    /// before any registry lock). Fields may skew by nanoseconds across pairs —
    /// acceptable because determinism is per pair and the snapshot is
    /// diagnostic. See [`datamancer_core::SystemSnapshot`].
    ///
    /// # Errors
    ///
    /// Propagates an error from [`HistoricalCache::catalog`] when a cache is
    /// configured.
    ///
    /// # Panics
    ///
    /// Panics if a registry mutex is poisoned (a prior panic inside a
    /// registry-holding path).
    pub async fn snapshot(&self) -> Result<SystemSnapshot> {
        // The cache catalog is the only part that AWAITs (and the only
        // potentially-slow part — it may walk on-disk storage). Compute it here,
        // then assemble the synchronous live state around it.
        let cache = match &self.inner.historical_cache {
            Some(c) => CacheSnapshot::new(c.catalog().await?, None),
            None => CacheSnapshot::new(Vec::new(), None),
        };
        Ok(self.assemble_snapshot(cache))
    }

    /// Like [`Self::snapshot`] but **omits the cache catalog** (an empty
    /// `CacheSnapshot`), so it never performs the potentially-slow catalog walk.
    /// For the fast live/diagnostics refresh path that ticks on a tight cadence
    /// and needs only provider/session live state; the catalog is refreshed
    /// separately on a slower cadence via [`Self::snapshot`].
    #[must_use]
    pub fn snapshot_live(&self) -> SystemSnapshot {
        self.assemble_snapshot(CacheSnapshot::new(Vec::new(), None))
    }

    /// The app-facing [`HealthView`] reduction of [`Self::snapshot_live`] —
    /// in-process parity with the daemon facade's `health()`. Uses the default
    /// staleness threshold; embedders needing another threshold can call
    /// [`HealthView::from_snapshot`] on a snapshot themselves.
    #[must_use]
    pub fn health(&self) -> HealthView {
        let mut view =
            HealthView::from_snapshot(&self.snapshot_live(), HealthView::DEFAULT_QUIET_AFTER_NS);
        view.daemon.version = Some(env!("CARGO_PKG_VERSION").to_string());
        view
    }

    /// Enumerate the instruments each registered provider can serve, with the
    /// event kinds each instrument supports.
    ///
    /// Kinds are derived by probing [`Provider::supports`] over
    /// [`EventKind::enumerate`] once per [`Surface`] for every instrument
    /// returned by [`Provider::list_instruments`] — the kind space is finite and
    /// closed, so no provider-side enumeration surface is needed. Each row's
    /// instrument is built from the listing provider's id and the row's
    /// symbol, so a row always names the provider that listed it; a symbol
    /// [`Instrument::new`] refuses is skipped with a warning. The live and
    /// history lists are reported separately because they genuinely differ;
    /// there is no combined field. Pass `provider` to
    /// restrict the catalog (a full equities list is ~10k rows).
    ///
    /// Unfiltered (`provider: None`), the catalog covers only providers whose
    /// [`Provider::enabled`] is `true`: a parked provider is absent rather than
    /// failing the call. A named `provider` that is disabled is refused
    /// without being asked.
    ///
    /// Beside the rows, the catalog carries each asked provider's
    /// [`Provider::data_notes`] as one [`ProviderNotes`] table, omitted for a
    /// provider with nothing to disclose; look a row's note up with
    /// [`InstrumentCatalog::note`]. A table holds one note per asset class
    /// (or none), kind and surface: of notes a provider repeats for one, the
    /// first stands. Each row carries its entry's asset class as metadata.
    ///
    /// Freshness is pass-through: every call hits the provider's
    /// reference-data path live. Requests are startup/operator-time, not
    /// hot-path.
    ///
    /// # Errors
    ///
    /// - [`Error::UnknownProvider`] — `provider` names no registered provider.
    /// - [`Error::ProviderDisabled`] — `provider` names a disabled provider.
    /// - Any error surfaced by an asked provider's `list_instruments` call.
    pub async fn instrument_catalog(
        &self,
        provider: Option<&ProviderId>,
    ) -> Result<InstrumentCatalog> {
        let providers: Vec<&Arc<dyn Provider>> = match provider {
            Some(id) => {
                let named = self.registered(id)?;
                if !named.enabled() {
                    return Err(Error::ProviderDisabled {
                        provider: named.id(),
                    });
                }
                vec![named]
            }
            // Unfiltered: a parked provider is absent, never poisoning.
            None => self
                .inner
                .providers
                .iter()
                .filter(|p| p.enabled())
                .collect(),
        };
        let mut catalog = InstrumentCatalog::default();
        for p in providers {
            let mut notes = p.data_notes();
            // One note per asset class, kind and surface: the first stands.
            let mut keys = std::collections::HashSet::new();
            notes.retain(|n| keys.insert((n.asset_class, n.kind, n.surface)));
            if !notes.is_empty() {
                catalog.notes.push(ProviderNotes::new(p.id(), notes));
            }
            let id = p.id();
            for (symbol, metadata) in p.list_instruments().await? {
                let instrument = match Instrument::new(id.clone(), symbol.as_str()) {
                    Ok(instrument) => instrument,
                    Err(e) => {
                        tracing::warn!(provider = %id, symbol = ?symbol, error = %e,
                            "skipping a listing row whose symbol is refused");
                        continue;
                    }
                };
                let entry = InstrumentEntry::new(instrument, metadata);
                let live_kinds: Vec<EventKind> = EventKind::enumerate()
                    .filter(|kind| p.supports(&entry.instrument, *kind, Surface::Live))
                    .collect();
                let history_kinds: Vec<EventKind> = EventKind::enumerate()
                    .filter(|kind| p.supports(&entry.instrument, *kind, Surface::History))
                    .collect();
                catalog
                    .instruments
                    .push(InstrumentInfo::new(entry, live_kinds, history_kinds));
            }
        }
        Ok(catalog)
    }

    /// Enrich a specific set of instruments with on-demand capabilities, each
    /// asked of its own provider (the one its [`Instrument::provider`] names).
    ///
    /// Loops [`Provider::capabilities`] over `instruments`, returning one
    /// [`InstrumentEntry`] per input, built from the asked instrument and the
    /// provider's metadata (input order preserved; no asset class and
    /// `capabilities: None` where the provider reported nothing). This is the
    /// expensive path for providers without a bulk reference-data surface —
    /// the caller chooses the subset, the provider paces itself. A disabled
    /// provider (its [`Provider::enabled`] is `false`) is never asked.
    ///
    /// This op is **fail-fast**: every instrument's provider is resolved and
    /// checked before any lookup, so an unknown provider anywhere in the
    /// request fails it, and otherwise a disabled provider anywhere fails it,
    /// both without asking any provider; otherwise the first capability
    /// lookup to fail, in input order, aborts the whole batch and is returned
    /// as [`Error::InstrumentLookup`], naming the instrument, with the
    /// provider's error as its source. Callers wanting per-symbol resilience
    /// should request symbols individually.
    ///
    /// # Errors
    ///
    /// - [`Error::UnknownProvider`] — an instrument names no registered
    ///   provider (the first such instrument's provider is named).
    /// - [`Error::ProviderDisabled`] — every provider is registered and an
    ///   instrument's provider is disabled (the first such instrument's
    ///   provider is named).
    /// - [`Error::InstrumentLookup`] — a provider's `capabilities` call
    ///   failed for the instrument it names; its source is the provider's
    ///   error.
    pub async fn instrument_capabilities(
        &self,
        instruments: &[Instrument],
    ) -> Result<Vec<InstrumentEntry>> {
        let providers = instruments
            .iter()
            .map(|instrument| self.registered(instrument.provider()))
            .collect::<Result<Vec<_>>>()?;
        if let Some(parked) = providers.iter().find(|p| !p.enabled()) {
            return Err(Error::ProviderDisabled {
                provider: parked.id(),
            });
        }
        let mut out = Vec::with_capacity(instruments.len());
        for (instrument, p) in instruments.iter().zip(providers) {
            let metadata = p
                .capabilities(instrument)
                .await
                .map_err(|source| Error::InstrumentLookup {
                    instrument: instrument.clone(),
                    source: Box::new(source),
                })?
                .unwrap_or_default();
            out.push(InstrumentEntry::new(instrument.clone(), metadata));
        }
        Ok(out)
    }

    /// Assemble the synchronous snapshot parts (provider accounting + live
    /// session state) around an already-computed cache catalog. No awaits; the
    /// registry locks are released before returning and never held across one.
    fn assemble_snapshot(&self, cache: CacheSnapshot) -> SystemSnapshot {
        let captured_at = wall_clock_ts();

        // Authoritative sessions first (step 3 below): take the registry's
        // lock only to upgrade its `Weak`s, both listings at once, and drop it
        // before reading atomics (and never hold it across an await), or
        // before a sampled session can drop (its drop takes the same lock).
        let listed = self
            .inner
            .live_sessions
            .lock()
            .expect("live-session registry mutex poisoned")
            .sample();
        let sessions: Vec<_> = listed
            .iter()
            .map(|auth| {
                // True subscriber count from the fan-out, not the `Arc` strong
                // count (which over-counts: one referrer holds several strong
                // `Arc<AuthoritativeSession>`).
                let refcount = u32::try_from(auth.stats.subscriber_count()).unwrap_or(u32::MAX);
                auth.stats
                    .snapshot(auth.instrument.clone(), auth.kind, refcount)
            })
            .collect();
        drop(listed);

        // 1. Provider accounting, folding in the optional metrics hook.
        let providers = self
            .inner
            .provider_accounting
            .iter()
            .map(|(id, acc)| {
                let provider = self.registered(id).ok();
                let metrics = provider.and_then(|p| p.metrics());
                let (bytes, rate_limit_hits) = metrics.map_or((None, None), |m| {
                    (Some(m.bytes()), Some(m.rate_limit_hits()))
                });
                let enabled = provider.is_none_or(|p| p.enabled());
                // This provider's requested substreams, its listed entries
                // that have not ended: their count is `active_subscriptions`,
                // and their connection phases decide the provider's connection
                // state — derived, so it can never disagree with the streams
                // reported beside it.
                let own: Vec<_> = sessions
                    .iter()
                    .filter(|entry| {
                        entry.state != SubscriptionState::Ended && entry.instrument.provider() == id
                    })
                    .collect();
                let active = own.len();
                let read = acc.errors_and_surfaces();
                let connection_state = acc.connection_state(
                    own.iter().map(|entry| entry.connection),
                    provider.map_or(CredentialStanding::Untracked, |p| p.credential_standing()),
                );
                ProviderSnapshot::new(
                    id.clone(),
                    connection_state,
                    acc.history_fetches(),
                    acc.history_fetch_coalesced(),
                    acc.live_starts(),
                    acc.subscribes(),
                    acc.unsubscribes(),
                    acc.reconnects(),
                    acc.messages(),
                    acc.gaps_emitted(),
                    read.last_error,
                )
                .with_bytes(bytes)
                .with_rate_limit_hits(rate_limit_hits)
                .with_enabled(enabled)
                .with_active_subscriptions(u32::try_from(active).unwrap_or(u32::MAX))
                .with_surfaces(read.surfaces)
                .with_notices(read.notices)
            })
            .collect();

        // 2. Cache catalog is supplied by the caller (already computed, or empty
        // for `snapshot_live`).

        // 3. Authoritative sessions, the entries read above.
        let authoritative_sessions = sessions;

        // 4. Client sessions: same clone-then-release discipline.
        let client_handles: Vec<_> = {
            let map = self
                .inner
                .client_sessions
                .lock()
                .expect("client-session registry mutex poisoned");
            map.values().filter_map(std::sync::Weak::upgrade).collect()
        };
        let client_sessions = client_handles
            .into_iter()
            .map(|stats| {
                ClientSessionSnapshot::new(
                    stats.id(),
                    stats.subscription_refs(),
                    stats.resume_buffer_snapshot(),
                )
            })
            .collect();

        SystemSnapshot::new(
            captured_at,
            providers,
            cache,
            authoritative_sessions,
            client_sessions,
        )
    }

    /// Look up a registered provider by id.
    ///
    /// # Errors
    ///
    /// Returns `Error::UnknownProvider` if no provider with that id is
    /// registered.
    pub fn provider(&self, id: &ProviderId) -> Result<&dyn Provider> {
        self.registered(id).map(AsRef::as_ref)
    }

    /// The registered provider with id `id`.
    ///
    /// [`Error::UnknownProvider`] when no registered provider has that id.
    fn registered(&self, id: &ProviderId) -> Result<&Arc<dyn Provider>> {
        self.inner
            .providers
            .iter()
            .find(|p| p.id() == *id)
            .ok_or_else(|| Error::UnknownProvider(id.clone()))
    }
}

// ---------------------------------------------------------------------------
// Builder
// ---------------------------------------------------------------------------

#[derive(Default)]
pub struct DatamancerBuilder {
    providers: Vec<Arc<dyn Provider>>,
    tap_log: Option<Arc<dyn TapLog>>,
    historical_cache: Option<Arc<dyn HistoricalCache>>,
    resume_buffer_events: Option<usize>,
    max_client_backfill: Option<Duration>,
    max_concurrent_client_backfills: Option<std::num::NonZeroUsize>,
    /// Corporate-action adjustment mode. `Adjustment`'s `Default` is `All`, so
    /// `DatamancerBuilder::default()` already yields fully-adjusted bars; call
    /// [`adjustment`](Self::adjustment) to override.
    adjustment: Adjustment,
}

impl DatamancerBuilder {
    /// Register a provider. Provider ids must be unique within a Datamancer
    /// instance; conflicts surface from [`build`](Self::build).
    #[must_use]
    pub fn provider(mut self, p: Box<dyn Provider>) -> Self {
        self.providers.push(Arc::from(p));
        self
    }

    /// Register a provider held behind an `Arc`. Useful when the caller keeps
    /// a reference for direct API calls outside of a session.
    #[must_use]
    pub fn provider_arc(mut self, p: Arc<dyn Provider>) -> Self {
        self.providers.push(p);
        self
    }

    /// Attach a tap log; live events from sessions configured to record will
    /// be appended.
    #[must_use]
    pub fn tap_log(mut self, log: Box<dyn TapLog>) -> Self {
        self.tap_log = Some(Arc::from(log));
        self
    }

    /// Register a tap log held behind an `Arc`. Useful when the caller keeps a
    /// reference to replay the captured stream after the session ends.
    #[must_use]
    pub fn tap_log_arc(mut self, log: Arc<dyn TapLog>) -> Self {
        self.tap_log = Some(log);
        self
    }

    /// Attach a historical cache. Queries and backfills with
    /// [`PersistenceOptions::write_cache`] enabled (e.g.
    /// [`PersistenceOptions::cached`]) store what they fetch in it, after
    /// delivering it to the consumer.
    #[must_use]
    pub fn historical_cache(mut self, cache: Box<dyn HistoricalCache>) -> Self {
        self.historical_cache = Some(Arc::from(cache));
        self
    }

    /// Same as [`historical_cache`](Self::historical_cache) but accepts an
    /// already-shared `Arc`.
    #[must_use]
    pub fn historical_cache_arc(mut self, cache: Arc<dyn HistoricalCache>) -> Self {
        self.historical_cache = Some(cache);
        self
    }

    /// Bound (in events) for a live session's detached resume buffer and the
    /// stitched backfill's pending-live buffer. Overflow evicts the oldest
    /// events and reports them as one in-band `ControlKind::Gap` on the next
    /// attach. Defaults to 65 536.
    #[must_use]
    pub fn resume_buffer_events(mut self, events: usize) -> Self {
        self.resume_buffer_events = Some(events);
        self
    }

    /// Limit how far back a [`ClientSession`] subscribe may start a backfill.
    /// Unlimited by default; a [`Session`] is not limited. A zero `limit`
    /// refuses every client backfill.
    #[must_use]
    pub fn max_client_backfill(mut self, limit: Duration) -> Self {
        self.max_client_backfill = Some(limit);
        self
    }

    /// Limit how many [`ClientSession`] backfills fetch history at once.
    /// Unlimited by default; a [`Session`] is not limited. A backfill past the
    /// limit waits for one to finish its history, and so does one the cache
    /// could serve whole. Meanwhile its live arrivals fill the resume buffer,
    /// and an overflow is a `Gap`. A subscribe that joins an existing session
    /// does not count.
    ///
    /// A `limit` above
    /// [`Semaphore::MAX_PERMITS`](tokio::sync::Semaphore::MAX_PERMITS) is
    /// taken as that maximum.
    #[must_use]
    pub fn max_concurrent_client_backfills(mut self, limit: std::num::NonZeroUsize) -> Self {
        self.max_concurrent_client_backfills = Some(limit);
        self
    }

    /// Set the corporate-action adjustment mode applied to historical bar
    /// fetches and used to segregate the cache. Defaults to [`Adjustment::All`]
    /// (split + dividend + spin-off). The mode is stamped into both the
    /// provider request and the cache key from this single source of truth.
    #[must_use]
    pub fn adjustment(mut self, adjustment: Adjustment) -> Self {
        self.adjustment = adjustment;
        self
    }

    /// Finalize the builder.
    ///
    /// # Errors
    ///
    /// Returns `Error::Config` if two registered providers share an id.
    pub fn build(self) -> Result<Datamancer> {
        let ids: Vec<ProviderId> = self.providers.iter().map(|p| p.id()).collect();
        let mut sorted: Vec<&ProviderId> = ids.iter().collect();
        sorted.sort_unstable();
        for window in sorted.windows(2) {
            if let [a, b] = window
                && a == b
            {
                return Err(Error::Config(format!("duplicate provider id: {a}")));
            }
        }
        let provider_accounting = ids
            .into_iter()
            .map(|id| (id, Arc::new(ProviderAccounting::default())))
            .collect();
        Ok(Datamancer {
            inner: Arc::new(DatamancerInner {
                providers: self.providers,
                tap_log: self.tap_log,
                historical_cache: self.historical_cache,
                live_sessions: Arc::default(),
                max_client_backfill: self.max_client_backfill,
                client_backfill_permits: self
                    .max_concurrent_client_backfills
                    .map(|limit| Arc::new(Semaphore::new(limit.get().min(Semaphore::MAX_PERMITS)))),
                resume_buffer_events: self
                    .resume_buffer_events
                    .unwrap_or(DEFAULT_RESUME_BUFFER_EVENTS),
                adjustment: self.adjustment,
                fetch_locks: FetchLocks::default(),
                live_turns: KeyedLocks::default(),
                slot_claimed: tokio::sync::Notify::new(),
                provider_accounting,
                client_sessions: Arc::new(std::sync::Mutex::new(HashMap::new())),
            }),
        })
    }
}

// ---------------------------------------------------------------------------
// Session handle
// ---------------------------------------------------------------------------

/// A handle to a live subscription for one `(instrument, kind)` pair.
/// Single-owner; not `Clone`.
///
/// It is a one-subscription **referrer** onto the pair's shared authoritative
/// session: dropping the handle releases the referrer, and the authoritative
/// session tears down when its last referrer leaves.
pub struct Session {
    handle: ClientHandle,
    /// Source of truth for `scope`/`persistence`, shared across every referrer.
    /// The getters read from here so a second opener never reports its own
    /// (unapplied) requested values.
    authoritative: Arc<AuthoritativeSession>,
    outcome: Subscribed,
}

/// What a controller serves, and how.
struct SessionInner {
    instrument: Instrument,
    kind: EventKind,
    persistence: PersistenceOptions,
    /// Corporate-action adjustment mode, copied from
    /// `DatamancerInner.adjustment`. Stamped into every `HistoryRequest` and
    /// `CacheKey` the controller builds.
    adjustment: Adjustment,
}

impl Session {
    /// Take the event stream.
    ///
    /// Multi-shot: the first call attaches a stream; after the consumer drops
    /// it, a later call re-attaches. Events arriving while detached are
    /// buffered (bounded — see
    /// [`DatamancerBuilder::resume_buffer_events`]); on re-attach the
    /// stream is told what it is owed, then the buffered events flow, then
    /// live continues. Events still sitting undelivered in a dropped
    /// stream's channel are lost (bounded by the channel buffer), so the
    /// next stream opens like a new joiner. What it is told, in what order, and
    /// what a retake repeats is set by the
    /// [resume contract](crate::resume).
    ///
    /// # Errors
    ///
    /// - [`Error::EventsAlreadyTaken`] — a previous stream is still
    ///   outstanding and open.
    /// - [`Error::SessionClosed`] — the controller has shut down.
    pub async fn take_events(&self) -> Result<EventStream> {
        self.handle.take_events().await
    }

    /// Replace the persistence options at runtime. Affects future writes;
    /// an in-flight backfill keeps the plan it started with.
    ///
    /// The tap-log tee is a property of the shared authoritative session, so
    /// this updates it for every referrer.
    ///
    /// # Errors
    ///
    /// Returns `Error::PersistenceRequired` if the new options require a cache
    /// that is not configured; `Error::SessionClosed` if the controller has
    /// shut down.
    ///
    /// # Panics
    ///
    /// Panics if the persistence mutex is poisoned (a prior panic inside a
    /// persistence-holding code path).
    pub async fn set_persistence(&self, options: PersistenceOptions) -> Result<()> {
        self.authoritative.set_persistence(options).await
    }

    /// Returns the current persistence options for this session.
    ///
    /// # Panics
    ///
    /// Panics if the persistence mutex is poisoned (indicates a prior panic
    /// inside a persistence-holding code path).
    #[must_use]
    pub fn persistence(&self) -> PersistenceOptions {
        self.authoritative.persistence()
    }

    /// Explicit termination. Dropping the handle ends the session too.
    ///
    /// # Errors
    ///
    /// Currently infallible; the `Result` shape is reserved for future
    /// flush-error reporting from persistence sinks.
    pub async fn close(self) -> Result<()> {
        self.handle.close().await
    }

    #[must_use]
    pub fn instrument(&self) -> &Instrument {
        &self.authoritative.instrument
    }

    #[must_use]
    pub fn kind(&self) -> EventKind {
        self.authoritative.kind
    }

    /// The scope the pair's shared session was opened with. For a session that
    /// joined one already open, that is its creator's scope, not the scope
    /// this open asked for.
    #[must_use]
    pub fn scope(&self) -> LiveScope {
        self.authoritative.scope
    }

    /// What opening this session reported: whether it created the pair's
    /// subscription or joined one. It is the open's report, frozen at the
    /// open: [`Subscribed::Joined`]'s `seed_pending` and `backfill_in_flight`
    /// say how things stood when the session opened, not now.
    ///
    /// The scope it carries is the one [`scope`](Self::scope) returns.
    #[must_use]
    pub fn subscribed(&self) -> Subscribed {
        self.outcome
    }
}

/// The session's output stream. Drop it to stop emission; re-take from the
/// owning [`Session`] if you want events again.
///
/// `seq` is **not** stamped here. The authoritative controller stamps each
/// data event once at the source, in canonical delivery order, before it
/// reaches the sink; this stream is a pass-through.
pub struct EventStream {
    rx: mpsc::Receiver<MarketEvent>,
}

impl EventStream {
    pub(crate) fn new(rx: mpsc::Receiver<MarketEvent>) -> Self {
        Self { rx }
    }
}

impl Stream for EventStream {
    type Item = MarketEvent;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

pub(crate) enum SessionCommand {
    SetPersistence(PersistenceOptions, oneshot::Sender<Result<()>>),
    /// Register a fan-out subscriber on a live authoritative session. The
    /// controller inserts `sender` into the fan-out (sending it the
    /// subscription's current state) and acks; once the provider has ended
    /// the subscription it drops `ack` unanswered instead.
    AddSubscriber {
        id: SubscriberId,
        sender: mpsc::Sender<MarketEvent>,
        /// The subscriber asked for the seed.
        seeded: bool,
        /// Answers what is in flight at the join.
        ack: oneshot::Sender<JoinState>,
    },
}

/// What is in flight on a session when a subscriber joins it.
pub(crate) struct JoinState {
    /// The joiner's forgotten-state count ([`FanOut::add`]); a fresh one,
    /// never counted into, when it was not added.
    pub(crate) forgotten: Arc<AtomicU64>,
    /// A backfill is running.
    pub(crate) backfill_in_flight: bool,
    /// The latest-value seed has not settled.
    pub(crate) seed_pending: bool,
}

// ---------------------------------------------------------------------------
// Controller
// ---------------------------------------------------------------------------

pub(crate) fn default_buffer() -> usize {
    1024
}

/// The longest wait for a pair's previous live session to tear down, and for
/// the provider's latest value to seed a new one. It bounds two waits behind
/// an open that creates a pair's live session
/// ([`ClientSession::subscribe`](crate::ClientSession::subscribe), or
/// [`Datamancer::session`]):
///
/// - the open's wait for the pair's previous session to finish tearing down
///   (its provider unsubscribe, then its tap-log flush), after which the open
///   fails with [`Error::TeardownPending`];
/// - the wait for the provider to answer for its latest value
///   ([`Provider::latest`]), which is fetched alongside the open, after which
///   the session goes on without a seed.
///
/// It does not bound the provider's own subscribe.
pub const LIVE_TURN_LIMIT: Duration = Duration::from_secs(30);

/// How many times an opener looks again after meeting a session that tore
/// down under it, before it reports the pair's session as closed.
const JOIN_ATTEMPTS: usize = 8;

/// Default bound for each client's resume buffer and the backfill
/// pending-live buffer, in events.
const DEFAULT_RESUME_BUFFER_EVENTS: usize = 65_536;

/// How a delivered event reached the controller. Only stats and accounting
/// read it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Arrival {
    /// From the provider's live stream.
    Live,
    /// Replayed history, from the cache or a fetch, ahead of the live tail. It
    /// records its `seq` position and any control, a `Gap` included, but no
    /// timestamps, so a stream's latency and last-event times stay live ones.
    Replay,
    /// The pure-live latest-value seed, a `Provider::latest` snapshot. It
    /// records its `seq` position but no timestamps (so no latency, and the
    /// stream reads idle until its first live event) and no live `messages`.
    Seed,
}

/// The path by which data reached the session, named when
/// [`SessionInner::admits`] drops it.
#[derive(Clone, Copy)]
enum DataPath {
    /// The provider's live stream.
    Live,
    /// The latest-value seed.
    Seed,
    /// A history fetch.
    History,
    /// A cache replay.
    Cache,
}

impl DataPath {
    fn as_str(self) -> &'static str {
        match self {
            Self::Live => "live",
            Self::Seed => "seed",
            Self::History => "history",
            Self::Cache => "cache",
        }
    }
}

/// Who a [`Controller`] delivers to.
enum Consumer {
    /// The one reader of a [`Query`].
    Query(QueryConsumer),
    /// Every referrer of an authoritative live session.
    Referrers(Box<Referrers>),
}

impl Consumer {
    fn expect_query(&mut self) -> &mut QueryConsumer {
        match self {
            Self::Query(query) => query,
            Self::Referrers(_) => unreachable!("a live session reads no bounded range"),
        }
    }

    fn expect_live(&mut self) -> &mut Referrers {
        match self {
            Self::Referrers(live) => live,
            Self::Query(_) => unreachable!("a query has no live stream"),
        }
    }
}

/// A [`Query`]'s reader, through its bounded channel.
struct QueryConsumer {
    results: mpsc::Sender<MarketEvent>,
    /// Where identical queries take their turns.
    fetch_locks: FetchLocks,
    /// The query's turn among identical ones, while it holds it.
    fetch_slot: Option<OwnedMutexGuard<()>>,
}

impl QueryConsumer {
    /// Send `ev`, waiting for room as long as it takes. A wait that reaches
    /// [`STALL_LIMIT`](datamancer_core::STALL_LIMIT) lets the fetch slot go,
    /// and the query, of `instrument`, runs on without it. Only that wait
    /// takes a timer. An event whose query was dropped goes nowhere.
    ///
    /// An identical query can then fetch and store the same range as this one,
    /// as a `refresh()` query always can: a store replaces what it claims, so
    /// the cache holds one copy whichever comes last.
    async fn send(&mut self, instrument: &Instrument, mut ev: MarketEvent) {
        if self.fetch_slot.is_some() {
            ev = match self.results.try_send(ev) {
                Err(TrySendError::Full(unsent)) => unsent,
                Ok(()) | Err(TrySendError::Closed(_)) => return,
            };
            let limit = datamancer_core::STALL_LIMIT;
            match self.results.send_timeout(ev, limit).await {
                Err(SendTimeoutError::Timeout(unsent)) => ev = unsent,
                Ok(()) | Err(SendTimeoutError::Closed(_)) => return,
            }
            self.fetch_slot = None;
            tracing::debug!(
                %instrument,
                "query left unread; identical queries stop waiting for it"
            );
        }
        let _ = self.results.send(ev).await;
    }
}

/// A live session's referrers, each reached through its own bounded channel,
/// and the state of the session they share.
struct Referrers {
    fanout: FanOut,
    /// The configured tap log, kept for shutdown and validation; the tee
    /// reads [`Upstream`]'s copy.
    tap_log: Option<Arc<dyn TapLog>>,
    /// Capacity of a backfill's [`SeamRing`] (from the builder knob).
    ring_capacity: usize,
    /// Per-pair live stats (lock-free atomics) read by the Phase 3 diagnostics
    /// plane. Updated on the fan-out path only.
    stats: Arc<LiveStats>,
    /// True once any data event (Trade/Quote/Bar) has been delivered on this
    /// authoritative session. Gates the pure-live "latest value" seed: once a
    /// real live value has been delivered, a late-arriving seed is discarded.
    data_forwarded: bool,
    /// The permits a backfill waits for before it fetches history; `None` for
    /// no wait.
    backfill_permits: Option<Arc<Semaphore>>,
    /// The seed has neither been delivered, resolved empty, nor been beaten
    /// by a data event. An unseeded subscriber added meanwhile starts after
    /// the seed's slot.
    seed_pending: bool,
    /// The session's side at its provider, until the provider ends the
    /// subscription or the controller ends.
    upstream: Option<Upstream>,
    /// Woken once the provider's end has released the provider side, for a
    /// wait the end gives up.
    provider_ended: Arc<Notify>,
}

/// The task behind an authoritative live session, or behind a [`Query`].
struct Controller {
    inner: SessionInner,
    provider: Arc<dyn Provider>,
    historical_cache: Option<Arc<dyn HistoricalCache>>,
    consumer: Consumer,
    /// Single-writer `seq` counter. The controller is the only task that
    /// stamps, so a plain `u64` (no atomic, no sharing) structurally encodes
    /// "stamped once at the source." Initialized to `0` at construction;
    /// [`Controller::stamp`] reads and increments it for data only. Evicted
    /// data consumes its slot, so a resume-buffer overflow is a real `seq`
    /// hole reported as `ControlKind::Gap`.
    next_seq: u64,
    /// Per-provider call/throughput accounting for the diagnostics snapshot.
    /// Shared (cloned `Arc`) with `DatamancerInner` and every other controller
    /// for the same provider.
    accounting: Arc<ProviderAccounting>,
}

/// A live session's side at its provider: the subscription, the provider's
/// channel, the latest-value seed and the backfill's history fetch still in
/// flight, the tap log the live tail is teed to, the session's place in its
/// pair's slot, and the pair's turn, held until the subscription's
/// unsubscribe there has returned and the tap log is flushed.
struct Upstream {
    live: Box<dyn LiveSubscription>,
    rx: mpsc::Receiver<ProviderEvent>,
    seed: Option<oneshot::Receiver<Option<ProviderData>>>,
    fetch: Option<AbortHandle>,
    tap_log: Option<Arc<dyn TapLog>>,
    session: Weak<AuthoritativeSession>,
    turn: OwnedMutexGuard<()>,
}

impl Controller {
    /// Drain the backfill `pending` ring at the seam. Its events were buffered
    /// [`Unnumbered`] (the live loop does a raw push) so their `seq` is
    /// deferred to here — stamping at the seam places the live arrivals *after*
    /// all backfill segments in canonical order and preserves monotonicity.
    /// Drain the ring, each event through `forward` (which stamps **then** tees
    /// **then** delivers), so the tap log records the seam-assigned `seq`
    /// verbatim. An event the ring evicted is never teed: it is not delivered
    /// either, and is reported as a `Gap`.
    ///
    /// Paced like the history before it. Live arrivals join the ring's back
    /// as it drains. Losing a whole ring in the flush means a consumer
    /// is slower than the feed: [`Self::serving_backfill`] stops it pacing, so the flush
    /// ends.
    ///
    /// What the ring owes goes first: a `Gap` for its loss and the state it
    /// owes, the state first when the loss was raised after it
    /// ([`SeamRing::pop`]), then what it holds, each state where it
    /// arrived, so data goes out under the state it arrived under. A state
    /// equal to the one already sent is not sent again. The `Gap` takes no
    /// slot; the lost data's slots stay empty. A provider control the ring
    /// evicted has no span to report.
    ///
    /// `None` when the session closed meanwhile.
    async fn flush_backfill_pending(&mut self, io: &mut BackfillIo<'_>) -> Option<()> {
        io.pending.begin_flush();
        while !io.pending.is_drained() {
            self.pace_backfill(io).await?;
            self.serving_backfill(io, std::future::ready(())).await?;
            match io.pending.pop() {
                Some(SeamPopped::Loss { span, lost }) => {
                    self.emit_gap_of(span).await;
                    self.skip_slots(u64::try_from(lost).unwrap_or(u64::MAX));
                }
                Some(SeamPopped::Event(ev)) if !self.already_told(&ev) => self.forward(ev).await,
                _ => {}
            }
        }
        Some(())
    }

    /// Whether `ev` is a state equal to the one the subscription's
    /// subscribers were last sent: a state is sent on change only, and one
    /// that went and came back while the seam held it is no change.
    fn already_told(&mut self, ev: &Unnumbered) -> bool {
        ev.held_state()
            .is_some_and(|state| self.consumer.expect_live().fanout.current_state() == Some(state))
    }

    /// Run a query over `[from, to)`: deliver its events to its reader, and
    /// return how it ended, which the [`Query`] yields after them: `Ok` once
    /// the whole range was delivered, or the failure that stopped it. An empty
    /// range asks nothing of the cache or the provider.
    async fn run_historical(
        mut self,
        mut io: QueryIo,
        from: Timestamp,
        to: Timestamp,
    ) -> Result<()> {
        if from == to {
            return Ok(());
        }
        let options = self.inner.persistence;
        let replayed = match self.historical_cache.clone() {
            Some(cache) if options.uses_cache() => {
                self.run_historical_cached(&mut io, &cache, from, to, options)
                    .await
            }
            _ => {
                let whole = vec![Segment::Gap { from, to }];
                self.stream_segments(whole, options, &mut Reader::Query(&mut io))
                    .await
            }
        };
        replayed.or_else(Stop::into_result)
    }

    /// Forward an in-band `Gap` of `span`, `None` when it is not known. It is
    /// raised now, as a data event's `rx_ts` is, and its span alone carries
    /// source time. Goes through `forward()` like every control, and takes no
    /// `seq`.
    async fn emit_gap_of(&mut self, span: Option<GapSpan>) {
        self.forward(Unnumbered::control(
            wall_clock_ts(),
            ControlKind::Gap {
                subscription: self.inner.subscription(),
                span,
            },
        ))
        .await;
    }

    /// Record a failed provider fetch (missing credentials, an auth
    /// rejection, a mid-stream transport fault) as the provider's error on
    /// its history surface: its last error and a notice, at the time its
    /// failing outcome was recorded. A live backfill's `Gap` tells the consumer
    /// what the fetch did not confirm, and the error itself, the provider's and
    /// not the subscription's, rides no live stream; a query's stream yields
    /// it. A fetch skipped because the provider is disabled was no attempt, and
    /// records nothing.
    fn note_fetch_error(&self, failure: &FetchFailure) {
        if let FetchFailure::Error { error, at } = failure {
            self.accounting
                .record_error(Surface::History, *at, &provider_error_message(error));
        }
    }

    /// Await `work` while serving the reader, unless the query is dropped or
    /// the session closes first.
    async fn serving<T>(
        &mut self,
        reader: &mut Reader<'_, '_>,
        work: impl Future<Output = T>,
    ) -> Result<T, Stop> {
        match reader {
            Reader::Query(io) => io.serving(work).await,
            Reader::Backfill(io) => self.serving_backfill(io, work).await.ok_or(Stop::Cancelled),
        }
    }

    /// Await `work` while taking commands, removals and live arrivals. `None`
    /// when the session closed, which the removals alone tell: the command
    /// channel closes with them, and its close ends nothing.
    async fn serving_backfill<T>(
        &mut self,
        io: &mut BackfillIo<'_>,
        work: impl Future<Output = T>,
    ) -> Option<T> {
        tokio::pin!(work);
        loop {
            let live = self.consumer.expect_live();
            tokio::select! {
                out = &mut work => return Some(out),
                Some(cmd) = io.commands.recv() => {
                    live.handle_command(cmd, &mut self.inner, self.historical_cache.as_ref());
                }
                removed = io.removals.recv() => {
                    if live.backfill_removal_triggers_teardown(removed) {
                        self.shutdown().await;
                        return None;
                    }
                }
                ev = recv_live(&mut live.upstream) => {
                    let arrived = live.take_in(ev, &self.inner, &self.accounting);
                    let evicted = arrived.fold(false, |evicted, ev| {
                        io.pending.push(ev) | evicted
                    });
                    if evicted && io.pending.flush_outrun() {
                        live.fanout.stop_pacing_full();
                    }
                    live.release_if_ended(&self.inner, &self.accounting).await;
                }
            }
        }
    }

    /// Store a fetched batch while serving. When that is stopped, the store
    /// still runs to its end, on its own task.
    async fn store_batch(
        &mut self,
        reader: &mut Reader<'_, '_>,
        key: CacheKey,
        batch: Vec<ProviderData>,
    ) -> Result<(), Stop> {
        let Some(cache) = self.historical_cache.clone() else {
            return Ok(());
        };
        let batch = cache_records(batch);
        let mut store = tokio::spawn(async move { cache.store(&key, &batch).await });
        let stored = match self.serving(reader, &mut store).await {
            Ok(stored) => stored,
            Err(stop) => {
                let instrument = self.inner.instrument.clone();
                tokio::spawn(async move { log_store_failure(&instrument, store.await) });
                return Err(stop);
            }
        };
        log_store_failure(&self.inner.instrument, stored);
        Ok(())
    }

    /// Join a drained fetch while serving, and record how it concluded on the
    /// history surface, where a fetch stopped by the provider's end of the
    /// subscription, or a query's cancelled with its runtime, records nothing.
    async fn conclude_fetch(
        &mut self,
        reader: &mut Reader<'_, '_>,
        mut fetch: JoinHandle<Result<()>>,
    ) -> Result<FetchConclusion, Stop> {
        let joined = match self.serving(reader, &mut fetch).await {
            Ok(joined) => joined,
            Err(stop) => {
                fetch.abort();
                return Err(stop);
            }
        };
        if let Err(cancelled) = &joined
            && cancelled.is_cancelled()
        {
            match reader {
                // A query that stops its own fetch does not join it, so the
                // runtime they both run on is shutting down.
                Reader::Query(io) => {
                    return Err(io.fail(Error::QueryInterrupted {
                        message: cancelled.to_string(),
                        cause: Interruption::Cancelled,
                    }));
                }
                Reader::Backfill(io) => {
                    if self.consumer.expect_live().stats.subscription_ended() {
                        return Ok(FetchConclusion::Ended { edge: io.edge });
                    }
                }
            }
        }
        Ok(record_fetch(&self.accounting, &self.provider.id(), joined))
    }

    /// Hold a replay until its reader has room, serving meanwhile. A query's
    /// delivery waits for its own room.
    async fn pace(&mut self, reader: &mut Reader<'_, '_>) -> Result<(), Stop> {
        match reader {
            Reader::Query(_) => Ok(()),
            Reader::Backfill(io) => self.pace_backfill(io).await.ok_or(Stop::Cancelled),
        }
    }

    /// Hold a backfill until every pacing referrer has room, serving
    /// meanwhile. `None` when the session closed.
    async fn pace_backfill(&mut self, io: &mut BackfillIo<'_>) -> Option<()> {
        let mut waited = Duration::ZERO;
        while let Some(wait) = self
            .consumer
            .expect_live()
            .fanout
            .next_wait(waited, datamancer_core::STALL_LIMIT)
        {
            let started = Instant::now();
            self.serving_backfill(io, wait).await?;
            waited = started.elapsed();
        }
        Some(())
    }

    /// Fetch one gap, emitting its events as they arrive. Only those inside
    /// the gap are taken: the rest are its neighbours', or past a backfill's
    /// edge the live stream's. The provider is asked only if it is enabled as
    /// the gap comes due: otherwise the fetch fails with nothing fetched.
    async fn fetch_gap(
        &mut self,
        reader: &mut Reader<'_, '_>,
        request: HistoryRequest,
        store: bool,
    ) -> Result<FetchedGap, Stop> {
        if let Reader::Backfill(io) = reader
            && self.consumer.expect_live().stats.subscription_ended()
        {
            return Ok(FetchedGap::unasked(FetchConclusion::Ended {
                edge: io.edge,
            }));
        }
        if !self.provider.enabled() {
            return Ok(FetchedGap::unasked(FetchConclusion::Failed(
                FetchFailure::Disabled,
            )));
        }
        let mut range = AskedRange::new(request.from, request.to);
        let mut batch = Vec::new();
        let mut max_data_ts = None;
        let (tx, mut rx) = mpsc::channel::<ProviderData>(default_buffer());
        let provider = self.provider.clone();
        self.accounting.record_history_fetch();
        let fetch_task = tokio::spawn(async move { provider.fetch_history(request, tx).await });
        if let Consumer::Referrers(live) = &mut self.consumer
            && let Some(upstream) = live.upstream.as_mut()
        {
            upstream.fetch = Some(fetch_task.abort_handle());
        }
        loop {
            let received = match self.pace(reader).await {
                Ok(()) => self.serving(reader, rx.recv()).await,
                Err(stop) => Err(stop),
            };
            let data = match received {
                Ok(Some(data)) => data,
                Ok(None) => break,
                Err(stop) => {
                    fetch_task.abort();
                    return Err(stop);
                }
            };
            if !self.inner.admits(&data, DataPath::History) {
                continue;
            }
            if !range.holds(&data) {
                continue;
            }
            max_data_ts = max_data_ts.max(Some(data.source_ts()));
            if store {
                batch.push(data.clone());
            }
            // Fetched data: emit directly, never tee (backfill data belongs to
            // the cache).
            self.emit(Unnumbered::Data(data)).await;
        }
        Ok(FetchedGap {
            batch,
            max_data_ts,
            conclusion: self.conclude_fetch(reader, fetch_task).await?,
        })
    }

    /// Stream a planned segment sequence: covered segments replay from the
    /// cache, gap segments fetch from the provider (forwarded and, when
    /// `write_cache`, stored back). Either way a segment delivers only the
    /// data inside it. The two readers differ:
    ///
    /// - A backfill tees and buffers live arrivals concurrently, the segment
    ///   touching its live edge claims only its confirmed prefix, a cached
    ///   stretch whose read fails is a gap from the last instant read, and a
    ///   failed fetch gaps through to the edge and abandons the remaining
    ///   segments.
    /// - A query delivers data alone, and the first failure, a fetch's or a
    ///   cache read's, stops it ([`Stop::Failed`]) with the remaining
    ///   segments undelivered.
    ///
    /// Either way a fetched segment is claimed up to [`settled_end`] at most,
    /// and only the confirmed prefix of one that failed.
    #[allow(
        clippy::too_many_lines,
        reason = "linear per-segment dispatch kept inline; extraction would obscure the covered/gap handling symmetry"
    )]
    async fn stream_segments(
        &mut self,
        segments: Vec<Segment>,
        options: PersistenceOptions,
        reader: &mut Reader<'_, '_>,
    ) -> Result<(), Stop> {
        let instrument = self.inner.instrument.clone();
        let kind = self.inner.kind;

        for seg in segments {
            match seg {
                Segment::Covered {
                    from: f,
                    to: t,
                    cache,
                } => {
                    let source = cache.as_replay_source(CacheKey {
                        instrument: instrument.clone(),
                        kind,
                        from: f,
                        to: t,
                        adjustment: self.inner.adjustment,
                    });
                    let req = ReplayRequest {
                        instruments: vec![instrument.clone()],
                        kinds: vec![kind],
                        from: f,
                        to: t,
                    };
                    let opened = self.serving(reader, source.open(req)).await?;
                    let mut range = AskedRange::new(f, t);
                    let mut last_read = None;
                    let read = match opened {
                        Err(e) => Err(e),
                        Ok(mut stream) => loop {
                            self.pace(reader).await?;
                            let ev = match self.serving(reader, stream.next()).await? {
                                Some(Ok(ev)) => ev,
                                Some(Err(e)) => break Err(e),
                                None => break Ok(()),
                            };
                            // Replayed data: emit directly, never tee (the tap
                            // log captures the live tail only).
                            match Unnumbered::replayed(ev) {
                                Some(Unnumbered::Data(data)) => {
                                    if self.inner.admits(&data, DataPath::Cache)
                                        && range.holds(&data)
                                    {
                                        last_read = last_read.max(Some(data.source_ts()));
                                        self.emit(Unnumbered::Data(data)).await;
                                    }
                                }
                                Some(ev @ Unnumbered::Control { .. }) => match reader {
                                    Reader::Query(_) => {}
                                    Reader::Backfill(_) => self.emit(ev).await,
                                },
                                None => {}
                            }
                        },
                    };
                    if let Err(e) = read {
                        match reader {
                            Reader::Query(io) => return Err(io.fail(e)),
                            Reader::Backfill(_) => {
                                tracing::warn!(
                                    instrument = %self.inner.instrument,
                                    from = f.0,
                                    to = t.0,
                                    error = %e,
                                    "cache replay failed; emitting gap for the unread rest of the covered segment"
                                );
                                self.emit_gap_of(Some(unconfirmed(last_read, f, t))).await;
                            }
                        }
                    }
                }
                Segment::Gap { from: f, to: t } => {
                    let request = HistoryRequest {
                        instrument: instrument.clone(),
                        kind,
                        from: f,
                        to: t,
                        adjustment: self.inner.adjustment,
                    };
                    let store = options.write_cache && self.historical_cache.is_some();
                    let settled = settled_end(kind, wall_clock_ts());
                    let FetchedGap {
                        batch,
                        max_data_ts,
                        conclusion,
                    } = self.fetch_gap(reader, request, store).await?;
                    // What is not claimed stays uncovered, for the next
                    // request to fetch.
                    let at_live_edge = match reader {
                        Reader::Query(_) => false,
                        Reader::Backfill(io) => io.edge == t,
                    };
                    let claim_to = match conclusion {
                        FetchConclusion::Succeeded if !at_live_edge => t,
                        FetchConclusion::Succeeded
                        | FetchConclusion::Failed(_)
                        | FetchConclusion::Ended { .. } => confirmed_prefix_end(max_data_ts, f, t),
                    }
                    .min(settled);
                    if options.write_cache && claim_to > f {
                        let batch = batch
                            .into_iter()
                            .filter(|data| data.source_ts() < claim_to)
                            .collect();
                        let store_key = CacheKey {
                            instrument: instrument.clone(),
                            kind,
                            from: f,
                            to: claim_to,
                            adjustment: self.inner.adjustment,
                        };
                        self.store_batch(reader, store_key, batch).await?;
                    }
                    let (edge, failure) = match conclusion {
                        FetchConclusion::Succeeded => continue,
                        FetchConclusion::Ended { edge } => (edge, None),
                        FetchConclusion::Failed(failure) => match reader {
                            Reader::Query(io) => {
                                self.note_fetch_error(&failure);
                                return Err(io.fail(failure.into_error(self.provider.id())));
                            }
                            Reader::Backfill(io) => (io.edge, Some(failure)),
                        },
                    };
                    // The rest of the segment is gapped through to the live
                    // edge.
                    self.pace(reader).await?;
                    self.emit_gap_of(Some(unconfirmed(max_data_ts, f, edge)))
                        .await;
                    // The gap above only records coverage; the underlying
                    // cause is the provider's notice, so its health tells a
                    // failed fetch from a legitimately empty range.
                    if let Some(failure) = failure {
                        self.note_fetch_error(&failure);
                    }
                    break;
                }
            }
        }
        Ok(())
    }

    /// Read-through historical fetch. Tiles `[from, to)` into covered/gap
    /// segments (from `gaps()` when `read_cache`, else the whole range), then
    /// streams them in order: covered segments replay from the cache, gap
    /// segments fetch from the provider -- forwarded to the consumer and, when
    /// `write_cache`, stored back as far as [`Self::stream_segments`] claims.
    /// The first failure ends it, and no later segment is delivered.
    ///
    /// A range whose coverage cannot be read is planned as one gap. A plan
    /// that starts with a gap fails at once if the provider was read disabled
    /// as it was made: with the cache's error when coverage was unreadable,
    /// else with [`Error::ProviderDisabled`].
    async fn run_historical_cached(
        &mut self,
        io: &mut QueryIo,
        cache: &Arc<dyn HistoricalCache>,
        from: Timestamp,
        to: Timestamp,
        options: PersistenceOptions,
    ) -> Result<(), Stop> {
        let plan_key = CacheKey {
            instrument: self.inner.instrument.clone(),
            kind: self.inner.kind,
            from,
            to,
            adjustment: self.inner.adjustment,
        };

        // Single-flight: an unlocked pre-check lets a fully-covered range
        // replay without ever touching the fetch slot. If there is anything
        // to fetch, acquire the per-key slot and RE-TILE against fresh
        // coverage — a concurrent winner may have just filled some or all of
        // it. We hold the slot across the fetch only when we actually fetch,
        // and until the range is delivered or its delivery stalls.
        //
        // The slot keys on the full `plan_key` (range included), so this
        // coalesces byte-identical requests (the cold-cache sweep). Two
        // concurrent queries over *overlapping but non-identical* ranges take
        // different slots and may each fetch the overlap — range-precise
        // coalescing is a deliberate non-goal (coverage dedups it next time).
        let plan = if options.read_cache {
            let unlocked = Plan::read(
                io,
                cache,
                &plan_key,
                &self.provider,
                "cache gaps() failed; treating whole range as a gap",
            )
            .await?;
            // A parked provider is not fetched from, so it takes no slot. A
            // gap after a covered segment reads the provider again as it comes
            // due, and a fetch it then makes holds no slot.
            if unlocked.gaps.is_empty() || unlocked.parked {
                unlocked
            } else {
                let fetch_locks = &self.consumer.expect_query().fetch_locks;
                let guard = io.serving(fetch_locks.acquire(&plan_key)).await?;
                let under_slot = Plan::read(
                    io,
                    cache,
                    &plan_key,
                    &self.provider,
                    "cache gaps() failed after acquiring fetch slot; \
                         treating whole range as a gap",
                )
                .await?;
                if under_slot.gaps.is_empty() {
                    // We intended to fetch (initial gaps non-empty) but a
                    // concurrent single-flight winner filled the byte-identical
                    // range while we waited for the slot: a coalesced fetch.
                    // (Backfill bypasses FetchLocks, so it never coalesces.)
                    self.accounting.record_history_fetch_coalesced();
                } else if !under_slot.parked {
                    // Held until a stalled delivery or the end of the query
                    // lets it go. A query dropped mid-store leaves the store
                    // running, so the next holder may find the range still
                    // uncovered and fetch it again.
                    self.consumer.expect_query().fetch_slot = Some(guard);
                }
                under_slot
            }
        } else {
            Plan {
                gaps: vec![GapSpan::new(from, to)],
                unreadable: None,
                parked: false,
            }
        };
        let segments = tile(from, to, &plan.gaps, cache);
        if plan.parked && matches!(segments.first(), Some(Segment::Gap { .. })) {
            // Of an unreadable cache and a parked provider, the cache is what
            // a consumer can mend.
            let error = plan.unreadable.unwrap_or_else(|| Error::ProviderDisabled {
                provider: self.provider.id(),
            });
            return Err(io.fail(error));
        }

        self.stream_segments(segments, options, &mut Reader::Query(io))
            .await
    }

    /// Phases 1–2 of a stitched live session: plan `window` exactly like the
    /// historical read-through path (whole-range gap when there is no cache or
    /// `read_cache` is off), stream the segments while buffering live arrivals,
    /// then drain the buffer at the seam. `None` when the controller
    /// must exit: the last referrer left.
    async fn run_backfill(
        &mut self,
        window: BackfillWindow,
        cmd_rx: &mut mpsc::Receiver<SessionCommand>,
        remove_rx: &mut mpsc::UnboundedReceiver<SubscriberId>,
    ) -> Option<()> {
        let BackfillWindow { from, edge } = window;
        let options = self.inner.persistence;

        let live = self.consumer.expect_live();
        let stats = live.stats.clone();
        // The live lifecycle anchor is the subscriber refcount. Thread the real
        // removal channel through so a referrer that leaves mid-backfill is
        // observed immediately and, when the last one goes, the backfill aborts
        // rather than running to the seam.
        let mut io = BackfillIo {
            edge,
            commands: cmd_rx,
            removals: remove_rx,
            pending: SeamRing::new(live.ring_capacity),
        };
        // A backfill its provider ends while it waits gives the wait up, and
        // never takes the permit: its fetch would not start.
        let permit = match live.backfill_permits.clone() {
            Some(permits) => {
                let ended = Arc::clone(&live.provider_ended);
                let wait = async move {
                    tokio::select! {
                        biased;
                        () = ended.notified() => None,
                        permit = permits.acquire_owned() => permit.ok(),
                    }
                };
                self.serving_backfill(&mut io, wait).await?
            }
            None => None,
        };
        let _backfilling_guard = BackfillingGuard::new(stats);
        let segments = match self.historical_cache.clone() {
            Some(cache) if options.read_cache => {
                let plan_key = CacheKey {
                    instrument: self.inner.instrument.clone(),
                    kind: self.inner.kind,
                    from,
                    to: edge,
                    adjustment: self.inner.adjustment,
                };
                let planned = self
                    .serving_backfill(&mut io, cache.gaps(&plan_key))
                    .await?;
                let gaps = planned.unwrap_or_else(|e| {
                    tracing::warn!(
                        instrument = %self.inner.instrument,
                        error = %e,
                        "cache gaps() failed; treating whole backfill as a gap"
                    );
                    vec![GapSpan::new(from, edge)]
                });
                tile(from, edge, &gaps, &cache)
            }
            _ => vec![Segment::Gap { from, to: edge }],
        };

        let outcome = self
            .stream_segments(segments, options, &mut Reader::Backfill(&mut io))
            .await;
        drop(permit);
        outcome.ok()?;
        // The seam: live arrivals buffered during the backfill, in arrival
        // order. flush_backfill_pending stamps each (reception order, not
        // source_ts order) — placing them after all backfill segments in
        // canonical delivery order, keeping `seq` monotonic — then tees the
        // stamped event so the tap log records the seam `seq` verbatim.
        self.flush_backfill_pending(&mut io).await
    }

    /// Live scope (authoritative): subscribe (already done by the caller), run
    /// any creation-time `backfill`, then drain provider events through the
    /// seq/forward/fan-out pipeline. Honors `AddSubscriber`/`SetPersistence`
    /// commands and subscriber removals; tears the upstream connection down
    /// when the fan-out empties (the last referrer left).
    ///
    /// A referrer leaving is told by `remove_rx` alone, whose arm in a backfill
    /// flushes the tap log before the provider side is released: the command
    /// channel closes with it, and its close ends nothing.
    async fn run_live(
        mut self,
        backfill: Option<BackfillWindow>,
        mut cmd_rx: mpsc::Receiver<SessionCommand>,
        mut remove_rx: mpsc::UnboundedReceiver<SubscriberId>,
    ) {
        let live = self.consumer.expect_live();
        live.seed_pending = live.upstream.as_ref().is_some_and(|u| u.seed.is_some());
        // Seed the subscriber count from the pre-seeded first referrer so the
        // diagnostics snapshot reports a true count from the start.
        live.stats.set_subscribers(live.fanout.subscriber_count());
        if let Some(window) = backfill
            && self
                .run_backfill(window, &mut cmd_rx, &mut remove_rx)
                .await
                .is_none()
        {
            let live = self.consumer.expect_live();
            live.teardown_upstream(&self.inner, &self.accounting).await;
            return;
        }
        loop {
            let live = self.consumer.expect_live();
            if live.fanout.should_teardown() {
                break;
            }
            let owed_room = live.fanout.owed_room();
            let owing = owed_room.is_some();
            let (provider_rx, seed_rx) = match live.upstream.as_mut() {
                Some(Upstream { rx, seed, .. }) => (Some(rx), seed.as_mut()),
                None => (None, None),
            };
            let taking = provider_rx.is_some();
            let seeding = seed_rx.is_some();
            tokio::select! {
                Some(cmd) = cmd_rx.recv() => {
                    live.handle_command(cmd, &mut self.inner, self.historical_cache.as_ref());
                }
                () = async move {
                    match owed_room {
                        Some(room) => room.await,
                        None => std::future::pending().await,
                    }
                }, if owing => live.fanout.flush_owed(),
                id = remove_rx.recv() => {
                    match id {
                        Some(id) => live.remove_subscriber(id),
                        None => break,
                    }
                }
                ev = async move {
                    match provider_rx {
                        Some(rx) => ended_if_closed(rx.recv().await),
                        None => std::future::pending().await,
                    }
                }, if taking => {
                    for ev in live.take_in(ev, &self.inner, &self.accounting) {
                        self.forward(ev).await;
                    }
                    let live = self.consumer.expect_live();
                    live.release_if_ended(&self.inner, &self.accounting).await;
                }
                res = async move {
                    match seed_rx {
                        Some(rx) => rx.await,
                        None => std::future::pending().await,
                    }
                }, if seeding => {
                    // Fire once, then disable this branch for the rest of the loop.
                    if let Some(upstream) = live.upstream.as_mut() {
                        upstream.seed = None;
                    }
                    if let Ok(Some(seed)) = res
                        && !live.data_forwarded
                        && self.inner.admits(&seed, DataPath::Seed)
                    {
                        // Stamp in canonical order (typically just after a
                        // connect control, though this unbiased select! does not
                        // guarantee seed-vs-control order; a control takes no
                        // seq, so data seq stays monotonic either way), tee to
                        // the tap log, and fan out. `forward` sets
                        // data_forwarded so nothing else can seed. The seed
                        // is not a live arrival, so stats and accounting see it
                        // as `Arrival::Seed`.
                        self.forward_with(Unnumbered::Data(seed), Arrival::Seed)
                            .await;
                    }
                    self.consumer.expect_live().settle_seed();
                    // else: a live data event already won, or
                    // Err(RecvError) / Ok(None) — nothing to seed.
                }
            }
        }
        let live = self.consumer.expect_live();
        live.teardown_upstream(&self.inner, &self.accounting).await;
    }
}

impl Referrers {
    /// Once the provider's `Ended` is folded, in the backfill or live, let
    /// the provider go at once ([`Self::release_upstream`]): the pair's next
    /// opener opens the pair afresh and nothing counts the subscription as
    /// requested. A seed still in flight belongs to the ended lifetime, so
    /// nothing of it is stamped, teed or fanned out. The session serves its
    /// referrers until they leave.
    async fn release_if_ended(&mut self, inner: &SessionInner, accounting: &ProviderAccounting) {
        if self.stats.subscription_ended() {
            self.settle_seed();
            self.release_upstream(inner, accounting).await;
            self.provider_ended.notify_one();
        }
    }

    /// End the seed's pending window: every subscriber is passed what follows.
    fn settle_seed(&mut self) {
        if std::mem::take(&mut self.seed_pending) {
            self.fanout.seed_settled();
        }
    }

    /// Remove `id`, and with it every referrer whose receiver is gone (a join
    /// cancelled after it was answered).
    fn remove_subscriber(&mut self, id: SubscriberId) {
        self.fanout.remove(id);
        self.fanout.remove_closed();
        self.stats.set_subscribers(self.fanout.subscriber_count());
    }

    /// Apply a backfill-time removal signal; returns `true` when the backfill
    /// should abort (the last referrer left, or the removal channel closed).
    fn backfill_removal_triggers_teardown(&mut self, removed: Option<SubscriberId>) -> bool {
        let Some(id) = removed else {
            return true;
        };
        self.remove_subscriber(id);
        self.fanout.should_teardown()
    }

    /// Release the upstream provider subscription and flush the tap log. No
    /// `SessionClosing` is emitted: by teardown the fan-out is empty (each
    /// referrer emits its own `SessionClosing` on `close`).
    ///
    /// Nothing to release on the provider's connection state: it is derived at
    /// snapshot time from the substreams listed in the live registry, which
    /// this one leaves here, or already left at its provider's end of the
    /// subscription.
    async fn teardown_upstream(&mut self, inner: &SessionInner, accounting: &ProviderAccounting) {
        // The pair's stream is over from here, however long the provider
        // takes to release.
        self.stats.stop_forwarding();
        self.release_upstream(inner, accounting).await;
    }

    /// Let the provider side go, once: leave the pair's slot, listed as
    /// released when the provider ended the subscription; stop a history
    /// fetch in flight, which then concludes failed; close the subscription
    /// there; flush the tap log; then let the pair's turn go.
    async fn release_upstream(&mut self, inner: &SessionInner, accounting: &ProviderAccounting) {
        let Some(Upstream {
            live,
            rx,
            seed,
            fetch,
            tap_log,
            session,
            turn,
        }) = self.upstream.take()
        else {
            return;
        };
        if let Some(session) = session.upgrade() {
            if self.stats.subscription_ended() {
                session.leave_slot_ended();
            } else {
                session.leave_slot();
            }
        }
        if let Some(fetch) = fetch {
            fetch.abort();
        }
        // Nothing reads the provider channel from here on: let a provider
        // blocked sending into it go, so it can hear the close.
        drop((rx, seed));
        release_live(live, &inner.instrument, inner.kind, accounting).await;
        if let Some(log) = tap_log {
            let _ = log.flush().await;
        }
        drop(turn);
    }
}

impl Controller {
    /// Build the event, giving data the next source `seq` and advancing the
    /// single-writer counter, so `seq` is stamped exactly once per data
    /// event, in this authoritative session's canonical delivery order. A
    /// control takes no `seq`. With [`Self::skip_slots`] the only site that
    /// moves `next_seq`.
    fn stamp(&mut self, ev: Unnumbered) -> MarketEvent {
        match ev {
            Unnumbered::Data(data) => {
                let seq = Seq(self.next_seq);
                self.skip_slots(1);
                Unnumbered::numbered(data, seq)
            }
            Unnumbered::Control { at, kind } => MarketEvent::Control(Control { at, kind }),
        }
    }

    /// Advance the source counter by `n` without stamping anything: the slots
    /// of data lost before it could be stamped (a seam-ring overflow), so the
    /// hole it leaves is as real as a resume-buffer one.
    fn skip_slots(&mut self, n: u64) {
        // Reaching the end means 2^64 data events on one subscription: true
        // counter exhaustion, an unrecoverable invariant breach.
        self.next_seq = self
            .next_seq
            .checked_add(n)
            .expect("per-subscription source seq exhausted");
    }

    /// Hand a fully-formed event to the fan-out, or to a query's consumer,
    /// waiting for its room; once that consumer has dropped its query the event
    /// is dropped, as nothing will read it. Does **not** stamp — callers stamp
    /// (or not) first. The event's [`Arrival`] chooses what the per-pair stats
    /// record.
    async fn deliver_with(&mut self, ev: MarketEvent, arrival: Arrival) {
        match &mut self.consumer {
            Consumer::Referrers(live) => {
                match arrival {
                    Arrival::Live => live.stats.record_event(&ev),
                    Arrival::Replay => live.stats.record_replay(&ev),
                    Arrival::Seed => live.stats.record_seed(&ev),
                }
                live.stats.record_fanout_lost(live.fanout.fanout(&ev));
            }
            Consumer::Query(query) => query.send(&self.inner.instrument, ev).await,
        }
    }

    /// Stamp data's `seq` at the source, then deliver toward the consumer.
    /// Used by the direct-emit paths (cache replay, gap fetch, a query's
    /// data, `SessionClosing`) that do not tee.
    async fn emit(&mut self, ev: Unnumbered) {
        let ev = self.stamp(ev);
        self.deliver_with(ev, Arrival::Replay).await;
    }

    /// Stamp `seq` at the source, tee the (stamped) data event to the tap log
    /// (when configured for live capture), then deliver it. Stamping **before**
    /// the tee means the tap log records the source `seq` verbatim, so a
    /// tap-log replay reproduces the logged data's `seq`, with a hole and no
    /// `Gap` wherever data was not logged. Replayed/backfill data
    /// must not come through here — `stream_segments` emits it directly, so only
    /// the live tail lands in the log (backfill data belongs to the cache).
    async fn forward(&mut self, ev: Unnumbered) {
        self.forward_with(ev, Arrival::Live).await;
    }

    /// [`forward`](Self::forward), with the event's [`Arrival`]. A seed is
    /// stamped, teed and delivered exactly like live data; only the stats and
    /// the provider's live `messages` count leave it out.
    async fn forward_with(&mut self, ev: Unnumbered, arrival: Arrival) {
        let ev = self.stamp(ev);
        let live = self.consumer.expect_live();
        if matches!(
            ev,
            MarketEvent::Trade(_) | MarketEvent::Quote(_) | MarketEvent::Bar(_)
        ) {
            live.data_forwarded = true;
            if arrival == Arrival::Live {
                live.settle_seed();
            }
        }
        // Throughput accounting: messages count as live-data throughput only
        // for a live arrival; every `Gap` counts. Connection/error state from
        // provider controls was folded at receipt (`note_provider_arrival`),
        // not here. The seed is a `Provider::latest` snapshot, not provider
        // traffic.
        self.accounting
            .record_forwarded(&ev, arrival == Arrival::Live);
        // Teed before it is delivered, so a consumer that observes the event
        // can rely on it having been enqueued for persistence; `append` is a
        // non-blocking enqueue, so this never stalls the live stream.
        if let Some(log) = live.tee_log(&ev, self.inner.persistence) {
            let _ = log.append(&ev).await;
        }
        self.deliver_with(ev, arrival).await;
    }

    async fn shutdown(&mut self) {
        self.emit(Unnumbered::control(
            wall_clock_ts(),
            ControlKind::SessionClosing,
        ))
        .await;
        if let Some(log) = &self.consumer.expect_live().tap_log {
            let _ = log.flush().await;
        }
    }
}

impl Referrers {
    /// Take one event from the provider's live sink, at receipt: fold it into
    /// this substream's connection phase, the subscription's state and the
    /// provider's accounting, and turn it into the events the session
    /// delivers, [`Unnumbered`] until [`Controller::stamp`] numbers them in
    /// delivery order: the subscription's new state first when the event
    /// changed it, then data as it is, or the event's own control stamped
    /// with the wall clock at receipt. Runs on every provider arrival — the
    /// live loop and the backfill buffer alike — so a state held in the
    /// backfill ring is the one the subscription had when it arrived.
    ///
    /// Data that is not of this session's `(instrument, kind)` is dropped
    /// by [`SessionInner::admits`], and yields nothing.
    ///
    /// Here is where a subscription's end is final: once its state is
    /// `Ended`, nothing more of it is taken in. A provider may end a
    /// subscription after any connect and still send it data or a gap; that
    /// is dropped, so nothing is stamped, teed or fanned out after the
    /// `Ended`. The provider's own health still folds it.
    fn take_in(
        &self,
        ev: ProviderEvent,
        inner: &SessionInner,
        accounting: &ProviderAccounting,
    ) -> impl Iterator<Item = Unnumbered> + use<> {
        if let ProviderEvent::Data(data) = &ev
            && !inner.admits(data, DataPath::Live)
        {
            return None.into_iter().chain(None);
        }
        let at = wall_clock_ts();
        let subscription = inner.subscription();
        self.note_provider_arrival(&ev, &subscription, accounting, at);
        if self.stats.subscription_ended() {
            return None.into_iter().chain(None);
        }
        let state = self.stats.fold_state(&ev, at).map(|state| {
            Unnumbered::control(
                at,
                ControlKind::Stream {
                    subscription: subscription.clone(),
                    state,
                },
            )
        });
        state.into_iter().chain(admitted(subscription, ev, at))
    }
}

impl SessionInner {
    /// The subscription this session serves.
    fn subscription(&self) -> SubscriptionRef {
        SubscriptionRef {
            instrument: self.instrument.clone(),
            kind: self.kind,
        }
    }

    /// Whether `data`, which reached the session by `path`, is of this
    /// session's `(instrument, kind)`. Every path data enters by asks: live
    /// data, the seed, a history fetch and a cache replay. Data of another
    /// pair is dropped with a warning: a provider fault must not number
    /// another pair's events into this pair's `seq`, nor cache them under its
    /// key.
    fn admits(&self, data: &ProviderData, path: DataPath) -> bool {
        let own = *data.instrument() == self.instrument && data.kind() == self.kind;
        if !own {
            tracing::warn!(
                provider = %self.instrument.provider(),
                expected_instrument = %self.instrument,
                expected_kind = %self.kind,
                got_instrument = %data.instrument(),
                got_kind = %data.kind(),
                path = path.as_str(),
                "dropping data that is not its subscription's"
            );
        }
        own
    }
}

impl Referrers {
    /// Fold an event **received from the provider** into this substream's
    /// connection phase and the provider's accounting, at `at`. Data carries
    /// no provider-level state and changes nothing.
    fn note_provider_arrival(
        &self,
        ev: &ProviderEvent,
        subscription: &SubscriptionRef,
        accounting: &ProviderAccounting,
        at: Timestamp,
    ) {
        if matches!(ev, ProviderEvent::Data(_)) {
            return;
        }
        let change = self.stats.record_connection(ev, at);
        accounting.record_provider_control(subscription, ev, change, at);
    }

    /// The tap log to tee a data event to: the live tail's, while the
    /// session holds its provider side, when it is configured for live
    /// capture.
    fn tee_log(
        &self,
        ev: &MarketEvent,
        persistence: PersistenceOptions,
    ) -> Option<Arc<dyn TapLog>> {
        if !matches!(
            ev,
            MarketEvent::Trade(_) | MarketEvent::Quote(_) | MarketEvent::Bar(_)
        ) {
            return None;
        }
        let log = self.upstream.as_ref()?.tap_log.as_ref()?;
        persistence.write_tap_log.then(|| Arc::clone(log))
    }

    fn handle_command(
        &mut self,
        cmd: SessionCommand,
        inner: &mut SessionInner,
        cache: Option<&Arc<dyn HistoricalCache>>,
    ) {
        match cmd {
            SessionCommand::SetPersistence(options, ack) => {
                let res = check_persistence(options, cache, self.tap_log.as_ref());
                if res.is_ok() {
                    inner.persistence = options;
                }
                let _ = ack.send(res);
            }
            SessionCommand::AddSubscriber {
                id,
                sender,
                seeded,
                ack,
            } => {
                // The joiner is refused unanswered, so it opens the pair afresh.
                if self.stats.subscription_ended() {
                    return;
                }
                // A join cancelled while this command was queued has dropped its
                // receiver; one cancelled after it is answered drops the answer.
                // Neither may stay a referrer.
                let open = !sender.is_closed();
                let awaits_seed = !seeded && self.seed_pending;
                let mut forgotten = Arc::default();
                if open {
                    forgotten = self.fanout.add(id, sender, awaits_seed);
                    self.stats.set_subscribers(self.fanout.subscriber_count());
                }
                let state = JoinState {
                    forgotten,
                    backfill_in_flight: self.stats.backfilling(),
                    seed_pending: self.seed_pending,
                };
                if ack.send(state).is_err() && open {
                    self.remove_subscriber(id);
                }
            }
        }
    }
}

/// RAII guard: marks `stats.backfilling()` true for its lifetime, clearing it
/// back to `false` on drop regardless of which exit path `run_backfill` takes
/// (early return, `Closed` outcome, or normal completion).
struct BackfillingGuard {
    stats: Arc<LiveStats>,
}

impl BackfillingGuard {
    fn new(stats: Arc<LiveStats>) -> Self {
        stats.set_backfilling(true);
        Self { stats }
    }
}

impl Drop for BackfillingGuard {
    fn drop(&mut self) {
        self.stats.set_backfilling(false);
    }
}

/// One slice of a requested historical range: either held by `cache`
/// (`Covered`) or not yet fetched (`Gap`). Half-open `[from, to)`.
enum Segment {
    Covered {
        from: Timestamp,
        to: Timestamp,
        cache: Arc<dyn HistoricalCache>,
    },
    Gap {
        from: Timestamp,
        to: Timestamp,
    },
}

/// What a cached query goes by: one reading of its cache and its provider.
struct Plan {
    gaps: Vec<GapSpan>,
    /// Why `gaps` is the whole range, when its coverage could not be read.
    unreadable: Option<Error>,
    /// The provider was read disabled.
    parked: bool,
}

impl Plan {
    /// Read `cache`'s coverage of `key`, then whether `provider` is enabled.
    /// Unreadable coverage is warned of as `unreadable_warning`.
    async fn read(
        io: &mut QueryIo,
        cache: &Arc<dyn HistoricalCache>,
        key: &CacheKey,
        provider: &Arc<dyn Provider>,
        unreadable_warning: &'static str,
    ) -> Result<Self, Stop> {
        let (gaps, unreadable) = match io.serving(cache.gaps(key)).await? {
            Ok(gaps) => (gaps, None),
            Err(e) => {
                tracing::warn!(
                    instrument = %key.instrument,
                    error = %e,
                    "{unreadable_warning}"
                );
                (vec![GapSpan::new(key.from, key.to)], Some(e))
            }
        };
        Ok(Self {
            gaps,
            unreadable,
            parked: !provider.enabled(),
        })
    }
}

/// How the fetch of one gap ended.
enum FetchConclusion {
    Succeeded,
    Failed(FetchFailure),
    /// The provider ended the live subscription the fetch backfills up to
    /// `edge`, which stopped the fetch, or left it unasked.
    Ended {
        edge: Timestamp,
    },
}

/// How a fetch failed.
#[derive(Debug)]
enum FetchFailure {
    /// The provider is disabled: no attempt was made.
    Disabled,
    /// The fetch ran and failed, concluding at `at`.
    Error { error: Error, at: Timestamp },
}

impl FetchFailure {
    /// The error a query's stream yields for this failure of a fetch from
    /// `provider`.
    fn into_error(self, provider: ProviderId) -> Error {
        match self {
            Self::Disabled => Error::ProviderDisabled { provider },
            Self::Error { error, .. } => error,
        }
    }
}

/// Record how a joined `fetch_history` task concluded on the history surface.
/// A fetch refused with [`Error::ProviderDisabled`] is no attempt and records
/// nothing. A backfill's cancelled fetch is failed: only what arrived is
/// claimed. It and a panicked one, which answered no error, fail as
/// `provider`'s [`Error::Provider`].
fn record_fetch(
    accounting: &ProviderAccounting,
    provider: &ProviderId,
    joined: std::result::Result<Result<()>, tokio::task::JoinError>,
) -> FetchConclusion {
    let died = |message| Error::Provider {
        provider: provider.clone(),
        message,
    };
    let error = match joined {
        Ok(Err(Error::ProviderDisabled { .. })) => {
            return FetchConclusion::Failed(FetchFailure::Disabled);
        }
        Ok(Ok(())) => {
            accounting.record_history_outcome(SurfaceOutcome::ok(wall_clock_ts()));
            return FetchConclusion::Succeeded;
        }
        Ok(Err(e)) => e,
        Err(join_err) if join_err.is_cancelled() => died("fetch task cancelled".to_string()),
        Err(join_err) => died(format!("fetch task panicked: {join_err}")),
    };
    let at = wall_clock_ts();
    accounting.record_history_outcome(SurfaceOutcome::failing(at, provider_error_message(&error)));
    FetchConclusion::Failed(FetchFailure::Error { error, at })
}

/// The source-time range `[from, to)` a provider fetch or a cache read was
/// asked for.
struct AskedRange {
    from: Timestamp,
    to: Timestamp,
    /// Whether data outside the range has been logged.
    told: bool,
}

impl AskedRange {
    fn new(from: Timestamp, to: Timestamp) -> Self {
        Self {
            from,
            to,
            told: false,
        }
    }

    /// Whether `data` lies inside the range. What does not is dropped: a
    /// provider or a cache may take the end of a range as included, so it is
    /// no fault, and the first of a fetch or read is logged at debug.
    fn holds(&mut self, data: &ProviderData) -> bool {
        let at = data.source_ts();
        let inside = self.from <= at && at < self.to;
        if !inside && !self.told {
            self.told = true;
            tracing::debug!(
                instrument = %data.instrument(),
                kind = %data.kind(),
                from = self.from.0,
                to = self.to.0,
                source_ts = at.0,
                "dropping data outside the range asked for"
            );
        }
        inside
    }
}

/// What one gap fetch produced: the events to store, the last data
/// `source_ts` among them, and how it ended.
struct FetchedGap {
    batch: Vec<ProviderData>,
    max_data_ts: Option<Timestamp>,
    conclusion: FetchConclusion,
}

impl FetchedGap {
    /// A gap whose provider was not asked, for the reason `conclusion` gives.
    fn unasked(conclusion: FetchConclusion) -> Self {
        Self {
            batch: Vec::new(),
            max_data_ts: None,
            conclusion,
        }
    }
}

/// Who a replay serves while it works.
enum Reader<'a, 'b> {
    /// The one reader of a [`Query`].
    Query(&'a mut QueryIo),
    /// The referrers of a live session.
    Backfill(&'a mut BackfillIo<'b>),
}

/// What a live session serves while it backfills.
struct BackfillIo<'a> {
    /// The live edge: the boundary `B` of the window, sampled once the
    /// provider confirmed the live subscription.
    edge: Timestamp,
    commands: &'a mut mpsc::Receiver<SessionCommand>,
    /// Subscriber-removal signal. When the last referrer goes, the backfill ends.
    removals: &'a mut mpsc::UnboundedReceiver<SubscriberId>,
    /// Live arrivals taken during the backfill, so they splice in after its
    /// output.
    pending: SeamRing,
}

/// Warn of a batch whose cache write did not succeed.
fn log_store_failure(
    instrument: &Instrument,
    stored: std::result::Result<Result<()>, tokio::task::JoinError>,
) {
    match stored {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!(
            %instrument,
            error = %e,
            "historical cache store failed; data delivered but not persisted"
        ),
        Err(e) if e.is_cancelled() => tracing::warn!(
            %instrument,
            error = %e,
            "historical cache store cancelled; data delivered but may not be persisted"
        ),
        Err(e) => tracing::warn!(
            %instrument,
            error = %e,
            "historical cache store panicked; data delivered but not persisted"
        ),
    }
}

/// Receive from the provider's side; pend forever when there is none (a
/// subscription its provider ended).
async fn recv_live(upstream: &mut Option<Upstream>) -> ProviderEvent {
    match upstream {
        Some(upstream) => ended_if_closed(upstream.rx.recv().await),
        None => std::future::pending().await,
    }
}

/// What the provider's live channel yielded: its next event, or, once the
/// provider has dropped its sender, the end of the subscription, as if the
/// provider had sent it.
fn ended_if_closed(ev: Option<ProviderEvent>) -> ProviderEvent {
    ev.unwrap_or(ProviderEvent::Subscription { active: false })
}

/// How far a provider's history is allowed to lag the market before a fetch is
/// trusted to be complete.
const HISTORY_LAG: Duration = Duration::from_mins(1);

/// The end of what a fetch started at `now` can read in its final form: an
/// event from before it has reached the provider's history, and a bar that
/// opened before it has closed.
fn settled_end(kind: EventKind, now: Timestamp) -> Timestamp {
    let open = match kind {
        EventKind::Bar(interval) => longest(interval),
        EventKind::Trade | EventKind::Quote => Duration::ZERO,
    };
    let unsettled = i64::try_from((HISTORY_LAG + open).as_nanos()).unwrap_or(i64::MAX);
    Timestamp(now.0.saturating_sub(unsettled))
}

/// The longest a bar of `interval` stays open. A day is 25 hours long when
/// summer time ends.
const fn longest(interval: BarInterval) -> Duration {
    match interval {
        BarInterval::OneSecond => Duration::from_secs(1),
        BarInterval::OneMinute => Duration::from_mins(1),
        BarInterval::FiveMinute => Duration::from_mins(5),
        BarInterval::FifteenMinute => Duration::from_mins(15),
        BarInterval::OneHour => Duration::from_hours(1),
        BarInterval::OneDay => Duration::from_hours(25),
    }
}

/// Largest data-event `source_ts` of a fetch, clamped to `[f, t]`; `f` when
/// no data events arrived. The end of what a fetch that may have stopped
/// short confirmed: one that failed, or one at the live edge, whose history
/// endpoint may lag the live feed. It may have stopped between two events of
/// its last instant, so that instant is not confirmed.
fn confirmed_prefix_end(max_data_ts: Option<Timestamp>, f: Timestamp, t: Timestamp) -> Timestamp {
    max_data_ts.map_or(f, |m| m.clamp(f, t))
}

/// What a failed fetch or cache read of `[f, to)` did not confirm: from the
/// end of its confirmed prefix ([`confirmed_prefix_end`], its last instant
/// received included) to `to`.
fn unconfirmed(max_data_ts: Option<Timestamp>, f: Timestamp, to: Timestamp) -> GapSpan {
    GapSpan::new(confirmed_prefix_end(max_data_ts, f, to), to)
}

/// Partition `[from, to)` into ordered, disjoint segments. `gaps` are the
/// uncovered subranges (ordered, disjoint, within `[from, to)`) as reported by
/// `cache`'s [`HistoricalCache::gaps`]; everything between them is covered by
/// it. Zero-width pieces are never emitted.
fn tile(
    from: Timestamp,
    to: Timestamp,
    gaps: &[GapSpan],
    cache: &Arc<dyn HistoricalCache>,
) -> Vec<Segment> {
    let mut out = Vec::with_capacity(gaps.len() * 2 + 1);
    let mut cursor = from;
    for g in gaps {
        let g_from = g.from_source_ts;
        let g_to = g.to_source_ts;
        if g_from > cursor {
            out.push(Segment::Covered {
                from: cursor,
                to: g_from,
                cache: Arc::clone(cache),
            });
        }
        if g_to > g_from {
            out.push(Segment::Gap {
                from: g_from,
                to: g_to,
            });
        }
        cursor = cursor.max(g_to);
    }
    if cursor < to {
        out.push(Segment::Covered {
            from: cursor,
            to,
            cache: Arc::clone(cache),
        });
    }
    out
}

/// A loss a ring owes its consumer: one `Gap`.
struct Loss {
    /// The span lost, `None` once any of the loss was of unknown span.
    span: Option<GapSpan>,
}

impl Widen for Loss {
    fn widen(&mut self, more: Self) {
        widen(&mut self.span, more.span);
    }
}

/// What [`SeamRing`] reads of an event it holds.
impl Unnumbered {
    /// The event's control, if it is one.
    fn control_kind(&self) -> Option<&ControlKind> {
        match self {
            Unnumbered::Control { kind, .. } => Some(kind),
            Unnumbered::Data(_) => None,
        }
    }

    /// A data event's `source_ts`; `None` for a control.
    fn data_source_ts(&self) -> Option<Timestamp> {
        match self {
            Unnumbered::Data(data) => Some(data.source_ts()),
            Unnumbered::Control { .. } => None,
        }
    }

    /// The event's control, if it is one, taken out of it.
    fn into_control(self) -> Option<Control> {
        match self {
            Unnumbered::Control { at, kind } => Some(Control { at, kind }),
            Unnumbered::Data(_) => None,
        }
    }

    /// The state this event holds, if it is a [`ControlKind::Stream`].
    fn held_state(&self) -> Option<SubscriptionState> {
        match self.control_kind()? {
            ControlKind::Stream { state, .. } => Some(*state),
            _ => None,
        }
    }
}

/// A backfill's pending ring: the live arrivals it holds until the seam
/// flush, by the contract of [`crate::resume`]. It is a bounded FIFO that
/// evicts its oldest event when full and owes the loss that eviction makes.
/// It holds each state where it arrived and never evicts one: a state that an eviction of data reaches is
/// owed ahead of what the ring still holds, so data goes out under the state
/// it arrived under, and a state is never taken from the stream or from a
/// later joiner. Its events are numbered
/// at the flush, which skips the slots of the data it evicted.
struct SeamRing {
    capacity: usize,
    buf: std::collections::VecDeque<Unnumbered>,
    /// The pending loss, once an eviction lost data or a `Gap`, and the
    /// state owed ahead of what is held.
    pending: GapAndState<Loss, Control>,
    /// States held in the ring; they do not count against its capacity.
    states: usize,
    /// How many evicted data events the pending loss covers: the evicted
    /// data consumed no `seq` at push, so the flush skips its slots.
    lost: usize,
    /// Evicted events the pending loss covers, data and `Gap`s, since the
    /// flush began; `None` before it does.
    lost_in_flush: Option<usize>,
}

/// What a [`SeamRing`] hands out next.
enum SeamPopped {
    /// The loss so far: its span, `None` when not known, and how many data
    /// events it covers.
    Loss { span: Option<GapSpan>, lost: usize },
    /// An event, owed or held.
    Event(Unnumbered),
}

impl SeamRing {
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            buf: std::collections::VecDeque::new(),
            pending: GapAndState::default(),
            states: 0,
            lost: 0,
            lost_in_flush: None,
        }
    }

    /// Buffer `ev`, evicting the oldest event that is not a state when full.
    /// Returns whether it did. A state is held where it arrives (see
    /// [`Self::hold_state`]); the states evicted ahead of the evicted event
    /// are owed. Neither counts.
    fn push(&mut self, ev: Unnumbered) -> bool {
        if ev.held_state().is_some() {
            self.hold_state(ev);
            return false;
        }
        let full = self.buf.len() - self.states == self.capacity;
        let evicted = if full { self.evict() } else { None };
        let dropped = evicted.is_some();
        if let Some(evicted) = evicted {
            self.note_drop(&evicted);
        }
        self.buf.push_back(ev);
        dropped
    }

    /// Evict the oldest event that is not a state. Each older state comes out
    /// of the ring and is owed ahead of what it holds rather than lost.
    fn evict(&mut self) -> Option<Unnumbered> {
        while let Some(ev) = self.buf.pop_front() {
            if ev.held_state().is_none() {
                return Some(ev);
            }
            self.states -= 1;
            if let Some(control) = ev.into_control() {
                self.pending.owe_state(control);
            }
        }
        None
    }

    /// Extend the pending loss over an evicted event and count it. Data events
    /// count via their `source_ts`; an evicted `ControlKind::Gap` contributes
    /// its embedded span (it carries real loss accounting — eviction must not
    /// erase it), and one of unknown span makes the whole pending span
    /// unknown. Other controls are skipped: their wall-clock `source_ts` would
    /// skew the market-data span.
    fn note_drop(&mut self, ev: &Unnumbered) {
        let span = if let Some(ControlKind::Gap { span, .. }) = ev.control_kind() {
            span.clone()
        } else {
            let Some(ts) = ev.data_source_ts() else {
                return;
            };
            self.lost += 1;
            Some(GapSpan::new(ts, Timestamp(ts.0.saturating_add(1))))
        };
        self.pending.owe_gap(Loss { span });
        self.count_flush_loss();
    }

    fn count_flush_loss(&mut self) {
        if let Some(lost) = &mut self.lost_in_flush {
            *lost += 1;
        }
    }

    /// Hold `ev`, a state, where it arrived ([`crate::resume`]), so the data
    /// after it goes out under it. A state with nothing held after it folds
    /// into the next, an `Ended` included (a session never spans an end, so
    /// nothing follows a held `Ended`); a held `Gap` or data after a state
    /// keeps that state.
    fn hold_state(&mut self, ev: Unnumbered) {
        match self.buf.back_mut() {
            None => {
                if let Some(control) = ev.into_control() {
                    self.pending.owe_state(control);
                }
            }
            Some(last) if last.held_state().is_some() => *last = ev,
            Some(_) => {
                self.buf.push_back(ev);
                self.states += 1;
            }
        }
    }

    /// Evicted data events the pending loss covers.
    #[cfg(test)]
    fn lost(&self) -> usize {
        self.lost
    }

    /// Start counting the loss of the flush.
    fn begin_flush(&mut self) {
        self.lost_in_flush = Some(0);
    }

    /// Whether the flush has lost a whole ring.
    fn flush_outrun(&self) -> bool {
        self.lost_in_flush.is_some_and(|lost| lost >= self.capacity)
    }

    /// The next thing to hand out: the loss and the owed state in
    /// [`GapAndState`]'s order, then the oldest event held.
    fn pop(&mut self) -> Option<SeamPopped> {
        match self.pending.take_next() {
            Some(Next::Gap(Loss { span })) => {
                let lost = std::mem::take(&mut self.lost);
                return Some(SeamPopped::Loss { span, lost });
            }
            Some(Next::State(Control { at, kind })) => {
                return Some(SeamPopped::Event(Unnumbered::Control { at, kind }));
            }
            None => {}
        }
        let ev = self.buf.pop_front()?;
        if ev.held_state().is_some() {
            self.states -= 1;
        }
        Some(SeamPopped::Event(ev))
    }

    /// No event, no owed state and no loss left to report.
    fn is_drained(&self) -> bool {
        self.buf.is_empty() && self.pending.is_empty()
    }

    #[cfg(test)]
    #[allow(
        clippy::option_option,
        reason = "the outer `Option` is whether a loss is pending, the inner whether its span is known"
    )]
    fn into_parts(
        self,
    ) -> (
        Option<Option<GapSpan>>,
        std::collections::VecDeque<Unnumbered>,
    ) {
        (self.pending.into_gap().map(|loss| loss.span), self.buf)
    }
}

/// Provider-local message for a failed fetch, as the provider's notice and
/// history surface record it. Both belong to the provider already, so
/// `Error::Provider`'s `provider {id}: …` Display prefix would duplicate it —
/// strip it down to the inner message. Other error variants keep their full
/// Display.
fn provider_error_message(e: &Error) -> String {
    match e {
        Error::Provider { message, .. } | Error::ProviderRefused { message, .. } => message.clone(),
        Error::ProviderDisabled { .. } => "provider disabled".to_string(),
        Error::Unauthenticated { message, .. } => format!("unauthenticated: {message}"),
        other => other.to_string(),
    }
}

/// An event the session has taken in but not yet numbered: a provider's data,
/// or a control, which takes no `seq`. It is held as one along every path to
/// the delivery order (the live loop, a backfill's pending ring, a history
/// fetch, a cache replay, the seed) until [`Controller::stamp`] gives data its
/// subscription's next `seq`, through [`Self::numbered`], the only place the
/// session builds a data [`MarketEvent`]; a control goes out as it is.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Unnumbered {
    /// A trade, quote or bar.
    Data(ProviderData),
    /// A control, with the time it was raised.
    Control { at: Timestamp, kind: ControlKind },
}

impl Unnumbered {
    /// A control the session raises at `at`.
    fn control(at: Timestamp, kind: ControlKind) -> Self {
        Self::Control { at, kind }
    }

    /// An event a cache replays, without the `seq` it was stored with: the
    /// session numbers it in its own delivery order. `None` for an event of
    /// no kind the session numbers.
    fn replayed(ev: MarketEvent) -> Option<Self> {
        Some(match ev {
            MarketEvent::Trade(t) => Self::Data(ProviderData::Trade(ProviderTrade {
                instrument: t.instrument,
                source_ts: t.source_ts,
                rx_ts: t.rx_ts,
                price: t.price,
                size: t.size,
            })),
            MarketEvent::Quote(q) => Self::Data(ProviderData::Quote(ProviderQuote {
                instrument: q.instrument,
                source_ts: q.source_ts,
                rx_ts: q.rx_ts,
                bid: q.bid,
                bid_size: q.bid_size,
                ask: q.ask,
                ask_size: q.ask_size,
            })),
            MarketEvent::Bar(b) => Self::Data(ProviderData::Bar(ProviderBar {
                instrument: b.instrument,
                interval: b.interval,
                source_ts: b.source_ts,
                rx_ts: b.rx_ts,
                open: b.open,
                high: b.high,
                low: b.low,
                close: b.close,
                volume: b.volume,
            })),
            MarketEvent::Control(c) => Self::Control {
                at: c.at,
                kind: c.kind,
            },
            _ => return None,
        })
    }

    /// `data`, numbered `seq` in its subscription's order.
    pub(crate) fn numbered(data: ProviderData, seq: Seq) -> MarketEvent {
        match data {
            ProviderData::Trade(t) => MarketEvent::Trade(Trade {
                instrument: t.instrument,
                source_ts: t.source_ts,
                rx_ts: t.rx_ts,
                seq,
                price: t.price,
                size: t.size,
            }),
            ProviderData::Quote(q) => MarketEvent::Quote(Quote {
                instrument: q.instrument,
                source_ts: q.source_ts,
                rx_ts: q.rx_ts,
                seq,
                bid: q.bid,
                bid_size: q.bid_size,
                ask: q.ask,
                ask_size: q.ask_size,
            }),
            ProviderData::Bar(b) => MarketEvent::Bar(Bar {
                instrument: b.instrument,
                interval: b.interval,
                source_ts: b.source_ts,
                rx_ts: b.rx_ts,
                seq,
                open: b.open,
                high: b.high,
                low: b.low,
                close: b.close,
                volume: b.volume,
            }),
        }
    }
}

/// Fetched history as the [`HistoricalCache`] stores it. The cache keeps no
/// `seq` of the session's: every event is stored at `Seq(0)`, and the session
/// numbers each one afresh when it replays it.
fn cache_records(batch: Vec<ProviderData>) -> Vec<MarketEvent> {
    batch
        .into_iter()
        .map(|data| Unnumbered::numbered(data, Seq(0)))
        .collect()
}

/// What the session delivers of a provider's event on the live sink of
/// `subscription`, received at `at`, beside the state it folds into: data as
/// it is, and a provider's gap as the subscription's `Gap`, stamped `at`. A
/// provider's error is a notice of its health, folded at receipt
/// ([`Referrers::note_provider_arrival`]), and every other event is the
/// subscription's state alone.
fn admitted(subscription: SubscriptionRef, ev: ProviderEvent, at: Timestamp) -> Option<Unnumbered> {
    match ev {
        ProviderEvent::Data(data) => Some(Unnumbered::Data(data)),
        ProviderEvent::Gap { span } => Some(Unnumbered::control(
            at,
            ControlKind::Gap {
                subscription,
                span: Some(span),
            },
        )),
        ProviderEvent::Connected
        | ProviderEvent::Disconnected { .. }
        | ProviderEvent::Subscription { .. }
        | ProviderEvent::SubscribeFailed { .. }
        | ProviderEvent::DataState { .. }
        | ProviderEvent::Error { .. } => None,
    }
}

/// Check that a backfill `asked` for has something to fetch.
///
/// # Errors
///
/// [`Error::BackfillFromNotInPast`] when it starts at or past the live edge.
fn check_backfill_start(asked: Asked) -> Result<()> {
    match asked {
        Asked::Live(scope) => BackfillWindow::of(scope, wall_clock_ts()).map(|_| ()),
        Asked::Range => Ok(()),
    }
}

/// A backfill's non-empty history range `[from, edge)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BackfillWindow {
    from: Timestamp,
    edge: Timestamp,
}

impl BackfillWindow {
    fn of(scope: LiveScope, edge: Timestamp) -> Result<Option<Self>> {
        let Some(from) = scope.backfill_from() else {
            return Ok(None);
        };
        if from >= edge {
            return Err(Error::BackfillFromNotInPast { from, edge });
        }
        Ok(Some(Self { from, edge }))
    }
}

/// The backfill window of a subscribe the provider confirmed at `edge`. A
/// window that cannot exist undoes the subscribe by closing it.
///
/// # Errors
///
/// [`Error::BackfillFromNotInPast`] when the start is at or past `edge`.
async fn confirmed_window(
    scope: LiveScope,
    edge: Timestamp,
    live: Box<dyn LiveSubscription>,
    instrument: &Instrument,
    kind: EventKind,
    accounting: &ProviderAccounting,
) -> Result<(Box<dyn LiveSubscription>, Option<BackfillWindow>)> {
    match BackfillWindow::of(scope, edge) {
        Ok(backfill) => Ok((live, backfill)),
        Err(e) => {
            release_live(live, instrument, kind, accounting).await;
            Err(e)
        }
    }
}

/// Why a creator's open failed: the provider failed to start or subscribe,
/// or the confirmed subscribe left no backfill window.
#[derive(Debug)]
enum OpenFailed {
    /// The provider's failure, its live start's (converted from a
    /// [`StartError`](datamancer_core::StartError), every variant of which is
    /// one of [`SubscribeError`]'s) or its subscribe's.
    Provider(SubscribeError),
    /// The window's error, after the subscribe was undone: the caller's
    /// backfill start, not the provider's to report.
    Window(Error),
}

impl OpenFailed {
    /// The failure a subscriber queued to join the session is told: the
    /// provider's, the same the creator is told, rather than that the
    /// session closed. A window that cannot exist is the creator's own
    /// backfill start, so a joiner is told none, finds the session closed
    /// and retries, as it does when the creator is cancelled.
    fn joiners_failure(&self) -> Option<&SubscribeError> {
        match self {
            Self::Provider(failure) => Some(failure),
            Self::Window(_) => None,
        }
    }

    /// The error the creator is told, naming the session's pair.
    fn into_error(self, subscription: &SubscriptionRef) -> Error {
        match self {
            Self::Provider(failure) => failure.into_error(subscription),
            Self::Window(error) => error,
        }
    }
}

/// Start `provider`'s live connection onto `sink`, subscribe it to the pair
/// and work out the backfill window at the confirmed live edge. A refused
/// subscribe has consumed the handle, so nothing is left to release.
async fn open_live(
    provider: &dyn Provider,
    sink: mpsc::Sender<ProviderEvent>,
    instrument: &Instrument,
    kind: EventKind,
    scope: LiveScope,
    accounting: &ProviderAccounting,
) -> std::result::Result<(Box<dyn LiveSubscription>, Option<BackfillWindow>), OpenFailed> {
    accounting.record_live_start();
    let live = provider
        .start_live(sink)
        .await
        .map_err(|e| OpenFailed::Provider(e.into()))?;
    accounting.record_subscribe(&SubscriptionRef {
        instrument: instrument.clone(),
        kind,
    });
    let live = live
        .subscribe(instrument.clone(), kind)
        .await
        .map_err(OpenFailed::Provider)?;
    let live_edge = wall_clock_ts();
    accounting.record_live_outcome(SurfaceOutcome::ok(live_edge));
    confirmed_window(scope, live_edge, live, instrument, kind, accounting)
        .await
        .map_err(OpenFailed::Window)
}

/// A creator's open, the subscription it holds and the pair's turn.
type Opened = (
    Box<dyn LiveSubscription>,
    Option<BackfillWindow>,
    OwnedMutexGuard<()>,
);

/// A creator's [`open_live`], run on its own task that holds the pair's turn
/// throughout. A creator cancelled mid-open leaves the open running: the
/// subscription it gets is closed, and only then is the turn let go, so the
/// pair's next open never reaches the provider before that close.
struct PendingOpen {
    outcome: oneshot::Receiver<std::result::Result<Opened, OpenFailed>>,
    key: (Instrument, EventKind),
    accounting: Arc<ProviderAccounting>,
}

impl PendingOpen {
    fn spawn(
        provider: Arc<dyn Provider>,
        sink: mpsc::Sender<ProviderEvent>,
        key: (Instrument, EventKind),
        scope: LiveScope,
        accounting: Arc<ProviderAccounting>,
        turn: OwnedMutexGuard<()>,
    ) -> Self {
        let (tx, outcome) = oneshot::channel();
        tokio::spawn({
            let (instrument, kind) = key.clone();
            let accounting = Arc::clone(&accounting);
            async move {
                let opened = open_live(
                    provider.as_ref(),
                    sink,
                    &instrument,
                    kind,
                    scope,
                    &accounting,
                )
                .await
                .map(|(live, backfill)| (live, backfill, turn));
                if let Err(Ok((live, _, turn))) = tx.send(opened) {
                    release_live(live, &instrument, kind, &accounting).await;
                    drop(turn);
                }
            }
        });
        Self {
            outcome,
            key,
            accounting,
        }
    }

    async fn outcome(mut self) -> std::result::Result<Opened, OpenFailed> {
        (&mut self.outcome).await.unwrap_or_else(|_| {
            Err(OpenFailed::Provider(SubscribeError::Provider {
                message: "the provider's open did not answer".to_string(),
            }))
        })
    }
}

impl Drop for PendingOpen {
    /// An outcome the creator never took is released as the task would have.
    fn drop(&mut self) {
        self.outcome.close();
        if let Ok(Ok((live, _, turn))) = self.outcome.try_recv()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let (instrument, kind) = self.key.clone();
            let accounting = Arc::clone(&self.accounting);
            runtime.spawn(async move {
                release_live(live, &instrument, kind, &accounting).await;
                drop(turn);
            });
        }
    }
}

/// Close `live`, ending its pair, noting when it had already closed.
async fn release_live(
    live: Box<dyn LiveSubscription>,
    instrument: &Instrument,
    kind: EventKind,
    accounting: &ProviderAccounting,
) {
    accounting.record_unsubscribe(&SubscriptionRef {
        instrument: instrument.clone(),
        kind,
    });
    match live.close().await {
        CloseOutcome::Released => {}
        CloseOutcome::AlreadyClosed => {
            tracing::debug!(%instrument, ?kind, "release after the provider closed");
        }
    }
}

fn check_persistence(
    options: PersistenceOptions,
    cache: Option<&Arc<dyn HistoricalCache>>,
    tap_log: Option<&Arc<dyn TapLog>>,
) -> Result<()> {
    if (options.uses_cache() && cache.is_none()) || (options.write_tap_log && tap_log.is_none()) {
        return Err(Error::PersistenceRequired);
    }
    Ok(())
}

/// Widen `span` over `more`. A loss of unknown span makes the whole span
/// unknown.
pub(crate) fn widen(span: &mut Option<GapSpan>, more: Option<GapSpan>) {
    *span = match (span.take(), more) {
        (Some(mut span), Some(more)) => {
            span.from_source_ts = span.from_source_ts.min(more.from_source_ts);
            span.to_source_ts = span.to_source_ts.max(more.to_source_ts);
            Some(span)
        }
        _ => None,
    };
}

pub(crate) fn wall_clock_ts() -> Timestamp {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| {
        #[allow(
            clippy::cast_possible_truncation,
            reason = "i64 nanos since epoch representable until year 2262"
        )]
        let n = d.as_nanos() as i64;
        n
    });
    Timestamp(nanos)
}

// ---------------------------------------------------------------------------
// Reconnect policy (the backoff a streaming provider's task waits out).
// ---------------------------------------------------------------------------

/// The backoff a streaming provider waits out between failures: a ladder
/// that starts at [`initial`](Self::initial), doubles after each failure up
/// to [`max`](Self::max), and starts over once a connection has stayed up
/// [`steady_after`](Self::steady_after) with nothing left to retry. A
/// connection that drops sooner keeps the ladder climbing.
///
/// Built from the [`Default`] by setters, each naming the value it sets:
/// [`with_initial`](Self::with_initial), [`with_max`](Self::with_max),
/// [`with_jitter`](Self::with_jitter) and
/// [`with_steady_after`](Self::with_steady_after). Each duration setter
/// raises its value to [`MIN_BACKOFF`](Self::MIN_BACKOFF), so no wait and no
/// threshold is shorter. The maximum caps every wait, the first included:
/// an initial wait above the maximum is read as the maximum, whichever was
/// set first. The accessors return the values in effect.
///
/// ```
/// use std::time::Duration;
/// use datamancer::ReconnectPolicy;
///
/// let policy = ReconnectPolicy::default()
///     .with_initial(Duration::ZERO)
///     .with_max(Duration::from_secs(10))
///     .with_jitter(false)
///     .with_steady_after(Duration::from_secs(60));
/// assert_eq!(policy.initial(), ReconnectPolicy::MIN_BACKOFF);
/// assert_eq!(policy.max(), Duration::from_secs(10));
/// assert_eq!(policy.steady_after(), Duration::from_secs(60));
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReconnectPolicy {
    /// The initial wait as set, floored; [`Self::initial`] caps it at the
    /// maximum.
    initial: Duration,
    max: Duration,
    jitter: bool,
    /// The threshold as set, floored; `None` follows the maximum.
    steady_after: Option<Duration>,
}

impl ReconnectPolicy {
    /// The shortest wait between one failure and the next try: a smaller
    /// initial wait, maximum or held threshold given to a setter is raised
    /// to it, and a jittered wait is never below it.
    pub const MIN_BACKOFF: Duration = Duration::from_millis(100);

    /// The first wait, and the one the ladder starts over at. Raised to
    /// [`MIN_BACKOFF`](Self::MIN_BACKOFF) when below it; read as the
    /// maximum while above it, whichever of the two is set first. The
    /// [`Default`] value unless set.
    ///
    /// # Arguments
    ///
    /// * `initial` - the first wait.
    #[must_use]
    pub fn with_initial(self, initial: Duration) -> Self {
        Self {
            initial: initial.max(Self::MIN_BACKOFF),
            ..self
        }
    }

    /// The longest wait, which caps every one, the first included. Raised
    /// to [`MIN_BACKOFF`](Self::MIN_BACKOFF) when below it. The
    /// [`Default`] value unless set.
    ///
    /// # Arguments
    ///
    /// * `max` - the longest wait.
    #[must_use]
    pub fn with_max(self, max: Duration) -> Self {
        Self {
            max: max.max(Self::MIN_BACKOFF),
            ..self
        }
    }

    /// Whether each wait is a uniform pick between
    /// [`MIN_BACKOFF`](Self::MIN_BACKOFF) and the ladder's current wait
    /// rather than the whole of it, so providers that failed together do
    /// not all retry together. On unless turned off.
    ///
    /// # Arguments
    ///
    /// * `jitter` - whether each wait is jittered.
    #[must_use]
    pub fn with_jitter(self, jitter: bool) -> Self {
        Self { jitter, ..self }
    }

    /// How long a connection must stay up, with nothing left to retry,
    /// before the ladder starts over at the initial wait. The maximum
    /// unless set: a link that outlives the longest wait has proven itself,
    /// where a shorter threshold lets a server that drops soon after each
    /// connect keep the waits near the initial one. A threshold set here
    /// stays fixed when the maximum changes later; only an unset one
    /// follows the maximum.
    ///
    /// A threshold below [`MIN_BACKOFF`](Self::MIN_BACKOFF), zero included,
    /// is raised to it, as the waits are: a zero threshold would count
    /// every connect as held at once and the ladder would never climb.
    ///
    /// # Arguments
    ///
    /// * `steady_after` - how long a connection must stay up to have held.
    #[must_use]
    pub fn with_steady_after(self, steady_after: Duration) -> Self {
        Self {
            steady_after: Some(steady_after.max(Self::MIN_BACKOFF)),
            ..self
        }
    }

    /// The first wait, and the one the ladder starts over at: the initial
    /// wait as set, capped at the maximum.
    #[must_use]
    pub fn initial(&self) -> Duration {
        self.initial.min(self.max)
    }

    /// The longest wait, which caps every one.
    #[must_use]
    pub fn max(&self) -> Duration {
        self.max
    }

    /// Whether the waits are jittered; see [`with_jitter`](Self::with_jitter).
    #[must_use]
    pub fn jitter(&self) -> bool {
        self.jitter
    }

    /// How long a connection must stay up before the ladder starts over;
    /// see [`with_steady_after`](Self::with_steady_after).
    #[must_use]
    pub fn steady_after(&self) -> Duration {
        self.steady_after.unwrap_or(self.max)
    }
}

impl Default for ReconnectPolicy {
    /// From half a second up to 30 seconds, with jitter, starting over once
    /// a connection has stayed up 30 seconds.
    fn default() -> Self {
        Self {
            initial: Duration::from_millis(500),
            max: Duration::from_secs(30),
            jitter: true,
            steady_after: None,
        }
    }
}

#[cfg(test)]
mod reconnect_policy_tests {
    use super::ReconnectPolicy;
    use std::time::Duration;

    /// The default is half a second up to 30 seconds, jittered, starting
    /// over once a link has stayed up the maximum.
    #[test]
    fn the_default_policy() {
        let policy = ReconnectPolicy::default();
        assert_eq!(policy.initial(), Duration::from_millis(500));
        assert_eq!(policy.max(), Duration::from_secs(30));
        assert!(policy.jitter());
        assert_eq!(policy.steady_after(), Duration::from_secs(30));
    }

    /// Each wait is raised to the floor by its own setter.
    #[test]
    fn each_wait_is_floored_as_it_is_set() {
        let floor = ReconnectPolicy::MIN_BACKOFF;
        let floored = ReconnectPolicy::default()
            .with_initial(Duration::ZERO)
            .with_max(Duration::ZERO);
        assert_eq!(floored.initial(), floor);
        assert_eq!(floored.max(), floor);
        let below = Duration::from_millis(99);
        assert_eq!(
            ReconnectPolicy::default().with_initial(below).initial(),
            floor
        );
        assert_eq!(ReconnectPolicy::default().with_max(below).max(), floor);
    }

    /// An initial wait above the maximum reads as the maximum, whichever
    /// is set first, and the unset threshold follows the maximum.
    #[test]
    fn the_maximum_caps_the_initial_wait_in_either_setter_order() {
        let initial_first = ReconnectPolicy::default()
            .with_initial(Duration::from_secs(5))
            .with_max(Duration::from_secs(1));
        let max_first = ReconnectPolicy::default()
            .with_max(Duration::from_secs(1))
            .with_initial(Duration::from_secs(5));
        for policy in [initial_first, max_first] {
            assert_eq!(policy.initial(), Duration::from_secs(1));
            assert_eq!(policy.max(), Duration::from_secs(1));
            assert_eq!(policy.steady_after(), Duration::from_secs(1));
        }
        assert_eq!(initial_first, max_first);
    }

    /// Two policies compare equal exactly when they stay equal through the
    /// same later setter: equality is over what is stored, not over the
    /// values in effect, which a later maximum can tell apart.
    #[test]
    fn equality_survives_a_later_setter() {
        let base = ReconnectPolicy::default();
        let pairs = [
            (
                base.with_initial(Duration::from_secs(5))
                    .with_max(Duration::from_secs(1)),
                base.with_initial(Duration::from_secs(1))
                    .with_max(Duration::from_secs(1)),
                Duration::from_secs(10),
            ),
            (
                base.with_steady_after(Duration::from_secs(30)),
                base,
                Duration::from_mins(1),
            ),
            (
                base.with_initial(Duration::from_secs(5))
                    .with_max(Duration::from_secs(1)),
                base.with_max(Duration::from_secs(1))
                    .with_initial(Duration::from_secs(5)),
                Duration::from_secs(10),
            ),
        ];
        for (a, b, later_max) in pairs {
            assert_eq!(
                a == b,
                a.with_max(later_max) == b.with_max(later_max),
                "{a:?} and {b:?} through with_max({later_max:?})"
            );
        }
        assert_eq!(pairs[2].0, pairs[2].1);
    }

    /// A maximum raised after a lower one frees an initial wait it capped:
    /// the cap is read, not written.
    #[test]
    fn a_raised_maximum_frees_the_initial_wait() {
        let policy = ReconnectPolicy::default()
            .with_initial(Duration::from_secs(5))
            .with_max(Duration::from_secs(1))
            .with_max(Duration::from_secs(10));
        assert_eq!(policy.initial(), Duration::from_secs(5));
    }

    /// The held threshold takes the same floor as the waits: zero and
    /// values below it read back as the floor, others as given.
    #[test]
    fn the_held_threshold_is_floored_too() {
        let base = ReconnectPolicy::default();
        let floor = ReconnectPolicy::MIN_BACKOFF;
        assert_eq!(base.with_steady_after(Duration::ZERO).steady_after(), floor);
        let below = Duration::from_millis(99);
        assert_eq!(base.with_steady_after(below).steady_after(), floor);
        assert_eq!(base.with_steady_after(floor).steady_after(), floor);
        let above = Duration::from_secs(7);
        assert_eq!(base.with_steady_after(above).steady_after(), above);
    }
}

#[cfg(test)]
mod tile_tests {
    use std::sync::Arc;

    use super::Segment;
    use async_trait::async_trait;
    use datamancer_core::{
        CacheCoverage, CacheKey, GapSpan, HistoricalCache, MarketEvent, ReplaySource, Result,
        Timestamp,
    };

    /// The cache a covered segment names; tiling asks nothing of it.
    struct Unasked;

    #[async_trait]
    impl HistoricalCache for Unasked {
        async fn lookup(&self, _key: &CacheKey) -> Result<Option<CacheCoverage>> {
            unreachable!("tiling asks nothing")
        }
        async fn gaps(&self, _key: &CacheKey) -> Result<Vec<GapSpan>> {
            unreachable!("tiling asks nothing")
        }
        async fn store(&self, _key: &CacheKey, _events: &[MarketEvent]) -> Result<()> {
            unreachable!("tiling asks nothing")
        }
        fn as_replay_source(&self, _key: CacheKey) -> Box<dyn ReplaySource> {
            unreachable!("tiling asks nothing")
        }
    }

    fn tile(from: Timestamp, to: Timestamp, gaps: &[GapSpan]) -> Vec<Segment> {
        let cache: Arc<dyn HistoricalCache> = Arc::new(Unasked);
        super::tile(from, to, gaps, &cache)
    }

    fn gap(a: i64, b: i64) -> GapSpan {
        GapSpan::new(Timestamp(a), Timestamp(b))
    }

    fn segs(v: &[Segment]) -> Vec<(char, i64, i64)> {
        v.iter()
            .map(|s| match *s {
                Segment::Covered { from, to, .. } => ('C', from.0, to.0),
                Segment::Gap { from, to } => ('G', from.0, to.0),
            })
            .collect()
    }

    #[test]
    fn no_gaps_is_one_covered_segment() {
        let t = tile(Timestamp(0), Timestamp(100), &[]);
        assert_eq!(segs(&t), vec![('C', 0, 100)]);
    }

    #[test]
    fn whole_range_gap_is_one_gap_segment() {
        let t = tile(Timestamp(0), Timestamp(100), &[gap(0, 100)]);
        assert_eq!(segs(&t), vec![('G', 0, 100)]);
    }

    #[test]
    fn leading_trailing_and_middle_gaps_interleave() {
        // covered [10,20) and [40,50); gaps [0,10),[20,40),[50,60)
        let t = tile(
            Timestamp(0),
            Timestamp(60),
            &[gap(0, 10), gap(20, 40), gap(50, 60)],
        );
        assert_eq!(
            segs(&t),
            vec![
                ('G', 0, 10),
                ('C', 10, 20),
                ('G', 20, 40),
                ('C', 40, 50),
                ('G', 50, 60)
            ]
        );
    }

    #[test]
    fn gap_flush_with_start_emits_no_empty_covered() {
        // gap begins exactly at `from`: no zero-width Covered prefix.
        let t = tile(Timestamp(0), Timestamp(30), &[gap(0, 10)]);
        assert_eq!(segs(&t), vec![('G', 0, 10), ('C', 10, 30)]);
    }

    #[test]
    fn gap_flush_with_end_emits_no_empty_covered() {
        // gap ends exactly at `to`: no zero-width Covered suffix.
        let t = tile(Timestamp(0), Timestamp(30), &[gap(20, 30)]);
        assert_eq!(segs(&t), vec![('C', 0, 20), ('G', 20, 30)]);
    }
}

#[cfg(test)]
mod prefix_tests {
    use super::{confirmed_prefix_end, settled_end, unconfirmed};
    use datamancer_core::{BarInterval, EventKind, GapSpan, Timestamp};

    const F: Timestamp = Timestamp(0);
    const T: Timestamp = Timestamp(1000);

    #[test]
    fn a_fetch_that_may_stop_short_leaves_its_last_instant_unconfirmed() {
        assert_eq!(
            confirmed_prefix_end(Some(Timestamp(200)), F, T),
            Timestamp(200)
        );
        assert_eq!(confirmed_prefix_end(None, F, T), F);
        assert_eq!(
            unconfirmed(Some(Timestamp(200)), F, T),
            GapSpan::new(Timestamp(200), T)
        );
        assert_eq!(unconfirmed(None, F, T), GapSpan::new(F, T));
    }

    #[test]
    fn a_bar_settles_once_it_has_closed_and_reached_history() {
        let minute = 60_000_000_000;
        let now = Timestamp(3_000 * minute);
        for (kind, minutes) in [
            (EventKind::Trade, 1),
            (EventKind::Bar(BarInterval::OneMinute), 2),
            (EventKind::Bar(BarInterval::OneHour), 61),
            (EventKind::Bar(BarInterval::OneDay), 25 * 60 + 1),
        ] {
            assert_eq!(
                settled_end(kind, now),
                Timestamp(now.0 - minutes * minute),
                "{kind:?}"
            );
        }
    }
}

#[cfg(test)]
mod ring_tests {
    use super::{SeamPopped, SeamRing, Unnumbered};
    use datamancer_core::{
        Control, ControlKind, Instrument, MarketEvent, Price, ProviderId, Seq, Timestamp, Trade,
    };

    fn trade(ts: i64) -> MarketEvent {
        stamped_trade(ts, 0)
    }

    fn stamped_trade(ts: i64, seq: u64) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("t"), "X"),
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(ts),
            seq: Seq(seq),
            price: Price::from_f64_round(1.0),
            size: datamancer_core::Quantity::from_units(1),
        })
    }

    fn control(ts: i64) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(ts),
            kind: ControlKind::SessionClosing,
        })
    }

    fn gap_control(ts: i64, from: i64, to: i64) -> MarketEvent {
        use datamancer_core::GapSpan;
        MarketEvent::Control(Control {
            at: Timestamp(ts),
            kind: ControlKind::Gap {
                subscription: datamancer_core::SubscriptionRef {
                    instrument: Instrument::from_static(ProviderId::from_static("t"), "X"),
                    kind: datamancer_core::EventKind::Trade,
                },
                span: Some(GapSpan::new(Timestamp(from), Timestamp(to))),
            },
        })
    }

    #[test]
    fn under_capacity_keeps_everything_with_no_span() {
        let mut ring = seam(4);
        for ts in [100, 200, 300] {
            ring.push(un(trade(ts)));
        }
        let (dropped, events) = ring.into_parts();
        assert!(dropped.is_none());
        assert_eq!(tags(&events), vec![100, 200, 300]);
    }

    /// The seam ring counts every print it evicts, so its flush skips their
    /// slots.
    #[test]
    fn a_seam_ring_counts_every_evicted_print() {
        let mut ring = seam(2);
        for ts in [100, 200, 300, 400] {
            ring.push(un(trade(ts)));
        }
        assert_eq!(ring.lost(), 2, "every evicted print is counted");
        let (dropped, events) = ring.into_parts();
        // 100 and 200 evicted; half-open span keeps 200 inside.
        let span = dropped.flatten().expect("overflow must record a span");
        assert_eq!(span.from_source_ts.0, 100);
        assert_eq!(span.to_source_ts.0, 201);
        assert_eq!(tags(&events), vec![300, 400]);
    }

    #[test]
    fn span_covers_out_of_order_source_ts() {
        // Arrival order != source_ts order: span is min..max+1, not first..last+1.
        let mut ring = seam(1);
        for ts in [300, 100, 200, 50] {
            ring.push(un(trade(ts)));
        }
        let (dropped, events) = ring.into_parts();
        let span = dropped.flatten().expect("span");
        assert_eq!(span.from_source_ts.0, 100); // min of evicted {300, 100, 200}
        assert_eq!(span.to_source_ts.0, 301); // max of evicted + 1
        assert_eq!(tags(&events), vec![50]);
    }

    #[test]
    fn evicted_controls_do_not_extend_the_span() {
        let mut ring = seam(1);
        ring.push(un(control(999)));
        ring.push(un(trade(100))); // evicts the control
        ring.push(un(trade(200))); // evicts trade 100
        let (dropped, events) = ring.into_parts();
        let span = dropped.flatten().expect("span");
        assert_eq!(span.from_source_ts.0, 100);
        assert_eq!(span.to_source_ts.0, 101);
        assert_eq!(tags(&events), vec![200]);
    }

    #[test]
    fn evicted_gap_control_preserves_its_span() {
        // A buffered ControlKind::Gap carries real loss accounting. Evicting
        // it must not erase that record: its embedded span survives as the
        // ring's dropped span.
        let mut ring = seam(1);
        ring.push(un(gap_control(999, 100, 201)));
        ring.push(un(trade(500))); // evicts the gap control
        let (dropped, events) = ring.into_parts();
        let span = dropped
            .flatten()
            .expect("evicted gap control must preserve its span");
        assert_eq!(span.from_source_ts.0, 100);
        assert_eq!(span.to_source_ts.0, 201);
        assert_eq!(tags(&events), vec![500]);
    }

    #[test]
    fn evicted_gap_control_span_merges_with_evicted_data() {
        let mut ring = seam(1);
        ring.push(un(gap_control(999, 100, 201)));
        ring.push(un(trade(300))); // evicts the gap control
        ring.push(un(trade(400))); // evicts trade 300
        let (dropped, events) = ring.into_parts();
        let span = dropped.flatten().expect("span");
        // Union of the gap control's [100, 201) and evicted trade's [300, 301).
        assert_eq!(span.from_source_ts.0, 100);
        assert_eq!(span.to_source_ts.0, 301);
        assert_eq!(tags(&events), vec![400]);
    }

    fn unknown_gap_control(ts: i64) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(ts),
            kind: ControlKind::Gap {
                subscription: datamancer_core::SubscriptionRef {
                    instrument: Instrument::from_static(ProviderId::from_static("t"), "X"),
                    kind: datamancer_core::EventKind::Trade,
                },
                span: None,
            },
        })
    }

    /// An evicted `Gap` whose span is not known is still a loss: the ring
    /// owes a `Gap` for it, of unknown span.
    #[test]
    fn an_evicted_gap_of_unknown_span_is_owed() {
        let mut ring = seam(1);
        ring.push(un(unknown_gap_control(2)));
        ring.push(un(trade(300))); // evicts the gap
        let (dropped, events) = ring.into_parts();
        assert_eq!(dropped, Some(None), "the loss is owed, its span unknown");
        assert_eq!(tags(&events), vec![300]);
    }

    /// A loss of unknown span makes the ring's whole pending loss unknown,
    /// whichever came first.
    #[test]
    fn a_loss_of_unknown_span_leaves_the_pending_span_unknown() {
        let mut ring = seam(1);
        ring.push(un(trade(100)));
        ring.push(un(unknown_gap_control(2))); // evicts print 100
        ring.push(un(trade(300))); // evicts the gap
        ring.push(un(trade(400))); // evicts print 300
        let (dropped, _events) = ring.into_parts();
        assert_eq!(dropped, Some(None));
    }

    /// A seam ring evicts what it holds oldest first, the provider's controls
    /// as well as data; an evicted control is no loss.
    #[test]
    fn a_seam_ring_evicts_provider_controls_with_its_data() {
        let mut ring = seam(2);
        ring.push(un(control(1)));
        for ts in [100, 200, 300] {
            ring.push(un(trade(ts)));
        }
        ring.push(un(gap_control(2, 400, 401)));
        assert_eq!(ring.lost(), 2, "prints 100 and 200 went");
        let (dropped, events) = ring.into_parts();
        let span = dropped.flatten().expect("span");
        assert_eq!((span.from_source_ts.0, span.to_source_ts.0), (100, 201));
        assert_eq!(tags(&events), vec![300, 2]);
    }

    /// A seam ring keeps the subscription's state through an overflow of
    /// other controls: an overflow evicts no state, and owes one ahead of
    /// what it evicts.
    #[test]
    fn a_seam_ring_keeps_the_subscription_state_through_an_overflow() {
        use datamancer_core::SubscriptionState;
        let mut ring = seam(1);
        ring.push(un(state(7, SubscriptionState::Pending)));
        for ts in 1..=100 {
            ring.push(un(control(ts)));
        }
        assert_eq!(ring.lost(), 0, "an evicted control is no loss");
        assert_eq!(popped(ring), vec![7, 100]);
    }

    fn state(ts: i64, state: datamancer_core::SubscriptionState) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(ts),
            kind: ControlKind::Stream {
                subscription: datamancer_core::SubscriptionRef {
                    instrument: Instrument::from_static(ProviderId::from_static("t"), "X"),
                    kind: datamancer_core::EventKind::Trade,
                },
                state,
            },
        })
    }

    /// What a seam ring hands out, each event by [`tag`], the loss as
    /// [`LOSS`].
    fn popped(mut ring: SeamRing) -> Vec<i64> {
        flushed(&mut ring)
    }

    fn up(data: datamancer_core::MarketDataState) -> datamancer_core::SubscriptionState {
        datamancer_core::SubscriptionState::Up { data }
    }

    fn down() -> datamancer_core::SubscriptionState {
        datamancer_core::SubscriptionState::Down {
            cause: datamancer_core::DownCause::Provider(datamancer_core::DisconnectCause::Error),
        }
    }

    /// A provider `Gap` held after a state is told before a later `Ended`:
    /// the end does not fold into the state ahead of the `Gap`, which keeps
    /// that state.
    #[test]
    fn a_held_gap_is_told_before_a_later_end() {
        use datamancer_core::{MarketDataState, SubscriptionState};
        let mut ring = seam(4);
        ring.push(un(state(1, up(MarketDataState::Unknown))));
        ring.push(un(trade(100)));
        ring.push(un(state(2, down())));
        ring.push(un(gap_control(3, 400, 401)));
        ring.push(un(state(4, SubscriptionState::Ended)));
        assert_eq!(
            popped(ring),
            vec![1, 100, 2, 3, 4],
            "the Down, then its Gap, then the Ended"
        );
    }

    /// Data held at the seam is delivered under the state it arrived under:
    /// a later state comes after it.
    #[test]
    fn a_seam_ring_delivers_data_under_the_state_it_arrived_under() {
        use datamancer_core::MarketDataState;
        let mut ring = seam(4);
        ring.push(un(state(1, up(MarketDataState::Unknown))));
        ring.push(un(trade(100)));
        ring.push(un(state(2, up(MarketDataState::Delayed))));
        assert_eq!(popped(ring), vec![1, 100, 2]);
    }

    /// A `Down` after held data comes after it, never ahead.
    #[test]
    fn a_state_after_seam_data_comes_after_it() {
        use datamancer_core::MarketDataState;
        let mut ring = seam(4);
        ring.push(un(state(1, up(MarketDataState::Realtime))));
        ring.push(un(trade(100)));
        ring.push(un(state(2, down())));
        assert_eq!(popped(ring), vec![1, 100, 2]);
    }

    /// States with no data between them fold into the last, wherever they
    /// stand, so the ring holds at most one state between two data events.
    #[test]
    fn seam_states_with_no_data_between_fold_into_the_last() {
        use datamancer_core::{MarketDataState, SubscriptionState};
        let mut ring = seam(4);
        ring.push(un(state(1, down())));
        ring.push(un(state(2, SubscriptionState::Pending)));
        ring.push(un(trade(100)));
        ring.push(un(state(3, down())));
        ring.push(un(state(4, up(MarketDataState::Unknown))));
        assert_eq!(popped(ring), vec![2, 100, 4]);
    }

    /// A state the ring evicts ahead of evicted data is owed, not lost: it
    /// goes out ahead of every event still held, all of which came after it,
    /// and ahead of the loss, which arrived under it.
    #[test]
    fn an_evicted_seam_state_is_owed_not_lost() {
        use datamancer_core::MarketDataState;
        let mut ring = seam(1);
        ring.push(un(state(1, up(MarketDataState::Realtime))));
        ring.push(un(trade(100)));
        ring.push(un(state(2, down())));
        ring.push(un(trade(200)));
        assert_eq!(ring.lost(), 1, "print 100 went");
        assert_eq!(popped(ring), vec![1, LOSS, 2, 200]);
    }

    /// A loss pending when a state is evicted covers data from before that
    /// state: the one widened loss goes out first.
    #[test]
    fn a_loss_pending_at_an_evicted_seam_state_goes_first() {
        let mut ring = seam(1);
        ring.push(un(trade(50)));
        ring.push(un(trade(100)));
        ring.push(un(state(1, down())));
        ring.push(un(trade(200)));
        ring.push(un(trade(300)));
        assert_eq!(ring.lost(), 3, "prints 50, 100 and 200 went");
        assert_eq!(popped(ring), vec![LOSS, 1, 300]);
    }

    /// A state that arrives mid-flush, when the ring has given out its data
    /// but still holds a state, folds into that state: it is never sent
    /// ahead of the older one.
    #[test]
    fn a_state_arriving_mid_flush_folds_into_the_held_one() {
        use datamancer_core::SubscriptionState;
        let mut ring = seam(4);
        ring.push(un(trade(100)));
        ring.push(un(state(1, down())));
        assert_eq!(popped_one(&mut ring), Some(100));
        ring.push(un(state(2, SubscriptionState::Pending)));
        assert_eq!(popped(ring), vec![2]);
    }

    /// A print after a state that arrived mid-flush goes out after that
    /// state, never after the older one it replaced.
    #[test]
    fn a_print_after_a_mid_flush_state_goes_out_under_it() {
        use datamancer_core::SubscriptionState;
        let mut ring = seam(4);
        ring.push(un(trade(100)));
        ring.push(un(state(1, down())));
        assert_eq!(popped_one(&mut ring), Some(100));
        ring.push(un(state(2, SubscriptionState::Pending)));
        ring.push(un(trade(300)));
        assert_eq!(popped(ring), vec![2, 300]);
    }

    fn popped_one(ring: &mut SeamRing) -> Option<i64> {
        ring.pop().map(|popped| match popped {
            SeamPopped::Loss { .. } => LOSS,
            SeamPopped::Event(ev) => tag(&ev),
        })
    }

    /// A data event's `source_ts`, or a control's time.
    fn tag(ev: &Unnumbered) -> i64 {
        match ev {
            Unnumbered::Data(data) => data.source_ts().0,
            Unnumbered::Control { at, .. } => at.0,
        }
    }

    /// A seam ring's held events, by [`tag`].
    fn tags(events: &std::collections::VecDeque<Unnumbered>) -> Vec<i64> {
        events.iter().map(tag).collect()
    }

    /// A seam ring: one that keeps states, of events not yet numbered.
    fn seam(capacity: usize) -> SeamRing {
        SeamRing::new(capacity)
    }

    /// `ev` as the seam holds it.
    fn un(ev: MarketEvent) -> Unnumbered {
        Unnumbered::replayed(ev).expect("a trade or a control")
    }

    /// An `Ended` with no data since the state before it folds that state
    /// away, held or owed alike: nothing was delivered under it.
    #[test]
    fn an_end_folds_the_state_before_it_held_or_owed() {
        use datamancer_core::{MarketDataState, SubscriptionState};
        let mut held = seam(4);
        held.push(un(trade(100)));
        held.push(un(state(1, up(MarketDataState::Realtime))));
        held.push(un(state(2, SubscriptionState::Ended)));
        assert_eq!(popped(held), vec![100, 2]);

        let mut owed = seam(4);
        owed.push(un(state(1, up(MarketDataState::Realtime))));
        owed.push(un(state(2, SubscriptionState::Ended)));
        assert_eq!(popped(owed), vec![2]);
    }

    /// Data never goes out of arrival order through a seam ring, however
    /// states, provider controls, `Gap`s and data interleave with its
    /// overflows and a flush that pops as data arrives: the ring keeps data
    /// in arrival order, and the states and loss it owes go ahead of it, so
    /// the `seq` the flush stamps never decreases.
    ///
    /// Each trade's `source_ts` is its arrival time, which the test reads
    /// as the order the flush stamps.
    #[test]
    fn data_never_falls_out_of_order_through_a_seam_ring() {
        use datamancer_core::{MarketDataState, SubscriptionState};
        for seed in 0..32_u64 {
            let mut random = seed;
            let mut next = || {
                random = random
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1_442_695_040_888_963_407);
                random >> 33
            };
            let mut ring = seam(3);
            let mut got = Vec::new();
            for at in 0..300 {
                match next() % 9 {
                    0 => ring.push(un(state(at, up(MarketDataState::Delayed)))),
                    1 => ring.push(un(state(at, SubscriptionState::Pending))),
                    2 => ring.push(un(state(at, down()))),
                    3 => ring.push(un(gap_control(at, at, at + 1))),
                    4 => ring.push(un(control(at))),
                    5 => {
                        for _ in 0..next() % 3 {
                            got.extend(ring.pop());
                        }
                        false
                    }
                    _ => ring.push(un(trade(at))),
                };
            }
            got.extend(std::iter::from_fn(|| ring.pop()));
            let arrivals: Vec<i64> = got
                .iter()
                .filter_map(|popped| match popped {
                    SeamPopped::Event(Unnumbered::Data(data)) => Some(data.source_ts().0),
                    _ => None,
                })
                .collect();
            assert!(
                arrivals.windows(2).all(|w| w[0] < w[1]),
                "seed {seed}: {arrivals:?}"
            );
        }
    }

    /// What a seam ring hands out until it is drained, as [`popped`].
    fn flushed(ring: &mut SeamRing) -> Vec<i64> {
        std::iter::from_fn(|| popped_one(ring)).collect()
    }

    /// The tag [`flushed`] gives a loss.
    const LOSS: i64 = -1;

    /// Once the seam ring has reported a loss, a state it owes goes out
    /// before a loss raised after that state.
    #[test]
    fn a_seam_state_goes_before_a_loss_raised_after_it() {
        let mut ring = seam(1);
        ring.push(un(trade(100)));
        ring.push(un(trade(200)));
        let mut got = flushed(&mut ring);
        ring.push(un(state(1, down())));
        ring.push(un(trade(300)));
        ring.push(un(trade(400)));
        got.extend(flushed(&mut ring));
        assert_eq!(got, [LOSS, 200, 1, LOSS, 400]);
    }

    /// The seam ring keeps only the last of two ends with a state between
    /// them, held or owed alike.
    #[test]
    fn the_seam_and_the_owed_path_agree_on_end_up_end() {
        use datamancer_core::{MarketDataState, SubscriptionState};
        let ends = |ring: &mut SeamRing| {
            ring.push(un(state(1, SubscriptionState::Ended)));
            ring.push(un(state(2, up(MarketDataState::Realtime))));
            ring.push(un(state(3, SubscriptionState::Ended)));
        };
        let mut held = seam(4);
        held.push(un(trade(100)));
        ends(&mut held);
        assert_eq!(flushed(&mut held), [100, 3]);

        let mut owed = seam(4);
        ends(&mut owed);
        assert_eq!(flushed(&mut owed), [3]);
    }

    #[test]
    fn zero_capacity_is_clamped_to_one() {
        let mut ring = seam(0);
        ring.push(un(trade(100)));
        let (dropped, events) = ring.into_parts();
        assert!(dropped.is_none());
        assert_eq!(tags(&events), vec![100]);
    }
}

#[cfg(test)]
mod persistence_options_tests {
    use super::PersistenceOptions;

    #[test]
    fn presets_compose_the_four_modes() {
        assert_eq!(PersistenceOptions::none(), PersistenceOptions::default());
        assert!(!PersistenceOptions::none().read_cache && !PersistenceOptions::none().write_cache);
        assert!(
            PersistenceOptions::cached().read_cache && PersistenceOptions::cached().write_cache
        );
        assert!(
            PersistenceOptions::read_only().read_cache
                && !PersistenceOptions::read_only().write_cache
        );
        assert!(
            !PersistenceOptions::refresh().read_cache && PersistenceOptions::refresh().write_cache
        );
    }

    #[test]
    fn uses_cache_is_true_when_any_axis_set() {
        assert!(!PersistenceOptions::none().uses_cache());
        assert!(PersistenceOptions::cached().uses_cache());
        assert!(PersistenceOptions::read_only().uses_cache());
        assert!(PersistenceOptions::refresh().uses_cache());
    }

    #[test]
    fn tap_log_axis_defaults_off_and_presets_stay_cache_only() {
        assert!(!PersistenceOptions::none().write_tap_log);
        assert!(!PersistenceOptions::cached().write_tap_log);
        assert!(!PersistenceOptions::read_only().write_tap_log);
        assert!(!PersistenceOptions::refresh().write_tap_log);
        assert!(!PersistenceOptions::default().write_tap_log);
    }

    #[test]
    fn with_tap_log_sets_only_the_tap_axis() {
        let opts = PersistenceOptions::none().with_tap_log(true);
        assert!(opts.write_tap_log);
        assert!(!opts.read_cache);
        assert!(!opts.write_cache);
        // Stacks onto a cache preset without disturbing the cache axes.
        let stacked = PersistenceOptions::cached().with_tap_log(true);
        assert!(stacked.read_cache && stacked.write_cache && stacked.write_tap_log);
        // uses_cache() still reflects only the cache axes.
        assert!(!PersistenceOptions::none().with_tap_log(true).uses_cache());
    }
}

#[cfg(test)]
mod conclude_fetch_tests {
    use super::*;

    fn provider() -> ProviderId {
        ProviderId::from_static("p")
    }

    #[tokio::test]
    async fn a_cancelled_fetch_concludes_failed() {
        let accounting = ProviderAccounting::default();
        let task = tokio::spawn(std::future::pending::<Result<()>>());
        task.abort();
        let conclusion = record_fetch(&accounting, &provider(), task.await);
        assert!(matches!(
            conclusion,
            FetchConclusion::Failed(FetchFailure::Error {
                error: Error::Provider { provider: id, message },
                ..
            }) if id == provider() && message == "fetch task cancelled"
        ));
        assert!(matches!(
            accounting.surfaces().history,
            SurfaceOutcome::Failing { .. }
        ));
    }

    #[tokio::test]
    async fn a_fetch_refused_as_disabled_records_nothing() {
        let accounting = ProviderAccounting::default();
        accounting.record_history_outcome(SurfaceOutcome::ok(Timestamp(1)));
        let task = tokio::spawn(async {
            Err(Error::ProviderDisabled {
                provider: provider(),
            })
        });
        let conclusion = record_fetch(&accounting, &provider(), task.await);
        assert!(matches!(
            conclusion,
            FetchConclusion::Failed(FetchFailure::Disabled)
        ));
        assert_eq!(
            accounting.surfaces().history,
            SurfaceOutcome::ok(Timestamp(1))
        );
    }

    #[tokio::test]
    async fn a_panicked_fetch_fails_the_history_surface() {
        let accounting = ProviderAccounting::default();
        let task = tokio::spawn(async { panic!("boom") });
        let conclusion = record_fetch(&accounting, &provider(), task.await);
        assert!(matches!(
            conclusion,
            FetchConclusion::Failed(FetchFailure::Error {
                error: Error::Provider { provider: id, message },
                ..
            }) if id == provider() && message.starts_with("fetch task panicked")
        ));
        assert!(matches!(
            accounting.surfaces().history,
            SurfaceOutcome::Failing { error, .. } if error.starts_with("fetch task panicked")
        ));
    }
}

#[cfg(test)]
mod open_failed_tests {
    use datamancer_core::StartError;

    use super::*;

    fn refusal() -> SubscribeError {
        SubscribeError::ProviderRefused {
            message: "not listed".to_string(),
        }
    }

    fn start_error() -> StartError {
        StartError::Provider {
            message: "down".to_string(),
        }
    }

    fn t() -> ProviderId {
        ProviderId::from_static("t")
    }

    /// The session's pair, of provider [`t`].
    fn pair() -> (Instrument, EventKind) {
        (Instrument::from_static(t(), "AAPL"), EventKind::Trade)
    }

    fn window_error() -> Error {
        Error::BackfillFromNotInPast {
            from: Timestamp(2),
            edge: Timestamp(1),
        }
    }

    /// A provider's failed open, its start's or its subscribe's, is told to
    /// the subscribers queued to join the session, and to its creator.
    #[test]
    fn a_providers_failure_is_told_to_joiners() {
        let (instrument, kind) = pair();
        let subscription = SubscriptionRef { instrument, kind };
        let failed = OpenFailed::Provider(refusal());
        assert!(
            matches!(
                failed.joiners_failure(),
                Some(SubscribeError::ProviderRefused { message, .. }) if message == "not listed"
            ),
            "{failed:?}"
        );
        assert_eq!(
            failed.into_error(&subscription).to_string(),
            refusal().into_error(&subscription).to_string()
        );

        let failed = OpenFailed::Provider(start_error().into());
        assert!(
            matches!(
                failed.joiners_failure(),
                Some(SubscribeError::Provider { message, .. }) if message == "down"
            ),
            "{failed:?}"
        );
        let error = failed.into_error(&subscription);
        assert!(
            matches!(
                &error,
                Error::Provider { provider, message } if *provider == t() && message == "down"
            ),
            "{error:?}"
        );
    }

    /// A backfill window that cannot exist is the creator's own start, not
    /// the provider's: it is told to the creator alone, and a queued joiner
    /// finds the session closed and retries.
    #[test]
    fn a_window_failure_is_the_creators_alone() {
        let (instrument, kind) = pair();
        let subscription = SubscriptionRef { instrument, kind };
        let failed = OpenFailed::Window(window_error());
        assert!(
            failed.joiners_failure().is_none(),
            "a joiner was told the creator's window error: {:?}",
            failed.joiners_failure()
        );
        assert_eq!(
            failed.into_error(&subscription).to_string(),
            window_error().to_string()
        );
    }
}

#[cfg(test)]
mod panicking_open_tests {
    use super::*;

    use async_trait::async_trait;
    use datamancer_core::{HistoryRequest, ProviderData, StartError};

    struct PanicsInOpen;

    #[async_trait]
    impl Provider for PanicsInOpen {
        fn id(&self) -> ProviderId {
            ProviderId::from_static("p")
        }
        fn supports(&self, _: &Instrument, _: EventKind, _: Surface) -> bool {
            true
        }
        async fn start_live(
            &self,
            _: mpsc::Sender<ProviderEvent>,
        ) -> std::result::Result<Box<dyn datamancer_core::LiveHandle>, StartError> {
            panic!("the provider's open panics");
        }
        async fn fetch_history(
            &self,
            _: HistoryRequest,
            _: mpsc::Sender<ProviderData>,
        ) -> Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_provider_that_panics_in_open_fails_the_open() {
        let dm = Datamancer::builder()
            .provider_arc(Arc::new(PanicsInOpen))
            .build()
            .unwrap();
        let outcome = dm
            .session(
                Instrument::from_static(ProviderId::from_static("p"), "AAPL"),
                EventKind::Trade,
                LiveScope::live(),
                PersistenceOptions::none(),
            )
            .await;
        assert!(
            matches!(
                &outcome,
                Err(Error::Provider { message, .. }) if message.contains("did not answer")
            ),
            "{:?}",
            outcome.map(|_| ())
        );
    }
}

/// A provider for tests that opens at once and sends nothing.
#[cfg(test)]
pub(crate) mod quiet_provider {
    use super::*;

    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use datamancer_core::{LiveHandle, StartError};

    /// Its answers to the admission questions are a test's to turn.
    pub(crate) struct QuietProvider {
        pub(crate) enabled: AtomicBool,
        pub(crate) supported: AtomicBool,
    }

    impl QuietProvider {
        /// One that is enabled and supports everything.
        pub(crate) fn new() -> Self {
            Self {
                enabled: AtomicBool::new(true),
                supported: AtomicBool::new(true),
            }
        }
    }

    /// Its live stream, open for as long as it holds the session's sink.
    struct QuietLive {
        _sink: mpsc::Sender<ProviderEvent>,
    }

    #[async_trait]
    impl Provider for QuietProvider {
        fn id(&self) -> ProviderId {
            ProviderId::from_static("p")
        }
        fn supports(&self, _: &Instrument, _: EventKind, _: Surface) -> bool {
            self.supported.load(Ordering::SeqCst)
        }
        fn enabled(&self) -> bool {
            self.enabled.load(Ordering::SeqCst)
        }
        async fn start_live(
            &self,
            sink: mpsc::Sender<ProviderEvent>,
        ) -> std::result::Result<Box<dyn LiveHandle>, StartError> {
            Ok(Box::new(QuietLive { _sink: sink }))
        }
        async fn fetch_history(
            &self,
            _: HistoryRequest,
            _: mpsc::Sender<ProviderData>,
        ) -> Result<()> {
            Ok(())
        }
    }

    #[async_trait]
    impl LiveHandle for QuietLive {
        async fn subscribe(
            self: Box<Self>,
            _: Instrument,
            _: EventKind,
        ) -> std::result::Result<Box<dyn LiveSubscription>, SubscribeError> {
            Ok(self)
        }
    }

    #[async_trait]
    impl LiveSubscription for QuietLive {
        async fn close(self: Box<Self>) -> CloseOutcome {
            CloseOutcome::Released
        }
    }
}

#[cfg(test)]
mod admit_live_tests {
    use super::*;

    use std::sync::atomic::Ordering;

    use super::quiet_provider::QuietProvider;

    /// An orchestrator over one enabled provider that supports everything,
    /// with client backfills limited to an hour.
    fn fixture() -> (Datamancer, Arc<QuietProvider>) {
        let provider = Arc::new(QuietProvider::new());
        let dm = Datamancer::builder()
            .provider_arc(provider.clone())
            .max_client_backfill(Duration::from_hours(1))
            .build()
            .unwrap();
        (dm, provider)
    }

    fn aapl() -> Instrument {
        Instrument::from_static(ProviderId::from_static("p"), "AAPL")
    }

    /// A client's plain live subscribe of AAPL trades.
    fn admit(dm: &Datamancer) -> Result<()> {
        dm.admit_live(
            &aapl(),
            EventKind::Trade,
            LiveScope::DEFAULT,
            PersistenceOptions::none(),
            Caller::Client,
        )
    }

    #[test]
    fn admit_live_refuses_an_unknown_provider() {
        let dm = Datamancer::builder().build().unwrap();
        let refused = admit(&dm);
        assert!(
            matches!(refused, Err(Error::UnknownProvider(_))),
            "{refused:?}"
        );
    }

    #[test]
    fn admit_live_refuses_a_disabled_provider() {
        let (dm, provider) = fixture();
        provider.enabled.store(false, Ordering::SeqCst);
        let refused = admit(&dm);
        assert!(
            matches!(refused, Err(Error::ProviderDisabled { .. })),
            "{refused:?}"
        );
    }

    #[test]
    fn admit_live_refuses_an_unsupported_kind_when_it_would_create() {
        let (dm, provider) = fixture();
        provider.supported.store(false, Ordering::SeqCst);
        let refused = admit(&dm);
        assert!(
            matches!(refused, Err(Error::UnsupportedEventKind { .. })),
            "{refused:?}"
        );
    }

    #[tokio::test]
    async fn admit_live_does_not_check_the_kind_of_a_joiner() {
        let (dm, provider) = fixture();
        let _open = dm
            .session(
                aapl(),
                EventKind::Trade,
                LiveScope::live(),
                PersistenceOptions::none(),
            )
            .await
            .unwrap();
        provider.supported.store(false, Ordering::SeqCst);
        let admitted = admit(&dm);
        assert!(admitted.is_ok(), "{admitted:?}");
    }

    #[test]
    fn admit_live_refuses_a_backfill_older_than_the_client_limit() {
        let (dm, _provider) = fixture();
        let admit_as = |caller| {
            dm.admit_live(
                &aapl(),
                EventKind::Trade,
                LiveScope::backfill(Timestamp(0)),
                PersistenceOptions::none(),
                caller,
            )
        };
        let refused = admit_as(Caller::Client);
        assert!(
            matches!(refused, Err(Error::BackfillTooOld { .. })),
            "{refused:?}"
        );
        let admitted = admit_as(Caller::Operator);
        assert!(admitted.is_ok(), "{admitted:?}");
    }

    #[test]
    fn admit_live_refuses_persistence_that_is_not_configured() {
        let (dm, _provider) = fixture();
        let refused = dm.admit_live(
            &aapl(),
            EventKind::Trade,
            LiveScope::DEFAULT,
            PersistenceOptions::cached(),
            Caller::Client,
        );
        assert!(
            matches!(refused, Err(Error::PersistenceRequired)),
            "{refused:?}"
        );
    }
}

#[cfg(test)]
mod backfill_window_tests {
    use super::*;

    use std::sync::atomic::{AtomicU64, Ordering};

    use async_trait::async_trait;

    /// Counts what a confirmed subscribe's undo asks of the provider.
    #[derive(Default)]
    struct UndoLive {
        closed: Arc<AtomicU64>,
        already_closed: bool,
    }

    #[async_trait]
    impl LiveSubscription for UndoLive {
        async fn close(self: Box<Self>) -> CloseOutcome {
            self.closed.fetch_add(1, Ordering::SeqCst);
            if self.already_closed {
                CloseOutcome::AlreadyClosed
            } else {
                CloseOutcome::Released
            }
        }
    }

    fn pair() -> Instrument {
        Instrument::from_static(ProviderId::from_static("p"), "AAPL")
    }

    /// Runs `live` through a window that cannot exist, checking the undo
    /// closed it once.
    async fn undo(live: UndoLive) -> ProviderAccounting {
        let closed = live.closed.clone();
        let accounting = ProviderAccounting::default();
        let refused = confirmed_window(
            LiveScope::backfill(Timestamp(100)),
            Timestamp(100),
            Box::new(live),
            &pair(),
            EventKind::Trade,
            &accounting,
        )
        .await;
        assert!(matches!(refused, Err(Error::BackfillFromNotInPast { .. })));
        assert_eq!(closed.load(Ordering::SeqCst), 1);
        accounting
    }

    #[tokio::test]
    async fn a_window_that_cannot_exist_undoes_the_subscribe() {
        assert_eq!(undo(UndoLive::default()).await.unsubscribes(), 1);
    }

    /// One logged event: its level and its message.
    #[derive(Debug)]
    struct Logged {
        level: tracing::Level,
        message: String,
    }

    /// Collects every event logged on the thread it is the default for.
    #[derive(Clone, Default)]
    struct Logs(Arc<std::sync::Mutex<Vec<Logged>>>);

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Logs {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            #[derive(Default)]
            struct Visit {
                message: String,
            }
            impl tracing::field::Visit for Visit {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    if field.name() == "message" {
                        self.message = format!("{value:?}");
                    }
                }
            }
            let mut visit = Visit::default();
            event.record(&mut visit);
            self.0.lock().unwrap().push(Logged {
                level: *event.metadata().level(),
                message: visit.message,
            });
        }
    }

    /// Releases `live` and returns what the release logged at debug and
    /// above.
    async fn release_logs(live: UndoLive) -> Vec<Logged> {
        use tracing_subscriber::layer::SubscriberExt;
        let logs = Logs::default();
        let _default =
            crate::test_support::capture(tracing_subscriber::registry().with(logs.clone()));
        release_live(
            Box::new(live),
            &pair(),
            EventKind::Trade,
            &ProviderAccounting::default(),
        )
        .await;
        let mut logged = std::mem::take(&mut *logs.0.lock().unwrap());
        logged.retain(|event| event.level <= tracing::Level::DEBUG);
        logged
    }

    /// The messages of the events in `logged` at exactly `level`.
    fn at(logged: &[Logged], level: tracing::Level) -> Vec<&str> {
        logged
            .iter()
            .filter(|event| event.level == level)
            .map(|event| event.message.as_str())
            .collect()
    }

    #[tokio::test]
    async fn a_release_nothing_refuses_logs_nothing() {
        assert!(release_logs(UndoLive::default()).await.is_empty());
    }

    #[tokio::test]
    async fn a_release_after_the_provider_closed_logs_only_at_debug() {
        let live = UndoLive {
            already_closed: true,
            ..UndoLive::default()
        };
        let logged = release_logs(live).await;
        assert!(at(&logged, tracing::Level::WARN).is_empty(), "{logged:?}");
        assert_eq!(
            at(&logged, tracing::Level::DEBUG),
            ["release after the provider closed"]
        );
    }

    #[tokio::test]
    async fn a_window_that_exists_leaves_the_subscribe_alone() {
        let live = UndoLive::default();
        let closed = live.closed.clone();
        let accounting = ProviderAccounting::default();
        let (_live, window) = confirmed_window(
            LiveScope::backfill(Timestamp(100)),
            Timestamp(101),
            Box::new(live),
            &pair(),
            EventKind::Trade,
            &accounting,
        )
        .await
        .unwrap();
        assert!(window.is_some());
        assert_eq!(closed.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn a_window_needs_its_start_before_the_edge() {
        let backfill = |from| LiveScope::backfill(Timestamp(from));
        assert_eq!(
            BackfillWindow::of(backfill(4), Timestamp(5)).unwrap(),
            Some(BackfillWindow {
                from: Timestamp(4),
                edge: Timestamp(5),
            })
        );
        assert!(matches!(
            BackfillWindow::of(backfill(5), Timestamp(5)),
            Err(Error::BackfillFromNotInPast { .. })
        ));
        assert_eq!(
            BackfillWindow::of(LiveScope::default(), Timestamp(5)).unwrap(),
            None
        );
    }
}

#[cfg(test)]
mod builder_tests {
    use super::Datamancer;

    #[test]
    fn a_backfill_limit_past_max_permits_builds() {
        let limit =
            std::num::NonZeroUsize::new(tokio::sync::Semaphore::MAX_PERMITS + 1).expect("nonzero");
        Datamancer::builder()
            .max_concurrent_client_backfills(limit)
            .build()
            .expect("a limit past MAX_PERMITS is taken as MAX_PERMITS");
    }
}
