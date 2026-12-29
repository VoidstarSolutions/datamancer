//! Introspection identifiers and the system-state snapshot type surface,
//! shared across the orchestrator and (later) the diagnostics plane and UI.
//!
//! These types live in `datamancer-core` so both crates — and any future
//! transport crate — share them and they are serde-capable. The **assembly**
//! logic (reaching into providers, cache, and the session registry) lives in
//! `datamancer`; this module is pure data.
//!
//! # Consistency contract
//!
//! A [`SystemSnapshot`] is a **sampled** point-in-time view, not a transactional
//! one: per-pair fields are read from `Relaxed` atomics and the registry lock
//! is held only long enough to clone handles. Fields may skew across pairs by
//! nanoseconds — acceptable because the snapshot is diagnostic and determinism
//! is **per `(instrument, kind)` pair** (cross-pair consistency is a non-goal).
//!
//! `rx_ts` / `latency_ns` are **observability only** (per CLAUDE.md): the
//! latency field is exactly that sanctioned use and must never feed engine
//! logic. The snapshot implies no cross-pair ordering.

use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::{
    event::{DisconnectCause, EventKind, GapSpan, Seq, SubscriptionState, Timestamp},
    instrument::{Instrument, ProviderId},
    traits::storage::CacheCatalogEntry,
};

/// Process-scoped identity for a multiplexing client session.
///
/// Allocated from a monotonic process-global counter via [`ClientSessionId::next`];
/// never persisted and not meaningful across processes. Phase 3 surfaces it in
/// the live-state snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientSessionId(pub u64);

impl ClientSessionId {
    /// Allocate the next process-global client-session id.
    #[must_use]
    pub fn next() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        Self(COUNTER.fetch_add(1, Ordering::Relaxed))
    }
}

/// A provider's connection state, derived purely from in-band
/// [`crate::Control`] events.
///
/// `Unknown` is the initial state before any connection event is observed.
/// There is no `Reconnecting` variant: a provider reports only connected and
/// disconnected, and a disconnect already documents that a reconnect is
/// scheduled or in flight.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConnectionState {
    #[serde(alias = "Unknown")]
    Unknown,
    #[serde(alias = "Connected")]
    Connected,
    #[serde(alias = "Disconnected")]
    Disconnected,
    /// Credentials rejected or an auth session lapsed; reconnect without new
    /// credentials cannot help. Derived from in-band
    /// [`crate::DisconnectCause::Unauthenticated`].
    #[serde(alias = "Unauthenticated")]
    Unauthenticated,
}

/// A consolidated, serializable view of datamancer's runtime state: provider
/// accounting, the cache catalog, and per-pair live state (authoritative +
/// client sessions). The single artifact consumed by the in-process embedder
/// ([`crate`] re-exports the assembler), the diagnostics plane, and the UI.
///
/// All aggregate types are `#[non_exhaustive]` so later phases can add fields
/// without a breaking change (forward-compat = add optional fields only).
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SystemSnapshot {
    /// Wall-clock at assembly (observability).
    pub captured_at: Timestamp,
    pub providers: Vec<ProviderSnapshot>,
    pub cache: CacheSnapshot,
    /// The live sessions at assembly: each pair's current session, and any
    /// session whose provider ended its subscription (reading
    /// [`SubscriptionState::Ended`]) for as long as clients still hold it.
    /// A pair may so appear twice, once ended and once afresh.
    pub authoritative_sessions: Vec<AuthoritativeSessionSnapshot>,
    pub client_sessions: Vec<ClientSessionSnapshot>,
}

/// Per-provider call/throughput accounting.
///
/// Call counts are **not** active-subscription deltas (stock subscribe is a
/// full-snapshot and a reconnect re-applies the full list); `messages` counts
/// live data forwarded to consumers only (not cache-replay/backfill);
/// `history_fetches` counts per gap *segment*, not per `query()` or
/// `session()` call.
/// `bytes`/`rate_limit_hits` are `None` until a provider's
/// [`crate::ProviderMetrics`] hook reports them.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderSnapshot {
    pub provider: ProviderId,
    /// Derived at assembly from the [`StreamConnection`] phases of this
    /// provider's active substreams (the `authoritative_sessions` reported
    /// beside it): `Connected` while any is `Up`; otherwise `Unauthenticated`
    /// if any is down on an auth rejection; otherwise `Disconnected` if any is
    /// down; otherwise `Unknown` (a connect in flight). With no active
    /// substream: a rejected key (`Unauthenticated`, when is stated at
    /// [`crate::Provider::credential_standing`]); then ever having connected
    /// (`Disconnected`); else `Unknown`. Never a separately kept counter, so
    /// it cannot disagree with the streams.
    pub connection_state: ConnectionState,
    pub history_fetches: u64,
    pub history_fetch_coalesced: u64,
    pub live_starts: u64,
    pub subscribes: u64,
    pub unsubscribes: u64,
    /// Substream `Down` → `Up` transitions, summed over this provider's
    /// substreams. A substream's first connect is not one; a duplicate connect
    /// while already up is not one.
    pub reconnects: u64,
    pub rate_limit_hits: Option<u64>,
    pub messages: u64,
    pub bytes: Option<u64>,
    pub gaps_emitted: u64,
    /// The provider's last error, until a newer success on the surface it
    /// came from clears it, or, while one of the provider's pairs stays
    /// refused, that refusal.
    pub last_error: Option<String>,
    /// Whether the provider is enabled (a daemon `Watch(None)` settings
    /// source parks a compiled-in provider disabled; `Static` embedder
    /// sources are always enabled). Disabled is *deliberate* — distinct
    /// from enabled-but-not-yet-connected.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Live `(instrument, kind)` substreams currently requested from this
    /// provider: its pairs' current authoritative sessions at assembly, not
    /// one whose subscription the provider ended, even while clients hold
    /// it. An active count, unlike the `subscribes`/`unsubscribes` call
    /// counts. `0` on frames that predate the field.
    #[serde(default)]
    pub active_subscriptions: u32,
    /// The newest concluded attempt on each of this provider's surfaces;
    /// [`SurfaceOutcome::Unknown`] on frames that predate the field.
    #[serde(default)]
    pub surfaces: ProviderSurfaces,
    /// The provider's recent errors, oldest first, at most
    /// [`ProviderNotice::KEPT`]; none on frames that predate the field.
    #[serde(default)]
    pub notices: Vec<ProviderNotice>,
}

/// One error a provider reported, for a person to read: a venue's error, a
/// refused subscribe, an auth rejection, a failed live open or history fetch.
/// An error is reported here, never on a subscription's stream. A repeat of
/// a kept notice's text folds into it, at the later of the two times and in
/// that time's place, so one venue error that reached every subscription is
/// one notice.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderNotice {
    /// When the error was last reported (wall clock, observability only).
    pub at: Timestamp,
    /// The error's text. Free text, non-contractual.
    pub text: String,
}

impl ProviderNotice {
    /// How many notices a provider keeps: the newest, the oldest dropped
    /// first.
    pub const KEPT: usize = 16;

    /// A notice of `text`, reported at `at`.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_core::{ProviderNotice, Timestamp};
    ///
    /// let notice = ProviderNotice::new(Timestamp(5), "HTTP 403");
    /// assert_eq!(notice.at, Timestamp(5));
    /// assert_eq!(notice.text, "HTTP 403");
    /// ```
    #[must_use]
    pub fn new(at: Timestamp, text: impl Into<String>) -> Self {
        Self {
            at,
            text: text.into(),
        }
    }

    /// This type's part of [`ProviderHealth::same_but_for_times`].
    ///
    /// [`ProviderHealth::same_but_for_times`]: crate::ProviderHealth::same_but_for_times
    pub(crate) fn same_but_for_time(&self, other: &Self) -> bool {
        let Self { at: _, text } = self;
        *text == other.text
    }
}

/// Old-frame default for [`ProviderSnapshot::enabled`]: pre-cycle-4 frames
/// have no `enabled` key at all, and those providers were always enabled.
fn default_true() -> bool {
    true
}

/// A provider's `history` surface ([`crate::Provider::fetch_history`]) and
/// `live` surface ([`crate::Provider::start_live`],
/// [`crate::LiveHandle::subscribe`] and the in-band connect/disconnect
/// controls), each judged on its own evidence. Both are per provider, not per
/// symbol: a surface reports the newest concluded attempt by any session.
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderSurfaces {
    /// The newest concluded [`crate::Provider::fetch_history`] call; a fetch
    /// refused because the provider is disabled is not an attempt.
    pub history: SurfaceOutcome,
    /// The newest concluded attempt on the connect path, an acknowledged
    /// subscribe among them; reads failing while any of the provider's pairs
    /// stays refused. A deliberate disable is not an attempt.
    pub live: SurfaceOutcome,
}

impl ProviderSurfaces {
    /// These surfaces with `history` as the history surface's outcome.
    ///
    /// # Arguments
    ///
    /// * `history` - the newest concluded attempt to serve history.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_core::{ProviderSurfaces, SurfaceOutcome, Timestamp};
    ///
    /// let surfaces = ProviderSurfaces::default()
    ///     .with_history(SurfaceOutcome::ok(Timestamp(1)))
    ///     .with_live(SurfaceOutcome::failing(Timestamp(2), "refused"));
    /// assert_eq!(surfaces.history, SurfaceOutcome::ok(Timestamp(1)));
    /// assert_eq!(
    ///     surfaces.live,
    ///     SurfaceOutcome::failing(Timestamp(2), "refused")
    /// );
    /// ```
    #[must_use]
    pub fn with_history(mut self, history: SurfaceOutcome) -> Self {
        self.history = history;
        self
    }

    /// These surfaces with `live` as the live surface's outcome.
    ///
    /// # Arguments
    ///
    /// * `live` - the newest concluded attempt on the connect path.
    #[must_use]
    pub fn with_live(mut self, live: SurfaceOutcome) -> Self {
        self.live = live;
        self
    }

    /// This type's part of [`ProviderHealth::same_but_for_times`].
    ///
    /// [`ProviderHealth::same_but_for_times`]: crate::ProviderHealth::same_but_for_times
    pub(crate) fn same_but_for_times(&self, other: &Self) -> bool {
        let Self { history, live } = self;
        history.same_but_for_time(&other.history) && live.same_but_for_time(&other.live)
    }
}

/// The newest concluded attempt on one surface. Timestamps are wall-clock
/// (observability only, like [`SystemSnapshot::captured_at`]).
#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum SurfaceOutcome {
    /// The last attempt succeeded.
    #[non_exhaustive]
    Ok {
        /// When that attempt concluded.
        at: Timestamp,
    },
    /// The last attempt ended in an error; the next success clears it.
    #[non_exhaustive]
    Failing {
        /// When that attempt concluded.
        at: Timestamp,
        /// The error it ended in.
        error: String,
    },
    /// No attempt has concluded: never used, the first attempt is in flight,
    /// or a state this build does not know.
    #[default]
    #[serde(other)]
    Unknown,
}

impl SurfaceOutcome {
    /// An attempt that succeeded at `at`.
    #[must_use]
    pub const fn ok(at: Timestamp) -> Self {
        Self::Ok { at }
    }

    /// An attempt that ended in `error` at `at`.
    #[must_use]
    pub fn failing(at: Timestamp, error: impl Into<String>) -> Self {
        Self::Failing {
            at,
            error: error.into(),
        }
    }

    /// This type's part of [`ProviderHealth::same_but_for_times`].
    ///
    /// [`ProviderHealth::same_but_for_times`]: crate::ProviderHealth::same_but_for_times
    pub(crate) fn same_but_for_time(&self, other: &Self) -> bool {
        match self {
            Self::Ok { at: _ } => matches!(other, Self::Ok { .. }),
            Self::Failing { at: _, error } => {
                matches!(other, Self::Failing { error: other, .. } if error == other)
            }
            Self::Unknown => matches!(other, Self::Unknown),
        }
    }
}

/// The cache catalog plus an optional whole-store footprint.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CacheSnapshot {
    pub entries: Vec<CacheCatalogEntry>,
    /// Whole-store on-disk footprint, if computed (a filesystem walk of a
    /// file-backed cache). `None` for non-file backends (e.g. in-memory).
    pub total_disk_bytes: Option<u64>,
}

/// Per-`(instrument, kind)` authoritative live state. Sampled; per-pair only.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuthoritativeSessionSnapshot {
    pub instrument: Instrument,
    pub kind: EventKind,
    /// Number of client referrers onto this authoritative session.
    pub subscriber_refcount: u32,
    /// Last-assigned per-pair source `seq`, or `None` before any event.
    pub seq_position: Option<Seq>,
    /// `source_ts` of the last live data event, or `None` before any. The
    /// pure-live latest-value seed counts toward `seq_position` but not here.
    pub last_source_ts: Option<Timestamp>,
    /// `rx_ts` of the last live data event, or `None` before any (the seed is
    /// excluded, as for `last_source_ts`).
    pub last_rx_ts: Option<Timestamp>,
    /// Last live `rx_ts - source_ts` (observability only). It straddles two
    /// clocks — the provider's `source_ts` and our wall-clock `rx_ts` — so it is
    /// **signed and may be negative** when the local clock lags the provider's
    /// (clock skew). It is not a pure network latency and must never feed engine
    /// logic.
    pub latency_ns: Option<i64>,
    /// Per-pair provider/source `ControlKind::Gap` count. Per-client resume-buffer
    /// drops live on [`ClientSessionSnapshot`] instead.
    pub gap_count: u64,
    /// Most recent per-pair `ControlKind::Gap` spans (bounded ring; oldest
    /// evicted). Detail behind `gap_count`.
    #[serde(default)]
    pub recent_gaps: Vec<GapSpan>,
    /// Wall-clock receipt of the most recent `ControlKind::Gap` (observability).
    pub last_gap_rx_ts: Option<Timestamp>,
    /// Data events (trades, quotes, bars) this session's fan-out dropped on
    /// its subscribers' full channels, summed over subscribers; each
    /// subscriber is told its own loss by a [`ControlKind::Gap`](crate::ControlKind::Gap) that
    /// [`gap_count`](Self::gap_count) does not count. Zero on frames that
    /// predate the field.
    #[serde(default)]
    pub fanout_lost: u64,
    /// Whether a historical→live backfill is currently in progress.
    #[serde(default)]
    pub backfilling: bool,
    /// This substream's link phase, from the in-band connect/disconnect
    /// controls it received. `Pending` on frames that predate the field. It
    /// feeds only the provider's [`ConnectionState`].
    #[serde(default)]
    pub connection: StreamConnection,
    /// The subscription's own state as the session holds it, folded from what
    /// its provider sent, at receipt. Health and
    /// [`Liveness`](crate::Liveness) read this one: it can be `Down`
    /// (refused) while [`connection`](Self::connection) reads `Up`.
    pub state: SubscriptionState,
    /// Since when the subscription has been in its current state: the
    /// wall clock when the session opened, while it is still in its first
    /// `Pending`; after that, the receipt (`rx_ts`) of the provider event
    /// that moved it into the state it is in (went `Down`, came `Up`, went
    /// back to `Pending` or `Ended`), or that turned a `Down`'s cause from a
    /// deliberate disable (`Provider(Disabled)`) to a fault or back. Any
    /// other change within a state (a new fault while `Down`, a new data
    /// state while `Up`) keeps it, so while `Down` on a fault it is when the
    /// outage began.
    pub state_since: Timestamp,
}

/// One substream's upstream connection phase, judged from the provider's
/// connect and disconnect reports it received. Recorded
/// **at receipt**, before any buffering or delivery, so a control held in a
/// backfill buffer (or evicted from one) still counts. This is the one record
/// of the connection: the provider's [`ConnectionState`] is derived from its
/// active substreams' phases at snapshot time, never kept separately.
///
/// A connect while already `Up` is a duplicate and changes nothing. A
/// disconnect while already `Down` keeps `since` and adopts the newer `cause`.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StreamConnection {
    /// No connect or disconnect control received yet: the first connect is in
    /// flight.
    #[default]
    Pending,
    /// Connected.
    Up {
        /// Wall-clock receipt (`rx_ts`) of the connect that brought the
        /// substream up.
        since: Timestamp,
    },
    /// Down after a disconnect; a reconnect is scheduled or in flight.
    Down {
        /// Wall-clock receipt (`rx_ts`) of the disconnect that
        /// started the current outage; repeated disconnects while down do not
        /// move it.
        since: Timestamp,
        /// The latest disconnect's classification (a connect failure
        /// reclassified as an auth rejection shows as one here).
        cause: DisconnectCause,
    },
}

/// One client session's per-client resume buffer occupancy.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ResumeBufferSnapshot {
    pub capacity: usize,
    pub occupancy: usize,
    /// Cumulative data events (trades, quotes, bars) this client missed to
    /// resume-buffer overflow eviction; each loss is told by a
    /// [`ControlKind::Gap`](crate::ControlKind::Gap).
    pub dropped_events: u64,
    /// Cumulative subscription states ([`ControlKind::Stream`](crate::ControlKind::Stream)) this client was
    /// owed and will never be sent: a later state replaced them, or an end
    /// closed them, while the client was behind. Zero on frames that predate
    /// the field.
    #[serde(default)]
    pub forgotten_states: u64,
}

/// One active multiplexing client session.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClientSessionSnapshot {
    pub id: ClientSessionId,
    /// The pairs the client holds and the pairs it is opening, as of the
    /// client session's last change to either. A pair being opened is listed
    /// before any authoritative session of it exists, so it can be absent
    /// from the snapshot's authoritative sessions for a while, and one whose
    /// subscribe was dropped unanswered stays listed until the client session
    /// has let its open go.
    pub subscriptions: Vec<SubscriptionRef>,
    pub resume_buffer: ResumeBufferSnapshot,
}

use crate::event::SubscriptionRef;

// Constructors. The snapshot aggregates are `#[non_exhaustive]` (forward-compat
// for the diagnostics plane / UI), so the in-workspace assembler in
// `datamancer` builds them through these rather than struct literals.

impl SystemSnapshot {
    #[must_use]
    pub fn new(
        captured_at: Timestamp,
        providers: Vec<ProviderSnapshot>,
        cache: CacheSnapshot,
        authoritative_sessions: Vec<AuthoritativeSessionSnapshot>,
        client_sessions: Vec<ClientSessionSnapshot>,
    ) -> Self {
        Self {
            captured_at,
            providers,
            cache,
            authoritative_sessions,
            client_sessions,
        }
    }
}

impl ProviderSnapshot {
    /// Construct from the counts datamancer tracks. `rate_limit_hits` and
    /// `bytes` are `None` unless a provider's metrics hook reports them; set
    /// them with [`with_rate_limit_hits`](Self::with_rate_limit_hits) /
    /// [`with_bytes`](Self::with_bytes).
    #[must_use]
    #[allow(
        clippy::too_many_arguments,
        reason = "flat accounting record; one in-workspace call site"
    )]
    pub fn new(
        provider: ProviderId,
        connection_state: ConnectionState,
        history_fetches: u64,
        history_fetch_coalesced: u64,
        live_starts: u64,
        subscribes: u64,
        unsubscribes: u64,
        reconnects: u64,
        messages: u64,
        gaps_emitted: u64,
        last_error: Option<String>,
    ) -> Self {
        Self {
            provider,
            connection_state,
            history_fetches,
            history_fetch_coalesced,
            live_starts,
            subscribes,
            unsubscribes,
            reconnects,
            rate_limit_hits: None,
            messages,
            bytes: None,
            gaps_emitted,
            last_error,
            enabled: true,
            active_subscriptions: 0,
            surfaces: ProviderSurfaces::default(),
            notices: Vec::new(),
        }
    }

    /// Set the number of live substreams currently requested from this
    /// provider.
    #[must_use]
    pub fn with_active_subscriptions(mut self, active: u32) -> Self {
        self.active_subscriptions = active;
        self
    }

    /// Set the newest concluded attempt on each surface.
    #[must_use]
    pub fn with_surfaces(mut self, surfaces: ProviderSurfaces) -> Self {
        self.surfaces = surfaces;
        self
    }

    /// Set the provider's recent errors, oldest first.
    #[must_use]
    pub fn with_notices(mut self, notices: Vec<ProviderNotice>) -> Self {
        self.notices = notices;
        self
    }

    /// Set the provider-reported rate-limit-hit count.
    #[must_use]
    pub fn with_rate_limit_hits(mut self, hits: Option<u64>) -> Self {
        self.rate_limit_hits = hits;
        self
    }

    /// Set the provider-reported byte throughput.
    #[must_use]
    pub fn with_bytes(mut self, bytes: Option<u64>) -> Self {
        self.bytes = bytes;
        self
    }

    /// Mark the provider deliberately disabled (parked settings watch).
    #[must_use]
    pub fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }
}

impl CacheSnapshot {
    #[must_use]
    pub fn new(entries: Vec<CacheCatalogEntry>, total_disk_bytes: Option<u64>) -> Self {
        Self {
            entries,
            total_disk_bytes,
        }
    }
}

impl AuthoritativeSessionSnapshot {
    /// Construct from required identity + refcount + gap count and the
    /// subscription's `state` with the time it began (`state_since`; see
    /// [`state_since`](Self::state_since) for what the time means). The sampled
    /// `LiveStats` fields (`seq_position`, timestamps, `latency_ns`) default to
    /// `None`; set them with the `with_*` builders.
    #[must_use]
    pub fn new(
        instrument: Instrument,
        kind: EventKind,
        subscriber_refcount: u32,
        gap_count: u64,
        state: SubscriptionState,
        state_since: Timestamp,
    ) -> Self {
        Self {
            instrument,
            kind,
            subscriber_refcount,
            seq_position: None,
            last_source_ts: None,
            last_rx_ts: None,
            latency_ns: None,
            gap_count,
            recent_gaps: Vec::new(),
            last_gap_rx_ts: None,
            fanout_lost: 0,
            backfilling: false,
            connection: StreamConnection::Pending,
            state,
            state_since,
        }
    }

    /// Set this substream's connection phase.
    #[must_use]
    pub fn with_connection(mut self, connection: StreamConnection) -> Self {
        self.connection = connection;
        self
    }

    /// Set the last-assigned per-pair source `seq`.
    #[must_use]
    pub fn with_seq_position(mut self, seq: Option<Seq>) -> Self {
        self.seq_position = seq;
        self
    }

    /// Set the last data-event timestamps and derive `latency_ns` from them.
    #[must_use]
    pub fn with_timestamps(
        mut self,
        last_source_ts: Option<Timestamp>,
        last_rx_ts: Option<Timestamp>,
    ) -> Self {
        self.last_source_ts = last_source_ts;
        self.last_rx_ts = last_rx_ts;
        self.latency_ns = match (last_source_ts, last_rx_ts) {
            (Some(s), Some(r)) => Some(r.0 - s.0),
            _ => None,
        };
        self
    }

    /// Set the recent gap-span detail.
    #[must_use]
    pub fn with_gaps(
        mut self,
        recent_gaps: Vec<GapSpan>,
        last_gap_rx_ts: Option<Timestamp>,
    ) -> Self {
        self.recent_gaps = recent_gaps;
        self.last_gap_rx_ts = last_gap_rx_ts;
        self
    }

    /// Set the count of data events the fan-out dropped on full channels
    /// (see [`fanout_lost`](Self::fanout_lost)).
    #[must_use]
    pub fn with_fanout_lost(mut self, fanout_lost: u64) -> Self {
        self.fanout_lost = fanout_lost;
        self
    }

    /// Set the backfill-in-progress flag.
    #[must_use]
    pub fn with_backfilling(mut self, backfilling: bool) -> Self {
        self.backfilling = backfilling;
        self
    }
}

impl ResumeBufferSnapshot {
    #[must_use]
    pub fn new(capacity: usize, occupancy: usize, dropped_events: u64) -> Self {
        Self {
            capacity,
            occupancy,
            dropped_events,
            forgotten_states: 0,
        }
    }

    /// Set the count of owed states this client will never be sent (see
    /// [`forgotten_states`](Self::forgotten_states)).
    #[must_use]
    pub fn with_forgotten_states(mut self, forgotten_states: u64) -> Self {
        self.forgotten_states = forgotten_states;
        self
    }
}

impl ClientSessionSnapshot {
    #[must_use]
    pub fn new(
        id: ClientSessionId,
        subscriptions: Vec<SubscriptionRef>,
        resume_buffer: ResumeBufferSnapshot,
    ) -> Self {
        Self {
            id,
            subscriptions,
            resume_buffer,
        }
    }
}

/// `s` moved into `state` since `since`.
#[cfg(test)]
pub(crate) fn in_state(
    mut s: AuthoritativeSessionSnapshot,
    state: SubscriptionState,
    since: Timestamp,
) -> AuthoritativeSessionSnapshot {
    s.state = state;
    s.state_since = since;
    s
}

#[cfg(test)]
mod tests {
    use super::{
        AuthoritativeSessionSnapshot, CacheSnapshot, ClientSessionId, ClientSessionSnapshot,
        ConnectionState, ProviderNotice, ProviderSnapshot, ProviderSurfaces, ResumeBufferSnapshot,
        StreamConnection, SubscriptionRef, SurfaceOutcome, SystemSnapshot,
    };
    use crate::{
        Adjustment, BarInterval, CacheCatalogEntry, DisconnectCause, EventKind, GapSpan,
        Instrument, ProviderId, Seq, SubscriptionState, Timestamp,
    };

    #[test]
    fn ids_are_monotonic_and_distinct() {
        let a = ClientSessionId::next();
        let b = ClientSessionId::next();
        assert_ne!(a, b);
        assert!(b.0 > a.0);
    }

    #[test]
    fn snapshot_enrichment_defaults_and_builders() {
        let inst = Instrument::from_static(ProviderId::from_static("p"), "AAPL");
        let s = AuthoritativeSessionSnapshot::new(
            inst.clone(),
            EventKind::Trade,
            1,
            0,
            SubscriptionState::Pending,
            Timestamp(0),
        );
        assert_eq!(s.state, SubscriptionState::Pending);
        assert_eq!(s.state_since, Timestamp(0));
        assert!(s.recent_gaps.is_empty());
        assert_eq!(s.last_gap_rx_ts, None);
        assert!(!s.backfilling);
        let span = GapSpan {
            from_source_ts: Timestamp(1),
            to_source_ts: Timestamp(2),
        };
        let s = s
            .with_gaps(vec![span.clone()], Some(Timestamp(3)))
            .with_backfilling(true);
        assert_eq!(s.recent_gaps, vec![span]);
        assert_eq!(s.last_gap_rx_ts, Some(Timestamp(3)));
        assert!(s.backfilling);

        let p = ProviderSnapshot::new(
            ProviderId::from_static("p"),
            ConnectionState::Unknown,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            0,
            None,
        );
        assert!(p.enabled); // default: enabled (embedder Static sources)
        assert_eq!(p.surfaces, ProviderSurfaces::default());
        assert!(!p.with_enabled(false).enabled);
    }

    #[test]
    fn surface_builders_set_one_surface_each() {
        let history = SurfaceOutcome::ok(Timestamp(1));
        let live = SurfaceOutcome::failing(Timestamp(2), "down");
        let surfaces = ProviderSurfaces::default()
            .with_history(history.clone())
            .with_live(live.clone());
        assert_eq!(surfaces.history, history);
        assert_eq!(surfaces.live, live);
        let only_history = ProviderSurfaces::default().with_history(history.clone());
        assert_eq!(only_history.history, history);
        assert_eq!(only_history.live, SurfaceOutcome::Unknown);
    }

    #[test]
    fn surface_outcomes_build_what_they_say() {
        let at = Timestamp(7);
        assert_eq!(SurfaceOutcome::ok(at), SurfaceOutcome::Ok { at });
        assert_eq!(
            SurfaceOutcome::failing(at, "HTTP 500"),
            SurfaceOutcome::Failing {
                at,
                error: "HTTP 500".to_string()
            }
        );
    }

    #[test]
    fn connection_state_is_snake_case_and_reads_the_old_names() {
        for (state, text, old) in [
            (ConnectionState::Unknown, "unknown", "Unknown"),
            (ConnectionState::Connected, "connected", "Connected"),
            (
                ConnectionState::Disconnected,
                "disconnected",
                "Disconnected",
            ),
            (
                ConnectionState::Unauthenticated,
                "unauthenticated",
                "Unauthenticated",
            ),
        ] {
            assert_eq!(
                serde_json::to_value(state).unwrap(),
                serde_json::json!(text)
            );
            for name in [old, text] {
                let read: ConnectionState =
                    serde_json::from_value(serde_json::json!(name)).expect(name);
                assert_eq!(read, state);
            }
        }
    }

    #[test]
    fn snapshot_serde_round_trips() {
        let inst = Instrument::from_static(ProviderId::from_static("p"), "AAPL");
        let snapshot = SystemSnapshot {
            captured_at: Timestamp(1_700_000_000),
            providers: vec![ProviderSnapshot {
                provider: ProviderId::from_static("p"),
                connection_state: ConnectionState::Connected,
                history_fetches: 3,
                history_fetch_coalesced: 1,
                live_starts: 2,
                subscribes: 4,
                unsubscribes: 1,
                reconnects: 1,
                rate_limit_hits: Some(5),
                messages: 99,
                bytes: Some(4096),
                gaps_emitted: 2,
                last_error: Some("boom".to_string()),
                enabled: false,
                active_subscriptions: 3,
                surfaces: ProviderSurfaces {
                    history: SurfaceOutcome::Failing {
                        at: Timestamp(40),
                        error: "HTTP 401".to_string(),
                    },
                    live: SurfaceOutcome::Ok { at: Timestamp(41) },
                },
                notices: vec![ProviderNotice::new(Timestamp(39), "boom")],
            }],
            cache: CacheSnapshot {
                entries: vec![
                    CacheCatalogEntry::new(
                        Instrument::from_static(ProviderId::from_static("p"), "AAPL"),
                        EventKind::Bar(BarInterval::OneMinute),
                        Adjustment::All,
                        vec![GapSpan {
                            from_source_ts: Timestamp(0),
                            to_source_ts: Timestamp(100),
                        }],
                        10,
                    )
                    .with_est_bytes(Some(560)),
                ],
                total_disk_bytes: None,
            },
            authoritative_sessions: vec![AuthoritativeSessionSnapshot {
                instrument: inst.clone(),
                kind: EventKind::Trade,
                subscriber_refcount: 2,
                seq_position: Some(Seq(7)),
                last_source_ts: Some(Timestamp(123)),
                last_rx_ts: Some(Timestamp(130)),
                latency_ns: Some(7),
                gap_count: 1,
                recent_gaps: vec![GapSpan {
                    from_source_ts: Timestamp(0),
                    to_source_ts: Timestamp(100),
                }],
                last_gap_rx_ts: Some(Timestamp(9)),
                fanout_lost: 3,
                backfilling: true,
                connection: StreamConnection::Down {
                    since: Timestamp(11),
                    cause: DisconnectCause::Unauthenticated,
                },
                state: SubscriptionState::Down {
                    cause: crate::DownCause::Provider(DisconnectCause::Unauthenticated),
                },
                state_since: Timestamp(11),
            }],
            client_sessions: vec![ClientSessionSnapshot {
                id: ClientSessionId(42),
                subscriptions: vec![SubscriptionRef {
                    instrument: inst,
                    kind: EventKind::Trade,
                }],
                resume_buffer: ResumeBufferSnapshot {
                    capacity: 1024,
                    occupancy: 3,
                    dropped_events: 0,
                    forgotten_states: 2,
                },
            }],
        };
        let json = serde_json::to_string(&snapshot).unwrap();
        let back: SystemSnapshot = serde_json::from_str(&json).unwrap();
        assert_eq!(snapshot, back);
    }

    #[test]
    fn provider_snapshot_enabled_defaults_true_on_old_frames() {
        // A pre-cycle-4 frame has no `enabled` key at all; it must default to
        // `true` (a bare `#[serde(default)]` would default to `false` and
        // misrender every old-frame provider as Disabled).
        let old = r#"{
            "provider": "p",
            "connection_state": "Connected",
            "history_fetches": 0,
            "history_fetch_coalesced": 0,
            "live_starts": 0,
            "subscribes": 0,
            "unsubscribes": 0,
            "reconnects": 0,
            "rate_limit_hits": null,
            "messages": 0,
            "bytes": null,
            "gaps_emitted": 0,
            "last_error": null
        }"#;
        let p: ProviderSnapshot = serde_json::from_str(old).unwrap();
        assert!(p.enabled);
        // Likewise `surfaces`: absent means no evidence on either.
        assert_eq!(p.surfaces, ProviderSurfaces::default());
        assert!(p.notices.is_empty());
    }

    #[test]
    fn authoritative_session_snapshot_gap_and_backfill_fields_default_on_old_frames() {
        // A pre-cycle-4 frame has no `recent_gaps`/`backfilling` keys.
        // `last_gap_rx_ts` was already an `Option` and is fine as-is.
        let inst = Instrument::from_static(ProviderId::from_static("p"), "AAPL");
        let json = serde_json::to_string(&AuthoritativeSessionSnapshot::new(
            inst,
            EventKind::Trade,
            1,
            0,
            SubscriptionState::Pending,
            Timestamp(0),
        ))
        .unwrap();
        let mut value: serde_json::Value = serde_json::from_str(&json).unwrap();
        let obj = value.as_object_mut().unwrap();
        obj.remove("recent_gaps");
        obj.remove("backfilling");
        let old = serde_json::to_string(&value).unwrap();

        let s: AuthoritativeSessionSnapshot = serde_json::from_str(&old).unwrap();
        assert!(s.recent_gaps.is_empty());
        assert_eq!(s.last_gap_rx_ts, None);
        assert!(!s.backfilling);
    }

    #[test]
    fn fanout_lost_rides_the_wire_and_is_zero_on_frames_without_it() {
        let inst = Instrument::from_static(ProviderId::from_static("p"), "AAPL");
        let snapshot = AuthoritativeSessionSnapshot::new(
            inst,
            EventKind::Trade,
            1,
            0,
            SubscriptionState::Pending,
            Timestamp(0),
        )
        .with_fanout_lost(7);
        let mut value = serde_json::to_value(&snapshot).unwrap();
        let back: AuthoritativeSessionSnapshot = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(back.fanout_lost, 7);

        value.as_object_mut().unwrap().remove("fanout_lost");
        let old: AuthoritativeSessionSnapshot = serde_json::from_value(value).unwrap();
        assert_eq!(old.fanout_lost, 0);
    }

    #[test]
    fn forgotten_states_rides_the_wire_and_is_zero_on_frames_without_it() {
        let snapshot = ResumeBufferSnapshot::new(8, 1, 3).with_forgotten_states(4);
        let mut value = serde_json::to_value(&snapshot).unwrap();
        let back: ResumeBufferSnapshot = serde_json::from_value(value.clone()).unwrap();
        assert_eq!((back.dropped_events, back.forgotten_states), (3, 4));

        value.as_object_mut().unwrap().remove("forgotten_states");
        let old: ResumeBufferSnapshot = serde_json::from_value(value).unwrap();
        assert_eq!((old.dropped_events, old.forgotten_states), (3, 0));
    }
}
