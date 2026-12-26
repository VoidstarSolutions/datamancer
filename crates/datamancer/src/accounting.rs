//! Per-provider call accounting for the Phase 3 introspection snapshot.
//!
//! [`ProviderAccounting`] is a lock-free struct of atomics held per provider id
//! in `DatamancerInner` and shared with the controller of each live session and
//! each query. It collects counters at three points:
//!
//! - **Cold call sites** (`session.rs`): `start_live`, `subscribe`,
//!   `unsubscribe`, and each `fetch_history` spawn — these run where the
//!   `Datamancer`/controller holds the handle directly.
//! - **The single-flight re-tile**: a coalesced (deduplicated) historical fetch.
//! - **The stream (`forward`)**: live-data throughput and the connection /
//!   reconnect / gap state, and the provider's errors (its last error and its
//!   notices), folded from what the provider sends at receipt.
//!
//! Byte throughput and rate-limit hits are invisible at all three points (they
//! live inside the provider's monomorphic loop), so they are folded in from
//! [`datamancer_core::ProviderMetrics`] at snapshot time and reported as
//! `Option`.
//!
//! Reads are sampled (`Relaxed`) with no cross-field consistency guarantee — the
//! snapshot is diagnostic, and determinism is per pair, so a few-nanosecond
//! skew across counters is acceptable.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};

use datamancer_core::{
    ConnectionState, Control, ControlKind, CredentialStanding, DisconnectCause, Error, MarketEvent,
    ProviderEvent, ProviderNotice, ProviderSurfaces, StreamConnection, SubscriptionRef, Surface,
    SurfaceOutcome, Timestamp,
};

use crate::client_session::ConnectionChange;

/// Lock-free per-provider call/throughput counters.
#[derive(Debug)]
pub(crate) struct ProviderAccounting {
    history_fetches: AtomicU64,
    history_fetch_coalesced: AtomicU64,
    live_starts: AtomicU64,
    subscribes: AtomicU64,
    unsubscribes: AtomicU64,
    reconnects: AtomicU64,
    messages: AtomicU64,
    gaps_emitted: AtomicU64,
    /// Whether any of this provider's substreams has ever connected. The live
    /// connection state itself is **not** kept here: it is derived at snapshot
    /// time from the active substreams' own phases
    /// ([`Self::connection_state`]), so a parallel counter cannot drift from
    /// them. This flag only decides how a provider with no active substream
    /// reads (`Disconnected`, not `Unknown`).
    ever_connected: std::sync::atomic::AtomicBool,
    /// The provider's errors and its surfaces' outcomes, behind one mutex
    /// (cold, set rarely) so one read sees them together.
    outcomes: std::sync::Mutex<Outcomes>,
    /// Whether the provider's credentials were rejected: a disconnect
    /// that carried `DisconnectCause::Unauthenticated`, or an open refused
    /// as [`Error::Unauthenticated`]; cleared on the next successful
    /// connect. Sticky so a provider whose last substream has gone keeps
    /// reporting the rejection. Read only for a provider that does not
    /// track its key ([`Self::connection_state`]).
    auth_failed: std::sync::atomic::AtomicBool,
}

impl Default for ProviderAccounting {
    fn default() -> Self {
        Self {
            history_fetches: AtomicU64::new(0),
            history_fetch_coalesced: AtomicU64::new(0),
            live_starts: AtomicU64::new(0),
            subscribes: AtomicU64::new(0),
            unsubscribes: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
            messages: AtomicU64::new(0),
            gaps_emitted: AtomicU64::new(0),
            ever_connected: std::sync::atomic::AtomicBool::new(false),
            outcomes: std::sync::Mutex::new(Outcomes::default()),
            auth_failed: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

impl ProviderAccounting {
    // --- write side ---------------------------------------------------------

    /// One upstream `fetch_history` call (per gap *segment*, not per `query()`
    /// or `session()` call).
    pub(crate) fn record_history_fetch(&self) {
        self.history_fetches.fetch_add(1, Ordering::Relaxed);
    }

    /// One historical fetch elided because a concurrent single-flight winner
    /// already filled the byte-identical range.
    pub(crate) fn record_history_fetch_coalesced(&self) {
        self.history_fetch_coalesced.fetch_add(1, Ordering::Relaxed);
    }

    /// One `start_live` call.
    pub(crate) fn record_live_start(&self) {
        self.live_starts.fetch_add(1, Ordering::Relaxed);
    }

    /// One upstream `subscribe` call for `subscription` (call count, not
    /// active-subscription delta). A new subscription of the pair starts
    /// with no refusal standing.
    pub(crate) fn record_subscribe(&self, subscription: &SubscriptionRef) {
        self.subscribes.fetch_add(1, Ordering::Relaxed);
        self.forget_refusal(subscription);
    }

    /// One upstream `unsubscribe` call for `subscription`, which ends it,
    /// and its refusal with it. A session lets its provider side go only
    /// through this call, having stopped reading what the provider sends,
    /// so no refusal of the subscription is recorded after it.
    pub(crate) fn record_unsubscribe(&self, subscription: &SubscriptionRef) {
        self.unsubscribes.fetch_add(1, Ordering::Relaxed);
        self.forget_refusal(subscription);
    }

    /// Drop the refusal standing for `subscription`, if any: it has ended,
    /// or a new subscription of its pair has begun.
    fn forget_refusal(&self, subscription: &SubscriptionRef) {
        if let Ok(mut outcomes) = self.outcomes.lock() {
            outcomes.refused.remove(subscription);
        }
    }

    /// Fold one forwarded event into the throughput counters. `live` is true
    /// for an authoritative live session (fan-out present); only then does a data
    /// event count as a `message` (live-data throughput). A `Gap` the controller
    /// emits is counted here too. Provider-originated controls are folded at
    /// receipt instead ([`Self::record_provider_control`]), so a control held in
    /// a backfill ring, or evicted from it, is never missed.
    pub(crate) fn record_forwarded(&self, ev: &MarketEvent, live: bool) {
        match ev {
            MarketEvent::Trade(_) | MarketEvent::Quote(_) | MarketEvent::Bar(_) => {
                if live {
                    self.messages.fetch_add(1, Ordering::Relaxed);
                }
            }
            MarketEvent::Control(Control {
                kind: ControlKind::Gap { .. },
                ..
            }) => {
                self.gaps_emitted.fetch_add(1, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    /// Fold one event **received from the provider** (before any buffering
    /// or delivery) by the session of `subscription`, together with the phase
    /// transition that substream recorded for it, stamped with its receipt
    /// `at`.
    /// Connect/disconnect counters move only on a real transition — a
    /// duplicate connect is `ConnectionChange::None` and counts nothing —
    /// while the auth classification and the error text are taken from every
    /// event that carries them. The live surface moves on every connect, on
    /// every disconnect but a deliberate `Disabled` drop, on a refused
    /// subscribe and on an acknowledged one; a venue error leaves it alone.
    /// A refused subscribe stands for `subscription` until it is
    /// acknowledged, disconnected or ended.
    pub(crate) fn record_provider_control(
        &self,
        subscription: &SubscriptionRef,
        ev: &ProviderEvent,
        change: ConnectionChange,
        at: Timestamp,
    ) {
        if let ConnectionChange::Connected { reconnect } = change {
            self.ever_connected.store(true, Ordering::Relaxed);
            self.auth_failed.store(false, Ordering::Relaxed);
            if reconnect {
                self.reconnects.fetch_add(1, Ordering::Relaxed);
            }
        }
        if matches!(
            ev,
            ProviderEvent::Subscription { .. } | ProviderEvent::Disconnected { .. }
        ) {
            self.forget_refusal(subscription);
        }
        match ev {
            ProviderEvent::Connected | ProviderEvent::Subscription { active: true } => {
                self.record_live_outcome(SurfaceOutcome::ok(at));
            }
            ProviderEvent::Disconnected { reason, cause } => {
                if *cause == DisconnectCause::Unauthenticated {
                    self.record_auth_failure();
                    self.record_error(Surface::Live, at, reason);
                }
                if *cause != DisconnectCause::Disabled {
                    self.record_live_outcome(SurfaceOutcome::failing(at, reason.clone()));
                }
            }
            ProviderEvent::SubscribeFailed { message } => {
                if let Ok(mut outcomes) = self.outcomes.lock() {
                    outcomes.record_error(Surface::Live, at, message);
                    outcomes.record_refusal(subscription, at, message);
                    outcomes.record_outcome(Surface::Live, SurfaceOutcome::failing(at, message));
                }
            }
            ProviderEvent::Error { message } => {
                self.record_error(Surface::Live, at, message);
            }
            ProviderEvent::Data(_)
            | ProviderEvent::Subscription { active: false }
            | ProviderEvent::DataState { .. }
            | ProviderEvent::Gap { .. } => {}
        }
    }

    /// Record a rejection of the provider's credentials.
    fn record_auth_failure(&self) {
        self.auth_failed.store(true, Ordering::Relaxed);
    }

    pub(crate) fn record_history_outcome(&self, outcome: SurfaceOutcome) {
        self.record_outcome(Surface::History, outcome);
    }

    pub(crate) fn record_live_outcome(&self, outcome: SurfaceOutcome) {
        self.record_outcome(Surface::Live, outcome);
    }

    /// Record `outcome` on `surface`; a success hides the last error when it
    /// came from that surface before the success, or in its instant and
    /// arrived first.
    fn record_outcome(&self, surface: Surface, outcome: SurfaceOutcome) {
        if let Ok(mut outcomes) = self.outcomes.lock() {
            outcomes.record_outcome(surface, outcome);
        }
    }

    /// Record an error on `surface` at `at`: the provider's last error unless
    /// a newer error or a newer success on `surface` is already recorded, and
    /// a notice placed by `at`. A venue error, a refused subscribe, an auth
    /// rejection and a failed live open are the live surface's; a failed
    /// history fetch is the history surface's.
    pub(crate) fn record_error(&self, surface: Surface, at: Timestamp, message: &str) {
        if let Ok(mut outcomes) = self.outcomes.lock() {
            outcomes.record_error(surface, at, message);
        }
    }

    /// Record a failed live open (`start_live`/`subscribe` returned `Err`, so
    /// no controller and no substream exist to carry the evidence). The error
    /// text becomes `last_error` and the live surface's error; an
    /// [`Error::Unauthenticated`] also records the sticky auth rejection, so
    /// a provider that never connected because it has no usable credentials
    /// reads `Unauthenticated`, not `Unknown`. [`Error::ProviderDisabled`] is
    /// no attempt and records nothing.
    pub(crate) fn record_open_failure(&self, error: &Error, at: Timestamp) {
        match error {
            Error::ProviderDisabled { .. } => return,
            Error::Unauthenticated { .. } => self.record_auth_failure(),
            _ => {}
        }
        let message = error.to_string();
        self.record_error(Surface::Live, at, &message);
        self.record_live_outcome(SurfaceOutcome::failing(at, message));
    }
}

/// A provider's errors and its surfaces' outcomes: the newest error, each
/// surface's record, and the newest [`ProviderNotice::KEPT`] notices, oldest
/// first. A provider's sessions record at their own pace, so an error or an
/// outcome can arrive after a newer one: each is placed by time, not by
/// arrival.
#[derive(Debug, Default)]
struct Outcomes {
    /// The newest error recorded; the last error unless a success on its
    /// surface after it is recorded ([`Self::last_error`]).
    newest_error: Option<NewestError>,
    /// The refused subscribe standing for each subscription, until it is
    /// acknowledged, disconnected or ended, which the live surface reads
    /// ([`Self::read`]).
    refused: HashMap<SubscriptionRef, Refusal>,
    /// How many errors and outcomes have been recorded: the arrival of the
    /// next, which orders those of one instant.
    arrivals: u64,
    history: SurfaceRecord,
    live: SurfaceRecord,
    notices: VecDeque<ProviderNotice>,
}

/// When a record was made: its time, then its arrival among the records
/// of that time. A later `at`, or the same `at` and a later arrival, is
/// newer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Recorded {
    at: Timestamp,
    arrival: u64,
}

/// One surface's newest outcome and when its newest success was recorded.
#[derive(Debug, Default)]
struct SurfaceRecord {
    outcome: SurfaceOutcome,
    newest_ok: Option<Recorded>,
}

impl SurfaceRecord {
    /// Record `outcome`, arrived as `arrival`: a success is the newest
    /// success unless a newer one is recorded, and the outcome is held
    /// unless it is older than the one held.
    fn record(&mut self, outcome: SurfaceOutcome, arrival: u64) {
        if let SurfaceOutcome::Ok { at, .. } = outcome {
            self.newest_ok = self.newest_ok.max(Some(Recorded { at, arrival }));
        }
        replace_unless_older(&mut self.outcome, outcome);
    }
}

/// The provider's newest error, with the surface it came from and when.
#[derive(Debug)]
struct NewestError {
    surface: Surface,
    recorded: Recorded,
    text: String,
}

/// A refused subscribe: when, and the venue's words.
#[derive(Debug)]
struct Refusal {
    at: Timestamp,
    text: String,
}

impl Outcomes {
    fn surface(&self, surface: Surface) -> &SurfaceRecord {
        match surface {
            Surface::History => &self.history,
            Surface::Live => &self.live,
        }
    }

    fn surface_mut(&mut self, surface: Surface) -> &mut SurfaceRecord {
        match surface {
            Surface::History => &mut self.history,
            Surface::Live => &mut self.live,
        }
    }

    fn surfaces(&self) -> ProviderSurfaces {
        ProviderSurfaces::default()
            .with_history(self.history.outcome.clone())
            .with_live(self.live.outcome.clone())
    }

    /// The arrival the next record takes.
    fn arrive(&mut self) -> u64 {
        let arrival = self.arrivals;
        self.arrivals += 1;
        arrival
    }

    /// Record `outcome` on `surface`.
    fn record_outcome(&mut self, surface: Surface, outcome: SurfaceOutcome) {
        let arrival = self.arrive();
        self.surface_mut(surface).record(outcome, arrival);
    }

    /// Record a refused subscribe of `subscription` at `at`, unless a newer
    /// one is recorded for it.
    fn record_refusal(&mut self, subscription: &SubscriptionRef, at: Timestamp, text: &str) {
        if self
            .refused
            .get(subscription)
            .is_none_or(|standing| standing.at <= at)
        {
            let text = text.to_string();
            self.refused
                .insert(subscription.clone(), Refusal { at, text });
        }
    }

    /// Record `text` on `surface` at `at`. It is the newest error unless an
    /// error newer than it is already recorded. Its notice goes in by time;
    /// a notice of a kept notice's text folds into it, at the later of the
    /// two times and in that time's place, so the copies of one venue
    /// error, which every subscription's session records at its own pace,
    /// are one notice however they interleave with another error's copies.
    fn record_error(&mut self, surface: Surface, at: Timestamp, text: &str) {
        let recorded = Recorded {
            at,
            arrival: self.arrive(),
        };
        if self
            .newest_error
            .as_ref()
            .is_none_or(|newest| newest.recorded.at <= at)
        {
            self.newest_error = Some(NewestError {
                surface,
                recorded,
                text: text.to_string(),
            });
        }
        let kept = self.notices.iter().position(|kept| kept.text == text);
        let notice = match kept.and_then(|i| self.notices.remove(i)) {
            Some(mut notice) => {
                notice.at = notice.at.max(at);
                notice
            }
            None => ProviderNotice::new(at, text),
        };
        let place = self.notices.partition_point(|kept| kept.at <= notice.at);
        self.notices.insert(place, notice);
        if self.notices.len() > ProviderNotice::KEPT {
            self.notices.pop_front();
        }
    }

    /// The provider's last error: the newest error, unless a success on its
    /// surface newer than it is recorded: a later one, or one in its own
    /// instant that arrived after it.
    fn last_error(&self) -> Option<String> {
        self.newest_error
            .as_ref()
            .filter(|newest| {
                self.surface(newest.surface)
                    .newest_ok
                    .is_none_or(|ok| ok < newest.recorded)
            })
            .map(|newest| newest.text.clone())
    }

    /// The last error, the surfaces and the notices. While a subscription
    /// stays refused, another's success shows no recovery: the live surface
    /// reads failing, with the newest standing refusal unless it already
    /// reads a failure, and the last error is that refusal unless another
    /// error stands.
    fn read(&self) -> ErrorsAndSurfaces {
        let mut surfaces = self.surfaces();
        let mut last_error = self.last_error();
        let standing = self.refused.values().max_by_key(|refusal| refusal.at);
        if let Some(refusal) = standing {
            if !matches!(surfaces.live, SurfaceOutcome::Failing { .. }) {
                surfaces = surfaces.with_live(SurfaceOutcome::failing(refusal.at, &refusal.text));
            }
            last_error = last_error.or_else(|| Some(refusal.text.clone()));
        }
        ErrorsAndSurfaces {
            last_error,
            surfaces,
            notices: self.notices.iter().cloned().collect(),
        }
    }
}

/// A provider's last error, its surfaces and its notices, read together.
#[derive(Debug, Default)]
pub(crate) struct ErrorsAndSurfaces {
    pub(crate) last_error: Option<String>,
    pub(crate) surfaces: ProviderSurfaces,
    /// The recent notices, oldest first.
    pub(crate) notices: Vec<ProviderNotice>,
}

/// A provider's sessions fold its controls at their own pace, so an outcome
/// can reach a surface after a newer one; the newest stays. Outcomes are
/// ordered by wall clock, so a backward clock step hides outcomes until one
/// is stamped past the held one. A creator's `Ok` is stamped when its
/// subscribe returns, so a disconnect in the instant between the provider's
/// ack and that stamp can be ordered before it.
fn replace_unless_older(surface: &mut SurfaceOutcome, outcome: SurfaceOutcome) {
    let concluded = |outcome: &SurfaceOutcome| match outcome {
        SurfaceOutcome::Ok { at, .. } | SurfaceOutcome::Failing { at, .. } => Some(*at),
        _ => None,
    };
    if concluded(&outcome) >= concluded(surface) {
        *surface = outcome;
    }
}

// --- read side (sampled; consumed by `Datamancer::snapshot`) ----------------
impl ProviderAccounting {
    pub(crate) fn history_fetches(&self) -> u64 {
        self.history_fetches.load(Ordering::Relaxed)
    }

    pub(crate) fn history_fetch_coalesced(&self) -> u64 {
        self.history_fetch_coalesced.load(Ordering::Relaxed)
    }

    pub(crate) fn live_starts(&self) -> u64 {
        self.live_starts.load(Ordering::Relaxed)
    }

    pub(crate) fn subscribes(&self) -> u64 {
        self.subscribes.load(Ordering::Relaxed)
    }

    pub(crate) fn unsubscribes(&self) -> u64 {
        self.unsubscribes.load(Ordering::Relaxed)
    }

    pub(crate) fn reconnects(&self) -> u64 {
        self.reconnects.load(Ordering::Relaxed)
    }

    pub(crate) fn messages(&self) -> u64 {
        self.messages.load(Ordering::Relaxed)
    }

    pub(crate) fn gaps_emitted(&self) -> u64 {
        self.gaps_emitted.load(Ordering::Relaxed)
    }

    /// The provider's connection state, derived from the phases of its active
    /// substreams sampled in the same snapshot (`streams`), so it can never
    /// disagree with them: `Connected` while any is `Up`; otherwise
    /// `Unauthenticated` if any is down on an auth rejection; otherwise
    /// `Disconnected` if any is down; otherwise (all still `Pending`) `Unknown`,
    /// a connect in flight. With no active substream: a rejected key
    /// (`Unauthenticated`), then ever having connected (`Disconnected`), else
    /// `Unknown`. Whether the key stands rejected is the provider's
    /// `standing` when it tracks its key, and this record's last rejection
    /// otherwise.
    pub(crate) fn connection_state(
        &self,
        streams: impl IntoIterator<Item = StreamConnection>,
        standing: CredentialStanding,
    ) -> ConnectionState {
        let (mut any, mut up, mut down, mut unauthenticated) = (false, false, false, false);
        for phase in streams {
            any = true;
            match phase {
                StreamConnection::Up { .. } => up = true,
                StreamConnection::Down { cause, .. } => {
                    down = true;
                    unauthenticated |= cause == DisconnectCause::Unauthenticated;
                }
                // `Pending`, and any phase a future core adds (`non_exhaustive`):
                // not evidence either way.
                _ => {}
            }
        }
        if up {
            ConnectionState::Connected
        } else if unauthenticated || (!any && self.key_rejected(standing)) {
            ConnectionState::Unauthenticated
        } else if down || (!any && self.ever_connected.load(Ordering::Relaxed)) {
            ConnectionState::Disconnected
        } else {
            ConnectionState::Unknown
        }
    }

    /// Whether the provider's key stands rejected: as the provider reports
    /// it, or, for one that does not track its key, as this record has it.
    fn key_rejected(&self, standing: CredentialStanding) -> bool {
        match standing {
            CredentialStanding::Accepted => false,
            CredentialStanding::Rejected => true,
            // `Untracked`, and any standing a future core adds
            // (`non_exhaustive`).
            _ => self.auth_failed.load(Ordering::Relaxed),
        }
    }

    /// The provider's last error, its surfaces and its notices, read under
    /// one lock so they never disagree within one snapshot. A refusal
    /// standing for one subscription stands whatever the others recorded
    /// after it.
    pub(crate) fn errors_and_surfaces(&self) -> ErrorsAndSurfaces {
        self.outcomes.lock().map(|o| o.read()).unwrap_or_default()
    }

    #[cfg(test)]
    pub(crate) fn last_error(&self) -> Option<String> {
        self.errors_and_surfaces().last_error
    }

    #[cfg(test)]
    pub(crate) fn notices(&self) -> Vec<ProviderNotice> {
        self.errors_and_surfaces().notices
    }

    #[cfg(test)]
    pub(crate) fn surfaces(&self) -> ProviderSurfaces {
        self.errors_and_surfaces().surfaces
    }
}

#[cfg(test)]
mod tests {
    use super::{ConnectionChange, ProviderAccounting};
    use datamancer_core::CredentialStanding;
    use datamancer_core::{
        ConnectionState, Control, ControlKind, DisconnectCause, EventKind, GapSpan, Instrument,
        MarketEvent, Price, ProviderEvent, ProviderId, ProviderNotice, ProviderSurfaces, Seq,
        StreamConnection, SubscriptionRef, Surface, SurfaceOutcome, Timestamp, Trade,
    };

    /// The trades subscription of `symbol`.
    fn pair(symbol: &'static str) -> SubscriptionRef {
        SubscriptionRef {
            instrument: Instrument::from_static(ProviderId::from_static("p"), symbol),
            kind: EventKind::Trade,
        }
    }

    fn trade() -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: Instrument::from_static(ProviderId::from_static("p"), "X"),
            source_ts: Timestamp(1),
            rx_ts: Timestamp(2),
            seq: Seq(0),
            price: Price::from_f64_round(1.0),
            size: datamancer_core::Quantity::from_units(1),
        })
    }

    fn control(kind: ControlKind) -> MarketEvent {
        MarketEvent::Control(Control {
            at: Timestamp(0),
            kind,
        })
    }

    #[test]
    fn cold_counters_increment() {
        let a = ProviderAccounting::default();
        a.record_history_fetch();
        a.record_history_fetch();
        a.record_history_fetch_coalesced();
        a.record_live_start();
        a.record_subscribe(&pair("X"));
        a.record_unsubscribe(&pair("X"));
        assert_eq!(a.history_fetches(), 2);
        assert_eq!(a.history_fetch_coalesced(), 1);
        assert_eq!(a.live_starts(), 1);
        assert_eq!(a.subscribes(), 1);
        assert_eq!(a.unsubscribes(), 1);
    }

    #[test]
    fn messages_count_only_when_live() {
        let a = ProviderAccounting::default();
        a.record_forwarded(&trade(), false); // historical forward: not a message
        a.record_forwarded(&trade(), true); // live forward: counts
        assert_eq!(a.messages(), 1);
    }

    fn up() -> StreamConnection {
        StreamConnection::Up {
            since: Timestamp(1),
        }
    }

    fn down(cause: DisconnectCause) -> StreamConnection {
        StreamConnection::Down {
            since: Timestamp(2),
            cause,
        }
    }

    fn connected() -> ProviderEvent {
        ProviderEvent::Connected
    }

    fn disconnected(reason: &str, cause: DisconnectCause) -> ProviderEvent {
        ProviderEvent::Disconnected {
            reason: reason.to_string(),
            cause,
        }
    }

    #[test]
    fn connection_state_is_derived_from_the_active_substreams() {
        let a = ProviderAccounting::default();
        // Nothing active, never connected: Unknown.
        assert_eq!(
            a.connection_state([], CredentialStanding::Untracked),
            ConnectionState::Unknown
        );
        // A connect in flight: still Unknown (Connecting), not Disconnected.
        assert_eq!(
            a.connection_state([StreamConnection::Pending], CredentialStanding::Untracked),
            ConnectionState::Unknown
        );
        // Any Up wins, whatever the others are doing.
        assert_eq!(
            a.connection_state(
                [
                    down(DisconnectCause::Error),
                    up(),
                    StreamConnection::Pending
                ],
                CredentialStanding::Untracked
            ),
            ConnectionState::Connected
        );
        // All down: Disconnected; an auth rejection among them wins.
        assert_eq!(
            a.connection_state(
                [down(DisconnectCause::Error), StreamConnection::Pending],
                CredentialStanding::Untracked
            ),
            ConnectionState::Disconnected
        );
        assert_eq!(
            a.connection_state(
                [
                    down(DisconnectCause::Error),
                    down(DisconnectCause::Unauthenticated),
                ],
                CredentialStanding::Untracked
            ),
            ConnectionState::Unauthenticated
        );
    }

    #[test]
    fn reconnects_count_transitions_only() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::Connected { reconnect: false },
            Timestamp(1),
        );
        assert_eq!(a.reconnects(), 0, "a first connect is not a reconnect");
        // A duplicate connect while already up is no transition: nothing moves.
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::None,
            Timestamp(1),
        );
        assert_eq!(a.reconnects(), 0);
        a.record_provider_control(
            &pair("X"),
            &disconnected("ws closed", DisconnectCause::Error),
            ConnectionChange::Disconnected,
            Timestamp(1),
        );
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::Connected { reconnect: true },
            Timestamp(1),
        );
        assert_eq!(a.reconnects(), 1);
    }

    #[test]
    fn sticky_facts_decide_with_no_active_substream() {
        let a = ProviderAccounting::default();
        // Rejected credentials, then the substream is gone: still Unauthenticated.
        a.record_provider_control(
            &pair("X"),
            &disconnected("auth rejected", DisconnectCause::Unauthenticated),
            ConnectionChange::Disconnected,
            Timestamp(1),
        );
        assert_eq!(
            a.connection_state([], CredentialStanding::Untracked),
            ConnectionState::Unauthenticated
        );
        assert_eq!(a.last_error(), Some("auth rejected".to_string()));
        // A successful connect clears the rejection; once that substream is
        // gone too the provider reads Disconnected (it has connected before).
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::Connected { reconnect: true },
            Timestamp(1),
        );
        assert_eq!(
            a.connection_state([up()], CredentialStanding::Untracked),
            ConnectionState::Connected
        );
        assert_eq!(
            a.connection_state([], CredentialStanding::Untracked),
            ConnectionState::Disconnected
        );
    }

    #[test]
    fn plain_disconnect_does_not_mark_unauthenticated() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("X"),
            &disconnected("ws closed", DisconnectCause::Error),
            ConnectionChange::Disconnected,
            Timestamp(1),
        );
        assert_eq!(
            a.connection_state([], CredentialStanding::Untracked),
            ConnectionState::Unknown
        );
        assert_eq!(a.last_error(), None);
    }

    fn failing(at: i64, error: &str) -> SurfaceOutcome {
        SurfaceOutcome::failing(Timestamp(at), error)
    }

    fn ok(at: i64) -> SurfaceOutcome {
        SurfaceOutcome::ok(Timestamp(at))
    }

    #[test]
    fn history_outcomes_land_on_the_history_surface_only() {
        let a = ProviderAccounting::default();
        assert_eq!(a.surfaces(), ProviderSurfaces::default());
        a.record_history_outcome(failing(10, "HTTP 401"));
        let s = a.surfaces();
        assert_eq!(s.history, failing(10, "HTTP 401"));
        assert_eq!(s.live, SurfaceOutcome::Unknown, "live untouched");
        assert_eq!(a.last_error(), None, "detail is the controller's to set");
        a.record_history_outcome(ok(20));
        assert_eq!(a.surfaces().history, ok(20));
    }

    /// Controllers fold what a provider broadcasts at their own pace, so an
    /// outcome can arrive after a newer one.
    #[test]
    fn an_outcome_older_than_the_one_held_is_ignored() {
        let a = ProviderAccounting::default();
        a.record_live_outcome(ok(20));
        a.record_live_outcome(failing(10, "stale disconnect"));
        assert_eq!(a.surfaces().live, ok(20));
        a.record_live_outcome(failing(20, "same instant"));
        assert_eq!(a.surfaces().live, failing(20, "same instant"));
        a.record_live_outcome(ok(30));
        a.record_provider_control(
            &pair("X"),
            &disconnected("stale", DisconnectCause::Error),
            ConnectionChange::Disconnected,
            Timestamp(25),
        );
        assert_eq!(a.surfaces().live, ok(30));

        a.record_history_outcome(ok(50));
        a.record_history_outcome(failing(40, "stale fetch"));
        assert_eq!(a.surfaces().history, ok(50));
    }

    #[test]
    fn live_outcomes_follow_connects_faults_and_open_failures() {
        let a = ProviderAccounting::default();
        let refused = datamancer_core::Error::Unauthenticated {
            provider: ProviderId::from_static("p"),
            message: "no credentials".to_string(),
        };
        a.record_open_failure(
            &datamancer_core::Error::ProviderDisabled {
                provider: ProviderId::from_static("p"),
            },
            Timestamp(4),
        );
        assert_eq!(a.surfaces().live, SurfaceOutcome::Unknown);
        assert_eq!(a.last_error(), None);
        a.record_open_failure(&refused, Timestamp(5));
        let s = a.surfaces();
        assert_eq!(s.live, failing(5, &refused.to_string()));
        assert_eq!(s.history, SurfaceOutcome::Unknown);
        // A connect clears it.
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::Connected { reconnect: false },
            Timestamp(6),
        );
        assert_eq!(a.surfaces().live, ok(6));
        // A duplicate connect is still a successful attempt.
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::None,
            Timestamp(7),
        );
        assert_eq!(a.surfaces().live, ok(7));
        // A fault disconnect fails it with the reason.
        a.record_provider_control(
            &pair("X"),
            &disconnected("ws closed", DisconnectCause::Error),
            ConnectionChange::Disconnected,
            Timestamp(8),
        );
        assert_eq!(a.surfaces().live, failing(8, "ws closed"));
        // A venue error is not an outcome on either surface.
        a.record_provider_control(
            &pair("X"),
            &venue_error("boom"),
            ConnectionChange::None,
            Timestamp(9),
        );
        assert_eq!(a.surfaces().live, failing(8, "ws closed"));
        // A deliberate disable is not an attempt: untouched.
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::Connected { reconnect: true },
            Timestamp(10),
        );
        a.record_provider_control(
            &pair("X"),
            &disconnected("disabled", DisconnectCause::Disabled),
            ConnectionChange::Disconnected,
            Timestamp(11),
        );
        assert_eq!(a.surfaces().live, ok(10));
    }

    fn subscribe_failed(message: &str) -> ProviderEvent {
        ProviderEvent::SubscribeFailed {
            message: message.to_string(),
        }
    }

    #[test]
    fn a_refused_subscribe_fails_the_live_surface() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::Connected { reconnect: false },
            Timestamp(4),
        );
        a.record_provider_control(
            &pair("X"),
            &subscribe_failed("refused"),
            ConnectionChange::None,
            Timestamp(5),
        );
        assert_eq!(a.surfaces().live, failing(5, "refused"));
    }

    #[test]
    fn an_acknowledged_subscription_clears_it() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::Connected { reconnect: false },
            Timestamp(4),
        );
        a.record_provider_control(
            &pair("X"),
            &subscribe_failed("refused"),
            ConnectionChange::None,
            Timestamp(5),
        );
        a.record_provider_control(
            &pair("X"),
            &ProviderEvent::Subscription { active: true },
            ConnectionChange::None,
            Timestamp(6),
        );
        assert_eq!(a.surfaces().live, ok(6));
        assert_eq!(a.last_error(), None);
    }

    /// A reconnect's refused re-subscribe arrives in the same instant as its
    /// connect: the refusal is the newer word.
    #[test]
    fn a_refusal_at_the_connects_own_instant_still_reads_failing() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::Connected { reconnect: true },
            Timestamp(4),
        );
        a.record_provider_control(
            &pair("X"),
            &subscribe_failed("refused"),
            ConnectionChange::None,
            Timestamp(4),
        );
        assert_eq!(a.surfaces().live, failing(4, "refused"));
    }

    /// One pair refused at 5, another acknowledged at 6, recorded in
    /// either order: until the refused pair ends, the live surface reads
    /// its refusal and the detail keeps it.
    #[test]
    fn a_refused_pair_keeps_the_live_surface_failing_beside_another_pairs_ack() {
        let refusal = (pair("A"), subscribe_failed("A refused"), Timestamp(5));
        let ack = (
            pair("B"),
            ProviderEvent::Subscription { active: true },
            Timestamp(6),
        );
        for order in [[&refusal, &ack], [&ack, &refusal]] {
            let a = ProviderAccounting::default();
            a.record_provider_control(
                &pair("B"),
                &connected(),
                ConnectionChange::Connected { reconnect: false },
                Timestamp(4),
            );
            for (pair, ev, at) in order {
                a.record_provider_control(pair, ev, ConnectionChange::None, *at);
            }
            let read = a.errors_and_surfaces();
            assert_eq!(read.surfaces.live, failing(5, "A refused"));
            assert_eq!(read.last_error.as_deref(), Some("A refused"));
            a.record_unsubscribe(&pair("A"));
            let recovered = a.errors_and_surfaces();
            assert_eq!(recovered.surfaces.live, ok(6), "once the refused pair ends");
            assert_eq!(recovered.last_error, None);
        }
    }

    /// A pair's refusal stands until the pair is acknowledged or ends, and
    /// a new subscription of the pair starts with none.
    #[test]
    fn a_pairs_refusal_ends_with_its_ack_or_its_end() {
        let refused = |a: &ProviderAccounting| {
            a.record_provider_control(
                &pair("A"),
                &subscribe_failed("refused"),
                ConnectionChange::None,
                Timestamp(5),
            );
            a.record_live_outcome(ok(6));
        };
        let a = ProviderAccounting::default();
        refused(&a);
        assert_eq!(a.errors_and_surfaces().surfaces.live, failing(5, "refused"));
        a.record_provider_control(
            &pair("A"),
            &ProviderEvent::Subscription { active: true },
            ConnectionChange::None,
            Timestamp(7),
        );
        assert_eq!(a.errors_and_surfaces().surfaces.live, ok(7), "acknowledged");
        refused(&a);
        a.record_unsubscribe(&pair("A"));
        assert_eq!(a.errors_and_surfaces().surfaces.live, ok(7), "ended");
        refused(&a);
        a.record_subscribe(&pair("A"));
        assert_eq!(
            a.errors_and_surfaces().surfaces.live,
            ok(7),
            "subscribed anew"
        );
    }

    /// A refused pair that went down with its connection is not refused:
    /// the recorded outcome stands.
    #[test]
    fn a_stream_down_with_its_connection_is_not_a_refusal() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("A"),
            &subscribe_failed("refused"),
            ConnectionChange::None,
            Timestamp(5),
        );
        a.record_provider_control(
            &pair("A"),
            &disconnected("ws closed", DisconnectCause::Error),
            ConnectionChange::Disconnected,
            Timestamp(5),
        );
        a.record_live_outcome(ok(6));
        let read = a.errors_and_surfaces();
        assert_eq!(read.surfaces.live, ok(6));
        assert_eq!(read.last_error, None);
    }

    /// An error and a success in one instant: the one that arrived last
    /// decides the detail.
    #[test]
    fn in_one_instant_the_later_arrival_decides_the_detail() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::None,
            Timestamp(4),
        );
        a.record_provider_control(
            &pair("X"),
            &ProviderEvent::Error {
                message: "refused".to_string(),
            },
            ConnectionChange::None,
            Timestamp(4),
        );
        assert_eq!(a.last_error().as_deref(), Some("refused"), "error last");
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::None,
            Timestamp(4),
        );
        assert_eq!(a.last_error(), None, "success last");
    }

    /// A provider that does not track its key reads unauthenticated from
    /// the rejection this record saw; one that does is read as it reports,
    /// whatever this record saw: accepted clears a recorded rejection, and
    /// rejected stands with none recorded.
    #[test]
    fn the_provider_that_tracks_its_key_decides_whether_it_stands_rejected() {
        let a = ProviderAccounting::default();
        assert_eq!(
            a.connection_state([], CredentialStanding::Untracked),
            ConnectionState::Unknown,
            "no rejection recorded"
        );
        assert_eq!(
            a.connection_state([], CredentialStanding::Rejected),
            ConnectionState::Unauthenticated,
            "the provider reports its key rejected, with nothing recorded"
        );
        a.record_provider_control(
            &pair("X"),
            &disconnected("auth rejected", DisconnectCause::Unauthenticated),
            ConnectionChange::Disconnected,
            Timestamp(5),
        );
        assert_eq!(
            a.connection_state([], CredentialStanding::Untracked),
            ConnectionState::Unauthenticated
        );
        assert_eq!(
            a.connection_state([], CredentialStanding::Accepted),
            ConnectionState::Unknown,
            "the provider reports its key accepted"
        );
        assert_eq!(
            a.connection_state(
                [down(DisconnectCause::Unauthenticated)],
                CredentialStanding::Accepted
            ),
            ConnectionState::Unauthenticated,
            "an open subscription reads its own stream"
        );
    }

    #[test]
    fn gaps_and_last_error_from_control() {
        let a = ProviderAccounting::default();
        a.record_forwarded(
            &control(ControlKind::Gap {
                subscription: datamancer_core::SubscriptionRef {
                    instrument: Instrument::from_static(ProviderId::from_static("p"), "X"),
                    kind: datamancer_core::EventKind::Trade,
                },
                span: Some(GapSpan::new(Timestamp(1), Timestamp(2))),
            }),
            true,
        );
        assert_eq!(a.gaps_emitted(), 1);
        assert_eq!(a.last_error(), None);
        a.record_provider_control(
            &pair("X"),
            &ProviderEvent::SubscribeFailed {
                message: "boom".to_string(),
            },
            ConnectionChange::None,
            Timestamp(1),
        );
        assert_eq!(a.last_error(), Some("boom".to_string()));
    }

    fn venue_error(message: &str) -> ProviderEvent {
        ProviderEvent::Error {
            message: message.to_string(),
        }
    }

    fn texts(a: &ProviderAccounting) -> Vec<(i64, String)> {
        a.notices().into_iter().map(|n| (n.at.0, n.text)).collect()
    }

    #[test]
    fn a_providers_error_is_a_notice_with_its_time() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("X"),
            &venue_error("HTTP 403"),
            ConnectionChange::None,
            Timestamp(7),
        );
        assert_eq!(
            a.notices(),
            vec![ProviderNotice::new(Timestamp(7), "HTTP 403")]
        );
        assert_eq!(a.last_error(), Some("HTTP 403".to_string()));
    }

    #[test]
    fn notices_keep_the_newest_sixteen() {
        assert_eq!(ProviderNotice::KEPT, 16);
        let a = ProviderAccounting::default();
        for i in 0..20 {
            a.record_error(Surface::Live, Timestamp(i), &format!("error {i}"));
        }
        let kept: Vec<(i64, String)> = (4..20).map(|i| (i, format!("error {i}"))).collect();
        assert_eq!(texts(&a), kept, "the oldest go first");
    }

    /// A venue error reaches every subscription's sink, and each session
    /// records its copy: the copies are one notice, at the newest copy's
    /// time. A real repeat folds the same way, an older notice's included,
    /// and the folded notice becomes the newest.
    #[test]
    fn a_repeat_of_a_kept_notice_folds_into_it() {
        let a = ProviderAccounting::default();
        for (at, text) in [
            (5, "HTTP 403"),
            (6, "HTTP 403"),
            (7, "other"),
            (8, "HTTP 403"),
        ] {
            a.record_provider_control(
                &pair("X"),
                &venue_error(text),
                ConnectionChange::None,
                Timestamp(at),
            );
        }
        assert_eq!(
            texts(&a),
            vec![(7, "other".to_string()), (8, "HTTP 403".to_string())]
        );
    }

    /// Two sessions each record copies of two venue errors, A then B, at
    /// their own pace, so the copies interleave: they are still two notices.
    #[test]
    fn interleaved_copies_of_two_venue_errors_are_two_notices() {
        let a = ProviderAccounting::default();
        for (at, text) in [(5, "A"), (6, "B"), (7, "A"), (8, "B")] {
            a.record_provider_control(
                &pair("X"),
                &venue_error(text),
                ConnectionChange::None,
                Timestamp(at),
            );
        }
        assert_eq!(texts(&a), vec![(7, "A".to_string()), (8, "B".to_string())]);
    }

    /// After a recovery the detail no longer shows a past error; the notice
    /// keeps it, with when it happened.
    #[test]
    fn a_newer_success_on_its_surface_clears_the_detail() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("X"),
            &ProviderEvent::Error {
                message: "refused".to_string(),
            },
            ConnectionChange::None,
            Timestamp(5),
        );
        a.record_history_outcome(ok(9));
        assert_eq!(a.last_error(), Some("refused".to_string()), "other surface");
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::None,
            Timestamp(4),
        );
        assert_eq!(a.last_error(), Some("refused".to_string()), "older success");
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::None,
            Timestamp(6),
        );
        assert_eq!(a.last_error(), None, "a connect after it");
        assert_eq!(texts(&a), vec![(5, "refused".to_string())]);

        a.record_error(Surface::History, Timestamp(10), "HTTP 401");
        a.record_live_outcome(ok(11));
        assert_eq!(
            a.last_error(),
            Some("HTTP 401".to_string()),
            "other surface"
        );
        a.record_history_outcome(ok(12));
        assert_eq!(a.last_error(), None, "a fetch after it");
    }

    /// A rejection is recovered from by the next connect (the auth flag and
    /// the detail both clear), and a failed open by the next connect too.
    #[test]
    fn a_connect_after_a_rejection_or_failed_open_clears_the_detail() {
        let a = ProviderAccounting::default();
        a.record_provider_control(
            &pair("X"),
            &disconnected("auth rejected", DisconnectCause::Unauthenticated),
            ConnectionChange::Disconnected,
            Timestamp(1),
        );
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::Connected { reconnect: true },
            Timestamp(2),
        );
        assert_eq!(a.last_error(), None);
        a.record_open_failure(
            &datamancer_core::Error::Provider {
                provider: ProviderId::from_static("p"),
                message: "HTTP 500".to_string(),
            },
            Timestamp(3),
        );
        assert!(a.last_error().is_some());
        a.record_provider_control(
            &pair("X"),
            &connected(),
            ConnectionChange::None,
            Timestamp(4),
        );
        assert_eq!(a.last_error(), None);
        assert_eq!(a.notices().len(), 2);
    }

    /// Two sessions of one provider record at their own pace: one's history
    /// fetch fails and is recorded at 5, another's succeeds at 6, and the
    /// success reaches the accounting first. The success is newer than the
    /// error on the error's own surface, so the detail must not show it.
    #[test]
    fn an_error_older_than_a_success_already_recorded_on_its_surface_is_not_the_detail() {
        let a = ProviderAccounting::default();
        a.record_history_outcome(ok(6));
        a.record_history_outcome(SurfaceOutcome::failing(
            Timestamp(5),
            "HTTP 500".to_string(),
        ));
        a.record_error(Surface::History, Timestamp(5), "HTTP 500");
        assert!(
            matches!(a.surfaces().history, SurfaceOutcome::Ok { .. }),
            "the newer success stays the history surface's outcome"
        );
        assert_eq!(
            a.last_error(),
            None,
            "a success at 6 on the history surface is newer than the error at 5"
        );
    }

    /// Two sessions record their errors at their own pace: B received at 8
    /// reaches the accounting before A received at 7. The notices are still
    /// oldest first, and the last error is the newer one.
    #[test]
    fn errors_recorded_out_of_order_keep_the_notices_oldest_first() {
        let a = ProviderAccounting::default();
        a.record_error(Surface::Live, Timestamp(8), "B");
        a.record_error(Surface::Live, Timestamp(7), "A");
        assert_eq!(
            texts(&a),
            vec![(7, "A".to_string()), (8, "B".to_string())],
            "notices are oldest first"
        );
        assert_eq!(a.last_error(), Some("B".to_string()), "the last error is B");
    }

    /// One snapshot reads the provider's `last_error`, `surfaces` and
    /// `notices` in one call, as `Datamancer::snapshot` does. Its `last_error`
    /// is never an error that a success shown on its surface in the same
    /// snapshot is newer than, and never older than an uncleared error its
    /// notices show.
    #[test]
    fn one_snapshot_never_shows_a_cleared_error_as_the_detail() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        let a = Arc::new(ProviderAccounting::default());
        let done = Arc::new(AtomicBool::new(false));
        let writer = {
            let (a, done) = (a.clone(), done.clone());
            std::thread::spawn(move || {
                for i in 0..200_000_i64 {
                    a.record_error(Surface::Live, Timestamp(2 * i), &format!("e{}", 2 * i));
                    a.record_live_outcome(SurfaceOutcome::ok(Timestamp(2 * i + 1)));
                }
                done.store(true, Ordering::SeqCst);
            })
        };
        let mut beside_ok = Vec::new();
        let mut behind = Vec::new();
        while !done.load(Ordering::SeqCst) {
            let super::ErrorsAndSurfaces {
                last_error: detail,
                surfaces,
                notices,
            } = a.errors_and_surfaces();
            let detail_at = detail
                .as_deref()
                .map(|d| d.trim_start_matches('e').parse::<i64>().unwrap());
            if let (Some(err_at), SurfaceOutcome::Ok { at, .. }) = (detail_at, &surfaces.live)
                && at.0 >= err_at
            {
                beside_ok.push(format!("detail e{err_at} beside live Ok at {}", at.0));
            }
            let newest_notice = notices.last().map(|n| n.at.0);
            let live_ok = match &surfaces.live {
                SurfaceOutcome::Ok { at, .. } => Some(at.0),
                _ => None,
            };
            if let Some(n) = newest_notice
                && live_ok.is_none_or(|ok| ok < n)
                && detail_at != Some(n)
            {
                behind.push(format!(
                    "detail {detail:?} while notice e{n} is uncleared (live {live_ok:?})"
                ));
            }
        }
        writer.join().unwrap();
        assert!(
            beside_ok.is_empty() && behind.is_empty(),
            "{} beside a newer Ok (first {:?}); {} behind an uncleared notice (first {:?})",
            beside_ok.len(),
            beside_ok.first(),
            behind.len(),
            behind.first()
        );
    }
}
