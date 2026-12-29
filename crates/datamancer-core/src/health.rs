//! App-facing health reduction of [`SystemSnapshot`] (spec 2026-07-05, cycle 4).
//!
//! Pure types + a pure reduction — assembly stays in `datamancer`, transport
//! in `datamancer-client`. Stream health is per pair: no aggregate of
//! stream health across pairs is ever computed (a provider's state does
//! summarize its pairs' connections). `Liveness`/`latency` derive from
//! wall-clock fields (`captured_at`, `last_rx_ts`, `latency_ns`) —
//! observability only, never engine logic.
//!
//! The schema judges health on evidence, not silence. A stream's liveness
//! reads its subscription's `state`: `Live` and `Gapped` are read only while
//! the state is `Up`; `Stale` only while it is `Down` on a fault. `Stale` is
//! a soft error (the subscription is down on a fault — not a deliberate
//! disable, and not a provider-wide error, which is the provider's
//! `detail`); `Quiet` is listening with nothing arriving; `AwaitingData` is
//! subscribed with no first event yet; provider `Idle` is enabled with
//! nothing requested, except that a known fault (`Unauthenticated`) wins over
//! it.
//!
//! Quiet boundary: the check is **strictly greater than** the threshold
//! (`captured_at - last_rx_ts > quiet_after_ns`), so exact-threshold age
//! counts as `Live`, not `Quiet` (a cycle-1 triage residual, locked in by a
//! boundary test rather than "fixed").
//!
//! Known blind spot: a socket that stays open and goes silent produces no
//! disconnect, so it reads `Quiet`, not `Stale`, until the provider
//! detects it (no liveness probe exists at the provider boundary yet).
//!
//! Per-surface health: [`ProviderHealth::surfaces`] reports the `history` and
//! `live` surfaces apart, each as the [`crate::SurfaceOutcome`] of its last
//! concluded attempt.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use crate::{
    event::{EventKind, GapSpan, SubscriptionState, Timestamp},
    instrument::{Instrument, ProviderId},
    snapshot::{
        AuthoritativeSessionSnapshot, ConnectionState, ProviderNotice, ProviderSnapshot,
        ProviderSurfaces, SystemSnapshot,
    },
};

/// A typed, versioned, app-renderable reduction of [`SystemSnapshot`]:
/// "is my market data healthy?" for an end-user application. One entry per
/// `(instrument, kind)` in [`streams`](Self::streams) — no aggregate of
/// stream health across pairs exists or is implied; each provider's state in
/// [`providers`](Self::providers) folds only its pairs' connection phases,
/// not their liveness or gaps.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct HealthView {
    /// Shape version of this view; bump on breaking changes to the reduction.
    pub schema_version: u32,
    pub daemon: DaemonHealth,
    pub providers: Vec<ProviderHealth>,
    /// One entry per `(instrument, kind)`. Of a pair's sessions it reads one
    /// that has not ended when there is one (else it reads
    /// [`SubscriptionState::Ended`]), and among those the one that moved into
    /// its state last, or the first listed at the same instant.
    pub streams: Vec<StreamHealth>,
}

/// Daemon-process-level health.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DaemonHealth {
    /// The serving process's version. `None` out of the pure reduction — the
    /// caller (facade after the `ping` handshake, or the embedding library)
    /// assigns it, because the snapshot does not carry it.
    pub version: Option<String>,
    /// The daemon's active credential-store backend (`"keychain"`,
    /// `"secret-service"`, `"credential-manager"`, `"file"`). `None` out of the
    /// pure reduction — the
    /// caller stamps it (facade, from the `ping` handshake), and `None` also
    /// means "daemon predates the credential broker". A surprising `"file"`
    /// on a desktop host is visible here rather than silent.
    pub credential_backend: Option<String>,
    /// Wall-clock at snapshot assembly (observability).
    pub captured_at: Timestamp,
    /// The daemon's live/paper [`Switch`]. `None` out of the pure reduction —
    /// the daemon stamps it — and from a daemon that predates the field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub switch: Option<Switch>,
}

/// The daemon's live/paper switch: which mode the whole daemon runs in, and
/// who set it.
///
/// A mode is carried as its wire name (the name a `datamancer-provider`
/// `Mode` writes), not as a closed type, so a daemon that adds a third mode
/// never fails an older reader's whole view; a reader that acts on the mode
/// matches the names it knows and decides for itself what to do with any
/// other.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum Switch {
    /// Started standalone: the daemon's own owner sets the mode. Built with
    /// [`Switch::standalone`]; a later version may add fields, which a reader
    /// skips with `..`.
    #[non_exhaustive]
    Standalone {
        /// The mode's wire name.
        mode: String,
        /// Where the mode came from.
        from: ModeFrom,
    },
    /// Started by a launcher that has not yet said which mode to run in.
    HostedWaiting,
    /// Started by a launcher, which set the mode. Built with
    /// [`Switch::hosted`]; a later version may add fields, which a reader skips
    /// with `..`.
    #[non_exhaustive]
    Hosted {
        /// The mode's wire name.
        mode: String,
    },
    /// A state from a daemon newer than this reader.
    #[serde(other)]
    Unknown,
}

impl Switch {
    /// Started standalone, in the mode named `mode`, which came `from` where
    /// it says.
    ///
    /// # Arguments
    ///
    /// - `mode`: the mode's wire name.
    /// - `from`: where the mode came from.
    #[must_use]
    pub fn standalone(mode: impl Into<String>, from: ModeFrom) -> Self {
        Self::Standalone {
            mode: mode.into(),
            from,
        }
    }

    /// Started by a launcher, which set the mode named `mode`.
    ///
    /// # Arguments
    ///
    /// - `mode`: the mode's wire name.
    #[must_use]
    pub fn hosted(mode: impl Into<String>) -> Self {
        Self::Hosted { mode: mode.into() }
    }

    /// The mode's wire name, when this state carries one.
    #[must_use]
    pub fn mode(&self) -> Option<&str> {
        match self {
            Self::Standalone { mode, .. } | Self::Hosted { mode } => Some(mode),
            Self::HostedWaiting | Self::Unknown => None,
        }
    }
}

/// Where a standalone daemon's mode came from.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModeFrom {
    /// The owner chose it, and the daemon read the choice at start or took it
    /// since.
    Chosen,
    /// Nothing was chosen, so the daemon runs paper.
    Default,
    /// A choice was stored but could not be read, so the daemon runs paper
    /// until the owner chooses again.
    Unreadable,
    /// A source from a daemon newer than this reader.
    #[serde(other)]
    Unknown,
}

/// One provider's connection health.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderHealth {
    pub provider: ProviderId,
    pub state: ProviderState,
    /// Human-renderable detail: the provider's last error, until a newer
    /// success on the surface it came from clears it. Free text,
    /// non-contractual.
    pub detail: Option<String>,
    /// The provider's surfaces judged apart. `state` answers "is data
    /// flowing"; `surfaces` answers "did the last attempt on each surface
    /// work", and `state` is not a roll-up of them. A view from a daemon that
    /// predates the field reads [`crate::SurfaceOutcome::Unknown`] on both.
    #[serde(default)]
    pub surfaces: ProviderSurfaces,
    /// The provider's recent errors, oldest first, at most
    /// [`ProviderNotice::KEPT`]. A provider's error is reported here and on
    /// `detail`, never on a subscription's stream.
    pub notices: Vec<ProviderNotice>,
}

impl ProviderHealth {
    /// Whether nothing but times differs between this health and `other`.
    ///
    /// Every field is compared, the notices in their order, except the times
    /// a repeat moves: when each surface's last attempt concluded
    /// ([`SurfaceOutcome`](crate::SurfaceOutcome)'s `at`) and when each notice
    /// was last reported ([`ProviderNotice::at`]). An attempt that ends as the
    /// one before it did, or a repeat of the newest error, moves only such a
    /// time, so the two healths are the same here though not by `==`. A repeat
    /// of an older error also moves its notice behind the others, which is a
    /// difference, and so is the first outcome on a surface.
    ///
    /// # Arguments
    ///
    /// - `other`: the health to compare with, usually the same provider's in
    ///   another view.
    ///
    /// # Examples
    ///
    /// ```
    /// use datamancer_core::{
    ///     CacheSnapshot, ConnectionState, HealthView, ProviderId, ProviderSnapshot, SurfaceOutcome,
    ///     SystemSnapshot, Timestamp,
    /// };
    ///
    /// let id = ProviderId::from_static("scripted");
    /// let provider =
    ///     ProviderSnapshot::new(id, ConnectionState::Connected, 0, 0, 0, 0, 0, 0, 0, 0, None);
    /// let cache = CacheSnapshot::new(vec![], None);
    /// let snapshot = SystemSnapshot::new(Timestamp(0), vec![provider], cache, vec![], vec![]);
    /// let view = HealthView::from_snapshot(&snapshot, HealthView::DEFAULT_QUIET_AFTER_NS);
    ///
    /// let mut first = view.providers[0].clone();
    /// first.surfaces.history = SurfaceOutcome::ok(Timestamp(1));
    /// let mut again = first.clone();
    /// again.surfaces.history = SurfaceOutcome::ok(Timestamp(2));
    /// assert_ne!(first, again);
    /// assert!(first.same_but_for_times(&again));
    ///
    /// again.surfaces.history = SurfaceOutcome::failing(Timestamp(2), "refused");
    /// assert!(!first.same_but_for_times(&again));
    /// ```
    #[must_use]
    pub fn same_but_for_times(&self, other: &Self) -> bool {
        // No `..`: a new field must be a compile error here.
        let Self {
            provider,
            state,
            detail,
            surfaces,
            notices,
        } = self;
        *provider == other.provider
            && *state == other.state
            && *detail == other.detail
            && surfaces.same_but_for_times(&other.surfaces)
            && notices.len() == other.notices.len()
            && notices
                .iter()
                .zip(&other.notices)
                .all(|(notice, other)| notice.same_but_for_time(other))
    }
}

/// Provider connection state, app-facing.
///
/// `CompanionUnreachable` is **reserved** (spec appendix: IBKR attaches to a
/// local TWS/IB Gateway that can be down); nothing produces it yet, but it
/// exists so shipped consumers already parse it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderState {
    Connected,
    /// A requested substream has not connected yet: a connect is in flight.
    Connecting,
    Disconnected,
    /// No usable credentials: rejected, lapsed, or never provisioned (an
    /// Alpaca auth rejection produces it, and so does a live open that fails
    /// for want of credentials). Reconnecting without new credentials cannot
    /// help, so it is reported even with nothing requested — it wins over
    /// `Idle`. When it is read with no subscription open is stated at
    /// [`crate::Provider::credential_standing`]; an open subscription reads
    /// its own stream's state until it hears the next one, after a connect.
    Unauthenticated,
    /// A required companion process (e.g. IB Gateway) is unreachable (reserved).
    CompanionUnreachable,
    /// Compiled in but deliberately disabled (parked settings watch). Not an
    /// error: enable via the daemon config service.
    Disabled,
    /// Enabled, with no live substream requested. Not an error: the provider
    /// connects when something subscribes. Wins over the connection state —
    /// a provider whose last subscription ended reads `Idle`, not
    /// `Disconnected` — except a known fault that the next request would hit
    /// (`Unauthenticated`), which wins over `Idle`.
    Idle,
}

/// Per-`(instrument, kind)` stream health. Per-pair only.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StreamHealth {
    pub instrument: Instrument,
    pub kind: EventKind,
    /// The subscription's state as its session holds it: the same state its
    /// `Stream` controls carry, read here without a stream.
    pub state: SubscriptionState,
    pub liveness: Liveness,
    /// Provider-reported market time of the last live data event (a
    /// latest-value seed is not one).
    pub last_event_source_ts: Option<Timestamp>,
    /// Cumulative per-pair `ControlKind::Gap` count.
    pub gap_count: u64,
    /// `rx_ts`-derived; observability only, never engine logic.
    pub latency: Option<LatencySummary>,
}

/// Stream liveness, judged on the subscription's state, then on wall-clock
/// receipt (`rx_ts` vs the snapshot's `captured_at`) — observability only.
/// `Live` and `Gapped` are read only while the state is `Up`; `Stale` only
/// while it is `Down` on a fault, so a stream never reads `Down` beside
/// `Live`.
///
/// Precedence: `Backfilling` wins over everything (judgment is suspended
/// mid-seam). Otherwise, by [`StreamHealth::state`]:
/// - `Down` on a [fault](crate::DownCause::is_fault) is `Stale`.
/// - `Pending` is `AwaitingData`: nothing has been acknowledged on the
///   current connection, whatever arrived before it.
/// - `Up`: no `last_rx_ts` is `AwaitingData`; otherwise data older than the
///   threshold is `Quiet` (the boundary is **strict**: exact-threshold age is
///   *not* quiet — a cycle-1 triage residual, locked in); otherwise a
///   `ControlKind::Gap` received within the threshold window is `Gapped`;
///   otherwise `Live`.
/// - `Down` on a cause that is not a fault, and `Ended`: no
///   `last_rx_ts` is `AwaitingData`, otherwise `Quiet` — never `Live` or
///   `Gapped`, as no data is flowing, and never `Stale`, as neither is a
///   fault.
#[non_exhaustive]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Liveness {
    /// No live data event to judge yet (a latest-value seed does not count):
    /// the subscription is `Pending`, or it is `Up`, disabled or `Ended` with
    /// nothing received. Named apart from [`ProviderState::Idle`] ("nothing
    /// requested"), which is a different state: here something *is*
    /// requested and the first event has not arrived.
    AwaitingData,
    /// The subscription is `Up`, with data received within the threshold and
    /// no recent gap.
    Live,
    /// Soft error, needs diagnosing: the subscription is `Down` on a
    /// [fault](crate::DownCause::is_fault). Judged on the subscription's own
    /// state only — provider errors are connection-scoped and surface on the
    /// provider's `detail` and `notices`, and a failed backfill fetch is
    /// reported in-band as a `Gap` — so one stream never reads `Stale` for
    /// another's trouble. A drop that is not a fault reads `Quiet` or
    /// `AwaitingData`.
    Stale {
        /// Wall-clock receipt (`rx_ts`) of the event that took the
        /// subscription `Down` — the start of the outage it is still in, not
        /// the last data receipt.
        since: Timestamp,
    },
    /// Listening with nothing received within the threshold (an illiquid
    /// instrument, a closed session), or not served for a reason that is not
    /// a fault (a deliberate disable, `Ended`). Not an error.
    Quiet {
        /// Wall-clock receipt (`rx_ts`) of the last live data event — how
        /// long the stream has been silent.
        since: Timestamp,
    },
    /// The subscription is `Up` and a `ControlKind::Gap` was received within
    /// the threshold window; data is otherwise flowing.
    Gapped {
        /// The stream's most recent gap spans, oldest first (bounded detail
        /// behind `StreamHealth::gap_count`).
        spans: Vec<GapSpan>,
    },
    /// A historical→live backfill is in progress; staleness judgment is
    /// suspended until the seam flushes.
    Backfilling,
}

/// Latency summary for one stream (cycle 1: last observation only).
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatencySummary {
    /// Last `rx_ts - source_ts`. Signed: straddles two clocks and may be
    /// negative under clock skew (see `AuthoritativeSessionSnapshot::latency_ns`).
    pub last_ns: i64,
}

impl HealthView {
    /// Shape version of the current reduction.
    pub const SCHEMA_VERSION: u32 = 5;
    /// Default threshold: 5 seconds without a received event reads `Quiet`
    /// (and a `ControlKind::Gap` older than this no longer reads `Gapped`). It
    /// does not affect `Stale`, which is judged on the subscription's state
    /// alone.
    pub const DEFAULT_QUIET_AFTER_NS: i64 = 5_000_000_000;

    /// Reduce a [`SystemSnapshot`] to the app-facing view. Pure: no clock is
    /// read — `Quiet` compares `last_rx_ts` to the snapshot's own
    /// `captured_at` against `quiet_after_ns`.
    #[must_use]
    pub fn from_snapshot(snapshot: &SystemSnapshot, quiet_after_ns: i64) -> Self {
        let providers = snapshot
            .providers
            .iter()
            .map(|p| ProviderHealth {
                provider: p.provider.clone(),
                state: provider_state(p),
                detail: p.last_error.clone(),
                surfaces: p.surfaces.clone(),
                notices: p.notices.clone(),
            })
            .collect();
        let streams = kept(&snapshot.authoritative_sessions)
            .into_iter()
            .map(|s| StreamHealth {
                instrument: s.instrument.clone(),
                kind: s.kind,
                state: s.state,
                liveness: liveness(s, snapshot.captured_at, quiet_after_ns),
                last_event_source_ts: s.last_source_ts,
                gap_count: s.gap_count,
                latency: s.latency_ns.map(|last_ns| LatencySummary { last_ns }),
            })
            .collect();
        Self {
            schema_version: Self::SCHEMA_VERSION,
            daemon: DaemonHealth {
                version: None,
                credential_backend: None,
                captured_at: snapshot.captured_at,
                switch: None,
            },
            providers,
            streams,
        }
    }
}

/// The one session standing for each `(instrument, kind)`, in the order
/// listed: one not ended over an ended one, then the one that moved into its
/// state last, then the first listed.
fn kept(sessions: &[AuthoritativeSessionSnapshot]) -> Vec<&AuthoritativeSessionSnapshot> {
    let rank =
        |s: &AuthoritativeSessionSnapshot| (s.state != SubscriptionState::Ended, s.state_since);
    let mut best: HashMap<(&Instrument, EventKind), usize> = HashMap::new();
    for (i, s) in sessions.iter().enumerate() {
        best.entry((&s.instrument, s.kind))
            .and_modify(|b| {
                if rank(s) > rank(&sessions[*b]) {
                    *b = i;
                }
            })
            .or_insert(i);
    }
    sessions
        .iter()
        .enumerate()
        .filter(|&(i, s)| best[&(&s.instrument, s.kind)] == i)
        .map(|(_, s)| s)
        .collect()
}

/// Disabled wins; then a known fault (`Unauthenticated`: the next request
/// will fail too, so it is reported whether or not anything is requested);
/// then `Idle` when nothing is requested (whatever else the connection
/// aggregate says); then the connection aggregate.
fn provider_state(p: &ProviderSnapshot) -> ProviderState {
    if !p.enabled {
        return ProviderState::Disabled;
    }
    if p.connection_state == ConnectionState::Unauthenticated {
        return ProviderState::Unauthenticated;
    }
    if p.active_subscriptions == 0 {
        return ProviderState::Idle;
    }
    match p.connection_state {
        ConnectionState::Connected => ProviderState::Connected,
        ConnectionState::Disconnected => ProviderState::Disconnected,
        ConnectionState::Unauthenticated => ProviderState::Unauthenticated,
        ConnectionState::Unknown => ProviderState::Connecting,
    }
}

/// Precedence as documented on [`Liveness`].
fn liveness(
    s: &AuthoritativeSessionSnapshot,
    captured_at: Timestamp,
    quiet_after_ns: i64,
) -> Liveness {
    if s.backfilling {
        return Liveness::Backfilling;
    }
    match s.state {
        SubscriptionState::Down { cause } if cause.is_fault() => Liveness::Stale {
            since: s.state_since,
        },
        SubscriptionState::Down { .. } | SubscriptionState::Ended => s
            .last_rx_ts
            .map_or(Liveness::AwaitingData, |since| Liveness::Quiet { since }),
        SubscriptionState::Pending => Liveness::AwaitingData,
        SubscriptionState::Up { .. } => match s.last_rx_ts {
            None => Liveness::AwaitingData,
            Some(rx) if captured_at.0 - rx.0 > quiet_after_ns => Liveness::Quiet { since: rx },
            Some(_) => match s.last_gap_rx_ts {
                Some(gap_rx) if captured_at.0 - gap_rx.0 <= quiet_after_ns => Liveness::Gapped {
                    spans: s.recent_gaps.clone(),
                },
                _ => Liveness::Live,
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{HealthView, Liveness, ProviderState};

    mod switch {
        use crate::{HealthView, ModeFrom, Switch};

        fn read(json: &str) -> Switch {
            serde_json::from_str(json).expect(json)
        }

        #[test]
        fn switch_wire_shapes() {
            for (json, switch) in [
                (
                    r#"{"state":"standalone","mode":"live","from":"chosen"}"#,
                    Switch::Standalone {
                        mode: "live".to_owned(),
                        from: ModeFrom::Chosen,
                    },
                ),
                (r#"{"state":"hosted_waiting"}"#, Switch::HostedWaiting),
                (
                    r#"{"state":"hosted","mode":"paper"}"#,
                    Switch::Hosted {
                        mode: "paper".to_owned(),
                    },
                ),
            ] {
                assert_eq!(read(json), switch, "{json}");
                assert_eq!(serde_json::to_string(&switch).unwrap(), json);
            }
        }

        #[test]
        fn an_unknown_switch_state_reads_unknown() {
            assert_eq!(
                read(r#"{"state":"federated","mode":"live"}"#),
                Switch::Unknown
            );
        }

        /// Every source this build knows reads back as what it writes.
        #[test]
        fn every_mode_from_round_trips() {
            for from in [ModeFrom::Chosen, ModeFrom::Default, ModeFrom::Unreadable] {
                let json = serde_json::to_string(&from).unwrap();
                assert_eq!(serde_json::from_str::<ModeFrom>(&json).unwrap(), from);
            }
        }

        #[test]
        fn an_unknown_mode_from_reads_unknown() {
            assert_eq!(
                read(r#"{"state":"standalone","mode":"paper","from":"imported"}"#),
                Switch::Standalone {
                    mode: "paper".to_owned(),
                    from: ModeFrom::Unknown,
                }
            );
        }

        #[test]
        fn switch_mode_reads_the_wire_string() {
            let switch = read(r#"{"state":"hosted","mode":"sandbox"}"#);
            assert_eq!(switch.mode(), Some("sandbox"));
            assert_eq!(Switch::HostedWaiting.mode(), None);
            assert_eq!(Switch::Unknown.mode(), None);
        }

        #[test]
        fn a_health_view_without_switch_reads_none() {
            let json = r#"{"schema_version":5,"daemon":{"version":null,"credential_backend":null,"captured_at":0},"providers":[],"streams":[]}"#;
            let view: HealthView = serde_json::from_str(json).expect("view");
            assert_eq!(view.daemon.switch, None);
            let written = serde_json::to_value(&view).unwrap();
            assert!(written["daemon"].get("switch").is_none(), "{written}");
        }
    }
    use crate::snapshot::in_state;
    use crate::{
        AuthoritativeSessionSnapshot, CacheSnapshot, ConnectionState, DisconnectCause, DownCause,
        EventKind, GapSpan, Instrument, MarketDataState, ProviderId, ProviderNotice,
        ProviderSnapshot, ProviderSurfaces, StreamConnection, SubscriptionState, SurfaceOutcome,
        SystemSnapshot, Timestamp,
    };

    fn provider_snapshot(state: ConnectionState, last_error: Option<&str>) -> ProviderSnapshot {
        ProviderSnapshot::new(
            ProviderId::from_static("alpaca-crypto"),
            state,
            0,
            0,
            1,
            1,
            0,
            0,
            10,
            0,
            last_error.map(str::to_string),
        )
        // One live substream requested, so the connection state is reported;
        // `Idle` (none requested) has its own tests.
        .with_active_subscriptions(1)
    }

    /// A stream whose subscription is `Up`, the one state its data is
    /// judged in; tests of the other states set theirs.
    fn stream_snapshot(last_rx_ns: Option<i64>) -> AuthoritativeSessionSnapshot {
        let inst = Instrument::from_static(ProviderId::from_static("alpaca-crypto"), "BTC/USD");
        AuthoritativeSessionSnapshot::new(
            inst,
            EventKind::Trade,
            1,
            2,
            SubscriptionState::Up {
                data: MarketDataState::Unknown,
            },
            Timestamp(NOW - 60 * SEC),
        )
        .with_timestamps(
            last_rx_ns.map(|n| Timestamp(n - 7)),
            last_rx_ns.map(Timestamp),
        )
    }

    /// Each session moved to a pair of its own, so that each is read as its
    /// own stream.
    fn own_pairs(sessions: Vec<AuthoritativeSessionSnapshot>) -> Vec<AuthoritativeSessionSnapshot> {
        sessions
            .into_iter()
            .enumerate()
            .map(|(n, mut s)| {
                s.instrument = Instrument::new(s.instrument.provider().clone(), format!("S{n}"))
                    .expect("a letter and digits are a symbol");
                s
            })
            .collect()
    }

    fn snapshot(
        providers: Vec<ProviderSnapshot>,
        sessions: Vec<AuthoritativeSessionSnapshot>,
        captured_at_ns: i64,
    ) -> SystemSnapshot {
        SystemSnapshot::new(
            Timestamp(captured_at_ns),
            providers,
            CacheSnapshot::new(Vec::new(), None),
            sessions,
            Vec::new(),
        )
    }

    #[test]
    fn provider_states_map_from_connection_state() {
        let snap = snapshot(
            vec![
                provider_snapshot(ConnectionState::Connected, None),
                provider_snapshot(ConnectionState::Disconnected, Some("ws closed")),
                provider_snapshot(ConnectionState::Unknown, None),
            ],
            vec![],
            1_000,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.schema_version, HealthView::SCHEMA_VERSION);
        assert_eq!(view.daemon.version, None); // filled by the caller, not the reduction
        assert_eq!(view.daemon.credential_backend, None); // filled by the caller, not the reduction
        assert_eq!(view.daemon.captured_at, Timestamp(1_000));
        let states: Vec<_> = view.providers.iter().map(|p| p.state).collect();
        assert_eq!(
            states,
            vec![
                ProviderState::Connected,
                ProviderState::Disconnected,
                ProviderState::Connecting,
            ]
        );
        assert_eq!(view.providers[1].detail.as_deref(), Some("ws closed"));
    }

    #[test]
    fn liveness_is_idle_live_or_quiet_per_symbol() {
        let now = 100_000_000_000_i64; // 100s in ns
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            own_pairs(vec![
                stream_snapshot(None),                       // no data yet -> Idle
                stream_snapshot(Some(now - 1_000_000_000)),  // 1s ago -> Live
                stream_snapshot(Some(now - 30_000_000_000)), // 30s ago, no fault -> Quiet
            ]),
            now,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.streams.len(), 3); // one entry per (instrument, kind); never aggregated
        assert_eq!(view.streams[0].liveness, Liveness::AwaitingData);
        assert!(view.streams[0].latency.is_none());
        assert_eq!(view.streams[1].liveness, Liveness::Live);
        assert_eq!(view.streams[1].latency.map(|l| l.last_ns), Some(7));
        assert_eq!(
            view.streams[2].liveness,
            Liveness::Quiet {
                since: Timestamp(now - 30_000_000_000)
            }
        );
        assert_eq!(view.streams[2].gap_count, 2);
    }

    #[test]
    fn disabled_provider_is_distinguishable() {
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Unknown, None).with_enabled(false)],
            vec![],
            1_000,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.providers[0].state, ProviderState::Disabled);
    }

    #[test]
    fn unauthenticated_maps_through() {
        let snap = snapshot(
            vec![provider_snapshot(
                ConnectionState::Unauthenticated,
                Some("auth rejected"),
            )],
            vec![],
            1_000,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.providers[0].state, ProviderState::Unauthenticated);
    }

    #[test]
    fn quiet_boundary_is_strictly_greater() {
        // Exact-threshold age counts Live (cycle-1 triage residual, locked in).
        let now = 100_000_000_000_i64;
        let exactly = now - HealthView::DEFAULT_QUIET_AFTER_NS;
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            vec![stream_snapshot(Some(exactly))],
            now,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.streams[0].liveness, Liveness::Live);
    }

    #[test]
    fn gapped_when_recent_gap_and_not_stale() {
        let now = 100_000_000_000_i64;
        let span = GapSpan {
            from_source_ts: Timestamp(1),
            to_source_ts: Timestamp(2),
        };
        let s = stream_snapshot(Some(now - 1_000_000_000)) // fresh data
            .with_gaps(vec![span.clone()], Some(Timestamp(now - 2_000_000_000))); // gap 2s ago
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            vec![s],
            now,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(
            view.streams[0].liveness,
            Liveness::Gapped { spans: vec![span] }
        );
    }

    #[test]
    fn quiet_wins_over_gapped_and_backfilling_wins_over_all() {
        let now = 100_000_000_000_i64;
        let span = GapSpan {
            from_source_ts: Timestamp(1),
            to_source_ts: Timestamp(2),
        };
        // Old data + old gap => Quiet (gap outside window).
        let quiet = stream_snapshot(Some(now - 30_000_000_000))
            .with_gaps(vec![span.clone()], Some(Timestamp(now - 30_000_000_000)));
        // Backfilling => Backfilling even with old data.
        let backfilling = stream_snapshot(Some(now - 30_000_000_000)).with_backfilling(true);
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            own_pairs(vec![quiet, backfilling]),
            now,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert!(matches!(view.streams[0].liveness, Liveness::Quiet { .. }));
        assert_eq!(view.streams[1].liveness, Liveness::Backfilling);
    }

    #[test]
    fn quiet_short_circuits_before_gapped_even_with_a_recent_gap() {
        // Old data (30s) with a *recent* gap (2s ago, inside the 5s window)
        // must still resolve to Quiet: proves the Quiet branch is checked
        // (and short-circuits) before Gapped is considered, not just that
        // Quiet wins when the gap also happens to be old.
        let now = 100_000_000_000_i64;
        let span = GapSpan {
            from_source_ts: Timestamp(1),
            to_source_ts: Timestamp(2),
        };
        let quiet_with_recent_gap = stream_snapshot(Some(now - 30_000_000_000))
            .with_gaps(vec![span], Some(Timestamp(now - 2_000_000_000)));
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            vec![quiet_with_recent_gap],
            now,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert!(matches!(view.streams[0].liveness, Liveness::Quiet { .. }));
    }

    #[test]
    fn schema_version_is_5() {
        let snap = snapshot(vec![], vec![], 0);
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.schema_version, 5);
    }

    #[test]
    fn v2_wire_golden() {
        // Golden JSON for the new variants, including hand-built
        // CompanionUnreachable (nothing produces it — spec appendix fixture).
        let span = GapSpan {
            from_source_ts: Timestamp(1),
            to_source_ts: Timestamp(2),
        };
        for (liveness, wire) in [
            (Liveness::Backfilling, r#""backfilling""#.to_string()),
            (
                Liveness::Gapped { spans: vec![span] },
                r#"{"gapped":{"spans":[{"from_source_ts":1,"to_source_ts":2}]}}"#.to_string(),
            ),
        ] {
            assert_eq!(serde_json::to_string(&liveness).unwrap(), wire);
        }
        assert_eq!(
            serde_json::to_string(&ProviderState::Disabled).unwrap(),
            r#""disabled""#
        );
        assert_eq!(
            serde_json::to_string(&ProviderState::CompanionUnreachable).unwrap(),
            r#""companion_unreachable""#
        );
    }

    #[test]
    fn ibkr_reserved_states_serde_round_trip() {
        // Alpaca auth rejections produce Unauthenticated; CompanionUnreachable
        // is still reserved for IBKR (spec appendix). Guard both wire names so
        // shipped apps parse them.
        for (state, wire) in [
            (ProviderState::Unauthenticated, "\"unauthenticated\""),
            (
                ProviderState::CompanionUnreachable,
                "\"companion_unreachable\"",
            ),
        ] {
            let json = serde_json::to_string(&state).unwrap();
            assert_eq!(json, wire);
            let back: ProviderState = serde_json::from_str(&json).unwrap();
            assert_eq!(back, state);
        }
    }

    #[test]
    fn health_view_serde_round_trips() {
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            vec![stream_snapshot(Some(50))],
            1_000,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        let json = serde_json::to_string(&view).unwrap();
        let back: HealthView = serde_json::from_str(&json).unwrap();
        assert_eq!(view, back);
    }

    /// A stream's health carries its subscription's state as its session
    /// holds it, and a view's JSON spells it in snake case.
    #[test]
    fn a_stream_carries_its_subscription_state() {
        let down = SubscriptionState::Down {
            cause: DownCause::Provider(DisconnectCause::Unauthenticated),
        };
        let mut quote = in_state(stream_snapshot(Some(50)), down, Timestamp(NOW - 60 * SEC));
        quote.kind = EventKind::Quote;
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            vec![
                in_state(
                    stream_snapshot(Some(50)),
                    SubscriptionState::Pending,
                    Timestamp(NOW - 60 * SEC),
                ),
                quote,
            ],
            1_000,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        let states: Vec<_> = view.streams.iter().map(|s| s.state).collect();
        assert_eq!(states, [SubscriptionState::Pending, down]);
        let json = serde_json::to_value(&view).unwrap();
        assert_eq!(json["streams"][0]["state"], serde_json::json!("pending"));
        assert_eq!(
            json["streams"][1]["state"],
            serde_json::json!({ "down": { "cause": { "provider": "unauthenticated" } } })
        );
    }

    fn streams_of(sessions: Vec<AuthoritativeSessionSnapshot>) -> Vec<super::StreamHealth> {
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            sessions,
            NOW,
        );
        HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS).streams
    }

    /// A pair whose ended session clients still hold, beside a fresh one,
    /// has one stream entry: the fresh session's.
    #[test]
    fn a_pair_with_an_ended_and_a_fresh_session_has_one_stream_the_fresh_one() {
        let ended = in_state(
            stream_snapshot(Some(NOW - SEC)),
            SubscriptionState::Ended,
            Timestamp(NOW),
        );
        let fresh = in_state(
            stream_snapshot(Some(NOW - 2 * SEC)),
            SubscriptionState::Pending,
            Timestamp(NOW - 3 * SEC),
        );
        for sessions in [
            vec![ended.clone(), fresh.clone()],
            vec![fresh.clone(), ended.clone()],
        ] {
            let streams = streams_of(sessions);
            assert_eq!(streams.len(), 1, "{streams:?}");
            assert_eq!(streams[0].state, SubscriptionState::Pending);
            assert_eq!(streams[0].last_event_source_ts, fresh.last_source_ts);
        }
    }

    /// A pair with only an ended session clients still hold has one stream
    /// entry, reading `Ended`.
    #[test]
    fn a_pair_with_only_an_ended_session_has_one_stream_reading_ended() {
        let streams = streams_of(vec![in_state(
            stream_snapshot(Some(NOW - SEC)),
            SubscriptionState::Ended,
            Timestamp(NOW),
        )]);
        assert_eq!(streams.len(), 1, "{streams:?}");
        assert_eq!(streams[0].state, SubscriptionState::Ended);
    }

    /// Two sessions of a pair that are both open read as the one that moved
    /// into its state last, whichever is listed first.
    #[test]
    fn a_pair_with_two_open_sessions_has_one_stream_the_newer() {
        let older = in_state(
            stream_snapshot(Some(NOW - SEC)),
            SubscriptionState::Up {
                data: MarketDataState::Unknown,
            },
            Timestamp(NOW - 60 * SEC),
        );
        let newer = in_state(
            stream_snapshot(None),
            SubscriptionState::Pending,
            Timestamp(NOW - 3 * SEC),
        );
        for sessions in [
            vec![older.clone(), newer.clone()],
            vec![newer.clone(), older.clone()],
        ] {
            let streams = streams_of(sessions);
            assert_eq!(streams.len(), 1, "{streams:?}");
            assert_eq!(streams[0].state, SubscriptionState::Pending);
        }
    }

    #[test]
    fn of_two_ended_sessions_of_a_pair_at_one_instant_the_first_listed_stands() {
        let ended = |last_rx| {
            in_state(
                stream_snapshot(Some(last_rx)),
                SubscriptionState::Ended,
                Timestamp(NOW),
            )
        };
        let (one, other) = (ended(NOW - SEC), ended(NOW - 2 * SEC));
        for (first, second) in [(&one, &other), (&other, &one)] {
            let streams = streams_of(vec![first.clone(), second.clone()]);
            assert_eq!(streams.len(), 1, "{streams:?}");
            assert_eq!(streams[0].last_event_source_ts, first.last_source_ts);
        }
    }

    /// Of two ended sessions of a pair, the one that ended later stands,
    /// whichever is listed first.
    #[test]
    fn of_two_ended_sessions_of_a_pair_the_later_ended_stands() {
        let ended = |last_rx, at| {
            in_state(
                stream_snapshot(Some(last_rx)),
                SubscriptionState::Ended,
                Timestamp(at),
            )
        };
        let earlier = ended(NOW - SEC, NOW - 5 * SEC);
        let later = ended(NOW - 2 * SEC, NOW);
        for sessions in [
            vec![earlier.clone(), later.clone()],
            vec![later.clone(), earlier.clone()],
        ] {
            let streams = streams_of(sessions);
            assert_eq!(streams.len(), 1, "{streams:?}");
            assert_eq!(streams[0].last_event_source_ts, later.last_source_ts);
        }
    }

    const NOW: i64 = 100_000_000_000; // 100s in ns
    const SEC: i64 = 1_000_000_000;

    fn stream_with(
        last_rx_ns: Option<i64>,
        connection: StreamConnection,
    ) -> AuthoritativeSessionSnapshot {
        stream_snapshot(last_rx_ns).with_connection(connection)
    }

    /// A stream in `state` since `since`, its connection `Up` (a provider's
    /// connection outlives a subscription it refuses).
    fn stream_in(
        last_rx_ns: Option<i64>,
        state: SubscriptionState,
        since: i64,
    ) -> AuthoritativeSessionSnapshot {
        let up = StreamConnection::Up {
            since: Timestamp(NOW - 60 * SEC),
        };
        in_state(stream_with(last_rx_ns, up), state, Timestamp(since))
    }

    fn down(cause: DownCause) -> SubscriptionState {
        SubscriptionState::Down { cause }
    }

    fn liveness_of(sessions: Vec<AuthoritativeSessionSnapshot>) -> Vec<Liveness> {
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            own_pairs(sessions),
            NOW,
        );
        HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS)
            .streams
            .into_iter()
            .map(|s| s.liveness)
            .collect()
    }

    #[test]
    fn provider_with_nothing_requested_is_idle_unless_unauthenticated() {
        // Unknown is "never connected"; Disconnected/Connected are what an
        // unsubscribe-all leaves behind: all Idle. Unauthenticated is a fault
        // the next request would hit, so it is reported even with nothing
        // requested (rejected credentials, then unsubscribe; or a live open
        // that failed for want of credentials).
        let snap = snapshot(
            [
                ConnectionState::Unknown,
                ConnectionState::Connected,
                ConnectionState::Disconnected,
                ConnectionState::Unauthenticated,
            ]
            .into_iter()
            .map(|c| provider_snapshot(c, Some("rejected")).with_active_subscriptions(0))
            .collect(),
            vec![],
            1_000,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        let states: Vec<_> = view.providers.iter().map(|p| p.state).collect();
        assert_eq!(
            states,
            vec![
                ProviderState::Idle,
                ProviderState::Idle,
                ProviderState::Idle,
                ProviderState::Unauthenticated,
            ]
        );
        assert_eq!(view.providers[3].detail.as_deref(), Some("rejected"));
    }

    #[test]
    fn disabled_wins_over_idle() {
        let snap = snapshot(
            vec![
                provider_snapshot(ConnectionState::Unknown, None)
                    .with_active_subscriptions(0)
                    .with_enabled(false),
            ],
            vec![],
            1_000,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.providers[0].state, ProviderState::Disabled);
    }

    #[test]
    fn a_subscription_down_on_a_fault_is_stale_since_it_went_down() {
        // Its connection is still up and its data is fresh: the state wins,
        // so a reader never sees Down beside Live.
        let since = NOW - 2 * SEC;
        let stale = Liveness::Stale {
            since: Timestamp(since),
        };
        assert_eq!(
            liveness_of(vec![
                stream_in(Some(NOW - SEC), down(DownCause::Refused), since),
                stream_in(Some(NOW - SEC), down(DownCause::Link), since),
                stream_in(
                    Some(NOW - 3 * SEC),
                    down(DownCause::Provider(DisconnectCause::Error)),
                    since
                ),
                // Never received anything: Stale, not AwaitingData.
                stream_in(
                    None,
                    down(DownCause::Provider(DisconnectCause::Unauthenticated)),
                    since
                ),
            ]),
            vec![stale.clone(), stale.clone(), stale.clone(), stale]
        );
    }

    #[test]
    fn disabled_drop_is_not_a_fault() {
        // A deliberate disable is not a fault: never Stale. Its data is not
        // flowing either, so it is never Live or Gapped.
        let disabled = down(DownCause::Provider(DisconnectCause::Disabled));
        let since = NOW - 2 * SEC;
        assert_eq!(
            liveness_of(vec![
                stream_in(Some(NOW - SEC), disabled, since)
                    .with_gaps(vec![], Some(Timestamp(NOW - SEC))),
                stream_in(Some(NOW - 10 * SEC), disabled, since),
                stream_in(None, disabled, since),
            ]),
            vec![
                Liveness::Quiet {
                    since: Timestamp(NOW - SEC)
                },
                Liveness::Quiet {
                    since: Timestamp(NOW - 10 * SEC)
                },
                Liveness::AwaitingData,
            ]
        );
    }

    #[test]
    fn an_ended_subscription_is_quiet_or_awaiting_never_live() {
        // One stream per call: two ended sessions of one pair fold into one.
        let since = NOW - 2 * SEC;
        assert_eq!(
            liveness_of(vec![stream_in(
                Some(NOW - SEC),
                SubscriptionState::Ended,
                since
            )]),
            vec![Liveness::Quiet {
                since: Timestamp(NOW - SEC)
            }]
        );
        assert_eq!(
            liveness_of(vec![stream_in(None, SubscriptionState::Ended, since)]),
            vec![Liveness::AwaitingData]
        );
    }

    #[test]
    fn a_pending_subscription_awaits_data_whatever_it_had() {
        let since = NOW - 2 * SEC;
        assert_eq!(
            liveness_of(vec![
                stream_in(Some(NOW - 30 * SEC), SubscriptionState::Pending, since),
                stream_in(Some(NOW - SEC), SubscriptionState::Pending, since),
                stream_in(None, SubscriptionState::Pending, since),
            ]),
            vec![Liveness::AwaitingData; 3]
        );
    }

    #[test]
    fn a_disconnect_alone_does_not_make_an_up_subscription_stale() {
        // Liveness reads the subscription's state, not the connection record.
        let s = stream_with(
            Some(NOW - SEC),
            StreamConnection::Down {
                since: Timestamp(NOW - 2 * SEC),
                cause: DisconnectCause::Error,
            },
        );
        assert_eq!(liveness_of(vec![s]), vec![Liveness::Live]);
    }

    #[test]
    fn a_providers_notices_reach_its_health() {
        let notices = vec![
            ProviderNotice::new(Timestamp(NOW - 2 * SEC), "HTTP 403"),
            ProviderNotice::new(Timestamp(NOW - SEC), "subscribe refused"),
        ];
        let snap = snapshot(
            vec![
                provider_snapshot(ConnectionState::Connected, Some("subscribe refused"))
                    .with_notices(notices.clone()),
            ],
            vec![],
            NOW,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.providers[0].notices, notices);
        let json = serde_json::to_value(&view.providers[0]).unwrap();
        assert_eq!(
            json["notices"],
            serde_json::json!([
                {"at": NOW - 2 * SEC, "text": "HTTP 403"},
                {"at": NOW - SEC, "text": "subscribe refused"},
            ])
        );
    }

    #[test]
    fn provider_error_surfaces_on_the_provider_not_as_stale() {
        // A provider's error is connection-scoped (it names no stream, and a
        // shared connection fans it out to every stream), so it is the
        // provider's detail; a stream reads Stale only while its own
        // subscription is down.
        let up = StreamConnection::Up {
            since: Timestamp(NOW - 10 * SEC),
        };
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, Some("boom"))],
            own_pairs(vec![
                stream_with(Some(NOW - 3 * SEC), up),
                stream_with(None, up),
                stream_with(None, StreamConnection::Pending),
            ]),
            NOW,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.providers[0].state, ProviderState::Connected);
        assert_eq!(view.providers[0].detail.as_deref(), Some("boom"));
        assert!(view.providers[0].notices.is_empty());
        let liveness: Vec<_> = view.streams.into_iter().map(|s| s.liveness).collect();
        assert_eq!(
            liveness,
            vec![
                Liveness::Live,
                Liveness::AwaitingData,
                Liveness::AwaitingData
            ]
        );
    }

    #[test]
    fn backfilling_wins_over_stale() {
        let faulted = down(DownCause::Provider(DisconnectCause::Error));
        assert_eq!(
            liveness_of(vec![
                stream_in(None, faulted, NOW - SEC).with_backfilling(true)
            ]),
            vec![Liveness::Backfilling]
        );
    }

    #[test]
    fn v3_wire_golden() {
        assert_eq!(
            serde_json::to_string(&ProviderState::Idle).unwrap(),
            r#""idle""#
        );
        for (liveness, wire) in [
            (
                Liveness::Quiet {
                    since: Timestamp(5),
                },
                r#"{"quiet":{"since":5}}"#,
            ),
            (
                Liveness::Stale {
                    since: Timestamp(6),
                },
                r#"{"stale":{"since":6}}"#,
            ),
            (Liveness::AwaitingData, r#""awaiting_data""#),
            (Liveness::Live, r#""live""#),
        ] {
            assert_eq!(serde_json::to_string(&liveness).unwrap(), wire);
        }
        assert_eq!(
            serde_json::to_string(&StreamConnection::Down {
                since: Timestamp(8),
                cause: DisconnectCause::Disabled,
            })
            .unwrap(),
            r#"{"down":{"since":8,"cause":"disabled"}}"#
        );
        assert_eq!(
            serde_json::to_string(&StreamConnection::Pending).unwrap(),
            r#""pending""#
        );
        assert_eq!(
            serde_json::to_string(&StreamConnection::Down {
                since: Timestamp(7),
                cause: DisconnectCause::Unauthenticated,
            })
            .unwrap(),
            r#"{"down":{"since":7,"cause":"unauthenticated"}}"#
        );
    }

    // --- per-surface health --------------------------------------------------

    fn ok(at: i64) -> SurfaceOutcome {
        SurfaceOutcome::Ok { at: Timestamp(at) }
    }

    fn failing(at: i64, error: &str) -> SurfaceOutcome {
        SurfaceOutcome::Failing {
            at: Timestamp(at),
            error: error.to_string(),
        }
    }

    fn surfaces(history: SurfaceOutcome, live: SurfaceOutcome) -> ProviderSurfaces {
        ProviderSurfaces { history, live }
    }

    #[test]
    fn the_view_carries_each_surface_outcome_unchanged() {
        let expected = surfaces(failing(NOW - 2 * SEC, "HTTP 401"), ok(NOW - 9 * SEC));
        let snap = snapshot(
            vec![
                provider_snapshot(ConnectionState::Connected, None).with_surfaces(expected.clone()),
            ],
            vec![],
            NOW,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        assert_eq!(view.providers[0].surfaces, expected);
    }

    #[test]
    fn surfaces_are_independent_of_the_provider_state() {
        // Disabled, Idle and Unauthenticated providers still report their
        // surfaces from evidence alone; nothing is masked or rolled up.
        let expected = surfaces(failing(NOW, "fetch failed"), ok(NOW));
        for (connection, enabled, active) in [
            (ConnectionState::Unknown, false, 0),
            (ConnectionState::Connected, true, 0),
            (ConnectionState::Unauthenticated, true, 1),
        ] {
            let snap = snapshot(
                vec![
                    provider_snapshot(connection, Some("detail"))
                        .with_enabled(enabled)
                        .with_active_subscriptions(active)
                        .with_surfaces(expected.clone()),
                ],
                vec![],
                NOW,
            );
            let p =
                &HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS).providers[0];
            assert_eq!(p.surfaces, expected, "{p:?}");
            assert_eq!(p.detail.as_deref(), Some("detail"), "{p:?}");
        }
    }

    #[test]
    fn surface_wire_golden() {
        for (outcome, json) in [
            (
                failing(5, "boom"),
                r#"{"state":"failing","at":5,"error":"boom"}"#,
            ),
            (ok(1), r#"{"state":"ok","at":1}"#),
            (SurfaceOutcome::Unknown, r#"{"state":"unknown"}"#),
        ] {
            assert_eq!(serde_json::to_string(&outcome).unwrap(), json);
            assert_eq!(
                serde_json::from_str::<SurfaceOutcome>(json).unwrap(),
                outcome
            );
        }
        assert_eq!(
            serde_json::to_string(&surfaces(ok(1), SurfaceOutcome::Unknown)).unwrap(),
            r#"{"history":{"state":"ok","at":1},"live":{"state":"unknown"}}"#
        );
    }

    #[test]
    fn a_surface_state_from_a_newer_daemon_reads_unknown() {
        assert_eq!(
            serde_json::from_str::<SurfaceOutcome>(r#"{"state":"degraded","at":5}"#).unwrap(),
            SurfaceOutcome::Unknown
        );
    }

    #[test]
    fn a_surface_outcome_missing_its_fields_is_refused() {
        for json in [r#"{"state":"ok"}"#, r#"{"state":"failing","at":5}"#] {
            assert!(
                serde_json::from_str::<SurfaceOutcome>(json).is_err(),
                "{json}"
            );
        }
    }

    #[test]
    fn a_view_without_surfaces_reads_both_unknown() {
        let snap = snapshot(
            vec![provider_snapshot(ConnectionState::Connected, None)],
            vec![stream_snapshot(Some(50))],
            1_000,
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        let mut value = serde_json::to_value(&view).unwrap();
        value["providers"][0]
            .as_object_mut()
            .unwrap()
            .remove("surfaces")
            .expect("the current view carries surfaces");
        let back: HealthView = serde_json::from_value(value).unwrap();
        assert_eq!(back.providers[0].surfaces, ProviderSurfaces::default());
        assert_eq!(back.providers[0].state, view.providers[0].state);
        assert_eq!(back.streams, view.streams);
    }

    #[test]
    fn frames_without_the_schema_3_fields_still_parse() {
        // A snapshot frame from before schema 3 has no `active_subscriptions`
        // or `connection`; they default.
        let mut provider =
            serde_json::to_value(provider_snapshot(ConnectionState::Connected, None)).unwrap();
        provider
            .as_object_mut()
            .unwrap()
            .remove("active_subscriptions");
        let provider: ProviderSnapshot = serde_json::from_value(provider).unwrap();
        assert_eq!(provider.active_subscriptions, 0);

        let mut session = serde_json::to_value(stream_with(
            Some(1),
            StreamConnection::Up {
                since: Timestamp(1),
            },
        ))
        .unwrap();
        session.as_object_mut().unwrap().remove("connection");
        let mut without_since = session.clone();
        let session: AuthoritativeSessionSnapshot = serde_json::from_value(session).unwrap();
        assert_eq!(session.connection, StreamConnection::Pending);

        // `state_since` came with `state`, which every frame carries: it is
        // required too.
        without_since.as_object_mut().unwrap().remove("state_since");
        assert!(serde_json::from_value::<AuthoritativeSessionSnapshot>(without_since).is_err());
    }

    mod same_but_for_times {
        use super::{failing, ok, surfaces};
        use crate::{
            ProviderHealth, ProviderId, ProviderNotice, ProviderState, ProviderSurfaces,
            SurfaceOutcome, Timestamp,
        };

        /// A connected provider with one notice and no concluded attempt.
        fn provider() -> ProviderHealth {
            ProviderHealth {
                provider: ProviderId::from_static("scripted"),
                state: ProviderState::Connected,
                detail: None,
                surfaces: ProviderSurfaces::default(),
                notices: vec![ProviderNotice::new(Timestamp(1), "HTTP 403")],
            }
        }

        /// Whether `a` and `b` are the same but for times, asked both ways.
        fn same(a: &ProviderHealth, b: &ProviderHealth) -> bool {
            let same = a.same_but_for_times(b);
            assert_eq!(same, b.same_but_for_times(a), "{a:?} and {b:?}");
            same
        }

        /// Whether a provider with `next` on one surface is the same as one
        /// with `given` on both, whichever surface it is.
        fn same_outcome(given: &SurfaceOutcome, next: &SurfaceOutcome) -> bool {
            let with = |history: &SurfaceOutcome, live: &SurfaceOutcome| ProviderHealth {
                surfaces: surfaces(history.clone(), live.clone()),
                ..provider()
            };
            let both = with(given, given);
            let [history, live] =
                [with(next, given), with(given, next)].map(|other| same(&both, &other));
            assert_eq!(history, live, "the surfaces are judged differently");
            history
        }

        /// A provider whose notices are `errors`, oldest first, the first at
        /// `from`.
        fn with_errors(from: i64, errors: &[&str]) -> ProviderHealth {
            ProviderHealth {
                notices: (from..)
                    .zip(errors)
                    .map(|(at, error)| ProviderNotice::new(Timestamp(at), *error))
                    .collect(),
                ..provider()
            }
        }

        #[test]
        fn another_provider_state_or_detail_differs() {
            assert!(same(&provider(), &provider()));
            for other in [
                ProviderHealth {
                    provider: ProviderId::from_static("other"),
                    ..provider()
                },
                ProviderHealth {
                    state: ProviderState::Disabled,
                    ..provider()
                },
                ProviderHealth {
                    detail: Some("refused".to_owned()),
                    ..provider()
                },
            ] {
                assert!(!same(&provider(), &other), "{other:?}");
            }
        }

        #[test]
        fn a_repeated_success_is_the_same() {
            let [first, later] = [1, 2].map(ok);
            assert!(same_outcome(&first, &later));
        }

        #[test]
        fn a_repeated_failure_with_the_same_error_is_the_same() {
            // As a failed fetch leaves it: its notice carries the time too.
            let [first, later] = [1, 2].map(|at| ProviderHealth {
                surfaces: surfaces(failing(at, "refused"), SurfaceOutcome::Unknown),
                notices: vec![ProviderNotice::new(Timestamp(at), "refused")],
                ..provider()
            });
            assert!(same(&first, &later));
        }

        #[test]
        fn a_success_and_a_failure_differ() {
            let failure = failing(1, "refused");
            let success = ok(1);
            assert!(!same_outcome(&failure, &success));
            assert!(!same_outcome(&success, &failure), "the other way round");
        }

        #[test]
        fn a_failure_with_another_error_differs() {
            let [refused, timed_out] = ["refused", "timed out"].map(|error| failing(1, error));
            assert!(!same_outcome(&refused, &timed_out));
        }

        #[test]
        fn a_first_outcome_on_a_surface_differs_from_none() {
            let none = SurfaceOutcome::Unknown;
            // The epoch, so that no time stands for "no outcome".
            for first in [ok(0), failing(0, "refused")] {
                assert!(!same_outcome(&none, &first), "{first:?}");
                assert!(!same_outcome(&first, &none), "{first:?} lost");
            }
        }

        /// A repeat of the newest error moves its notice's time and nothing
        /// else.
        #[test]
        fn a_repeated_error_is_the_same() {
            let errors = ["refused", "timed out"];
            assert!(same(&with_errors(1, &errors), &with_errors(5, &errors)));
        }

        #[test]
        fn another_set_or_order_of_errors_differs() {
            let given = with_errors(1, &["refused", "timed out"]);
            for errors in [
                &["refused", "timed out", "HTTP 403"][..],
                &["refused", "HTTP 403"],
                &["timed out"],
                // "refused" again, which puts it behind the other.
                &["timed out", "refused"],
            ] {
                assert!(!same(&given, &with_errors(1, errors)), "{errors:?}");
            }
        }
    }
}
