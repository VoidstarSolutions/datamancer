//! Read-only (`GET`-only) HTTP handlers.
//!
//! Every handler is a thin projection over a pre-assembled snapshot held in
//! [`WebState`]: load the relevant swap, project a sub-object, serialize. No
//! handler blocks the runtime, calls the on-demand `Datamancer::snapshot()`, or
//! mutates any state. The JSON shape **is** the Phase-3 `SystemSnapshot`
//! `Serialize` output (the same wire form the Phase-4 diagnostics plane
//! carries); the section endpoints are pure projections of it.
//!
//! Per CLAUDE.md, every ordered quantity is presented **per-`(instrument, kind)`**:
//! the payloads expose `seq` only inside `authoritative_sessions` keyed by
//! instrument+kind and never a global/merged sequence field. `latency_ns` is
//! observability only.

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::response::sse::{Event, KeepAlive, Sse};
use datamancer::{
    AuthoritativeSessionSnapshot, CacheSnapshot, ClientSessionSnapshot, ProviderSnapshot,
    SystemSnapshot,
};
use futures::Stream;
use futures::StreamExt as _;
use serde::Serialize;
use tokio_stream::wrappers::WatchStream;

use crate::config_hub::ConfigHub;
use crate::web::state::WebState;

/// `GET /api/snapshot` — the entire live-state [`SystemSnapshot`] as JSON.
pub(crate) async fn snapshot(State(state): State<WebState>) -> Json<Arc<SystemSnapshot>> {
    Json(state.live_snapshot())
}

/// `GET /api/cache` — the cache catalog projection (from the slow swap).
pub(crate) async fn cache(State(state): State<WebState>) -> Json<CacheSnapshot> {
    Json(state.cache_snapshot().cache.clone())
}

/// `GET /api/providers` — provider accounting projection.
pub(crate) async fn providers(State(state): State<WebState>) -> Json<Vec<ProviderSnapshot>> {
    Json(state.live_snapshot().providers.clone())
}

/// The `/api/sessions` projection: the two session views, side by
/// side. Authoritative units are shared singletons (with their subscriber
/// refcount); client sessions are the primary consumer handles with their
/// subscription sets.
#[derive(Debug, Clone, Serialize)]
pub(crate) struct SessionsView {
    pub authoritative_sessions: Vec<AuthoritativeSessionSnapshot>,
    pub client_sessions: Vec<ClientSessionSnapshot>,
}

impl SessionsView {
    pub(crate) fn from_snapshot(snap: &SystemSnapshot) -> Self {
        Self {
            authoritative_sessions: snap.authoritative_sessions.clone(),
            client_sessions: snap.client_sessions.clone(),
        }
    }
}

/// `GET /api/sessions` — authoritative sessions (one per pair) and client
/// sessions (one per client).
pub(crate) async fn sessions(State(state): State<WebState>) -> Json<SessionsView> {
    Json(SessionsView::from_snapshot(&state.live_snapshot()))
}

/// The `/api/health` envelope: a cheap readiness boolean over the full
/// app-facing [`datamancer::HealthView`] ("one type, one reduction" — the
/// web surface is another consumer of the core reduction, not a fork).
#[derive(Debug, Clone, Serialize)]
pub(crate) struct HealthEnvelope {
    /// `true` when at least one provider is enabled and every enabled one is
    /// `Connected` or `Idle`. Disabled providers are deliberate and an `Idle`
    /// one (nothing requested) is healthy, so neither blocks readiness.
    pub ready: bool,
    pub health: datamancer::HealthView,
}

impl HealthEnvelope {
    pub(crate) fn from_snapshot(snap: &SystemSnapshot, stamp: &crate::server::Stamp) -> Self {
        use datamancer::ProviderState;
        let health = crate::server::stamped_health_view(snap, stamp);
        let enabled: Vec<_> = health
            .providers
            .iter()
            .filter(|p| p.state != ProviderState::Disabled)
            .collect();
        let ready = !enabled.is_empty()
            && enabled
                .iter()
                .all(|p| matches!(p.state, ProviderState::Connected | ProviderState::Idle));
        Self { ready, health }
    }
}

/// `GET /api/health` — readiness + the full app-facing health view.
pub(crate) async fn health(State(state): State<WebState>) -> Json<HealthEnvelope> {
    Json(HealthEnvelope::from_snapshot(
        &state.live_snapshot(),
        state.stamp(),
    ))
}

/// The SSE event payload: the live snapshot plus the config restart flag, so
/// the banner updates without a page reload.
#[derive(Serialize)]
struct StreamEvent<'a> {
    snapshot: &'a SystemSnapshot,
    restart_required: bool,
}

/// Build the underlying stream of serialized live-state envelopes. Emits the
/// current snapshot immediately, then again on every live-refresh publish.
/// Factored out of the SSE handler so it can be unit-tested without HTTP.
pub(crate) fn live_json_stream(
    state: &WebState,
    config: Arc<ConfigHub>,
) -> impl Stream<Item = String> + use<> {
    let state = state.clone();
    WatchStream::new(state.live_version()).map(move |_version| {
        let snap = state.live_snapshot();
        let event = StreamEvent {
            snapshot: &snap,
            restart_required: config.restart_owed(),
        };
        serde_json::to_string(&event).unwrap_or_else(|_| "{}".to_string())
    })
}

/// `GET /api/stream` — SSE of the live-state envelope, one event per refresh.
pub(crate) async fn stream(
    State(state): State<WebState>,
    State(config): State<Arc<ConfigHub>>,
) -> Sse<impl Stream<Item = Result<Event, std::convert::Infallible>>> {
    let events = live_json_stream(&state, config).map(|json| Ok(Event::default().data(json)));
    Sse::new(events).keep_alive(KeepAlive::default())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::Stamp;
    use crate::web::testdata;
    use arc_swap::ArcSwap;
    use datamancer::{ConnectionState, ProviderId, ProviderState, Timestamp};
    use serde_json::Value;
    use tokio::sync::watch;

    #[test]
    fn health_envelope_ignores_disabled_providers_for_readiness() {
        let snap = SystemSnapshot::new(
            Timestamp(1_000),
            vec![
                ProviderSnapshot::new(
                    ProviderId::from_static("on"),
                    ConnectionState::Connected,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    None,
                )
                .with_active_subscriptions(1),
                ProviderSnapshot::new(
                    ProviderId::from_static("off"),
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
                )
                .with_enabled(false),
            ],
            CacheSnapshot::new(vec![], None),
            vec![],
            vec![],
        );
        let env = HealthEnvelope::from_snapshot(&snap, &Stamp::fixed("keychain"));
        assert!(env.ready); // the disabled provider does not block readiness
        assert_eq!(env.health.schema_version, 4);
        assert_eq!(env.health.providers[0].state, ProviderState::Connected);
        assert_eq!(
            env.health.daemon.credential_backend.as_deref(),
            Some("keychain")
        );
        assert_eq!(env.health.providers[1].state, ProviderState::Disabled);
    }

    #[test]
    fn health_envelope_not_ready_when_no_enabled_provider() {
        let snap = SystemSnapshot::new(
            Timestamp(1_000),
            vec![
                ProviderSnapshot::new(
                    ProviderId::from_static("off"),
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
                )
                .with_enabled(false),
            ],
            CacheSnapshot::new(vec![], None),
            vec![],
            vec![],
        );
        assert!(!HealthEnvelope::from_snapshot(&snap, &Stamp::fixed("file")).ready);
    }

    #[test]
    fn health_envelope_not_ready_when_one_enabled_provider_is_disconnected() {
        // One provider Connected, one enabled-but-Disconnected: readiness
        // requires *all* enabled providers Connected, so this must be false
        // (the only readiness branch with no direct test until now).
        let snap = SystemSnapshot::new(
            Timestamp(1_000),
            vec![
                ProviderSnapshot::new(
                    ProviderId::from_static("on"),
                    ConnectionState::Connected,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    None,
                )
                .with_active_subscriptions(1),
                ProviderSnapshot::new(
                    ProviderId::from_static("flaky"),
                    ConnectionState::Disconnected,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    0,
                    None,
                )
                .with_active_subscriptions(1),
            ],
            CacheSnapshot::new(vec![], None),
            vec![],
            vec![],
        );
        let env = HealthEnvelope::from_snapshot(&snap, &Stamp::fixed("keychain"));
        assert!(!env.ready);
        assert_eq!(env.health.providers[0].state, ProviderState::Connected);
        assert_eq!(env.health.providers[1].state, ProviderState::Disconnected);
    }

    #[test]
    fn health_envelope_idle_provider_does_not_block_readiness() {
        // Enabled with nothing requested is Idle, which is healthy: a daemon
        // with no subscriptions yet is ready. A requested substream that has
        // not connected (Connecting) still blocks it.
        let provider = |requested| {
            ProviderSnapshot::new(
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
            )
            .with_active_subscriptions(requested)
        };
        let snap = |requested| {
            SystemSnapshot::new(
                Timestamp(1_000),
                vec![provider(requested)],
                CacheSnapshot::new(vec![], None),
                vec![],
                vec![],
            )
        };
        let idle = HealthEnvelope::from_snapshot(&snap(0), &Stamp::fixed("keychain"));
        assert_eq!(idle.health.providers[0].state, ProviderState::Idle);
        assert!(idle.ready);
        let connecting = HealthEnvelope::from_snapshot(&snap(1), &Stamp::fixed("keychain"));
        assert_eq!(
            connecting.health.providers[0].state,
            ProviderState::Connecting
        );
        assert!(!connecting.ready);
    }

    #[test]
    fn unauthenticated_provider_is_not_ready_even_with_nothing_requested() {
        // Rejected credentials, then the last subscription ends (or a live
        // open that failed for want of credentials): the next request would
        // fail the same way, so the fault wins over Idle and blocks readiness.
        let provider = ProviderSnapshot::new(
            ProviderId::from_static("p"),
            ConnectionState::Unauthenticated,
            0,
            0,
            1,
            1,
            0,
            0,
            0,
            0,
            Some("auth rejected".to_string()),
        )
        .with_active_subscriptions(0);
        let snap = SystemSnapshot::new(
            Timestamp(1_000),
            vec![provider],
            CacheSnapshot::new(vec![], None),
            vec![],
            vec![],
        );
        let env = HealthEnvelope::from_snapshot(&snap, &Stamp::fixed("keychain"));
        assert_eq!(
            env.health.providers[0].state,
            ProviderState::Unauthenticated
        );
        assert_eq!(
            env.health.providers[0].detail.as_deref(),
            Some("auth rejected")
        );
        assert!(!env.ready);
    }

    fn config_hub() -> Arc<ConfigHub> {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = crate::config::Config::parse("[provider.alpaca]\naccount_type = \"paper\"\n")
            .expect("parse");
        boot.seed(&path).expect("seed config");
        // Leak the tempdir so the file outlives the helper (test-only).
        std::mem::forget(dir);
        crate::config_hub::ConfigHub::bootstrap(
            boot,
            path.clone(),
            crate::mode_file::ModeFile::beside(&path),
        )
        .0
    }

    #[tokio::test]
    async fn sse_stream_emits_initial_then_on_change() {
        let live = Arc::new(ArcSwap::from_pointee(testdata::snapshot()));
        let cache = Arc::new(ArcSwap::from_pointee(testdata::snapshot()));
        let (tx, rx) = watch::channel(0u64);
        let state = WebState::new(live.clone(), cache, rx, Stamp::fixed("keychain"));
        let config = config_hub();

        let mut stream = Box::pin(live_json_stream(&state, config));

        // Initial element: reflects the warmed snapshot, wrapped in the envelope.
        let first = stream.next().await.expect("initial SSE sample");
        let first: Value = serde_json::from_str(&first).unwrap();
        let first_snap: SystemSnapshot = serde_json::from_value(first["snapshot"].clone()).unwrap();
        assert_eq!(first_snap, testdata::snapshot());
        assert_eq!(first["restart_required"], Value::Bool(false));

        // Publish a changed snapshot and bump the version: SSE emits again.
        let mut changed = testdata::snapshot();
        changed.captured_at = Timestamp(42);
        live.store(Arc::new(changed.clone()));
        tx.send_modify(|v| *v = v.wrapping_add(1));

        let second = stream.next().await.expect("post-change SSE sample");
        let second: Value = serde_json::from_str(&second).unwrap();
        let second_snap: SystemSnapshot =
            serde_json::from_value(second["snapshot"].clone()).unwrap();
        assert_eq!(second_snap, changed);
        assert_eq!(second["restart_required"], Value::Bool(false));
        assert_ne!(first, second);
    }
}
