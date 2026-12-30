//! Cycle-4 health/observability e2e: spawn the real daemon, assert the
//! health op, disabled-provider enrichment, hot enable, and the health watch.
//! Needs a live iceoryx2 runtime:
//! `cargo test -p datamancerd --test health_observability_e2e -- --ignored --test-threads=1`
//!
//! The per-surface health test runs against the hermetic scripted
//! provider and needs the `scripted-provider` feature:
//! `cargo test -p datamancerd --features scripted-provider --test health_observability_e2e -- --ignored --test-threads=1`
//!
//! Mirrors `config_service_e2e.rs`'s fixtures exactly: zero `[provider.*]`
//! sections, `service_prefix = "health-e2e"`, `publish_interval_ms = 200`,
//! scrubbed `ALPACA_*` env, `DATAMANCER_CREDENTIALS_FILE` pinned to the
//! tempdir. Like `credential_broker_e2e.rs`, the daemon is spawned directly
//! via `Command` (not the facade's spawner) so its env can be scrubbed; the
//! facade then `ensure`s against the already-running socket.

mod common;

use std::path::PathBuf;
use std::time::{Duration, Instant};

use datamancer_client::app::{Ensure, EnsureConfig, SpawnConfig};
use datamancer_client::{Client as _, Connect as _, Link};
use datamancer_core::ProviderState;
use tokio_stream::StreamExt;

#[cfg(feature = "scripted-provider")]
const SCRIPTED_PROVIDER_ID: &str = "scripted";
#[cfg(feature = "scripted-provider")]
const FAILING_SYMBOL: &str = "FAIL";

/// Write a daemon config with **no** provider sections and `service_prefix`,
/// and return the config/socket paths. Same shape as `config_service_e2e.rs`'s
/// `write_config_no_providers`.
fn write_config_no_providers(dir: &std::path::Path, service_prefix: &str) -> (PathBuf, PathBuf) {
    let socket = dir.join("control.sock");
    let config = dir.join("config.toml");
    std::fs::write(
        &config,
        format!(
            r#"
[server]
admin_socket = "{}"
service_prefix = "{service_prefix}"

[diagnostics]
publish_interval_ms = 200
"#,
            socket.display()
        ),
    )
    .unwrap();
    (config, socket)
}

fn ensure_cfg(dir: &std::path::Path, name: &str, socket: PathBuf, config: PathBuf) -> EnsureConfig {
    let mut spawn = SpawnConfig::new(env!("CARGO_BIN_EXE_datamancerd"));
    spawn.config_path = Some(config);
    spawn.log_path = Some(dir.join("daemon.log"));
    spawn.ready_timeout = Duration::from_secs(15);
    let mut cfg = EnsureConfig::new(spawn, name);
    cfg.control_socket = Some(socket);
    cfg
}

/// Best-effort safety net around the spawned daemon `Child`: if a later
/// assertion panics before the end-of-test `shutdown_daemon`/`wait()`
/// sequence runs, `Drop` kills and reaps the child rather than leaking it
/// and its hold on the host-global single-instance lock. Not the primary
/// shutdown path — the graceful `AdminHandle::shutdown_daemon` + `child.wait()`
/// flow is unchanged; `kill`/`wait` on an already-exited (reaped) process
/// simply errors, which is ignored, so the guard is a harmless no-op on the
/// success path.
struct DaemonGuard(std::process::Child);

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Spawn the daemon from `config` and wait for it to bind `socket`. Spawned
/// directly (not through the facade's spawner), with all four `ALPACA_*` env
/// vars scrubbed and `DATAMANCER_CREDENTIALS_FILE` pinned beside the config.
/// The guard kills and reaps the process if an assertion panics.
fn spawn_bound(config: &std::path::Path, socket: &std::path::Path) -> DaemonGuard {
    let child = DaemonGuard(
        common::daemon_command(config)
            .spawn()
            .expect("spawn datamancerd"),
    );
    let bind_deadline = Instant::now() + Duration::from_secs(10);
    while !socket.exists() {
        assert!(
            Instant::now() < bind_deadline,
            "daemon socket never appeared"
        );
        std::thread::sleep(Duration::from_millis(50));
    }
    child
}

#[tokio::test]
#[ignore = "needs a live iceoryx2 runtime and spawns the daemon binary"]
#[allow(clippy::too_many_lines)] // one sequential e2e narrative; splitting hides the story
async fn health_reflects_disabled_enabled_and_pushes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (config, socket) = write_config_no_providers(dir.path(), "health-e2e");

    // 1. Spawn with zero [provider.*] sections.
    let mut child = spawn_bound(&config, &socket);

    let cfg = ensure_cfg(dir.path(), "health-e2e", socket.clone(), config.clone());
    let Link {
        client,
        admin,
        events,
    } = Ensure::new(cfg)
        .connect(1)
        .await
        .expect("ensure must find the already-running daemon");

    // 2. health(): schema_version == 5, daemon.version == daemon crate
    // version, credential_backend set, every provider Disabled.
    let health = admin.health().await.expect("health");
    assert_eq!(
        health.schema_version, 5,
        "schema_version must be pinned to 5"
    );
    // This test binary IS the datamancerd crate, so its CARGO_PKG_VERSION
    // is the daemon crate version — assert against the constant directly
    // rather than the facade's ping-derived echo (daemon-vs-daemon would be
    // circular).
    assert_eq!(
        health.daemon.version.as_deref(),
        Some(env!("CARGO_PKG_VERSION")),
        "daemon.version must be daemon-stamped to the daemon crate version"
    );
    assert!(
        health.daemon.credential_backend.is_some(),
        "daemon.credential_backend must be stamped"
    );
    assert!(
        !health.providers.is_empty(),
        "every compiled-in provider must be enumerated even with zero [provider.*] sections"
    );
    assert!(
        health
            .providers
            .iter()
            .all(|p| p.state == ProviderState::Disabled),
        "every provider must be Disabled with no [provider.*] sections present: {:?}",
        health.providers
    );

    // 3. watch_health(): the first view is there at once, ahead of any change,
    // with every provider Disabled.
    let mut stream = client.watch_health().await.expect("watch_health");
    let first = tokio::time::timeout(Duration::from_secs(1), stream.next())
        .await
        .expect("a health watch must yield the current view at once")
        .expect("the health stream must not end while the daemon is alive");
    assert!(
        first
            .providers
            .iter()
            .all(|p| p.state == ProviderState::Disabled),
        "nothing is configured yet: {:?}",
        first.providers
    );

    // 4. configure-provider alpaca_crypto {account_type: "paper"} ->
    // health(): alpaca_crypto no longer Disabled, alpaca (untouched) still
    // Disabled.
    admin
        .configure_provider(
            &datamancer_core::ProviderId::from_static("alpaca-crypto"),
            serde_json::json!({"account_type": "paper"}),
        )
        .await
        .expect("configure_provider alpaca-crypto");

    let health_after_configure = admin
        .health()
        .await
        .expect("health after configure-provider");
    let alpaca_crypto_state = health_after_configure
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "alpaca-crypto")
        .expect("alpaca-crypto must be enumerated")
        .state;
    assert_eq!(
        alpaca_crypto_state,
        ProviderState::Idle,
        "alpaca-crypto must leave Disabled once configured, even without credentials, \
         and read Idle (enabled, nothing subscribed) rather than Connecting"
    );
    let alpaca_state = health_after_configure
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "alpaca")
        .expect("alpaca must be enumerated")
        .state;
    assert_eq!(
        alpaca_state,
        ProviderState::Disabled,
        "alpaca must remain Disabled — only alpaca-crypto was configured"
    );

    // 5. The change is pushed: a later view names alpaca-crypto's new state.
    let pushed = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let view = stream
                .next()
                .await
                .expect("the health stream must not end while the daemon is alive");
            let alpaca_crypto = view
                .providers
                .iter()
                .find(|p| p.provider.as_str() == "alpaca-crypto")
                .expect("alpaca-crypto must be enumerated in the pushed view");
            if alpaca_crypto.state != ProviderState::Disabled {
                return view;
            }
        }
    })
    .await
    .expect(
        "no pushed health view showed alpaca-crypto off Disabled within 3s \
         (publish cadence 200ms): no push, or the hot-apply is not reflected",
    );
    assert_eq!(pushed.schema_version, 5, "pushed view must carry schema 5");
    assert_eq!(pushed.schema_version, health_after_configure.schema_version);
    let pushed_alpaca_state = pushed
        .providers
        .iter()
        .find(|p| p.provider.as_str() == "alpaca")
        .expect("alpaca must be enumerated in the pushed view")
        .state;
    assert_eq!(
        pushed_alpaca_state,
        ProviderState::Disabled,
        "alpaca must remain Disabled in the pushed view — only alpaca-crypto was configured"
    );
    drop(stream);

    // 6. shutdown_daemon; drop.
    drop(events);
    admin.shutdown_daemon().await.expect("shutdown_daemon");

    let status = child
        .0
        .wait()
        .expect("daemon process must exit after shutdown");
    assert!(status.success(), "daemon must exit 0 on graceful shutdown");
}

/// Write a daemon config whose only provider is the scripted one (feature
/// `scripted-provider`).
#[cfg(feature = "scripted-provider")]
fn write_config_scripted(dir: &std::path::Path) -> (PathBuf, PathBuf) {
    let socket = dir.join("control.sock");
    let config = dir.join("config.toml");
    std::fs::write(
        &config,
        format!(
            r#"
[provider.scripted]
history_delay_ms = 400
history_prints = 3
failing_symbol = "{FAILING_SYMBOL}"

[server]
admin_socket = "{}"
service_prefix = "health-e2e-surfaces"

[diagnostics]
publish_interval_ms = 200
"#,
            socket.display()
        ),
    )
    .unwrap();
    (config, socket)
}

/// The scripted provider's `surfaces` from a view, by provider id.
#[cfg(feature = "scripted-provider")]
fn scripted_surfaces(view: &datamancer_core::HealthView) -> datamancer_core::ProviderSurfaces {
    view.providers
        .iter()
        .find(|p| p.provider.as_str() == SCRIPTED_PROVIDER_ID)
        .unwrap_or_else(|| panic!("scripted provider must be enumerated: {:?}", view.providers))
        .surfaces
        .clone()
}

#[cfg(feature = "scripted-provider")]
fn scripted_instrument(symbol: &str) -> datamancer_core::Instrument {
    datamancer_core::Instrument::new(
        datamancer_core::ProviderId::from_static(SCRIPTED_PROVIDER_ID),
        symbol,
    )
    .unwrap()
}

/// Run one history query through the facade to the end of its stream, which
/// must carry the terminal `SessionClosing`, and return how many data events
/// it delivered.
#[cfg(feature = "scripted-provider")]
async fn drain_query(client: &datamancer_client::app::AppClient, symbol: &str) -> usize {
    use datamancer_client::spec::QuerySpec;
    use datamancer_core::{ControlKind, EventKind, MarketEvent, Timestamp};

    let spec = QuerySpec::new(
        scripted_instrument(symbol),
        EventKind::Trade,
        Timestamp(1_000_000_000),
        Timestamp(2_000_000_000),
    );
    let (_id, mut stream) = client.query(&spec).await.expect("query accepted");
    let mut data = 0;
    let mut closing = false;
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(ev) = stream.next().await {
            match ev.expect("the query stream ends without an error") {
                MarketEvent::Control(c) if c.kind == ControlKind::SessionClosing => closing = true,
                MarketEvent::Control(_) => {}
                _ => data += 1,
            }
        }
    })
    .await
    .expect("the query stream must end within 10s");
    assert!(closing, "the query stream ended without SessionClosing");
    data
}

/// Run one history query whose fetch fails through the facade: its stream
/// must yield the daemon's refusal and nothing else, then end.
#[cfg(feature = "scripted-provider")]
async fn drain_failed_query(client: &datamancer_client::app::AppClient, symbol: &str) {
    use datamancer_client::ClientError;
    use datamancer_client::codes::Code;
    use datamancer_client::spec::QuerySpec;
    use datamancer_core::{EventKind, Timestamp};

    let spec = QuerySpec::new(
        scripted_instrument(symbol),
        EventKind::Trade,
        Timestamp(1_000_000_000),
        Timestamp(2_000_000_000),
    );
    let (_id, stream) = client.query(&spec).await.expect("query accepted");
    let items: Vec<_> = tokio::time::timeout(Duration::from_secs(10), stream.collect())
        .await
        .expect("the query stream must end within 10s");
    assert!(
        matches!(&items[..], [Err(ClientError::Refused(r))] if r.code == Code::Provider),
        "{items:?}"
    );
}

/// Per-surface health over the daemon's `health` op and health watch: the
/// scripted provider's history surface fails on the `FAILING_SYMBOL` query and
/// recovers on the next ordinary query while its live surface stays `Unknown`,
/// the view a health watch yields carries the same surfaces, and a live subscribe
/// reads `Ok` on the live surface though the provider emits no connect
/// controls.
#[cfg(feature = "scripted-provider")]
#[tokio::test]
#[ignore = "needs a live iceoryx2 runtime and spawns the daemon binary"]
#[allow(clippy::too_many_lines)] // one sequential e2e narrative
async fn health_reports_the_history_and_live_surfaces_apart() {
    use datamancer_client::spec::SubscriptionSpec;
    use datamancer_core::SurfaceOutcome;

    let dir = tempfile::tempdir().expect("tempdir");
    let (config, socket) = write_config_scripted(dir.path());

    let mut child = spawn_bound(&config, &socket);

    let cfg = ensure_cfg(
        dir.path(),
        "health-e2e-surfaces",
        socket.clone(),
        config.clone(),
    );
    let Link {
        client,
        admin,
        events,
    } = Ensure::new(cfg)
        .connect(1)
        .await
        .expect("ensure must find the already-running daemon");

    // 1. Nothing used yet: both surfaces Unknown; the provider itself is Idle
    // (enabled, nothing requested).
    let health = admin.health().await.expect("health");
    assert_eq!(health.schema_version, 5);
    let s = scripted_surfaces(&health);
    assert_eq!(s.history, SurfaceOutcome::Unknown);
    assert_eq!(s.live, SurfaceOutcome::Unknown);
    let scripted_state = health
        .providers
        .iter()
        .find(|p| p.provider.as_str() == SCRIPTED_PROVIDER_ID)
        .expect("scripted")
        .state;
    assert_eq!(scripted_state, ProviderState::Idle);

    // 2. A failing history fetch: the query is dropped with no data, and the
    // history surface alone reads Failing with the provider's message.
    drain_failed_query(&client, FAILING_SYMBOL).await;
    let health = admin.health().await.expect("health after the failure");
    let s = scripted_surfaces(&health);
    let SurfaceOutcome::Failing {
        at: failed_at,
        error,
        ..
    } = &s.history
    else {
        panic!("{s:?}");
    };
    assert!(error.contains(FAILING_SYMBOL), "{s:?}");
    assert!(*failed_at <= health.daemon.captured_at, "{s:?}");
    assert_eq!(s.live, SurfaceOutcome::Unknown, "live untouched");
    let failed_at = *failed_at;

    // 3. The next ordinary query succeeds: Ok, error cleared.
    assert_eq!(drain_query(&client, "AAPL").await, 3);
    let health = admin.health().await.expect("health after the success");
    let s = scripted_surfaces(&health);
    assert!(
        matches!(s.history, SurfaceOutcome::Ok { at, .. } if at >= failed_at),
        "{s:?}"
    );
    assert_eq!(s.live, SurfaceOutcome::Unknown);

    // 4. A health watch's first view, the daemon's answer to `watch-health`,
    // carries the same surfaces.
    let mut stream = client.watch_health().await.expect("watch_health");
    let watched = tokio::time::timeout(Duration::from_secs(1), stream.next())
        .await
        .expect("a health watch must yield the current view at once")
        .expect("the health stream must not end while the daemon is alive");
    assert_eq!(watched.schema_version, 5);
    assert_eq!(
        scripted_surfaces(&watched),
        s,
        "health watch and health op agree"
    );
    drop(stream);

    // 5. A live subscribe: the provider sends no connect control, and the
    // accepted subscribe is the evidence.
    let spec = SubscriptionSpec::new(
        scripted_instrument("AAPL"),
        datamancer_core::EventKind::Trade,
    );
    client.subscribe(&spec).await.expect("subscribe accepted");
    let health = admin.health().await.expect("health after the subscribe");
    let s = scripted_surfaces(&health);
    assert!(matches!(s.live, SurfaceOutcome::Ok { .. }), "{s:?}");

    drop(events);
    admin.shutdown_daemon().await.expect("shutdown_daemon");
    let status = child
        .0
        .wait()
        .expect("daemon process must exit after shutdown");
    assert!(status.success(), "daemon must exit 0 on graceful shutdown");
}

#[tokio::test]
#[ignore = "needs a live iceoryx2 runtime and spawns the daemon binary"]
async fn a_health_stream_ends_when_the_daemon_is_killed() {
    let dir = tempfile::tempdir().expect("tempdir");
    // A killed daemon leaves its iceoryx2 services behind, so it takes a
    // service prefix of its own.
    let prefix = format!("health-e2e-killed-{}", std::process::id());
    let (config, socket) = write_config_no_providers(dir.path(), &prefix);
    let mut child = spawn_bound(&config, &socket);

    let cfg = ensure_cfg(dir.path(), "health-e2e-killed", socket, config);
    let Link {
        client,
        admin: _admin,
        events: _events,
    } = Ensure::new(cfg)
        .connect(1)
        .await
        .expect("ensure must find the already-running daemon");
    let mut stream = client.watch_health().await.expect("watch_health");
    tokio::time::timeout(Duration::from_secs(1), stream.next())
        .await
        .expect("a health watch must yield the current view at once")
        .expect("the health stream must not end while the daemon is alive");

    child.0.kill().expect("kill the daemon");
    child.0.wait().expect("reap the daemon");

    // No provider is configured, so there is no push to read ahead of the end.
    let end = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("the health stream must end within 5s of the daemon's death");
    assert_eq!(end, None);
}
