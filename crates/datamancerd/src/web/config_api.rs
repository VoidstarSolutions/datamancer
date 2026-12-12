//! The web layer's handle to the daemon's config file.
//!
//! Holds the exact [`Config`] the daemon booted with, plus the [`ConfigHub`]
//! that is the daemon's sole hot-path config writer and names the file.
//! `write` delegates the full validate→persist→apply sequence to the hub —
//! this layer only reads the file. `restart_required` is
//! `true` when the on-disk file takes a restart against the boot config (a Cold
//! field differs, or an `always_on` startup session skipped at boot has its
//! provider enabled and stays unopened), or when the on-disk file differs from
//! what the hub currently has applied (an external hand-edit the hub hasn't
//! seen yet) — a hand-edited hot field still needs a restart to take effect,
//! since hand edits are boot-time only.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use serde::Deserialize;

use crate::config::{Config, REDACTED_SECRET, RedactedConfig};
use crate::config_class::restart_divergence;
use crate::config_hub::ConfigHub;
use crate::error::{DaemonError, Result};

/// Cheap-`Clone` (Arc-backed) config-file handle for web handlers.
#[derive(Clone)]
pub struct ConfigState {
    inner: Arc<Inner>,
}

struct Inner {
    boot: Config,
    hub: Arc<ConfigHub>,
    restart_required: AtomicBool,
    file: tokio::sync::Mutex<ConfigFile>,
}

/// The config file the hub writes, read only through [`ConfigState`]'s lock,
/// so a read never overlaps a write through that state. The control socket's
/// provider ops write the file without that lock, by an atomic rename, so a
/// read still sees a whole file.
struct ConfigFile {
    path: PathBuf,
}

impl ConfigFile {
    /// Read and parse the on-disk config.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigRead`] / [`DaemonError::ConfigParse`].
    async fn read(&self) -> Result<Config> {
        let text = tokio::fs::read_to_string(&self.path)
            .await
            .map_err(|source| DaemonError::ConfigRead {
                path: self.path.clone(),
                source,
            })?;
        Config::parse(&text)
    }
}

/// A whole config a client sent back, in which a secret may be the
/// [`REDACTED_SECRET`] placeholder it was shown in a [`RedactedConfig`].
/// Read as a [`Config`] is from a client's JSON
/// ([`from_json_object`](crate::config::from_json_object)), so an array is not
/// one; [`EchoedConfig::unredact`] is the only way from it to a config the
/// daemon applies, so a client's placeholder never reaches the hub in place of
/// a secret. Only the web layer's `PUT /api/config` takes one.
#[derive(Debug)]
pub struct EchoedConfig(Config);

impl<'de> Deserialize<'de> for EchoedConfig {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        crate::config::from_json_object(&value)
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
impl From<Config> for EchoedConfig {
    fn from(config: Config) -> Self {
        Self(config)
    }
}

impl EchoedConfig {
    /// The config to apply: each secret echoed as the [`REDACTED_SECRET`]
    /// placeholder replaced by the one in the stored config file, which is
    /// read only when a secret was echoed. A secret the stored config does not
    /// hold becomes absent, so a client's placeholder is never kept in place
    /// of a secret the daemon lacks. A stored secret whose text is itself the
    /// placeholder is kept as stored.
    ///
    /// # Errors
    ///
    /// [`ConfigFile::read`]'s errors. The caller then applies nothing, rather
    /// than clearing a secret it could not read.
    async fn unredact(self, stored: &ConfigFile) -> Result<Config> {
        let mut config = self.0;
        if let Some(ws) = config.ws.as_mut()
            && ws.auth_token.as_deref() == Some(REDACTED_SECRET)
        {
            ws.auth_token = stored.read().await?.ws.and_then(|w| w.auth_token);
        }
        Ok(config)
    }
}

impl ConfigState {
    /// Build from the boot-time config and the hub that owns all hot-path
    /// writes. The file it reads is the one the hub writes.
    #[must_use]
    pub fn new(boot: Config, hub: Arc<ConfigHub>) -> Self {
        Self {
            inner: Arc::new(Inner {
                file: tokio::sync::Mutex::new(ConfigFile {
                    path: hub.path().to_path_buf(),
                }),
                boot,
                hub,
                restart_required: AtomicBool::new(false),
            }),
        }
    }

    /// The config file path.
    #[must_use]
    pub fn path(&self) -> &Path {
        self.inner.hub.path()
    }

    /// The config the daemon booted with.
    #[allow(dead_code)] // Not yet consumed by a handler; kept for future diffing UI.
    #[must_use]
    pub fn boot(&self) -> &Config {
        &self.inner.boot
    }

    /// Latest known restart-required flag (recomputed by `read_disk`/`write`).
    #[must_use]
    pub fn restart_required(&self) -> bool {
        self.inner.restart_required.load(Ordering::Relaxed)
    }

    /// Read and parse the on-disk config (no validation — this is the display
    /// path and must show external hand-edits), with the restart flag computed
    /// for it, which is also stored as the latest.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigRead`] / [`DaemonError::ConfigParse`] on failure.
    pub async fn read_disk(&self) -> Result<Stored> {
        let file = self.inner.file.lock().await;
        let config = file.read().await?;
        let restart_required = self.disk_flag(&config).await;
        Ok(self.record(config, restart_required))
    }

    /// Validate and apply `config` via the hub (the sole hot-path writer):
    /// validate → persist → apply, then recompute the restart flag from the
    /// hub's verdict, the rule `get-config` reports. Nothing is written (and
    /// the flag is unchanged) on failure. Returns the config it persisted
    /// (`config` with each echoed placeholder put back from the file) and the
    /// flag computed for it.
    ///
    /// Serialized against concurrent `read_disk`/`write` calls, so the file
    /// read that restores a secret and the apply that overwrites the file are
    /// one step, and the stored flag follows the order of the writes.
    ///
    /// # Errors
    ///
    /// - [`DaemonError::ConfigRead`] / [`DaemonError::ConfigParse`] when a
    ///   secret was echoed as the placeholder and the stored config cannot be
    ///   read; nothing is applied then (see `EchoedConfig::unredact`).
    /// - [`crate::config_hub::ConfigHub::apply_full`]'s errors otherwise.
    pub async fn write(&self, config: EchoedConfig) -> Result<Stored> {
        let file = self.inner.file.lock().await;
        let config = config.unredact(&file).await?;
        let restart_required = self.inner.hub.apply_full(config.clone()).await?;
        Ok(self.record(config, restart_required))
    }

    /// Store `restart_required` as the latest flag and pair it with `config`.
    fn record(&self, config: Config, restart_required: bool) -> Stored {
        self.inner
            .restart_required
            .store(restart_required, Ordering::Relaxed);
        Stored {
            config,
            restart_required,
        }
    }

    /// The restart flag for the `read_disk` (display) path: a hand
    /// edit is flagged whenever it takes a restart against the boot config (a
    /// Cold field differs, or a skipped `always_on` startup session has its
    /// provider enabled), or whenever it diverges at all from what the hub
    /// currently has applied (an edit the hub hasn't seen — and, being
    /// hot-only-at-boot, never will apply live — still needs a restart to take
    /// effect).
    async fn disk_flag(&self, on_disk: &Config) -> bool {
        let hub_current = self.inner.hub.current().await;
        !restart_divergence(&self.inner.boot, on_disk).is_empty() || *on_disk != hub_current
    }
}

/// A config as stored, with whether it takes a restart to take effect.
#[derive(Debug)]
pub struct Stored {
    /// The config in the file.
    pub config: Config,
    /// Whether `config` takes a restart to take effect.
    pub restart_required: bool,
}

use axum::Json;
use axum::extract::State;
use axum::extract::rejection::JsonRejection;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Serialize;

use crate::control::Code;

/// The `GET`/`PUT /api/config` success payload.
#[derive(Serialize)]
struct ConfigView {
    config: RedactedConfig,
    restart_required: bool,
    path: String,
}

#[derive(Serialize)]
struct ConfigError {
    code: Code,
    message: String,
}

/// A reply with code `bad_request` and fixed text.
fn bad_request(status: StatusCode, message: &'static str) -> Response {
    let body = ConfigError {
        code: Code::BadRequest,
        message: message.to_string(),
    };
    (status, Json(body)).into_response()
}

/// A `400` with code `bad_request` for a body that is not a config; its text
/// quotes only what the client sent.
fn rejection_response(e: &JsonRejection) -> Response {
    let body = ConfigError {
        code: Code::BadRequest,
        message: e.to_string(),
    };
    (StatusCode::BAD_REQUEST, Json(body)).into_response()
}

/// A [`DaemonError`] as a `config` error reply, in its client-safe text
/// ([`DaemonError::client_message`]). The only reply that carries a
/// `DaemonError`'s text.
fn daemon_error_response(status: StatusCode, e: &DaemonError) -> Response {
    let body = ConfigError {
        code: Code::Config,
        message: e.client_message(),
    };
    (status, Json(body)).into_response()
}

fn view(state: &ConfigState, stored: Stored) -> Response {
    let body = ConfigView {
        restart_required: stored.restart_required,
        path: state.path().display().to_string(),
        config: stored.config.redacted(),
    };
    (StatusCode::OK, Json(body)).into_response()
}

/// `GET /api/config` — the on-disk config (shows external hand-edits) plus the
/// restart-required flag and the file path.
pub(crate) async fn get_config(State(state): State<ConfigState>) -> Response {
    match state.read_disk().await {
        Ok(stored) => view(&state, stored),
        Err(e) => daemon_error_response(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

/// `PUT /api/config` — validate and atomically write a full config. The one
/// mutating route on the web surface; guarded by loopback bind (transport),
/// JSON content type (axum `Json` rejects others with 415, which also forces a
/// CORS preflight for cross-origin scripts), and a same-origin Origin/Host
/// check (blocks non-preflighted cross-site sends).
pub(crate) async fn put_config(
    State(state): State<ConfigState>,
    headers: HeaderMap,
    payload: std::result::Result<Json<EchoedConfig>, JsonRejection>,
) -> Response {
    if !same_origin_ok(&headers) {
        return bad_request(
            StatusCode::FORBIDDEN,
            "cross-origin config writes are not allowed",
        );
    }
    let Json(config) = match payload {
        Ok(json) => json,
        Err(JsonRejection::MissingJsonContentType(_)) => {
            return bad_request(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "config writes require Content-Type: application/json",
            );
        }
        Err(e) => return rejection_response(&e),
    };
    match state.write(config).await {
        Ok(stored) => view(&state, stored),
        Err(e @ (DaemonError::ConfigInvalid(_) | DaemonError::ConfigSerialize(_))) => {
            daemon_error_response(StatusCode::UNPROCESSABLE_ENTITY, &e)
        }
        Err(e) => daemon_error_response(StatusCode::INTERNAL_SERVER_ERROR, &e),
    }
}

/// `true` when `Origin` (if present) and `Host` (if present) are loopback.
/// The UI is same-origin on a loopback bind, so any non-loopback value means a
/// cross-site request that slipped past content-type preflighting.
fn same_origin_ok(headers: &HeaderMap) -> bool {
    fn loopback_host(hostport: &str) -> bool {
        // `[::1]:8080`, `[::1]`, `127.0.0.1:8080`, `localhost` forms.
        let host = hostport
            .strip_prefix('[')
            .and_then(|rest| rest.split(']').next())
            .map_or_else(|| hostport.split(':').next().unwrap_or(""), |v6| v6);
        host == "127.0.0.1" || host == "localhost" || host == "::1"
    }
    let origin_ok = headers
        .get(header::ORIGIN)
        .and_then(|v| v.to_str().ok())
        .is_none_or(|origin| origin.strip_prefix("http://").is_some_and(loopback_host));
    let host_ok = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .is_none_or(loopback_host);
    origin_ok && host_ok
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::AccountTypeCfg;

    const MINIMAL: &str = "[provider.alpaca]\naccount_type = \"paper\"\n";

    fn config_state(path: PathBuf, boot: Config) -> ConfigState {
        let (hub, _seeds) = crate::config_hub::ConfigHub::bootstrap(boot.clone(), path);
        ConfigState::new(boot, hub)
    }

    fn boot_state(dir: &std::path::Path) -> (ConfigState, Config) {
        let path = dir.join("config.toml");
        let boot = Config::parse(MINIMAL).expect("parse");
        boot.save(&path).expect("seed file");
        (config_state(path, boot.clone()), boot)
    }

    #[tokio::test]
    async fn restart_required_tracks_disk_vs_boot() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (state, boot) = boot_state(dir.path());
        assert!(!state.restart_required(), "boot state matches disk");

        // A changed config flips the flag on write.
        let mut changed = boot.clone();
        changed.session.resume_buffer_events = 42;
        state.write(changed.clone().into()).await.expect("write");
        assert!(state.restart_required());
        assert_eq!(state.read_disk().await.expect("read").config, changed);

        // Restoring the boot config clears it (parsed equality, not bytes).
        state.write(boot.into()).await.expect("restore");
        assert!(!state.restart_required());
    }

    #[tokio::test]
    async fn read_disk_reflects_external_edits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (state, _boot) = boot_state(dir.path());
        // Hand-edit on disk behind the daemon's back.
        std::fs::write(state.path(), "[provider.alpaca]\naccount_type = \"live\"\n")
            .expect("hand edit");
        let disk = state.read_disk().await.expect("read").config;
        assert_eq!(
            disk.provider.alpaca.expect("alpaca").account_type,
            AccountTypeCfg::Live
        );
        assert!(state.restart_required(), "external edit shows up");
    }

    #[tokio::test]
    async fn write_invalid_config_changes_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (state, boot) = boot_state(dir.path());
        let invalid = Config::parse(
            "[cache]\nbackend = \"embedded\"\npath = \"./same.db\"\n\n[tap_log]\nbackend = \"embedded\"\npath = \"./same.db\"\n",
        )
        .expect("parse");
        state.write(invalid.into()).await.expect_err("must reject");
        assert_eq!(state.read_disk().await.expect("read").config, boot);
        assert!(!state.restart_required());
    }

    const WITH_TOKEN: &str = "[provider.alpaca]\naccount_type = \"paper\"\n\n[ws]\nenabled = true\nauth_token = \"super-secret-token\"\n";

    fn token_of(config: &Config) -> Option<&str> {
        config.ws.as_ref().and_then(|w| w.auth_token.as_deref())
    }

    /// A hand edit with a typo on the token line, so parsing it fails.
    const TOKEN_LINE_TYPO: &str = "[ws]\nenabled = true\nauth_token = \"super-secret-token\" x\n";

    async fn body_text(resp: Response) -> String {
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .expect("body");
        String::from_utf8(bytes.to_vec()).expect("utf8")
    }

    #[tokio::test]
    async fn get_config_response_never_contains_the_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(WITH_TOKEN).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path, boot);

        let resp = get_config(State(state)).await;
        let text = body_text(resp).await;
        assert!(!text.contains("super-secret-token"), "leaked token: {text}");
        assert!(text.contains(REDACTED_SECRET), "no placeholder: {text}");
    }

    #[tokio::test]
    async fn get_config_parse_error_never_contains_the_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(WITH_TOKEN).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path.clone(), boot);
        std::fs::write(&path, TOKEN_LINE_TYPO).expect("hand edit");
        let resp = get_config(State(state)).await;
        let text = body_text(resp).await;
        assert!(!text.contains("super-secret-token"), "leaked token: {text}");
    }

    #[tokio::test]
    async fn put_echo_parse_error_never_contains_the_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(WITH_TOKEN).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path.clone(), boot.clone());
        std::fs::write(&path, TOKEN_LINE_TYPO).expect("hand edit");
        let echoed = boot.redacted();
        let echoed: EchoedConfig =
            serde_json::from_value(serde_json::to_value(echoed).unwrap()).unwrap();
        let resp = put_config(State(state), HeaderMap::new(), Ok(Json(echoed))).await;
        let text = body_text(resp).await;
        assert!(!text.contains("super-secret-token"), "leaked token: {text}");
    }

    /// A token saved as a string, then hand-edited to an unquoted number, so
    /// the parse error's own message names the value.
    const TOKEN_AS_STRING: &str = "[ws]\nenabled = true\nauth_token = \"987654321987\"\n";
    const TOKEN_UNQUOTED: &str = "[ws]\nenabled = true\nauth_token = 987654321987\n";

    #[tokio::test]
    async fn get_config_parse_error_never_names_a_mistyped_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(TOKEN_AS_STRING).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path.clone(), boot);
        std::fs::write(&path, TOKEN_UNQUOTED).expect("hand edit");
        let text = body_text(get_config(State(state)).await).await;
        assert!(!text.contains("987654321987"), "leaked token: {text}");
    }

    #[tokio::test]
    async fn get_config_parse_error_names_its_line_and_no_value() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(TOKEN_AS_STRING).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path.clone(), boot);
        std::fs::write(&path, TOKEN_LINE_TYPO).expect("hand edit");
        let text = body_text(get_config(State(state)).await).await;
        assert!(text.contains("at line 3"), "no line: {text}");
        assert!(!text.contains("super-secret-token"), "leaked token: {text}");
    }

    #[tokio::test]
    async fn put_echo_parse_error_never_names_a_mistyped_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(TOKEN_AS_STRING).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path.clone(), boot.clone());
        std::fs::write(&path, TOKEN_UNQUOTED).expect("hand edit");
        let mut echoed = boot;
        echoed.ws.as_mut().unwrap().auth_token = Some(REDACTED_SECRET.to_string());
        let resp = put_config(State(state), HeaderMap::new(), Ok(Json(echoed.into()))).await;
        let text = body_text(resp).await;
        assert!(!text.contains("987654321987"), "leaked token: {text}");
    }

    #[tokio::test]
    async fn put_reply_shows_the_config_it_persisted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot =
            Config::parse("[provider.alpaca]\naccount_type = \"paper\"\n\n[ws]\nenabled = true\n")
                .expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path, boot.clone());
        let mut echoed = boot.clone();
        echoed.ws.as_mut().unwrap().auth_token = Some(REDACTED_SECRET.to_string());
        let resp = put_config(
            State(state.clone()),
            HeaderMap::new(),
            Ok(Json(echoed.into())),
        )
        .await;
        let v: serde_json::Value = serde_json::from_str(&body_text(resp).await).expect("json");
        assert_eq!(token_of(&state.read_disk().await.unwrap().config), None);
        assert!(
            v["config"]["ws"].get("auth_token").is_none(),
            "reply claims a token the daemon does not hold: {v}"
        );
    }

    #[tokio::test]
    async fn write_preserves_redacted_token_from_disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(WITH_TOKEN).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path, boot.clone());

        // The UI echoes back the redacted view unchanged: token == placeholder.
        let mut echoed = boot.clone();
        echoed.ws.as_mut().unwrap().auth_token = Some(REDACTED_SECRET.to_string());
        state.write(echoed.into()).await.expect("write");

        // The real token is restored on disk, and the round-trip is a no-op.
        let disk = state.read_disk().await.expect("read").config;
        assert_eq!(token_of(&disk), Some("super-secret-token"));
        assert!(
            !state.restart_required(),
            "placeholder round-trip must not flag restart"
        );
    }

    #[tokio::test]
    async fn write_sets_a_genuinely_new_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(WITH_TOKEN).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path, boot.clone());

        let mut changed = boot.clone();
        changed.ws.as_mut().unwrap().auth_token = Some("rotated-token".to_string());
        state.write(changed.into()).await.expect("write");
        assert_eq!(
            token_of(&state.read_disk().await.expect("read").config),
            Some("rotated-token")
        );
    }

    #[tokio::test]
    async fn write_never_persists_the_literal_placeholder() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        // Seed with NO stored token.
        let boot =
            Config::parse("[provider.alpaca]\naccount_type = \"paper\"\n\n[ws]\nenabled = true\n")
                .expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path, boot.clone());

        let mut echoed = boot.clone();
        echoed.ws.as_mut().unwrap().auth_token = Some(REDACTED_SECRET.to_string());
        state.write(echoed.into()).await.expect("write");
        // No token to restore -> cleared, never the literal placeholder.
        assert_eq!(
            token_of(&state.read_disk().await.expect("read").config),
            None
        );
    }

    #[tokio::test]
    async fn write_aborts_rather_than_clearing_token_when_disk_unreadable() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(WITH_TOKEN).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path.clone(), boot.clone());

        // The on-disk file is corrupted behind the daemon's back, so the real
        // token can no longer be recovered for a placeholder round-trip.
        std::fs::write(&path, "this is not valid toml {{{").expect("corrupt");

        let mut echoed = boot.clone();
        echoed.ws.as_mut().unwrap().auth_token = Some(REDACTED_SECRET.to_string());
        // The write must fail loudly, not silently clear auth on save.
        state
            .write(echoed.into())
            .await
            .expect_err("must not silently disable auth");

        // Nothing was written: the file is left exactly as it was, so no
        // cleared-auth config replaced it.
        let raw = std::fs::read_to_string(&path).expect("read raw");
        assert_eq!(raw, "this is not valid toml {{{");
    }

    #[tokio::test]
    async fn hot_only_web_edit_does_not_require_restart_and_applies_live() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let boot = Config::parse("[provider]\n").unwrap();
        boot.save(&path).unwrap();
        let (hub, _seeds) = crate::config_hub::ConfigHub::bootstrap(boot.clone(), path);
        let state = ConfigState::new(boot.clone(), hub.clone());

        let mut edited = boot.clone();
        edited.provider.alpaca = Some(crate::config::AlpacaSection {
            account_type: crate::config::AccountTypeCfg::Live,
            history_feed: None,
        });
        state.write(edited.into()).await.expect("write");
        assert!(
            !state.restart_required(),
            "hot-only edit must not require restart"
        );
        assert_ne!(
            hub.slot_applied(&datamancer::providers::alpaca::PROVIDER_ID)
                .as_deref(),
            Some("None"),
            "hot edit applies live"
        );
    }

    #[tokio::test]
    async fn cold_web_edit_requires_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let boot = Config::parse("[provider]\n").unwrap();
        boot.save(&path).unwrap();
        let state = config_state(path, boot.clone());

        let mut edited = boot.clone();
        edited.session.resume_buffer_events = 42;
        state.write(edited.into()).await.expect("write");
        assert!(state.restart_required());
    }

    /// `PUT /api/config` with `body`, through axum's own `Json` extractor.
    async fn put_body(state: &ConfigState, body: &'static str) -> StatusCode {
        let request = axum::http::Request::builder()
            .method("PUT")
            .header("content-type", "application/json")
            .body(axum::body::Body::from(body))
            .unwrap();
        let payload =
            <Json<EchoedConfig> as axum::extract::FromRequest<()>>::from_request(request, &())
                .await;
        put_config(State(state.clone()), HeaderMap::new(), payload)
            .await
            .status()
    }

    /// A body that is a JSON array is not a config, and neither is an array
    /// where a section is expected (#237).
    #[tokio::test]
    async fn put_of_an_array_where_an_object_is_expected_is_refused_and_changes_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let boot = Config::parse(WITH_TOKEN).expect("parse");
        boot.save(&path).expect("seed");
        let state = config_state(path.clone(), boot.clone());
        let before = std::fs::read_to_string(&path).unwrap();
        for body in [
            "[]",
            "[{}]",
            "[[]]",
            "[{}, null, null]",
            r#"{"provider": {"alpaca": ["live"]}}"#,
            r#"{"provider": []}"#,
        ] {
            let status = put_body(&state, body).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
            assert_eq!(
                std::fs::read_to_string(&path).unwrap(),
                before,
                "{body}: file changed"
            );
            assert_eq!(
                state.inner.hub.current().await,
                boot,
                "{body}: running config changed"
            );
        }
    }
}
