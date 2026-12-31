//! Daemon configuration (TOML).
//!
//! The config is the daemon's primary operator contract. It selects providers
//! (by `account_type`; credentials come from the daemon-owned credential
//! store via `set-credentials` — never the config file), the persistence
//! backends, session knobs, the control socket, diagnostics cadence, the
//! optional web UI, and an optional set of boot-time `[[startup_session]]`
//! anchors.
//!
//! `Config::load` reads and parses; `Config::validate` enforces cross-section
//! invariants (a startup session needing the cache requires a `[cache]`
//! section, etc.); `Config::into_datamancer` builds the live [`Datamancer`].

use datamancer_provider::Secret;
use std::path::{Path, PathBuf};
use std::time::Duration;

use std::collections::{BTreeSet, HashMap};

#[cfg(feature = "scripted-provider")]
use crate::scripted::ScriptedSettings;
use datamancer::providers::{AccountType, AlpacaHistoryFeed};
use datamancer::{
    Adjustment, AlpacaCredentials, CredentialsSource, Datamancer, EventKind, Instrument, LiveScope,
    PersistenceOptions, ProviderId, Timestamp,
    providers::AlpacaCryptoVenue,
    storage::{TursoCache, TursoCacheConfig, TursoTapLog, TursoTapLogConfig},
};
use datamancer_core::ScopeName;
use serde::{Deserialize, Serialize};

use crate::control::{Code, Reply, refuse};
use crate::error::{DaemonError, ParseFault, Position, Result};
use crate::provider_entries::{ProviderSeeds, entries};

/// Top-level daemon configuration.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Provider selection. Compiled-in providers start disabled; none need be
    /// configured to boot (cycle 3: providers are enabled at runtime via
    /// `configure-provider`).
    #[serde(default)]
    pub provider: ProviderConfig,
    /// Historical-cache backend (optional unless a session uses the cache).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<StorageConfig>,
    /// Tap-log backend (optional unless a session writes the tap log).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tap_log: Option<StorageConfig>,
    /// Session knobs (resume buffer, adjustment).
    #[serde(default)]
    pub session: SessionConfig,
    /// Control surface + service-naming knobs.
    #[serde(default)]
    pub server: ServerConfig,
    /// Diagnostics-plane cadence.
    #[serde(default)]
    pub diagnostics: DiagnosticsConfig,
    /// iceoryx2 transport caps.
    #[serde(default)]
    pub iceoryx2: Iceoryx2Config,
    /// Optional web UI (Phase 6 drives it; config surface lives here). Always
    /// parsed so configs stay portable; only read by the `web-ui` feature.
    #[cfg_attr(not(feature = "web-ui"), allow(dead_code))]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_ui: Option<WebUiConfig>,
    /// Optional remote WebSocket client surface (off unless configured).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ws: Option<WsConfig>,
    /// Boot-time authoritative sessions held as lifecycle anchors.
    #[serde(default)]
    pub startup_session: Vec<StartupSession>,
    /// Structured logging (subscriber installed before the config file is
    /// even resolved via a best-effort peek — see `main::peek_log_config`).
    #[serde(default)]
    pub log: LogConfig,
}

/// Logging configuration. Both fields are cold (subscriber installs once at
/// boot). `RUST_LOG` overrides `level` when set — the operator escape hatch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct LogConfig {
    /// `tracing_subscriber::EnvFilter` directive (e.g. `"info"`,
    /// `"datamancerd=debug,info"`).
    pub level: String,
    /// Output format: human `text` (default) or newline-delimited `json`.
    pub format: LogFormat,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            level: "info".to_string(),
            format: LogFormat::Text,
        }
    }
}

/// Logging output format.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    #[default]
    Text,
    Json,
}

/// Provider selection block. Compiled-in providers start disabled; none need be
/// configured to boot (cycle 3: providers are enabled at runtime via
/// `configure-provider`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderConfig {
    #[serde(default)]
    pub alpaca: Option<AlpacaSection>,
    #[serde(default)]
    pub alpaca_crypto: Option<AlpacaCryptoSection>,
    /// The scripted test provider (feature `scripted-provider` only; a
    /// daemon built without it rejects the section as unknown).
    #[cfg(feature = "scripted-provider")]
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scripted: Option<ScriptedSettings>,
}

/// Alpaca equities provider section.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlpacaSection {
    #[serde(default)]
    pub account_type: AccountTypeCfg,
    /// The REST feed historical fetches query. Omitted (the default): follow
    /// the stream feed — IEX for the IEX stream, the only feed a free data
    /// plan may query up to "now". Set `sip` once the account has the
    /// unlimited plan.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_feed: Option<HistoryFeedCfg>,
}

/// Which Alpaca REST feed historical fetches query (`[provider.alpaca]
/// history_feed`). Only the feeds the history endpoints accept; `delayed_sip`
/// is a stream/snapshot feed they reject (`400 invalid feed`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HistoryFeedCfg {
    Iex,
    Sip,
}

impl From<HistoryFeedCfg> for AlpacaHistoryFeed {
    fn from(value: HistoryFeedCfg) -> Self {
        match value {
            HistoryFeedCfg::Iex => AlpacaHistoryFeed::Iex,
            HistoryFeedCfg::Sip => AlpacaHistoryFeed::Sip,
        }
    }
}

/// Alpaca crypto provider section.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AlpacaCryptoSection {
    #[serde(default)]
    pub account_type: AccountTypeCfg,
    #[serde(default)]
    pub venue: CryptoVenueCfg,
}

/// The provider's environment: the paper or the live endpoint, and the key
/// stored for it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountTypeCfg {
    #[default]
    Paper,
    Live,
}

impl From<datamancer_provider::Mode> for AccountTypeCfg {
    fn from(value: datamancer_provider::Mode) -> Self {
        match value {
            datamancer_provider::Mode::Paper => Self::Paper,
            datamancer_provider::Mode::Live => Self::Live,
        }
    }
}

impl From<AccountTypeCfg> for datamancer_provider::Mode {
    fn from(value: AccountTypeCfg) -> Self {
        match value {
            AccountTypeCfg::Paper => Self::Paper,
            AccountTypeCfg::Live => Self::Live,
        }
    }
}

impl From<AccountTypeCfg> for AccountType {
    fn from(value: AccountTypeCfg) -> Self {
        match value {
            AccountTypeCfg::Paper => AccountType::Paper,
            AccountTypeCfg::Live => AccountType::Live,
        }
    }
}

/// Alpaca crypto venue selector.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CryptoVenueCfg {
    #[default]
    Us,
    UsKraken,
    EuKraken,
}

impl From<CryptoVenueCfg> for AlpacaCryptoVenue {
    fn from(value: CryptoVenueCfg) -> Self {
        match value {
            CryptoVenueCfg::Us => AlpacaCryptoVenue::Us,
            CryptoVenueCfg::UsKraken => AlpacaCryptoVenue::UsKraken,
            CryptoVenueCfg::EuKraken => AlpacaCryptoVenue::EuKraken,
        }
    }
}

/// A persistence backend (cache or tap log).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageConfig {
    pub backend: StorageBackend,
    /// Filesystem path for embedded backends; ignored for `memory`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<PathBuf>,
}

/// Supported storage backends.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum StorageBackend {
    /// A database file on disk (path from `path`, or the platform data dir).
    Embedded,
    /// In-process, ephemeral. Good for tests.
    Memory,
}

/// Session-level knobs.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionConfig {
    #[serde(default = "default_resume_buffer")]
    pub resume_buffer_events: usize,
    #[serde(default)]
    /// Corporate-action adjustment for history, spelled as core's text
    /// ([`Adjustment::as_str`]).
    pub adjustment: Adjustment,
    /// Cache policy for daemon-served historical queries. Queries carry no
    /// per-request persistence selector — this is the daemon's policy for all
    /// of them.
    #[serde(default = "default_query_persistence")]
    pub query_persistence: PersistenceCfg,
    /// How many days back a client's `live_backfill` may start.
    #[serde(default = "default_max_backfill_days")]
    pub max_backfill_days: u32,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            resume_buffer_events: default_resume_buffer(),
            adjustment: Adjustment::default(),
            query_persistence: default_query_persistence(),
            max_backfill_days: default_max_backfill_days(),
        }
    }
}

const fn default_max_backfill_days() -> u32 {
    7
}

const fn default_resume_buffer() -> usize {
    65_536
}

const fn default_query_persistence() -> PersistenceCfg {
    PersistenceCfg::Cached
}

/// Control surface + iceoryx2 naming.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    #[serde(default = "default_admin_socket")]
    pub admin_socket: PathBuf,
    /// Prefix of every per-client iceoryx2 service this daemon creates
    /// (`{service_prefix}/{boot_id}/v{WIRE_VERSION}/data/{id}` and
    /// `.../symbols/{id}`, where `{boot_id}` is `{unix_nanos}-{pid}` of the
    /// daemon process), advertised verbatim in `hello` / `open-query`
    /// replies. Daemons with different prefixes never share a service, and a
    /// restart never reuses its predecessor's names. Must be non-empty and
    /// short enough to form a valid iceoryx2 service name once the boot id is
    /// appended; checked at boot.
    /// The host-global `datamancer/diagnostics` service is not scoped by it.
    #[serde(default = "default_service_prefix")]
    pub service_prefix: String,
    /// Seconds the whole exit may take after SIGTERM/SIGINT, every drain step
    /// and the runtime's own shutdown included. At least 1; the web UI's stop
    /// takes at most half of it.
    #[serde(default = "default_shutdown_timeout")]
    pub shutdown_timeout_secs: u64,
    /// Client backfills that fetch history at once, UDS and WS together. One
    /// past it waits for another's history to end; a subscribe that joins an
    /// open session does not count. At least 1.
    #[serde(default = "default_max_concurrent_backfills")]
    pub max_concurrent_backfills: usize,
    /// How many sessions, those of WebSocket connections included, may be open
    /// or closing at once: a `hello` past it is refused. Read it by
    /// [`Config::max_clients`], which knows its default and its old key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_clients: Option<usize>,
    /// Windows only: when `true`, the control pipe accepts a daemon or client
    /// at any integrity level instead of requiring Medium. Ignored off Windows.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_any_integrity: bool,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            admin_socket: default_admin_socket(),
            service_prefix: default_service_prefix(),
            shutdown_timeout_secs: default_shutdown_timeout(),
            max_concurrent_backfills: default_max_concurrent_backfills(),
            max_clients: None,
            allow_any_integrity: false,
        }
    }
}

fn default_admin_socket() -> PathBuf {
    datamancer_client::default_control_socket()
        .unwrap_or_else(|| PathBuf::from("/run/datamancer/control.sock"))
}

fn default_service_prefix() -> String {
    "datamancerd".to_string()
}

const fn default_shutdown_timeout() -> u64 {
    30
}

const fn default_max_concurrent_backfills() -> usize {
    2
}

/// Diagnostics-plane cadence.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DiagnosticsConfig {
    #[serde(default = "default_live_cadence")]
    pub publish_interval_ms: u64,
    #[serde(default = "default_catalog_cadence")]
    pub cache_catalog_interval_ms: u64,
}

impl Default for DiagnosticsConfig {
    fn default() -> Self {
        Self {
            publish_interval_ms: default_live_cadence(),
            cache_catalog_interval_ms: default_catalog_cadence(),
        }
    }
}

const fn default_live_cadence() -> u64 {
    1000
}

const fn default_catalog_cadence() -> u64 {
    30_000
}

/// Caps of the iceoryx2 data plane.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Iceoryx2Config {
    /// The old key of [`ServerConfig::max_clients`], read when that one is not
    /// set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_clients: Option<usize>,
    /// Bounds concurrent in-flight historical queries. Small by default:
    /// provider rate limit, not daemon capacity, is the binding constraint.
    #[serde(default = "default_max_queries")]
    pub max_queries: usize,
}

impl Default for Iceoryx2Config {
    fn default() -> Self {
        Self {
            max_clients: None,
            max_queries: default_max_queries(),
        }
    }
}

const fn default_max_queries() -> usize {
    2
}

/// Optional web UI (Phase 6).
#[cfg_attr(not(feature = "web-ui"), allow(dead_code))]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebUiConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_web_bind")]
    pub bind: String,
    #[serde(default = "default_web_port")]
    pub port: u16,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assets_dir: Option<PathBuf>,
    #[serde(default = "default_live_cadence")]
    pub live_state_cadence_ms: u64,
    #[serde(default = "default_catalog_cadence")]
    pub cache_catalog_cadence_ms: u64,
}

#[cfg(feature = "web-ui")]
impl WebUiConfig {
    /// The address the web UI binds: a socket address on a loopback
    /// interface, since the web UI is same-host only.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigInvalid`] when `bind:port` is not a socket
    /// address or not a loopback one.
    pub fn address(&self) -> Result<std::net::SocketAddr> {
        let addr = socket_address("web", &self.bind, self.port)?;
        if addr.ip().is_loopback() {
            Ok(addr)
        } else {
            Err(DaemonError::ConfigInvalid(not_loopback(addr)))
        }
    }
}

/// Why a web bind at `addr` is refused: it is not a loopback address.
#[cfg(feature = "web-ui")]
pub(crate) fn not_loopback(addr: std::net::SocketAddr) -> String {
    format!("web bind {addr} is not a loopback address; the web UI is same-host only")
}

fn default_web_bind() -> String {
    "127.0.0.1".to_string()
}

const fn default_web_port() -> u16 {
    8080
}

/// The remote WebSocket client surface. Mutating and network-reachable — its own
/// posture, separate from the loopback read-only web UI. Off unless `enabled`.
///
/// `Debug` is implemented by hand rather than derived so the bearer token is
/// never printed: a derived `{:?}` on `Config`/`WsConfig` (panic messages, debug
/// logs, error contexts) would otherwise leak the secret in plaintext.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_ws_bind")]
    pub bind: String,
    #[serde(default = "default_ws_port")]
    pub port: u16,
    /// Optional shared bearer token checked at the WS handshake. When unset the
    /// daemon logs a prominent warning (louder off-loopback). Held as a
    /// [`Secret`].
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        serialize_with = "serialize_token"
    )]
    pub auth_token: Option<Secret>,
    #[serde(default = "default_ws_channel_depth")]
    pub channel_depth: usize,
    /// Hard cap on concurrent client connections. New accepts past this are
    /// closed immediately, bounding memory/FD/session growth from an abusive or
    /// runaway client. Each connection's session counts toward
    /// `[server].max_clients` too. The default is half of that one's, which
    /// leaves the other half to the clients on the daemon's host; raised to
    /// `max_clients`, it leaves them none that remote clients cannot take, which
    /// the daemon warns of at boot.
    #[serde(default = "default_ws_max_connections")]
    pub max_connections: usize,
    /// Has no effect: the daemon pings on a schedule of its own. Set, it is
    /// warned of at boot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keepalive_secs: Option<u64>,
}

#[cfg(feature = "ws")]
impl WsConfig {
    /// The address the WS listener binds.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigInvalid`] when `bind:port` is not a socket
    /// address.
    pub fn address(&self) -> Result<std::net::SocketAddr> {
        socket_address("ws", &self.bind, self.port)
    }
}

/// The socket address of a `surface`'s bind and port. A bind in brackets is
/// IPv6 as a socket address writes it, with its scope id if any
/// (`[fe80::1%1]`); any other bind is a plain IP address (`::1`,
/// `127.0.0.1`).
#[cfg(any(feature = "web-ui", feature = "ws"))]
fn socket_address(surface: &str, bind: &str, port: u16) -> Result<std::net::SocketAddr> {
    let invalid = |e: std::net::AddrParseError| {
        DaemonError::ConfigInvalid(format!("{surface} bind address: {e}"))
    };
    if bind.starts_with('[') {
        format!("{bind}:{port}").parse().map_err(invalid)
    } else {
        let ip = bind.parse().map_err(invalid)?;
        Ok(std::net::SocketAddr::new(ip, port))
    }
}

impl std::fmt::Debug for WsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WsConfig")
            .field("enabled", &self.enabled)
            .field("bind", &self.bind)
            .field("port", &self.port)
            // Presence, never the value.
            .field(
                "auth_token",
                &self.auth_token.as_ref().map(|_| REDACTED_SECRET),
            )
            .field("channel_depth", &self.channel_depth)
            .field("max_connections", &self.max_connections)
            .field("keepalive_secs", &self.keepalive_secs)
            .finish()
    }
}

/// Write the token in clear, through [`Secret::serialize_exposed`]: a config
/// is written in full only to its own file, and [`RedactedConfig`] is the one
/// form of it that leaves the process.
#[expect(
    clippy::ref_option,
    reason = "serde's serialize_with hands the field over by reference"
)]
fn serialize_token<S: serde::Serializer>(
    token: &Option<Secret>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    match token {
        Some(token) => Secret::serialize_exposed(token, serializer),
        None => serializer.serialize_none(),
    }
}

/// Whether `token` can travel as a bearer token in an HTTP header and match
/// at the handshake: visible ASCII at each end, and visible ASCII, spaces or
/// tabs between. A header drops whitespace at its ends, and carries no
/// control character or non-ASCII.
fn header_safe(token: &str) -> bool {
    let bytes = token.as_bytes();
    bytes.first().is_some_and(u8::is_ascii_graphic)
        && bytes.last().is_some_and(u8::is_ascii_graphic)
        && bytes
            .iter()
            .all(|&b| b.is_ascii_graphic() || b == b' ' || b == b'\t')
}

/// Placeholder a [`RedactedConfig`] puts in place of a real secret. A UI shows
/// this like a masked password field: submitting it back verbatim means "don't
/// touch the secret", which the web save (`EchoedConfig::resolve` and
/// `NeedsStored::with`, with the web UI) undoes.
///
/// The secrets are those [`SECRETS`] lists; a new one is added there and
/// hidden from its section's `Debug`, as [`WsConfig`]'s is.
pub(crate) const REDACTED_SECRET: &str = "<redacted>";

/// Every secret a config holds: the one list [`Config::redacted`] masks and,
/// with the web UI, an `EchoedConfig` reads echoed placeholders at and
/// `NeedsStored::with` puts back.
const SECRETS: [SecretPlace; 1] = [SecretPlace {
    path: ["ws", "auth_token"],
    slot: ws_auth_token,
}];

/// Whether `settings` holds the [`REDACTED_SECRET`] placeholder as any of
/// its string values. A provider op saves its settings as sent, with no
/// stored value to put back, so it refuses them rather than save the
/// placeholder in place of a secret.
pub(crate) fn holds_placeholder(settings: &serde_json::Value) -> bool {
    match settings {
        serde_json::Value::String(text) => text == REDACTED_SECRET,
        serde_json::Value::Array(items) => items.iter().any(holds_placeholder),
        serde_json::Value::Object(fields) => fields.values().any(holds_placeholder),
        _ => false,
    }
}

/// Where a config keeps one secret: its place in a [`Config`] (`None` when its
/// section is absent), and its section and field in the config's JSON, where
/// a client is shown the [`REDACTED_SECRET`] placeholder and echoes it.
#[derive(Clone, Copy)]
struct SecretPlace {
    path: [&'static str; 2],
    slot: fn(&mut Config) -> Option<&mut Option<Secret>>,
}

impl SecretPlace {
    /// This secret's field in a config's JSON `value`, when its section is
    /// there.
    fn entry_in(self, value: &mut serde_json::Value) -> Option<serde_json::map::Entry<'_>> {
        let [section, field] = self.path;
        Some(value.get_mut(section)?.as_object_mut()?.entry(field))
    }
}

fn ws_auth_token(config: &mut Config) -> Option<&mut Option<Secret>> {
    config.ws.as_mut().map(|ws| &mut ws.auth_token)
}

/// A [`Config`] as it may leave the process: built only by
/// [`Config::redacted`], which takes its secrets out, and serialized as that
/// config with [`REDACTED_SECRET`] where each secret was. It holds no secret,
/// and the placeholder is never held as one.
///
/// The web layer's `GET`/`PUT /api/config` view holds one, so it cannot serve
/// an unredacted config. The control-socket `get-config` reply is built by
/// [`RedactedConfig::into_reply`]. The crate's `clippy.toml` refuses any other
/// call to `Reply::from_config`, and that constructor is the only way to put a
/// config in a `Reply`: its fields are not public.
#[derive(Debug)]
pub(crate) struct RedactedConfig {
    config: Config,
    /// Per [`SECRETS`] entry, whether the config held that secret.
    shown: [bool; SECRETS.len()],
}

impl Serialize for RedactedConfig {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        let mut value = serde_json::to_value(&self.config).map_err(serde::ser::Error::custom)?;
        for (secret, shown) in SECRETS.into_iter().zip(self.shown) {
            if shown && let Some(field) = secret.entry_in(&mut value) {
                *field.or_insert(serde_json::Value::Null) = REDACTED_SECRET.into();
            }
        }
        value.serialize(serializer)
    }
}

impl RedactedConfig {
    /// The control-socket reply carrying this config and whether it takes a
    /// restart to fully apply.
    pub(crate) fn into_reply(self, restart_required: bool) -> Reply {
        match serde_json::to_value(self) {
            #[expect(
                clippy::disallowed_methods,
                reason = "the one config reply, built from a RedactedConfig"
            )]
            Ok(value) => Reply::from_config(value, restart_required),
            Err(e) => refuse(Code::Internal, format!("config serialize: {e}")),
        }
    }
}

impl Config {
    /// This config with its secrets taken out, shown as [`REDACTED_SECRET`],
    /// ready to hand to a client. Its session cap reads as
    /// `[server].max_clients`, whichever key set it.
    #[must_use]
    pub(crate) fn redacted(self) -> RedactedConfig {
        let mut config = self.with_cap_stated();
        let shown =
            SECRETS.map(|secret| (secret.slot)(&mut config).and_then(Option::take).is_some());
        RedactedConfig { config, shown }
    }

    /// This config with its session cap as `[server].max_clients`, whichever
    /// key set it, or neither.
    #[must_use]
    pub(crate) fn with_cap_stated(mut self) -> Self {
        self.server.max_clients = Some(self.max_clients());
        self.iceoryx2.max_clients = None;
        self
    }
}

#[cfg(feature = "web-ui")]
/// A whole config a client sent back, in which a secret may be the
/// [`REDACTED_SECRET`] placeholder it was shown in a [`RedactedConfig`].
/// Each secret given as the placeholder is read as kept, never as a secret,
/// and the rest is read as a [`Config`] is from a client's JSON
/// ([`from_json_object`]), so an array is not one. [`EchoedConfig::resolve`]
/// is the only way from it to a config the daemon applies. Only the web
/// layer's `PUT /api/config` takes one.
#[derive(Debug)]
pub struct EchoedConfig {
    config: Config,
    /// Per [`SECRETS`] entry, whether the client kept that secret: it sent
    /// the placeholder, so the stored one stands.
    kept: [bool; SECRETS.len()],
}

#[cfg(feature = "web-ui")]
impl<'de> Deserialize<'de> for EchoedConfig {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        let Unique(mut value) = Unique::deserialize(deserializer)?;
        let kept = SECRETS.map(|secret| take_placeholder(&mut value, secret));
        from_json_object(&value)
            .map(|config| Self { config, kept })
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(feature = "web-ui")]
/// Whether `value` gives `secret` as the [`REDACTED_SECRET`] placeholder,
/// which is then taken out of it.
fn take_placeholder(value: &mut serde_json::Value, secret: SecretPlace) -> bool {
    match secret.entry_in(value) {
        Some(serde_json::map::Entry::Occupied(field)) if field.get() == REDACTED_SECRET => {
            field.remove();
            true
        }
        _ => false,
    }
}

/// A JSON value read from a client, refusing an object that gives one key
/// twice, at any depth, as serde refuses it when it reads a struct straight
/// from text. A [`serde_json::Value`] keeps the last of them. The web save
/// reads its body through it. A control line, which can hold a secret, is
/// checked by [`unique_keys`] instead.
#[cfg(any(feature = "web-ui", test))]
struct Unique(serde_json::Value);

/// `line`'s JSON as [`Unique`] reads it, with [`unique_keys`]'s errors.
#[cfg(test)]
pub(crate) fn unique_json(line: &str) -> std::result::Result<serde_json::Value, String> {
    serde_json::from_str::<Unique>(line)
        .map(|Unique(value)| value)
        .map_err(|e| format!("invalid request: {e}"))
}

/// The top-level keys of `line`, or `None` if it is JSON but no object. It is
/// refused when one of its objects gives a key twice, at any depth: a control
/// op's settings arrive as a [`serde_json::Value`], which would take the last
/// of them. No value of `line` is kept, since one can be a secret.
///
/// # Errors
///
/// The repeated key, or `line`'s JSON error.
pub(crate) fn unique_keys(line: &str) -> std::result::Result<Option<BTreeSet<String>>, String> {
    serde_json::from_str::<UniqueKeys>(line)
        .map(|UniqueKeys(keys)| keys)
        .map_err(|e| format!("invalid request: {e}"))
}

/// The keys of a JSON object, or `None` for another value, read as
/// [`unique_keys`] says.
struct UniqueKeys(Option<BTreeSet<String>>);

impl<'de> Deserialize<'de> for UniqueKeys {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        deserializer.deserialize_any(UniqueKeysVisitor)
    }
}

struct UniqueKeysVisitor;

impl<'de> serde::de::Visitor<'de> for UniqueKeysVisitor {
    type Value = UniqueKeys;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON value with no key given twice in one object")
    }

    fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
        Ok(UniqueKeys(None))
    }

    fn visit_bool<E>(self, _: bool) -> std::result::Result<Self::Value, E> {
        Ok(UniqueKeys(None))
    }

    fn visit_i64<E>(self, _: i64) -> std::result::Result<Self::Value, E> {
        Ok(UniqueKeys(None))
    }

    fn visit_u64<E>(self, _: u64) -> std::result::Result<Self::Value, E> {
        Ok(UniqueKeys(None))
    }

    fn visit_f64<E>(self, _: f64) -> std::result::Result<Self::Value, E> {
        Ok(UniqueKeys(None))
    }

    fn visit_str<E>(self, _: &str) -> std::result::Result<Self::Value, E> {
        Ok(UniqueKeys(None))
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        while seq.next_element::<UniqueKeys>()?.is_some() {}
        Ok(UniqueKeys(None))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut keys = BTreeSet::new();
        while let Some((key, _)) = map.next_entry::<String, UniqueKeys>()? {
            if keys.contains(&key) {
                return Err(serde::de::Error::custom(format_args!(
                    "duplicate field `{key}`"
                )));
            }
            keys.insert(key);
        }
        Ok(UniqueKeys(Some(keys)))
    }
}

#[cfg(any(feature = "web-ui", test))]
impl<'de> Deserialize<'de> for Unique {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        deserializer.deserialize_any(UniqueVisitor).map(Self)
    }
}

#[cfg(any(feature = "web-ui", test))]
struct UniqueVisitor;

#[cfg(any(feature = "web-ui", test))]
impl<'de> serde::de::Visitor<'de> for UniqueVisitor {
    type Value = serde_json::Value;

    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON value with no key given twice in one object")
    }

    fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
        Ok(serde_json::Value::Null)
    }

    fn visit_bool<E>(self, v: bool) -> std::result::Result<Self::Value, E> {
        Ok(v.into())
    }

    fn visit_i64<E>(self, v: i64) -> std::result::Result<Self::Value, E> {
        Ok(v.into())
    }

    fn visit_u64<E>(self, v: u64) -> std::result::Result<Self::Value, E> {
        Ok(v.into())
    }

    fn visit_f64<E>(self, v: f64) -> std::result::Result<Self::Value, E> {
        Ok(v.into())
    }

    fn visit_str<E>(self, v: &str) -> std::result::Result<Self::Value, E> {
        Ok(v.into())
    }

    fn visit_seq<A: serde::de::SeqAccess<'de>>(
        self,
        mut seq: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut items = Vec::new();
        while let Some(Unique(item)) = seq.next_element()? {
            items.push(item);
        }
        Ok(serde_json::Value::Array(items))
    }

    fn visit_map<A: serde::de::MapAccess<'de>>(
        self,
        mut map: A,
    ) -> std::result::Result<Self::Value, A::Error> {
        let mut object = serde_json::Map::new();
        while let Some((key, Unique(value))) = map.next_entry::<String, Unique>()? {
            match object.entry(key) {
                serde_json::map::Entry::Vacant(slot) => {
                    slot.insert(value);
                }
                serde_json::map::Entry::Occupied(slot) => {
                    return Err(serde::de::Error::custom(format_args!(
                        "duplicate field `{}`",
                        slot.key()
                    )));
                }
            }
        }
        Ok(serde_json::Value::Object(object))
    }
}

#[cfg(all(test, feature = "web-ui"))]
impl From<Config> for EchoedConfig {
    /// `config` as a client sends it, read as the web save reads a body.
    fn from(config: Config) -> Self {
        serde_json::from_value(serde_json::to_value(&config).expect("serialize")).expect("echo")
    }
}

#[cfg(feature = "web-ui")]
impl EchoedConfig {
    /// The config to apply, or, when a secret was echoed as the
    /// [`REDACTED_SECRET`] placeholder, a [`NeedsStored`] that only the
    /// config file as stored can finish.
    pub(crate) fn resolve(self) -> Resolved {
        if self.kept.contains(&true) {
            Resolved::NeedsStored(NeedsStored(self))
        } else {
            Resolved::Config(self.config)
        }
    }
}

#[cfg(feature = "web-ui")]
/// What an [`EchoedConfig`] resolves to.
#[derive(Debug)]
pub(crate) enum Resolved {
    /// No secret was echoed: the config to apply.
    Config(Config),
    /// A secret was echoed: the stored config finishes it.
    NeedsStored(NeedsStored),
}

#[cfg(feature = "web-ui")]
/// An [`EchoedConfig`] that echoed a secret as the [`REDACTED_SECRET`]
/// placeholder: [`with`](Self::with) the stored config is the only way to the
/// config to apply.
#[derive(Debug)]
pub(crate) struct NeedsStored(EchoedConfig);

#[cfg(feature = "web-ui")]
impl NeedsStored {
    /// The config to apply: each echoed secret replaced by the one in
    /// `stored`, the config file as stored. `None` when `stored` does not
    /// hold an echoed secret: the client kept a secret the file no longer
    /// has (a hand edit removed it), so its view is not the file's, and
    /// neither its placeholder nor an absent secret is saved in its place. A
    /// stored secret whose text is itself the placeholder is kept as stored.
    pub(crate) fn with(self, mut stored: Config) -> Option<Config> {
        let EchoedConfig { mut config, kept } = self.0;
        for (secret, kept) in SECRETS.iter().zip(kept) {
            if kept {
                *(secret.slot)(&mut config)? =
                    Some((secret.slot)(&mut stored).and_then(Option::take)?);
            }
        }
        Some(config)
    }
}

/// A `T` read from a client's JSON, refusing a JSON array wherever `T` holds
/// an object (a struct or a map), at any depth. Every config struct the daemon
/// reads from a client's JSON is read here.
///
/// `T` is read as serde reads it, then written back to JSON and walked beside
/// the input: where the written form has an object, the input must have one
/// too. Arrays that are real fields are walked element by element.
///
/// # Errors
///
/// `T`'s own deserialize errors, or one naming the path of the first array
/// found where an object belongs (`provider.alpaca`; `.` for the whole
/// value).
pub(crate) fn from_json_object<T>(value: &serde_json::Value) -> serde_json::Result<T>
where
    T: serde::de::DeserializeOwned + Serialize,
{
    use serde::de::Error as _;
    let read = T::deserialize(value)?;
    let written = serde_json::to_value(&read)?;
    match array_for_object(value, &written, &mut Vec::new()) {
        None => Ok(read),
        Some(path) => Err(serde_json::Error::custom(format!(
            "expected an object, found an array at {path}"
        ))),
    }
}

/// The path of the first array in `input` where `written` (the same value as
/// read and written back) has an object.
fn array_for_object<'a>(
    input: &'a serde_json::Value,
    written: &serde_json::Value,
    path: &mut Vec<std::borrow::Cow<'a, str>>,
) -> Option<String> {
    use serde_json::Value;
    match (input, written) {
        (Value::Array(_), Value::Object(_)) => Some(if path.is_empty() {
            ".".to_string()
        } else {
            path.join(".")
        }),
        (Value::Object(input), Value::Object(written)) => input.iter().find_map(|(key, value)| {
            let inner = written.get(key)?;
            path.push(key.as_str().into());
            let found = array_for_object(value, inner, path);
            path.pop();
            found
        }),
        (Value::Array(input), Value::Array(written)) => input
            .iter()
            .zip(written)
            .enumerate()
            .find_map(|(i, (value, inner))| {
                path.push(i.to_string().into());
                let found = array_for_object(value, inner, path);
                path.pop();
                found
            }),
        _ => None,
    }
}

/// The 1-based line and column of byte `offset` in `text`, counted exactly
/// as toml's own messages count them (`toml_edit`'s `translate_position`):
/// the column counts characters, or bytes when `offset` is inside one, and an
/// offset at or past the end is placed on the last byte's line, its column
/// running on past that byte.
fn position_of(text: &str, offset: usize) -> Position {
    let bytes = text.as_bytes();
    let Some(last) = bytes.len().checked_sub(1) else {
        return Position {
            line: 1,
            column: offset + 1,
        };
    };
    let at = offset.min(last);
    let line_start = bytes[..at]
        .iter()
        .rposition(|b| *b == b'\n')
        .map_or(0, |i| i + 1);
    let line = bytes[..line_start].split(|b| *b == b'\n').count() - 1;
    let column = std::str::from_utf8(&bytes[line_start..=at])
        .map_or(at - line_start, |s| s.chars().count() - 1)
        + (offset - at);
    Position {
        line: line + 1,
        column: column + 1,
    }
}

fn default_ws_bind() -> String {
    "127.0.0.1".to_string()
}

const fn default_ws_port() -> u16 {
    9001
}

const fn default_ws_channel_depth() -> usize {
    1024
}

const fn default_ws_max_connections() -> usize {
    32
}

/// A boot-time authoritative session held as a lifecycle anchor.
///
/// Its TOML form spells the instrument as flat `provider` and `symbol` keys;
/// loading checks the symbol as [`Instrument::new`] does and refuses any
/// unknown key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct StartupSession {
    /// The anchored instrument.
    #[serde(flatten)]
    pub instrument: Instrument,
    pub kind: EventKind,
    #[serde(default)]
    pub scope: ScopeName,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backfill_from: Option<String>,
    /// Under `live`, `false` opens the session with no latest-value seed;
    /// absent means `true`. Refused under `live_backfill`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seed: Option<bool>,
    #[serde(default)]
    pub persistence: PersistenceCfg,
    /// `true` holds the anchor for the process lifetime regardless of clients;
    /// `false` (default) is refcount-driven warmth.
    #[serde(default)]
    pub always_on: bool,
    #[serde(flatten)]
    no_other_keys: NoOtherKeys,
}

use datamancer_client::spec::NoOtherKeys;
pub use datamancer_client::spec::PersistenceCfg;

/// Map a persistence preset to the library [`PersistenceOptions`]. Lives here
/// (not on the moved enum) because the target type is the orchestrator's.
#[must_use]
pub fn persistence_options(cfg: PersistenceCfg) -> PersistenceOptions {
    match cfg {
        PersistenceCfg::None => PersistenceOptions::none(),
        PersistenceCfg::Cached => PersistenceOptions::cached(),
        PersistenceCfg::CachedWithTap => PersistenceOptions::cached().with_tap_log(true),
        PersistenceCfg::ReadOnly => PersistenceOptions::read_only(),
        PersistenceCfg::Refresh => PersistenceOptions::refresh(),
        PersistenceCfg::TapOnly => PersistenceOptions::none().with_tap_log(true),
    }
}

/// Resolve the daemon's query cache policy once, at boot.
///
/// A configured policy that needs a cache, with no `[cache]` section present,
/// degrades to [`PersistenceOptions::none`] with a warning rather than making
/// every `open-query` fail with `persistence_required`: a cacheless daemon
/// should still serve queries, straight from the provider.
#[must_use]
pub fn resolve_query_persistence(config: &Config) -> PersistenceOptions {
    let options = persistence_options(config.session.query_persistence);
    if options.uses_cache() && config.cache.is_none() {
        tracing::warn!(
            policy = ?config.session.query_persistence,
            "[session] query_persistence needs a cache but no [cache] is configured; \
             serving queries straight from the provider"
        );
        return PersistenceOptions::none();
    }
    options
}

impl StartupSession {
    /// Resolve the [`LiveScope`], rejecting `live_backfill` without
    /// `backfill_from` or with a `seed`, `live` with a `backfill_from`, and an
    /// unparseable timestamp.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigInvalid`] when `live_backfill` lacks a valid
    /// `backfill_from` or has a `seed`, or `live` has a `backfill_from`.
    pub fn resolve_scope(&self) -> Result<LiveScope> {
        let backfill_from = self
            .backfill_from
            .as_deref()
            .map(|raw| {
                parse_rfc3339_nanos(raw).ok_or_else(|| {
                    DaemonError::ConfigInvalid(format!(
                        "startup_session {} backfill_from {raw:?} is not an RFC3339 timestamp",
                        self.instrument
                    ))
                })
            })
            .transpose()?;
        LiveScope::from_parts(self.scope, backfill_from, self.seed).map_err(|e| {
            DaemonError::ConfigInvalid(format!("startup_session {}: {e}", self.instrument))
        })
    }
}

/// Parse an RFC3339 timestamp into epoch nanoseconds. Returns `None` on any
/// parse failure. Deliberately tiny (no `chrono` dep in the binary): accepts
/// the `YYYY-MM-DDTHH:MM:SS[.frac]Z` form the config schema documents.
fn parse_rfc3339_nanos(s: &str) -> Option<Timestamp> {
    // Defer to the library's own parser surface is unavailable; do a minimal
    // parse of the documented `...Z` form via a fixed-offset epoch computation.
    let s = s.strip_suffix('Z')?;
    let (date, time) = s.split_once('T')?;
    let mut date_parts = date.split('-');
    let year: i64 = date_parts.next()?.parse().ok()?;
    let month: i64 = date_parts.next()?.parse().ok()?;
    let day: i64 = date_parts.next()?.parse().ok()?;
    if date_parts.next().is_some() {
        return None;
    }
    let (hms, frac) = match time.split_once('.') {
        Some((hms, frac)) => (hms, Some(frac)),
        None => (time, None),
    };
    let mut t_parts = hms.split(':');
    let hour: i64 = t_parts.next()?.parse().ok()?;
    let minute: i64 = t_parts.next()?.parse().ok()?;
    let second: i64 = t_parts.next()?.parse().ok()?;
    if t_parts.next().is_some() {
        return None;
    }
    // Reject impossible clock components (e.g. `99:00:00`); a normalized-but-wrong
    // instant must not pass validation. (Leap second `:60` is not supported.)
    if !(0..=23).contains(&hour) || !(0..=59).contains(&minute) || !(0..=59).contains(&second) {
        return None;
    }
    let nanos_frac: i64 = match frac {
        Some(f) => {
            if f.is_empty() || f.len() > 9 || !f.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            let padded = format!("{f:0<9}");
            padded.parse().ok()?
        }
        None => 0,
    };
    let days = days_from_civil(year, month, day)?;
    // Checked arithmetic: an absurd but parseable year (a 10-digit year still
    // fits i64) would otherwise overflow. `days * 86_400` and `secs * 1e9` are
    // the two products that can exceed i64; the clock terms are bounded above.
    // Overflow rejects (`None`) rather than wrapping to a bogus instant.
    let secs = days
        .checked_mul(86_400)?
        .checked_add(hour * 3_600 + minute * 60 + second)?;
    let nanos = secs.checked_mul(1_000_000_000)?.checked_add(nanos_frac)?;
    Some(Timestamp(nanos))
}

/// Days since the Unix epoch for a civil (proleptic Gregorian) date. Returns
/// `None` for out-of-range month/day (per-month max, leap-year aware). Algorithm
/// from Howard Hinnant's `days_from_civil`.
fn days_from_civil(year: i64, month: i64, day: i64) -> Option<i64> {
    if !(1..=12).contains(&month) {
        return None;
    }
    let leap = year % 4 == 0 && (year % 100 != 0 || year % 400 == 0);
    let max_day = match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    if !(1..=max_day).contains(&day) {
        return None;
    }
    let y = if month <= 2 { year - 1 } else { year };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (month + 9) % 12;
    let doy = (153 * mp + 2) / 5 + day - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

/// Every provider compiled into this binary, whether or not it is enabled
/// in the config. The credential hub and config hub seed one watch channel
/// per entry (cycle-3 revision: fixed compiled-in set, runtime
/// enable/disable).
#[must_use]
pub fn compiled_provider_ids() -> Vec<ProviderId> {
    entries(&ProviderConfig::default())
        .iter()
        .map(|e| e.id())
        .collect()
}

/// The most a config file may hold, far past any real one: a file this large
/// is not a config, and is refused rather than read whole.
const MAX_CONFIG_LEN: u64 = 1024 * 1024;

/// The text of the config file at `path`, read as
/// [`read_small_file`](crate::paths::read_small_file) reads: without waiting
/// on a FIFO or other special file, and refused past [`MAX_CONFIG_LEN`].
///
/// # Errors
///
/// `NotFound` when nothing is at the path, else `read_small_file`'s error.
pub(crate) fn read_text(path: &Path) -> std::io::Result<String> {
    crate::paths::read_small_file(path, MAX_CONFIG_LEN)?
        .ok_or_else(|| std::io::ErrorKind::NotFound.into())
}

impl Config {
    /// Read and parse a TOML config file, then validate it.
    ///
    /// # Errors
    ///
    /// - [`DaemonError::ConfigRead`] if the file cannot be read.
    /// - [`DaemonError::ConfigParse`] as [`Config::parse`] gives it.
    /// - [`DaemonError::ConfigInvalid`] if it fails validation.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        let text = read_text(path).map_err(|source| DaemonError::ConfigRead {
            path: path.to_path_buf(),
            source,
        })?;
        let config = Self::parse(&text)?;
        config.validate()?;
        Ok(config)
    }

    /// Parse a TOML string into a [`Config`] (no validation).
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigParse`] if the text is not TOML, or is TOML but
    /// not a config the daemon takes.
    pub fn parse(text: &str) -> Result<Self> {
        toml::from_str(text).map_err(|e| DaemonError::ConfigParse {
            fault: if text.parse::<toml::Table>().is_ok() {
                ParseFault::Schema
            } else {
                ParseFault::Syntax
            },
            position: e.span().map(|span| position_of(text, span.start)),
        })
    }

    /// The cap on the daemon's sessions, 64 unless set.
    #[must_use]
    pub fn max_clients(&self) -> usize {
        const DEFAULT: usize = 64;
        self.server
            .max_clients
            .or(self.iceoryx2.max_clients)
            .unwrap_or(DEFAULT)
    }

    /// What the operator should know of a config the daemon starts from all
    /// the same, a sentence each.
    #[must_use]
    pub fn warnings(&self) -> Vec<String> {
        let mut warnings = Vec::new();
        if self.iceoryx2.max_clients.is_some() {
            warnings.push(
                "[iceoryx2].max_clients is the old key of [server].max_clients; move it there"
                    .to_owned(),
            );
        }
        #[cfg(feature = "ws")]
        if let Some(ws) = &self.ws {
            let cap = self.max_clients();
            if ws.enabled && ws.max_connections >= cap {
                warnings.push(format!(
                    "[ws].max_connections is {} and [server].max_clients is {cap}: remote \
                     clients can take every session, and leave none to this host's",
                    ws.max_connections
                ));
            }
            if ws.keepalive_secs.is_some() {
                warnings.push(format!(
                    "[ws].keepalive_secs has no effect: the daemon pings every {} s, and drops \
                     a peer silent for {} s",
                    datamancer::transport_ws::PING_EVERY.as_secs(),
                    crate::ws::SILENCE_LIMIT.as_secs()
                ));
            }
        }
        warnings
    }

    /// Check what boot reads of `[server]`, `[web_ui]` and `[ws]` as boot
    /// reads it, so a saved config is one the daemon starts from.
    fn validate_boot_reads(&self) -> Result<()> {
        if let Some(token) = self.ws.as_ref().and_then(|ws| ws.auth_token.as_ref())
            && !header_safe(token.expose())
        {
            return Err(DaemonError::ConfigInvalid(
                "[ws].auth_token must be visible ASCII, with spaces or tabs only \
                 between visible characters, so a client can send it in a \
                 header; omit it to run without one"
                    .to_owned(),
            ));
        }
        #[cfg(not(windows))]
        crate::server::check_service_prefix(&self.server.service_prefix)?;
        #[cfg(unix)]
        crate::server::check_admin_socket(&self.server.admin_socket)?;
        #[cfg(feature = "web-ui")]
        if let Some(web) = self.web_ui.as_ref().filter(|w| w.enabled) {
            web.address()?;
        }
        #[cfg(feature = "ws")]
        if let Some(ws) = self.ws.as_ref().filter(|w| w.enabled) {
            ws.address()?;
        }
        #[cfg(all(feature = "web-ui", feature = "ws"))]
        if let (Some(web), Some(ws)) = (
            self.web_ui.as_ref().filter(|w| w.enabled),
            self.ws.as_ref().filter(|w| w.enabled),
        ) && web.port != 0
            && web.port == ws.port
        {
            return Err(DaemonError::ConfigInvalid(format!(
                "[web_ui] and [ws] are both on port {}; give them different ports",
                ws.port
            )));
        }
        Ok(())
    }

    /// Enforce cross-section invariants.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigInvalid`] when a required section is missing for a
    /// configured startup session, a startup session is malformed, the session
    /// cap is set under both its keys, or a
    /// service prefix, control socket path, web bind or WS bind is one the
    /// daemon cannot start on, or the web UI and WS share a port.
    pub fn validate(&self) -> Result<()> {
        self.validate_boot_reads()?;
        if let (Some(cache_cfg), Some(tap_cfg)) = (&self.cache, &self.tap_log)
            && cache_cfg.backend == StorageBackend::Embedded
            && tap_cfg.backend == StorageBackend::Embedded
        {
            let cache_path = cache_db_path(cache_cfg)?;
            let tap_path = tap_db_path(tap_cfg)?;
            if lexically_normalize(&cache_path) == lexically_normalize(&tap_path) {
                return Err(DaemonError::ConfigInvalid(format!(
                    "[cache] and [tap_log] both resolve to the same embedded database file \
                     ({}); the cache and tap log must use distinct paths",
                    cache_path.display()
                )));
            }
        }
        let compiled = compiled_provider_ids();
        for s in &self.startup_session {
            if !compiled.contains(s.instrument.provider()) {
                return Err(DaemonError::ConfigInvalid(format!(
                    "startup_session {} names provider {}, which is not one of {}",
                    s.instrument,
                    s.instrument.provider(),
                    compiled
                        .iter()
                        .map(ProviderId::as_str)
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            }
            let options = persistence_options(s.persistence);
            if options.uses_cache() && self.cache.is_none() {
                return Err(DaemonError::ConfigInvalid(format!(
                    "startup_session {} uses a cache persistence preset but no [cache] is configured",
                    s.instrument
                )));
            }
            if options.write_tap_log && self.tap_log.is_none() {
                return Err(DaemonError::ConfigInvalid(format!(
                    "startup_session {} writes the tap log but no [tap_log] is configured",
                    s.instrument
                )));
            }
            s.resolve_scope()?;
        }
        if self.server.shutdown_timeout_secs == 0 {
            return Err(DaemonError::ConfigInvalid(
                "[server].shutdown_timeout_secs must be at least 1".to_string(),
            ));
        }
        if self.server.max_concurrent_backfills == 0 {
            return Err(DaemonError::ConfigInvalid(
                "[server].max_concurrent_backfills must be at least 1".to_string(),
            ));
        }
        if self.server.max_concurrent_backfills > tokio::sync::Semaphore::MAX_PERMITS {
            return Err(DaemonError::ConfigInvalid(format!(
                "[server].max_concurrent_backfills must be at most {}",
                tokio::sync::Semaphore::MAX_PERMITS
            )));
        }
        self.validate_max_clients()?;
        for entry in entries(&self.provider) {
            entry.validate(&self.provider)?;
        }
        if self.session.max_backfill_days == 0 {
            return Err(DaemonError::ConfigInvalid(
                "[session].max_backfill_days must be greater than 0".to_string(),
            ));
        }
        // A zero publish interval would panic `tokio::time::interval`, which both
        // the iceoryx2 diagnostics ticker (unix) and the health tick construct
        // from it — reject it up front rather than crashing a task at runtime.
        if self.diagnostics.publish_interval_ms == 0 {
            return Err(DaemonError::ConfigInvalid(
                "[diagnostics].publish_interval_ms must be greater than 0".to_string(),
            ));
        }
        // Two WS knobs are runtime-fatal at zero, the same class as the interval
        // above: `channel_depth = 0` panics `mpsc::channel` (buffer must be > 0)
        // on the first connection, and `max_connections = 0` builds a
        // `Semaphore::new(0)` that silently rejects every client. Reject both up
        // front rather than surfacing them per-connection.
        if let Some(ws) = &self.ws {
            if ws.channel_depth == 0 {
                return Err(DaemonError::ConfigInvalid(
                    "[ws].channel_depth must be greater than 0".to_string(),
                ));
            }
            if ws.max_connections == 0 {
                return Err(DaemonError::ConfigInvalid(
                    "[ws].max_connections must be greater than 0".to_string(),
                ));
            }
        }
        Ok(())
    }

    /// Refuse a session cap under both its keys, or of 0, which refuses every
    /// client.
    fn validate_max_clients(&self) -> Result<()> {
        let table = match (self.server.max_clients, self.iceoryx2.max_clients) {
            (Some(_), Some(_)) => {
                return Err(DaemonError::ConfigInvalid(
                    "[server].max_clients and [iceoryx2].max_clients are both set; keep the \
                     first, since the second is its old key"
                        .to_string(),
                ));
            }
            (Some(0), None) => "server",
            (None, Some(0)) => "iceoryx2",
            _ => return Ok(()),
        };
        Err(DaemonError::ConfigInvalid(format!(
            "[{table}].max_clients must be greater than 0"
        )))
    }

    /// Serialize to pretty TOML.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigSerialize`] if serialization fails.
    pub fn to_toml(&self) -> Result<String> {
        Ok(toml::to_string_pretty(self)?)
    }

    /// Validate, serialize, and atomically write this config to `path`.
    /// Nothing is written when validation or serialization fails.
    ///
    /// # Errors
    ///
    /// [`DaemonError::ConfigInvalid`] on validation failure or when the
    /// config would be more than [`load`](Self::load) reads back,
    /// [`DaemonError::ConfigSerialize`] on serialization failure, or an I/O
    /// error from the atomic write.
    pub(crate) fn save(&self, path: &Path, turn: crate::config_hub::WriteTurn) -> Result<()> {
        self.validate()?;
        let text = self.to_toml()?;
        if u64::try_from(text.len()).map_or(true, |len| len > MAX_CONFIG_LEN) {
            return Err(DaemonError::ConfigInvalid(format!(
                "the config would be {} bytes, more than the {MAX_CONFIG_LEN} the daemon reads back",
                text.len()
            )));
        }
        crate::paths::atomic_write(path, &text, turn)?;
        Ok(())
    }

    /// [`save`](Self::save) for a test seeding a config file with no hub
    /// running.
    #[cfg(test)]
    pub(crate) fn seed(&self, path: &Path) -> Result<()> {
        self.save(path, crate::config_hub::WriteTurn::for_test())
    }

    /// The ids of the configured providers that take a brokerage's key, in
    /// the order of the provider entry list (`provider_entries::entries`).
    #[must_use]
    pub fn keyed_providers(&self) -> Vec<ProviderId> {
        entries(&self.provider)
            .iter()
            .filter(|e| e.enabled(&self.provider) && e.brokerage().is_some())
            .map(|e| e.id())
            .collect()
    }

    /// The ids of the providers whose section is present, in the order of the
    /// provider entry list (`provider_entries::entries`).
    #[must_use]
    pub fn provider_ids(&self) -> Vec<ProviderId> {
        entries(&self.provider)
            .iter()
            .filter(|e| e.enabled(&self.provider))
            .map(|e| e.id())
            .collect()
    }

    /// Build the full daemon runtime: construct every compiled-in provider
    /// (parked unless enabled, each wired to its credential source from
    /// `sources`, keyed by provider id — a missing entry falls back to the
    /// legacy env source), open the cache + tap log, assemble the
    /// [`Datamancer`], and retain the tap-log `Arc` so the shutdown path can
    /// flush it (the builder takes ownership, so the handle must be cloned
    /// out here).
    ///
    /// # Errors
    ///
    /// Propagates storage-open and builder errors as [`DaemonError`].
    pub async fn build_runtime(
        self,
        sources: &HashMap<ProviderId, CredentialsSource<AlpacaCredentials>>,
        seeds: ProviderSeeds,
    ) -> Result<BuiltRuntime> {
        let mut builder = Datamancer::builder()
            .resume_buffer_events(self.session.resume_buffer_events)
            .max_client_backfill(Duration::from_secs(
                u64::from(self.session.max_backfill_days) * 86_400,
            ))
            .max_concurrent_client_backfills(
                std::num::NonZeroUsize::new(self.server.max_concurrent_backfills).ok_or_else(
                    || {
                        DaemonError::ConfigInvalid(
                            "[server].max_concurrent_backfills must be at least 1".to_string(),
                        )
                    },
                )?,
            )
            .adjustment(self.session.adjustment);

        // Cycle 3: every compiled-in provider is constructed and registered,
        // parked unless its settings watch carries a value. Presence of a
        // `[provider.*]` section is enablement, applied through the watch —
        // not through conditional construction.
        for seed in seeds {
            let credentials = sources.get(&seed.id()).cloned().unwrap_or_default();
            builder = builder.provider(seed.build(credentials));
        }

        if let Some(cache_cfg) = &self.cache {
            let cache = TursoCache::open(storage_to_cache_config(cache_cfg)?).await?;
            builder = builder.historical_cache(Box::new(cache));
        }
        let mut tap_log: Option<std::sync::Arc<dyn datamancer::TapLog>> = None;
        if let Some(tap_cfg) = &self.tap_log {
            let tap = TursoTapLog::open(storage_to_tap_config(tap_cfg)?).await?;
            let tap: std::sync::Arc<dyn datamancer::TapLog> = std::sync::Arc::new(tap);
            builder = builder.tap_log_arc(tap.clone());
            tap_log = Some(tap);
        }

        Ok(BuiltRuntime {
            datamancer: builder.build()?,
            tap_log,
        })
    }
}

/// The assembled daemon runtime: the [`Datamancer`] plus the retained tap-log
/// handle (for the shutdown flush).
pub struct BuiltRuntime {
    pub datamancer: Datamancer,
    pub tap_log: Option<std::sync::Arc<dyn datamancer::TapLog>>,
}

/// Resolve the on-disk path for an `embedded` backend: the explicit `path`,
/// or the platform-native data dir joined with `file_name` when omitted. The
/// path names a database file (the embedded engine creates parent
/// directories and the file itself if absent), so the default path behaves
/// exactly like an explicit one — no scaffolding here.
///
/// The only remaining failure is a headless host with no derivable home
/// directory; there the operator must set `path` explicitly.
fn embedded_path(cfg: &StorageConfig, section: &str, file_name: &str) -> Result<PathBuf> {
    if let Some(path) = &cfg.path {
        return Ok(path.clone());
    }
    let dir = crate::paths::default_data_dir().ok_or_else(|| {
        DaemonError::ConfigInvalid(format!(
            "[{section}] embedded needs a `path`: no home directory to derive a default"
        ))
    })?;
    Ok(dir.join(file_name))
}

/// The one place the cache's config section name and default file name live —
/// shared by `validate`'s collision check and the backend conversion.
fn cache_db_path(cfg: &StorageConfig) -> Result<PathBuf> {
    embedded_path(cfg, "cache", "cache.db")
}

/// Tap-log counterpart of [`cache_db_path`].
fn tap_db_path(cfg: &StorageConfig) -> Result<PathBuf> {
    embedded_path(cfg, "tap_log", "taplog.db")
}

/// Lexical `.`/`..` normalization so differently spelled paths to the same
/// file (`./x.db` vs `x.db`, `a/../a/x.db` vs `a/x.db`) don't slip past the
/// collision check. Purely lexical — `..` through a symlink resolves wrong,
/// and `canonicalize` is not an option before the files exist — so this is
/// best-effort; the schema-version bands are the backstop, refusing a file
/// opened as the wrong store type before any DDL runs.
fn lexically_normalize(path: &Path) -> PathBuf {
    use std::path::Component;
    let mut out = PathBuf::new();
    for comp in path.components() {
        match comp {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn storage_to_cache_config(cfg: &StorageConfig) -> Result<TursoCacheConfig> {
    match cfg.backend {
        StorageBackend::Memory => Ok(TursoCacheConfig::Memory),
        StorageBackend::Embedded => Ok(TursoCacheConfig::embedded(cache_db_path(cfg)?)),
    }
}

fn storage_to_tap_config(cfg: &StorageConfig) -> Result<TursoTapLogConfig> {
    match cfg.backend {
        StorageBackend::Memory => Ok(TursoTapLogConfig::Memory),
        StorageBackend::Embedded => Ok(TursoTapLogConfig::embedded(tap_db_path(cfg)?)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datamancer::providers::{alpaca, alpaca_crypto};
    use datamancer::{BarInterval, EventKind};

    const MINIMAL: &str = r#"
[provider.alpaca]
account_type = "paper"
"#;

    fn validated(text: &str) -> Result<()> {
        Config::parse(text).and_then(|c| c.validate())
    }

    fn is_invalid(text: &str) -> bool {
        matches!(validated(text), Err(DaemonError::ConfigInvalid(_)))
    }

    /// An enabled web UI and WS surface on one port are invalid, whatever
    /// their addresses; port 0 (any free port) is not shared.
    #[cfg(all(feature = "web-ui", feature = "ws"))]
    #[test]
    fn a_web_ui_and_ws_on_one_port_are_invalid() {
        let both = |web: u16, ws: u16| {
            format!(
                "[provider]\n[web_ui]\nenabled = true\nport = {web}\n\
                 [ws]\nenabled = true\nport = {ws}\n"
            )
        };
        assert!(is_invalid(&both(9100, 9100)));
        assert!(!is_invalid(&both(9100, 9101)));
        assert!(!is_invalid(&both(0, 0)));
        let ws_off = "[provider]\n[web_ui]\nenabled = true\nport = 9100\n\
                      [ws]\nenabled = false\nport = 9100\n";
        assert!(!is_invalid(ws_off));
    }

    #[cfg(feature = "web-ui")]
    #[test]
    fn a_web_bind_the_daemon_cannot_serve_on_is_invalid() {
        for bind in ["localhost", "0.0.0.0"] {
            let text = format!("[provider]\n[web_ui]\nenabled = true\nbind = \"{bind}\"\n");
            assert!(is_invalid(&text), "{bind}");
        }
        validated("[provider]\n[web_ui]\nenabled = false\nbind = \"localhost\"\n")
            .expect("a disabled web UI binds nothing");
    }

    #[cfg(feature = "ws")]
    #[test]
    fn a_ws_bind_that_is_not_an_address_is_invalid() {
        assert!(is_invalid(
            "[provider]\n[ws]\nenabled = true\nbind = \"localhost\"\n"
        ));
    }

    /// A bracketed bind is read as a socket address is, so an IPv6 bind keeps
    /// its scope id, and only IPv6 is bracketed.
    #[cfg(all(feature = "web-ui", feature = "ws"))]
    #[test]
    fn a_bracketed_bind_is_read_as_a_socket_address() {
        let text = "[provider]\n[ws]\nenabled = true\nbind = \"[fe80::1%1]\"\nport = 9001\n";
        let scoped: std::net::SocketAddr = "[fe80::1%1]:9001".parse().expect("scoped");
        let address = Config::parse(text).unwrap().ws.unwrap().address();
        assert_eq!(address.expect("a scoped bind"), scoped);
        assert!(is_invalid(
            "[provider]\n[web_ui]\nenabled = true\nbind = \"[127.0.0.1]\"\n"
        ));
    }

    /// A bind is an IP address, IPv6 as plainly as IPv4: `::1`, or `[::1]`
    /// as it is written beside a port.
    #[cfg(all(feature = "web-ui", feature = "ws"))]
    #[test]
    fn an_ipv6_bind_is_an_address() {
        for bind in ["::1", "[::1]"] {
            for section in ["web_ui", "ws"] {
                validated(&format!(
                    "[provider]\n[{section}]\nenabled = true\nbind = \"{bind}\"\n"
                ))
                .unwrap_or_else(|e| panic!("{section} bind {bind}: {e:?}"));
            }
        }
    }

    /// A control socket path too long for a Unix socket address is invalid:
    /// boot could not bind it.
    #[cfg(unix)]
    #[test]
    fn a_control_socket_path_too_long_to_bind_is_invalid() {
        let long = format!("/tmp/{}.sock", "s".repeat(150));
        assert!(is_invalid(&format!(
            "[provider]\n[server]\nadmin_socket = {long:?}\n"
        )));
    }

    /// A control socket path that fits a socket address but leaves no room
    /// for the longer private path boot binds at first is invalid: boot
    /// could not bind it.
    #[cfg(unix)]
    #[test]
    fn a_control_socket_path_too_long_for_its_private_bind_path_is_invalid() {
        let path_of = |len: usize| format!("/tmp/{}", "s".repeat(len - "/tmp/".len()));
        let longest = (6..1024)
            .take_while(|&len| std::os::unix::net::SocketAddr::from_pathname(path_of(len)).is_ok())
            .last()
            .expect("a short path fits a socket address");
        let config = |path: String| format!("[provider]\n[server]\nadmin_socket = {path:?}\n");
        assert!(is_invalid(&config(path_of(longest - 7))));
        // `.<name>.bind/s` is 8 bytes longer, so 8 bytes under still binds.
        assert!(!is_invalid(&config(path_of(longest - 8))));
    }

    /// An empty control socket path is refused. macOS cannot bind it, and
    /// Linux binds it to an unnamed socket that no client can find.
    #[cfg(unix)]
    #[test]
    fn an_empty_control_socket_path_is_invalid() {
        assert!(is_invalid("[provider]\n[server]\nadmin_socket = \"\"\n"));
    }

    #[cfg(not(windows))]
    #[test]
    fn an_empty_service_prefix_is_invalid() {
        assert!(is_invalid("[provider]\n[server]\nservice_prefix = \"\"\n"));
    }

    /// A prefix `validate` accepts fits every boot's id, whatever its pid
    /// and clock, not only the id of the process that checked it.
    #[cfg(not(windows))]
    #[test]
    fn a_valid_service_prefix_fits_every_boot_id() {
        let fits = |n: usize| {
            !is_invalid(&format!(
                "[provider]\n[server]\nservice_prefix = \"{}\"\n",
                "a".repeat(n)
            ))
        };
        let longest = (1..400)
            .take_while(|&n| fits(n))
            .last()
            .expect("a prefix fits");
        let widest =
            datamancer::transport::ServicePrefix::new(&"a".repeat(longest)).and_then(|prefix| {
                let latest = std::time::UNIX_EPOCH + std::time::Duration::from_nanos(u64::MAX);
                prefix.boot_scoped(latest, u32::MAX)
            });
        assert!(widest.is_ok(), "{longest} chars: {widest:?}");
    }

    #[test]
    fn the_shipped_example_config_loads() {
        let text = include_str!("../../../datamancerd.toml");
        Config::parse(text).expect("the repo's example datamancerd.toml must load");
    }

    #[test]
    fn config_parses_minimal_toml() {
        let config = Config::parse(MINIMAL).expect("parse");
        config.validate().expect("validate");
        assert!(config.provider.alpaca.is_some());
        assert!(config.provider.alpaca_crypto.is_none());
        // Defaults apply.
        assert_eq!(config.session.resume_buffer_events, 65_536);
        assert_eq!(config.server.service_prefix, "datamancerd");
        assert_eq!(config.server.shutdown_timeout_secs, 30);
        assert_eq!(config.diagnostics.publish_interval_ms, 1000);
    }

    #[test]
    fn ws_config_parses_with_defaults() {
        let cfg = Config::parse(
            "[provider.alpaca]\naccount_type = \"paper\"\n\n[ws]\nenabled = true\nport = 9001\n",
        )
        .expect("parse");
        let ws = cfg.ws.expect("ws present");
        assert!(ws.enabled);
        assert_eq!(ws.bind, "127.0.0.1");
        assert_eq!(ws.port, 9001);
        assert_eq!(ws.auth_token, None);
        assert_eq!(ws.channel_depth, 1024);
        assert_eq!(ws.max_connections, 32);
        assert_eq!(ws.keepalive_secs, None);
    }

    /// The position `Config::parse` gives for invalid `text`, checked to be
    /// the one toml's own message names.
    fn parse_error_position(text: &str) -> Position {
        let Err(DaemonError::ConfigParse { position, .. }) = Config::parse(text) else {
            panic!("expected a parse error for {text:?}");
        };
        let toml_says = toml::from_str::<Config>(text)
            .expect_err("not valid TOML")
            .to_string();
        let position = position.expect("a position");
        assert!(
            toml_says.contains(&format!("at {position}\n")),
            "{text:?}: ours {position}, toml says {toml_says:?}"
        );
        position
    }

    #[test]
    fn parse_error_position_is_the_one_toml_names() {
        for text in [
            "x = ",
            "[ws]\nenabled = tru\n",
            "[ws]\r\nenabled = 1x\r\n",
            "# caf\u{e9} \u{1F600}\n[ws]\nauth_token = \u{e9}\n",
            "[server]\nx = [1,\n\n\n",
            "a = \"\u{e9}\u{e9}",
            "[ws]\n[ws]\n",
            "\n\n\n= 1\n",
        ] {
            parse_error_position(text);
        }
    }

    /// What `Config::parse` says invalid `text` is.
    fn parse_fault(text: &str) -> ParseFault {
        let Err(DaemonError::ConfigParse { fault, .. }) = Config::parse(text) else {
            panic!("expected a parse error for {text:?}");
        };
        fault
    }

    #[test]
    fn a_parse_error_says_whether_the_file_is_toml() {
        for text in ["x = ", "[ws]\nenabled = tru\n", "[ws]\n[ws]\n"] {
            assert_eq!(parse_fault(text), ParseFault::Syntax, "{text:?}");
            let shown = Config::parse(text).expect_err("not TOML").to_string();
            assert!(shown.contains("is not valid TOML"), "{shown}");
        }
        for text in [
            "[ws]\nenabled = 1\n",
            "[ws]\nno_such_key = true\n",
            "[ws]\nauth_token = 5\n",
            "[cache]\n",
        ] {
            assert_eq!(parse_fault(text), ParseFault::Schema, "{text:?}");
            let shown = Config::parse(text).expect_err("not a config").to_string();
            assert!(shown.contains("is TOML but not a daemon config"), "{shown}");
        }
    }

    #[test]
    fn a_missing_key_is_named_among_the_causes() {
        let shown = Config::parse("[cache]\n")
            .expect_err("no backend")
            .to_string();
        assert!(shown.contains("missing"), "{shown}");
    }

    #[test]
    fn parse_error_holds_no_text_of_the_file() {
        let text = "[ws]\nenabled = true\nauth_token = \"super-secret-token\" x\n";
        let e = Config::parse(text).expect_err("not valid TOML");
        for shown in [e.to_string(), format!("{e:?}")] {
            assert!(!shown.contains("super-secret-token"), "leaked: {shown}");
            assert!(shown.contains('3'), "no line: {shown}");
        }
    }

    #[test]
    fn parse_error_at_eof_names_the_line_toml_names() {
        for text in [
            "[ws]\nauth_token = \"\"\"abc\n",
            "[server]\nx = [1,\n",
            "[ws]\nauth_token = \"\"\"abc\r\n",
        ] {
            assert_eq!(parse_error_position(text).line, 2, "{text:?}");
        }
    }

    #[test]
    fn parse_error_at_eof_after_a_multibyte_char_names_its_line() {
        for text in [
            "[ws]\nauth_token = \"\"\"abc\u{e9}",
            "[server]\nx = [1, # caf\u{e9}",
            "[ws]\nauth_token = \"\u{1F600}",
        ] {
            assert_eq!(parse_error_position(text).line, 2, "{text:?}");
        }
    }

    #[test]
    fn redacted_config_masks_a_present_token_only() {
        let with = Config::parse(
            "[provider]\n\n[ws]\nenabled = true\nauth_token = \"super-secret-token\"\n",
        )
        .expect("parse");
        let value = serde_json::to_value(with.redacted()).expect("serialize");
        assert_eq!(value["ws"]["auth_token"], REDACTED_SECRET, "{value}");

        // An absent token stays absent (no spurious placeholder).
        let without = Config::parse("[provider]\n\n[ws]\nenabled = true\n").expect("parse");
        let value = serde_json::to_value(without.redacted()).expect("serialize");
        assert!(value["ws"].get("auth_token").is_none(), "{value}");
    }

    #[test]
    fn auth_token_is_held_as_a_secret_and_saved_in_full() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let config = Config::parse(
            "[provider]\n\n[ws]\nenabled = true\nauth_token = \"super-secret-token\"\n",
        )
        .expect("parse");
        assert_eq!(
            config.ws.as_ref().and_then(|ws| ws.auth_token.clone()),
            Some(datamancer_provider::Secret::new(
                "super-secret-token".to_owned()
            ))
        );
        config.seed(&path).expect("save");
        let text = std::fs::read_to_string(&path).expect("read");
        assert!(
            text.contains("auth_token = \"super-secret-token\""),
            "{text}"
        );
        assert_eq!(Config::parse(&text).expect("reparse"), config);
    }

    #[test]
    fn ws_config_debug_redacts_auth_token() {
        let cfg = Config::parse(
            "[provider.alpaca]\naccount_type = \"paper\"\n\n[ws]\nenabled = true\nauth_token = \"super-secret-token\"\n",
        )
        .expect("parse");
        // Debug on both the inner struct and the whole Config must not leak it.
        let ws_dbg = format!("{:?}", cfg.ws.as_ref().expect("ws present"));
        assert!(!ws_dbg.contains("super-secret-token"), "{ws_dbg}");
        assert!(ws_dbg.contains("<redacted>"), "{ws_dbg}");
        let cfg_dbg = format!("{cfg:?}");
        assert!(!cfg_dbg.contains("super-secret-token"), "{cfg_dbg}");
    }

    #[test]
    fn ws_config_absent_is_none() {
        let cfg = Config::parse("[provider.alpaca]\naccount_type = \"paper\"\n").expect("parse");
        assert!(cfg.ws.is_none());
    }

    #[test]
    fn ws_config_rejects_unknown_field() {
        let err = Config::parse(
            "[provider.alpaca]\naccount_type = \"paper\"\n\n[ws]\nenabled = true\nport = 9001\nbogus = 1\n",
        );
        assert!(err.is_err(), "unknown [ws] field must be rejected");
    }

    #[test]
    fn admin_socket_default_is_datamancer_convention() {
        assert_eq!(
            super::default_admin_socket(),
            datamancer_client::default_control_socket()
                .expect("home/runtime dir exists in test env"),
        );
    }

    #[test]
    fn embedded_path_uses_explicit_when_present() {
        let cfg = StorageConfig {
            backend: StorageBackend::Embedded,
            path: Some(PathBuf::from("/tmp/explicit-cache")),
        };
        let path = embedded_path(&cfg, "cache", "cache.db").expect("explicit path");
        assert_eq!(path, PathBuf::from("/tmp/explicit-cache"));
    }

    #[test]
    fn embedded_path_defaults_to_platform_data_dir() {
        let cfg = StorageConfig {
            backend: StorageBackend::Embedded,
            path: None,
        };
        // Home dir exists in the test env, so a default is derivable.
        let cache = embedded_path(&cfg, "cache", "cache.db").expect("default cache path");
        let tap = embedded_path(&cfg, "tap_log", "taplog.db").expect("default tap path");
        let data_dir = crate::paths::default_data_dir().expect("data dir");
        assert_eq!(cache, data_dir.join("cache.db"));
        assert_eq!(tap, data_dir.join("taplog.db"));
        // The two backends never share a file.
        assert_ne!(cache, tap);
    }

    #[test]
    fn embedded_config_omitting_path_builds_default() {
        // A `[cache]`/`[tap_log]` with no `path` must resolve, not error —
        // enabling caching should never make the server impossible to start.
        let cfg = StorageConfig {
            backend: StorageBackend::Embedded,
            path: None,
        };
        storage_to_cache_config(&cfg).expect("cache config resolves without explicit path");
        storage_to_tap_config(&cfg).expect("tap config resolves without explicit path");
    }

    /// The page's JS `KINDS` constant (`crates/datamancerd/src/web/settings.rs`)
    /// lists core's kind text; a startup session reads exactly that text.
    #[test]
    fn a_startup_session_kind_reads_core_text() {
        let text = r#"
[[startup_session]]
provider = "alpaca"
symbol = "AAPL"
kind = "bar5m"
"#;
        let config = Config::parse(text).expect("parse");
        assert_eq!(
            config.startup_session[0].kind,
            EventKind::Bar(BarInterval::FiveMinute)
        );
        #[cfg(feature = "web-ui")]
        for kind in EventKind::enumerate() {
            let text = kind.to_string();
            assert!(
                crate::web::settings::JS.contains(&format!("'{text}'")),
                "{text} is not offered by the settings page"
            );
        }
    }

    #[test]
    fn alpaca_history_feed_parses_and_is_omitted_when_unset() {
        let explicit =
            Config::parse("[provider.alpaca]\naccount_type = \"paper\"\nhistory_feed = \"sip\"\n")
                .expect("parse");
        let section = explicit.provider.alpaca.as_ref().expect("alpaca section");
        assert_eq!(section.history_feed, Some(HistoryFeedCfg::Sip));
        assert_eq!(
            AlpacaHistoryFeed::from(HistoryFeedCfg::Sip),
            AlpacaHistoryFeed::Sip
        );
        for (text, expected) in [("iex", HistoryFeedCfg::Iex), ("sip", HistoryFeedCfg::Sip)] {
            let cfg = Config::parse(&format!("[provider.alpaca]\nhistory_feed = \"{text}\"\n"))
                .expect("parse");
            assert_eq!(cfg.provider.alpaca.unwrap().history_feed, Some(expected));
            assert_eq!(
                AlpacaHistoryFeed::from(expected),
                match expected {
                    HistoryFeedCfg::Iex => AlpacaHistoryFeed::Iex,
                    HistoryFeedCfg::Sip => AlpacaHistoryFeed::Sip,
                }
            );
        }
        // Unset stays unset — and stays out of the serialized file, so a
        // config written back by the daemon does not pin today's default.
        let implicit =
            Config::parse("[provider.alpaca]\naccount_type = \"paper\"\n").expect("parse");
        assert_eq!(
            implicit.provider.alpaca.as_ref().unwrap().history_feed,
            None
        );
        let rendered = toml::to_string(&implicit).expect("serialize");
        assert!(!rendered.contains("history_feed"), "{rendered}");
        let rendered = toml::to_string(&explicit).expect("serialize");
        assert!(rendered.contains("history_feed = \"sip\""), "{rendered}");
        // Feeds the history endpoints refuse are rejected at parse time, like
        // any unknown value: `delayed_sip` is stream/snapshot only.
        for bad in ["delayed_sip", "otc"] {
            assert!(
                Config::parse(&format!("[provider.alpaca]\nhistory_feed = \"{bad}\"\n")).is_err(),
                "{bad} must be rejected"
            );
        }
    }

    #[test]
    fn config_with_no_providers_is_valid() {
        // Cycle 3: compiled-in providers start disabled; an empty [provider]
        // block (or none at all) is a valid boot state — the app enables
        // providers at runtime via configure-provider.
        let config = Config::parse("[provider]\n").expect("parse");
        config.validate().expect("zero providers must validate");
        let config = Config::parse("").expect("parse empty");
        config.validate().expect("empty config must validate");
    }

    #[cfg(feature = "scripted-provider")]
    #[test]
    fn live_interval_ms_zero_is_refused() {
        let config = Config::parse("[provider.scripted]\nlive_interval_ms = 0\n").expect("parse");
        match config.validate() {
            Err(DaemonError::ConfigInvalid(msg)) => {
                assert!(msg.contains("live_interval_ms"), "{msg}");
            }
            other => panic!("expected ConfigInvalid for zero live_interval_ms, got {other:?}"),
        }
        Config::parse("[provider.scripted]\nlive_interval_ms = 1\n")
            .expect("parse")
            .validate()
            .expect("a positive interval validates");
    }

    #[test]
    fn zero_publish_interval_is_rejected() {
        // `publish_interval_ms = 0` would panic `tokio::time::interval`, so
        // validation must reject it rather than let a runtime task crash.
        let config = Config::parse("[diagnostics]\npublish_interval_ms = 0\n").expect("parse");
        match config.validate() {
            Err(DaemonError::ConfigInvalid(msg)) => {
                assert!(msg.contains("publish_interval_ms"), "{msg}");
            }
            other => panic!("expected ConfigInvalid for zero interval, got {other:?}"),
        }
        // A positive interval (and the default) validate fine.
        Config::parse("[diagnostics]\npublish_interval_ms = 1\n")
            .expect("parse")
            .validate()
            .expect("positive interval validates");
    }

    #[test]
    fn a_shutdown_timeout_under_one_second_is_rejected() {
        let config = Config::parse("[server]\nshutdown_timeout_secs = 0\n").expect("parse");
        match config.validate() {
            Err(DaemonError::ConfigInvalid(msg)) => {
                assert!(msg.contains("shutdown_timeout_secs"), "{msg}");
            }
            other => panic!("expected ConfigInvalid for a zero shutdown timeout, got {other:?}"),
        }
        Config::parse("[server]\nshutdown_timeout_secs = 1\n")
            .expect("parse")
            .validate()
            .expect("one second validates");
    }

    /// No upper limit: the exit deadline is computed without overflow, so
    /// the largest value is as safe as any other.
    #[test]
    fn the_largest_shutdown_timeout_validates() {
        Config::parse(&format!("[server]\nshutdown_timeout_secs = {}\n", i64::MAX))
            .expect("parse")
            .validate()
            .expect("the largest timeout validates");
    }

    #[test]
    fn zero_ws_channel_depth_is_rejected() {
        // `channel_depth = 0` would panic `mpsc::channel` on the first WS
        // connection; validation must reject it up front.
        let config = Config::parse("[ws]\nchannel_depth = 0\n").expect("parse");
        match config.validate() {
            Err(DaemonError::ConfigInvalid(msg)) => {
                assert!(msg.contains("channel_depth"), "{msg}");
            }
            other => panic!("expected ConfigInvalid for zero channel_depth, got {other:?}"),
        }
        // A positive depth (and the default) validate fine.
        Config::parse("[ws]\nchannel_depth = 1\n")
            .expect("parse")
            .validate()
            .expect("positive channel_depth validates");
    }

    #[test]
    fn zero_ws_max_connections_is_rejected() {
        // `max_connections = 0` builds a `Semaphore::new(0)` that silently
        // rejects every client; validation must reject it up front.
        let config = Config::parse("[ws]\nmax_connections = 0\n").expect("parse");
        match config.validate() {
            Err(DaemonError::ConfigInvalid(msg)) => {
                assert!(msg.contains("max_connections"), "{msg}");
            }
            other => panic!("expected ConfigInvalid for zero max_connections, got {other:?}"),
        }
        Config::parse("[ws]\nmax_connections = 1\n")
            .expect("parse")
            .validate()
            .expect("positive max_connections validates");
    }

    #[test]
    fn rfc3339_absurd_year_does_not_overflow() {
        // A parseable 10-digit year overflows i64 epoch nanoseconds; checked
        // arithmetic must reject it (`None`) rather than wrap to a bogus instant.
        assert!(parse_rfc3339_nanos("9999999999-01-01T00:00:00Z").is_none());
        // A normal timestamp still parses.
        assert!(parse_rfc3339_nanos("2026-07-22T00:00:00Z").is_some());
    }

    #[test]
    fn compiled_provider_ids_lists_both_alpaca_providers() {
        let ids = compiled_provider_ids();
        assert!(ids.contains(&alpaca::PROVIDER_ID));
        assert!(ids.contains(&alpaca_crypto::PROVIDER_ID));
    }

    #[test]
    fn config_rejects_cache_and_tap_log_sharing_one_embedded_path() {
        let text = r#"
[provider.alpaca_crypto]
account_type = "paper"
venue = "us"

[cache]
backend = "embedded"
path = "./same.db"

[tap_log]
backend = "embedded"
path = "./same.db"
"#;
        let config = Config::parse(text).expect("parse");
        let err = config.validate().expect_err("must reject");
        match err {
            DaemonError::ConfigInvalid(m) => {
                assert!(m.contains("same"), "{m}");
                assert!(m.contains("distinct"), "{m}");
            }
            other => panic!("wrong error: {other:?}"),
        }
    }

    #[test]
    fn config_rejects_cache_session_without_cache() {
        let text = r#"
[provider.alpaca_crypto]
account_type = "paper"
venue = "us"

[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"
scope = "live"
persistence = "cached"
"#;
        let config = Config::parse(text).expect("parse");
        let err = config.validate().expect_err("must reject");
        match err {
            DaemonError::ConfigInvalid(m) => assert!(m.contains("cache"), "{m}"),
            other => panic!("wrong error: {other:?}"),
        }
    }

    #[test]
    fn config_rejects_taplog_session_without_taplog() {
        let text = r#"
[provider.alpaca_crypto]
account_type = "paper"

[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"
persistence = "tap_only"
"#;
        let config = Config::parse(text).expect("parse");
        let err = config.validate().expect_err("must reject");
        match err {
            DaemonError::ConfigInvalid(m) => assert!(m.contains("tap log"), "{m}"),
            other => panic!("wrong error: {other:?}"),
        }
    }

    #[test]
    fn config_validation_does_not_read_the_clock_for_a_backfill_start() {
        let text = r#"
[provider.alpaca_crypto]
account_type = "paper"

[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"
scope = "live_backfill"
backfill_from = "2200-01-01T00:00:00Z"
"#;
        let config = Config::parse(text).expect("parse");
        config
            .validate()
            .expect("the anchor's open checks the start");
    }

    #[test]
    fn max_concurrent_backfills_past_the_semaphore_limit_is_refused() {
        let mut config = Config::parse("").expect("parse");
        config.server.max_concurrent_backfills = tokio::sync::Semaphore::MAX_PERMITS;
        assert!(config.validate().is_ok());
        config.server.max_concurrent_backfills = tokio::sync::Semaphore::MAX_PERMITS + 1;
        match config.validate() {
            Err(DaemonError::ConfigInvalid(msg)) => {
                assert!(msg.contains("max_concurrent_backfills"), "{msg}");
            }
            other => panic!("expected ConfigInvalid, got {other:?}"),
        }
    }

    #[test]
    fn max_concurrent_backfills_defaults_to_two_and_refuses_zero() {
        let mut config = Config::parse("").expect("parse");
        assert_eq!(config.server.max_concurrent_backfills, 2);
        config.server.max_concurrent_backfills = 0;
        match config.validate() {
            Err(DaemonError::ConfigInvalid(msg)) => {
                assert!(msg.contains("max_concurrent_backfills"), "{msg}");
            }
            other => {
                panic!("expected ConfigInvalid for zero max_concurrent_backfills, got {other:?}")
            }
        }
    }

    #[test]
    fn max_backfill_days_defaults_to_a_week_and_refuses_zero() {
        let mut config = Config::parse("").expect("parse");
        assert_eq!(config.session.max_backfill_days, 7);
        config.session.max_backfill_days = 0;
        assert!(config.validate().is_err());
    }

    #[test]
    fn config_rejects_a_startup_session_naming_an_unknown_provider() {
        let text = r#"
[[startup_session]]
provider = "nosuch"
symbol = "BTC/USD"
kind = "trade"
"#;
        let config = Config::parse(text).expect("parse");
        match config.validate().expect_err("must reject") {
            DaemonError::ConfigInvalid(m) => assert!(m.contains("nosuch"), "{m}"),
            other => panic!("wrong error: {other:?}"),
        }
    }

    #[test]
    fn the_session_adjustment_reads_core_text() {
        let config = Config::parse("[session]\nadjustment = \"spinoff\"\n").expect("parse");
        assert_eq!(config.session.adjustment, Adjustment::SpinOff);
        let old_spelling = "[session]\nadjustment = \"spin_off\"\n";
        assert_eq!(parse_fault(old_spelling), ParseFault::Schema);
        assert_eq!(parse_error_position(old_spelling).line, 2);
    }

    #[test]
    fn a_startup_session_with_asset_class_fails_to_load() {
        let text = r#"
[[startup_session]]
provider = "alpaca-crypto"
asset_class = "crypto"
symbol = "BTC/USD"
kind = "trade"
"#;
        // asset_class is no longer a startup_session key.
        assert_eq!(parse_fault(text), ParseFault::Schema);
        assert_eq!(parse_error_position(text).line, 2);
    }

    #[test]
    fn config_refuses_a_startup_session_with_a_malformed_symbol() {
        for symbol in ["", " BTC/USD", "BTC/USD "] {
            let text = format!(
                "[[startup_session]]\nprovider = \"alpaca-crypto\"\nsymbol = {symbol:?}\nkind = \"trade\"\n"
            );
            assert_eq!(parse_fault(&text), ParseFault::Schema, "{symbol:?}");
            parse_error_position(&text);
        }
    }

    #[test]
    fn a_startup_session_holds_its_instrument() {
        let text = "[[startup_session]]\nprovider = \"alpaca-crypto\"\nsymbol = \"BTC/USD\"\nkind = \"trade\"\n";
        let config = Config::parse(text).unwrap();
        assert_eq!(
            config.startup_session[0].instrument,
            Instrument::from_static(
                datamancer::ProviderId::from_static("alpaca-crypto"),
                "BTC/USD"
            )
        );
    }

    #[test]
    fn startup_session_errors_name_the_instrument_by_its_key() {
        let session = |provider: &str, extra: &str| {
            format!(
                "[provider.alpaca_crypto]\naccount_type = \"paper\"\n\n\
                 [[startup_session]]\nprovider = \"{provider}\"\nsymbol = \"BTC/USD\"\n\
                 kind = \"trade\"\n{extra}"
            )
        };
        for (text, key) in [
            (session("nope", ""), "nope:BTC/USD"),
            (
                session("alpaca-crypto", "persistence = \"cached\"\n"),
                "alpaca-crypto:BTC/USD",
            ),
            (
                session("alpaca-crypto", "persistence = \"tap_only\"\n"),
                "alpaca-crypto:BTC/USD",
            ),
            (
                session("alpaca-crypto", "backfill_from = \"yesterday\"\n"),
                "alpaca-crypto:BTC/USD",
            ),
            (
                session(
                    "alpaca-crypto",
                    "scope = \"live\"\nbackfill_from = \"2026-01-01T00:00:00Z\"\n",
                ),
                "alpaca-crypto:BTC/USD",
            ),
        ] {
            let err = Config::parse(&text)
                .expect("parse")
                .validate()
                .expect_err("refused");
            let msg = err.to_string();
            assert!(msg.contains(&format!("startup_session {key}")), "{msg}");
        }
        let err = Config::parse(&session("nope", ""))
            .unwrap()
            .validate()
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("names provider nope, which is not one of alpaca"),
            "{err}"
        );
    }

    #[test]
    fn config_refuses_a_startup_session_with_a_malformed_provider_id() {
        let text = r#"
[[startup_session]]
provider = "alpaca_crypto"
symbol = "BTC/USD"
kind = "trade"
"#;
        assert_eq!(parse_fault(text), ParseFault::Schema);
        assert_eq!(parse_error_position(text).line, 2);
    }

    #[test]
    fn config_rejects_a_backfill_from_under_scope_live() {
        let text = r#"
[provider.alpaca_crypto]
account_type = "paper"

[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"
scope = "live"
backfill_from = "2024-01-01T00:00:00Z"
"#;
        let config = Config::parse(text).expect("parse");
        match config.validate().expect_err("must reject") {
            DaemonError::ConfigInvalid(m) => {
                assert!(
                    m.contains("backfill_from requires scope live_backfill"),
                    "{m}"
                );
            }
            other => panic!("wrong error: {other:?}"),
        }
    }

    #[test]
    fn a_startup_session_can_opt_out_of_the_seed() {
        let session = |seed: &str| {
            let text = format!(
                "[provider.alpaca_crypto]\naccount_type = \"paper\"\n\n\
                 [[startup_session]]\nprovider = \"alpaca-crypto\"\n\
                 symbol = \"BTC/USD\"\nkind = \"trade\"\n{seed}"
            );
            let config = Config::parse(&text).expect("parse");
            config.validate().expect("valid");
            config.startup_session[0].resolve_scope().expect("scope")
        };
        assert_eq!(session("seed = false\n"), LiveScope::unseeded());
        assert_eq!(
            session("scope = \"live\"\nseed = false\n"),
            LiveScope::unseeded()
        );
        assert_eq!(session("seed = true\n"), LiveScope::live());
        assert_eq!(session(""), LiveScope::live());
    }

    #[test]
    fn seed_under_live_backfill_is_refused_in_config() {
        let text = r#"
[provider.alpaca_crypto]
account_type = "paper"

[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"
scope = "live_backfill"
backfill_from = "2024-01-01T00:00:00Z"
seed = false
"#;
        let config = Config::parse(text).expect("parse");
        match config.validate().expect_err("must reject") {
            DaemonError::ConfigInvalid(m) => assert!(m.contains("seed requires scope live"), "{m}"),
            other => panic!("wrong error: {other:?}"),
        }
    }

    #[test]
    fn config_rejects_live_backfill_without_from() {
        let text = r#"
[provider.alpaca_crypto]
account_type = "paper"

[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"
scope = "live_backfill"
"#;
        let config = Config::parse(text).expect("parse");
        let err = config.validate().expect_err("must reject");
        match err {
            DaemonError::ConfigInvalid(m) => assert!(m.contains("backfill_from"), "{m}"),
            other => panic!("wrong error: {other:?}"),
        }
    }

    #[test]
    fn persistence_preset_maps() {
        assert_eq!(
            persistence_options(PersistenceCfg::None),
            PersistenceOptions::none()
        );
        assert_eq!(
            persistence_options(PersistenceCfg::Cached),
            PersistenceOptions::cached()
        );
        assert_eq!(
            persistence_options(PersistenceCfg::CachedWithTap),
            PersistenceOptions::cached().with_tap_log(true)
        );
        assert_eq!(
            persistence_options(PersistenceCfg::ReadOnly),
            PersistenceOptions::read_only()
        );
        assert_eq!(
            persistence_options(PersistenceCfg::Refresh),
            PersistenceOptions::refresh()
        );
        assert_eq!(
            persistence_options(PersistenceCfg::TapOnly),
            PersistenceOptions::none().with_tap_log(true)
        );
    }

    #[test]
    fn startup_session_resolves_scope_and_instrument() {
        let text = r#"
[provider.alpaca_crypto]
account_type = "paper"

[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"
scope = "live_backfill"
backfill_from = "2026-06-01T00:00:00Z"
persistence = "none"
"#;
        let config = Config::parse(text).expect("parse");
        config.validate().expect("validate");
        let s = &config.startup_session[0];
        let inst = s.instrument.clone();
        assert_eq!(inst.symbol(), "BTC/USD");
        assert_eq!(inst.provider().as_str(), "alpaca-crypto");
        // 2026-06-01T00:00:00Z in epoch nanos.
        assert_eq!(
            s.resolve_scope().expect("scope"),
            LiveScope::backfill(Timestamp(1_780_272_000 * 1_000_000_000))
        );
    }

    #[test]
    fn rfc3339_parser_matches_known_epoch() {
        // 1970-01-01T00:00:00Z == 0
        assert_eq!(
            parse_rfc3339_nanos("1970-01-01T00:00:00Z"),
            Some(Timestamp(0))
        );
        // 2000-01-01T00:00:00Z == 946684800 s
        assert_eq!(
            parse_rfc3339_nanos("2000-01-01T00:00:00Z"),
            Some(Timestamp(946_684_800 * 1_000_000_000))
        );
        // fractional seconds
        assert_eq!(
            parse_rfc3339_nanos("1970-01-01T00:00:00.5Z"),
            Some(Timestamp(500_000_000))
        );
        assert_eq!(parse_rfc3339_nanos("not-a-date"), None);
        assert_eq!(parse_rfc3339_nanos("1970-01-01 00:00:00Z"), None);
        // Impossible components are rejected, not silently normalized.
        assert_eq!(parse_rfc3339_nanos("2026-02-31T00:00:00Z"), None); // Feb 31
        assert_eq!(parse_rfc3339_nanos("2026-13-01T00:00:00Z"), None); // month 13
        assert_eq!(parse_rfc3339_nanos("2026-06-01T99:00:00Z"), None); // hour 99
        assert_eq!(parse_rfc3339_nanos("2026-06-01T00:60:00Z"), None); // minute 60
        assert_eq!(parse_rfc3339_nanos("2025-02-29T00:00:00Z"), None); // not a leap year
        assert!(parse_rfc3339_nanos("2024-02-29T00:00:00Z").is_some()); // leap year
    }

    #[test]
    fn unknown_field_is_rejected() {
        let text = r#"
[provider.alpaca]
account_type = "paper"
bogus = true
"#;
        assert!(Config::parse(text).is_err());
    }

    #[test]
    fn save_writes_atomically_and_round_trips() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        let config = Config::parse(FULL).expect("parse");
        config.seed(&path).expect("save");
        let loaded = Config::load(&path).expect("load");
        assert_eq!(config, loaded);
        // No temp droppings left behind.
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, vec![std::ffi::OsString::from("config.toml")]);
    }

    #[test]
    fn save_rejects_invalid_config_and_writes_nothing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        // Cache and tap log sharing one embedded path -> validation failure.
        let text = r#"
[cache]
backend = "embedded"
path = "./same.db"

[tap_log]
backend = "embedded"
path = "./same.db"
"#;
        let config = Config::parse(text).expect("parse");
        let err = config.seed(&path).expect_err("must reject");
        assert!(matches!(err, DaemonError::ConfigInvalid(_)));
        assert!(!path.exists(), "invalid config must not be written");
    }

    /// A placeholder a client echoes is read as kept, and the config read
    /// beside it holds no secret in its place; any other token is a secret.
    #[cfg(feature = "web-ui")]
    #[test]
    fn an_echoed_placeholder_is_kept_never_held_as_a_secret() {
        let read = |token: &str| -> EchoedConfig {
            serde_json::from_value(
                serde_json::json!({"ws": {"enabled": true, "auth_token": token}}),
            )
            .expect("echo")
        };
        let echoed = read(REDACTED_SECRET);
        assert_eq!(echoed.kept, [true]);
        assert_eq!(echoed.config.ws.expect("ws").auth_token, None);
        let sent = read("a-new-token");
        assert_eq!(sent.kept, [false]);
        assert_eq!(
            sent.config
                .ws
                .expect("ws")
                .auth_token
                .map(|t| t.expose().to_owned()),
            Some("a-new-token".to_owned())
        );
    }

    /// Every secret's JSON place is where serde writes its field: a config
    /// holding the secret writes it there, its redacted view shows the
    /// placeholder there, and (with the web UI) an echo of that view reads
    /// it as kept.
    #[test]
    fn every_secret_place_matches_its_field() {
        for secret in SECRETS {
            // Every section a secret lives in is present.
            let mut config =
                Config::parse(&format!("{FULL}\n[ws]\nenabled = true\n")).expect("parse");
            *(secret.slot)(&mut config).expect("section present") =
                Some(Secret::new("a-real-secret".to_owned()));
            let [section, field] = secret.path;
            let written = serde_json::to_value(&config).expect("serialize");
            assert_eq!(
                written[section][field], "a-real-secret",
                "{:?}",
                secret.path
            );
            let shown = serde_json::to_value(config.redacted()).expect("serialize");
            assert_eq!(shown[section][field], REDACTED_SECRET, "{:?}", secret.path);
            #[cfg(feature = "web-ui")]
            {
                let echoed: EchoedConfig = serde_json::from_value(shown).expect("echo");
                assert!(echoed.kept.iter().all(|kept| *kept), "{:?}", secret.path);
            }
        }
    }

    /// A config path holding a FIFO is refused without waiting on a writer,
    /// and a file past the size limit is refused rather than read whole.
    #[cfg(unix)]
    #[test]
    fn load_refuses_a_fifo_and_an_oversized_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let fifo = dir.path().join("fifo.toml");
        let made = std::process::Command::new("mkfifo").arg(&fifo).status();
        assert!(made.expect("mkfifo").success());
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || tx.send(Config::load(&fifo).map(|_| ())).ok());
        let loaded = rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("load waited on the FIFO");
        assert!(
            matches!(loaded, Err(DaemonError::ConfigRead { .. })),
            "{loaded:?}"
        );

        let big = dir.path().join("big.toml");
        let line = "# padding\n";
        let len = usize::try_from(MAX_CONFIG_LEN).expect("fits") / line.len() + 1;
        std::fs::write(&big, line.repeat(len)).expect("write");
        let loaded = Config::load(&big).map(|_| ());
        assert!(
            matches!(&loaded, Err(DaemonError::ConfigRead { source, .. })
                if source.kind() == std::io::ErrorKind::FileTooLarge),
            "{loaded:?}"
        );
    }

    /// A token the WS handshake could never match is refused when the
    /// config is checked: empty, starting or ending in whitespace (a header
    /// drops it), or holding a control character or non-ASCII. Inner spaces
    /// and tabs travel, so a token holding them is kept. The refusal never
    /// quotes the token.
    #[test]
    fn a_token_no_header_can_carry_is_refused() {
        let check = |token: &str| {
            let text = format!(
                "[ws]\nauth_token = {}\n",
                toml::Value::String(token.to_owned())
            );
            Config::parse(&text).expect("parse").validate()
        };
        for bad in [
            "",
            " lead",
            "trail ",
            "\tlead",
            "line\n",
            "nul\0x",
            "caf\u{e9}",
        ] {
            let err = check(bad).expect_err(bad);
            assert!(matches!(err, DaemonError::ConfigInvalid(_)), "{bad:?}");
            if !bad.is_empty() {
                assert!(!err.to_string().contains(bad), "quoted: {err}");
            }
        }
        for good in ["Good-Token_1.~+/=", "two words", "tab\there"] {
            check(good).expect(good);
        }
    }

    const FULL: &str = r#"
[provider.alpaca]
account_type = "paper"

[provider.alpaca_crypto]
account_type = "live"
venue = "us_kraken"

[cache]
backend = "embedded"
path = "/tmp/dmc-cache"

[tap_log]
backend = "memory"

[session]
resume_buffer_events = 1024
adjustment = "split"

[server]
admin_socket = "/tmp/dmc/admin.sock"
service_prefix = "dmc"
shutdown_timeout_secs = 5
max_clients = 8
allow_any_integrity = true

[diagnostics]
publish_interval_ms = 500
cache_catalog_interval_ms = 10000

[iceoryx2]
max_queries = 3

[web_ui]
enabled = true
bind = "127.0.0.1"
port = 8091

[log]
level = "debug"
format = "json"

[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"
scope = "live_backfill"
backfill_from = "2026-06-01T00:00:00Z"
persistence = "cached_with_tap"
always_on = true
"#;

    #[test]
    fn config_round_trips_through_toml() {
        let config = Config::parse(FULL).expect("parse");
        config.validate().expect("validate");
        let text = toml::to_string_pretty(&config).expect("serialize");
        let back = Config::parse(&text).expect("reparse");
        assert_eq!(config, back);
    }

    /// Every section of a full config, `[ws]` and its token and the
    /// `startup_session` array among them, reads back from its own JSON: the
    /// array check refuses only an array where an object belongs.
    #[test]
    fn a_full_config_reads_back_from_its_json() {
        let mut config = Config::parse(FULL).expect("parse");
        config.ws = Some(
            Config::parse("[ws]\nenabled = true\nauth_token = \"t\"\n")
                .expect("parse ws")
                .ws
                .expect("ws"),
        );
        let json = serde_json::to_value(&config).expect("to json");
        let back: Config = from_json_object(&json).expect("read back");
        assert_eq!(back, config);
    }

    #[test]
    fn an_array_where_an_object_belongs_is_refused_by_its_path() {
        let refused = |value: serde_json::Value| {
            from_json_object::<Config>(&value)
                .expect_err("an array where an object belongs")
                .to_string()
        };
        assert!(
            refused(serde_json::json!([])).contains("at ."),
            "whole value"
        );
        assert!(
            refused(serde_json::json!({"provider": {"alpaca": ["live"]}}))
                .contains("at provider.alpaca")
        );
    }

    #[test]
    fn log_section_defaults_and_parses() {
        let config = Config::parse("").expect("empty config is valid");
        assert_eq!(config.log.level, "info");
        assert_eq!(config.log.format, LogFormat::Text);
        let config = Config::parse("[log]\nlevel = \"debug\"\nformat = \"json\"\n").expect("parse");
        assert_eq!(config.log.level, "debug");
        assert_eq!(config.log.format, LogFormat::Json);
    }

    #[test]
    fn minimal_config_round_trips_without_none_fields() {
        // `None` options must be skipped, not serialized (TOML has no null).
        let config = Config::parse(MINIMAL).expect("parse");
        let text = toml::to_string_pretty(&config).expect("serialize");
        assert!(
            !text.contains("[cache]"),
            "absent [cache] must not serialize: {text}"
        );
        assert!(
            !text.contains("[tap_log]"),
            "absent [tap_log] must not serialize: {text}"
        );
        assert!(
            !text.contains("[web_ui]"),
            "absent [web_ui] must not serialize: {text}"
        );
        let back = Config::parse(&text).expect("reparse");
        assert_eq!(config, back);
    }

    #[test]
    fn server_allow_any_integrity_defaults_false_and_parses() {
        let defaulted: super::ServerConfig =
            toml::from_str(r#"admin_socket = "/tmp/x.sock""#).expect("parse");
        assert!(!defaulted.allow_any_integrity);

        let set: super::ServerConfig =
            toml::from_str("admin_socket = \"/tmp/x.sock\"\nallow_any_integrity = true")
                .expect("parse");
        assert!(set.allow_any_integrity);
    }

    #[test]
    fn a_false_allow_any_integrity_is_not_written() {
        let config = Config::parse("[provider]\n").expect("parse");
        let text = config.to_toml().expect("serialize");
        assert!(!text.contains("allow_any_integrity"), "{text}");

        let set = Config::parse("[server]\nallow_any_integrity = true\n").expect("parse");
        let back = Config::parse(&set.to_toml().expect("serialize")).expect("reparse");
        assert!(back.server.allow_any_integrity);
        assert_eq!(back, set);
    }

    #[test]
    fn max_queries_defaults_to_two() {
        let config: Config = toml::from_str("").expect("empty config parses");
        assert_eq!(config.iceoryx2.max_queries, 2);
    }

    #[test]
    fn max_queries_is_configurable_under_iceoryx2() {
        let config: Config = toml::from_str("[iceoryx2]\nmax_queries = 6\n").expect("parse");
        assert_eq!(config.iceoryx2.max_queries, 6);
        assert_eq!(config.max_clients(), 64, "unrelated cap untouched");
    }

    #[test]
    fn the_session_cap_is_read_from_server_or_its_old_key() {
        for (text, cap) in [
            ("", 64),
            ("[server]\nmax_clients = 8\n", 8),
            ("[iceoryx2]\nmax_clients = 8\n", 8),
        ] {
            let config = Config::parse(text).expect("parse");
            config.validate().expect("validate");
            assert_eq!(config.max_clients(), cap, "{text}");
        }
    }

    #[test]
    fn the_session_cap_under_both_keys_is_invalid() {
        let both = validated("[server]\nmax_clients = 8\n\n[iceoryx2]\nmax_clients = 8\n");
        let Err(DaemonError::ConfigInvalid(message)) = both else {
            panic!("{both:?}")
        };
        for key in ["[server].max_clients", "[iceoryx2].max_clients"] {
            assert!(message.contains(key), "{message}");
        }
    }

    #[test]
    fn a_session_cap_of_zero_is_invalid_under_either_key() {
        for table in ["server", "iceoryx2"] {
            let zero = validated(&format!("[{table}]\nmax_clients = 0\n"));
            let Err(DaemonError::ConfigInvalid(message)) = zero else {
                panic!("{zero:?}")
            };
            assert!(
                message.contains(&format!("[{table}].max_clients")),
                "{message}"
            );
        }
    }

    #[test]
    fn the_old_key_of_the_session_cap_is_warned_of() {
        let warnings = |text| Config::parse(text).expect("parse").warnings();
        let old = warnings("[iceoryx2]\nmax_clients = 8\n");
        assert_eq!(old.len(), 1, "{old:?}");
        assert!(old[0].contains("[server].max_clients"), "{old:?}");
        assert!(warnings("[server]\nmax_clients = 8\n").is_empty());
        assert!(warnings("").is_empty());
    }

    #[cfg(feature = "ws")]
    #[test]
    fn a_ws_connection_cap_that_can_fill_the_session_cap_is_warned_of() {
        let warnings = |enabled: bool, cap: usize, connections: usize| {
            Config::parse(&format!(
                "[server]\nmax_clients = {cap}\n\n\
                 [ws]\nenabled = {enabled}\nmax_connections = {connections}\n"
            ))
            .expect("parse")
            .warnings()
        };
        for connections in [8, 9] {
            let full = warnings(true, 8, connections);
            assert_eq!(full.len(), 1, "{full:?}");
            assert!(full[0].contains("[ws].max_connections"), "{full:?}");
        }
        assert!(warnings(true, 8, 7).is_empty());
        assert!(
            warnings(false, 8, 9).is_empty(),
            "no remote client can come"
        );
    }

    #[cfg(feature = "ws")]
    #[test]
    fn a_ws_keepalive_is_warned_of_as_without_effect() {
        let set = Config::parse("[ws]\nkeepalive_secs = 30\n")
            .expect("parse")
            .warnings();
        assert_eq!(set.len(), 1, "{set:?}");
        for told in ["[ws].keepalive_secs", "no effect", "10 s", "40 s"] {
            assert!(set[0].contains(told), "{set:?}");
        }
    }

    /// Whichever key the operator wrote, or neither, a reader finds the cap in
    /// one place, and a save keeps the operator's own.
    #[test]
    fn a_config_is_shown_with_its_session_cap_under_server() {
        for (text, cap) in [
            ("", 64),
            ("[server]\nmax_clients = 8\n", 8),
            ("[iceoryx2]\nmax_clients = 8\n", 8),
        ] {
            let config = Config::parse(text).expect("parse");
            let back = Config::parse(&config.to_toml().expect("serialize")).expect("reparse");
            assert_eq!(back, config, "{text}");
            let shown = serde_json::to_value(config.redacted()).expect("serialize");
            assert_eq!(shown["server"]["max_clients"], cap, "{text}");
            assert_eq!(shown["iceoryx2"].get("max_clients"), None, "{text}");
        }
    }

    #[test]
    fn query_persistence_defaults_to_cached_when_a_cache_is_configured() {
        let config: Config = toml::from_str("[cache]\nbackend = \"memory\"\n").expect("parse");
        assert_eq!(config.session.query_persistence, PersistenceCfg::Cached);
        assert!(resolve_query_persistence(&config).read_cache);
    }

    #[test]
    fn query_persistence_degrades_to_none_without_a_cache() {
        let config: Config = toml::from_str("").expect("parse");
        let options = resolve_query_persistence(&config);
        assert!(
            !options.read_cache && !options.write_cache,
            "a cacheless daemon must still serve queries, straight from the provider"
        );
    }
}
