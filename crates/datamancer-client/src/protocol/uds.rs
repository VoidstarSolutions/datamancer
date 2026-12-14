//! The control-surface protocol: newline-delimited JSON over a Unix-domain
//! socket.
//!
//! One long-lived connection per client. Each line is one [`Request`]; the
//! daemon replies with one [`Reply`] line. Library errors map to **stable JSON
//! error codes** (the [`codes`](crate::codes) table) — an operator-facing
//! contract guarded by regression tests.
//!
//! Access control is filesystem permissions on the socket path only. This is
//! **not** a network-safe surface.

use datamancer_core::{HealthView, Subscribed, Switch, SystemSnapshot};
use serde::{Deserialize, Serialize};

use super::SubscribedFields;
use crate::codes::{Code, Refusal, Verdict};
use crate::spec::{QueryId, QuerySpec, SubscriptionSpec, UnsubscribeSpec};

/// A control request (one per line).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "kebab-case")]
pub enum Request {
    /// Register a client and create its per-client data-plane service.
    OpenClient {
        client: String,
        /// Live-only subscriptions, made before the reply.
        #[serde(default)]
        subscriptions: Vec<SubscriptionSpec>,
    },
    /// Add a subscription to an open client.
    Subscribe {
        client: String,
        #[serde(flatten)]
        spec: SubscriptionSpec,
    },
    /// Remove a subscription from an open client.
    Unsubscribe {
        client: String,
        #[serde(flatten)]
        spec: UnsubscribeSpec,
    },
    /// Tear down a client (graceful). The reply comes when the teardown starts;
    /// the client counts toward `max_clients` until it ends.
    CloseClient { client: String },
    /// Open a bounded historical query. Ungated (a read, like `snapshot`).
    /// Not a subscription: it needs no prior `open-client`, opens its own
    /// short-lived data service, and ends with a terminal `SessionClosing`.
    OpenQuery {
        #[serde(flatten)]
        spec: QuerySpec,
    },
    /// Cancel an in-flight query: its fetch stops, its data stream ends, and
    /// the daemon releases its data service and `max_queries` slot at once.
    /// Answering `unknown_query` means the query already finished or was
    /// already cancelled.
    CancelQuery { query: QueryId },
    /// All in-flight query ids, daemon-wide (the `list-clients` analogue).
    ListQueries,
    /// List currently-connected client names.
    ListClients,
    /// Return the current diagnostics snapshot as JSON.
    Snapshot,
    /// Enumerate available instruments and their supported kinds, optionally
    /// restricted to one provider (a full equities catalog is ~10k rows —
    /// prefer the filter).
    Instruments {
        /// The provider whose instruments to list; every enabled provider's
        /// when absent. A malformed provider id fails the request's decode.
        #[serde(default)]
        provider: Option<datamancer_core::ProviderId>,
    },
    /// On-demand per-instrument capabilities for `instruments`, each asked
    /// of its own provider. Each instrument is nested as
    /// `{"provider":…,"symbol":…}`, as events, snapshots and the catalog
    /// carry one, while `subscribe`, `unsubscribe` and `open-query` flatten
    /// the instrument's two keys into the request (as a daemon config's
    /// `[[startup_session]]` table does). A malformed symbol fails the
    /// request's decode.
    Capabilities {
        /// The instruments to look up, each asked of the provider it names;
        /// the reply holds one entry per instrument, in this order. Empty when
        /// absent.
        #[serde(default)]
        instruments: Vec<datamancer_core::Instrument>,
    },
    /// Liveness/version probe. Answerable before `open-client`; used by the
    /// app facade for spawn-readiness and version-skew detection.
    Ping,
    /// Store (create or rotate) credentials for a configured provider.
    /// UDS-only, peer-cred gated; a configured provider hot-applies.
    SetCredentials {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
        credentials: datamancer_core::ProviderCredentials,
    },
    /// Read the stored credentials (the trade app reuses the same keys for
    /// its own trading connections — the daemon is the one copy). With none
    /// stored the reply is `ok` and carries no `credentials`.
    GetCredentials {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
    },
    /// Remove stored credentials and withdraw the running provider's
    /// credentials, whether they came from the store or from the
    /// environment: its stream ends as unauthenticated and it parks until
    /// [`set-credentials`](Self::SetCredentials) delivers new ones. The
    /// provider stays enabled.
    ///
    /// The reply does not wait for the provider's stream to end, and a
    /// connect or a request already under way can still finish on the old
    /// key. If the store cannot be cleared, the reply is an error and the
    /// running provider keeps its credentials.
    ///
    /// If the deprecated `ALPACA_*` environment pair for the provider's
    /// account type is set, a provider that is still configured takes it
    /// at the daemon's next start, since the store is then empty; unset
    /// those too.
    ClearCredentials {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
    },
    /// Return the daemon's current config (TOML as JSON) plus whether it
    /// takes a restart to fully apply: a cold-classified field differs from
    /// the boot-applied config, or an `always_on` startup session skipped at
    /// boot has its provider enabled and stays unopened.
    GetConfig,
    /// Enable (or re-configure) a compiled-in provider. `settings` is the
    /// provider's config-section shape (e.g. `{"account_type":"live"}`);
    /// unknown fields are rejected with `unknown_config_field`. UDS-only,
    /// peer-cred gated; applies live and persists atomically.
    ConfigureProvider {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
        #[serde(default)]
        settings: serde_json::Value,
    },
    /// Disable a compiled-in provider (its section is removed from the
    /// persisted config; stored credentials are untouched). UDS-only,
    /// peer-cred gated; applies live.
    RemoveProvider {
        /// The provider; a malformed id fails the request's decode.
        provider: datamancer_core::ProviderId,
    },
    /// Graceful, deliberate daemon stop (the full drain path). UDS-only,
    /// peer-cred gated.
    Shutdown,
    /// The app-facing `HealthView`, reduced and stamped daemon-side; ungated
    /// read-only op.
    Health,
    /// Set the live/paper mode the whole daemon runs in. UDS-only, peer-cred
    /// gated. The choice is persisted before it applies, and the reply
    /// carries the daemon's switch as it now stands.
    SetMode {
        /// The mode to run in.
        mode: datamancer_provider::Mode,
    },
}

/// How a mutating config op took effect.
///
/// The set is closed: a way of applying that a later daemon adds reads
/// [`Live`](Self::Live) here, and a build that knows it is a new version of
/// this crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Applied {
    /// Persisted; the daemon's config takes a restart to fully apply.
    RestartRequired,
    /// Applied to the running daemon. Also what a text this build does not
    /// know reads as.
    #[serde(other)]
    Live,
}

/// A control reply (one per line). `ok` discriminates success from error; the
/// remaining fields are populated per op. A reply the daemon sends is built
/// by one of the constructors, which fills only that op's fields. A reply
/// read from the wire holds whatever the peer sent: read it through
/// [`into_result`](Self::into_result), or check [`is_ok`](Self::is_ok)
/// before believing a field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct Reply {
    pub(crate) ok: bool,
    /// The per-client data-plane service name (on `open-client`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) service: Option<String>,
    /// Connected client names (on `list-clients`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) clients: Option<Vec<String>>,
    /// The id of a newly opened query (on `open-query`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) query: Option<QueryId>,
    /// In-flight query ids (on `list-queries`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) queries: Option<Vec<QueryId>>,
    /// The diagnostics snapshot (on `snapshot`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) snapshot: Option<SystemSnapshot>,
    /// The instrument catalog (on `instruments`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) instruments: Option<Vec<datamancer_core::InstrumentInfo>>,
    /// Each asked provider's data notes, beside the catalog (on
    /// `instruments`); absent when no provider has something to disclose.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) notes: Option<Vec<datamancer_core::ProviderNotes>>,
    /// The per-instrument capabilities (on `capabilities`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) capabilities: Option<Vec<datamancer_core::InstrumentEntry>>,
    /// The daemon's crate version (on `ping`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) version: Option<String>,
    /// Stored credentials (on `get-credentials`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) credentials: Option<datamancer_core::ProviderCredentials>,
    /// The daemon's active credential-store backend (on `ping`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) credential_backend: Option<String>,
    /// The daemon's live/paper switch (on `ping` and `set-mode`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) switch: Option<Switch>,
    /// Why the request was refused (on failure).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) code: Option<Code>,
    /// What the refusal calls for (on failure).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) verdict: Option<Verdict>,
    /// Human-readable error detail (on failure).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) message: Option<String>,
    /// The daemon config (on `get-config`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) config: Option<serde_json::Value>,
    /// Whether the daemon's config takes a restart to fully apply: a
    /// cold-classified field differs from the boot config, or an `always_on`
    /// startup session skipped at boot has its provider enabled and stays
    /// unopened (on `get-config`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) restart_required: Option<bool>,
    /// Applied scope for a mutating config op (on config mutations).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) applied: Option<Applied>,
    /// The app-facing health view (on `health`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) health: Option<HealthView>,
    /// What the subscription opened (on `subscribe`).
    #[serde(flatten)]
    pub(crate) subscribed: SubscribedFields,
}

impl Reply {
    /// A bare success.
    #[must_use]
    pub fn ok() -> Self {
        Self {
            ok: true,
            service: None,
            clients: None,
            query: None,
            queries: None,
            snapshot: None,
            instruments: None,
            notes: None,
            capabilities: None,
            version: None,
            credentials: None,
            credential_backend: None,
            switch: None,
            code: None,
            verdict: None,
            message: None,
            config: None,
            restart_required: None,
            applied: None,
            health: None,
            subscribed: SubscribedFields::default(),
        }
    }

    /// Success carrying a created service name.
    #[must_use]
    pub fn from_service(name: impl Into<String>) -> Self {
        Self {
            service: Some(name.into()),
            ..Self::ok()
        }
    }

    /// Success carrying the client list.
    #[must_use]
    pub fn from_clients(names: Vec<String>) -> Self {
        Self {
            clients: Some(names),
            ..Self::ok()
        }
    }

    /// Success carrying a newly opened query's id and its data-service name.
    #[must_use]
    pub fn from_query(id: QueryId, service: impl Into<String>) -> Self {
        Self {
            query: Some(id),
            service: Some(service.into()),
            ..Self::ok()
        }
    }

    /// Success carrying the in-flight query list.
    #[must_use]
    pub fn from_queries(ids: Vec<QueryId>) -> Self {
        Self {
            queries: Some(ids),
            ..Self::ok()
        }
    }

    /// Success carrying a diagnostics snapshot.
    #[must_use]
    pub fn from_snapshot(snapshot: SystemSnapshot) -> Self {
        Self {
            snapshot: Some(snapshot),
            ..Self::ok()
        }
    }

    /// Success carrying the instrument catalog: its rows in `instruments`,
    /// and its notes tables in `notes`, which is absent when no provider has
    /// something to disclose.
    #[must_use]
    pub fn from_instruments(catalog: datamancer_core::InstrumentCatalog) -> Self {
        Self {
            instruments: Some(catalog.instruments),
            notes: (!catalog.notes.is_empty()).then_some(catalog.notes),
            ..Self::ok()
        }
    }

    /// Success carrying per-instrument capabilities.
    #[must_use]
    pub fn from_capabilities(entries: Vec<datamancer_core::InstrumentEntry>) -> Self {
        Self {
            capabilities: Some(entries),
            ..Self::ok()
        }
    }

    /// Success carrying stored credentials (on `get-credentials`).
    #[must_use]
    pub fn from_credentials(creds: datamancer_core::ProviderCredentials) -> Self {
        Self {
            credentials: Some(creds),
            ..Self::ok()
        }
    }

    /// Success carrying the daemon version, its active credential backend
    /// and its live/paper [`Switch`] (on `ping`).
    ///
    /// # Arguments
    ///
    /// - `version`: the daemon's crate version.
    /// - `credential_backend`: the name of the credential store it chose.
    /// - `switch`: its [`Switch`] as it stands now.
    #[must_use]
    pub fn pong(
        version: impl Into<String>,
        credential_backend: impl Into<String>,
        switch: Switch,
    ) -> Self {
        Self {
            version: Some(version.into()),
            credential_backend: Some(credential_backend.into()),
            switch: Some(switch),
            ..Self::ok()
        }
    }

    /// Success carrying the daemon's [`Switch`] as it now stands (on
    /// `set-mode`).
    ///
    /// # Arguments
    ///
    /// - `switch`: the [`Switch`] after the mode was persisted and applied.
    #[must_use]
    pub fn switched(switch: Switch) -> Self {
        Self {
            switch: Some(switch),
            ..Self::ok()
        }
    }

    /// A refusal: its code, its verdict and its message.
    #[must_use]
    pub fn refused(refusal: Refusal) -> Self {
        Self {
            ok: false,
            code: Some(refusal.code),
            verdict: Some(refusal.verdict),
            message: Some(refusal.message),
            ..Self::ok()
        }
    }

    /// The answer to a subscribe of a pair held as asked: a
    /// [`Code::DuplicateSubscription`] refusal with [`Verdict::AlreadySo`]
    /// that also says what the held subscription opened, read with
    /// [`subscribed`](Self::subscribed).
    #[must_use]
    pub fn already_subscribed(message: impl Into<String>, held: Subscribed) -> Self {
        Self {
            subscribed: held.into(),
            ..Self::refused(Refusal::new(
                Code::DuplicateSubscription,
                Verdict::AlreadySo,
                message,
            ))
        }
    }

    /// Whether the request succeeded.
    #[must_use]
    pub fn is_ok(&self) -> bool {
        self.ok
    }

    /// The per-client data-plane service name (on `open-client`), or the
    /// query's result service (on `open-query`).
    #[must_use]
    pub fn service(&self) -> Option<&str> {
        self.service.as_deref()
    }

    /// Connected client names (on `list-clients`).
    #[must_use]
    pub fn clients(&self) -> Option<&[String]> {
        self.clients.as_deref()
    }

    /// The id of a newly opened query (on `open-query`).
    #[must_use]
    pub fn query(&self) -> Option<QueryId> {
        self.query
    }

    /// In-flight query ids (on `list-queries`).
    #[must_use]
    pub fn queries(&self) -> Option<&[QueryId]> {
        self.queries.as_deref()
    }

    /// The diagnostics snapshot (on `snapshot`).
    #[must_use]
    pub fn snapshot(&self) -> Option<&SystemSnapshot> {
        self.snapshot.as_ref()
    }

    /// The instrument catalog (on `instruments`).
    #[must_use]
    pub fn instruments(&self) -> Option<&[datamancer_core::InstrumentInfo]> {
        self.instruments.as_deref()
    }

    /// Each asked provider's data notes (on `instruments`); absent when no
    /// provider has something to disclose.
    #[must_use]
    pub fn notes(&self) -> Option<&[datamancer_core::ProviderNotes]> {
        self.notes.as_deref()
    }

    /// The per-instrument capabilities (on `capabilities`).
    #[must_use]
    pub fn capabilities(&self) -> Option<&[datamancer_core::InstrumentEntry]> {
        self.capabilities.as_deref()
    }

    /// The daemon's crate version (on `ping`).
    #[must_use]
    pub fn version(&self) -> Option<&str> {
        self.version.as_deref()
    }

    /// Stored credentials (on `get-credentials`); absent when none are
    /// stored.
    #[must_use]
    pub fn credentials(&self) -> Option<&datamancer_core::ProviderCredentials> {
        self.credentials.as_ref()
    }

    /// The daemon's active credential-store backend (on `ping`).
    #[must_use]
    pub fn credential_backend(&self) -> Option<&str> {
        self.credential_backend.as_deref()
    }

    /// The daemon's live/paper [`Switch`] (on `ping` and `set-mode`); absent
    /// from a daemon that predates it.
    #[must_use]
    pub fn switch(&self) -> Option<&Switch> {
        self.switch.as_ref()
    }

    /// Why the request was refused (on failure).
    #[must_use]
    pub fn code(&self) -> Option<Code> {
        self.code
    }

    /// What the refusal calls for (on failure).
    #[must_use]
    pub fn verdict(&self) -> Option<Verdict> {
        self.verdict
    }

    /// Detail for a person (on failure); never parsed.
    #[must_use]
    pub fn message(&self) -> Option<&str> {
        self.message.as_deref()
    }

    /// The daemon config (on `get-config`).
    #[must_use]
    pub fn config(&self) -> Option<&serde_json::Value> {
        self.config.as_ref()
    }

    /// Whether the daemon's config takes a restart to fully apply (on
    /// `get-config`).
    #[must_use]
    pub fn restart_required(&self) -> Option<bool> {
        self.restart_required
    }

    /// How a mutating config op took effect (on config mutations).
    #[must_use]
    pub fn applied(&self) -> Option<Applied> {
        self.applied
    }

    /// The health view (on `health`).
    #[must_use]
    pub fn health(&self) -> Option<&HealthView> {
        self.health.as_ref()
    }

    /// The reply itself if it is a success, or else its refusal. A refusal
    /// with no code reads [`Code::Unknown`], and one with no verdict
    /// [`Verdict::Refused`].
    ///
    /// # Errors
    ///
    /// The [`Refusal`] of a reply that is not `ok`.
    pub fn into_result(self) -> Result<Self, Refusal> {
        if self.ok {
            return Ok(self);
        }
        Err(super::refusal_read(self.code, self.verdict, self.message))
    }

    /// Success carrying the daemon config and whether it takes a restart to
    /// fully apply (on `get-config`).
    #[must_use]
    pub fn from_config(config: serde_json::Value, restart_required: bool) -> Self {
        Self {
            config: Some(config),
            restart_required: Some(restart_required),
            ..Self::ok()
        }
    }

    /// Success for a mutating config op that applied to the running daemon.
    #[must_use]
    pub fn applied_live() -> Self {
        Self {
            applied: Some(Applied::Live),
            ..Self::ok()
        }
    }

    /// Success for a mutating config op that applied to the running daemon,
    /// where the resulting config takes a restart to fully apply.
    #[must_use]
    pub fn applied_restart_required() -> Self {
        Self {
            applied: Some(Applied::RestartRequired),
            ..Self::ok()
        }
    }

    /// A successful `health` reply.
    #[must_use]
    pub fn from_health(view: HealthView) -> Self {
        Self {
            health: Some(view),
            ..Self::ok()
        }
    }

    /// A successful `subscribe` reply.
    #[must_use]
    pub fn from_subscribed(subscribed: Subscribed) -> Self {
        Self {
            subscribed: subscribed.into(),
            ..Self::ok()
        }
    }

    /// What a successful `subscribe` reply says the subscription opened, or
    /// what a [`Code::DuplicateSubscription`] refusal says the held one
    /// opened, when it says so. `None` on any other refusal. An ok reply to
    /// another op cannot be told from a subscribe's, and reads as a created
    /// pure-live session.
    #[must_use]
    pub fn subscribed(&self) -> Option<Subscribed> {
        self.subscribed.said(self.ok, self.code)
    }

    /// The subscribe fields as they stand, for a reply known to be a
    /// subscribe's.
    #[cfg(feature = "iceoryx2")]
    pub(crate) fn opened(&self) -> Subscribed {
        Subscribed::from(&self.subscribed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::PersistenceCfg;
    use datamancer_core::{EventKind, Instrument, ProviderId};
    use datamancer_core::{LiveScope, Timestamp};

    #[test]
    fn control_protocol_roundtrip_open_client() {
        let req = Request::OpenClient {
            client: "exec-1".to_string(),
            subscriptions: vec![{
                let mut spec = SubscriptionSpec::new(
                    Instrument::from_static(ProviderId::from_static("alpaca-crypto"), "BTC/USD"),
                    EventKind::Trade,
                );
                spec.persistence = PersistenceCfg::CachedWithTap;
                spec
            }],
        };
        let line = serde_json::to_string(&req).expect("ser");
        let back: Request = serde_json::from_str(&line).expect("de");
        assert_eq!(req, back);
    }

    /// The documented backfill subscribe parses with its timestamp, and the
    /// reply that answers it round-trips the actual scope.
    #[test]
    fn control_protocol_parses_backfill_subscribe_and_reply_carries_scope() {
        let line = r#"{"op":"subscribe","client":"exec-1","provider":"alpaca","symbol":"AAPL","kind":"bar1m","scope":"live_backfill","backfill_from":1704067200000000000,"persistence":"cached"}"#;
        let req: Request = serde_json::from_str(line).expect("de");
        let Request::Subscribe { spec, .. } = req else {
            panic!("wrong variant");
        };
        let from = Timestamp(1_704_067_200_000_000_000);
        let backfill = LiveScope::backfill(from);
        assert_eq!(spec.scope, backfill);

        let reply = Reply::from_subscribed(Subscribed::created(backfill));
        let json = serde_json::to_string(&reply).expect("ser");
        assert_eq!(
            json,
            r#"{"ok":true,"scope":"live_backfill","backfill_from":1704067200000000000}"#
        );
        let back: Reply = serde_json::from_str(&json).expect("de");
        assert_eq!(back.subscribed(), Some(Subscribed::created(backfill)));
        assert_eq!(
            serde_json::to_string(&Reply::from_subscribed(Subscribed::created(
                LiveScope::default()
            )))
            .expect("ser"),
            r#"{"ok":true,"scope":"live"}"#
        );
        let joined = Subscribed::joined(LiveScope::default());
        let json = serde_json::to_string(&Reply::from_subscribed(joined)).expect("ser");
        assert_eq!(json, r#"{"ok":true,"scope":"live","joined":true}"#);
        let back: Reply = serde_json::from_str(&json).expect("de");
        assert_eq!(back.subscribed(), Some(joined));
        let unseeded = Subscribed::created(LiveScope::unseeded());
        let json = serde_json::to_string(&Reply::from_subscribed(unseeded)).expect("ser");
        assert_eq!(json, r#"{"ok":true,"scope":"live","seed":false}"#);
        let back: Reply = serde_json::from_str(&json).expect("de");
        assert_eq!(back.subscribed(), Some(unseeded));
    }

    fn aapl_subscribe(spec: impl FnOnce(SubscriptionSpec) -> SubscriptionSpec) -> String {
        let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
        let spec = spec(SubscriptionSpec::new(aapl, EventKind::Trade));
        serde_json::to_string(&Request::Subscribe {
            client: "exec-1".to_string(),
            spec,
        })
        .unwrap()
    }

    fn reply_for(scope: LiveScope) -> String {
        serde_json::to_string(&Reply::from_subscribed(Subscribed::created(scope))).unwrap()
    }

    #[test]
    fn a_seeded_live_scope_writes_no_seed_key() {
        let request = aapl_subscribe(|spec| spec);
        assert!(
            request.contains(r#""scope":"live","persistence""#),
            "{request}"
        );
        assert!(!request.contains("seed"), "{request}");
        assert_eq!(
            reply_for(LiveScope::default()),
            r#"{"ok":true,"scope":"live"}"#
        );
    }

    /// One rule on both sides of the wire: an absent `scope` means live,
    /// whatever `seed` says.
    #[test]
    fn a_seed_with_no_scope_reads_as_live_both_ways() {
        let unseeded = {
            let line = aapl_subscribe(SubscriptionSpec::without_seed);
            let Request::Subscribe { spec, .. } = serde_json::from_str(&line).unwrap() else {
                panic!("wrong variant");
            };
            spec.scope
        };
        for (seed, scope) in [("false", unseeded), ("true", LiveScope::default())] {
            let request = format!(
                r#"{{"op":"subscribe","client":"exec-1","provider":"alpaca","symbol":"AAPL","kind":"trade","seed":{seed}}}"#
            );
            let Request::Subscribe { spec, .. } = serde_json::from_str(&request).unwrap() else {
                panic!("wrong variant");
            };
            assert_eq!(spec.scope, scope, "{request}");
            let reply = format!(r#"{{"ok":true,"seed":{seed}}}"#);
            let reply: Reply = serde_json::from_str(&reply).unwrap();
            assert_eq!(reply.subscribed(), Some(Subscribed::created(scope)));
        }
    }

    #[test]
    fn a_joiner_reply_carries_a_pending_seed() {
        let pending = Subscribed::joined(LiveScope::default()).with_seed_pending();
        let json = serde_json::to_string(&Reply::from_subscribed(pending)).unwrap();
        assert!(json.contains(r#""seed_pending":true"#), "{json}");
        let back: Reply = serde_json::from_str(&json).unwrap();
        assert_eq!(back.subscribed(), Some(pending));
    }

    #[test]
    fn a_joiner_reply_carries_a_backfill_in_flight() {
        let in_flight = Subscribed::joined(LiveScope::default()).with_backfill_in_flight();
        let json = serde_json::to_string(&Reply::from_subscribed(in_flight)).unwrap();
        assert!(json.contains(r#""backfill_in_flight":true"#), "{json}");
        let back: Reply = serde_json::from_str(&json).unwrap();
        assert_eq!(back.subscribed(), Some(in_flight));
    }

    #[test]
    fn only_a_duplicate_refusal_says_what_is_held() {
        let held = Subscribed::created(LiveScope::unseeded());
        assert_eq!(
            Reply::already_subscribed("m", held).subscribed(),
            Some(held)
        );
        let other = Reply::refused(Refusal::new(
            Code::SubscriptionDiffers,
            Verdict::Refused,
            "m",
        ));
        assert_eq!(other.subscribed(), None);
        // An older daemon's duplicate states nothing of what is held.
        let bare = Reply::refused(Refusal::new(
            Code::DuplicateSubscription,
            Verdict::AlreadySo,
            "m",
        ));
        assert_eq!(bare.subscribed(), None);
    }

    #[test]
    fn a_subscribe_reply_with_no_scope_reads_as_created_live() {
        let reply: Reply = serde_json::from_str(r#"{"ok":true}"#).expect("de");
        assert_eq!(
            reply.subscribed(),
            Some(Subscribed::created(LiveScope::default()))
        );
        assert_eq!(
            serde_json::to_string(&Reply::ok()).expect("ser"),
            r#"{"ok":true}"#
        );
    }

    #[test]
    fn a_malformed_subscribe_reply_fails_to_parse() {
        for line in [
            r#"{"ok":true,"scope":"live_backfill"}"#,
            r#"{"ok":true,"scope":"live","backfill_from":5}"#,
            r#"{"ok":true,"backfill_from":5}"#,
            r#"{"ok":true,"scope":"live_backfill","backfill_from":5,"seed":true}"#,
            r#"{"ok":true,"scope":"warp"}"#,
        ] {
            assert!(serde_json::from_str::<Reply>(line).is_err(), "{line}");
        }
    }

    #[test]
    fn control_protocol_parses_documented_subscribe() {
        let line = r#"{"op":"subscribe","client":"exec-1","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade","scope":"live","persistence":"cached_with_tap"}"#;
        let req: Request = serde_json::from_str(line).expect("de");
        match req {
            Request::Subscribe { client, spec } => {
                assert_eq!(client, "exec-1");
                assert_eq!(spec.instrument.symbol(), "BTC/USD");
                assert_eq!(spec.kind, EventKind::Trade);
                assert_eq!(spec.persistence, PersistenceCfg::CachedWithTap);
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn control_protocol_parses_documented_unsubscribe_and_lifecycle() {
        let u: Request = serde_json::from_str(
            r#"{"op":"unsubscribe","client":"exec-1","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .expect("de");
        assert!(matches!(u, Request::Unsubscribe { .. }));

        let c: Request =
            serde_json::from_str(r#"{"op":"close-client","client":"exec-1"}"#).expect("de");
        assert!(matches!(c, Request::CloseClient { .. }));

        let l: Request = serde_json::from_str(r#"{"op":"list-clients"}"#).expect("de");
        assert!(matches!(l, Request::ListClients));

        let s: Request = serde_json::from_str(r#"{"op":"snapshot"}"#).expect("de");
        assert!(matches!(s, Request::Snapshot));
    }

    #[test]
    fn unknown_op_is_a_parse_error() {
        let err = serde_json::from_str::<Request>(r#"{"op":"frobnicate"}"#);
        assert!(err.is_err());
    }

    #[test]
    fn reply_serialization_omits_empty_fields() {
        let ok = serde_json::to_value(Reply::from_service("datamancerd/v4/data/3")).expect("ser");
        assert_eq!(ok["ok"], serde_json::Value::Bool(true));
        assert_eq!(ok["service"], "datamancerd/v4/data/3");
        assert!(ok.get("code").is_none());
        assert!(ok.get("snapshot").is_none());

        let err = serde_json::to_value(Reply::refused(Refusal::new(
            Code::BadRequest,
            Verdict::Refused,
            "nope",
        )))
        .expect("ser");
        assert_eq!(err["ok"], serde_json::Value::Bool(false));
        assert_eq!(err["code"], "bad_request");
        assert!(err.get("service").is_none());
    }

    #[test]
    fn instruments_request_parses_with_and_without_filter() {
        let filtered: Request =
            serde_json::from_str(r#"{"op":"instruments","provider":"alpaca-crypto"}"#).unwrap();
        assert!(
            matches!(filtered, Request::Instruments { provider: Some(p) } if p.as_str() == "alpaca-crypto")
        );
        let all: Request = serde_json::from_str(r#"{"op":"instruments"}"#).unwrap();
        assert!(matches!(all, Request::Instruments { provider: None }));
    }

    #[test]
    fn ping_round_trips_and_reply_carries_version() {
        let req: Request = serde_json::from_str(r#"{"op":"ping"}"#).expect("de");
        assert!(matches!(req, Request::Ping));
        assert_eq!(
            serde_json::to_string(&Request::Ping).unwrap(),
            r#"{"op":"ping"}"#
        );

        let reply = serde_json::to_value(Reply::pong(
            "0.1.0",
            "keychain",
            datamancer_core::Switch::HostedWaiting,
        ))
        .expect("ser");
        assert_eq!(reply["ok"], serde_json::Value::Bool(true));
        assert_eq!(reply["version"], "0.1.0");
        assert!(reply.get("code").is_none());
    }

    #[test]
    fn credential_ops_round_trip_documented_wire_shapes() {
        use datamancer_core::ProviderCredentials;
        let set: Request = serde_json::from_str(
            r#"{"op":"set-credentials","provider":"alpaca","credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}}"#,
        )
        .expect("de");
        match &set {
            Request::SetCredentials {
                provider,
                credentials,
            } => {
                assert_eq!(provider.as_str(), "alpaca");
                assert!(matches!(
                    credentials,
                    ProviderCredentials::ApiKeyPair { .. }
                ));
            }
            other => panic!("wrong variant: {other:?}"),
        }
        assert_eq!(
            serde_json::to_string(&set).unwrap(),
            r#"{"op":"set-credentials","provider":"alpaca","credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}}"#
        );
        let get: Request =
            serde_json::from_str(r#"{"op":"get-credentials","provider":"alpaca"}"#).unwrap();
        assert!(matches!(get, Request::GetCredentials { .. }));
        let clear: Request =
            serde_json::from_str(r#"{"op":"clear-credentials","provider":"alpaca"}"#).unwrap();
        assert!(matches!(clear, Request::ClearCredentials { .. }));
    }

    /// Every admin op carries a typed provider id: a malformed one fails the
    /// decode, which the daemon answers `bad_request`.
    #[test]
    fn admin_ops_refuse_a_malformed_provider_id() {
        for line in [
            r#"{"op":"set-credentials","provider":"Alpaca","credentials":{"type":"api_key_pair","key_id":"AKID","secret":"s"}}"#,
            r#"{"op":"get-credentials","provider":"Alpaca"}"#,
            r#"{"op":"clear-credentials","provider":""}"#,
            r#"{"op":"configure-provider","provider":"-alpaca","settings":{}}"#,
            r#"{"op":"remove-provider","provider":"al paca"}"#,
        ] {
            assert!(serde_json::from_str::<Request>(line).is_err(), "{line}");
        }
    }

    #[test]
    fn credentials_reply_and_backend_carrying_pong() {
        use datamancer_core::ProviderCredentials;
        let reply =
            serde_json::to_value(Reply::from_credentials(ProviderCredentials::ApiKeyPair {
                key_id: "AKID".to_string(),
                secret: "s".to_string(),
            }))
            .unwrap();
        assert_eq!(reply["ok"], serde_json::Value::Bool(true));
        assert_eq!(reply["credentials"]["type"], "api_key_pair");
        assert!(reply.get("version").is_none());

        let pong = serde_json::to_value(Reply::pong(
            "0.3.0",
            "keychain",
            datamancer_core::Switch::HostedWaiting,
        ))
        .unwrap();
        assert_eq!(pong["version"], "0.3.0");
        assert_eq!(pong["credential_backend"], "keychain");
        assert!(pong.get("credentials").is_none());
    }

    #[test]
    fn the_session_busy_code_is_stable() {
        assert_eq!(Code::SessionBusy.as_str(), "session_busy");
    }

    #[test]
    fn new_credential_codes_are_stable() {
        assert_eq!(
            Code::CredentialBackendUnavailable.as_str(),
            "credential_backend_unavailable"
        );
        assert_eq!(Code::PermissionDenied.as_str(), "permission_denied");
    }

    #[test]
    fn instruments_reply_round_trips() {
        use datamancer_core::{
            AssetClass, DataNote, EventKind, Instrument, InstrumentCatalog, InstrumentEntry,
            InstrumentInfo, ProviderId, ProviderNotes, Surface,
        };
        let row = InstrumentInfo::new(
            InstrumentEntry::bare(Instrument::from_static(
                ProviderId::from_static("alpaca-crypto"),
                "BTC/USD",
            )),
            vec![EventKind::Trade],
            vec![],
        );
        let bare = Reply::from_instruments(InstrumentCatalog::new(vec![row.clone()], Vec::new()));
        let line = serde_json::to_string(&bare).unwrap();
        assert!(!line.contains("notes"), "{line}");
        let back: Reply = serde_json::from_str(&line).unwrap();
        assert_eq!(bare, back);
        assert!(back.ok);
        assert_eq!(back.instruments.unwrap().len(), 1);

        let notes = vec![ProviderNotes::new(
            ProviderId::from_static("alpaca-crypto"),
            vec![DataNote::new(
                Some(AssetClass::Crypto),
                EventKind::Trade,
                Surface::Live,
                "a note",
            )],
        )];
        let with_notes = Reply::from_instruments(InstrumentCatalog::new(vec![row], notes.clone()));
        let back: Reply =
            serde_json::from_str(&serde_json::to_string(&with_notes).unwrap()).unwrap();
        assert_eq!(back.notes, Some(notes));
    }

    /// A `capabilities` request names its instruments in the shape every
    /// instrument has on the wire, `{"provider":…,"symbol":…}`, each with
    /// its own provider; it round-trips unchanged.
    #[test]
    fn capabilities_request_round_trips() {
        let line = r#"{"op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL"},{"provider":"alpaca-crypto","symbol":"BTC/USD"}]}"#;
        let req: Request = serde_json::from_str(line).unwrap();
        assert_eq!(
            serde_json::to_value(&req).unwrap(),
            serde_json::from_str::<serde_json::Value>(line).unwrap()
        );
    }

    /// A malformed symbol fails the request's decode, which the daemon
    /// answers `bad_request`; so does a key an instrument does not declare.
    #[test]
    fn capabilities_request_refuses_a_malformed_instrument() {
        for (instrument, expected) in [
            (
                r#"{"provider":"alpaca","symbol":" AAPL"}"#,
                "invalid symbol",
            ),
            (r#"{"provider":"alpaca","symbol":""}"#, "invalid symbol"),
            (
                r#"{"provider":"alpaca","symbol":"AAPL","kind":"trade"}"#,
                "unknown field",
            ),
        ] {
            let line = format!(r#"{{"op":"capabilities","instruments":[{instrument}]}}"#);
            let error = serde_json::from_str::<Request>(&line).expect_err(&line);
            assert!(error.to_string().contains(expected), "{line}: {error}");
        }
    }

    #[test]
    fn capabilities_reply_round_trips() {
        use datamancer_core::{
            AssetClass, Instrument, InstrumentEntry, InstrumentMetadata, ProviderId,
        };
        let entries = vec![InstrumentEntry::new(
            Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL"),
            InstrumentMetadata::default().with_asset_class(AssetClass::Equity),
        )];
        let reply = Reply::from_capabilities(entries.clone());
        let back: Reply = serde_json::from_str(&serde_json::to_string(&reply).unwrap()).unwrap();
        assert_eq!(back.capabilities, Some(entries));
        assert!(back.ok);
    }

    #[test]
    fn config_ops_round_trip_documented_wire_shapes() {
        let get: Request = serde_json::from_str(r#"{"op":"get-config"}"#).expect("de");
        assert!(matches!(get, Request::GetConfig));

        let cfg: Request = serde_json::from_str(
            r#"{"op":"configure-provider","provider":"alpaca","settings":{"account_type":"live"}}"#,
        )
        .expect("de");
        match &cfg {
            Request::ConfigureProvider { provider, settings } => {
                assert_eq!(provider.as_str(), "alpaca");
                assert_eq!(settings["account_type"], "live");
            }
            other => panic!("wrong variant: {other:?}"),
        }
        assert_eq!(
            serde_json::to_string(&cfg).unwrap(),
            r#"{"op":"configure-provider","provider":"alpaca","settings":{"account_type":"live"}}"#
        );

        let rm: Request =
            serde_json::from_str(r#"{"op":"remove-provider","provider":"alpaca"}"#).unwrap();
        assert!(matches!(rm, Request::RemoveProvider { .. }));

        let sd: Request = serde_json::from_str(r#"{"op":"shutdown"}"#).unwrap();
        assert!(matches!(sd, Request::Shutdown));
    }

    #[test]
    fn config_replies_carry_payloads_and_omit_when_absent() {
        let reply = serde_json::to_value(Reply::from_config(
            serde_json::json!({"provider": {}}),
            true,
        ))
        .unwrap();
        assert_eq!(reply["ok"], serde_json::Value::Bool(true));
        assert_eq!(reply["restart_required"], serde_json::Value::Bool(true));
        assert!(reply.get("applied").is_none());

        let applied = serde_json::to_value(Reply::applied_live()).unwrap();
        assert_eq!(applied["applied"], "live");
        assert!(applied.get("config").is_none());

        let restart = serde_json::to_value(Reply::applied_restart_required()).unwrap();
        assert_eq!(restart["applied"], "restart_required");

        let later: Reply =
            serde_json::from_value(serde_json::json!({"ok": true, "applied": "some_new_way"}))
                .expect("parses");
        assert_eq!(later.applied(), Some(Applied::Live));

        let plain = serde_json::to_value(Reply::ok()).unwrap();
        assert!(plain.get("config").is_none());
        assert!(plain.get("restart_required").is_none());
    }

    #[test]
    fn new_config_codes_are_stable() {
        assert_eq!(Code::ProviderDisabled.as_str(), "provider_disabled");
        assert_eq!(Code::UnknownConfigField.as_str(), "unknown_config_field");
        assert_eq!(Code::BackfillNotInPast.as_str(), "backfill_not_in_past");
        assert_eq!(Code::BackfillTooOld.as_str(), "backfill_too_old");
    }

    #[test]
    fn health_round_trips_and_reply_carries_view() {
        use datamancer_core::{CacheSnapshot, HealthView, Timestamp};

        let req: Request = serde_json::from_str(r#"{"op":"health"}"#).unwrap();
        assert!(matches!(req, Request::Health));
        let snap = SystemSnapshot::new(
            Timestamp(1),
            vec![],
            CacheSnapshot::new(vec![], None),
            vec![],
            vec![],
        );
        let view = HealthView::from_snapshot(&snap, HealthView::DEFAULT_QUIET_AFTER_NS);
        let line = serde_json::to_string(&Reply::from_health(view.clone())).unwrap();
        let back: Reply = serde_json::from_str(&line).unwrap();
        assert!(back.ok);
        assert_eq!(back.health, Some(view));
    }

    #[test]
    fn integrity_code_is_stable() {
        assert_eq!(Code::IntegrityRejected.as_str(), "integrity_rejected");
    }

    #[test]
    fn unsupported_on_windows_code_is_stable() {
        assert_eq!(
            Code::UnsupportedOnWindows.as_str(),
            "unsupported_on_windows"
        );
    }

    /// A request that flattens a spec refuses, while decoding, any key
    /// neither the request nor its spec declares; so does an `open-client`
    /// subscriptions element.
    #[test]
    fn a_spec_bearing_request_refuses_an_unknown_key_while_decoding() {
        let pair = r#""provider":"alpaca","symbol":"AAPL","kind":"trade""#;
        for (line, ok) in [
            (format!(r#"{{"op":"subscribe","client":"c",{pair}}}"#), true),
            (
                format!(r#"{{"op":"subscribe","client":"c",{pair},"asset_class":"equity"}}"#),
                false,
            ),
            (
                format!(r#"{{"op":"unsubscribe","client":"c",{pair},"bogus":1}}"#),
                false,
            ),
            (
                format!(r#"{{"op":"open-query",{pair},"from":1,"to":2,"persistence":"cached"}}"#),
                false,
            ),
            (
                format!(
                    r#"{{"op":"open-client","client":"c","subscriptions":[{{{pair},"seed":false}}]}}"#
                ),
                true,
            ),
            (
                format!(
                    r#"{{"op":"open-client","client":"c","subscriptions":[{{{pair},"asset_class":"equity"}}]}}"#
                ),
                false,
            ),
        ] {
            let result = serde_json::from_str::<Request>(&line);
            assert_eq!(result.is_ok(), ok, "{line}: {result:?}");
            if let Err(e) = result {
                assert!(e.to_string().contains("unknown field"), "{line}: {e}");
            }
        }
    }

    #[test]
    fn open_query_parses_with_flattened_spec_fields() {
        let line = r#"{"op":"open-query","provider":"alpaca","symbol":"AAPL","kind":"bar1d","from":100,"to":200}"#;
        let request: Request = serde_json::from_str(line).expect("parse");
        match request {
            Request::OpenQuery { spec } => {
                assert_eq!(spec.instrument.symbol(), "AAPL");
                assert_eq!(spec.from, datamancer_core::Timestamp(100));
                assert_eq!(spec.to, datamancer_core::Timestamp(200));
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn cancel_and_list_queries_parse() {
        let cancel: Request =
            serde_json::from_str(r#"{"op":"cancel-query","query":7}"#).expect("parse cancel");
        assert_eq!(cancel, Request::CancelQuery { query: 7 });
        let list: Request = serde_json::from_str(r#"{"op":"list-queries"}"#).expect("parse list");
        assert_eq!(list, Request::ListQueries);
    }

    #[test]
    fn query_reply_carries_id_and_service_and_omits_absent_fields() {
        let reply = Reply::from_query(7, "datamancerd/v4/data/7".to_string());
        let json = serde_json::to_string(&reply).expect("serialize");
        assert!(json.contains(r#""query":7"#), "got {json}");
        assert!(
            json.contains(r#""service":"datamancerd/v4/data/7""#),
            "got {json}"
        );
        assert!(
            !json.contains("queries"),
            "absent fields must not serialize: {json}"
        );
    }

    #[test]
    fn queries_reply_lists_ids() {
        let json = serde_json::to_string(&Reply::from_queries(vec![1, 4])).expect("serialize");
        assert!(json.contains(r#""queries":[1,4]"#), "got {json}");
    }

    #[test]
    fn a_bare_ok_reply_still_omits_the_query_fields() {
        let json = serde_json::to_string(&Reply::ok()).expect("serialize");
        assert!(!json.contains("query"), "got {json}");
    }

    mod switch {
        use datamancer_core::{ModeFrom, Switch};
        use datamancer_provider::Mode;

        use super::super::{Reply, Request};

        fn standalone(mode: &str) -> Switch {
            Switch::standalone(mode, ModeFrom::Chosen)
        }

        #[test]
        fn set_mode_wire() {
            for (mode, json) in [
                (Mode::Paper, r#"{"op":"set-mode","mode":"paper"}"#),
                (Mode::Live, r#"{"op":"set-mode","mode":"live"}"#),
            ] {
                let request = Request::SetMode { mode };
                assert_eq!(serde_json::to_string(&request).unwrap(), json);
                assert_eq!(serde_json::from_str::<Request>(json).unwrap(), request);
            }
            for json in [
                r#"{"op":"set-mode","mode":"Live"}"#,
                r#"{"op":"set-mode"}"#,
                r#"{"op":"set-mode","mode":1}"#,
            ] {
                assert!(serde_json::from_str::<Request>(json).is_err(), "{json}");
            }
        }

        #[test]
        fn pong_carries_the_switch() {
            let pong = Reply::pong("0.3.0", "keychain", standalone("live"));
            let json = serde_json::to_value(&pong).unwrap();
            assert_eq!(
                json["switch"],
                serde_json::json!({"state":"standalone","mode":"live","from":"chosen"})
            );
            assert_eq!(pong.switch(), Some(&standalone("live")));
        }

        #[test]
        fn switched_reply_wire() {
            let json = serde_json::to_string(&Reply::switched(standalone("paper"))).unwrap();
            assert_eq!(
                json,
                r#"{"ok":true,"switch":{"state":"standalone","mode":"paper","from":"chosen"}}"#
            );
        }

        #[test]
        fn a_reply_without_switch_reads_none() {
            let reply: Reply = serde_json::from_str(r#"{"ok":true,"version":"0.1.0"}"#).unwrap();
            assert_eq!(reply.switch(), None);
        }
    }
}
