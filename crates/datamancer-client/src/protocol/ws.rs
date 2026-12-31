//! The WebSocket control protocol: JSON frames over the one WS connection.
//!
//! Reuses the UDS control vocabulary — [`SubscriptionSpec`] and the stable
//! [`codes`](crate::codes) table. The connection identifies the client: it is
//! opened by the connect, so there is no `hello`. Every request carries a
//! correlation `id` echoed on the reply, because event frames interleave with
//! replies on the shared socket.

use datamancer_core::{Subscribed, SystemSnapshot};
use serde::{Deserialize, Serialize};

use super::SubscribedFields;
use crate::codes::{Code, Refusal, Verdict};
use crate::spec::{SubscriptionSpec, UnsubscribeSpec};

/// A WS control request (one JSON text frame).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "kebab-case")]
pub enum WsRequest {
    /// Add a subscription to this connection's client.
    Subscribe {
        id: u64,
        #[serde(flatten)]
        spec: SubscriptionSpec,
    },
    /// Remove a subscription.
    Unsubscribe {
        id: u64,
        #[serde(flatten)]
        spec: UnsubscribeSpec,
    },
    /// Return the current diagnostics snapshot.
    Snapshot { id: u64 },
    /// Gracefully close this connection's client.
    CloseClient { id: u64 },
    /// Enumerate available instruments and their supported kinds, optionally
    /// restricted to one provider.
    Instruments {
        id: u64,
        /// The provider whose instruments to list; every enabled provider's
        /// when absent. A malformed provider id fails the frame's decode.
        #[serde(default)]
        provider: Option<datamancer_core::ProviderId>,
    },
    /// On-demand per-instrument capabilities for `instruments`, each asked
    /// of its own provider. Each instrument is nested as
    /// `{"provider":…,"symbol":…}`, as events, snapshots and the catalog
    /// carry one, while `subscribe` and `unsubscribe` flatten the
    /// instrument's two keys into the frame (as the UDS `open-query` and a
    /// daemon config's `[[startup_session]]` table do). A malformed symbol
    /// fails the frame's decode.
    Capabilities {
        id: u64,
        /// The instruments to look up, each asked of the provider it names;
        /// the reply holds one entry per instrument, in this order. Empty when
        /// absent.
        #[serde(default)]
        instruments: Vec<datamancer_core::Instrument>,
    },
    /// Subscribe to the daemon's periodic
    /// [`HealthView`](datamancer_core::HealthView) push, which feeds
    /// [`watch_health`](crate::Client::watch_health) on the WebSocket client on
    /// every platform. The daemon acks with `ok` then pushes [`WsHealthPush`]
    /// frames on its diagnostics cadence until the connection closes.
    WatchHealth { id: u64 },
}

impl WsRequest {
    /// The correlation id carried by every request.
    #[must_use]
    pub fn id(&self) -> u64 {
        match self {
            Self::Subscribe { id, .. }
            | Self::Unsubscribe { id, .. }
            | Self::Snapshot { id }
            | Self::CloseClient { id }
            | Self::Instruments { id, .. }
            | Self::Capabilities { id, .. }
            | Self::WatchHealth { id } => *id,
        }
    }
}

/// A WS control reply (one JSON text frame), echoing the request `id`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct WsReply {
    pub id: u64,
    pub ok: bool,
    /// Why the request was refused (on failure).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code: Option<Code>,
    /// What the refusal calls for (on failure).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verdict: Option<Verdict>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<SystemSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instruments: Option<Vec<datamancer_core::InstrumentInfo>>,
    /// Each asked provider's data notes, beside the catalog (on
    /// `instruments`); absent when no provider has something to disclose.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<Vec<datamancer_core::ProviderNotes>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Vec<datamancer_core::InstrumentEntry>>,
    /// What the subscription opened (on `subscribe`).
    #[serde(flatten)]
    pub(crate) subscribed: SubscribedFields,
}

/// A server-initiated health push: the daemon's
/// [`HealthView`](datamancer_core::HealthView), for a WebSocket client
/// [watching health](crate::Client::watch_health), on every platform. Sent
/// unsolicited after a [`WsRequest::WatchHealth`] subscribe, on the daemon's
/// diagnostics cadence, until the connection closes. Its shape
/// (`{"view": …}`) is disjoint from [`WsReply`] (no `id`/`ok`) and the
/// transport crate's `EventFrame` (no `"type"` tag), so the client's inbound
/// demux is unambiguous — it is **not** an `EventFrame` (a health push is not a
/// `MarketEvent`, and `transport-ws` requires all `EventFrame`s to route through
/// `to_wire`/`from_wire`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WsHealthPush {
    pub view: datamancer_core::HealthView,
}

impl WsReply {
    #[must_use]
    pub fn ok(id: u64) -> Self {
        Self {
            id,
            ok: true,
            code: None,
            verdict: None,
            message: None,
            snapshot: None,
            instruments: None,
            notes: None,
            capabilities: None,
            subscribed: SubscribedFields::default(),
        }
    }

    /// A refusal: its code, its verdict and its message.
    #[must_use]
    pub fn refused(id: u64, refusal: Refusal) -> Self {
        Self {
            ok: false,
            code: Some(refusal.code),
            verdict: Some(refusal.verdict),
            message: Some(refusal.message),
            ..Self::ok(id)
        }
    }

    /// The answer to a subscribe of a pair held as asked: a
    /// [`Code::DuplicateSubscription`] refusal with [`Verdict::AlreadySo`]
    /// that also says what the held subscription opened, read with
    /// [`subscribed`](Self::subscribed).
    #[must_use]
    pub fn already_subscribed(id: u64, message: impl Into<String>, held: Subscribed) -> Self {
        Self {
            subscribed: held.into(),
            ..Self::refused(
                id,
                Refusal::new(Code::DuplicateSubscription, Verdict::AlreadySo, message),
            )
        }
    }

    /// The reply itself if it is a success, or else its refusal, read as
    /// [`Reply::into_result`](super::control::Reply::into_result) reads one.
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

    #[must_use]
    pub fn snapshot(id: u64, snapshot: SystemSnapshot) -> Self {
        Self {
            snapshot: Some(snapshot),
            ..Self::ok(id)
        }
    }

    /// Success answering request `id` with the instrument catalog: its rows
    /// in `instruments`, and its notes tables in `notes`, which is absent
    /// when no provider has something to disclose.
    ///
    /// # Arguments
    ///
    /// * `id` - the request this reply answers.
    /// * `catalog` - the catalog to carry.
    #[must_use]
    pub fn instruments(id: u64, catalog: datamancer_core::InstrumentCatalog) -> Self {
        Self {
            instruments: Some(catalog.instruments),
            notes: (!catalog.notes.is_empty()).then_some(catalog.notes),
            ..Self::ok(id)
        }
    }

    #[must_use]
    pub fn capabilities(id: u64, entries: Vec<datamancer_core::InstrumentEntry>) -> Self {
        Self {
            capabilities: Some(entries),
            ..Self::ok(id)
        }
    }

    /// A successful `subscribe` reply.
    #[must_use]
    pub fn from_subscribed(id: u64, subscribed: Subscribed) -> Self {
        Self {
            subscribed: subscribed.into(),
            ..Self::ok(id)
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
    #[cfg(feature = "ws")]
    pub(crate) fn opened(&self) -> Subscribed {
        Subscribed::from(&self.subscribed)
    }
}

#[cfg(test)]
mod tests {
    use super::{WsHealthPush, WsReply, WsRequest};
    use crate::codes::{Code, Refusal, Verdict};
    use datamancer_core::EventKind;
    use datamancer_core::{LiveScope, Subscribed, Timestamp};

    /// A subscribe reply carries what was opened, echoing the id.
    #[test]
    fn ws_subscribed_reply_round_trips_the_outcome() {
        let backfill = LiveScope::backfill(Timestamp(99));
        let reply = WsReply::from_subscribed(4, Subscribed::created(backfill));
        let json = serde_json::to_string(&reply).unwrap();
        assert_eq!(
            json,
            r#"{"id":4,"ok":true,"scope":"live_backfill","backfill_from":99}"#
        );
        let back: WsReply = serde_json::from_str(&json).unwrap();
        assert_eq!(back.subscribed(), Some(Subscribed::created(backfill)));
        let joined = Subscribed::joined(LiveScope::default());
        let json = serde_json::to_string(&WsReply::from_subscribed(5, joined)).unwrap();
        assert_eq!(json, r#"{"id":5,"ok":true,"scope":"live","joined":true}"#);
        let back: WsReply = serde_json::from_str(&json).unwrap();
        assert_eq!(back.subscribed(), Some(joined));
        let unseeded = Subscribed::created(LiveScope::unseeded());
        let json = serde_json::to_string(&WsReply::from_subscribed(6, unseeded)).unwrap();
        assert_eq!(json, r#"{"id":6,"ok":true,"scope":"live","seed":false}"#);
        let back: WsReply = serde_json::from_str(&json).unwrap();
        assert_eq!(back.subscribed(), Some(unseeded));
    }

    #[test]
    fn only_a_duplicate_ws_refusal_says_what_is_held() {
        let held = Subscribed::created(LiveScope::unseeded());
        assert_eq!(
            WsReply::already_subscribed(1, "m", held).subscribed(),
            Some(held)
        );
        let other = WsReply::refused(
            2,
            Refusal::new(Code::SubscriptionDiffers, Verdict::Refused, "m"),
        );
        assert_eq!(other.subscribed(), None);
    }

    #[test]
    fn a_ws_subscribe_reply_with_no_scope_reads_as_created_live() {
        let reply: WsReply = serde_json::from_str(r#"{"id":4,"ok":true}"#).unwrap();
        assert_eq!(
            reply.subscribed(),
            Some(Subscribed::created(LiveScope::default()))
        );
    }

    #[test]
    fn ws_subscribe_parses_with_id_and_shared_spec() {
        let line = r#"{"id":7,"op":"subscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#;
        let req: WsRequest = serde_json::from_str(line).expect("de");
        match req {
            WsRequest::Subscribe { id, spec } => {
                assert_eq!(id, 7);
                assert_eq!(spec.instrument.symbol(), "BTC/USD");
                assert_eq!(spec.kind, EventKind::Trade);
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn ws_subscribe_accepts_seed_false() {
        let line = r#"{"id":8,"op":"subscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade","seed":false}"#;
        match serde_json::from_str::<WsRequest>(line).expect("de") {
            WsRequest::Subscribe { spec, .. } => {
                assert_eq!(spec.scope, LiveScope::unseeded());
            }
            other => panic!("wrong variant: {other:?}"),
        }
    }

    #[test]
    fn ws_snapshot_and_close_and_unsubscribe_parse() {
        assert!(matches!(
            serde_json::from_str::<WsRequest>(r#"{"id":1,"op":"snapshot"}"#).unwrap(),
            WsRequest::Snapshot { id: 1 }
        ));
        assert!(matches!(
            serde_json::from_str::<WsRequest>(r#"{"id":2,"op":"close-client"}"#).unwrap(),
            WsRequest::CloseClient { id: 2 }
        ));
        let u = serde_json::from_str::<WsRequest>(
            r#"{"id":3,"op":"unsubscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#,
        )
        .unwrap();
        assert!(matches!(u, WsRequest::Unsubscribe { id: 3, .. }));
    }

    #[test]
    fn ws_reply_serialization_omits_empty_fields_and_carries_id() {
        let ok = serde_json::to_value(WsReply::ok(5)).unwrap();
        assert_eq!(ok["id"], 5);
        assert_eq!(ok["ok"], serde_json::Value::Bool(true));
        assert!(ok.get("code").is_none());
        assert!(ok.get("snapshot").is_none());

        let err = serde_json::to_value(WsReply::refused(
            6,
            Refusal::new(Code::BadRequest, Verdict::Refused, "nope"),
        ))
        .unwrap();
        assert_eq!(err["id"], 6);
        assert_eq!(err["ok"], serde_json::Value::Bool(false));
        assert_eq!(err["code"], "bad_request");
        assert_eq!(err["verdict"], "refused");
    }

    #[test]
    fn ws_instruments_parses_and_carries_id() {
        let req: WsRequest =
            serde_json::from_str(r#"{"id":4,"op":"instruments","provider":"alpaca-crypto"}"#)
                .unwrap();
        assert!(
            matches!(&req, WsRequest::Instruments { id: 4, provider: Some(p) } if p.as_str() == "alpaca-crypto")
        );
        let all: WsRequest = serde_json::from_str(r#"{"id":5,"op":"instruments"}"#).unwrap();
        assert!(matches!(
            all,
            WsRequest::Instruments {
                id: 5,
                provider: None
            }
        ));
    }

    #[test]
    fn ws_capabilities_round_trips_and_carries_id() {
        let line = r#"{"id":9,"op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL"},{"provider":"alpaca-crypto","symbol":"BTC/USD"}]}"#;
        let req: WsRequest = serde_json::from_str(line).unwrap();
        assert_eq!(req.id(), 9);
        assert_eq!(
            serde_json::to_value(&req).unwrap(),
            serde_json::from_str::<serde_json::Value>(line).unwrap()
        );
    }

    /// A malformed symbol fails the frame's decode, which the daemon answers
    /// `bad_request`.
    #[test]
    fn ws_capabilities_refuses_a_malformed_symbol() {
        let line = r#"{"id":9,"op":"capabilities","instruments":[{"provider":"alpaca","symbol":" AAPL"}]}"#;
        let error = serde_json::from_str::<WsRequest>(line).expect_err(line);
        assert!(error.to_string().contains("invalid symbol"), "{error}");
    }

    #[test]
    fn ws_watch_health_parses_and_carries_id() {
        let req: WsRequest = serde_json::from_str(r#"{"id":7,"op":"watch-health"}"#).unwrap();
        assert!(matches!(&req, WsRequest::WatchHealth { id: 7 }));
        assert_eq!(req.id(), 7);
    }

    #[test]
    fn ws_health_push_round_trips_and_is_disjoint_from_reply() {
        let view: datamancer_core::HealthView = serde_json::from_str(
            r#"{"schema_version":5,"daemon":{"version":"1.0.0","credential_backend":null,"captured_at":0},"providers":[{"provider":"alpaca","state":"idle","detail":null,"notices":[]}],"streams":[]}"#,
        )
        .expect("HealthView fixture");
        let push = WsHealthPush { view: view.clone() };
        let line = serde_json::to_string(&push).unwrap();
        let back: WsHealthPush = serde_json::from_str(&line).unwrap();
        assert_eq!(back.view, view);
        // No `id`/`ok`, so a health push can never be mistaken for a reply by
        // the client's inbound demux (locks the disjointness invariant).
        assert!(serde_json::from_str::<WsReply>(&line).is_err());
    }

    #[test]
    fn ws_capabilities_reply_round_trips() {
        use datamancer_core::{Instrument, InstrumentEntry, ProviderId};
        let entries = vec![InstrumentEntry::bare(Instrument::from_static(
            ProviderId::from_static("alpaca"),
            "AAPL",
        ))];
        let reply = WsReply::capabilities(9, entries.clone());
        let back: WsReply = serde_json::from_str(&serde_json::to_string(&reply).unwrap()).unwrap();
        assert_eq!(back.capabilities, Some(entries));
        assert!(back.ok);
        assert_eq!(back.id, 9);
    }

    #[test]
    fn a_joiner_reply_carries_a_pending_seed() {
        let pending = Subscribed::joined(LiveScope::default()).with_seed_pending();
        let json = serde_json::to_string(&WsReply::from_subscribed(5, pending)).unwrap();
        assert!(json.contains(r#""seed_pending":true"#), "{json}");
        let back: WsReply = serde_json::from_str(&json).unwrap();
        assert_eq!(back.subscribed(), Some(pending));
    }

    #[test]
    fn a_joiner_reply_carries_a_backfill_in_flight() {
        let in_flight = Subscribed::joined(LiveScope::default()).with_backfill_in_flight();
        let json = serde_json::to_string(&WsReply::from_subscribed(5, in_flight)).unwrap();
        assert!(json.contains(r#""backfill_in_flight":true"#), "{json}");
        let back: WsReply = serde_json::from_str(&json).unwrap();
        assert_eq!(back.subscribed(), Some(in_flight));
    }

    #[test]
    fn ws_control_vocabulary_shares_subscription_spec_with_uds() {
        // The same subscribe spec body parses under both control surfaces,
        // guarding the "one control vocabulary" claim.
        let spec_json = r#"{"provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}"#;
        let uds: crate::spec::SubscriptionSpec = serde_json::from_str(spec_json).unwrap();
        let ws_line = format!(
            r#"{{"id":1,"op":"subscribe",{}}}"#,
            &spec_json[1..spec_json.len() - 1]
        );
        let ws: WsRequest = serde_json::from_str(&ws_line).unwrap();
        match ws {
            WsRequest::Subscribe { spec, .. } => assert_eq!(spec, uds),
            other => panic!("wrong variant: {other:?}"),
        }
    }
}
