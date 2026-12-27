//! The subscription vocabulary shared by every control surface: the
//! `(instrument, kind)` + scope/persistence spec that `subscribe` and
//! `unsubscribe` carry, and the query spec. Every value is a core type and
//! is spelled as core's text on the wire.

use datamancer_core::{EventKind, Instrument, LiveScope, Subscribed, Timestamp};

use crate::error::ClientError;
use serde::{Deserialize, Deserializer, Serialize};

/// The last field of a struct that flattens another value into its own keys,
/// refusing every key no other field claimed.
///
/// serde's `deny_unknown_fields` does not work through `#[serde(flatten)]`:
/// a flattened field takes only its own keys and the rest are dropped. Put
/// this, flattened, after every other field, and the keys left over fail the
/// read with ``unknown field `…` `` instead. The struct carries the refusal
/// itself, so every reader of it gets it: a control frame, a config file, a
/// test's `serde_json::from_str`. Flattened into a larger value in turn (as a
/// request frame flattens a spec), it refuses whatever key the larger value
/// left unclaimed. It writes nothing.
///
/// It must come after the other flattened fields: serde hands flattened
/// fields the leftover keys in declaration order.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize)]
pub struct NoOtherKeys;

impl<'de> Deserialize<'de> for NoOtherKeys {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Visitor;

        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = NoOtherKeys;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("no keys besides the declared ones")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<NoOtherKeys, A::Error> {
                match map.next_key::<String>()? {
                    Some(key) => Err(serde::de::Error::custom(format_args!(
                        "unknown field `{key}`"
                    ))),
                    None => Ok(NoOtherKeys),
                }
            }
        }

        deserializer.deserialize_map(Visitor)
    }
}

/// Persistence-preset selector for a startup session.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PersistenceCfg {
    #[default]
    None,
    Cached,
    CachedWithTap,
    ReadOnly,
    Refresh,
    TapOnly,
}

/// One target `(instrument, kind)` plus per-request scope/persistence
/// preferences. What `subscribe` carries.
///
/// Reading one refuses any key it does not declare (see [`NoOtherKeys`]),
/// such as a stale `asset_class`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SubscriptionSpec {
    /// The instrument, flattened into the frame (`provider`, `symbol`).
    #[serde(flatten)]
    pub instrument: Instrument,
    /// The event kind to stream.
    pub kind: EventKind,
    /// The scope to open. A `scope` key absent from the wire means live, and
    /// under live a `seed` absent or `null` means `true`; a `scope`,
    /// `backfill_from` and non-null `seed` that disagree fail to parse. A live
    /// scope writes `seed` only when it is `false`.
    #[serde(flatten)]
    pub scope: LiveScope,
    #[serde(default)]
    pub persistence: PersistenceCfg,
    #[serde(flatten)]
    no_other_keys: NoOtherKeys,
}

impl SubscriptionSpec {
    /// Build a spec for `(instrument, kind)` with default scope/persistence —
    /// closing the discovery loop: this is exactly the vocabulary
    /// [`crate::Client::instruments`] hands back.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to stream.
    /// * `kind` - the event kind to stream.
    #[must_use]
    pub fn new(instrument: Instrument, kind: EventKind) -> Self {
        Self {
            instrument,
            kind,
            scope: LiveScope::default(),
            persistence: PersistenceCfg::default(),
            no_other_keys: NoOtherKeys,
        }
    }

    /// Ask for history from `from`: see [`LiveScope::LiveBackfill`].
    #[must_use]
    pub fn with_backfill_from(mut self, from: Timestamp) -> Self {
        self.scope = LiveScope::backfill(from);
        self
    }

    /// Decline the latest-value seed: see [`LiveScope::Live`]. A no-op on a
    /// [`LiveScope::LiveBackfill`], which never seeds.
    #[must_use]
    pub fn without_seed(mut self) -> Self {
        if matches!(self.scope, LiveScope::Live { .. }) {
            self.scope = LiveScope::unseeded();
        }
        self
    }

    /// Check a subscribe's reply against this request. A
    /// [`Subscribed::Created`] carries the scope asked for; a
    /// [`Subscribed::Joined`] takes the session as it is.
    ///
    /// # Errors
    ///
    /// [`ClientError::ScopeNotHonored`] for a session created with another
    /// scope.
    #[cfg_attr(
        not(any(feature = "ws", feature = "iceoryx2")),
        allow(dead_code, reason = "only the transport clients call it")
    )]
    pub(crate) fn check_subscribed<E: std::error::Error>(
        &self,
        subscribed: &Subscribed,
    ) -> Result<(), ClientError<E>> {
        let got = subscribed.session_scope();
        if matches!(subscribed, Subscribed::Created { .. }) && got != self.scope {
            return Err(ClientError::ScopeNotHonored {
                asked: self.scope,
                got,
            });
        }
        Ok(())
    }
}

/// The `(instrument, kind)` an `unsubscribe` names, flattened into the
/// request frame. Reading one refuses any key it does not declare (see
/// [`NoOtherKeys`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UnsubscribeSpec {
    /// The instrument, flattened into the frame.
    #[serde(flatten)]
    pub instrument: Instrument,
    /// The event kind to stop.
    pub kind: EventKind,
    #[serde(flatten)]
    no_other_keys: NoOtherKeys,
}

impl UnsubscribeSpec {
    /// Name the `(instrument, kind)` to unsubscribe — the counterpart of
    /// [`SubscriptionSpec::new`].
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to stop.
    /// * `kind` - the event kind to stop.
    #[must_use]
    pub fn new(instrument: Instrument, kind: EventKind) -> Self {
        Self {
            instrument,
            kind,
            no_other_keys: NoOtherKeys,
        }
    }
}

impl From<SubscriptionSpec> for UnsubscribeSpec {
    /// An unsubscribe names the same pair a subscribe did; scope and
    /// persistence do not participate in identity.
    fn from(spec: SubscriptionSpec) -> Self {
        Self::new(spec.instrument, spec.kind)
    }
}

/// An opaque handle to an in-flight historical query, minted by the daemon.
///
/// A plain alias rather than a newtype: the client only ever echoes it back to
/// the daemon, so a wrapper would buy no invariant while adding a conversion at
/// every call site.
pub type QueryId = u64;

/// One bounded historical query: an `(instrument, kind)` plus a source-time
/// range.
///
/// Deliberately carries **no** persistence selector — cache policy for queries
/// is the daemon's, configured under `[session] query_persistence`, so a
/// `persistence` key is refused like any other key it does not declare (see
/// [`NoOtherKeys`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct QuerySpec {
    /// The instrument, flattened into the frame.
    #[serde(flatten)]
    pub instrument: Instrument,
    /// The event kind to read.
    pub kind: EventKind,
    /// Inclusive start of the source-time range.
    pub from: Timestamp,
    /// End of the source-time range. Must be `>= from`.
    pub to: Timestamp,
    #[serde(flatten)]
    no_other_keys: NoOtherKeys,
}

impl QuerySpec {
    /// Build a query spec for `(instrument, kind)` over `from..to`.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument to read.
    /// * `kind` - the event kind to read.
    /// * `from` - where the range starts, included.
    /// * `to` - where the range ends, excluded.
    #[must_use]
    pub fn new(instrument: Instrument, kind: EventKind, from: Timestamp, to: Timestamp) -> Self {
        Self {
            instrument,
            kind,
            from,
            to,
            no_other_keys: NoOtherKeys,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{PersistenceCfg, SubscriptionSpec, UnsubscribeSpec};
    use datamancer_core::{BarInterval, EventKind, Instrument, LiveScope, ProviderId, Timestamp};

    fn aapl() -> Instrument {
        Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL")
    }

    #[test]
    fn subscription_spec_round_trips_with_core_text() {
        let json = r#"{"provider":"alpaca","symbol":"AAPL","kind":"bar1m"}"#;
        let spec: SubscriptionSpec = serde_json::from_str(json).unwrap();
        assert_eq!(
            spec,
            SubscriptionSpec::new(aapl(), EventKind::Bar(BarInterval::OneMinute))
        );
        assert_eq!(spec.scope, LiveScope::default());
        assert_eq!(spec.persistence, PersistenceCfg::None);
        let back = serde_json::to_value(&spec).unwrap();
        for key in ["provider", "symbol", "kind"] {
            assert!(back.get(key).is_some(), "{key} missing from {back}");
        }
        assert_eq!(back["kind"], "bar1m");
    }

    #[test]
    fn an_etf_subscription_spec_is_built_without_error() {
        let spy = Instrument::from_static(ProviderId::from_static("alpaca"), "SPY");
        let spec = SubscriptionSpec::new(spy.clone(), EventKind::Trade);
        assert_eq!(spec.instrument, spy);
        let unsub = UnsubscribeSpec::new(spy, EventKind::Trade);
        assert_eq!(UnsubscribeSpec::from(spec), unsub);
    }

    /// `backfill_from` is absent from a pure-live frame and rides as a bare
    /// integer timestamp under `live_backfill`.
    #[test]
    fn backfill_from_is_omitted_when_none_and_carried_under_live_backfill() {
        let live = SubscriptionSpec::new(aapl(), EventKind::Trade);
        let json = serde_json::to_string(&live).unwrap();
        assert!(!json.contains("backfill_from"), "{json}");

        let backfill = live.clone().with_backfill_from(Timestamp(1_000));
        assert_eq!(backfill.scope, LiveScope::backfill(Timestamp(1_000)));
        let json = serde_json::to_string(&backfill).unwrap();
        assert_eq!(
            json,
            r#"{"provider":"alpaca","symbol":"AAPL","kind":"trade","scope":"live_backfill","backfill_from":1000,"persistence":"none"}"#
        );
        let back: SubscriptionSpec = serde_json::from_str(&json).unwrap();
        assert_eq!(back, backfill);
    }

    fn parse_scope(fields: &str) -> Result<LiveScope, serde_json::Error> {
        let frame = format!(r#"{{"provider":"alpaca","symbol":"AAPL","kind":"trade"{fields}}}"#);
        serde_json::from_str::<SubscriptionSpec>(&frame).map(|spec| spec.scope)
    }

    #[test]
    fn scope_fields_parse_to_one_live_scope() {
        let seeded = LiveScope::default();
        let unseeded = LiveScope::unseeded();
        assert_eq!(parse_scope("").unwrap(), seeded);
        assert_eq!(parse_scope(r#","scope":"live""#).unwrap(), seeded);
        assert_eq!(
            parse_scope(r#","scope":"live","backfill_from":null"#).unwrap(),
            seeded
        );
        assert_eq!(parse_scope(r#","seed":null"#).unwrap(), seeded);
        assert_eq!(
            parse_scope(r#","scope":"live","seed":true"#).unwrap(),
            seeded
        );
        assert_eq!(parse_scope(r#","seed":false"#).unwrap(), unseeded);
        assert_eq!(
            parse_scope(r#","scope":"live","seed":false"#).unwrap(),
            unseeded
        );
        assert_eq!(
            parse_scope(r#","scope":"live_backfill","backfill_from":7"#).unwrap(),
            LiveScope::backfill(Timestamp(7))
        );
        assert_eq!(
            parse_scope(r#","scope":"live_backfill","backfill_from":7,"seed":null"#).unwrap(),
            LiveScope::backfill(Timestamp(7))
        );
    }

    #[test]
    fn seed_is_written_only_when_false() {
        let spec = SubscriptionSpec::new(aapl(), EventKind::Trade);
        let wire = serde_json::to_string(&spec).unwrap();
        assert!(wire.contains(r#""scope":"live","persistence""#), "{wire}");
        let wire = serde_json::to_string(&spec.clone().without_seed()).unwrap();
        assert!(wire.contains(r#""scope":"live","seed":false"#), "{wire}");
        let wire = serde_json::to_string(&spec.with_backfill_from(Timestamp(7))).unwrap();
        assert!(!wire.contains("seed"), "{wire}");
    }

    #[test]
    fn with_backfill_from_and_without_seed_commute_on_a_backfill() {
        let spec = SubscriptionSpec::new(aapl(), EventKind::Trade);
        let backfill = LiveScope::backfill(Timestamp(7));
        assert_eq!(
            spec.clone()
                .without_seed()
                .with_backfill_from(Timestamp(7))
                .scope,
            backfill
        );
        assert_eq!(
            spec.clone()
                .with_backfill_from(Timestamp(7))
                .without_seed()
                .scope,
            backfill
        );
        assert_eq!(spec.without_seed().scope, LiveScope::unseeded());
    }

    #[test]
    fn a_disagreeing_scope_pair_does_not_parse() {
        for fields in [
            r#","scope":"live_backfill""#,
            r#","scope":"live_backfill","backfill_from":null"#,
        ] {
            let err = parse_scope(fields).unwrap_err().to_string();
            assert!(
                err.contains("scope live_backfill requires backfill_from"),
                "{err}"
            );
        }
        for fields in [
            r#","scope":"live","backfill_from":7"#,
            r#","backfill_from":7"#,
        ] {
            let err = parse_scope(fields).unwrap_err().to_string();
            assert!(
                err.contains("backfill_from requires scope live_backfill"),
                "{err}"
            );
        }
        for fields in [
            r#","scope":"live_backfill","backfill_from":7,"seed":true"#,
            r#","scope":"live_backfill","backfill_from":7,"seed":false"#,
        ] {
            let err = parse_scope(fields).unwrap_err().to_string();
            assert!(err.contains("seed requires scope live"), "{err}");
        }
    }

    /// Every spec refuses a key it does not declare through its own
    /// `Deserialize`, flattened instrument and all: a stale `asset_class`
    /// and a misspelling alike.
    #[test]
    fn every_spec_refuses_an_unknown_key_on_its_own() {
        use super::QuerySpec;
        let base = r#""provider":"alpaca","symbol":"AAPL","kind":"bar1d""#;
        for extra in [r#","asset_class":"equity""#, r#","bogus":1"#] {
            let sub = format!("{{{base}{extra}}}");
            let err = serde_json::from_str::<SubscriptionSpec>(&sub).expect_err(&sub);
            assert!(err.to_string().contains("unknown field"), "{sub}: {err}");
            let err = serde_json::from_str::<UnsubscribeSpec>(&sub).expect_err(&sub);
            assert!(err.to_string().contains("unknown field"), "{sub}: {err}");
            let query = format!(r#"{{{base},"from":1,"to":2{extra}}}"#);
            let err = serde_json::from_str::<QuerySpec>(&query).expect_err(&query);
            assert!(err.to_string().contains("unknown field"), "{query}: {err}");
        }
    }

    /// The declared spellings of a scope still read: a null `backfill_from`
    /// and any `seed` are the scope's own keys.
    #[test]
    fn a_spec_accepts_every_declared_scope_key() {
        for fields in [
            r#","seed":true"#,
            r#","seed":null"#,
            r#","backfill_from":null"#,
            r#","persistence":"cached""#,
        ] {
            parse_scope(fields).unwrap_or_else(|e| panic!("{fields}: {e}"));
        }
    }

    mod query_spec_tests {
        use super::super::QuerySpec;
        use super::aapl;
        use datamancer_core::{BarInterval, EventKind, Timestamp};

        #[test]
        fn query_spec_round_trips_with_bare_integer_timestamps() {
            let spec = QuerySpec::new(
                aapl(),
                EventKind::Bar(BarInterval::OneDay),
                Timestamp(1_000),
                Timestamp(2_000),
            );
            let json = serde_json::to_string(&spec).expect("serialize");
            assert_eq!(
                json,
                r#"{"provider":"alpaca","symbol":"AAPL","kind":"bar1d","from":1000,"to":2000}"#
            );
            let back: QuerySpec = serde_json::from_str(&json).expect("deserialize");
            assert_eq!(back, spec);
        }
    }
}
