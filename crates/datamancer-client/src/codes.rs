//! The stable codes a refusal carries in
//! [`Reply::code`](crate::protocol::control::Reply::code). Their
//! text is an operator-facing contract; changing one is a breaking change and
//! is regression-guarded in tests.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Declares [`Code`] from one list of variants and their wire texts, so the
/// enum, [`Code::ALL`] and [`Code::as_str`] cannot fall out of step.
macro_rules! codes {
    ($( $(#[$meta:meta])* $variant:ident => $text:literal, )*) => {
        /// Why the daemon, or the client itself, refused a request. On the
        /// wire it is its text, [`Code::as_str`].
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[non_exhaustive]
        pub enum Code {
            $( $(#[$meta])* #[serde(rename = $text)] $variant, )*
            /// A code this build does not know: a later daemon's.
            #[serde(other, rename = "unknown")]
            Unknown,
        }

        impl Code {
            /// Every code this build knows, [`Unknown`](Self::Unknown) left
            /// out: what a table over the codes walks to show it names each
            /// one.
            pub const ALL: &[Code] = &[$( Code::$variant, )*];

            /// The code's wire text. [`Code::Unknown`] reads `unknown`, which
            /// no daemon sends.
            #[must_use]
            pub const fn as_str(self) -> &'static str {
                match self {
                    $( Self::$variant => $text, )*
                    Self::Unknown => "unknown",
                }
            }
        }
    };
}

codes! {
    /// The named provider does not serve the requested `(instrument, kind)`.
    UnsupportedEventKind => "unsupported_event_kind",
    /// The requested persistence preset requires a backend that is not
    /// configured.
    PersistenceRequired => "persistence_required",
    /// A live backfill would start at or past the live edge.
    BackfillNotInPast => "backfill_not_in_past",
    /// A live backfill would start before the oldest start a client may ask for.
    BackfillTooOld => "backfill_too_old",
    /// The client already holds this subscription, asked for as it is asked
    /// for now. Held with another scope or persistence, it is
    /// [`SubscriptionDiffers`](Self::SubscriptionDiffers).
    DuplicateSubscription => "duplicate_subscription",
    /// The client is not subscribed to this pair.
    NotSubscribed => "not_subscribed",
    /// A referenced provider id is not registered.
    UnknownProvider => "unknown_provider",
    /// The underlying session has shut down.
    SessionClosed => "session_closed",
    /// The client's session has no room for the request, or is still
    /// answering its last
    /// [`Request::WatchHealth`](crate::protocol::control::Request::WatchHealth).
    /// The request was not taken; retry later.
    /// [`datamancer_core::Error::SessionBusy`] gives the causes of a session
    /// without room and when each clears.
    SessionBusy => "session_busy",
    /// The event stream is already held.
    EventsAlreadyTaken => "events_already_taken",
    /// A storage-layer error.
    Storage => "storage",
    /// One of several faults, told apart by the request that was refused:
    ///
    /// - a library configuration error at session construction (two
    ///   providers registered under one id);
    /// - on `set-mode`, a mode file the daemon could not write;
    /// - on the daemon web UI's `/api/config` only, which a
    ///   [`Client`](crate::Client) does not receive: a config the daemon will
    ///   not accept (`422`), or a failure of the daemon's own, such as a
    ///   config file it could not read, parse or write (`500`).
    Config => "config",
    /// A provider or I/O fault, or a refusal by a provider that cannot tell
    /// the two apart. A refusal known to be for good is
    /// [`ProviderRefused`](Self::ProviderRefused).
    Provider => "provider",
    /// The named provider is registered but disabled.
    ProviderDisabled => "provider_disabled",
    /// A `hello` named a client that a live session already has.
    DuplicateClient => "duplicate_client",
    /// A daemon-wide cap would be exceeded: `max_clients` by this `hello`
    /// (live sessions plus ended ones still holding their slots), or the query
    /// cap by this `open-query`.
    ServiceCapExceeded => "service_cap_exceeded",
    /// The request was malformed or named an unsupported op, came before the
    /// `hello` it needs, or is one the daemon takes from no client: too long, or
    /// a `hello` under a name not allowed on its connection. A client of this
    /// crate refuses the last two itself.
    BadRequest => "bad_request",
    /// The daemon is shutting down and is no longer accepting requests.
    ShuttingDown => "shutting_down",
    /// An unexpected internal error.
    ///
    /// With [`Verdict::Relink`] the daemon lost the request's answer, and the
    /// request may or may not have been carried out. Connect again, and send
    /// it again:
    ///
    /// - a subscription or a query ended with its session, so open it again;
    /// - a change to the stored credentials, a provider's config or the mode
    ///   sets one whole value, over whatever another client has set since, so
    ///   repeating it is safe, and once it is answered `ok` the change is both
    ///   stored and running.
    ///
    /// Reading such a change back does not settle it, since it can be stored
    /// and not running:
    /// [`Request::GetCredentials`](crate::protocol::control::Request::GetCredentials)
    /// answers the stored value, and
    /// [`Request::GetConfig`](crate::protocol::control::Request::GetConfig) and the
    /// `switch` that [`Request::Ping`](crate::protocol::control::Request::Ping) and
    /// [`Request::Health`](crate::protocol::control::Request::Health) report are
    /// the running one.
    ///
    /// With [`Verdict::Later`] the connection goes on, and the same request
    /// may be sent again. A
    /// [`Request::Snapshot`](crate::protocol::control::Request::Snapshot) or
    /// [`Request::GetCredentials`](crate::protocol::control::Request::GetCredentials)
    /// whose read ended without a result is refused so, since it changed
    /// nothing.
    Internal => "internal",
    /// The credential-store backend failed or is unavailable.
    CredentialBackendUnavailable => "credential_backend_unavailable",
    /// The op is answered only to the daemon's owner, or is not answered to a
    /// remote peer.
    PermissionDenied => "permission_denied",
    /// A configure-provider payload carried a field the provider's config
    /// section does not define, or a `provision` an option the brokerage does
    /// not have.
    UnknownConfigField => "unknown_config_field",
    /// The connected process is not at Medium integrity, so the control channel
    /// refuses it (Windows only).
    IntegrityRejected => "integrity_rejected",
    /// The requested op is not available on Windows. Returned for a
    /// `hello` on the control pipe (the iceoryx2 same-host data flow): on
    /// Windows that pipe is the admin surface only and data rides the
    /// WS-loopback transport.
    UnsupportedOnWindows => "unsupported_on_windows",
    /// `cancel-query` named a query id the daemon does not have in flight (already
    /// completed, already cancelled, or never issued).
    UnknownQuery => "unknown_query",
    /// The op is not available on this transport: historical queries over
    /// WebSocket, which the daemon refuses there and the WebSocket client does
    /// not ask for.
    UnsupportedTransport => "unsupported_transport",
    /// The pair's shared session tore down under the subscribe; nothing was
    /// subscribed and the client's session stands.
    PairClosed => "pair_closed",
    /// The pair's previous session was still tearing down when the subscribe's
    /// wait for it ran out.
    TeardownPending => "teardown_pending",
    /// The client holds this pair with another scope or persistence.
    SubscriptionDiffers => "subscription_differs",
    /// The provider has no usable credentials: none are stored, or the stored
    /// ones were rejected.
    Unauthenticated => "unauthenticated",
    /// The provider refused the request for good, such as a symbol it does not
    /// list.
    ProviderRefused => "provider_refused",
    /// A whole-config save was not made from the config as it now stands:
    /// its tag names no current revision (another write was accepted since,
    /// the daemon restarted, or the tag is not the strong `ETag` this daemon
    /// issued), or it keeps a secret the config file no longer holds (a hand
    /// edit, which moves no revision, removed it). Nothing was written; read
    /// the config again and make the change on it, secrets included, naming
    /// its `ETag`. Sent only by the daemon web UI's `PUT /api/config`, never
    /// on the control socket, so a [`Client`](crate::Client) does not receive
    /// it.
    ConfigChanged => "config_changed",
    /// `set-credentials` or `provision` was given a key `check-credentials`
    /// would answer
    /// [`key_unsendable`](crate::protocol::control::CheckCode::KeyUnsendable) for
    /// (the rule is stated in the daemon's control protocol). Nothing was
    /// stored or applied; pasting the key again may fix it.
    KeyUnsendable => "key_unsendable",
    /// `provision` was sent to a daemon started without `--hosted`, whose owner
    /// sets its mode and keys instead.
    NotHosted => "not_hosted",
    /// `provision` named another mode than the one the daemon already runs in.
    /// Nothing changed; restart the daemon to change mode.
    ModeMismatch => "mode_mismatch",
    /// The daemon was started with `--hosted`, so its launcher alone sets its
    /// mode, keys and providers, with `provision`. The daemon web UI refuses a
    /// config save that changes a provider section with it too.
    Hosted => "hosted",
    /// The request had no answer within the `answer_within_ms` the daemon
    /// states in its `hello` reply. One not started is not carried out, and a
    /// subscribe or a query is undone. An unsubscribe, a `cancel-query`, a
    /// `close`, or a credential, config or mode write already under way may
    /// still take effect.
    TimedOut => "timed_out",
}

/// What a refusal calls for. The daemon decides it for each operation and
/// code and states it in the reply, so a caller acts on the verdict it
/// received and need not know every code.
///
/// The set is closed: a verdict a later daemon adds reads
/// [`Refused`](Self::Refused) here, and a build that knows it is a new
/// version of this crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    /// The state asked for already holds. A caller may treat it as success.
    AlreadySo,
    /// This session is finished; connect again. With [`Code::Internal`] the
    /// request may have been carried out all the same: that code says what
    /// to do then.
    Relink,
    /// The same request may succeed later, unchanged.
    Later,
    /// The same request will be refused again by this daemon as it is now.
    /// Also what an unknown or absent verdict reads as.
    #[default]
    #[serde(other)]
    Refused,
}

impl Verdict {
    /// The verdict's wire text.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AlreadySo => "already_so",
            Self::Relink => "relink",
            Self::Later => "later",
            Self::Refused => "refused",
        }
    }
}

impl fmt::Display for Verdict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A refused request: why, what it calls for, and the detail for a person.
///
/// It is read from a reply's own fields ([`Reply::into_result`](crate::protocol::control::Reply::into_result));
/// it has no wire form of its own.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    /// [`Code::Unknown`] for a code this build does not know.
    pub code: Code,
    /// What the refusal calls for.
    pub verdict: Verdict,
    /// Detail for a person; never parsed.
    pub message: String,
}

impl Refusal {
    /// A refusal with this code, verdict and message.
    #[must_use]
    pub fn new(code: Code, verdict: Verdict, message: impl Into<String>) -> Self {
        Self {
            code,
            verdict,
            message: message.into(),
        }
    }
}

impl std::error::Error for Refusal {}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({}): {}", self.code, self.verdict, self.message)
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_code_is_its_text_on_the_wire_both_ways() {
        for &code in Code::ALL {
            let text = serde_json::to_value(code).expect("serializes");
            assert_eq!(text, serde_json::json!(code.as_str()));
            assert_eq!(code.to_string(), code.as_str());
            let back: Code = serde_json::from_value(text).expect("parses");
            assert_eq!(back, code);
        }
    }

    #[test]
    fn a_code_this_build_does_not_know_reads_as_unknown() {
        let code: Code = serde_json::from_value(serde_json::json!("from_a_later_daemon"))
            .expect("an unknown code still parses");
        assert_eq!(code, Code::Unknown);
    }

    #[test]
    fn the_wire_text_of_each_code_is_pinned() {
        let texts: Vec<&str> = Code::ALL.iter().map(|c| c.as_str()).collect();
        assert_eq!(
            texts,
            [
                "unsupported_event_kind",
                "persistence_required",
                "backfill_not_in_past",
                "backfill_too_old",
                "duplicate_subscription",
                "not_subscribed",
                "unknown_provider",
                "session_closed",
                "session_busy",
                "events_already_taken",
                "storage",
                "config",
                "provider",
                "provider_disabled",
                "duplicate_client",
                "service_cap_exceeded",
                "bad_request",
                "shutting_down",
                "internal",
                "credential_backend_unavailable",
                "permission_denied",
                "unknown_config_field",
                "integrity_rejected",
                "unsupported_on_windows",
                "unknown_query",
                "unsupported_transport",
                "pair_closed",
                "teardown_pending",
                "subscription_differs",
                "unauthenticated",
                "provider_refused",
                "config_changed",
                "key_unsendable",
                "not_hosted",
                "mode_mismatch",
                "hosted",
                "timed_out",
            ]
        );
    }

    #[test]
    fn a_verdict_is_its_text_and_an_unknown_or_absent_one_reads_refused() {
        for (verdict, text) in [
            (Verdict::AlreadySo, "already_so"),
            (Verdict::Relink, "relink"),
            (Verdict::Later, "later"),
            (Verdict::Refused, "refused"),
        ] {
            assert_eq!(
                serde_json::to_value(verdict).expect("ser"),
                serde_json::json!(text)
            );
            assert_eq!(verdict.to_string(), text);
        }
        let later_daemons: Verdict =
            serde_json::from_value(serde_json::json!("ask_someone_else")).expect("parses");
        assert_eq!(later_daemons, Verdict::Refused);
    }

    #[test]
    fn a_refusal_reads_as_its_code_its_verdict_and_its_message() {
        let refusal = Refusal::new(Code::SessionBusy, Verdict::Later, "queue full");
        assert_eq!(refusal.to_string(), "session_busy (later): queue full");
    }
}
