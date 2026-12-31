//! The control-surface protocol: newline-delimited JSON over a Unix-domain
//! socket.
//!
//! The wire vocabulary (`Request`/`Reply`, `SubscriptionSpec`, the stable
//! error `codes` table) lives in `datamancer-client` so other client
//! libraries can share it; this module re-exports it under its historical
//! path plus the daemon-side glue that needs the orchestrator's `datamancer`
//! crate (mapping a library error to a stable code, building an error
//! `Reply`).

pub use datamancer_client::codes::{Code, Refusal, Verdict};
pub use datamancer_client::protocol::control::{Push, Reply, Request, RequestFrame, RequestId};
pub use datamancer_client::spec::SubscriptionSpec;

/// Map a library [`datamancer::Error`] to a stable JSON error code.
#[must_use]
pub fn error_code(err: &datamancer::Error) -> Code {
    use datamancer::Error;
    match err {
        Error::UnsupportedEventKind { .. } => Code::UnsupportedEventKind,
        Error::PersistenceRequired => Code::PersistenceRequired,
        Error::BackfillFromNotInPast { .. } => Code::BackfillNotInPast,
        Error::BackfillTooOld { .. } => Code::BackfillTooOld,
        Error::DuplicateSubscription { .. } => Code::DuplicateSubscription,
        Error::NotSubscribed { .. } => Code::NotSubscribed,
        Error::UnknownProvider(_) => Code::UnknownProvider,
        Error::InvertedRange { .. } => Code::BadRequest,
        Error::ProviderDisabled { .. } => Code::ProviderDisabled,
        Error::SessionClosed => Code::SessionClosed,
        Error::SessionBusy => Code::SessionBusy,
        Error::EventsAlreadyTaken => Code::EventsAlreadyTaken,
        Error::Storage(_) => Code::Storage,
        Error::Config(_) => Code::Config,
        Error::SubscriptionDiffers { .. } => Code::SubscriptionDiffers,
        Error::PairClosed { .. } => Code::PairClosed,
        Error::TeardownPending { .. } => Code::TeardownPending,
        Error::Unauthenticated { .. } => Code::Unauthenticated,
        Error::ProviderRefused { .. } => Code::ProviderRefused,
        Error::Provider { .. } | Error::Io(_) => Code::Provider,
        // A per-instrument lookup answers its provider's error's code; the
        // message names the instrument.
        Error::InstrumentLookup { source, .. } => error_code(source),
        // `Error` is `#[non_exhaustive]`; any future variant maps to internal.
        _ => Code::Internal,
    }
}

/// A library error's reply message: its display, then each error in its
/// [`source`](std::error::Error::source) chain, joined by `": "` (a failed
/// capabilities lookup reads `lookup of alpaca:AAPL failed: provider alpaca:
/// …`).
#[must_use]
pub fn error_message(err: &datamancer::Error) -> String {
    let mut message = err.to_string();
    let mut source = std::error::Error::source(err);
    while let Some(e) = source {
        message.push_str(": ");
        message.push_str(&e.to_string());
        source = e.source();
    }
    message
}

/// The verdict the daemon states with `code` wherever the operation does not
/// call for another. "Already so" is never stated here: it is a fact about
/// one operation, and that operation states it ([`subscribe_refused`],
/// [`unsubscribe_refusal`], `cancel-query`).
#[must_use]
pub fn verdict(code: Code) -> Verdict {
    match code {
        Code::SessionClosed | Code::ShuttingDown | Code::EventsAlreadyTaken => Verdict::Relink,
        Code::PairClosed
        | Code::TeardownPending
        | Code::SessionBusy
        | Code::ServiceCapExceeded
        // Providers that cannot tell a refusal for good from a fault report
        // both as `provider`, so a caller retries. One that can tell them
        // apart reports the refusal for good as `provider_refused`.
        | Code::Provider
        | Code::Storage
        | Code::Internal
        | Code::CredentialBackendUnavailable
        | Code::DuplicateClient
        | Code::TimedOut => Verdict::Later,
        _ => Verdict::Refused,
    }
}

/// A refusal with `code`, the verdict [`verdict`] gives that code, and
/// `message`.
#[must_use]
pub fn refusal(code: Code, message: impl Into<String>) -> Refusal {
    Refusal::new(code, verdict(code), message)
}

/// The reply carrying [`refusal`]`(code, message)`.
#[must_use]
pub fn refuse(code: Code, message: impl Into<String>) -> Reply {
    Reply::refused(refusal(code, message))
}

/// The refusal of a request whose outcome the daemon lost, so it may or may
/// not have been carried out: `internal` with the verdict `relink`, since the
/// connection it came on ends with it (see [`is_outcome_unknown`]).
#[must_use]
pub fn outcome_unknown(message: impl Into<String>) -> Reply {
    Reply::refused(Refusal::new(Code::Internal, Verdict::Relink, message))
}

/// Whether `reply` is an [`outcome_unknown`] refusal, after which its
/// connection ends.
#[must_use]
pub fn is_outcome_unknown(reply: &Reply) -> bool {
    reply.code() == Some(Code::Internal) && reply.verdict() == Some(Verdict::Relink)
}

/// A library error as a refusal: its code, that code's verdict, and its
/// message (see [`error_message`]).
#[must_use]
pub fn refusal_from_library_error(err: &datamancer::Error) -> Refusal {
    refusal(error_code(err), error_message(err))
}

/// A refusal reply derived from a library error, for any operation.
#[must_use]
pub fn reply_from_library_error(err: &datamancer::Error) -> Reply {
    Reply::refused(refusal_from_library_error(err))
}

/// The reply to a `subscribe` the session refused. A subscribe of a pair
/// held as asked is "already so", and says what the held subscription opened.
#[must_use]
pub fn subscribe_refused(err: &datamancer::Error) -> Reply {
    match err {
        datamancer::Error::DuplicateSubscription { held, .. } => {
            Reply::already_subscribed(error_message(err), *held)
        }
        _ => reply_from_library_error(err),
    }
}

/// The refusal of an `unsubscribe` the session refused. An unsubscribe of a
/// pair not held is "already so".
#[must_use]
pub fn unsubscribe_refusal(err: &datamancer::Error) -> Refusal {
    match err {
        datamancer::Error::NotSubscribed { .. } => {
            Refusal::new(Code::NotSubscribed, Verdict::AlreadySo, error_message(err))
        }
        _ => refusal_from_library_error(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscribe_error_maps_to_json_code() {
        use datamancer::{Error, EventKind, Instrument, ProviderId};
        let inst = Instrument::from_static(ProviderId::from_static("alpaca-crypto"), "BTC/USD");

        assert_eq!(
            error_code(&Error::UnsupportedEventKind {
                instrument: inst.clone(),
                kind: EventKind::Trade,
                surface: datamancer::Surface::History,
            }),
            Code::UnsupportedEventKind
        );
        assert_eq!(
            error_code(&Error::PersistenceRequired),
            Code::PersistenceRequired
        );
        assert_eq!(error_code(&Error::SessionBusy), Code::SessionBusy);
        assert_eq!(
            error_code(&Error::BackfillFromNotInPast {
                from: datamancer::Timestamp(2),
                edge: datamancer::Timestamp(1),
            }),
            Code::BackfillNotInPast
        );
        assert_eq!(
            error_code(&Error::BackfillTooOld {
                from: datamancer::Timestamp(0),
                oldest: datamancer::Timestamp(1),
            }),
            Code::BackfillTooOld
        );
        assert_eq!(
            error_code(&Error::InvertedRange {
                from: datamancer::Timestamp(2),
                to: datamancer::Timestamp(1),
            }),
            Code::BadRequest
        );
        assert_eq!(
            error_code(&Error::DuplicateSubscription {
                instrument: inst.clone(),
                kind: EventKind::Trade,
                held: datamancer::Subscribed::created(datamancer::LiveScope::live()),
            }),
            Code::DuplicateSubscription
        );
        assert_eq!(
            error_code(&Error::NotSubscribed {
                instrument: inst,
                kind: EventKind::Trade,
            }),
            Code::NotSubscribed
        );
        assert_eq!(
            error_code(&Error::UnknownProvider(ProviderId::from_static("x"))),
            Code::UnknownProvider
        );
        assert_eq!(
            error_code(&Error::ProviderDisabled {
                provider: ProviderId::from_static("x")
            }),
            Code::ProviderDisabled
        );
        assert_eq!(error_code(&Error::SessionClosed), Code::SessionClosed);
        assert_eq!(
            error_code(&Error::EventsAlreadyTaken),
            Code::EventsAlreadyTaken
        );
        assert_eq!(error_code(&Error::Storage("s".into())), Code::Storage);
        assert_eq!(error_code(&Error::Config("c".into())), Code::Config);
        assert_eq!(
            error_code(&Error::Provider {
                provider: ProviderId::from_static("p"),
                message: "m".into()
            }),
            Code::Provider
        );
        // The query's own task ended it, not its provider, and asking again
        // may succeed.
        let interrupted = refusal_from_library_error(&Error::QueryInterrupted {
            message: "m".into(),
            cause: datamancer::Interruption::Cancelled,
        });
        assert_eq!(
            (interrupted.code, interrupted.verdict),
            (Code::Internal, Verdict::Later)
        );
    }

    #[test]
    fn a_subscribes_own_refusals_each_have_a_code() {
        use datamancer::{Error, EventKind, Instrument, ProviderId};
        let provider = ProviderId::from_static("p");
        let instrument = Instrument::from_static(provider.clone(), "BTC/USD");
        let kind = EventKind::Trade;
        for (err, code, verdict) in [
            (
                Error::SubscriptionDiffers {
                    instrument: instrument.clone(),
                    kind,
                },
                Code::SubscriptionDiffers,
                Verdict::Refused,
            ),
            (
                Error::PairClosed {
                    instrument: instrument.clone(),
                    kind,
                },
                Code::PairClosed,
                Verdict::Later,
            ),
            (
                Error::TeardownPending {
                    instrument: instrument.clone(),
                    kind,
                    waited: std::time::Duration::from_secs(30),
                },
                Code::TeardownPending,
                Verdict::Later,
            ),
            (
                Error::Unauthenticated {
                    provider: provider.clone(),
                    message: "m".into(),
                },
                Code::Unauthenticated,
                Verdict::Refused,
            ),
            (
                Error::ProviderRefused {
                    provider: provider.clone(),
                    message: "m".into(),
                },
                Code::ProviderRefused,
                Verdict::Refused,
            ),
            (
                Error::Provider {
                    provider,
                    message: "m".into(),
                },
                Code::Provider,
                Verdict::Later,
            ),
        ] {
            let refusal = refusal_from_library_error(&err);
            assert_eq!((refusal.code, refusal.verdict), (code, verdict), "{err}");
        }
    }

    /// A subscribe of a pair held as asked is answered "already so", with
    /// what the held subscription opened.
    #[test]
    fn a_duplicate_is_already_so_and_says_what_is_held() {
        use datamancer::{Error, EventKind, Instrument, LiveScope, ProviderId, Subscribed};
        let instrument = Instrument::from_static(ProviderId::from_static("p"), "BTC/USD");
        let duplicate = |held| Error::DuplicateSubscription {
            instrument: instrument.clone(),
            kind: EventKind::Trade,
            held,
        };
        let held = Subscribed::joined(LiveScope::unseeded());

        let reply = subscribe_refused(&duplicate(held));
        assert!(!reply.is_ok());
        assert_eq!(reply.code(), Some(Code::DuplicateSubscription));
        assert_eq!(reply.verdict(), Some(Verdict::AlreadySo));
        assert_eq!(reply.subscribed(), Some(held));
        let wire = serde_json::to_value(&reply).expect("ser");
        assert_eq!(wire["code"], "duplicate_subscription");
        assert_eq!(wire["verdict"], "already_so");
    }

    /// "Already so" is stated by the one operation it is true of, never by
    /// the general mapping.
    #[test]
    fn already_so_is_stated_by_its_operation_only() {
        use datamancer::{Error, EventKind, Instrument, LiveScope, ProviderId, Subscribed};
        let instrument = Instrument::from_static(ProviderId::from_static("p"), "BTC/USD");
        let duplicate = Error::DuplicateSubscription {
            instrument: instrument.clone(),
            kind: EventKind::Trade,
            held: Subscribed::created(LiveScope::live()),
        };
        let unheld = Error::NotSubscribed {
            instrument,
            kind: EventKind::Trade,
        };
        for err in [&duplicate, &unheld] {
            assert_eq!(
                refusal_from_library_error(err).verdict,
                Verdict::Refused,
                "{err}"
            );
        }
        assert_eq!(subscribe_refused(&unheld).verdict(), Some(Verdict::Refused));
        assert_eq!(unsubscribe_refusal(&duplicate).verdict, Verdict::Refused);
        let refusal = unsubscribe_refusal(&unheld);
        assert_eq!(
            (refusal.code, refusal.verdict),
            (Code::NotSubscribed, Verdict::AlreadySo)
        );
    }

    #[test]
    fn the_usual_verdict_of_each_code_is_pinned() {
        let relink = [
            Code::SessionClosed,
            Code::ShuttingDown,
            Code::EventsAlreadyTaken,
        ];
        let later = [
            Code::PairClosed,
            Code::TeardownPending,
            Code::SessionBusy,
            Code::ServiceCapExceeded,
            Code::Provider,
            Code::Storage,
            Code::Internal,
            Code::CredentialBackendUnavailable,
            Code::DuplicateClient,
            Code::TimedOut,
        ];
        let refused = [
            Code::DuplicateSubscription,
            Code::NotSubscribed,
            Code::UnknownQuery,
            Code::SubscriptionDiffers,
            Code::Unauthenticated,
            Code::ProviderRefused,
            Code::ConfigChanged,
            Code::KeyUnsendable,
            Code::NotHosted,
            Code::ModeMismatch,
            Code::Hosted,
            Code::UnsupportedEventKind,
            Code::UnknownProvider,
            Code::ProviderDisabled,
            Code::PersistenceRequired,
            Code::Config,
            Code::BackfillNotInPast,
            Code::BackfillTooOld,
            Code::BadRequest,
            Code::UnknownConfigField,
            Code::PermissionDenied,
            Code::IntegrityRejected,
            Code::UnsupportedOnWindows,
            Code::UnsupportedTransport,
            Code::Unknown,
        ];
        let table = [
            (Verdict::Relink, &relink[..]),
            (Verdict::Later, &later[..]),
            (Verdict::Refused, &refused[..]),
        ];
        for (usual, codes) in table {
            for &code in codes {
                assert_eq!(verdict(code), usual, "{code}");
            }
        }
        // A code this table does not name would read `refused` unseen.
        for &code in Code::ALL {
            let named = table
                .iter()
                .filter(|(_, codes)| codes.contains(&code))
                .count();
            assert_eq!(named, 1, "{code} is named {named} times in this test");
        }
    }

    #[test]
    fn a_timed_out_request_may_be_sent_again() {
        assert_eq!(verdict(Code::TimedOut), Verdict::Later);
    }

    #[test]
    fn a_failed_lookup_answers_its_providers_code_and_names_the_instrument() {
        use datamancer::{Error, Instrument, ProviderId};
        let instrument = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");
        for (source, code) in [
            (
                Error::Provider {
                    provider: ProviderId::from_static("alpaca"),
                    message: "Trading client not initialized".into(),
                },
                Code::Provider,
            ),
            (
                Error::ProviderDisabled {
                    provider: ProviderId::from_static("alpaca"),
                },
                Code::ProviderDisabled,
            ),
        ] {
            let source_text = source.to_string();
            let err = Error::InstrumentLookup {
                instrument: instrument.clone(),
                source: Box::new(source),
            };
            assert_eq!(error_code(&err), code);
            assert_eq!(
                error_message(&err),
                format!("lookup of alpaca:AAPL failed: {source_text}")
            );
        }
    }
}
