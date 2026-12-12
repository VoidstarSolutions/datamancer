//! The control-surface protocol: newline-delimited JSON over a Unix-domain
//! socket.
//!
//! The wire vocabulary (`Request`/`Reply`, `SubscriptionSpec`, the stable
//! error `codes` table) lives in `datamancer-client` so other client
//! libraries can share it; this module re-exports it under its historical
//! path plus the daemon-side glue that needs the orchestrator's `datamancer`
//! crate (mapping a library error to a stable code, building an error
//! `Reply`).

pub use datamancer_client::codes;
pub use datamancer_client::protocol::uds::{Reply, Request};
pub use datamancer_client::spec::SubscriptionSpec;

/// Map a library [`datamancer::Error`] to a stable JSON error code.
#[must_use]
pub fn error_code(err: &datamancer::Error) -> &'static str {
    use datamancer::Error;
    match err {
        Error::UnsupportedEventKind { .. } => codes::UNSUPPORTED_EVENT_KIND,
        Error::PersistenceRequired => codes::PERSISTENCE_REQUIRED,
        Error::BackfillFromNotInPast { .. } => codes::BACKFILL_NOT_IN_PAST,
        Error::BackfillTooOld { .. } => codes::BACKFILL_TOO_OLD,
        Error::DuplicateSubscription { .. } => codes::DUPLICATE_SUBSCRIPTION,
        Error::NotSubscribed { .. } => codes::NOT_SUBSCRIBED,
        Error::UnknownProvider(_) => codes::UNKNOWN_PROVIDER,
        Error::ProviderDisabled { .. } => codes::PROVIDER_DISABLED,
        Error::SessionClosed => codes::SESSION_CLOSED,
        Error::SessionBusy => codes::SESSION_BUSY,
        Error::EventsAlreadyTaken => codes::EVENTS_ALREADY_TAKEN,
        Error::Storage(_) => codes::STORAGE,
        Error::Config(_) => codes::CONFIG,
        Error::Provider { .. } | Error::Unauthenticated { .. } | Error::Io(_) => codes::PROVIDER,
        // A per-instrument lookup answers its provider's error's code; the
        // message names the instrument.
        Error::InstrumentLookup { source, .. } => error_code(source),
        // `Error` is `#[non_exhaustive]`; any future variant maps to internal.
        _ => codes::INTERNAL,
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

/// An error reply derived from a library error (stable code + message, see
/// [`error_message`]).
#[must_use]
pub fn reply_from_library_error(err: &datamancer::Error) -> Reply {
    Reply::error(error_code(err), error_message(err))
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
            codes::UNSUPPORTED_EVENT_KIND
        );
        assert_eq!(
            error_code(&Error::PersistenceRequired),
            codes::PERSISTENCE_REQUIRED
        );
        assert_eq!(error_code(&Error::SessionBusy), codes::SESSION_BUSY);
        assert_eq!(
            error_code(&Error::BackfillFromNotInPast {
                from: datamancer::Timestamp(2),
                edge: datamancer::Timestamp(1),
            }),
            codes::BACKFILL_NOT_IN_PAST
        );
        assert_eq!(
            error_code(&Error::BackfillTooOld {
                from: datamancer::Timestamp(0),
                oldest: datamancer::Timestamp(1),
            }),
            codes::BACKFILL_TOO_OLD
        );
        assert_eq!(
            error_code(&Error::DuplicateSubscription {
                instrument: inst.clone(),
                kind: EventKind::Trade,
                held: datamancer::Subscribed::created(datamancer::LiveScope::live()),
            }),
            codes::DUPLICATE_SUBSCRIPTION
        );
        assert_eq!(
            error_code(&Error::NotSubscribed {
                instrument: inst,
                kind: EventKind::Trade,
            }),
            codes::NOT_SUBSCRIBED
        );
        assert_eq!(
            error_code(&Error::UnknownProvider(ProviderId::from_static("x"))),
            codes::UNKNOWN_PROVIDER
        );
        assert_eq!(
            error_code(&Error::ProviderDisabled {
                provider: ProviderId::from_static("x")
            }),
            codes::PROVIDER_DISABLED
        );
        assert_eq!(error_code(&Error::SessionClosed), codes::SESSION_CLOSED);
        assert_eq!(
            error_code(&Error::EventsAlreadyTaken),
            codes::EVENTS_ALREADY_TAKEN
        );
        assert_eq!(error_code(&Error::Storage("s".into())), codes::STORAGE);
        assert_eq!(error_code(&Error::Config("c".into())), codes::CONFIG);
        assert_eq!(
            error_code(&Error::Provider {
                provider: ProviderId::from_static("p"),
                message: "m".into()
            }),
            codes::PROVIDER
        );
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
                codes::PROVIDER,
            ),
            (
                Error::ProviderDisabled {
                    provider: ProviderId::from_static("alpaca"),
                },
                codes::PROVIDER_DISABLED,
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
