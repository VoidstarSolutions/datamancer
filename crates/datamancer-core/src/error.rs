//! Error types for datamancer.

use thiserror::Error;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[non_exhaustive]
#[derive(Debug, Error)]
pub enum Error {
    /// A provider id, in configuration or on an instrument, is not registered
    /// with this datamancer instance.
    #[error("unknown provider: {0}")]
    UnknownProvider(crate::ProviderId),

    /// The provider an instrument names lacks a surface the request needs.
    #[error("{instrument} is not served on the {surface} surface for event kind {kind}")]
    UnsupportedEventKind {
        kind: crate::EventKind,
        instrument: crate::Instrument,
        /// Which surface was missing. A backfilling live session requires both
        /// [`crate::Surface::Live`] and [`crate::Surface::History`] from one
        /// provider, so this names the half that failed rather than leaving the
        /// caller to guess.
        surface: crate::Surface,
    },

    /// The requested session configuration requires a persistence layer
    /// (`HistoricalCache` and/or `TapLog`) but none is configured on the
    /// `Datamancer` instance.
    #[error("this configuration requires persistence but none is configured")]
    PersistenceRequired,

    /// The session has already been closed, or, from
    /// [`LiveHandle::unsubscribe`](crate::LiveHandle::unsubscribe) or
    /// [`LiveHandle::close`](crate::LiveHandle::close), the handle or its
    /// provider has.
    #[error("session closed")]
    SessionClosed,

    /// The session already holds as many queued commands as it can; the
    /// command was not queued. Retry once an earlier one has been answered.
    #[error("session has too many commands queued")]
    SessionBusy,

    /// A client session already holds a subscription for `(instrument, kind)`.
    /// Subscribe once per pair; demux is a consumer concern.
    #[error("client already subscribed to {kind} on {instrument}")]
    DuplicateSubscription {
        instrument: crate::Instrument,
        kind: crate::EventKind,
    },

    /// A client session was asked to unsubscribe from a pair it does not hold.
    #[error("client is not subscribed to {kind} on {instrument}")]
    NotSubscribed {
        instrument: crate::Instrument,
        kind: crate::EventKind,
    },

    /// A client's backfill starts before the oldest start it may ask for.
    #[error("backfill_from {from:?} is before the oldest allowed start {oldest:?}")]
    BackfillTooOld {
        /// The requested backfill start.
        from: crate::Timestamp,
        /// The oldest start allowed.
        oldest: crate::Timestamp,
    },

    /// A live backfill was asked to start at or past the live edge. Nothing
    /// lies in `[from, edge)`.
    #[error("backfill_from {from:?} is not before the live edge {edge:?}; nothing to backfill")]
    BackfillFromNotInPast {
        /// The requested backfill start.
        from: crate::Timestamp,
        /// The live edge the request was checked against.
        edge: crate::Timestamp,
    },

    /// The session's event stream has already been taken and is still live.
    /// After the previous `EventStream` is dropped, `take_events` can be called
    /// again.
    #[error("event stream is currently held by another consumer")]
    EventsAlreadyTaken,

    /// A provider-level error surfaced through the unified error path. The
    /// embedded message is provider-defined; structured provider errors should
    /// arrive as in-band [`ControlKind::ProviderError`](crate::ControlKind)
    /// entries instead.
    #[error("provider {provider}: {message}")]
    Provider {
        /// The provider id.
        provider: crate::ProviderId,
        /// Provider-defined detail.
        message: String,
    },

    /// The provider an instrument is addressed to is registered but disabled.
    #[error("provider {provider} is disabled")]
    ProviderDisabled {
        /// The provider id.
        provider: crate::ProviderId,
    },

    /// The provider cannot serve because it has no usable credentials: none
    /// are provisioned, or the ones it has were rejected. Retrying without new
    /// credentials cannot help; the fix is provisioning (for a daemon,
    /// `set-credentials`). Surfaced as [`crate::ProviderState::Unauthenticated`]
    /// when it fails a live open, so a provider that never connected still
    /// reports why.
    #[error("provider {provider}: unauthenticated: {message}")]
    Unauthenticated {
        /// The provider id.
        provider: crate::ProviderId,
        /// Provider-defined detail: which credentials are missing or why
        /// they were rejected.
        message: String,
    },

    /// Looking up one instrument failed: [`source`](std::error::Error::source)
    /// is the error its provider answered, unchanged. Returned by a request
    /// over several instruments, so the caller knows which one failed.
    #[error("lookup of {instrument} failed")]
    InstrumentLookup {
        /// The instrument whose lookup failed.
        instrument: crate::Instrument,
        /// The provider's error.
        source: Box<Error>,
    },

    /// Storage-layer error.
    #[error("storage: {0}")]
    Storage(String),

    /// Configuration error detected at session construction.
    #[error("config: {0}")]
    Config(String),

    /// Generic catch-all for I/O.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

#[cfg(test)]
mod tests {
    use super::Error;
    use crate::{BarInterval, EventKind, Instrument, ProviderId, Surface};

    fn aapl() -> Instrument {
        Instrument::new(ProviderId::from_static("alpaca"), "AAPL").unwrap()
    }

    #[test]
    fn errors_name_an_event_kind_by_its_text() {
        let kind = EventKind::Bar(BarInterval::OneMinute);
        let errors = [
            Error::UnsupportedEventKind {
                kind,
                instrument: aapl(),
                surface: Surface::Live,
            },
            Error::DuplicateSubscription {
                instrument: aapl(),
                kind,
            },
            Error::NotSubscribed {
                instrument: aapl(),
                kind,
            },
        ];
        let texts: Vec<String> = errors.iter().map(ToString::to_string).collect();
        assert_eq!(
            texts,
            [
                "alpaca:AAPL is not served on the live surface for event kind bar1m",
                "client already subscribed to bar1m on alpaca:AAPL",
                "client is not subscribed to bar1m on alpaca:AAPL",
            ]
        );
    }

    #[test]
    fn every_error_naming_an_instrument_names_it_by_its_key() {
        let kind = EventKind::Bar(BarInterval::OneMinute);
        let errors = [
            Error::InstrumentLookup {
                instrument: aapl(),
                source: Box::new(Error::Storage("x".into())),
            },
            Error::UnsupportedEventKind {
                kind,
                instrument: aapl(),
                surface: Surface::Live,
            },
            Error::DuplicateSubscription {
                instrument: aapl(),
                kind,
            },
            Error::NotSubscribed {
                instrument: aapl(),
                kind,
            },
        ];
        for error in &errors {
            assert!(error.to_string().contains(&aapl().key()), "{error}");
        }
    }
}
