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

    /// The session has already been closed.
    #[error("session closed")]
    SessionClosed,

    /// The session has no room for the command, which is not run. Either:
    ///
    /// - **Too many commands wait.** The session's command queue is full, or
    ///   the command names a pair being opened and as many commands as the
    ///   session can hold already wait behind its opens.
    /// - **Too many opens are in flight.** The command is a subscribe, and
    ///   the session is already opening as many pairs as it can.
    ///
    /// The same command can be retried: shortly after, when the command queue
    /// was full; once a command waiting behind an open has been answered,
    /// when too many waited there; once an open of the session has finished,
    /// when too many were in flight.
    #[error("session has too many commands queued or opens in flight")]
    SessionBusy,

    /// A client session already holds this subscription and asked for it as
    /// it is asked for now. A pair it asked for with another scope or
    /// persistence is [`SubscriptionDiffers`](Self::SubscriptionDiffers).
    /// The comparison is with what the client asked, not with the pair's
    /// session: a session's persistence is shared by all on it, so it can
    /// differ from what a joiner asked or be changed by another holder.
    #[error("client already subscribed to {kind} on {instrument}")]
    DuplicateSubscription {
        instrument: crate::Instrument,
        kind: crate::EventKind,
        /// What the held subscription opened.
        held: crate::Subscribed,
    },
    /// A client session holds `(instrument, kind)` with a scope or
    /// persistence other than the one asked for. The held subscription is
    /// unchanged; unsubscribe first to change it.
    #[error("client holds {kind} on {instrument} with another scope or persistence")]
    SubscriptionDiffers {
        /// The instrument of the pair asked for.
        instrument: crate::Instrument,
        /// The kind of the pair asked for.
        kind: crate::EventKind,
    },
    /// The pair's shared session tore down each time this subscribe went to
    /// join it. Nothing was subscribed and the client's own session is unaffected;
    /// the same subscribe can be retried.
    #[error("the shared session for {kind} on {instrument} has closed")]
    PairClosed {
        /// The instrument of the pair asked for.
        instrument: crate::Instrument,
        /// The kind of the pair asked for.
        kind: crate::EventKind,
    },
    /// The pair's previous session was still tearing down when the wait for
    /// it ran out. Nothing was subscribed; the same subscribe can be retried.
    #[error(
        "the previous session for {kind} on {instrument} is still tearing down after {} s",
        waited.as_secs()
    )]
    TeardownPending {
        /// The instrument of the pair asked for.
        instrument: crate::Instrument,
        /// The kind of the pair asked for.
        kind: crate::EventKind,
        /// How long the subscribe waited.
        waited: std::time::Duration,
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

    /// A bounded range was asked for with its start after its end.
    #[error("range start {from:?} is after its end {to:?}")]
    InvertedRange {
        /// The requested start of the range.
        from: crate::Timestamp,
        /// The requested end of the range.
        to: crate::Timestamp,
    },

    /// A bounded read ended through no answer of its provider's: the read's
    /// own task stopped before it finished, as `cause` says. The events before
    /// this are a prefix of the range.
    ///
    /// It does not say that events are missing. A task that delivered its last
    /// event and was then stopped before it finished its own work, such as
    /// storing to the cache, ends this way too.
    #[error("query interrupted: {message}")]
    QueryInterrupted {
        /// What ended the task.
        message: String,
        /// Which way the task ended.
        cause: Interruption,
    },

    /// The session's event stream has already been taken and is still live.
    /// After the previous `EventStream` is dropped, `take_events` can be called
    /// again.
    #[error("event stream is currently held by another consumer")]
    EventsAlreadyTaken,

    /// A provider-level fault surfaced through the unified error path: the
    /// same request may succeed later. A provider that can tell a permanent
    /// refusal from a fault reports the refusal as
    /// [`ProviderRefused`](Self::ProviderRefused); one that cannot reports
    /// both as this, so a retry should be bounded. The embedded message is
    /// provider-defined; an error a live provider reports on its own is a
    /// [`ProviderNotice`](crate::ProviderNotice) of the provider's health
    /// instead.
    #[error("provider {provider}: {message}")]
    Provider {
        /// The provider id.
        provider: crate::ProviderId,
        /// Provider-defined detail.
        message: String,
    },

    /// The provider refused the request for good: as it is now it will refuse
    /// the same request again, such as a symbol it does not list or a symbol
    /// not in its canonical spelling. A fault that a retry may clear is
    /// [`Provider`](Self::Provider).
    #[error("provider {provider} refused: {message}")]
    ProviderRefused {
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

/// How the task of an [`Error::QueryInterrupted`] ended.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Interruption {
    /// The task panicked: a defect, likely to recur, so bound retries.
    Panicked,
    /// The task's runtime went away, or its fetch was cancelled with it; asking again is safe.
    Cancelled,
}

/// Why [`Provider::start_live`](crate::Provider::start_live) started no live
/// session. Each variant says what its caller may do, so which one a provider
/// returns matters. Each is one of [`SubscribeError`]'s, and a caller widens
/// it as a [`SubscribeError`]: its `From` impl maps each to its namesake there,
/// and [`SubscribeError::into_error`] to its namesake in [`Error`](enum@Error).
///
/// It names no provider: its caller reached the provider that returned it,
/// and names that provider when it widens it into an [`Error`](enum@Error).
#[non_exhaustive]
#[derive(Debug, Clone, Error)]
pub enum StartError {
    /// The provider refuses to start for good: as it is now it will refuse
    /// again.
    #[error("refused: {message}")]
    ProviderRefused {
        /// Provider-defined detail.
        message: String,
    },
    /// A fault a retry may clear.
    #[error("{message}")]
    Provider {
        /// Provider-defined detail.
        message: String,
    },
    /// The provider has no usable credentials.
    #[error("unauthenticated: {message}")]
    Unauthenticated {
        /// Provider-defined detail: which credentials are missing or why
        /// they were rejected.
        message: String,
    },
    /// The provider is disabled.
    #[error("disabled")]
    ProviderDisabled,
}

impl From<StartError> for SubscribeError {
    fn from(error: StartError) -> Self {
        match error {
            StartError::ProviderRefused { message } => Self::ProviderRefused { message },
            StartError::Provider { message } => Self::Provider { message },
            StartError::Unauthenticated { message } => Self::Unauthenticated { message },
            StartError::ProviderDisabled => Self::ProviderDisabled,
        }
    }
}

/// Why [`LiveHandle::subscribe`](crate::LiveHandle::subscribe) refused a
/// pair. Each variant says what its caller may do, so which one a provider
/// returns matters; [`into_error`](Self::into_error) maps each to its
/// namesake in [`Error`](enum@Error).
///
/// It names no provider and no pair: its caller asked the provider that
/// returned it for the pair, and names both when it widens it into an
/// [`Error`](enum@Error).
#[non_exhaustive]
#[derive(Debug, Clone, Error)]
pub enum SubscribeError {
    /// The provider refuses the pair for good, such as a symbol it does not
    /// list.
    #[error("refused: {message}")]
    ProviderRefused {
        /// Provider-defined detail.
        message: String,
    },
    /// A fault a retry may clear, the provider behind the handle having
    /// already gone among them.
    #[error("{message}")]
    Provider {
        /// Provider-defined detail.
        message: String,
    },
    /// The provider has no usable credentials.
    #[error("unauthenticated: {message}")]
    Unauthenticated {
        /// Provider-defined detail: which credentials are missing or why
        /// they were rejected.
        message: String,
    },
    /// The provider is disabled.
    #[error("disabled")]
    ProviderDisabled,
    /// The provider does not serve the pair's kind live: the answer to a
    /// kind its [`Provider::supports`](crate::Provider::supports) answered
    /// `false` for [`Surface::Live`](crate::Surface::Live). A caller that asks
    /// `supports` first never gets one from a provider that keeps its promise.
    /// Its [`Error`](enum@Error) namesake names the pair and the live surface.
    #[error("not served on the live surface for this event kind")]
    UnsupportedEventKind,
}

impl SubscribeError {
    /// The [`Error`](enum@Error) namesake of this refusal of `subscription`,
    /// naming the provider its instrument names, which returned it.
    ///
    /// # Arguments
    ///
    /// * `subscription` - the subscription the provider refused. Its
    ///   instrument names the provider in the error and, for
    ///   [`SubscribeError::UnsupportedEventKind`], the pair.
    #[must_use]
    pub fn into_error(self, subscription: &crate::SubscriptionRef) -> Error {
        let crate::SubscriptionRef { instrument, kind } = subscription;
        let provider = instrument.provider().clone();
        match self {
            Self::ProviderRefused { message } => Error::ProviderRefused { provider, message },
            Self::Provider { message } => Error::Provider { provider, message },
            Self::Unauthenticated { message } => Error::Unauthenticated { provider, message },
            Self::ProviderDisabled => Error::ProviderDisabled { provider },
            Self::UnsupportedEventKind => Error::UnsupportedEventKind {
                kind: *kind,
                instrument: instrument.clone(),
                surface: crate::Surface::Live,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Error, StartError, SubscribeError};
    use crate::{BarInterval, EventKind, Instrument, ProviderId, SubscriptionRef, Surface};

    /// A live subscribe's unsupported kind is the live surface's, as its
    /// text says.
    #[test]
    fn a_subscribes_unsupported_kind_is_the_live_surfaces() {
        let refused = SubscribeError::UnsupportedEventKind;
        assert_eq!(
            refused.to_string(),
            "not served on the live surface for this event kind"
        );
        let error = refused.into_error(&trades_of(aapl()));
        assert!(
            matches!(
                &error,
                Error::UnsupportedEventKind { kind: EventKind::Trade, instrument, surface: Surface::Live }
                    if *instrument == aapl()
            ),
            "{error:?}"
        );
    }

    /// A live refusal names no provider; widened, it names the one the
    /// subscribed instrument names. A start's refusal widens as a
    /// subscribe's.
    #[test]
    fn a_widened_refusal_names_the_instruments_provider() {
        let refused = StartError::ProviderRefused {
            message: "not listed".to_string(),
        };
        assert_eq!(refused.to_string(), "refused: not listed");
        let spy = Instrument::new(ProviderId::from_static("yahoo"), "SPY").unwrap();
        let error = SubscribeError::from(refused).into_error(&trades_of(spy.clone()));
        assert_eq!(error.to_string(), "provider yahoo refused: not listed");
        assert!(
            matches!(
                &error,
                Error::ProviderRefused { provider, message }
                    if provider.as_str() == "yahoo" && message == "not listed"
            ),
            "{error:?}"
        );
        let disabled = SubscribeError::ProviderDisabled.into_error(&trades_of(spy));
        assert!(
            matches!(&disabled, Error::ProviderDisabled { provider } if provider.as_str() == "yahoo"),
            "{disabled:?}"
        );
    }

    fn trades_of(instrument: Instrument) -> SubscriptionRef {
        SubscriptionRef {
            instrument,
            kind: EventKind::Trade,
        }
    }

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
                held: crate::Subscribed::created(crate::LiveScope::live()),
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
                held: crate::Subscribed::created(crate::LiveScope::live()),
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
