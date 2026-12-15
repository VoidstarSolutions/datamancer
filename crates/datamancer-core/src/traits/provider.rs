//! The Provider extension point.
//!
//! A `Provider` represents one upstream source of market data (Alpaca,
//! Polygon, IBKR, a local replay file, etc.). Datamancer holds providers
//! behind `Box<dyn Provider>` so adding a new provider is purely additive
//! at the consumer layer.
//!
//! # Hot-path discipline
//!
//! Dynamic dispatch lives at the **cold** boundary — start, subscribe,
//! unsubscribe, and history fetch. Inside a provider's running task, the
//! per-message decode loop is monomorphized: the provider owns its own
//! concrete `mpsc::Sender<MarketEvent>` and yields fully-formed events into
//! it. Consumers only see the dyn vtable when calling these cold methods or
//! when polling the merged session stream — never per websocket frame.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::{
    DataNote, InstrumentMetadata,
    adjustment::Adjustment,
    error::Result,
    event::{EventKind, MarketEvent, Surface, Timestamp},
    instrument::{Instrument, ProviderId},
};

/// One configured upstream source of market data.
///
/// A provider reports an error it sends to every subscription with one
/// [`ControlKind::fanout_error`](crate::ControlKind::fanout_error), built once
/// and cloned to each route. An error about one subscription is a
/// [`ControlKind::subscription_error`](crate::ControlKind::subscription_error).
///
/// A provider drops an event whose time a [`Timestamp`] cannot hold, and logs
/// the drop; it never clamps the time or stamps 0. When it cannot decode the
/// payload carrying such a time, it may lose more than that one event, and it
/// documents what it loses.
#[async_trait]
pub trait Provider: Send + Sync + 'static {
    /// Stable identifier for this provider (e.g. `"alpaca"`). It names the
    /// provider in every [`Instrument`] and key: configuration, control
    /// events, and storage keys. See [`ProviderId`] for its form; a provider
    /// with a constant id returns [`ProviderId::from_static`], which costs
    /// nothing.
    fn id(&self) -> ProviderId;

    /// Whether this provider can serve `kind` for `instrument` on `surface`.
    /// Datamancer asks the provider an instrument names; a provider that
    /// doesn't know the instrument should return `false` rather than fail
    /// later.
    ///
    /// Answer each [`Surface`] independently — they are not required to agree,
    /// and neither contains the other. A `true` for [`Surface::History`] is a
    /// promise that [`Self::fetch_history`] will serve that kind, and a `true`
    /// for [`Surface::Live`] the same promise for [`Self::start_live`]. Do not
    /// answer for a surface you have not wired: an over-promise routes a
    /// request here that then fails at network time, and an under-promise makes
    /// datamancer reject a request you could have served.
    ///
    /// Answer the same whether or not [`Self::enabled`]: routing asks that
    /// separately.
    fn supports(&self, instrument: &Instrument, kind: EventKind, surface: Surface) -> bool;

    /// Open a live session against this provider.
    ///
    /// `sink` is the channel the provider's internal task pushes
    /// fully-formed `MarketEvent`s into; the channel is concrete (not dyn),
    /// keeping the per-message path monomorphized inside the provider crate.
    /// Datamancer assigns final `seq` values downstream — the provider's job
    /// is to surface ordered, decoded events.
    ///
    /// # Errors
    ///
    /// [`Error::Provider`](crate::Error::Provider),
    /// [`Error::ProviderRefused`](crate::Error::ProviderRefused) or
    /// [`Error::Unauthenticated`](crate::Error::Unauthenticated); each
    /// variant says what its caller may do, so which one is returned matters.
    async fn start_live(&self, sink: mpsc::Sender<MarketEvent>) -> Result<Box<dyn LiveHandle>>;

    /// Fetch a bounded historical range, pushing events into `sink` in
    /// source-timestamp order. Returns once the range is exhausted; pagination
    /// and rate-limit handling are the provider's responsibility.
    ///
    /// Datamancer does not call this while the provider is not
    /// [`Self::enabled`]; it reports that range as a failed fetch. A provider
    /// that is disabled when a fetch reaches it refuses with an error, never an
    /// `Ok` for a range it did not fetch.
    ///
    /// # Errors
    ///
    /// [`Error::Provider`](crate::Error::Provider),
    /// [`Error::ProviderRefused`](crate::Error::ProviderRefused) or
    /// [`Error::Unauthenticated`](crate::Error::Unauthenticated); each
    /// variant says what its caller may do, so which one is returned matters.
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<MarketEvent>,
    ) -> Result<()>;

    /// Enumerate the instruments this provider can serve, as one row per
    /// instrument: the provider's symbol and what the provider knows about it.
    ///
    /// Powers the consumer-facing instrument catalog: the UI's instrument
    /// picker, automated tests that need a real symbol list without
    /// hard-coding one, and the multi-provider routing layer that wants to
    /// know what's reachable before opening a session.
    ///
    /// A row carries the symbol only, never an instrument: datamancer builds
    /// each row's [`Instrument`] from this provider's [`Self::id`], so a
    /// listing cannot name another provider. A symbol [`Instrument::new`]
    /// refuses is skipped with a warning, and the rest of the listing stands.
    ///
    /// Implementations should return only **tradable, currently active**
    /// instruments — surfacing delisted, halted, or otherwise unavailable
    /// rows would put symbols in the picker that fail at subscribe time.
    ///
    /// Default implementation returns an empty list — providers without a
    /// reference-data surface (test fakes, replay-only sources) can leave
    /// this alone. Network-backed providers should override it; the cold
    /// boundary already pays for dynamic dispatch, so per-call overhead is
    /// not a concern.
    async fn list_instruments(&self) -> Result<Vec<(String, InstrumentMetadata)>> {
        Ok(Vec::new())
    }

    /// On-demand per-instrument capability lookup — the expensive counterpart to
    /// the inline capabilities on [`Self::list_instruments`]'s rows.
    ///
    /// One call maps to one native per-contract lookup (e.g. Alpaca
    /// `/v2/assets/{symbol}`, IBKR `reqContractDetails`). Callers loop the
    /// subset they care about; the provider MAY hold an internal pacer so
    /// rate-limiting stays inside the provider. Capabilities population is
    /// **best-effort and may be partial** — a provider fills what it can and
    /// leaves the rest `None`; `None` means unknown, never unsupported. A
    /// provider is never required to fan out per-symbol during
    /// [`Self::list_instruments`].
    ///
    /// Default returns `None` — providers without a reference-data surface leave
    /// this alone.
    ///
    /// Implementations key on `instrument.symbol()`. A provider that resolves
    /// the symbol returns its [`InstrumentMetadata`]: the instrument's asset
    /// class when the provider knows it, and any
    /// [`crate::InstrumentCapabilities`]. Returning `None` means nothing was
    /// resolved: either the provider has no reference-data surface at all, or
    /// the symbol is unknown or ineligible for this provider (a crypto symbol
    /// asked of an equities provider).
    async fn capabilities(&self, instrument: &Instrument) -> Result<Option<InstrumentMetadata>> {
        let _ = instrument;
        Ok(None)
    }

    /// Short disclosures about how this provider's data differs from the
    /// shared meaning of a kind, such as a feed that covers only part of the
    /// market or a test feed, one per kind and surface that has one, for
    /// every instrument of the provider or for one asset class
    /// ([`DataNote::asset_class`]).
    ///
    /// Stated once per provider rather than per instrument, so a note may not
    /// depend on the symbol. The instrument catalog asks at every call, so a
    /// note follows the provider's current configuration. A note for a kind
    /// the provider does not serve is allowed, and then says why it is absent.
    /// A fact the stream already carries in band, such as a delayed feed's
    /// [`crate::MarketDataState::Delayed`], needs no note. Of notes repeated
    /// for one asset class (or none), kind and surface, the catalog keeps the
    /// first; a row's own class note wins over a note with no class
    /// ([`crate::InstrumentCatalog::note`]).
    /// The default has nothing to disclose.
    fn data_notes(&self) -> Vec<DataNote> {
        Vec::new()
    }

    /// Optional accounting sink for metrics datamancer cannot observe at the
    /// cold boundary or from in-band [`crate::Control`] events — namely byte
    /// throughput and rate-limit hits, which live inside the provider's
    /// monomorphic decode loop / REST pagination.
    ///
    /// Default `None`: the provider reports nothing beyond what datamancer
    /// counts at the cold boundary (start/subscribe/fetch call counts) and
    /// derives from `Control` events (connection state, reconnects, gaps,
    /// errors). The diagnostics snapshot folds a returned sink's counters in,
    /// surfacing them as `Some` and leaving them `None` for providers that do
    /// not override this. Implementations should record off the hot per-message
    /// path (e.g. once per HTTP page or websocket frame batch).
    ///
    /// **Stability contract:** an implementation must return clones of one
    /// stable, long-lived `Arc<dyn ProviderMetrics>` — not a freshly allocated
    /// sink per call. `Datamancer::snapshot()` re-queries `metrics()` on every
    /// sample; returning a new sink each time would reset the cumulative
    /// counters (`bytes`, `rate_limit_hits`) to zero on each snapshot.
    fn metrics(&self) -> Option<Arc<dyn ProviderMetrics>> {
        None
    }

    /// Whether this provider is currently enabled. `Watch(None)` settings
    /// sources (daemon-parked) report `false`; the default covers providers
    /// without a runtime settings seam.
    fn enabled(&self) -> bool {
        true
    }

    /// One-shot most-recent value for a symbol, for immediate consumer feedback
    /// when a live subscription opens. Cold-boundary, off the per-message hot
    /// path — datamancer calls this at most once per authoritative live session
    /// and never per websocket frame.
    ///
    /// Returns the most recent [`MarketEvent`] of `kind` for `instrument`, or
    /// `None` when the provider has no snapshot surface or nothing is available.
    /// `seq` on the returned event is a placeholder (`Seq(0)`); the authoritative
    /// controller re-stamps it in canonical delivery order, exactly as for live
    /// and backfill data.
    ///
    /// Default returns `None` — providers without a snapshot/latest endpoint
    /// (test fakes, replay-only sources) leave this alone and the live-seed step
    /// gracefully no-ops.
    ///
    /// # Errors
    ///
    /// [`Error::Provider`](crate::Error::Provider),
    /// [`Error::ProviderRefused`](crate::Error::ProviderRefused) or
    /// [`Error::Unauthenticated`](crate::Error::Unauthenticated); each
    /// variant says what its caller may do, so which one is returned matters.
    async fn latest(
        &self,
        instrument: &Instrument,
        kind: EventKind,
    ) -> Result<Option<MarketEvent>> {
        let _ = (instrument, kind);
        Ok(None)
    }
}

/// Provider-side accounting sink for metrics invisible at datamancer's cold
/// boundary. Returned by [`Provider::metrics`]; the diagnostics snapshot reads
/// the accumulated counters via [`ProviderMetrics::bytes`] /
/// [`ProviderMetrics::rate_limit_hits`].
///
/// Implementations use lock-free atomic adders (Relaxed); the snapshot is a
/// sampled view with no cross-field consistency guarantee.
pub trait ProviderMetrics: Send + Sync {
    /// Record `n` bytes received from the upstream transport.
    fn record_bytes(&self, n: u64);

    /// Record one rate-limit hit (a throttle / 429 / backoff from upstream).
    fn record_rate_limit(&self);

    /// Cumulative bytes received.
    fn bytes(&self) -> u64;

    /// Cumulative rate-limit hits.
    fn rate_limit_hits(&self) -> u64;
}

/// A handle to a running live provider session. Subscription mutation and
/// shutdown go through this handle.
///
/// In datamancer's session model each session is scoped to a single
/// `(instrument, kind)` pair, so the subscription primitives operate on one
/// pair at a time. Provider implementations may multiplex multiple pairs over
/// a single underlying connection.
#[async_trait]
pub trait LiveHandle: Send + Sync {
    /// Activate `(instrument, kind)` against the live session. Return `Ok`
    /// only once the subscription is active upstream, that is, once every
    /// event the venue produces for the pair from now on reaches the sink:
    /// a provider that opens its connection lazily on the first subscribe
    /// connects, authenticates and has the server acknowledge the pair
    /// before returning. A `ControlKind::SubscriptionChanged` entry on the
    /// sink is the in-band notification of the same change, not a substitute
    /// for returning after it.
    ///
    /// # Errors
    ///
    /// [`Error::Provider`](crate::Error::Provider),
    /// [`Error::ProviderRefused`](crate::Error::ProviderRefused) or
    /// [`Error::Unauthenticated`](crate::Error::Unauthenticated); each
    /// variant says what its caller may do, so which one is returned matters.
    /// A handle that carries one pair and is asked for another reports
    /// [`Error::HandleInUse`](crate::Error::HandleInUse).
    async fn subscribe(&self, instrument: Instrument, kind: EventKind) -> Result<()>;

    /// Deactivate `(instrument, kind)`.
    ///
    /// Whoever drives a provider's handles must not let them overlap on a
    /// pair: a pair's next `subscribe`, on this handle or another, is issued
    /// only after this call has returned. datamancer's sessions do so, and an
    /// implementation that keeps one route per pair then has no other
    /// handle's subscription to protect.
    ///
    /// # Errors
    ///
    /// [`Error::SessionClosed`](crate::Error::SessionClosed) when the handle
    /// or its provider has already closed and holds no subscription to
    /// release. Any other error is a refusal: the pair may still be active
    /// upstream. datamancer's sessions log a refusal as a warning and
    /// `SessionClosed` at debug.
    async fn unsubscribe(&self, instrument: Instrument, kind: EventKind) -> Result<()>;

    /// Tear down the live connection. Implementations should drop the event
    /// sink after final teardown so the consuming session sees a clean EOF.
    ///
    /// # Errors
    ///
    /// [`Error::SessionClosed`](crate::Error::SessionClosed) when the handle
    /// or its provider has already closed and holds nothing to release. Any
    /// other error is a refusal: what the handle held may still be active
    /// upstream. datamancer's sessions log a refusal as a warning and
    /// `SessionClosed` at debug.
    async fn close(self: Box<Self>) -> Result<()>;
}

/// Bounded request used by [`Provider::fetch_history`].
#[derive(Debug, Clone, PartialEq)]
pub struct HistoryRequest {
    pub instrument: Instrument,
    pub kind: EventKind,
    pub from: Timestamp,
    pub to: Timestamp,
    /// Corporate-action adjustment mode the provider should fetch under.
    /// Descends from the session's single source of truth; the provider reads
    /// this rather than carrying its own mode.
    pub adjustment: Adjustment,
}

#[cfg(test)]
mod tests {
    use super::{LiveHandle, Provider};
    use crate::{
        error::Result,
        event::{EventKind, MarketEvent, Surface},
        instrument::{Instrument, ProviderId},
    };
    use async_trait::async_trait;
    use tokio::sync::mpsc;

    struct BareProvider;

    #[async_trait]
    impl Provider for BareProvider {
        fn id(&self) -> ProviderId {
            ProviderId::from_static("bare")
        }
        fn supports(&self, _instrument: &Instrument, _kind: EventKind, _surface: Surface) -> bool {
            false
        }
        async fn start_live(
            &self,
            _sink: mpsc::Sender<MarketEvent>,
        ) -> Result<Box<dyn LiveHandle>> {
            unreachable!("not used in this test")
        }
        async fn fetch_history(
            &self,
            _request: super::HistoryRequest,
            _sink: mpsc::Sender<MarketEvent>,
        ) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn default_provider_metrics_is_none() {
        let p = BareProvider;
        assert!(p.metrics().is_none());
    }

    #[tokio::test]
    async fn default_provider_latest_is_none() {
        use crate::instrument::ProviderId;
        let p = BareProvider;
        let inst = Instrument::from_static(ProviderId::from_static("bare"), "AAPL");
        let got = p.latest(&inst, EventKind::Trade).await.unwrap();
        assert!(got.is_none());
    }
}
