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
//! close, and history fetch. Inside a provider's running task, the
//! per-message decode loop is monomorphized: the provider owns its own
//! concrete `mpsc::Sender<ProviderEvent>` and yields decoded events into
//! it. Consumers only see the dyn vtable when calling these cold methods or
//! when polling the merged session stream — never per websocket frame.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::mpsc;

use crate::{
    DataNote, InstrumentMetadata,
    adjustment::Adjustment,
    error::{Result, StartError, SubscribeError},
    event::{EventKind, Surface, Timestamp},
    instrument::{Instrument, ProviderId},
    provider_event::{ProviderData, ProviderEvent},
};

/// One configured upstream source of market data.
///
/// A provider sends [`ProviderEvent`]s and [`ProviderData`], never a
/// [`MarketEvent`](crate::MarketEvent): the session controller stamps each
/// event's `seq` and builds every event a consumer sees. A venue error that
/// names no subscription is a [`ProviderEvent::Error`], sent to each
/// subscription's sink; a failed subscribe is that subscription's
/// [`ProviderEvent::SubscribeFailed`].
///
/// After every connect a provider acknowledges, fails or ends each live
/// subscription it carries; [`LiveHandle::subscribe`] has the contract.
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
    /// knows it does not serve the instrument should return `false` rather
    /// than fail later. One that cannot tell from the instrument alone may
    /// answer for the kind and surface, and refuse an instrument it does not
    /// serve at subscribe or fetch.
    ///
    /// Answer each [`Surface`] independently — they are not required to agree,
    /// and neither contains the other. A `true` for [`Surface::History`] is a
    /// promise that [`Self::fetch_history`] will serve that kind, and a `true`
    /// for [`Surface::Live`] a promise that [`LiveHandle::subscribe`] will
    /// subscribe the pair, which refuses any kind answered `false` with
    /// [`SubscribeError::UnsupportedEventKind`]. Do not
    /// answer for a surface you have not wired: an over-promise routes a
    /// request here that then fails at network time, and an under-promise makes
    /// datamancer reject a request you could have served.
    ///
    /// Answer the same whether or not [`Self::enabled`]: routing asks that
    /// separately.
    fn supports(&self, instrument: &Instrument, kind: EventKind, surface: Surface) -> bool;

    /// Open a live session against this provider.
    ///
    /// # Arguments
    ///
    /// * `sink` — the channel the provider's internal task pushes decoded
    ///   [`ProviderEvent`]s into. It is concrete (not dyn), keeping the
    ///   per-message path monomorphized inside the provider crate. It carries
    ///   the events of one pair only: the one the returned [`LiveHandle`] is
    ///   [subscribed](LiveHandle::subscribe) to, once, until its
    ///   [`LiveSubscription`] closes, under [`LiveHandle`]'s rule for its
    ///   data. Datamancer stamps `seq` downstream — the provider's job is to
    ///   surface ordered, decoded events.
    ///
    /// # Errors
    ///
    /// A [`StartError`], whose variants say what a caller may do:
    ///
    /// - [`ProviderRefused`](StartError::ProviderRefused) when the provider
    ///   refuses to start for good: as it is now, it will refuse again;
    /// - [`Provider`](StartError::Provider) for a fault a retry may clear;
    /// - [`Unauthenticated`](StartError::Unauthenticated) when the provider
    ///   has no usable credentials;
    /// - [`ProviderDisabled`](StartError::ProviderDisabled) when the provider
    ///   is disabled.
    async fn start_live(
        &self,
        sink: mpsc::Sender<ProviderEvent>,
    ) -> Result<Box<dyn LiveHandle>, StartError>;

    /// Fetch a bounded historical range, pushing its data into `sink` in
    /// source-timestamp order. The provider should send the data whose source
    /// time is inside the request's range, `from` included and `to` excluded.
    /// Datamancer drops anything outside it, for a query and for a live
    /// backfill alike: it is not delivered, not cached and takes no `seq`.
    /// Returns once the range is exhausted; pagination and rate-limit handling
    /// are the provider's responsibility.
    ///
    /// Datamancer may cache what was sent and not ask for it again. So an `Ok`
    /// says that it is complete, and final as adjusted today, for everything
    /// more than a minute old when the call began: for bars, every bar that
    /// opened more than its interval and a minute before, a day counted as 25
    /// hours. A provider whose history is further behind sends what is final,
    /// then returns an error.
    ///
    /// # Arguments
    ///
    /// * `request` — the pair, the range and the adjustment to fetch under.
    /// * `sink` — where the range's [`ProviderData`] goes, every item of the
    ///   request's instrument and kind, in source-timestamp order. The
    ///   session stamps each one's `seq`; a provider never builds a
    ///   [`MarketEvent`](crate::MarketEvent).
    ///
    /// Datamancer does not call this while the provider is not
    /// [`Self::enabled`]. A provider that is disabled when a fetch reaches it
    /// returns [`Error::ProviderDisabled`](crate::Error::ProviderDisabled),
    /// never an `Ok` for a range it did not fetch.
    ///
    /// # Errors
    ///
    /// [`Error::Provider`](crate::Error::Provider),
    /// [`Error::ProviderRefused`](crate::Error::ProviderRefused),
    /// [`Error::Unauthenticated`](crate::Error::Unauthenticated) or
    /// [`Error::ProviderDisabled`](crate::Error::ProviderDisabled); each
    /// variant says what its caller may do, so which one is returned matters.
    ///
    /// A fetch refused with `ProviderDisabled` is not recorded as a failure.
    async fn fetch_history(
        &self,
        request: HistoryRequest,
        sink: mpsc::Sender<ProviderData>,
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
    /// cold boundary or from the [`ProviderEvent`]s on a live sink — namely byte
    /// throughput and rate-limit hits, which live inside the provider's
    /// monomorphic decode loop / REST pagination.
    ///
    /// Default `None`: the provider reports nothing beyond what datamancer
    /// counts at the cold boundary (start/subscribe/fetch call counts) and
    /// derives from [`ProviderEvent`]s (connection state, reconnects, gaps,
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

    /// Whether this provider's key stands rejected, as the provider itself
    /// judges it now. A provider that tracks its key is the one owner of
    /// that answer.
    ///
    /// This decides when the provider reads
    /// [`ProviderState::Unauthenticated`](crate::ProviderState::Unauthenticated)
    /// with none of its subscriptions open: exactly while it reports
    /// [`CredentialStanding::Rejected`]. For
    /// [`CredentialStanding::Untracked`], datamancer's own record decides,
    /// a rejection the provider's streams or opens reported, standing until
    /// a connect succeeds. An open subscription reads its own stream's
    /// state.
    ///
    /// Default [`CredentialStanding::Untracked`].
    fn credential_standing(&self) -> CredentialStanding {
        CredentialStanding::Untracked
    }

    /// One-shot most-recent value for a symbol, for immediate consumer feedback
    /// when a live subscription opens. Cold-boundary, off the per-message hot
    /// path: it is asked when a live session opens, never per message.
    ///
    /// # Returns
    ///
    /// The most recent [`ProviderData`] of `kind` for `instrument`, or `None`
    /// when the provider has no snapshot surface or nothing is available. It
    /// is the pair's own data, never a [`MarketEvent`](crate::MarketEvent):
    /// the authoritative controller stamps its `seq` in canonical delivery
    /// order, exactly as for live and backfill data.
    ///
    /// Default returns `None` — providers without a snapshot/latest endpoint
    /// (test fakes, replay-only sources) leave this alone and the live-seed step
    /// gracefully no-ops.
    ///
    /// # Arguments
    ///
    /// * `instrument` - the instrument of the pair whose latest value is
    ///   asked; it is one of this provider's.
    /// * `kind` - the kind of that pair.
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
    ) -> Result<Option<ProviderData>> {
        let _ = (instrument, kind);
        Ok(None)
    }
}

/// Whether a provider's key stands rejected, as
/// [`Provider::credential_standing`] reports it.
#[non_exhaustive]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CredentialStanding {
    /// The provider does not track its key; datamancer's own record of the
    /// rejections it saw decides (see [`Provider::credential_standing`]).
    #[default]
    Untracked,
    /// The provider holds a key not refused since it was given or last
    /// connected.
    Accepted,
    /// The provider's key was refused and has not connected or been given
    /// again since, or the provider holds no key.
    Rejected,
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

/// A live provider session started by [`Provider::start_live`], not yet
/// subscribed.
///
/// Each live session is scoped to a single `(instrument, kind)` pair, and
/// the type binds it: [`Self::subscribe`]
/// consumes the handle and returns the [`LiveSubscription`] that carries the
/// pair, so a handle is given one pair, once. The sink it was started with
/// receives that pair's events and no other's, which is why a
/// [`ProviderEvent`] names none. A caller wanting another pair starts
/// another handle. Provider implementations may multiplex many handles'
/// pairs over a single underlying connection.
///
/// A handle dropped unsubscribed holds nothing upstream: dropping it
/// releases whatever starting it took.
///
/// One subscription's sink that is not being read must not hold up another
/// subscription's events, whether the provider serves them from one task or
/// many. Data a provider drops for want of room in a sink is told on that
/// sink with a [`ProviderEvent::Gap`] over it, and the subscription's end
/// still comes after its last data.
///
/// # Examples
///
/// A handle that meets the contract: its subscribe acknowledges the pair
/// before any data, its data is the subscribed pair's only, and its close
/// stops the data, then sends the end, then drops the sink. Dropped without
/// a close, it lets the sink go once nobody reads it.
///
/// ```
/// use async_trait::async_trait;
/// use datamancer_core::{
///     CloseOutcome, EventKind, Instrument, LiveHandle, LiveSubscription, Price, ProviderData,
///     ProviderEvent, ProviderId, ProviderTrade, Quantity, SubscribeError, Timestamp,
/// };
/// use tokio::sync::mpsc;
/// use tokio::task::JoinHandle;
///
/// /// What `Provider::start_live` returns: the sink, not yet subscribed.
/// struct Handle {
///     sink: mpsc::Sender<ProviderEvent>,
/// }
///
/// struct Subscription {
///     sink: mpsc::Sender<ProviderEvent>,
///     emitter: JoinHandle<()>,
/// }
///
/// #[async_trait]
/// impl LiveHandle for Handle {
///     async fn subscribe(
///         self: Box<Self>,
///         instrument: Instrument,
///         kind: EventKind,
///     ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
///         if kind != EventKind::Trade {
///             return Err(SubscribeError::UnsupportedEventKind);
///         }
///         // Acknowledge first: data only follows an active subscription.
///         let _ = self.sink.send(ProviderEvent::Connected).await;
///         let _ = self.sink.send(ProviderEvent::Subscription { active: true }).await;
///         let sink = self.sink.clone();
///         let emitter = tokio::spawn(async move {
///             let trade = ProviderTrade {
///                 instrument,
///                 source_ts: Timestamp(1),
///                 rx_ts: Timestamp(1),
///                 price: Price::from_units(100),
///                 size: Quantity::from_units(1),
///             };
///             let _ = sink.send(ProviderEvent::Data(ProviderData::Trade(trade))).await;
///             // Hold the pair until nobody reads the sink.
///             sink.closed().await;
///         });
///         Ok(Box::new(Subscription { sink: self.sink, emitter }))
///     }
/// }
///
/// #[async_trait]
/// impl LiveSubscription for Subscription {
///     async fn close(self: Box<Self>) -> CloseOutcome {
///         // Stop the data before the end, so nothing follows it.
///         self.emitter.abort();
///         let _ = self.emitter.await;
///         let _ = self.sink.send(ProviderEvent::Subscription { active: false }).await;
///         CloseOutcome::Released // `self.sink` drops here: the session sees its stream end.
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() {
/// let (sink, mut events) = mpsc::channel(8);
/// let acme = Instrument::from_static(ProviderId::from_static("example"), "ACME");
/// let live = Box::new(Handle { sink }).subscribe(acme, EventKind::Trade).await.unwrap();
/// assert!(matches!(events.recv().await, Some(ProviderEvent::Connected)));
/// assert!(matches!(events.recv().await, Some(ProviderEvent::Subscription { active: true })));
/// assert!(matches!(events.recv().await, Some(ProviderEvent::Data(_))));
/// assert_eq!(live.close().await, CloseOutcome::Released);
/// assert!(matches!(events.recv().await, Some(ProviderEvent::Subscription { active: false })));
/// assert!(events.recv().await.is_none());
/// # // Dropped without a close, its receiver gone, a subscription lets its
/// # // sink go.
/// # let (sink, events) = mpsc::channel(8);
/// # let watched = sink.downgrade();
/// # let acme = Instrument::from_static(ProviderId::from_static("example"), "ACME");
/// # let live = Box::new(Handle { sink }).subscribe(acme, EventKind::Trade).await.unwrap();
/// # drop((live, events));
/// # tokio::time::timeout(std::time::Duration::from_secs(2), async {
/// #     while watched.upgrade().is_some() {
/// #         tokio::time::sleep(std::time::Duration::from_millis(10)).await;
/// #     }
/// # })
/// # .await
/// # .expect("the emitter let the sink go");
/// # }
/// ```
#[async_trait]
pub trait LiveHandle: Send {
    /// Activate `(instrument, kind)` against the live session and return the
    /// subscription that carries it. Return only once the subscription is
    /// active upstream, that is, once every event the venue produces for the
    /// pair from now on reaches the sink: a provider that opens its
    /// connection lazily on the first subscribe connects, authenticates and
    /// has the server acknowledge the pair before returning. A
    /// [`ProviderEvent::Subscription`] on the sink is the in-band
    /// notification of the same change, not a substitute for returning after
    /// it.
    ///
    /// After every connect, the first and each reconnect, the provider tells
    /// the sink what became of the subscription: [`ProviderEvent::Subscription`]
    /// with `active: true` when the venue accepted it,
    /// [`ProviderEvent::SubscribeFailed`] when it refused, or
    /// [`ProviderEvent::Subscription`] with `active: false` when the
    /// subscription has ended. A subscription left unacknowledged after a
    /// connect is a contract breach: its consumer cannot tell a quiet
    /// instrument from a dead subscription. After a
    /// [`ProviderEvent::SubscribeFailed`] the provider keeps trying, with no
    /// new subscribe from the caller, and sends
    /// [`ProviderEvent::Subscription`] with `active: true` once the venue
    /// accepts the subscription.
    ///
    /// A caller must not hold two live subscriptions of one pair from one
    /// provider at once: a pair's next subscribe waits until the
    /// subscription carrying it has [closed](LiveSubscription::close).
    /// A subscription dropped
    /// without a close releases its pair, but that release is not ordered
    /// against a later subscribe of the same pair, so a caller that reopens
    /// the pair closes first. What a provider does when
    /// a caller breaks it is unspecified, except that it does not panic.
    ///
    /// Every data event on the sink is the subscription's instrument
    /// ([`ProviderData::instrument`]) and kind ([`ProviderData::kind`]); the
    /// session drops any other.
    ///
    /// # Arguments
    ///
    /// * `instrument` — the instrument of the pair the subscription carries,
    ///   which every data event on the sink names, as above.
    /// * `kind` — that pair's kind, which every data event on the sink is.
    ///
    /// # Errors
    ///
    /// A [`SubscribeError`], whose variants say what a caller may do:
    ///
    /// - [`ProviderRefused`](SubscribeError::ProviderRefused) when the
    ///   provider refuses the pair for good: the answer for a symbol it does
    ///   not list or accept;
    /// - [`Provider`](SubscribeError::Provider) for a fault a retry may
    ///   clear, the provider behind the handle having already gone among
    ///   them;
    /// - [`Unauthenticated`](SubscribeError::Unauthenticated) when the
    ///   provider has no usable credentials;
    /// - [`ProviderDisabled`](SubscribeError::ProviderDisabled) when the
    ///   provider is disabled;
    /// - [`UnsupportedEventKind`](SubscribeError::UnsupportedEventKind) only
    ///   for a kind [`supports`](Provider::supports) answered `false` for
    ///   [`Surface::Live`].
    ///
    /// A refused subscribe consumes the handle all the same, and leaves
    /// nothing active upstream: a caller that tries again starts another
    /// handle.
    async fn subscribe(
        self: Box<Self>,
        instrument: Instrument,
        kind: EventKind,
    ) -> Result<Box<dyn LiveSubscription>, SubscribeError>;
}

/// The one pair a [`LiveHandle`] was subscribed to, active from
/// [`LiveHandle::subscribe`]'s return until [`Self::close`].
///
/// A subscription dropped without [`Self::close`], as when the open that
/// held it is cancelled, releases its pair upstream once its sink's receiver
/// is gone. No end is owed: nobody reads the sink.
#[async_trait]
pub trait LiveSubscription: Send {
    /// End the pair upstream and tear the live session down.
    ///
    /// A close that releases the pair, [`CloseOutcome::Released`], announces
    /// the end on the sink: after the subscription's last data event, close
    /// sends [`ProviderEvent::Subscription`] with `active: false`, and
    /// nothing after it; then the sink drops, after final teardown, so the
    /// consuming session sees a clean EOF. A provider that already told the
    /// end on that sink, as when it moved the pair to a later subscription,
    /// sends it no second time and still releases the pair. A provider may
    /// give up delivering the end to a sink still full after a bounded wait,
    /// after which the sink closes without it.
    ///
    /// A close that finds the pair already ended returns
    /// [`CloseOutcome::AlreadyClosed`]: the provider ended it before the
    /// close, its task having stopped or the subscription's sink having
    /// closed. Such a close sends nothing; the sink has already ended, or
    /// ends as the close drops it, and the session waits for nothing more.
    ///
    /// A pair's next subscribe waits until this call has returned, as
    /// [`LiveHandle::subscribe`] requires of its caller.
    ///
    /// A venue that refuses to release the pair does not fail the close: the
    /// provider tells the sink so as a [`ProviderEvent::Error`], a health
    /// notice, ahead of the end, keeps the pair's release, letting it go
    /// upstream on its own, and returns [`CloseOutcome::Released`]. The
    /// session relies on this and waits for no other end.
    ///
    /// A close cannot fail: it is a release, and whichever
    /// [`CloseOutcome`] it reports, the caller owes nothing more.
    async fn close(self: Box<Self>) -> CloseOutcome;
}

/// What [`LiveSubscription::close`] found when it released its pair.
///
/// Neither outcome is a failure: either way the pair is let go and the
/// caller owes nothing more. The set is closed, so a caller matches it
/// whole.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CloseOutcome {
    /// The close released the pair, its end told on the sink once, as
    /// [`LiveSubscription::close`] describes, a venue's refusal to release
    /// it included.
    Released,
    /// The provider had already ended the pair, its task having stopped or
    /// the subscription's sink having closed, so there was nothing to
    /// release and the close sent nothing, as
    /// [`LiveSubscription::close`] describes.
    AlreadyClosed,
}

/// Names the trait only: a handle's state is its provider's own.
impl std::fmt::Debug for dyn LiveHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LiveHandle")
    }
}

/// Names the trait only: a subscription's state is its provider's own.
impl std::fmt::Debug for dyn LiveSubscription {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LiveSubscription")
    }
}

/// Bounded request used by [`Provider::fetch_history`].
#[derive(Debug, Clone, PartialEq)]
pub struct HistoryRequest {
    pub instrument: Instrument,
    pub kind: EventKind,
    /// Start of the source-time range, included.
    pub from: Timestamp,
    /// End of the source-time range, excluded.
    pub to: Timestamp,
    /// Corporate-action adjustment mode the provider should fetch under.
    /// Descends from the session's single source of truth; the provider reads
    /// this rather than carrying its own mode.
    pub adjustment: Adjustment,
}

#[cfg(test)]
mod tests {
    use super::{LiveHandle, LiveSubscription, Provider};
    use crate::{
        error::{Result, StartError, SubscribeError},
        event::{EventKind, Surface},
        instrument::{Instrument, ProviderId},
        provider_event::{ProviderData, ProviderEvent},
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
            _sink: mpsc::Sender<ProviderEvent>,
        ) -> Result<Box<dyn LiveHandle>, StartError> {
            unreachable!("not used in this test")
        }
        async fn fetch_history(
            &self,
            _request: super::HistoryRequest,
            _sink: mpsc::Sender<ProviderData>,
        ) -> Result<()> {
            Ok(())
        }
    }

    #[test]
    fn default_provider_metrics_is_none() {
        let p = BareProvider;
        assert!(p.metrics().is_none());
    }

    /// A live handle's `Debug` names the trait only, as a subscription's
    /// does.
    #[test]
    fn a_live_handle_debugs_as_its_trait() {
        struct Bare;
        #[async_trait]
        impl LiveHandle for Bare {
            async fn subscribe(
                self: Box<Self>,
                _instrument: Instrument,
                _kind: EventKind,
            ) -> Result<Box<dyn LiveSubscription>, SubscribeError> {
                unreachable!("not used in this test")
            }
        }
        let handle: Box<dyn LiveHandle> = Box::new(Bare);
        assert_eq!(format!("{handle:?}"), "LiveHandle");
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
