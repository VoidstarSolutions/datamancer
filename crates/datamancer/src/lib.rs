//! Datamancer — a unified subscription and replay layer for financial market
//! data.
//!
//! Datamancer talks to whatever providers it's configured against, normalizes
//! their messages into typed [`MarketEvent`]s, and presents them through a
//! multiplexed [`ClientSession`] stream that downstream consumers (analysis
//! engines, persistence sinks, UIs) consume without caring which provider any
//! given event came from. Ordering is **per `(instrument, kind)` pair**: each
//! pair's stream is source-stamped by [`Seq`]; across pairs the multiplex
//! interleaves in arrival order rather than computing a global order.
//!
//! See `README.md` in this crate for the design rationale and intended scope.
//! The bundled provider and storage implementations live in this crate behind
//! cargo features (`provider-alpaca` and `storage-turso`, on by default, and
//! `provider-yahoo`, a keyless demo provider of delayed daily bars, off by
//! default). Storage depends only
//! on [`datamancer-core`](datamancer_core), the types and trait surface this
//! crate re-exports; the Alpaca providers also take [`ReconnectPolicy`] from
//! this crate's session orchestrator.
//!
//! # Layering
//!
//! - [`Price`] and [`Instrument`] — primitive types every event uses.
//! - [`MarketEvent`] and friends — the public output enum.
//! - [`traits`] — every extension point: [`Provider`], [`LiveHandle`] and
//!   [`LiveSubscription`] for upstream sources (dyn-dispatched at the cold
//!   boundary; per-message decode loops stay monomorphic inside each
//!   provider), and [`TapLog`], [`HistoricalCache`], [`ReplaySource`] for the
//!   persistence layer.
//! - [`Datamancer`] / [`ClientSession`] / [`Session`] / [`Query`] —
//!   orchestrator, the primary multiplexing consumer handle, the single-pair
//!   live handle, and the stream of a bounded range of history.

#![forbid(unsafe_code)]

mod accounting;
#[path = "client.rs"]
mod client_session;
mod fetch_locks;
pub mod providers;
mod query;
pub mod resume;
mod session;
pub mod storage;
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
pub mod test_support;

pub use client_session::{ClientSession, Queued};
pub use datamancer_core::traits;
pub use datamancer_core::{
    Adjustment, AssetClass, AuthoritativeSessionSnapshot, Bar, BarInterval, CacheCatalogEntry,
    CacheCoverage, CacheKey, CacheSnapshot, ClientSessionId, ClientSessionSnapshot, CloseOutcome,
    ConnectionState, Control, ControlKind, ControlTag, CredentialStanding, DaemonHealth, DataNote,
    DisconnectCause, DownCause, Error, EventKind, GapSpan, HealthView, HistoricalCache,
    HistoryRequest, Instrument, InstrumentCapabilities, InstrumentCatalog, InstrumentEntry,
    InstrumentInfo, InstrumentMetadata, Interruption, InvalidProviderId, InvalidSymbol, KindCode,
    LatencySummary, LiveHandle, LiveScope, LiveSubscription, Liveness, MarketDataState,
    MarketEvent, ModeFrom, ParseDecimalError, ParseInstrumentError, Price, Provider, ProviderBar,
    ProviderData, ProviderEvent, ProviderHealth, ProviderId, ProviderMetrics, ProviderNotes,
    ProviderNotice, ProviderQuote, ProviderSnapshot, ProviderState, ProviderSurfaces,
    ProviderTrade, Quantity, Quote, ReplayRequest, ReplaySource, Result, ResumeBufferSnapshot,
    STALL_LIMIT, ScopeMismatch, ScopeName, Seq, StartError, StateCode, StreamConnection,
    StreamHealth, SubscribeError, Subscribed, SubscriptionRef, SubscriptionState, Surface,
    SurfaceOutcome, Switch, SystemSnapshot, TapLog, Timestamp, Trade, UnknownAdjustment,
    UnknownAssetClass, UnknownBarInterval, UnknownEventKind, UnknownSurface,
};
#[cfg(feature = "provider-alpaca")]
pub use datamancer_provider::{ProviderCredentials, Secret};
#[cfg(any(feature = "provider-alpaca", feature = "provider-yahoo"))]
pub use providers::SettingsSource;
#[cfg(feature = "provider-yahoo")]
pub use providers::YahooSettings;
#[cfg(feature = "provider-alpaca")]
pub use providers::{
    AlpacaCredentials, AlpacaCryptoSettings, AlpacaSettings, CredentialsSource, KeyIdentity,
    ProviderKey, Refusals,
};
pub use query::{Query, QueryRequest};
pub use session::{
    Datamancer, DatamancerBuilder, EventStream, LIVE_TURN_LIMIT, PersistenceOptions,
    ReconnectPolicy, Session,
};

/// iceoryx2 zero-copy transport (data + diagnostics planes), gated behind the
/// `transport-iceoryx2` feature. Re-exports the
/// [`datamancer-transport-iceoryx2`](datamancer_transport_iceoryx2) crate so
/// embedders enable the transport through this single feature flag. The sink is
/// an additional [`EventSink`](datamancer_core::EventSink) selected like any
/// other; `SymbolId`/interning stay sink-local (never core).
#[cfg(feature = "transport-iceoryx2")]
pub mod transport {
    pub use datamancer_transport_iceoryx2::*;
}

/// WebSocket client transport, gated behind the `transport-ws` feature.
/// Re-exports the
/// [`datamancer-transport-ws`](datamancer_transport_ws) crate so
/// embedders enable the transport through this single feature flag. The sink is
/// an additional [`EventSink`](datamancer_core::EventSink) selected like any
/// other; `SymbolId`/interning stay sink-local (never core).
#[cfg(feature = "transport-ws")]
pub mod transport_ws {
    pub use datamancer_transport_ws::*;
}

/// Consumer-side client crate, gated behind the `client-ws` / `client-iceoryx2`
/// features. Re-exports [`datamancer-client`](datamancer_client) — the
/// generic [`Client`](datamancer_client::Client) trait plus the shared control
/// vocabulary (`spec`, `codes`, `protocol`) — so embedders pull in a consumer
/// client through the same feature-flag pattern as the transport re-exports
/// above, without depending on `datamancer-client` directly.
#[cfg(any(feature = "client-ws", feature = "client-iceoryx2"))]
pub use datamancer_client as client;
