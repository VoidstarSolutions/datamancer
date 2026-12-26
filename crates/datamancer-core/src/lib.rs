//! Core types and trait surface for datamancer.
//!
//! This crate is everything a provider or storage backend needs in order to
//! integrate with datamancer: the event model, instrument identity, price
//! representation, error type, and the [`Provider`] / [`TapLog`] /
//! [`HistoricalCache`] / [`ReplaySource`] traits.
//!
//! Application code normally depends on the `datamancer` crate, which
//! re-exports this surface and adds the session orchestrator. Provider and
//! storage *implementation* crates depend only on `datamancer-core` so they
//! can ship without pulling the orchestrator into their dependency graph.

#![forbid(unsafe_code)]

mod adjustment;
mod capabilities;
mod decimal;
mod error;
mod event;
mod health;
mod instrument;
mod price;
mod provider_event;
mod quantity;
mod snapshot;
mod subscription;
mod text_serde;
pub mod traits;
mod wire;

pub use adjustment::{Adjustment, UnknownAdjustment};
pub use capabilities::{InstrumentCapabilities, OrderType, TimeInForce};
pub use decimal::ParseDecimalError;
pub use error::{Error, Interruption, Result, StartError, SubscribeError};
pub use event::{
    Bar, BarInterval, Control, ControlKind, DisconnectCause, DownCause, EventKind, GapSpan,
    MarketDataState, MarketEvent, Quote, Seq, SubscriptionRef, SubscriptionState, Surface,
    Timestamp, Trade, UnknownBarInterval, UnknownEventKind, UnknownSurface,
};
pub use health::{
    DaemonHealth, HealthView, LatencySummary, Liveness, ModeFrom, ProviderHealth, ProviderState,
    StreamHealth, Switch,
};
pub use instrument::{
    AssetClass, DataNote, Instrument, InstrumentCatalog, InstrumentEntry, InstrumentInfo,
    InstrumentMetadata, InvalidProviderId, InvalidSymbol, ParseInstrumentError, ProviderId,
    ProviderNotes, UnknownAssetClass,
};
pub use price::Price;
pub use provider_event::{ProviderBar, ProviderData, ProviderEvent, ProviderQuote, ProviderTrade};
pub use quantity::Quantity;
pub use snapshot::{
    AuthoritativeSessionSnapshot, CacheSnapshot, ClientSessionId, ClientSessionSnapshot,
    ConnectionState, ProviderNotice, ProviderSnapshot, ProviderSurfaces, ResumeBufferSnapshot,
    StreamConnection, SurfaceOutcome, SystemSnapshot,
};
pub use subscription::{LiveScope, STALL_LIMIT, ScopeMismatch, ScopeName, Subscribed};
pub use traits::{
    CacheCatalogEntry, CacheCoverage, CacheKey, CloseOutcome, CredentialStanding, EventSink,
    HistoricalCache, HistoryRequest, LiveHandle, LiveSubscription, Provider, ProviderMetrics,
    PublishOutcome, ReplayRequest, ReplaySource, SinkFailure, TapLog,
};
pub use wire::{ControlTag, KindCode, StateCode};
