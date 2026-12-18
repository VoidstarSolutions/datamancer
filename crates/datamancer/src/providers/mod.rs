//! Built-in provider implementations.
//!
//! Each provider is feature-gated so the dependency footprint follows what
//! the consumer actually wires up.

#[cfg(feature = "provider-alpaca")]
pub mod alpaca;
#[cfg(feature = "provider-alpaca")]
mod alpaca_common;
#[cfg(feature = "provider-alpaca")]
pub mod alpaca_crypto;
#[cfg(feature = "provider-alpaca")]
mod answer;
#[cfg(feature = "provider-alpaca")]
pub mod credentials;
#[cfg(any(feature = "provider-alpaca", feature = "provider-yahoo"))]
mod delivery;
#[cfg(feature = "provider-alpaca")]
mod hub;
#[cfg(any(feature = "provider-alpaca", feature = "provider-yahoo"))]
pub mod runtime;
#[cfg(feature = "provider-yahoo")]
pub mod yahoo;

#[cfg(feature = "provider-alpaca")]
pub use alpaca::{
    AlpacaHistoryFeed, AlpacaProvider, AlpacaProviderConfig, AlpacaSettings, AlpacaStreamFeed,
};
#[cfg(feature = "provider-alpaca")]
pub use alpaca_crypto::{
    AlpacaCryptoProvider, AlpacaCryptoProviderConfig, AlpacaCryptoSettings, AlpacaCryptoVenue,
};
#[cfg(feature = "provider-alpaca")]
pub use credentials::{AlpacaCredentials, CredentialsSource, KeyIdentity, Refusals};
/// Re-exported provider account selector (`Paper`/`Live`); the actual
/// credentials are resolved from the environment by `oxidized_alpaca` keyed on
/// this. Surfaced so embedders (e.g. `datamancerd`) can build provider configs
/// without depending on `oxidized_alpaca` directly.
#[cfg(feature = "provider-alpaca")]
pub use oxidized_alpaca::AccountType;
#[cfg(any(feature = "provider-alpaca", feature = "provider-yahoo"))]
pub use runtime::SettingsSource;
#[cfg(feature = "provider-yahoo")]
pub use yahoo::{YahooProvider, YahooProviderConfig, YahooSettings};
