//! Instruments, event builders and fakes shared by the integration tests.
// Each test binary compiles this module and uses only some of it.
#![allow(dead_code)]

use datamancer_core::{AssetClass, Instrument, ProviderId};

/// An Alpaca equity.
pub fn equity(symbol: &str) -> Instrument {
    Instrument::new(ProviderId::new("alpaca"), AssetClass::Equity, symbol)
}

/// An Alpaca crypto pair.
pub fn crypto(symbol: &str) -> Instrument {
    Instrument::new(ProviderId::new("alpaca"), AssetClass::Crypto, symbol)
}
