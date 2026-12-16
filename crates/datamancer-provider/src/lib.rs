//! The types a launcher and the daemon share when the launcher gives the
//! daemon a data provider's keys: which provider ([`ProviderId`]), the
//! [`Mode`] the whole stack runs in, and the [`ProviderCredentials`]
//! themselves, whose secret is a [`Secret`].
//!
//! Both sides read and write these values as JSON, and this crate is the
//! definition of that wire they share. It does no I/O. [`ProviderCredentials`]
//! is datamancer's one credential type: the daemon's store, its
//! `set-credentials` and `check-credentials`, and the client all use it. The
//! provider id is core's own [`ProviderId`], re-exported, so an id checked
//! here is the id the rest of datamancer uses.

#![forbid(unsafe_code)]

macro_rules! refuse {
    ($refusal:ident; $($visit:ident($kind:ty)),* $(,)?) => {
        $(fn $visit<E: serde::de::Error>(self, _: $kind) -> Result<Self::Value, E> {
            Err($refusal())
        })*
    };
}

mod credentials;
mod field_value;
mod mode;
mod secret;

pub use credentials::ProviderCredentials;
pub use datamancer_core::{InvalidProviderId, ProviderId};
pub use mode::{Mode, UnknownMode};
pub use secret::Secret;
