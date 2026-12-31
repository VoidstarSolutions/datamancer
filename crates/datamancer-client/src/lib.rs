//! Consumer-side surface for datamancerd: the control **vocabulary** shared
//! by every transport (subscription specs, stable error codes, request/reply
//! types) and, behind features, concrete clients (`ws`, `iceoryx2`)
//! implementing one generic [`Client`] trait.
//!
//! The vocabulary is the operator-facing contract extracted from the daemon:
//! the JSON shapes and stable code strings here must not change without a
//! breaking-change review — they are regression-guarded by tests.
//!
//! `#![forbid(unsafe_code)]` on every platform: the Windows named-pipe
//! client's owner-SID + integrity checks delegate all Win32 FFI
//! to the shared, audited `datamancer-winsec` crate.
#![forbid(unsafe_code)]

mod client;
#[cfg(any(feature = "feed", feature = "ws"))]
mod clock;
mod error;
mod health;
// What both clients read of the answer to their `hello`.
#[cfg(any(feature = "ws", feature = "iceoryx2"))]
mod hello;
mod link;
#[cfg(any(feature = "app", feature = "iceoryx2", feature = "ws"))]
mod version;

#[cfg(feature = "app")]
pub mod app;
pub mod codes;
#[cfg(feature = "feed")]
mod connect;
#[cfg(feature = "iceoryx2")]
mod faults;
#[cfg(feature = "feed")]
pub mod feed;
#[cfg(feature = "iceoryx2")]
pub mod iceoryx2;
// Who holds each subscribed pair, for both clients.
#[cfg(any(feature = "ws", feature = "iceoryx2"))]
mod pairs;
pub mod paths;
pub mod protocol;
// The control lines both control clients read.
#[cfg(feature = "iceoryx2")]
mod reply_lines;
pub mod spec;
#[cfg(all(test, any(feature = "ws", all(unix, feature = "iceoryx2"))))]
mod test_log;
// Windows named-pipe server-identity check, shared by the iceoryx2 control
// connection and the app-facade ping (both named-pipe clients).
#[cfg(all(windows, feature = "iceoryx2"))]
mod win_pipe;
// Standalone named-pipe control client for the Windows hybrid admin plane:
// admin ops over the pipe, data over WS. `pub` so `PipeControlError`
// (the transport error of the Windows `AdminHandle`) is a
// publicly reachable type; `PipeControlClient` itself stays `pub(crate)`. Test
// builds have it on every platform: only its `connect` needs a named pipe.
#[cfg(all(any(windows, test), feature = "iceoryx2"))]
pub mod pipe_control;
#[cfg(feature = "ws")]
pub mod ws;

pub use client::Client;
#[cfg(feature = "feed")]
pub use connect::{Attach, Connect, ConnectCause, ConnectError, Link, PathSetting};
pub use datamancer_core::{LiveScope, STALL_LIMIT, ScopeMismatch, ScopeName, Subscribed};
pub use datamancer_core::{ModeFrom, Switch};
pub use datamancer_provider::{Mode, ProviderCredentials, Secret, UnknownMode};
pub use error::ClientError;
pub use health::{HealthReporter, HealthStream};
pub use link::{LinkEnd, LinkReporter, LinkStatus, LinkWatch};
pub use paths::default_control_socket;

// The README's examples compile as doctests, so they cannot drift from the API.
#[cfg(all(doctest, feature = "app"))]
#[doc = include_str!("../README.md")]
struct ReadmeDoctests;

/// This crate's version — the client side of the daemon's ping version gate.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    /// A mode read back from a switch names its parse error through this
    /// crate, beside the `Mode` it re-exports.
    #[test]
    fn a_mode_read_back_names_its_error_here() {
        let parsed: Result<crate::Mode, crate::UnknownMode> = "sideways".parse();
        assert!(parsed.is_err());
    }
}
