//! The control protocol, one vocabulary ([`crate::spec`], [`crate::codes`])
//! for every surface: newline-delimited JSON on the control socket, and the
//! same lines as text frames on a WebSocket connection.

pub mod control;
