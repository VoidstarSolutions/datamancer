//! WebSocket client transport for datamancer.
//!
//! One bidirectional WebSocket connection is one session of the daemon, which
//! starts with `hello`: inbound control lines, one JSON object per text frame,
//! drive its `ClientSession`, and its multiplexed `EventStream` is serialized
//! outbound as [`EventFrame`]s, beside the replies and pushes. The instrument is
//! carried inline on every event frame (no interning). This crate owns the event
//! frames, the subprotocol token [`WS_SUBPROTOCOL`], the channel-backed
//! [`WsDataSink`], and the single-writer socket task. The control vocabulary is
//! `datamancer-client`'s; `datamancerd` owns the listener and the
//! per-connection glue that touches the orchestrator.
#![forbid(unsafe_code)]

mod error;
mod sink;
mod wire;
mod writer;

pub use error::{Result, WsTransportError};
pub use sink::WsDataSink;
pub use wire::{
    DecodeError, Decoded, EventFrame, MAX_LINE, WIRE_VERSION_REFUSAL, WS_SUBPROTOCOL, from_wire,
    to_wire,
};
pub use writer::{Outbound, OutboundLines, PING_EVERY, WriterEnd, outbound, run_writer};
