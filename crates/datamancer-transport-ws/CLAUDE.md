# datamancer-transport-ws

Remote WebSocket client transport for datamancer. One WS connection is one
session of the daemon, which starts with `hello`: inbound JSON control lines
drive a `ClientSession`; its multiplexed `EventStream` is serialized outbound
as JSON `EventFrame`s. The control vocabulary is `datamancer-client`'s, and
this crate knows none of it. This crate owns the event frames and the
subprotocol token, `datamancer.v5` (`wire.rs`), the channel-backed
`EventSink` (`sink.rs`), and the single-writer socket task (`writer.rs`). `datamancerd` (feature `ws`)
owns the listener and the per-connection orchestrator glue
(`crates/datamancerd/src/ws/`) — it is the only consumer today.

## Invariants / stance

- **`#![forbid(unsafe_code)]`.** No exception here; this crate has no
  low-level payload layout constraint that would motivate one (contrast
  `datamancer-transport-iceoryx2`, which documents its own narrow EXT-1
  carve-out).
- **Depends on `datamancer-core` only**, plus `tokio-tungstenite` as this
  crate's transport library.
  `datamancer-core` has no I/O and no orchestrator dependency; this crate
  does not depend on `datamancer` (the orchestrator pulls this crate in, not
  the reverse).
- **`tokio-tungstenite` is pinned to `0.29.0`.** `datamancerd`'s `Cargo.toml`
  pins the same version for its `ws` feature (`accept_hdr_async`, the
  handshake types); keep the two in lockstep — this crate's public
  `run_writer` takes a `Sink<Message>` from that exact tungstenite version.
- **Wire format is transport-internal.** `EventFrame` is `pub` so external
  tooling can decode it directly if needed (through `EventFrame::decode`
  only: it has no `Deserialize` impl, so an unknown frame type is skipped
  rather than ending the stream), but the JSON shape may change
  between versions. `to_wire`/`from_wire` are the supported conversion path
  between `MarketEvent` and the wire type — always go through them rather
  than constructing/matching `EventFrame` by hand.
- **Prices cross as raw `i64`, quantities as raw `u64`.** `EventFrame` holds the
  plain integers and `to_wire`/`from_wire` do the `Price(i64)`/`Quantity(u64)`
  unwrap/wrap explicitly. Core's `Price` and `Quantity` derive `Serialize` with
  the same raw integer form.
- **Instrument is carried inline, not interned.** JSON is self-describing, so
  unlike the iceoryx2 POD payload there is no `SymbolId`/announcement plane
  and no announcement-race to hold-buffer against.
- **Timestamp triple preserved verbatim.** A data frame's `source_ts`, `seq`,
  and `rx_ts` all cross unchanged; `rx_ts` stays observability-only and is
  never synthesized by `from_wire`. A control frame carries its `at` and no
  `seq`.
- **Control routing.** A provider's errors are no control and have no
  frame: a remote client reads them in the health view's provider `notices`
  and `detail`. A subscription's state (`Stream`) and its `Gap`s, and the
  terminal `SessionClosing`, are carried; every control has a frame.
  `to_wire` returns `None` only for a future data variant (`MarketEvent` is
  `#[non_exhaustive]`), which `WsDataSink::publish` hands back as `Failed`
  rather than swallowing.
- **Single-writer task ordering.** `WsDataSink::publish` and control lines
  both enqueue onto the *same* per-connection string channel; exactly one
  task (`run_writer`) drains it to the socket. `outbound(depth)` makes the
  channel's two ends together, and only `run_writer` can take from the second
  (`OutboundLines`): a sink waits for room without a limit of its own, so a
  channel drained by anything else could hold a publish for ever. Never add a
  second writer onto the same connection — two writers racing on one
  `WebSocketStream` half can interleave partial frames.
- **Lossy-on-overrun, by disconnection.** The sink's outbound channel is
  bounded; `publish` waits for room for as long as the connection's `run_writer`
  runs, which holds the consumer to the stall limit `EventSink::publish` states,
  then fails rather than silently dropping. The caller (`datamancerd`'s pump) treats a failure as "stop the
  pump, tear the connection down." The sink never returns `Rejected`. There is no drop-oldest/drop-newest buffering inside this
  crate. A consumer that keeps reading stays connected, and its loss arrives
  as an upstream `Gap`.
- **`run_writer` is transport-generic for testability.** It is generic over
  `Sink<Message> + Unpin` rather than hard-coded to a `WebSocketStream` half,
  so the writer's framing/ordering behavior is unit-testable with a plain
  `futures::channel::mpsc` sink. Each send, and the closing handshake, is
  bounded by `datamancer_core::STALL_LIMIT` (the bound `EventSink::publish`
  states): a peer that stops reading ends the writer within that limit.
  It returns how it ended (`WriterEnd`, `#[must_use]`, `#[non_exhaustive]`)
  and logs nothing; the caller, which knows the peer, tells the end. Its end closes the channel, which
  `datamancerd`'s connection watches, so the connection ends with it.

## Relationship to `datamancer-transport-iceoryx2`

These two crates are the **two worked examples** of a same-host/remote client
transport bolted onto the same `EventSink`/`ClientSession` seam — one
zero-copy and same-host-only, one JSON-over-TCP and network-reachable. Their
divergences (interned `SymbolId` vs. inline `Instrument`, POD vs. JSON,
diagnostics-plane snapshot vs. `snapshot` reply) are real design points, not
accidents; a future unified client-transport trait should be extracted from
the intersection of these two, not designed in the abstract ahead of a third
concrete transport.

## Tests

Unit tests in each module (`wire.rs`, `sink.rs`, `writer.rs`) cover wire
round-trips per frame variant (including every subscription state on a
`stream` frame, a `gap` with and without its span, and a control's `at` and
missing `seq`), frame decoding, sink deliver/fail-on-full-channel behavior,
and writer framing/shutdown. All run under normal CI — no live socket or
network required.
