# datamancer-transport-ws

A remote WebSocket client transport for datamancer. One bidirectional WS
connection is one client: inbound JSON control frames drive that client's
`ClientSession`, and its multiplexed `EventStream` is serialized outbound as
JSON event frames. This crate owns the wire format, the channel-backed
`WsDataSink`, and the single-writer socket task; `datamancerd` (feature `ws`)
owns the listener and the per-connection glue that touches the orchestrator
(`crates/datamancerd/src/ws/`).

This is one of two worked examples of a same-host/remote client transport —
the other is `datamancer-transport-iceoryx2` (same-host, zero-copy). Compare
the two before adding a third; a unified client-transport trait is a natural
future extraction once the shape of "second transport" is no longer
theoretical.

## Connection model

- **One connection = one client.** There is no separate `open-client` request:
  connecting the socket implicitly opens the client, mirroring the UDS control
  surface's `open-client` but without a name to negotiate.
- **Single writer per connection.** Outbound event frames (from the sink) and
  outbound control replies both enqueue JSON strings onto one bounded channel;
  one writer task (`run_writer`) drains it to the socket. This guarantees
  frames never interleave mid-write and that reply/event ordering on the wire
  is deterministic (whatever order they were enqueued in). A send the socket
  does not take within the library's stall limit (`STALL_LIMIT`, 30 s, the
  bound `EventSink::publish` states) ends the
  writer and closes its channel. The writer logs nothing: it returns how it
  ended as a `WriterEnd` (drained, a send failed, or a send or the closing
  handshake stalled) for its caller to tell. A caller that watches the
  channel's `closed()` (as `datamancerd` does) then ends the connection, so a
  peer that stops reading but keeps its connection open is cut off rather
  than held for ever.

## Inbound control: `WsRequest`

Reuses the UDS control vocabulary — the same `SubscriptionSpec` body and the
same stable `codes` error table (`datamancer-client`'s `codes`, re-imported by
`datamancerd`) — but
drops the per-request `client` field (the connection already identifies the
client) and adds a correlation `id` that every request carries and every
reply echoes, because event frames and replies interleave on the shared
socket.

Requests are tagged JSON, `op` field, kebab-case:

```jsonc
{"id":1,"op":"subscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade","scope":"live","persistence":"cached_with_tap"}
{"id":2,"op":"unsubscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade"}
{"id":3,"op":"snapshot"}
{"id":4,"op":"close-client"}
```

Replies echo the request `id`:

```jsonc
{"id":1,"ok":true,"scope":"live"}
{"id":3,"ok":true,"snapshot":{ /* SystemSnapshot */ }}
{"id":5,"ok":false,"code":"unsupported_event_kind","verdict":"refused","message":"…"}
```

`close-client` with `ok:true` triggers a graceful close of this connection's
session (terminal `session_closing` frame, then a clean WS Close). There is no
`service` field on any WS reply — unlike the UDS `open-client` reply, there is
no separate per-client iceoryx2 service to name; the event stream *is* this
socket.

## Outbound events: `EventFrame`

Unlike the iceoryx2 POD, the `Instrument` is carried **inline** on every
frame — JSON is self-describing, so there is no `SymbolId` interning or
announcement-ordering race to manage. Prices cross the wire as raw `i64` and
sizes/volumes as raw `u64` `Quantity` units, both `1e-9` fixed-point (core
`Price`/`Quantity` do not derive `Serialize`). A data frame's timestamp
triple (`source_ts`/`seq`/`rx_ts`) is preserved end-to-end, and `rx_ts` is
never synthesized on decode. A control frame carries its `at` and no `seq`.

### Wire version negotiation

The event-frame version is negotiated as the WebSocket subprotocol
(`Sec-WebSocket-Protocol: datamancer.v4`, `WS_SUBPROTOCOL`). The daemon
rejects a handshake that does not offer it (HTTP 400) and echoes it on
acceptance; tungstenite-based clients get the echo validated for free. This
exists because the JSON shape alone cannot reject a *reinterpretation* of a
field: v1 (implicit — no subprotocol) carried sizes/volumes as whole base
units, v2 carries raw `1e-9` units, and `{"size":100}` parses fine under
either reading — off by 1e9x under the wrong one. v3 spelled event kinds and
bar intervals as core's text and dropped the asset class from an instrument;
v4 replaced the `subscription_changed` and `market_data_state` frames with
one `stream` frame carrying a subscription's whole state.

### 64-bit integers, exactly

Raw fixed-point fields are full-range 64-bit integers. Routine values exceed
2^53 — a 10M-share daily bar volume is `1e16` raw — so any client that parses
JSON numbers into IEEE-754 doubles (e.g. JavaScript's `JSON.parse`) silently
corrupts low-order digits. Clients must decode these fields with 64-bit
integer support (Rust `serde_json` does; JS needs a BigInt-aware parser).
`datamancer-client` is the supported consumer.

Tagged JSON, `type` field, snake_case: `trade`, `quote`, `bar`, `gap`,
`stream`, `session_closing`.

Every frame that names an instrument names its provider there and nowhere
else. A control frame carries its `at` and no `seq`; a `gap` names its
subscription's kind and carries its span when it is known (`null` when not);
a `stream` carries the subscription's whole state, in snake case (`pending`,
`up` with its data state — `realtime`, `delayed`, `frozen`, `delayed_frozen`
or `unknown` — `down` with its cause, `ended`):

```json
{"type":"gap","instrument":{"provider":"alpaca","symbol":"AAPL"},"kind":"trade","at":100,"span":{"from_source_ts":100,"to_source_ts":200}}
{"type":"stream","instrument":{"provider":"alpaca","symbol":"AAPL"},"kind":"trade","at":1,"state":{"up":{"data":"delayed"}}}
{"type":"stream","instrument":{"provider":"alpaca","symbol":"AAPL"},"kind":"trade","at":2,"state":{"down":{"cause":{"provider":"unauthenticated"}}}}
```

A client that does not know a frame type (one a newer server added) skips
the frame. In Rust, `EventFrame` is `#[non_exhaustive]` for the
same reason: a `match` on it outside this crate needs a wildcard arm, which
should skip the frame the way an `UnknownType` is skipped.

`EventFrame` serializes through serde but has no `Deserialize` impl: reading
one through serde (on its own or inside a caller's own type) would turn a
frame type a newer server added into an error, which ends the stream, where
the subprotocol promises a skip. `EventFrame::decode` is the only way to read
one. It reads one inbound text into a `Decoded`: a `Frame` of a
type this version knows, `NotAnEventFrame` (JSON that is not an object, or an
object with no `type`: control replies share the socket), or `UnknownType`
(skip it). A text that is not JSON, or a frame of a known type whose body does
not decode, is a `DecodeError`: its data is lost, and `datamancer-client`
closes the connection, which ends the event stream.

Control routing matches the iceoryx2 transport's rule: a provider's errors
are no control and have no frame — a client reads them, and connectivity, in
the health view's provider `notices` and `detail` (or the `snapshot` reply).
A subscription's state (`stream`) and its `Gap`s, and the terminal
`SessionClosing`, are carried on the stream.

## Backpressure

Each connection's outbound channel is bounded (`[ws].channel_depth`,
default 1024). A full channel makes `publish` wait up to 30 s (`STALL_LIMIT`), so a replay runs
at the speed the consumer reads. If the channel is still full, `publish` returns
`PublishOutcome::Failed` and the connection is **torn down**; so does a
failure for an event the sink cannot encode or a connection whose writer is
gone. The sink never returns `PublishOutcome::Rejected`. A consumer that
keeps reading but falls behind stays connected, and its loss arrives as a `Gap`.
Frames are never silently dropped. A reconnecting client gets a fresh session
with no attempt at replay-from-overrun in this crate.

## Security posture

This surface is **mutating and network-reachable** — a different posture from
the loopback, read-only web UI. It is guarded by an optional shared bearer
token (`[ws].auth_token`) checked at the WS handshake: a missing or wrong
`Authorization: Bearer …` header on a configured deployment gets an HTTP 401
before the WS upgrade completes. Running without a token logs a warning
(louder when bound off-loopback). TLS is explicitly **out of scope** for this
crate/surface — terminate TLS at a reverse proxy if the deployment needs it.

Treat this transport as a worked example of a remote client surface, not yet a
hardened public endpoint.

## Tests

Unit tests cover wire round-trips per frame variant (including every
subscription state on a `stream` frame, a `gap` with and without its span, and
a control's `at` and missing `seq`), frame decoding, the sink's
deliver/fail-on-full-channel behavior, and the writer's string-to-`Message`
framing. They run under normal CI (no live socket required).
