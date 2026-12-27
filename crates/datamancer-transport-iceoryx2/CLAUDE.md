# datamancer-transport-iceoryx2

Same-host, zero-copy iceoryx2 transport for datamancer. Two planes:

- **Data plane** — one pub-sub service per client carrying a flat `#[repr(C)]`
  `DataPayload` that holds a compact `SymbolId` instead of the heap-backed
  `Instrument`. A second per-client announcement service publishes
  `SymbolAnnouncement`s (`SymbolId -> Instrument`), each carrying the
  instrument's `Instrument::key()` (`provider:symbol`) as UTF-8 bytes in a
  fixed `[u8; INSTRUMENT_KEY_CAPACITY]` with its length beside it. The
  capacity is the longest valid key (`ProviderId::MAX_LEN` + 1 +
  `Instrument::MAX_SYMBOL_LEN`), so every instrument interns and announces;
  there is no second spelling and no interning error. Decoding checks the
  length (it comes from another process), then `str::from_utf8`, then
  `Instrument::from_key`; a failure is a `SymbolDecodeError`, surfaced by
  `DataSubscriber::poll` as `TransportError::Announcement`.
- **Diagnostics plane** — a single byte-slice service publishing the serialized
  Phase-3 `SystemSnapshot` (not the zero-copy hot path).

## Invariants / stance

- **`#![forbid(unsafe_code)]`.** The EXT-1 gate holds: every wire payload uses
  the `#[derive(ZeroCopySend)]` derive (a *safe* generated impl) plus
  fixed-size plain fields and arrays only (`iceoryx2-bb-container`'s
  `StaticVec` trusts its stored length in its slice view, so the announcement
  keeps a bare array and checks the length itself) —
  **no** hand-written `unsafe impl`. The two core crates keep their forbid
  untouched, and so does this one. If a future payload ever needs a hand-written
  `unsafe impl ZeroCopySend`, relax *only this crate* to `#![deny(unsafe_code)]`
  + one scoped `#[allow(unsafe_code)]` with a `// SAFETY:` proof — never the
  core crates.
- **Pinned iceoryx2 version: `0.10.0`.** All builder/port method names are
  verify-against-this-version. Note 0.9.x renamed `FixedSizeByteString` →
  `StaticString` and uses `BackpressureStrategy` (no `UnableToDeliverStrategy`).
  Ports are created on `ipc_threadsafe::Service` (the default `ipc::Service` is
  single-threaded and its ports are not `Send`/`Sync`, which `EventSink`
  requires).
- **`ZeroCopySend` requires `#[repr(C)]`** (not `repr(transparent)`); the derive
  panics at compile time otherwise.
- **`SymbolId` is sink-local, not a global identity.** It is a per-service
  compaction handle; two clients may map the same id to different instruments.
  `seq` agreement across clients is by-construction (carried verbatim from the
  source-stamped event), not via the id.
- **Wire format may version.** `DataPayload`/`SymbolAnnouncement` are `pub` so
  external consumers can decode, but the layout is transport-internal and may
  change. The subscriber helper (`DataSubscriber`/`HoldBuffer`) is the supported
  decode path; Phase 5's fan-out reuses it.
- **Timestamp triple preserved.** The POD payload carries a data event's
  `source_ts`, `rx_ts`, and `seq` end-to-end; `rx_ts` stays
  observability-only and is **never** synthesized by the subscriber. A
  control takes no `seq`: its `at` rides `source_ts` and `rx_ts`, and `seq`
  is 0 and unread.
- **Control routing.** A provider's errors are no control: remote consumers
  read them, and connectivity, from the diagnostics `ProviderSnapshot`
  (`last_error`, `notices`). Every control encodes. A subscription's
  `Stream` state and its `Gap`s carry their real `SymbolId`;
  `SessionClosing` routes to `SymbolId::CONNECTION`.
- **Names are typed and versioned (`naming.rs`).** `ServicePrefix`,
  `BootScopedPrefix` and `DataServiceName` carry names across the crate
  boundary; no bare string. Their shapes and `WIRE_VERSION`'s bump rule live
  in `naming.rs`'s rustdoc; read it before changing a name or a payload. A
  consumer opens a data service, never creates it.
- **The end of a stream is not an error.** `DataSubscriber::poll` returns
  `Ok(Polled::Events(..))` or `Ok(Polled::Closed { .. })`; an `Err` is never the end
  of a stream. Its variants, and which ones a later poll carries on past, are
  in `poll`'s `# Errors` rustdoc.
- **A stalled reader is given up on.** A full subscriber makes the data
  sink's `publish` wait and send again, within the stall limit
  `EventSink::publish` states (its "Stall limit" rustdoc is the rule); a
  subscriber that stays attached but takes nothing, a killed one included
  (it stays attached until iceoryx2 cleans up its dead node), is given up
  on that way. With no subscriber attached `publish` refuses at once.
- **Two services, no mutual order.** Data and announcement services have no
  delivery-order guarantee; a data sample can outrun its `SymbolId`
  announcement. `HoldBuffer` holds unresolved samples and replays them on
  resolution — never drop/error.

## Tests

Unit tests (normal CI) protect the wire format: POD round-trips per variant,
symbol-table round-trip (longest key, non-ASCII), malformed-announcement
refusal, control routing, diagnostics codec
+ cap. iceoryx2 runtime integration tests live in `tests/iceoryx2_runtime.rs`
and are `#[ignore]`d (run with `--ignored`); they need a live iceoryx2 runtime,
and CI runs them in a step of their own.
