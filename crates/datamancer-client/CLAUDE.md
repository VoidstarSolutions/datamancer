# datamancer-client

Consumer-side surface for datamancerd: the shared control vocabulary
(`spec`, `codes`, `protocol::{uds,ws}`) and, behind features `ws` /
`iceoryx2`, the two `Client` trait implementations.

## Invariants / stance

- **`#![forbid(unsafe_code)]` on every platform** (no EXT-1 exception): the
  Windows named-pipe owner-SID + integrity checks before privileged sends
  (review B1, #36) live in `win_pipe`, but all Win32 FFI is delegated to the
  shared, audited `datamancer-winsec` crate — this crate itself no longer
  depends on `windows-sys` and has no `unsafe` of its own. `[lints] workspace
  = true`.
- **Depends on `datamancer-core`, `datamancer-provider` (its `Mode`, which
  `set-mode` takes, and its `ProviderCredentials` and `Secret`, which the
  credential ops take, re-exported at the root) + the transport crates only —
  never the `datamancer` orchestrator.** The orchestrator re-exports this crate
  (features `client-ws`/`client-iceoryx2`), not the reverse.
- **The vocabulary is the operator contract.** JSON shapes and stable code
  strings moved here verbatim from `datamancerd`; changing either is a
  breaking change guarded by the moved regression tests. `datamancerd`
  re-imports them — one definition.
- **The trait is generic (assoc types), not dyn.** Transport is a
  compile-time choice. Runtime selection is a consumer-side enum, deferred.
- **A client is one cloneable value.** `connect` returns it beside its event
  stream; every method takes `&self`, `close` included, and the clones share one
  session. On iceoryx2 dropping the last clone ends the session; on WS only
  `close` does.
- **Two-layer errors.** Daemon rejections → `ClientError::Refused` with a
  stable code and the daemon's verdict (identical across transports). A call
  left without an answer is `ClientError::Ended` (the connection has ended, and
  why) or, on iceoryx2, `ClientError::TimedOut` (this call's limit). Only
  transport failures are the per-impl `Error` type, `ClientError::Transport`: a
  WS call whose request could not be written fails so when the reader has not
  yet seen the connection end. The stream of a query that ended on a
  failed fetch in the daemon ends with `Refused` too, as the last item.
- **One task owns the iceoryx2 client's control socket** (`run_control` in
  `iceoryx2.rs`). It alone reports the `LinkStatus`, decides how the link ended,
  and gives back what an answer nobody read left held (`pairs.rs`). It keeps
  what the daemon tells of each query's end until that query's stream asks for
  it (`iceoryx2/queries.rs`). It reports the link's end before it lets any
  caller or stream go. It reads on after `close` and after the last clone is
  dropped, until the daemon closes the connection or the time of one call is up.
- **The figures are the daemon's.** The `hello` reply states the beat (1 s) and
  the answer bound (35 s); the client's limits derive from them: `Unresponsive`
  after three silent beats, a call, the wait on an ending session and a query
  stream's wait to be told its end after the bound and three beats (38 s). WS
  states neither, so its link has no heartbeat and its calls no limit.
- **Loss contract is documented, not normalized.** iceoryx2: in-band
  `ControlKind::Gap`, with the losses no `Gap` reports, and every way the
  stream ends, listed in the `Iceoryx2Client` rustdoc, which is the contract.
  WS: stream end. A session that is closed ends its stream with a terminal
  `SessionClosing`, whichever side closed it: the stream reads on after `close`
  and, on iceoryx2, after the last clone is dropped. A reader too slow for the
  daemon's teardown can miss it; the rustdoc of each client has the exceptions.
  The client never synthesizes events (`rx_ts` included).
- **Pinned versions in lockstep:** tokio-tungstenite 0.29.0 and iceoryx2
  0.10.0 must match the transport crates and `datamancerd`. Separately, the
  `datamancer-client` and `datamancerd` **crate versions** must also bump in
  lockstep — `AppHandle`'s `ping` version gate compares `datamancer-client`'s
  `CARGO_PKG_VERSION` against the daemon's, and pre-1.0 that gate requires
  equal major.minor (regression-guarded by a test in `datamancerd`).

## `app` feature (find-or-spawn facade)

- **`app` implies `iceoryx2` + `ws`; `AppHandle` is same-host only, not a
  third transport.** On **unix** it is one `Iceoryx2Client` carrying control
  (UDS) + shm data. On **Windows** (Phase 4) it is a `#[cfg(windows)]`
  **hybrid**: admin ops ride the owner-DACL named-pipe `PipeControlClient`
  (same-user secure), the data plane rides a WS-loopback `WsClient` (iceoryx2
  shm is not viable on Windows). `app` pulls in `ws` for that Windows data
  plane; on unix the `ws` code compiles but the facade never touches it (every
  WS reference is `#[cfg(windows)]`), so the iceoryx2 path and all unix
  behavior are unchanged. The admin/data method error types are the cfg-split
  aliases `AdminError`/`DataError` (both `Iceoryx2ClientError` on unix; the
  pipe/WS errors on Windows) — unix public signatures are type-identical.
- **The facade adds no protocol semantics.** Every `AppHandle` method maps to
  an existing control-surface op (`ping`, `hello`/`connect` (a Windows
  client sends no `hello`: its WS connect opens it),
  `subscribe`, `unsubscribe`, `open-query`, `cancel-query`, `instruments`,
  `capabilities`, `snapshot`, `close`, `set-credentials`/
  `get-credentials`/`clear-credentials`, `get-config`/`configure-provider`/
  `remove-provider`, `set-mode`, `check-credentials`, `provider-status`,
  `shutdown`, `health`) — it composes, it does not extend,
  the vocabulary this crate already owns. Every method takes `&self`; the handle
  is not `Clone`, so tasks share one in an `Arc`. On Windows `close` ends the data
  plane alone, and the pipe serves one admin call at a time. Three methods map to
  no op: `daemon_version()` and `link()` read what the handle holds, and
  `watch_health()` is a read-only health-push subscription. It makes no call on
  the **control** connection and cannot fail synchronously (a setup failure
  just ends the returned `HealthStream` immediately). Its carrier is
  cfg-split: **unix** subscribes lazily to the daemon's `datamancer/health`
  iceoryx2 push plane on each call; **Windows** rides the WS data socket —
  the `watch-health` op is sent **eagerly at `ensure`** (so the method keeps
  its `&self`, infallible signature), which makes the Windows arm single-shot
  (the first call hands out the live stream; later calls return an ended one)
  and, on eager-subscribe failure, degrades silently to an ended stream.
- **Platform seams are internal traits, not a public abstraction.**
  `ControlEndpoint` and `DaemonSpawner` (`app::lifecycle`) isolate the
  find-or-spawn state machine from the unix-specific `TokioEndpoint` /
  `ProcessSpawner` (`app::platform`). A Windows port is a new `platform`
  module (named pipe + `CreateProcess`) implementing the same seams — never a
  widened state machine in `lifecycle.rs`.
- **`EnsureError` variants and the `ping` reply shape are app-facing
  contract.** `NoSocketPath`, `SpawnFailed`, `ReadyTimeout` (with
  `ReadyDiagnosis`), `VersionSkew`, `Connect` are matched by consuming apps;
  treat additions/removals as breaking. `Connect` wraps the data-plane connect
  failure (iceoryx2 on unix; WS on Windows); Windows adds a `#[cfg(windows)]`
  `AdminConnect` for the named-pipe admin-plane connect failure (the two planes
  are independent connections). The `ping` reply
  (`{"ok":true,"version":"…","credential_backend":"…","switch":{…}}`) is the
  daemon's control protocol, documented
  in `datamancerd/README.md` — this crate only consumes it.
