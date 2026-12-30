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
  A client never synthesizes events (`rx_ts` included); a feed adds the one
  kind its fold defines, a pair's state (`Down { Link }`, `Down { Refused }`,
  or `Pending` for a pair answered `already_so` whose last state read was an
  `Ended`), stamped with its own clock, and no data.
- **TLS is opt-in, for the WebSocket client alone:** `ws-native-tls` (off by
  default, implied by no other feature) lets it dial a `wss://` proxy. So does a
  TLS feature of `tokio-tungstenite` that the app turns on itself, which is
  supported too: refuse no `wss` URL for want of `ws-native-tls`. The daemon has
  no TLS of its own.
- **Pinned versions in lockstep:** tokio-tungstenite 0.29.0 and iceoryx2
  0.10.0 must match the transport crates and `datamancerd`. Separately, the
  `datamancer-client` and `datamancerd` **crate versions** must also bump in
  lockstep — `Ensure`'s `ping` version gate compares `datamancer-client`'s
  `CARGO_PKG_VERSION` against the daemon's, and pre-1.0 that gate requires
  equal major.minor (regression-guarded by a test in `datamancerd`).

## `feed` and `app` features (obtaining a link)

- **`Connect` is how a link is obtained** (`connect.rs`, feature `feed`, which
  implies neither transport): `connect(attempt)` yields a `Link { client,
  events, admin }` or a `ConnectError { retry, cause }`. `retry` is a promise
  to the caller's loop: `false` only where another attempt cannot succeed until
  something changes. `ConnectCause` is matched by consuming apps; treat
  additions and removals as breaking.
- **`Attach<C>` connects to a running daemon and starts none** (`Admin = ()`).
  It needs `C::Error: Into<ConnectError>`, which is where a client says which
  of its own failures can be retried: `Iceoryx2ClientError::VersionSkew`,
  `Iceoryx2ClientError::EndpointUnusable`,
  `WsClientError::Config`, `WsClientError::WireVersion` and
  `WsClientError::Unauthorized` cannot. A new client error variant is classed
  there.
- **`app` implies `feed`, `iceoryx2` and `ws`; `Ensure` is same-host only, not
  a third transport.** Each `connect` runs find-or-spawn again and then
  connects `AppClient`: on **unix** one `Iceoryx2Client` carrying control (UDS)
  and shm data; on **Windows** a WS-loopback `WsClient` for data, beside an
  owner-DACL named-pipe `PipeControlClient` for the admin calls (iceoryx2 shm
  is not viable on Windows). On unix the `ws` code compiles but `Ensure` never
  touches it (every WS reference is `#[cfg(windows)]`). `AdminError` is the
  cfg-split error of the admin calls.
- **`Ensure` names its client `{client_name}-{pid}-{attempt}`** off Windows,
  so a caller that never repeats an attempt, as a feed does not, is never
  refused `duplicate_client` for its own last session.
- **`AdminHandle` holds the owner's calls and no others.** `health`,
  `set_mode`, `check_credentials`, `check_held_credentials`,
  `provider_status`, `set_credentials`, `get_credentials`,
  `clear_credentials`, `get_config`, `configure_provider`, `remove_provider`,
  `shutdown_daemon`: each maps to one control-surface op and adds no protocol
  semantics. `provision` has no call: it is a launcher's op, and a daemon
  `Ensure` starts is standalone. It is `Clone` and has no `subscribe`, `unsubscribe`, `close` or
  `watch_health`: those are the link's client's, through `Client`. On unix it
  is a clone of the client, so it shares the session and keeps it open while
  held; on Windows it wraps the pipe behind a mutex, serves one admin call at
  a time, and goes on working after the data client's `close`.
- **The daemon's version on Windows.** `WsClient::daemon_version()` is
  `"unknown"`; the `ping` inside `Ensure` still gates the version, and
  `AdminHandle::health` reports it.
- **`watch_health()` is the data client's `Client::watch_health`**: async and
  fallible on every platform, asked of the daemon once per client, and
  returning a `HealthStream` that yields the newest view first, skips those it
  is read too slowly for, and ends with the session. Its carrier is cfg-split:
  **unix** is the iceoryx2 client's session, pushed when a provider's part of
  the view or the switch changes; **Windows** is the WebSocket client, pushed
  every diagnostics interval, changed or not.
- **Platform seams are internal traits, not a public abstraction.**
  `ControlEndpoint` and `DaemonSpawner` (`app::lifecycle`) isolate the
  find-or-spawn state machine from the platform's endpoint and spawner
  (`app::platform`, `app::platform_windows`). A port is a `platform` module
  implementing the same seams, never a widened state machine in
  `lifecycle.rs`.
- **What a failed attempt maps to is contract**, stated for callers on
  `ConnectCause`'s variants, `ConnectError::retry` and `Ensure`'s *Failures*
  section; change those with the code. Each thing is decided in one place:
  - `app/error.rs` maps a failed find-or-spawn to its cause and `retry`.
  - `faults::stands` is the list of I/O faults no attempt gets past.
  - `Iceoryx2ClientError::unconnected` and `connect_socket` say, for `Attach` and
    `Ensure` alike, when the control endpoint is unusable and when no daemon runs
    there.
  - `lifecycle::ensure_daemon` says when no daemon is started.
    `paths::control_socket_staging` is the rule for a path too long to bind,
    which `datamancerd` binds and validates by too.
  - `SpawnError::start` tells a missing binary from one that cannot be run.
- **A `ping` answered with a refusal is a running daemon**
  (`PingFailure::Refused`, read even if the daemon closed the connection before
  the `ping` was written): it spawns nothing and ends a wait for a spawned
  daemon. The reply to one that is not refused
  (`{"ok":true,"version":"…","credential_backend":"…","switch":{…}}`) is the
  daemon's control protocol, documented in `datamancerd/README.md`; this crate
  only consumes it.

## `feed` feature: the feed

- **One task owns the link** (`feed/task.rs`). It alone connects, asks
  anything of the link's client and closes it. `Feed` is a handle that sends
  it commands; everything about one link (its watch, its requests in flight,
  its health stream) lives for that link alone and is dropped with it, and a
  request's outcome carries its link's number, so nothing an old link says
  reaches the wanted set or the fold.
- **The rules live in two pure state machines.** `feed/wanted.rs` decides
  which pair is sent which request next, from the daemon's verdicts;
  `feed/fold.rs` decides what each pair reads. Neither holds a channel or
  waits; their only clock is one they are given. A change of rule is a change
  there, with its test beside it, never in the task. The fold knows a pair
  for as long as the wanted set does: an unsubscribed pair is given nothing,
  and what the daemon sends for it is still recorded until the set lets it
  go (`Effect::LetGo`) or the link is replaced, so a pair wanted again while
  its subscribe is in flight reads what that subscribe opened.
- **A pair refused for good waits its backoff too.** A `refused` verdict
  takes a step of the pair's backoff, and a change of its provider's state
  asks again no sooner than that step after the refusal (a change seen during
  the wait asks once when it is over; with no change, no time asks). The
  feed's own ask moves the state of a provider with nothing else asked of it
  (`Idle`, `Connecting`, `Idle`), so without the wait a pair refused for good
  is asked in a loop.
- **What the feed says of its own is latest-value slots, not a queue**
  (`feed/events.rs`): one link state, one answer per pair, one health per
  provider, one owed state per pair, behind one mutex never held across a
  wait. The link's own events are not copied: `FeedEvents` reads the link's
  stream itself and passes each event through the fold.
- **A daemon `Ended` is seen where the stream is read.** `FeedEvents` notes
  it for the task, so a feed whose events are held and never polled does not
  subscribe an ended pair again, and leaves its link's stream unread: the
  consumer's duty is to poll it or drop it. Everything else works unpolled.
- **Every `Ended` read for a held pair is asked about.** The stream carries
  no id of a subscription's lifetime, so the `Ended` of a subscription the
  feed unsubscribed may be read for a pair wanted again: it is recorded and
  given like any state, followed by the states of the subscription that
  replaced it, and the wanted set subscribes the pair again on its backoff.
  A feed may so ask for a pair the daemon still holds; the daemon answers
  `already_so`, and the fold restores the pair's reading, `Pending` in place
  of an `Ended` read before the ask. The feed errs toward asking again,
  never toward leaving an ended pair unsubscribed.
- **An answer is `Ok` exactly when the daemon holds the pair.** `Held::Opened`
  carries what an accepted subscribe opened; `Held::Already` is the daemon's
  `already_so`. `Err`, in a `FeedEvent::Subscription` and as
  `NoAnswer::Refused`, carries only a `later` or `refused` refusal; `relink`
  is no answer, and neither is `later` for a pair the daemon may hold (a
  subscribe left without an answer, or an `Ended` read while held): a busy
  daemon answers any request `timed_out`, so nothing is told and the fold
  goes on recording. A `refused` refusal for a pair the daemon may hold is
  told only after the set has unsubscribed the pair (`Pair::settling`), so
  `Err` is never told for a pair that may be held. The wanted set decides
  which answer is told: `already_so` for a spec whose told answer is `Ok`
  answers an ask the set made again of its own accord, so that answer stays,
  no `Subscription` is told, and a later `subscribe` of the spec resolves
  with it.
- **A dropped `FeedEvents` marks the slots gone** (its `Drop`). From then the
  task takes each link's stream itself, reads and discards its events through
  the fold, notes an `Ended` for a wanted pair the same way, and fills no
  slot: no link's stream is left unread. The stream of a link that has ended
  is dropped, whether `FeedEvents` was reading its tail or had not come to
  it: the task reads no ended link.
- **A link not yet read when the next arrives is dropped.** Only the newest
  link's stream waits for `FeedEvents`; an ended link that is being read is
  read out before anything the feed says after its end.
- **A link's events follow its `Up`.** A stream `FeedEvents` takes after its
  link has ended carries that link's `Up` state (`LinkEvents::up`), told
  before the first event the stream yields and not at all when it yields
  none: the one value of the feed's own that is told after a newer one
  replaced it.
- **`Lookup` and admin values are taken per use.** `Feed::lookup` and
  `Feed::admin` clone from the current link, `Unlinked` when none is up, and
  the task empties that slot when the link is over: the feed keeps no ended
  link's session open, a held value can.
- **Two counts are called `attempt`.** `LinkState`'s `attempt` counts tries
  since a link was last up; the count `Connect::connect` is given starts at 1
  and never repeats in a feed's life. A link ended for a `relink` verdict
  waits the link backoff's next step and is told as `Waiting` with
  `attempt: 1` and the refusal as its cause.
- **`FeedEvent`, `LinkState`, `NoAnswer` and `Held` are matched by consuming
  apps and closed like `ConnectCause`**; treat additions and removals as
  breaking.
- **The contract is the rustdoc** of the `feed` module, `Feed`, `FeedEvent`,
  `FeedEvents`, `Answer` and `Lookup`; the README's "A feed" section restates
  it. The fake in `feed/fake.rs` is private to the tests, which all run on
  tokio's paused clock.
