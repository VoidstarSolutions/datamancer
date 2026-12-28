# datamancer-client

Consumer-side surface for [`datamancerd`](../datamancerd): the control
**vocabulary** shared by every transport (subscription specs, stable error
codes, request/reply framings) plus, behind features `ws` and `iceoryx2`, two
concrete implementations of one generic [`Client`] trait — one connection,
one multiplexed event stream, transport chosen at compile time.

This crate depends on `datamancer-core` and the relevant transport crate
only; it never depends on the `datamancer` orchestrator. `datamancer`
re-exports it (as `datamancer::client`) behind the `client-ws` /
`client-iceoryx2` features, mirroring how it re-exports the transport crates
themselves.

## The `Client` trait contract

Every implementation upholds the same contract (from the doc comment on
[`Client`] in `src/client.rs`):

- **One connection = one client = one multiplexed stream**, ordered by
  `(instrument, kind, seq)`; per-instrument demux is the consumer's concern.
- The timestamp triple (`source_ts`, `seq`, `rx_ts`) crosses verbatim;
  `rx_ts` is observability-only and never synthesized client-side.
- A refused request surfaces as `ClientError::Refused` with a `Refusal`: its
  `code`, the daemon's `verdict` on what it calls for, and a message —
  identical across transports.
- **Loss is never silent.** On iceoryx2, resume-buffer overflow surfaces
  in-band as `ControlKind::Gap` (a numbered `seq` hole), and a consumer that
  takes nothing for `STALL_LIMIT` is disconnected. On WebSocket, a slow
  consumer is disconnected — the stream ends — and on an event frame of a
  known `type` that the client cannot decode, or a text that is not JSON,
  the client closes the connection: the stream ends, pending and later
  control calls fail with `ConnectionClosed`, and the daemon drops the
  client's subscriptions. A frame of a `type` the client does not know (one a
  newer server added) is skipped; if it was data, its `seq` slot reads as a
  hole. A stream that ends after a `SessionClosing` control closed gracefully;
  one that ends without it lost its connection, was given up on or failed
  inside the daemon, or, on iceoryx2, was ended by its own client's `close` or
  drop (see [Loss contract](#loss-contract)). On iceoryx2 the event stream and
  every query stream also end when the control connection closes, a killed daemon
  included, after delivering what was already published; a query that had not
  reached its terminal event then yields `ClientError::QueryDropped`. The close is seen by
  a task on the runtime `connect` was called on, so it is seen only while
  that runtime is being driven. Reconnect policy is the consumer's choice.
- A provider's errors are no control and never ride the stream; read them,
  with connectivity, from `Client::snapshot` (the provider's `notices` and
  `last_error`) or from the health view (its `notices` and `detail`).

`connect` returns a split `(handle, events)` pair, so a consumer can issue
control calls (`subscribe`, `unsubscribe`, `snapshot`, `instruments`,
`capabilities`, `query`, `close`) while draining the event stream on another
task without contention.

## Bounded historical queries

`query(&QuerySpec)` opens a **bounded** historical range and returns
`(QueryId, Self::Query)` — a second, query-scoped stream that is independent of
the client's subscription stream. It needs no prior subscription: the daemon
runs its own query, allocates a dedicated data service for it, and
pumps the bounded range into it. The stream's items are `Result`s: a query
that delivers its whole range ends after a terminal `SessionClosing` control. One
that does not get that far, because its fetch failed or the daemon could not
otherwise deliver its range, among other causes, ends with an `Err` as its last
item (`ClientError::QueryDropped` when the daemon dropped the query first, or
`ClientError::Transport` when receiving failed). The error of a failed fetch is
not on the stream: read it from the provider's `notices`, or the daemon log.
`cancel_query(QueryId)` aborts one in flight;
`unknown_query` back means it had already finished, which is not an error for
most callers.

**Availability is not uniform, and this is deliberate rather than incidental:**

| Transport / platform | `query` |
| --- | --- |
| iceoryx2 on macOS / Linux | ✅ supported |
| WebSocket (any platform) | ❌ fails locally with `unsupported_transport` — the WS protocol has no query ops, so no wire traffic is generated and the daemon never sees the request |
| iceoryx2 against a Windows daemon | ❌ `connect` fails: the daemon answers `hello` with `unsupported_on_windows` — it has no iceoryx2 node to carry a stream or a query's results |

Because the `app` facade uses WS for its data plane on Windows, an `AppHandle`
on Windows cannot run historical queries at all. Consumers that need history on
Windows must currently go through an in-process `datamancer` query
(`Datamancer::query`) rather than the daemon.

## Refusals: codes and verdicts

A refusal carries a `Code` and a `Verdict` — identical across both transports
and regression-guarded by tests. The daemon decides what each refusal calls
for and states it as the verdict, so **act on the verdict**; match on the code
only to tell a person why, with one exception: `internal` with `relink`, below.
Neither is to be read out of the message.

| Verdict | Means |
| --- | --- |
| `already_so` | The state asked for already holds; a caller may treat it as success. The daemon states it for a subscribe of a pair held as asked (`duplicate_subscription`; the reply says what the held subscription opened), an unsubscribe of a pair not held (`not_subscribed`) and a cancel of a query that is gone (`unknown_query`). |
| `relink` | This session is finished; connect again. With the code `internal`, the call may have been carried out all the same (below). |
| `later` | The same request may succeed later, unchanged. |
| `refused` | The same request will be refused again by this daemon as it is now. |

**After `internal` with `relink`, connect again and repeat the call.** The daemon
lost the call's answer, and the call may or may not have been carried out:

- **a call that only reads** can be repeated as it is;
- **a subscription or a query** ended with its session, whether or not it had
  been opened: open it again;
- **stored credentials, a provider's config or the mode** (`set_credentials`,
  `clear_credentials`, `configure_provider`, `remove_provider`, `set_mode`): send
  the same call again. It sets one whole value, over whatever another client has
  set since, so repeating it is safe, and once it returns `Ok` the change is both
  stored and running. Reading back does not settle it: `get_credentials` answers
  what is stored, `get_config` and the `switch` in `health` what is running, and
  after a lost result the change can be stored and not running.

`internal` with `later` is another case: the connection goes on, and the call
can be repeated as it is. A `snapshot` or a `get_credentials` whose read ended
without a result is refused so, since it changed nothing.

Which verdict a code usually carries is the daemon's to decide and is listed
in its README; a client reads the verdict it was sent.

A verdict this build does not know, or a reply without one, reads `refused`; a
code it does not know reads `Code::Unknown`. `provider` is `later` because not
every provider can tell a refusal for good from a fault; one that can answers
`provider_refused`. The client states a verdict itself for the one refusal it
makes without the daemon: `unsupported_transport` is `refused`.

The codes, by subject:

| Group | Codes |
| --- | --- |
| Subscription | `duplicate_subscription`, `subscription_differs`, `not_subscribed`, `pair_closed`, `teardown_pending`, `unsupported_event_kind`, `backfill_too_old`, `backfill_not_in_past`, `persistence_required` |
| Session / client | `session_closed`, `session_busy`, `duplicate_client`, `events_already_taken`, `service_cap_exceeded` |
| Queries / platform | `unknown_query`, `unsupported_transport`, `unsupported_on_windows` |
| Credentials / config | `credential_backend_unavailable`, `key_unsendable` (`set-credentials` was given a key no check would send), `unknown_config_field`, `config_changed` (the daemon web UI's config save only) |
| Access control | `permission_denied`, `integrity_rejected` |
| Generic | `unknown_provider`, `provider_disabled`, `unauthenticated`, `provider_refused`, `bad_request`, `storage`, `config`, `provider`, `shutting_down`, `internal` |

`codes.rs` is authoritative. A code a later daemon adds reads `Code::Unknown`
with the daemon's verdict, so a client that acts on verdicts needs no change
for it; removing or renaming one is a breaking change.

## Loss contract

| Transport | Overrun / backpressure                                          | Graceful close                                                                 |
|-----------|------------------------------------------------------------------|---------------------------------------------------------------------------------|
| iceoryx2  | In-band `ControlKind::Gap` — the daemon's resume buffer numbers the evicted `seq` span; the stream stays open. A reader that takes nothing for `STALL_LIMIT` (30 s) is given up on: the daemon ends its session, its event stream ends (no `Gap`, no `SessionClosing`), as on WS, and the daemon then closes the control connection. | Terminal `SessionClosing` when the daemon ends the session; usually none when this client does, see below. |
| WS        | The daemon disconnects a slow consumer; the event stream simply ends (no in-band marker for this case). | Terminal `SessionClosing` frame, then a clean WS close.                          |

**The iceoryx2 losses that are not a `Gap`** are all at the end of a stream,
and `Iceoryx2Client`'s rustdoc states each: a reader the daemon gave up on
(above) loses the event it stalled on and everything after it, its stream
ending once it has read what was queued; a session that fails inside the daemon
loses what it had not published; samples stranded at the end of the stream
are lost; so is what the client had not received when it was closed or
dropped (below), or when receiving failed; and so is what the daemon had not
published when the control connection closed.

**Closing an iceoryx2 client stops its own reader first.** `close`, and
dropping the client, stop receiving before they ask the daemon to end the
session. The event stream yields what the client had already received and ends;
events it had not received are lost with no `Gap`, and the daemon's terminal
`SessionClosing`, published after them, is usually among them. So once its own
client is closed, a stream that ends without `SessionClosing` says nothing of
whether it was whole; one that yields it is whole. A reader on another task
cannot tell this end from a lost connection: tell it that the client was
closed. The WS client reads on after `close`, so it loses nothing this way.

## Example: connect and subscribe

### iceoryx2 (same host)

```rust,no_run
use datamancer_client::{Client, spec::SubscriptionSpec};
use datamancer_core::{EventKind, Instrument, ProviderId};
use datamancer_client::iceoryx2::{Iceoryx2Client, Iceoryx2Config};
use futures::StreamExt as _;
use std::time::Duration;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let mut cfg = Iceoryx2Config::new("/tmp/datamancerd/control.sock", "my-consumer");
cfg.poll_interval = Duration::from_millis(5);
cfg.event_buffer = 1024;
let (mut client, mut events) = Iceoryx2Client::connect(cfg).await?;

let btc_usd = Instrument::from_static(ProviderId::from_static("alpaca-crypto"), "BTC/USD");
client
    .subscribe(&SubscriptionSpec::new(btc_usd, EventKind::Trade))
    .await?;

while let Some(event) = events.next().await {
    println!("{event:?}");
}
# Ok(())
# }
```

`connect` says `hello` under the config's client name, which makes the control
connection this client's session, and checks the version the daemon answers
with. An incompatible version is `Iceoryx2ClientError::VersionSkew`, inside
`ClientError::Transport`, and names both versions. A `hello` the daemon refuses
is `ClientError::Refused` with the daemon's own code, verdict and message. A
daemon that does not know `hello` refuses it as `bad_request`: `connect` then
asks for its version with a `ping`, and an incompatible one is `VersionSkew`
too. Replies are matched to requests by id. Closing or dropping the client ends
its session, and with it every query still running: its stream ends with
`ClientError::QueryDropped`.

### WebSocket (remote)

```rust,no_run
use datamancer_client::{Client, spec::SubscriptionSpec};
use datamancer_core::{EventKind, Instrument, ProviderId};
use datamancer_client::ws::{WsClient, WsConfig};
use futures::StreamExt as _;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let mut cfg = WsConfig::new("ws://127.0.0.1:8765");
cfg.auth_token = Some("s3cr3t".to_string());
cfg.event_buffer = 1024;
let (mut client, mut events) = WsClient::connect(cfg).await?;

let btc_usd = Instrument::from_static(ProviderId::from_static("alpaca-crypto"), "BTC/USD");
client
    .subscribe(&SubscriptionSpec::new(btc_usd, EventKind::Trade))
    .await?;

while let Some(event) = events.next().await {
    println!("{event:?}");
}
# Ok(())
# }
```

Both examples are the same shape by design: code written against `C: Client`
is transport-agnostic; only `C::Config` (`Iceoryx2Config` vs `WsConfig`) and
the `connect` call differ.

A subscription with history ahead of the live tail asks for a backfill, and
reads what it got from the returned `Subscribed`:

```rust,no_run
use datamancer_client::{Client, spec::SubscriptionSpec};
use datamancer_core::{EventKind, Instrument, Timestamp};

# async fn run<C: Client>(
#     client: &mut C,
#     instrument: Instrument,
#     kind: EventKind,
#     an_hour_ago: Timestamp,
# ) -> Result<(), datamancer_client::ClientError<C::Error>> {
// An hour ago, say: the daemon refuses a start past `max_backfill_days`.
let spec = SubscriptionSpec::new(instrument, kind).with_backfill_from(an_hour_ago);
if let Some(from) = client.subscribe(&spec).await?.history_from() {
    // history from `from` leads this stream, then the live tail
    # let _ = from;
}
# Ok(())
# }
```

`SubscriptionSpec::without_seed` declines the latest-value seed;
`LiveScope::Live` says what a joiner observes. `seed` is on the wire only as
`false`. A subscribe reply, like a request, reads an absent `scope` as live, so
a bare reply is `Subscribed::created(LiveScope::DEFAULT)`. A `Created` reply
whose scope is not the one asked for is `ClientError::ScopeNotHonored`, and a
reply the client cannot read, such as one naming a scope it does not know, is a
transport error. In both cases the client has asked the daemon to drop the
subscription; events the session sent before that, or all of them if that
request failed, still reach the event stream.

`examples/backfill_tape.rs` (feature `iceoryx2`) is that subscription as a
runnable tape against a running daemon: it prints each event tagged history
or live by its `source_ts` against the daemon's reply, every in-band control,
every `seq` hole, and a summary, and its header says how to read them:

```text
cargo run -p datamancer-client --features iceoryx2 --example backfill_tape -- \
    /path/to/control.sock alpaca AAPL trade 90 25
```

When starting from discovery instead of a hand-written spec, the catalog
`Client::instruments` returns carries the same `Instrument` and `EventKind`
values `SubscriptionSpec::new` takes, so a row's instrument and its live kinds
subscribe as they are:

```rust,no_run
use datamancer_client::{Client, spec::SubscriptionSpec};

# async fn run<C: Client>(client: &mut C) -> Result<(), datamancer_client::ClientError<C::Error>> {
for info in client.instruments(None).await?.instruments {
    for kind in info.live_kinds {
        client
            .subscribe(&SubscriptionSpec::new(info.entry.instrument.clone(), kind))
            .await?;
    }
}
# Ok(())
# }
```

## App facade (feature `app`)

Behind feature `app` (implies `iceoryx2` and `ws`, off by default; `ws` carries
the data plane on Windows), `AppHandle` is a higher-level entry point for
consumer apps that don't want to hand-roll discovery: find a running
`datamancerd` on the (default or configured) control socket, or spawn one, wait
for it to become ready, and connect — returning the same split
`(handle, events)` shape as `Iceoryx2Client::connect`. It adds no protocol
semantics; every `AppHandle` method maps to an existing control-surface op.

```rust,no_run
use datamancer_client::app::{AppHandle, EnsureConfig};
use futures::StreamExt as _;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let cfg = EnsureConfig::new("/opt/myapp/bin/datamancerd", "my-app");
let (mut handle, mut events) = AppHandle::ensure(cfg).await?;

let view = handle.health().await?;
println!("daemon {:?}, {} streams", view.daemon.version, view.streams.len());

while let Some(event) = events.next().await {
    println!("{event:?}");
}
# Ok(())
# }
```

`ensure` semantics:

- **Connect-or-spawn.** It pings the control socket first; only on failure
  does it spawn `cfg.daemon_binary` (detached, stdio to
  `cfg.log_path` or the platform default) and poll `ping` until ready or
  `cfg.ready_timeout` elapses.
- **A lost spawn race is success.** If another process wins the
  single-instance daemon and this app's spawned child exits first, that's
  fine as long as a subsequent `ping` on the socket answers — `ensure`
  returns `Ok` either way.
- **Spawn-don't-supervise.** Once connected, the daemon is not monitored;
  when the event stream ends (daemon died, connection dropped), the app's
  recovery is to call `ensure` again, not to restart a handle in place.
  Deliberately stopping a daemon this app spawned is out of scope for this
  cycle (`AppHandle::close` closes this client only, not the daemon).
- **Version-gated.** `ensure` rejects with `EnsureError::VersionSkew` unless
  the daemon's version is compatible with this crate's own
  (`CARGO_PKG_VERSION`): equal major version, and — while major is `0` —
  equal minor too (pre-1.0 minor bumps are breaking by convention). The
  `ping` reports that version, and off Windows the connection that follows
  checks it again; a skew found by either is this one error.

`AppHandle::health()` returns a [`HealthView`] (from `datamancer-core`,
re-exported via the orchestrator too): a versioned, per-`(instrument, kind)`
reduction of the daemon's snapshot for app rendering. Stream health is per
pair — there is no aggregate of it across pairs, though each provider's state
summarizes that provider's pairs — and its latency/liveness fields are
wall-clock observability, never engine-decision inputs. It judges
health on evidence, not silence: a provider enabled with nothing requested is
`Idle` (not an error), except that a known fault — `Unauthenticated` — wins
over it, because the next request would hit it too; `Connecting` means a
requested substream has not connected yet; a stream's liveness is judged
from its subscription's `state` — `Live` and `Gapped` only while it is `Up`,
`Stale` only while it is `Down` on a fault (any cause but a deliberate
disable), with `since` set to when it went down; a disabled or `ended`
stream reads `Quiet` or `AwaitingData`, and a `pending` one `AwaitingData` —
a provider's errors show on its `detail` (the last one) and `notices` (the
recent ones, at most 16, oldest dropped first, a repeat folded into it at
the later time), never on a stream; a
subscribed stream with no first event yet is `AwaitingData`; a healthy stream
with nothing arriving past the threshold is `Quiet`. Each stream also carries
`state`, its subscription's `SubscriptionState` as the daemon holds it, in the
same snake-case JSON a `stream` event frame carries (`"pending"`,
`{"up":{"data":…}}`, `{"down":{"cause":…}}`, `"ended"`); schema 5 added it.
Both enums are
`#[non_exhaustive]`, so match with a wildcard arm. `Unauthenticated` is
produced on an Alpaca auth rejection, and by a live open that fails for want
of credentials;
`CompanionUnreachable` is reserved for a future IBKR-style provider that
attaches to a local companion process (nothing produces it yet, but the wire
shape is stable so consumers already parse it). `daemon.version` and
`daemon.credential_backend` come
from the `ping` handshake (`{"op":"ping"}` →
`{"ok":true,"version":"…","credential_backend":"…","switch":{…}}`), not the
snapshot itself — see `datamancerd/README.md` for the control-protocol side of `ping`.
`credential_backend` is `None` in exactly one case: an older daemon whose
pong predates the field and omits it. A current daemon always reports a
backend — it selects one at bootstrap and refuses to boot when none is
available.

Each provider entry also carries `surfaces`: its `history` and `live` surfaces
judged apart, each a `SurfaceOutcome` (`Unknown` before any attempt has
concluded, `Ok { at }`, or `Failing { at, error }` until the next success). It
is the field to read when a chart is empty while the provider reads `Connected`:
the history surface says whether the fetch failed and with what. The daemon
README's [control protocol](../datamancerd/README.md#control-protocol-newline-json)
states what each surface records.

`AppHandle::watch_health()` is a read-only subscription onto the daemon's
`datamancer/health` push plane, distinct from the request/reply `health()`
call above: it never touches the control connection, so it takes `&self`
and is infallible — a setup failure just ends the returned stream
immediately rather than surfacing an error.
On Unix the stream does not end with the daemon: it goes quiet. On Windows
it rides the daemon's socket and ends with it.

### Credential and mode methods

`AppHandle` also exposes the credential-broker control ops, the live/paper
switch and the key checks directly (no new protocol semantics — they map to
`set-credentials`/`get-credentials`/`clear-credentials`, `set-mode`,
`check-credentials` and `provider-status`, documented in
`datamancerd/README.md`):

```rust,no_run
# use datamancer_client::app::AppHandle;
use datamancer_client::{ProviderCredentials, Secret};
use datamancer_core::ProviderId;

# async fn run(handle: &mut AppHandle) -> Result<(), Box<dyn std::error::Error>> {
let alpaca = ProviderId::from_static("alpaca");
handle
    .set_credentials(
        &alpaca,
        ProviderCredentials::ApiKeyPair {
            key_id: "AKID".to_string(),
            secret: Secret::new("s3cr3t".to_string()),
        },
    )
    .await?;
let creds = handle.get_credentials(&alpaca).await?;
handle.clear_credentials(&alpaca).await?;
# let _ = creds;
# Ok(())
# }
```

- **`set_credentials`** stores (creating or rotating) credentials for a
  configured provider and applies **live**: a configured provider reconnects
  with the new credentials immediately, no daemon restart.
- **`get_credentials`** reads back the stored credentials, or `None` for a
  provider with none stored.
- **`clear_credentials`** removes the stored credentials and withdraws them
  from a running provider, which parks until `set_credentials` delivers new
  ones. The reply does not wait for the key to be out of use; the full
  contract is `clear-credentials` in `datamancerd/README.md`.
- **`set_mode`** sets the live/paper mode the whole daemon runs in (a
  `datamancer_client::Mode`, re-exported from `datamancer-provider`); `Ok`
  means the daemon persisted it and now runs in it. The daemon persists the
  choice before it applies it, and a mode file it cannot write is refused
  `config`. After `internal` with `relink` the choice may be persisted and not
  running: connect again and set it again
  ([Refusals](#refusals-codes-and-verdicts)). Every other refusal leaves the
  mode as it was. `health` reports the daemon's `Switch`
  (`datamancer_client::Switch` and `ModeFrom`, re-exported from
  `datamancer-core`), whose mode is a wire name that `str::parse` reads back
  into a `Mode` (an `UnknownMode`, also re-exported here, for a mode this
  build does not know); the full contract is `set-mode` in
  `datamancerd/README.md`.
- **`check_credentials`** checks a key against a brokerage (such as
  `alpaca`) for a `Mode`, and **`check_held_credentials`** the key the
  brokerage's entries hold (`NothingHeld` when none does); both change
  nothing. Each answers a `protocol::uds::Check`: an
  `Outcome` (`Accepted`, `Rejected`, `Unreachable`, `NothingHeld`, or
  `Unknown` for one this build does not know), a stable code and the
  provider's bounded reason, and for a check of the held key that key's id
  (`Check::key_id`); `Check::kind` reads the outcome and code as one
  `CheckKind` to match. The daemon answers within 10 seconds. The key
  is the same `ProviderCredentials` that `set_credentials` takes, so a key
  checked can be saved as it is.
- **`provider_status`** answers one `protocol::uds::BrokerageStatus` per
  brokerage: whether its key was accepted (`Keys`) and one `EntryStatus`
  per entry, with the key it holds (`Held`: key id and environment), its
  state and its detail. The full contracts are in `datamancerd/README.md`.
- All six are **same-host/UDS-only** (they round-trip over the same
  control socket as `ping`/`snapshot`/…) and **peer-cred gated** on the
  daemon side — an unprivileged caller's request is rejected with
  `permission_denied` before it ever touches the credential backend. They are
  deliberately **not** on the transport-generic `Client` trait: credential
  ops are a facade/app-level concept, and the WS client must not grow them.
- Rejections surface as `ClientError::Refused` with the stable codes above
  (plus `unknown_provider`, `bad_request`, `credential_backend_unavailable`)
  — the same two-layer error model as every other `AppHandle` method.

[`HealthView`]: ../datamancer-core/src/health.rs

## Honest scoping

Both client implementations are worked examples of a consumer-side transport,
not yet hardened public endpoints — mirroring the posture of the transport
crates they wrap:

- The **WebSocket** client is a remote, network-reachable surface. It sends
  an optional bearer token (`WsConfig::auth_token`) on the handshake, but TLS
  is out of scope — terminate it at a reverse proxy if the deployment needs
  it. Running against a daemon without a token configured is a deployment
  choice, not one this crate second-guesses.
- The **iceoryx2** client is same-host only (UDS control socket + shared
  memory data plane) and assumes a trusted local process boundary; it does
  no authentication of its own.

Compare the two before adding a third transport — a unified,
runtime-selectable client is a natural future extraction once the shape of
"second transport" is no longer theoretical.

[`Client`]: ./src/client.rs
