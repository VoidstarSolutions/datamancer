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
- **A client is one value many tasks share.** Every method takes `&self`, and
  clones share one session (see [One client, many tasks](#one-client-many-tasks)).
- **A call does not wait for ever**, and the connection says how it stands and
  why it ended (see [The link](#the-link)).
- The timestamp triple (`source_ts`, `seq`, `rx_ts`) crosses verbatim;
  `rx_ts` is observability-only and never synthesized client-side.
- A refused request surfaces as `ClientError::Refused` with a `Refusal`: its
  `code`, the daemon's `verdict` on what it calls for, and a message —
  identical across transports.
- **Loss is never silent.** What a slow consumer misses surfaces in-band as
  `ControlKind::Gap` (a numbered `seq` hole): from the daemon when its resume
  buffer overflows, and over WebSocket also from the client when its own event
  buffer does. On iceoryx2 a consumer that takes nothing for `STALL_LIMIT` is
  disconnected. On WebSocket, on an event frame of a known `type` that the client
  cannot decode, or a text that is not JSON, the client closes the connection:
  the stream ends, pending and later control calls fail with
  `ClientError::Ended`, and the daemon drops the client's subscriptions. A frame
  of a `type` the client does not know (one a newer server added) is skipped; if
  it was data, its `seq` slot reads as a hole. A stream that ends after a
  `SessionClosing` control closed gracefully; one that ends without it lost its
  tail: its connection was lost, say, or the daemon gave up on it (see
  [Loss contract](#loss-contract)). On iceoryx2 the
  event stream and every query stream also end when the control connection
  closes, a killed daemon included, after delivering what was already published;
  a query that had not reached its terminal event then yields
  `ClientError::QueryDropped`, or `ClientError::Refused` if the daemon had told
  that it ended on an error there (see
  [Bounded historical queries](#bounded-historical-queries)). The close is seen
  by a task on the runtime `connect` was called on, so it is seen only while
  that runtime is being driven; it needs I/O and time enabled. Reconnect policy
  is the consumer's choice.
- A provider's errors are no control and never ride the event stream; read them,
  with connectivity, from `Client::snapshot` (the provider's `notices` and
  `last_error`) or from the health view (its `notices` and `detail`).

## One client, many tasks

`connect` returns the client and its event stream as two values, so one task can
drain the stream while others make calls. The client is `Clone + Send + Sync`
and every method takes `&self`: clone it into each task that needs it. The
clones share one session and one event stream, their calls run at once, and the
daemon applies a session's `subscribe`s and `unsubscribe`s in the order the calls
were first polled.

A pair belongs to the session, not to a clone or a task: one `unsubscribe` lets it
go for every clone and every task that subscribed to it, one whose `subscribe` was
refused `already_so` included. Tasks that share a pair agree among themselves on
when to unsubscribe.

`close(&self)` asks the daemon to end the session for every clone, and returns
when the teardown starts. The event stream goes on to its end: read it, or drop
it. Dropping the last clone ends the session too. A `close` stands from its first
poll: dropping its future, as a caller's `timeout` does, does not withdraw it.

A second `close` changes nothing. On iceoryx2 the daemon may still answer another
call made after a `close`, a `subscribe` or an `unsubscribe` with
`session_closed`. On WebSocket nothing is sent behind a `close`. A call without an
answer fails with `ClientError::Ended` once the connection has ended, so read the
stream, or drop it, while waiting for one.

Any other call dropped or timed out while its request waits its turn to be written
is not sent. The one request already taken as the next to write is sent all the
same, though no byte of it may be written yet.

A dropped call that was sent is not undone, with one exception: a `subscribe` or
a `query` whose future was dropped, or that timed out, leaves nothing held. What
the daemon still opens for it is given back when its answer comes, and a pair
the client holds by another subscribe is kept. Two cases can leave something
held all the same: the daemon can give up on the request that gives it back, and
a query whose answer cannot be read has no id to cancel it by. An `unsubscribe`
that was dropped or timed out may leave its pair held; calling it again settles
it.

`daemon_version()` is the version the daemon told at connect.

## The link

`Client::link()` returns a `LinkWatch` on the connection. It is cloneable and
outlives the client. `status()` reads the `LinkStatus` as it stands,
`changed()` waits for one that differs from the last it returned, and `ended()`
waits for the end and says why it came:

| `LinkStatus` | Means |
| --- | --- |
| `Up` | The daemon has been heard from within its time. |
| `Unresponsive` | Nothing was heard for `LinkWatch::MISSED_BEATS` of the daemon's beats. It ends no call and no stream; the next thing the daemon sends on the connection makes the link `Up`. |
| `Ended(LinkEnd)` | The connection has ended, and the session with it. Final. `LinkEnd` is `Closed` (this client was closed, or its last clone dropped), `Shutdown` (the daemon said it was shutting down), `Unreadable { reason }` (this client could not read what the daemon sent, so connecting again to the same daemon will probably not help) or `Lost { reason }` (anything else). |

```rust,no_run
use datamancer_client::{Client, LinkStatus};

# async fn run<C: Client>(client: &C) {
let mut link = client.link();
while let Some(status) = link.changed().await {
    match status {
        LinkStatus::Unresponsive => eprintln!("the daemon has gone silent"),
        LinkStatus::Ended(end) => eprintln!("the connection has ended: {end}"),
        _ => {}
    }
}
# }
```

The daemon beats once a second on a client's connection; `LinkWatch::heartbeat()`
says so.

A call that gets no answer it can read fails in one of these ways:

- **`ClientError::Ended(LinkEnd)`**: the connection has ended. Every later call
  that asks the daemon something fails so too.
- **`ClientError::Transport`**: its reply could not be read, or, over WebSocket,
  the request could not be written. A WebSocket connection that breaks can show
  here first, on a call made before the client has seen the end; `link()` says
  when it has.
- **`ClientError::TimedOut`**: no answer came in time. A call waits
  for the bound the daemon states in its `hello` reply (35 s) and
  `LinkWatch::MISSED_BEATS` beats more, 38 s in all. It says nothing of the
  connection, which goes on, and the request may still take effect. The daemon's
  own bound runs out first, so a daemon that is alive usually answers before
  this, with the refusal `timed_out`. `WsClient::connect` takes 38 s at most,
  from the dial to the answer to its `hello`; `Iceoryx2Client::connect` has no
  limit.

`ClientError::verdict()` says what a failed call calls for, as a
[verdict](#refusals-codes-and-verdicts): a refusal's own, or the client's reading
of an ended connection (`relink`, unless it is `Closed` or `Unreadable`), of a
call that timed out (`later`) and of a request too long to send (`refused`). It is `None` where the client cannot tell.
`ClientError::may_have_taken_effect()` says of any failed call whether its
request may have been carried out all the same.

The end of the event stream and the end of the link are two facts. A link that has
`Ended` can leave events still to be read. On iceoryx2 either end can be seen
first: a stream that yields `SessionClosing` usually ends while the link is still
`Up`, and `Iceoryx2Client`'s rustdoc says how the two stand after each ending. Over
WebSocket the link has `Ended` by the time the stream ends.

## Bounded historical queries

`query(&QuerySpec)` opens a **bounded** historical range and returns
`(QueryId, Self::Query)` — a second, query-scoped stream that is independent of
the client's subscription stream. It needs no prior subscription: the daemon
runs its own query, allocates a dedicated data service for it, and
pumps the bounded range into it. The stream's items are `Result`s: a query
that delivers its whole range ends after a terminal `SessionClosing` control. One
that does not get that far ends with an `Err` as its last item, after the events
it had:

- **`ClientError::Refused`**: the query ended on an error in the daemon: its
  fetch failed or panicked; its provider was disabled when an uncached stretch
  came due, or refused the fetch as disabled; a read of its cache failed; or the
  query was interrupted. The [refusal](#refusals-codes-and-verdicts) is the
  daemon's, with the error's text as its message.
- **`ClientError::QueryDropped`**: the daemon did not deliver the whole range for
  another cause, or the connection ended first.
- **`ClientError::Transport`**: receiving failed.

The daemon tells how the fetch ended on the control connection, apart from the
events. Once the events have ended, the stream waits to be told before it ends,
for no longer than a call waits for its answer (38 s, see [The link](#the-link)).
Told nothing by then, or by the connection's end, it ends clean if it yielded its
terminal event and with `QueryDropped` if not.

`cancel_query(QueryId)` aborts one in flight, and a stream of it still held goes
on to its end as above. `unknown_query` back means it had already finished, which
is not an error for most callers.

**Availability is not uniform, and this is deliberate rather than incidental:**

| Transport / platform | `query` |
| --- | --- |
| iceoryx2 on macOS / Linux | ✅ supported |
| WebSocket (any platform) | ❌ fails locally with `unsupported_transport`, and nothing is sent: a query's events have no way to be told from the subscriptions' on one connection |
| iceoryx2 against a Windows daemon | ❌ `connect` fails: the daemon answers `hello` with `unsupported_on_windows` — it has no iceoryx2 node to carry a stream or a query's results |

Because `Ensure` uses WS for its data plane on Windows, a link it yields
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

`timed_out`, with `later`, is the daemon's word that it had no answer within its
bound. The connection goes on, unless a credential, config or mode call refused
so then ends without a result: that ends the connection, with no second answer.
A subscribe or a query refused so is undone; an unsubscribe, a `cancel_query`, or
a credential, config or mode write already under way may still take effect, and
sending the same call again, once connected again if the connection has ended,
settles it. The full list is in the daemon README's
[Sessions](../datamancerd/README.md#sessions).

Which verdict a code usually carries is the daemon's to decide and is listed
in its README; a client reads the verdict it was sent.

A verdict this build does not know, or a reply without one, reads `refused`; a
code it does not know reads `Code::Unknown`. `provider` is `later` because not
every provider can tell a refusal for good from a fault; one that can answers
`provider_refused`. The client makes two refusals without the daemon, both with
the verdict `refused`. `unsupported_transport` is for an op its transport does
not carry: the op is not sent, and the session goes on. `bad_request` is for a
WebSocket client's name that the daemon would not take: nothing is dialed.

A request over `protocol::control::MAX_REQUEST_LINE` (1 MiB), which the daemon
would end the connection over, is not sent either, and the session goes on: the
call fails with `ClientError::RequestTooLong { length, max }`. Its `verdict` is
`Refused`, and `may_have_taken_effect` is false of it.

The codes, by subject:

| Group | Codes |
| --- | --- |
| Subscription | `duplicate_subscription`, `subscription_differs`, `not_subscribed`, `pair_closed`, `teardown_pending`, `unsupported_event_kind`, `backfill_too_old`, `backfill_not_in_past`, `persistence_required` |
| Session / client | `session_closed`, `session_busy`, `duplicate_client`, `events_already_taken`, `service_cap_exceeded` |
| Queries / platform | `unknown_query`, `unsupported_transport`, `unsupported_on_windows` |
| Credentials / config | `credential_backend_unavailable`, `key_unsendable` (`set-credentials` was given a key no check would send), `unknown_config_field`, `config_changed` (the daemon web UI's config save only) |
| Access control | `permission_denied`, `integrity_rejected` |
| Generic | `unknown_provider`, `provider_disabled`, `unauthenticated`, `provider_refused`, `bad_request`, `storage`, `config`, `provider`, `shutting_down`, `timed_out`, `internal` |

`codes.rs` is authoritative. A code a later daemon adds reads `Code::Unknown`
with the daemon's verdict, so a client that acts on verdicts needs no change
for it; removing or renaming one is a breaking change.

## Loss contract

| Transport | Overrun / backpressure                                          | Graceful close                                                                 |
|-----------|------------------------------------------------------------------|---------------------------------------------------------------------------------|
| iceoryx2  | In-band `ControlKind::Gap` — the daemon's resume buffer numbers the evicted `seq` span; the stream stays open. A reader that takes nothing for `STALL_LIMIT` (30 s) is given up on: the daemon ends its session, its event stream ends (no `Gap`, no `SessionClosing`), as on WS, and the daemon then closes the control connection. | Terminal `SessionClosing`, whether this client's `close`, the drop of its last clone or the daemon's shutdown ends the session; a reader too slow for the teardown can lose it, see below. |
| WS        | In-band `ControlKind::Gap`, from the daemon as above, and from the client for the events that found no room in `WsConfig::event_buffer`; the stream stays open, however slowly it is read. A client that takes nothing off its socket for `STALL_LIMIT`, its runtime blocked say, is disconnected: its event stream ends with no `SessionClosing`. | Terminal `SessionClosing`, whether this client's `close`, the drop of its last clone or the daemon's shutdown ends the session; one whose connection is lost first, or is too slow for the teardown, can lose it, see below. |

**A WebSocket client reads its connection on** whether or not its event stream is
read, so a slow reader holds up no call. `WsConfig::event_buffer`'s rustdoc says
what the stream yields for the events dropped. A backfill counts too: the daemon
sends it as fast as the connection takes it, so one longer than the buffer that is
read slowly becomes a `Gap`, and a [feed](#a-feed-feature-feed) does not go back
for what that `Gap` spans. Size the buffer for the longest backfill asked for. It
starts at 65536 events, where the iceoryx2 client's starts at 8192: that one full
slows the daemon and drops nothing. Memory is taken only as events wait.

**The iceoryx2 losses that are not a `Gap`** are all at the end of a stream,
and `Iceoryx2Client`'s rustdoc, which is the contract, states each: a reader the
daemon gave up on (above) loses the event it stalled on and everything after it,
its stream ending once it has read what was queued; a session that fails inside
the daemon loses what it had not published; samples stranded at the end of the
stream are lost; so is what the client had not received when receiving failed,
which has the client end the connection too, its link `Lost`, or `Unreadable`
when a symbol announcement was malformed; so is what the
daemon had not published when the control connection ended; and so is what a
reader is too slow to take while its session is being torn down (below). A
stream that yields `SessionClosing` lost nothing in any of these ways.

**An event stream reads on after `close`, and after the last clone is dropped.**
It yields what the daemon still publishes for the session, then the terminal
`SessionClosing`, and ends. The daemon gives the teardown a few seconds in all,
and less when its own shutdown is short of time: what has found no room by then
is lost, `SessionClosing` with it. On iceoryx2 that room is made by reading the
stream, so keep reading: a stream left unread slows the teardown, loses its
tail, and with its buffer full holds a blocking thread of the runtime. Over
WebSocket the client makes it by reading the connection, however slowly the
stream is read, so only a link too slow for a long backlog loses the tail. Drop a
stream that is not wanted.

On both transports the daemon closes the connection once it has published the
tail, and the client holds it open until then. It waits 38 s at most, from its
own `close` or from the daemon's word that it is shutting down, whether or not
the daemon beats, and then ends the connection itself; what the daemon publishes
later is not read. A daemon whose `shutdown_timeout_secs` is over 38 can be cut
off so, usually with its stream already whole: what takes that long is a slow
flush of the tap log or of a sink, which comes after the streams end.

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
let (client, mut events) = Iceoryx2Client::connect(cfg).await?;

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
too. Replies are matched to requests by id. Closing the client, or dropping its
last clone, ends its session, and with it every query still running: its stream
ends with `ClientError::QueryDropped`.

### WebSocket (remote)

```rust,no_run
use datamancer_client::{Client, Secret, spec::SubscriptionSpec};
use datamancer_core::{EventKind, Instrument, ProviderId};
use datamancer_client::ws::{WsClient, WsConfig};
use futures::StreamExt as _;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let mut cfg = WsConfig::new("ws://127.0.0.1:8765", "remote-chart");
cfg.auth_token = Some(Secret::new("s3cr3t".to_string()));
let (client, mut events) = WsClient::connect(cfg).await?;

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

`connect` says `hello` under the config's client name here too, and checks the
daemon's version: an incompatible one is `WsClientError::VersionSkew`, inside
`ClientError::Transport`. The name is unique among all the daemon's live sessions,
whichever transport they use; a second session of the name is refused
`duplicate_client`.

Both examples are the same shape by design: code written against `C: Client`
is transport-agnostic; only `C::Config` (`Iceoryx2Config` vs `WsConfig`) and
the `connect` call differ.

A subscription with history ahead of the live tail asks for a backfill, and
reads what it got from the returned `Subscribed`:

```rust,no_run
use datamancer_client::{Client, spec::SubscriptionSpec};
use datamancer_core::{EventKind, Instrument, Timestamp};

# async fn run<C: Client>(
#     client: &C,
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
request failed, still reach the event stream. The client keeps the subscription
instead if another call on it was told that it holds the pair.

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

# async fn run<C: Client>(client: &C) -> Result<(), datamancer_client::ClientError<C::Error>> {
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

## Obtaining a link (features `feed` and `app`)

A link to the daemon is obtained through the `Connect` trait (feature `feed`,
which implies neither transport). `Connect::connect(attempt)` yields a `Link`:
the session's `client`, its `events` stream, and `admin`, what that way of
connecting adds. A failure is a `ConnectError`: its `cause`, a `ConnectCause`,
says what went wrong, and its `retry` whether to try again. The crate provides
two:

- **`Attach<C>`** connects to a daemon that is already running and starts none.
  Its link carries no admin calls (`admin` is `()`). `Attach::new(config)` uses
  one config for every attempt; `Attach::with(|attempt| config)` builds one per
  attempt. A daemon that is not running is retried; what is not (a version skew,
  a refused token, an address that cannot be used) is on the `ConnectError`
  conversions of `ClientError` and of each client's own error.
- **`Ensure`** (feature `app`, which implies `feed`, `iceoryx2` and `ws`, off by
  default; `ws` carries the data plane on Windows) is for consumer apps that
  don't want to hand-roll discovery: it finds a running `datamancerd` on the
  (default or configured) control socket, or spawns one, waits for it to become
  ready, and connects. Its link's client is `AppClient` (`Iceoryx2Client`, and
  on Windows `WsClient`), and its `admin` is an `AdminHandle`. It adds no
  protocol semantics.

The data calls, `link()`, `watch_health()`, `daemon_version()` and `close()` are
the client's own, as [the `Client` trait](#the-client-trait-contract) says.
`AdminHandle` holds the owner's calls: `health`, `set_mode`, the credential
calls, the key checks, the config calls and `shutdown_daemon`. It is `Clone`,
every call takes `&self`, and it lasts as long as its link. Off Windows it
shares the client's connection, so its calls fail with `ClientError::Ended` or
`ClientError::TimedOut` as [The link](#the-link) says, and a held `AdminHandle`
keeps the session open until `close` or until every clone is dropped. On Windows
the admin calls ride a control pipe of their own: they take turns, have no limit
but the daemon's own `timed_out`, fail with `ClientError::Transport` when the
pipe has closed. An `AdminHandle` is valid while its link's client is open:
drop it with the link, since what it does after `close` is unspecified and
differs by platform. `link()` says nothing of that pipe.

```rust,no_run
use datamancer_client::app::{Ensure, EnsureConfig, SpawnConfig};
use datamancer_client::{Connect as _, Link};
use futures::StreamExt as _;

# async fn run() -> Result<(), Box<dyn std::error::Error>> {
let cfg = EnsureConfig::new(SpawnConfig::new("/opt/myapp/bin/datamancerd"), "my-app");
let Link { client, mut events, admin } = Ensure::new(cfg).connect(1).await?;

let view = admin.health().await?;
println!("daemon {:?}, {} streams", view.daemon.version, view.streams.len());

# let _ = client;
while let Some(event) = events.next().await {
    println!("{event:?}");
}
# Ok(())
# }
```

What `Ensure` does on each `connect`:

- **Connect-or-spawn.** It pings the control socket first; only on failure
  does it start a daemon as its `SpawnConfig` says: it spawns `binary` (detached,
  stdio to `log_path` or the platform default) and polls `ping` until ready or
  `ready_timeout` elapses. `EnsureConfig::running_only(client_name)` has no
  `SpawnConfig` and spawns none: with no daemon at the socket, the attempt fails
  as `NotRunning`, and with one that does not answer as `Transport`; either is
  retried. So it does on unix when the socket's path is a
  symlink, which no daemon binds: one that answers through it is used.
- **A lost spawn race is success.** If another process wins the
  single-instance daemon and this app's spawned child exits first, that's
  fine as long as a subsequent `ping` on the socket answers: the connect
  succeeds either way.
- **A name per attempt.** Each connect says `hello` as
  `{client_name}-{pid}-{attempt}`: `EnsureConfig::client_name`, this process's
  id and the attempt it was given. A caller that never repeats an attempt, as
  a [feed](#a-feed-feature-feed) does not, gives every link a name of its own,
  so a link made while the daemon still holds the last one's session is not
  refused `duplicate_client`. `client_name` may be up to 106 bytes
  (`EnsureConfig::MAX_CLIENT_NAME`), with no control character, so that the
  whole name is one the daemon takes on every platform.
- **Spawn-don't-supervise.** Once connected, the daemon is not monitored;
  when the event stream ends (daemon died, connection dropped), the app's
  recovery is to call `connect` again, which looks for the daemon again and
  starts one if none answers. `close` on the client closes this session only,
  not the daemon; `AdminHandle::shutdown_daemon` stops the daemon.
- **What is retried.** Follow `ConnectError::retry`: `false` means that something
  has to change first (a missing binary, a `client_name` it does not take, a
  version skew, a socket path that cannot be used), and `true` that another
  attempt may succeed, so space or bound them. The rustdoc of `ConnectCause` says
  what each cause means, and the *Failures* section of `Ensure`'s what `Ensure`
  does and does not start.
- **Version-gated.** A connect fails with `ConnectCause::VersionSkew` unless
  the daemon's version is compatible with this crate's own
  (`CARGO_PKG_VERSION`): equal major version, and — while major is `0` —
  equal minor too (pre-1.0 minor bumps are breaking by convention). The
  `ping` reports that version, and the connection that follows checks it
  again; a skew found by either is this one cause.

`AdminHandle::health()` returns a [`HealthView`] (from `datamancer-core`,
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

`Client::watch_health()` watches the daemon's health on the client's session,
and returns a `HealthStream` of `HealthView`s. It is async, and fails as any
call does. The stream yields the newest view first, then each later view,
skipping those it is read too slowly for, and ends when the session does. The
client asks the daemon once, however many callers there are; after a refusal or
an answer that cannot be used, the next call asks again. A request the daemon
has not answered stands until it does or the connection ends, and later calls
wait for that same one.

The first view is there when the call returns, and another follows when a
provider's part of it or the live/paper switch changes. An event stream left
unread holds up no view.

### Credential and mode methods

`AdminHandle` exposes the credential-broker control ops, the live/paper
switch and the key checks directly (no new protocol semantics — they map to
`set-credentials`/`get-credentials`/`clear-credentials`, `set-mode`,
`check-credentials` and `provider-status`, documented in
`datamancerd/README.md`):

```rust,no_run
# use datamancer_client::app::AdminHandle;
use datamancer_client::{ProviderCredentials, Secret};
use datamancer_core::ProviderId;

# async fn run(admin: &AdminHandle) -> Result<(), Box<dyn std::error::Error>> {
let alpaca = ProviderId::from_static("alpaca");
admin
    .set_credentials(
        &alpaca,
        ProviderCredentials::ApiKeyPair {
            key_id: "AKID".to_string(),
            secret: Secret::new("s3cr3t".to_string()),
        },
    )
    .await?;
let creds = admin.get_credentials(&alpaca).await?;
admin.clear_credentials(&alpaca).await?;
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
  ([Refusals](#refusals-codes-and-verdicts)). After `timed_out`, and after
  `ClientError::TimedOut`, the choice may still be made: set it again. Every
  other refusal leaves the mode as it was. `health` reports the daemon's `Switch`
  (`datamancer_client::Switch` and `ModeFrom`, re-exported from
  `datamancer-core`), whose mode is a wire name that `str::parse` reads back
  into a `Mode` (an `UnknownMode`, also re-exported here, for a mode this
  build does not know); the full contract is `set-mode` in
  `datamancerd/README.md`.
- **`check_credentials`** checks a key against a brokerage (such as
  `alpaca`) for a `Mode`, and **`check_held_credentials`** the key the
  brokerage's entries hold (`NothingHeld` when none does); both change
  nothing. Each answers a `protocol::control::Check`: an
  `Outcome` (`Accepted`, `Rejected`, `Unreachable`, `NothingHeld`, or
  `Unknown` for one this build does not know), a stable code and the
  provider's bounded reason, and for a check of the held key alone
  `Check::held`: that key's id, when it has one, and the entries holding it,
  empty when the key was replaced meanwhile;
  `Check::kind` reads the outcome and code as one
  `CheckKind` to match. The daemon ends a check within 10 seconds. The key
  is the same `ProviderCredentials` that `set_credentials` takes, so a key
  checked can be saved as it is.
- **`provider_status`** answers one `protocol::control::BrokerageStatus` per
  brokerage: whether its key was accepted (`Keys`) and one `EntryStatus`
  per entry, with the key it holds (`Held`: key id and environment; the key
  id is absent for a key with none, the environment when the entry names
  none), its state and its detail. The full contracts are in
  `datamancerd/README.md`.
- All six are **same-host/UDS-only** (they round-trip over the same
  control socket as `ping`/`snapshot`/…) and **peer-cred gated** on the
  daemon side — an unprivileged caller's request is rejected with
  `permission_denied` before it ever touches the credential backend. They are
  deliberately **not** on the transport-generic `Client` trait: credential
  ops are a facade/app-level concept, and the WS client must not grow them.
- Rejections surface as `ClientError::Refused` with the stable codes above
  (plus `unknown_provider`, `bad_request`, `credential_backend_unavailable`)
  — the same two-layer error model as every `Client` call.

[`HealthView`]: ../datamancer-core/src/health.rs

## A feed (feature `feed`)

A `Feed` owns what a consumer wants subscribed and keeps it so on one link and
the next. `Feed::open(connect, policy)` takes any `Connect` and returns the
`Feed`, a cloneable handle, and `FeedEvents`, the stream of what the feed
tells. One task owns the link: it connects, subscribes what is wanted, watches
the link, and connects and subscribes again when the link is lost or stays
unresponsive past `FeedPolicy::unresponsive_limit` (10 s, raised to three
beats of the link when below that). Only the feed changes what its link's
session holds. It must be opened inside a tokio runtime. (It is not a
provider's `feed` setting, which picks the market data source a provider
reads.)

```rust,no_run
use datamancer_client::app::{Ensure, EnsureConfig, SpawnConfig};
use datamancer_client::spec::SubscriptionSpec;
use datamancer_client::feed::{Feed, FeedEvent, FeedPolicy, Held, LinkState};
use futures::StreamExt as _;

# async fn run(spec: SubscriptionSpec) {
let cfg = EnsureConfig::new(SpawnConfig::new("/opt/myapp/bin/datamancerd"), "my-app");
let (feed, mut events) = Feed::open(Ensure::new(cfg), FeedPolicy::default());

// Wanted from here on, whatever becomes of the link. The answer is told as
// an event too, so the value returned need not be kept.
drop(feed.subscribe(spec));

while let Some(event) = events.next().await {
    match event {
        FeedEvent::Link(LinkState::Up { epoch, .. }) => println!("link {epoch} is up"),
        FeedEvent::Link(state) => println!("{state:?}"),
        // `Ok` is a pair the daemon holds, `Err` one it does not.
        FeedEvent::Subscription { pair, answer } => match answer {
            Ok(Held::Opened(opened)) => println!("{pair:?}: opened, {opened:?}"),
            Ok(Held::Already) => println!("{pair:?}: held already"),
            Err(refusal) => println!("{pair:?}: not subscribed, {refusal}"),
        },
        FeedEvent::Provider(health) => println!("{}: {:?}", health.provider, health.state),
        FeedEvent::Market(event) => println!("{event:?}"),
    }
}
# }
```

**What is wanted.** `subscribe(spec)` wants a spec for its pair and
`unsubscribe(&pair)` is the only thing that stops a pair being wanted; both
return at once, with or without a link. A second spec for a pair takes the
place of the first (an unsubscribe, then a subscribe). At most one request per
pair is in flight. Every link starts with nothing held, so on each link the
feed subscribes each wanted pair again, as "Across a link" below says.
`subscribe` returns an `Answer`, a future that need not be awaited: it resolves
with the daemon's first answer for the spec, or `NoAnswer::Withdrawn` when the
spec is replaced, its pair is unsubscribed or the feed closes first.

**`Ok` is subscribed, `Err` is not.** An `Answer`, and the answer in a
`FeedEvent::Subscription`, is `Ok` exactly when the daemon holds the pair, and
says how as a `Held`: `Held::Opened(subscribed)` carries what the subscribe
opened, and `Held::Already` says the daemon's session held the pair when it
was asked, so there is no `Subscribed` to give (a subscribe that timed out
and took effect all the same is answered so when it is asked again). `Err`
carries the refusal, `NoAnswer::Refused` from an `Answer`, and only one whose
verdict leaves the pair not held: `later` or `refused`. A `relink` refusal is
no answer. A spec told an `Ok` answer keeps it: when the feed asks again of
its own accord, after an `Ended` or a request left without an answer, and the
daemon answers `already_so`, no `Subscription` is told and a later `subscribe`
of the spec resolves with the answer told.

**One state per pair.** A consumer holds the last `SubscriptionState` it is
given for each wanted pair, and that is complete. The feed decides which are
given, by this precedence:

| Condition | The pair reads |
|---|---|
| No link is up, or the link is `Unresponsive` | `Down { cause: Link }` |
| The pair's subscribe has no answer on this link yet, or the daemon refused it and does not hold the pair | `Down { cause: Refused }`, with the refusal in `FeedEvent::Subscription` |
| Accepted on this link | whatever the daemon sends |

A state is given only when what the pair reads changes. Data events, `Gap`s
and `SessionClosing` are always forwarded as they are, and so is everything
for a pair the feed does not want. The feed adds a `Gap` of its own for a
subscription it opens for a pair that was given data ("Across a link"). The link is down only on evidence about the
link: its end, or its missed beats.

**What each verdict does.** The daemon's [verdict](#refusals-codes-and-verdicts)
on a subscribe is all the feed acts on:

| The answer | What the feed does | The answer told |
|---|---|---|
| accepted | holds the pair | `Ok(Held::Opened(..))` |
| refused `already_so` | holds the pair | `Ok(Held::Already)`, or the `Ok` answer the spec was told before |
| refused `later`, the pair not held | asks again on the pair's backoff while the pair is wanted | `Err` of the refusal |
| refused `later`, a pair the daemon may hold (a request of it timed out, or an `Ended` was read for it while held) | asks again on the pair's backoff: a busy daemon's refusal says nothing of what it holds | none |
| none (timed out, failed in transport) | asks again on the pair's backoff while the pair is wanted | none |
| refused `refused`, the pair not held | asks again on the next link, when the spec is subscribed again, and after the pair's provider changes `state` in health: no sooner than the pair's backoff after the refusal | `Err` of the refusal |
| refused `refused`, a pair the daemon may hold | unsubscribes the pair, so that it is known not held, then does as the row above | `Err` of the refusal, once the unsubscribe is answered |
| refused `relink` | closes the link, waits the next step of the link's backoff (`LinkState::Waiting` with the refusal as its cause), and connects again | none |

The backoff is `FeedPolicy`'s: 500 ms doubling to 30 s by default, one
schedule for the links and one per pair. A pair refused `refused` takes a step
of its schedule like any retry, and time alone brings no ask: the ask a change
of its provider's state brings is sent no sooner than that step after the
refusal. A change seen during the wait does not shorten it and is not lost
(the pair is asked once when the wait is over), each further refusal doubles
the wait up to the cap, and an acceptance starts it over. The feed's own ask
can move the provider's state (a provider with nothing else asked of it
connects for the open and goes idle when it is refused), so a pair refused for
good is asked at most once per `backoff_cap`, and a pair whose provider was
put right is asked within the pair's wait, 500 ms after a first refusal.

**Across a link.** A pair the feed subscribes on a new link is a new
subscription: its `seq` starts over. What a consumer can rely on is below;
the feed's own reckoning errs one way throughout: a backfill may repeat data
and never skips any, and a gap may be spare and is never left out.

- **The spec sent is settled per link.** When a link comes up the feed
  settles the spec it sends for each wanted pair, and every subscribe of the
  pair on that link sends it. A spec with no backfill is sent as given.
- **A backfill is taken up no later than 1 ns after the last event given.**
  The start sent lies between the spec's own start and 1 ns after the
  `source_ts` of the last data event `FeedEvents` gave for the pair. It is
  1 ns after the last one the feed knows to be of a subscription the daemon
  created for the spec it sent (`Subscribed::Created`); data of a joined
  subscription, data read before the subscribe's answer, and data that may
  be an earlier subscription's leave the start where it was.
- **Nothing later than the last event given is skipped, and data can
  repeat.** The daemon replays from the start it is sent, that start
  included; nothing is filtered. An event that shares the last `source_ts`
  given, and was not given, is not replayed: bars sent again for a period
  in progress are the common case. A pair subscribed again on the same
  link, after an `Ended`, repeats what the link gave since its first
  subscribe. A `Gap` told inside a backfill, by the daemon or by the WebSocket
  client whose `WsConfig::event_buffer` was full, leaves a hole a later
  backfill does not go back for; the consumer was given that `Gap`.
- **Given means yielded by `FeedEvents`.** A feed whose events are dropped,
  or held and not polled, takes a backfill up from the same point on every
  link. Unsubscribing a pair, or wanting another spec for it, starts over
  with the spec as given.
- **A backfill refused for where it starts goes live.** One the daemon held
  before and refuses `backfill_too_old` or `backfill_not_in_past` is asked at
  once as a live subscription with no seed, for the rest of that link; no
  `Err` is told, and the next link tries the backfill again. They are the
  only codes the feed reads by name, and for a spec the daemon never held
  they are told as `Err`.
- **What the daemon opened is told.** The answer of a backfill taken up
  carries its scope, differs from the answer told before, and is told as a
  `FeedEvent::Subscription`. An `Answer` that has resolved is not resolved
  again. A `subscribe` of a spec equal to the one so sent wants another
  spec, and its `Answer` resolves `Held::Already` when the daemon is known
  to hold the pair with it.
- **A gap for each subscription the feed opens for a pair that was given
  data.** One `Gap { span: None }`, stamped with the feed's wall clock: on a
  new link, and on the same link when a subscribe after an `Ended` is
  accepted. A pair was given data when `FeedEvents` yielded a data event of
  it since the feed sent a subscribe for the wanted spec. Where the feed
  cannot tell whether a subscription was opened, or whose the data is, it
  tells the gap: after a subscribe left without an answer, and when a spec
  takes another's place on a link and data is read before the new answer.
- **Where the gap goes.** With the first thing of the subscription that is
  given: straight after the pair's state, or straight before a data event
  read before any state of the subscription is given. For a pair first held
  on a link the gap so precedes all of the subscription's data: state, gap,
  data when the answer is known before the data is read; gap, data, then the
  state once the answer is known when it is not (the pair reads
  `Down { cause: Refused }` meanwhile). For a pair subscribed again on its
  link after an `Ended`, data read before the answer is given with no gap
  before it, and the state and the gap follow the answer. What a link still
  holds after its end is given with no gap of the feed's before it, and the
  next link's subscription tells its own.

**What is told.** `FeedEvent::Market` is the link's own events, read from the
link's stream as `FeedEvents` is polled, with the pair states and the gaps the
feed adds. The other three are what the feed
says of its own, and each is a latest value, not a queue: one `Link` state,
one `Subscription` answer per pair (told when it differs from the last for
that spec) and one `Provider` health per provider (told when it changes, and
afresh on each link). A value not read before a newer one replaces it is never
told. A link that has ended is read out before anything the feed says after
it, and of the links a consumer has not come to, only the newest one's stream
is kept: a link that comes up and ends between two polls has its events
dropped unread. `LinkState::Up::epoch` counts the feed's links from 1: `seq`
and the loss rule hold within one epoch. A link's events are told only after
an `Up` with that link's epoch: the `Up` of a link that ended before its
events were read, a latest value never told, is told as the link came up
before the first event its stream yields, and the pairs' `Down { cause: Link }`
and the next `Link` state follow that link's last event.

**Poll `FeedEvents`, or drop it.** The feed connects, subscribes and resolves
each `Answer` whether or not its events are read. The exception is a pair
whose stream the daemon ends while it holds the pair: the feed learns of that
`Ended` where the stream is read, and only then subscribes the pair again. A
`FeedEvents` that is held and not polled also leaves its link's stream unread.
Once it is dropped the feed reads each link's stream itself, discards what it
reads, and subscribes an ended pair again.

**An `Ended` is asked about, whichever subscription it closed.** A link's
stream does not say which subscription of a pair a state is of. The `Ended`
of a subscription the feed itself unsubscribed, a replaced spec's say, may be
read for a pair that is wanted again: it is given like any state, and is
followed by the states of the subscription that replaced it. After every
`Ended` it reads for a pair it holds, the feed subscribes the pair again on
the pair's backoff, so it may ask for a pair the daemon still holds. The
daemon answers `already_so`, and the pair reads the daemon's latest state, or
`Pending` when the latest read is that `Ended`: the session holds no
subscription that has ended. The answer told for the spec stands.

**`lookup()` and `admin()` are taken per use.** `feed.lookup()` gives a
`Lookup` on the link that is up at that moment (`query`, `cancel_query`,
`instruments`, `capabilities`, `snapshot`, and nothing that subscribes or
closes), and `feed.admin()` a clone of that link's `admin` value, an
`AdminHandle` under `Ensure`. Both answer `Unlinked` when no link is up; an
unresponsive link is still up. A value belongs to its link: once the link has
ended its calls fail with `ClientError::Ended`, and one that is held can keep
the ended link's session open, so take one where it is used and drop it after.

**Ending.** `feed.close().await` ends the feed for every handle and returns
once its task has stopped and its link's client is closed; dropping the last
handle does the same without waiting. `FeedEvents` then yields what the closed
link's stream still holds, and ends. Every `Answer` still waiting resolves
`Withdrawn`, as does a later `subscribe`.

The [`feed_watch`](examples/feed_watch.rs) example prints one line per thing a
feed tells, against a running daemon:

```text
cargo run -p datamancer-client --features feed,iceoryx2 --example feed_watch -- \
    alpaca-crypto:BTC/USD trade
```

## Honest scoping

Both client implementations are worked examples of a consumer-side transport,
not yet hardened public endpoints — mirroring the posture of the transport
crates they wrap:

- The **WebSocket** client is a remote, network-reachable surface. It sends
  an optional bearer token (`WsConfig::auth_token`) on the handshake, but TLS
  is out of scope — terminate it at a reverse proxy if the deployment needs
  it. To dial that proxy with a `wss://` URL, the build needs a TLS feature of
  `tokio-tungstenite`. Turn on this crate's feature `ws-native-tls` (off by
  default), which uses the platform's own TLS library, or have the app depend on
  the same version of `tokio-tungstenite` with the TLS feature it wants, which
  Cargo then turns on for this crate too. A `rustls` feature also needs a
  `rustls` crypto provider, or that connect panics. In a build with no TLS
  feature on, the connect is retried until something listens there, and then
  fails for good.
  Running against a daemon without a token configured is a deployment choice, not
  one this crate second-guesses.
- The **iceoryx2** client is same-host only (UDS control socket + shared
  memory data plane) and assumes a trusted local process boundary; it does
  no authentication of its own.

Compare the two before adding a third transport — a unified,
runtime-selectable client is a natural future extraction once the shape of
"second transport" is no longer theoretical.

[`Client`]: ./src/client.rs
