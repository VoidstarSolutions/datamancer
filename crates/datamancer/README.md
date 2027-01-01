# Datamancer

A unified subscription and replay layer for financial market data. Datamancer talks to whatever providers it's configured against, normalizes their messages into typed events, and presents them through a multiplexed client-session stream that downstream consumers (analysis engines, persistence sinks, UIs) consume without caring which provider any given event came from. Ordering is **per `(instrument, kind)` pair** — each subscription of a pair is a source-stamped total order (`(instrument, kind, seq)`, unique within one subscription; a later subscription of the pair starts its `seq` over); trades and quotes on one instrument are not ordered against each other, and across pairs the multiplex interleaves in arrival order rather than computing a global order.

## Status and Scope

Datamancer is an early-stage open-source library. The public API is still co-evolving with its first real consumers, and breaking changes should be expected until that surface stabilizes.

The workspace holds nine crates. `datamancer-core` carries the types and trait surface; `datamancer` is the session orchestrator, with provider and storage backends behind cargo features. The transports (`datamancer-transport-iceoryx2`, `datamancer-transport-ws`), the consumer-side client (`datamancer-client`), credential storage (`datamancer-credentials`), the credential wire a launcher shares with the daemon (`datamancer-provider`), the Windows security primitives (`datamancer-winsec`), and the server binary (`datamancerd`) have each split out into their own crate as the boundary became obvious from working code. Provider integrations and storage backends have **not** split yet — they still live in `datamancer` behind features, and will move when real coupling pain motivates it. Consumers bring in `datamancer` plus the providers and persistence backends they actually need; separate consumer *processes* depend on `datamancer-client` instead and never link the orchestrator.

The supported providers are Alpaca equities and Alpaca crypto. Provider integration is additive: adding a provider does not require changing any consumer code. An IBKR provider is reserved in the wire types (`datamancer-provider`'s `ProviderCredentials::Gateway`, and core's `ProviderState::CompanionUnreachable` and `DisconnectCause::CompanionUnreachable`) but is **not implemented**.

## What Datamancer Does

- **Provider integration.** Per-provider transports (websocket for live, REST for historical), authentication, rate-limit handling, and reconnect logic, isolated behind a unified surface. Each Alpaca provider holds one upstream stream connection shared by all its live sessions: rejected credentials from a watched source park it (a connect refused without saying whether the key is wrong or busy only after a few retries with a backoff), and any other failed connection backs off and reconnects; the exact rules are in the `providers::alpaca` module docs ("Rejected credentials").
- **Typed event production.** Provider-native messages are converted into datamancer's public event types. Consumers never see provider-specific shapes.
- **Subscription management.** A live session's subscription set is mutable at runtime: instruments and event kinds can be added or removed without tearing down the underlying connection.
- **Historical fetch.** Pulling bar (and eventually trade and quote) history for an instrument set over a date range, with pagination and rate-limit handling abstracted away.
- **Replay.** Presenting historical or persisted data as ordered events of the same types as live data. Replay always runs as fast as the consumer can drain it.
- **Stitched streams.** "Backfill the last N days, then continue with live" is a first-class operation, not something the consumer assembles by hand.
- **Connectivity reporting.** Gaps, reconnects and subscription state changes are reported in-band as event-stream entries, not via side channels. A provider's errors are notices of its health (`ProviderHealth.notices`), never on a subscription's stream.
- **Persistence.** A live tap log of received events and a local cache of historical fetches are implemented and first-class. Replay from a tap log is in scope; the session API is kept free of choices that would preclude it.

## What Datamancer Does Not Do

- **Per-instrument demultiplexing.** A client session presents one multiplexed stream over its subscription set (deterministic per `(instrument, kind)` pair, arrival-order across pairs); consumers that want per-instrument streams demux downstream.
- **Global / cross-pair ordering.** There is no total order across pairs. The multiplex interleaves (ordering key `(instrument, kind, seq)`); a globally merged, cross-pair-sorted stream is an explicit non-goal. Consumers needing strict global timestamp order buffer themselves.
- **Semantic enrichment.** No "join this trade with the most recent quote to compute the trade side." Datamancer surfaces the events; analysis on top of them belongs to consumers.
- **Provider-side time reordering.** Events are emitted in the order they were received, not re-sorted by source timestamp. Consumers that need strict timestamp ordering buffer themselves.
- **Throttled or wall-clock-paced replay.** Replay produces events as fast as the consumer drains. Modeling latency or simulating real-time pacing is a research-tool concern, not a data-layer one.

## Event Model

Datamancer's public output is a stream of `MarketEvent` (`#[non_exhaustive]`):

- `Trade { instrument, source_ts, rx_ts, seq, price, size }`
- `Bar { instrument, interval, source_ts, rx_ts, seq, open, high, low, close, volume }`
- `Quote { instrument, source_ts, rx_ts, seq, bid, ask, … }`
- `Control(Control)` — `Control { at, kind }`, carrying no `seq`. Its `ControlKind` is one of three: `Stream { subscription, state }`, a subscription's state (pending, up — with its data real-time, delayed, frozen, or delayed and frozen — down, or ended); `Gap { subscription, span: Option<GapSpan> }`, a loss of a subscription's data; and `SessionClosing`

`EventKind` is the subscription selector and maps 1:1 onto the data variants: `Trade`,
`Quote`, and `Bar(BarInterval)` over the six intervals (`OneSecond`, `OneMinute`,
`FiveMinute`, `FifteenMinute`, `OneHour`, `OneDay`). `EventKind::enumerate()` walks the
whole finite kind space, which is what makes per-instrument capability discovery possible.

> `EventKind`, `BarInterval`, and `Surface` are deliberately **not** `#[non_exhaustive]`,
> so adding an interval or a kind is a declared breaking change that every provider must
> consciously answer. Prices and sizes are fixed-point (`Price`, `Quantity`) — `1e-9`
> scaled `i64`/`u64` on the wire, not floats.

Every data variant carries three timestamp/identifier fields, with distinct roles that should not be conflated:

- **`source_ts`** — the timestamp the provider reported for the event. Source of truth for "when did this happen in the market" and the **only** timestamp engine logic should reason about. Sourced verbatim from provider data; never assigned by datamancer. An event whose provider time a `Timestamp` cannot hold is not delivered, and unlike other data loss nothing in-band marks it: no `seq` hole, no `Control` (see `MarketEvent` and `Provider`). So a bar's `source_ts` is the start of its period as its provider places it, and providers place a day's start differently; `Bar::source_ts` says what that means for matching bars across providers.
- **`seq: u64`** — an ordering number stamped **once at the source** of the authoritative stream of a subscription (one `(instrument, kind)`), in canonical delivery order, before any sink — so it is identical across all consumers of that subscription (not a per-consumer poll artifact). **The sole ordering field** for the stream, and per subscription only: one instrument's trades and quotes carry independent counters, a later subscription of the same `(instrument, kind)` starts its own, and there is no order across subscriptions (the multiplex key is `(instrument, kind, seq)`). Live mode stamps `seq` in arrival order, so replaying a subscription's substream in `seq` order reproduces that substream exactly (not the interleave of the multiplexed stream). Historical fetch stamps `seq` in source-timestamp order during fetch, so `seq` order matches market order. The delivered stream is contiguous *only while no data is lost*: a consumer that loses data (a resume-buffer or backfill-seam overflow) sees a real `seq` hole, surfaced in-band as a `ControlKind::Gap`. A `Gap` names the subscription that lost data, and its span when the loss has one. Only data is stamped: a control takes no `seq`, so two data events of a subscription with no loss between them have consecutive `seq`, and a hole means loss, told by a `Gap`. A late joiner has lost nothing: its stream is told its subscription's state, then carries data from the session's current `seq` (`Subscribed` says what else it carries).
- **`rx_ts`** — wall-clock at the moment the bytes were received from the provider, captured pre-parse. **Observability only.** Used for measuring provider-to-engine latency (`rx_ts - source_ts`), correlating engine state with external wall-clock events (logs, traces, debugger sessions), and operational monitoring. **Engine decision logic must never depend on `rx_ts`** — doing so re-introduces wall-clock as a determinism hazard. Datamancer stamps the history it fetches with the wall clock. A control has no `rx_ts`: its `at` is the wall clock when datamancer raised it.

`Control` events ride the same stream as data events because connectivity changes are part of the session's truth: a gap can invalidate downstream signals, and forcing consumers to acknowledge it in-band is safer than offering it as a separate stream they may forget to subscribe to.

`ControlKind::Stream { subscription, state }` is a subscription's state, one per subscription: `Pending` while its open is in flight and until its provider acknowledges it or a live print arrives, then `Up { data }`, where `data` says whether what the provider sends is `Realtime`, `Delayed`, `Frozen`, `DelayedFrozen` or `Unknown`; `Down { cause }` while it cannot deliver; `Ended` once it is over. It opens each subscription on a stream: a `ClientSession` tells `Pending` when it accepts a subscribe, a joiner's included, then the state the pair's session is in, or `Ended` if the open fails; a single-pair `Session` opens with its session's state. After that it is told again only when it changes, so a consumer holds the last one per subscription. A stream that falls behind is owed only the latest state, and a stream taken again may open with a `Gap` and repeat a state it already had (the `resume` module's Guarantees). Backfilled history does not bring a subscription up. The full contract is the rustdoc on `ControlKind::Stream` and `SubscriptionState` in `datamancer-core`.

## Sessions

There are two consumption handles, both fed by the same authoritative machinery.

**`Session`** is the single-pair case — one `(instrument, kind)`. It is live only, opened from
a built `Datamancer` with a `LiveScope`:

```rust
let dm = Datamancer::builder().provider_arc(provider).build()?;

// pure live, from "now", the provider's latest value first
let live = dm.session(instrument.clone(), kind, LiveScope::live(),
                      PersistenceOptions::cached().with_tap_log(true)).await?;

// pure live with no data event ahead of the first live print
let bare = dm.session(instrument.clone(), kind, LiveScope::unseeded(),
                      PersistenceOptions::none()).await?;

// stitched: backfill from `t` to the live edge, then seam into the live tail
let warm_start = dm.session(instrument, kind, LiveScope::backfill(t),
                            PersistenceOptions::cached()).await?;
```

Opening is **eager** — the live subscription begins before the call
returns. A second open of a session for the same pair *shares* the authoritative session
rather than conflicting with it.

**`ClientSession`** (`dm.client_session()`) is the primary consumer handle: it holds a
mutable `(instrument, kind)` subscription set and presents one multiplexed stream over all
of it. A `Session` is a referrer onto the same shared authoritative sessions that
back `ClientSession`.

Both expose:

- `take_events().await?` — the output stream (`Stream<Item = MarketEvent>`). Multi-shot:
  dropping and re-taking it is the resume primitive, and events missed in between surface as a
  `ControlKind::Gap` rather than vanishing.
- `close()` — explicit shutdown.

`ClientSession` additionally exposes `subscribe` / `unsubscribe` to mutate its set at
runtime without tearing down the underlying connection, and `queue_subscribe` /
`queue_unsubscribe` to place a command in its pair's order without waiting for it (commands for
one pair run in the order queued; different pairs open concurrently). A
session queues a bounded number of commands; past that the queue call is refused
with `Error::SessionBusy` and nothing is queued, so the caller retries the call.

A subscribe is checked at once, and one the check refuses tells the stream nothing. One it
accepts is told `Pending` on the stream and opens on its own, so a pair that waits on its
provider, or on its previous session's teardown, holds up no other pair's events. A failed open
is answered with its error; dropping the subscribe before its answer, or closing the session,
cancels the open. Either way the stream is told `Ended`, which may arrive without the `Pending`
before it; if an earlier `Ended` of the pair is still to be told, nothing is told of the new open
(the `resume` module's Guarantees). The answer is not ordered against the stream: a caller can
hold it before it can read either state.

Commands for a pair being opened wait for the open and run in order. Those waiting are bounded
over the whole session: one past the bound is answered `Error::SessionBusy`, whether it was queued
or awaited, and is not run. The opens in flight are bounded too: a subscribe past that bound is
answered the same, and tells the stream nothing.

The choice of explicit `close` over reference-counted lifetime keeps subscription teardown visible in code, which matters once persistence is wired up and shutdown order affects whether buffered events make it to disk.

### Bounded ranges

A bounded range of history is not a session. `Datamancer::query` reads one `(instrument, kind)`
pair over the source-time range `[from, to)` and returns a `Query`, a stream of
`Result<MarketEvent, Error>`. The read begins when `query` returns.

```rust
let request = QueryRequest::new(instrument, kind, from, to)
    .with_persistence(PersistenceOptions::cached());
let mut query = dm.query(request).await?;

while let Some(item) = query.next().await {
    let event = item?; // an `Err` is the last item
    // …
}
```

- **It yields data alone**, in source-time order, numbered by consecutive `seq` from 0 — never
  a `Control`: no `Gap`, no state, no `SessionClosing`.
- **It ends** after its last event, when the whole range was delivered, or after one `Err`, the
  failure that stopped it. The events before an `Err` are a prefix of the range: nothing after
  the failure is delivered, cached or not. The `Err` is the provider's own error for a failed
  fetch, `Error::ProviderDisabled` when the provider is disabled as an uncached stretch comes
  due, the cache's error when the read of a cached stretch fails, at its start or part-way,
  `Error::Provider` when the fetch panics, or `Error::QueryInterrupted` when the query's own
  task panics or is cancelled (its runtime shutting down).
- **Dropping it cancels it**: its provider fetch is stopped. There is no close call. A query
  held and not read waits, and loses nothing.
- **It is no subscription**: it is separate from the pair's live session. Identical queries that
  read the cache usually share one provider fetch, which is not guaranteed; one stops holding
  the others up once a single wait for its reader to make room lasts `STALL_LIMIT` (30 s), while
  a reader that makes room within that limit each time holds them up for its whole range
  ([Single-flight fetch](#single-flight-fetch)).

A range whose start is after its end is refused with `Error::InvertedRange`. An empty range
(`from == to`) ends with no item and asks nothing of the provider.

## The `Provider` trait

`Provider` is the extension point; adding a source is purely additive at the consumer
layer. Dynamic dispatch lives at the **cold** boundary (start, subscribe, history fetch) —
a provider's per-message decode loop stays monomorphic behind its own concrete
`mpsc::Sender<ProviderEvent>`.

A provider never builds a `MarketEvent`. Live, it sends core's `ProviderEvent`
(`Data`, `Connected`, `Disconnected`, `Subscription`, `SubscribeFailed`, `DataState`, `Gap`,
`Error`); history and `latest` carry `ProviderData`. The session stamps `seq` and builds every
event a consumer sees.

After every connect, a provider acknowledges (`Subscription { active: true }`), fails
(`SubscribeFailed`) or ends (`Subscription { active: false }`) each live subscription it
carries, so a quiet instrument is told from a dead subscription. After a `SubscribeFailed`
the provider keeps trying, with no new subscribe, and acknowledges the subscription once the
venue accepts it. A subscribe after a
rejected key is `SubscribeError::Unauthenticated`. A caller holds at most one live subscription of a pair
from a provider at once: a pair's next subscribe waits until the last one has closed, as
datamancer's session controller does; a provider owes a caller that breaks this only that it
does not panic.

A live handle is given its one pair once: `Provider::start_live` returns the handle,
`LiveHandle::subscribe` consumes it and returns the `LiveSubscription` that carries the pair, and
`LiveSubscription::close` ends it. A refused subscribe consumes the handle too; a caller that tries
again starts another. Start and subscribe each return their own closed error type, `StartError`
and `SubscribeError`, whose variants are the whole list of what it may answer and carry only what a
caller tells apart. Neither names the provider or the pair: its caller reached that provider for
that pair. A caller widens a `StartError` as a `SubscribeError`, whose every variant it has, and
`SubscribeError::into_error` takes the subscription, a `SubscriptionRef` whose instrument names
the provider, and gives its namesake in `Error`. A close is a release and cannot fail: it returns
a `CloseOutcome`, `Released` when it let the pair go or `AlreadyClosed` when the subscription had
already closed and held nothing to release. A venue that refuses to release the pair does not fail
the close: the provider tells its sink so as a `ProviderEvent::Error`, a health notice, then sends
`ProviderEvent::Subscription` with `active: false` and nothing after it, keeps the pair's
release, letting it go upstream on its own, and returns `Released`. The session relies on this and
waits for no other end. The caller owes nothing more.

One subscriber that stops reading holds up no other subscription's events, as `LiveHandle`'s
rustdoc states; data a provider drops for want of room is told with a `Gap` over it, and a
subscription's end still comes after its last data. Alpaca's and Yahoo's providers deliver without
waiting on any subscriber: a full subscriber is owed, for its subscription, one pending `Gap` over
what it lost (widened by each dropped data event) and the latest of each control, delivered once it
has room, its end last once it ends. An end still owed when the provider goes is delivered after
it, for up to 30 s.

| Method | Role |
| --- | --- |
| `id()` | stable provider id, used in config, control events, and storage keys |
| `supports(instrument, kind, surface)` | capability predicate, answered **per `Surface`** |
| `start_live(sink)` | open a live session, returning a `LiveHandle` to subscribe once |
| `fetch_history(request, sink)` | serve a bounded range in source-timestamp order |
| `list_instruments()` | bulk catalog for the instrument picker: the provider's symbols with their metadata, which datamancer names under the provider's id (default: empty) |
| `capabilities(instrument)` | on-demand per-contract lookup (default: `None`) |
| `latest(instrument, kind)` | one-shot most-recent value, to seed a live subscription (default: `None`) |
| `metrics()` | optional byte / rate-limit counters from inside the decode loop |
| `enabled()` | whether a runtime settings source has this provider parked |

Routing is exact: a session is served only by the registered provider whose `id()` is the
instrument's `provider()`. An id no registered provider owns is `Error::UnknownProvider`,
for a session and a query alike.

`Surface::{Live, History}` is the axis that keeps the two data paths honest. They genuinely
differ and neither contains the other — Alpaca's equity websocket streams only minute and
daily bars while its REST endpoint serves five intervals. Collapsing them into one
predicate makes a provider either over-promise a backfill it cannot serve or reject a
request it could have served; datamancer shipped both bugs before this axis existed.

Capability answers are **best-effort and may be partial**: an absent field means
*unknown*, never *unsupported*.

## Subscriptions

A subscription is one `(instrument, kind)` pair, added to a `ClientSession`'s set:

```rust
let aapl = Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL");

let mut client = dm.client_session();
client.subscribe(aapl.clone(), EventKind::Trade, scope, options).await?;
client.subscribe(aapl, EventKind::Quote, scope, options).await?;
```

`scope` is a `LiveScope`: `LiveScope::live()`, the default, which delivers the provider's latest
value before the first live print, waiting for it at most `LIVE_TURN_LIMIT`; `LiveScope::unseeded()`,
which does not (one that joins while that value is awaited starts after it, and is told each `Gap`
raised meanwhile); or
`LiveScope::backfill(from)`, a backfill from `from` to the live edge seamed ahead of the live tail.
The session subscribes upstream first, buffers live arrivals while the backfill runs, and delivers
the history, then those arrivals in arrival order, then the live tail, with a `Gap` only for real
loss (the `resume` module docs list the causes). Three rules pace the replay:

1. The history and the buffered arrivals are sent only when every pacing subscriber has room. The
   session keeps taking commands and live arrivals meanwhile.
2. A subscriber the replay waits on stops pacing after 30 s (`STALL_LIMIT`) in which it takes
   nothing, or once the waits on it that began with another subscriber already having room reach
   30 s, however it reads.
   Both belong to the subscription: a client that unsubscribes and subscribes again starts new ones.
3. A subscriber full at the moment the buffered arrivals have lost a whole resume buffer, while they
   are delivered, stops pacing.

A subscriber that stops pacing gets a `Gap`. A client with no attached stream buffers the replay in
its resume buffer. `subscribe` returns a `Subscribed`: the pair's authoritative session is created
with its first subscriber's scope and later subscribers join it as is. A subscriber queued to join a
session whose open the provider then fails gets the provider's error as it is, as its creator
does: a `Provider::start_live` `StartError` or a subscribe's `SubscribeError`, as the `Error` naming
the pair's provider. A subscriber that arrives after the open failed is not told that error: it
opens the pair afresh.
`Subscribed::history_from` gives the start of the history this subscriber created, and the
type's docs say what a joiner receives. A start at or past the live edge is
`Error::BackfillFromNotInPast`. The builder can limit how far back a client backfill may start
(`max_client_backfill`, past it `Error::BackfillTooOld`) and how many client backfills fetch at
once (`max_concurrent_client_backfills`). A bounded range is a query (`Datamancer::query`,
see [Bounded ranges](#bounded-ranges)).

Subscriptions accumulate; the client session's multiplexed stream **interleaves** everything that has been requested — deterministic per `(instrument, kind)` pair (`(instrument, kind, seq)`, source-stamped within each subscription of the pair), arrival-order across pairs, never globally merge-sorted. Each `(instrument, kind)` pair is backed by a refcounted shared **authoritative session**, so two consumers of the same pair observe identical `(seq, source_ts)`. Adding the same instrument with a new event kind extends the subscription set rather than duplicating it.

## Configuration

There is no monolithic session config. What a session needs is split across three places:

**The builder** (`DatamancerBuilder`) registers providers, the optional `HistoricalCache`
and `TapLog`, and process-wide knobs such as the per-client resume-buffer size and the
client backfill limits.

**Per-call arguments** — `LiveScope` and `PersistenceOptions` are passed at `session()` /
`subscribe()` time, and a `QueryRequest` carries a query's range and options, so one
`Datamancer` serves bounded reads, pure-live and stitched consumers simultaneously.
Datamancer owns the backfill→live seam. An event stamped at or after the live edge arrives only
from the live stream; around the edge an event can still arrive twice or be missing with no
`ControlKind::Gap`. The `resume` module docs list what a `Gap` there reports.

**Per-provider configuration** is the provider's own struct, carrying two hot-reloadable
sources rather than being fixed at build time:

- `SettingsSource<T>` — `Static(T)` or `Watch(rx)`. `Watch(None)` parks a compiled-in
  provider *disabled* without tearing it down, so enabling or disabling it is a settings
  hot-apply rather than a restart. This is what `datamancerd`'s `configure-provider` /
  `remove-provider` ops drive.
- `CredentialsSource<K>`, over the provider's own credential type (a `ProviderKey`, such as
  `AlpacaCredentials`) — `Env` (for Alpaca, the deprecated legacy `ALPACA_*` variables),
  `Static`, or `Watch`. `datamancerd` wires `Watch` to its credential broker
  (`datamancer-credentials`: OS keychain / secret-service with a locked-down file fallback),
  so `set-credentials` hot-applies to a running provider. A `ProviderKey` names
  its shape as a type (`ApiKeyPairShape` or `ApiKeyShape`, in `providers::credentials`),
  which fixes the credentials it is read from, its parts and which of them is secret; no
  shipped provider takes a single API key.

Keeping these on the provider rather than on the builder is deliberate: the orchestrator
never gains a credential-source API, and a provider crate stays depending on
`datamancer-core` alone.

## Yahoo (demo)

`YahooProvider` (provider id `yahoo`, cargo feature `provider-yahoo`, off by default) is a
demo source for trying datamancer before a brokerage is connected. It needs no account and
no key. It serves daily bars only, live and history, for stocks, ETFs and crypto, using
Yahoo's own symbols (`BRK-B`, `BTC-USD`), in Yahoo's own spelling: a symbol Yahoo answers
under another spelling (`aapl` for `AAPL`) is refused, naming Yahoo's. Stock and ETF
history is split-adjusted only, so it needs an instance built with
`.adjustment(Adjustment::Split)`.

The provider's full contract (what it serves and refuses, polling and rate limits, the
rollover hold at the start of each day, history around the rollover, faults and freshness)
is its rustdoc: `datamancer::providers::yahoo`.

This is a demo source, not a market-data feed. The endpoint is unofficial and can change or
stop without notice. Do not use it for trading decisions.

## Instrument Identity

`Instrument` is `(provider, symbol)`: the provider's canonical symbol, qualified by the
provider that serves it. The provider is what makes the id unique across the union of all
sources (the same crypto pair trades on several venues); a provider's symbol is unique within
that provider. Symbol *grammar* stays provider-specific (`"AAPL"` on Alpaca equities,
`"BTC/USD"` on Alpaca crypto), and engine code holding an `Instrument` can round-trip back to
the right provider with no external lookup. It serializes as
`{"provider":"alpaca","symbol":"AAPL"}`, and its one text form is `Instrument::key`,
`"alpaca:AAPL"`, read back by `Instrument::from_key` (split at the first `:`; a provider id
never holds one).

An `Instrument` is valid by construction. `Instrument::new` checks the symbol and is the one
way to build one from text: the symbol is not empty, is at most `Instrument::MAX_SYMBOL_LEN`
(128) bytes of UTF-8, and holds no control character and no leading or trailing whitespace.
`Instrument::from_static` builds one from a literal and panics on a malformed one;
`from_key` and deserializing check the same rule. So every `Instrument` a consumer holds has
a key that reads back, and nothing downstream re-checks it. A provider skips, with a warning,
a feed message whose symbol `new` refuses, and the instrument catalog skips a listing row
whose symbol `new` refuses, rather than failing the whole reply.

The asset class is catalog metadata, not identity: it is `InstrumentMetadata::asset_class`,
present when the provider knows it. An `InstrumentEntry` holds its metadata flattened, and so
does a catalog row (`InstrumentInfo`, which holds its entry flattened), so `asset_class` sits
beside the row's `instrument`; it chooses which of a provider's `DataNote`s applies to the
row.

Beyond that pair the type stays **opaque**. Exchange, contract specification, expiry,
multiplier, and the like are not fields — a provider that needs them resolves
symbol→contract *inside itself*, which is what keeps output source-agnostic. `AssetClass`
is `#[non_exhaustive]`, so new classes are additive; see the enum for today's classes.

Identity is provider-qualified now: `(provider, symbol)`, with one text form,
`Instrument::key`, so two providers' symbols never collide. A structured-contract provider
such as IBKR is the use case most likely to ask for more, and the recorded position is that
`Instrument` gains structured fields only when a real use case demands them.

## Persistence — Historical Cache

Datamancer can back a query or a live backfill with a `HistoricalCache` (the bundled
`TursoCache` stores to a Turso/SQLite-compatible database file on disk, or
in-memory for tests). Caching is controlled per query and per session by
`PersistenceOptions`:

| `read_cache` | `write_cache` | mode      | behavior                                        |
|--------------|---------------|-----------|-------------------------------------------------|
| `false`      | `false`       | ephemeral | always fetch from the provider, store nothing   |
| `true`       | `true`        | cached    | serve covered ranges, fetch & store only gaps   |
| `true`       | `false`       | read-only | serve cache + fetch gaps, don't persist them    |
| `false`      | `true`        | refresh   | ignore coverage, re-fetch the range, overwrite  |

```rust
let dm = Datamancer::builder()
    .provider_arc(provider)
    .historical_cache(Box::new(TursoCache::open(cfg).await?))
    .build()?;

let request = QueryRequest::new(instrument, kind, from, to)
    .with_persistence(PersistenceOptions::cached());
let mut query = dm.query(request).await?;
```

### How read-through works

For a `cached()` read over `[from, to)`, the cache's `gaps()`
report tiles the range into ordered, disjoint segments: covered subranges
replay from disk; the uncovered gaps are fetched from the provider, forwarded
to the consumer, and stored back. A fetch or a cache read keeps only the data
inside the range it asked for, for a query and a live backfill alike: whatever
else the source yields is dropped, neither delivered nor stored. Because segments are
emitted in time order, the merged stream is `source_ts`-ordered and `seq` is monotonic — requesting a
year and later requesting ten years only ever fetches the missing nine (and the
end of the year, if it had not settled).

Coverage is recorded honestly: a range is "covered" only once its fetch
completes. If a provider fetch fails partway, only the confirmed prefix is
stored, when the options write the cache, so asking again fetches only the rest.
The prefix stops short of the last instant received, since the failure may have
cut between two events of that instant: that instant is not stored. An
empty result over a successfully-fetched range is legitimately covered
(markets close; symbols have an inception date).

A provider's history can lag the market, and a bar is not final until it has
closed. So a range has settled only up to one minute ago (for bars, one minute
plus one bar's length, a day counted as 25 hours). A fetch that reaches past that
point delivers everything it got, but nothing past it is covered or stored.
Asking again fetches the rest.

A query ends at its first failure: its stream yields the `Err` after the events
it had, serving no later cached span and fetching no later uncached one.

A live backfill reports a failure in-band instead. A failed or skipped fetch
ends the backfill's history with one `ControlKind::Gap` from the end of the
confirmed prefix to the live edge. The `Gap` always has a span: it starts at
the last instant received inside the fetch's range, or at the range's start
when there is none. A cached span that cannot be read is a `Gap` over that span, and one whose read
fails part-way is a `Gap` from the last instant read inside the span, or its start when there is
none, to the span's end. Either way the backfill goes on.

A failed fetch's error is recorded on the provider's history surface
(`surfaces.history`). A fetch skipped because the provider is disabled was not
made, and records nothing. A failed cache read is not the provider's failure,
and records nothing there.

The cache keeps every event of an instant: several trades or quotes can share
one `source_ts`, and a cached range replays all of them in the order they
arrived. A cache file written by an older version of the cache's schema, or
left unstamped by an older build (version 0, with cache tables), is rebuilt
empty when it is opened, and its history is fetched again as it is asked for;
a file from a newer version, or a tap-log file, is refused.

### Single-flight fetch

Within one `Datamancer` process, identical queries (the same `CacheKey`, range
included) that read the cache take turns at a per-key fetch slot. A query takes
the slot when it plans with something to fetch from a provider that is enabled,
and others that plan the same wait for it. Once it has the slot it reads the
coverage and the provider again, and lets go at once if nothing is left to fetch
or the provider is disabled. Otherwise it holds the slot until it has delivered
its whole range into its own result buffer and stored what it fetched, it fails
or is dropped, or a single wait for its reader to make room in that buffer lasts
`STALL_LIMIT` (30 s). A reader that makes room within that limit each time keeps
the slot for the query's whole range. A provider that is slow to answer is not such a
wait: the slot is held for as long as the fetch takes. The timed wait needs a
runtime with time enabled (`enable_time` or `enable_all`); without it, a query
that must wait for room while it holds the slot ends with
`Error::QueryInterrupted`. The next
then fetches only what is still uncovered. A query that let the slot go because
it was left unread still delivers its whole range as it is read, and stores what
it fetches; the next may fetch the same range meanwhile, and the cache keeps one
copy of it. Behind a `cached()` query that stored the whole range there is
nothing left, so a cold-cache parameter sweep that opens hundreds of queries over
the same window, and reads them, fetches it once; a `read_only()` query stores
nothing, so the next one fetches again. A window is not stored whole until it
has settled, so until then each query fetches its end again; end it earlier to
share one fetch.

A query that finds its provider disabled, as it plans or once its wait ends,
holds no slot. An uncached stretch at the start of its range is then refused.
One behind a cached stretch is fetched without a slot if the provider is enabled
before it comes due, and an identical query may fetch it too.

This is in-process only; coordinating fetches across processes is out of scope
(see the consumer-transport design).

### Deferred

Cache **volume** is not yet bounded — a very large fetch can fill the disk; no
eviction or granularity policy exists.

See `examples/cached_history.rs` for a runnable, credential-free demo.

## Resume

Live sessions survive consumer absence: hold the `Session` and it keeps running,
and a consumer that falls behind or re-takes its stream is owed what it lost, in an
order its guarantees set. The resume contract (its guarantees, buffering and loss
rule) is written once, in the rustdoc of the `resume` module
(`cargo doc -p datamancer --open`, or [docs.rs](https://docs.rs/datamancer) for a release); read it before touching
the client ring, the fan-out or the backfill seam.

See `examples/resume.rs` for a runnable, credential-free demo.

## Introspection

`Datamancer::snapshot()` (async, fallible) returns a `SystemSnapshot`: a
consolidated, `Serialize + Deserialize` view of runtime state, with no
transport or daemon. It composes three things:

- **Provider accounting** (`ProviderSnapshot`) — per-provider counters:
  `history_fetches` (counted per gap *segment*, not per `query()` or `session()` call),
  `history_fetch_coalesced` (single-flight dedups; backfill bypasses the
  coalescer and never counts here), `live_starts`, `subscribes`/`unsubscribes`
  (call counts, **not** active-subscription deltas — stock subscribe is a
  full-snapshot and reconnect re-applies the full list), `active_subscriptions`
  (the live substreams currently requested: this provider's pairs' current
  authoritative sessions at assembly, not one whose subscription the
  provider ended), `connection_state` (**derived** at
  assembly from those same substreams' `connection` phases — `connected` while
  any is up, else `unauthenticated`/`disconnected` from their disconnect
  causes, else `unknown`; with none active, the provider's history decides —
  so it can never disagree with the streams reported beside it), `reconnects`
  (substream down→up transitions; a duplicate connect is not one),
  `gaps_emitted`, `last_error`, and `messages` (live data forwarded to
  consumers only — cache-replay/backfill is not provider traffic). `bytes` and
  `rate_limit_hits` are `Option` and stay `None` until a provider implements
  the optional `Provider::metrics()` hook.
- **Cache catalog** (`CacheSnapshot.entries`, via `HistoricalCache::catalog()`)
  — every stored `(provider, symbol, kind, adjustment)` key with its actual
  covered segments and a *logical* volume estimate (`event_count ×
  bytes_per_row`; it ignores index/MVCC overhead). The catalog reports the
  adjustment rows are **stored** under, so trades/quotes always read `Raw`
  regardless of the requested mode. It carries no `seq` (seq is a live,
  per-pair property, not a cache property).
- **Live state** — per-`(instrument, kind)` `AuthoritativeSessionSnapshot`
  (subscriber refcount, last source/rx timestamps, `latency_ns =
  rx_ts − source_ts`, per-pair gap count, `fanout_lost` — the data events
  its subscribers' full channels dropped, each subscriber told by its own
  `Gap` — seq position, the substream's own
  `connection` phase — `pending`/`up`/`down`, each with the receipt time of the
  control that entered it, its `state`, the subscription's
  `SubscriptionState`, and `state_since`, since when it has held: the
  session's opening while still in its first `pending`, then the receipt that
  moved it into that state, or that turned a `down`'s cause from a deliberate
  disable to a fault or back; a provider's error lands in the provider's
  `last_error` and `notices`, not here) and per-client
  `ClientSessionSnapshot` (subscriptions, resume-buffer occupancy,
  `dropped_events` — the data events its resume buffer evicted, each told by
  a `Gap` — and `forgotten_states` — the owed states it will never be sent).
  A session whose provider ended its subscription is still listed, reading
  `ended`, while clients hold it, so a pair opened afresh meanwhile is listed
  twice.
  The timestamps, `latency_ns` and the provider's `messages` describe live
  arrivals only: the pure-live latest-value seed is delivered, teed and takes
  a `seq` (so it moves the seq position), but it is a `Provider::latest`
  snapshot, not live traffic, so a stream that has seen only its seed has no
  timestamps or latency yet and its health reads `AwaitingData`.

The snapshot is **sampled, not transactional**: per-pair fields are read from
`Relaxed` atomics and the session registry lock is held only to clone handles
(never across an `.await`), so fields may skew by nanoseconds across pairs —
fine, because determinism is per pair. `latency_ns`/`rx_ts` are
**observability only** and must never feed engine logic.

`HealthView::from_snapshot` reduces a snapshot to the app-facing `HealthView`
(`SCHEMA_VERSION` 5): per provider its `state`, `surfaces`, `detail` and
`notices`; per stream its `state`, the subscription's `SubscriptionState` in
the snake-case JSON a `stream` frame carries, and its `Liveness`, judged from
that state: `Live` and `Gapped` only while it is `Up`, `Stale` only while it
is `Down` on a fault (since `state_since`).

## Transports

By default a `Session`'s events are consumed in-process. The optional
`transport-iceoryx2` feature adds a **same-host, zero-copy** transport
(`datamancer::transport`, the `datamancer-transport-iceoryx2` crate) that
carries a client's multiplexed stream to a separate consumer process. Two planes
ride one logical client connection:

- **Data plane** — one iceoryx2 pub-sub service per client carrying that client's
  multiplexed `(instrument, kind, seq)` interleave as a flat `#[repr(C)]` POD
  `DataPayload`. The payload carries a compact, **sink-local** `SymbolId` instead
  of the heap-backed `Instrument`; a low-rate per-client *announcement* service
  publishes the `SymbolId → Instrument` mapping. `SymbolId`/interning are a
  transport compaction handle only — **not** a public-API or global-identity
  concept (two clients may map the same id to different instruments). The data
  plane carries the per-pair-deterministic interleave and makes **no
  cross-pair ordering claim** — the multiplex is an interleave, never a global
  merge-sort.
- **Diagnostics plane** — a separate service publishing the serialized
  `SystemSnapshot` (provider health/connectivity, cache catalog, live state).
  A provider's errors are no control and surface here only; remote consumers
  read provider connectivity, the last error and the recent errors
  (`notices`) from `ProviderSnapshot`. A subscription's state (`Stream`) and
  its `Gap`s, and `SessionClosing`, ride the data plane.

The data plane's payload layout is versioned by `WIRE_VERSION` (6), embedded
in every data service's name, so peers built against another layout never
share a service. A client data service takes one subscriber, and with none
attached it refuses a sample rather than keep it: the daemon holds the refused
sample and publishes it again once a consumer attaches.

The POD payload preserves the timestamp triple end-to-end — `rx_ts` stays
**observability-only** and is never reconstructed/synthesized by the subscriber.

### WebSocket transport

The optional `transport-ws` feature (`datamancer::transport_ws`, the
`datamancer-transport-ws` crate) is the second worked example of the same seam: a
network-reachable transport where one connection is one session of the daemon, carrying
JSON control lines and event frames, under the WebSocket subprotocol `datamancer.v5`, every
JSON name of an event frame in snake case. It does **no** symbol interning — the
`Instrument` rides inline on every frame — and it is not zero-copy. Prices and sizes stay fixed-point `i64`/`u64` on the wire,
so a consumer that parses them as IEEE doubles silently corrupts values.

It exists for two reasons: remote consumers, and Windows, where iceoryx2's shared memory is
not viable and WS-over-loopback carries the data plane instead. Between them, the two
transports are the input to a future unified client-transport trait; `datamancer-client`
already presents both behind one generic `Client`.

### Standalone server

The library stays primary: embedders that want zero hops consume a `Session` /
`ClientSession` in-process. The `datamancerd` crate is the **thin standalone
wrapper** — a same-host daemon that builds a `Datamancer` from a TOML config,
serves multiple consumer processes (one iceoryx2 data-plane service per client),
holds authoritative sessions alive as the cross-process lifecycle anchor, and
exposes a newline-JSON control surface over a Unix socket (a named pipe on
Windows). It adds no new semantics; see `crates/datamancerd/README.md`.

**Subscriber rule.** The data and announcement services are two independent
iceoryx2 services with **no mutual delivery-order guarantee**: a data sample can
arrive before the `SymbolAnnouncement` for its `SymbolId`. The subscriber helper
(`DataSubscriber`/`HoldBuffer`) therefore **holds** an unresolved sample and
replays it once the announcement resolves it — never dropping or erroring.

**Flush / shutdown ordering** (load-bearing): **tap-log flush before sink flush
before service drop**. The sink never drops samples that `flush` promised to
deliver, but makes no guarantee a crashed/slow subscriber consumed them
(same-host best-effort; cross-process backpressure is a recorded deferral).

## Non-goals

- A trading or analysis framework. Datamancer produces events; what to do with them is the consumer's problem.
- A storage engine in its own right. The persistence flavors above are about preserving and replaying datamancer's output, not about providing a general-purpose time-series store.
- Cross-provider event reconciliation or canonicalization beyond shape (e.g., no attempt to reconcile a trade reported by two venues into a single canonical trade).

## License

Licensed under either of Apache License, Version 2.0 or MIT license at your option
(`MIT OR Apache-2.0`); see `LICENSE-APACHE` and `LICENSE-MIT` at the repository root.
