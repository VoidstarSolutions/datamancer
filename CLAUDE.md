# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Workspace

Cargo workspace (resolver 3, edition 2024) with nine crates:

- **`datamancer-core`** — pure types and trait surface (`Provider`, `LiveHandle`, `LiveSubscription`, `TapLog`, `HistoricalCache`, `ReplaySource`, `EventSink`) plus the event model (`MarketEvent`, `Trade`, `Bar`, `Quote`, `Control`), `Instrument`, `Price`, and `health.rs`'s `HealthView` (schema 5: a versioned, per-pair-only reduction of `SystemSnapshot` for app-facing health rendering, judged on evidence rather than silence, with per-provider `ProviderState` — `Connected`/`Connecting`/`Disconnected`/`Unauthenticated`/`CompanionUnreachable`/`Disabled`/`Idle` — `surfaces` (`history` and `live` judged apart), `detail` (its last error) and `notices` (its recent errors, bounded at 16), per-stream `state` (the subscription's `SubscriptionState`) and `Liveness` — `AwaitingData`/`Live`/`Stale`/`Quiet`/`Gapped`/`Backfilling` — and `daemon.credential_backend` and `daemon.switch`, the live/paper `Switch` with its mode as a wire string). No I/O, minimal deps. Provider/storage/transport implementation crates depend only on this — never on the orchestrator.
- **`datamancer`** — the session orchestrator. Re-exports the core surface and adds `Datamancer`, `DatamancerBuilder`, `Session` (live only) and `Query` (the results of a bounded range of history). Holds provider integrations (`providers/alpaca*`; both Alpaca providers run their one shared upstream stream connection on the generic hub in `providers/hub.rs`, which retries a connect refused in a way that may be a rejected watched credential or a busy one (the Alpaca client cannot tell a connection-limit refusal from a rejected key at connect) a few times after a backoff, then parks on it until it rotates (a clear rejection, and a rejection on a stream already up, parks at once), recording the refused key's identity (`KeyIdentity`, never its secret) in the source's `Refusals` for its owner, and backs off on other failures. A keyed provider declares its credential type once, as a `ProviderKey` read from one `KeyShape` (a key pair or a single API key; `providers/credentials`), and `CredentialsSource<K>` and the hub (`Connector::Key`) are generic over it; what a key check answers with is in `providers/key_check`, shared by every provider's check. `providers/yahoo` is a keyless, polled demo provider of delayed daily bars with one shared poller per provider) and storage backends (`storage/turso`) behind cargo features. Per-provider settings arrive via `SettingsSource<T>` (`Static` or `Watch`, alongside the credential-source `CredentialsSource` API) — `Watch(None)` parks a compiled-in provider disabled without tearing it down, so a settings hot-apply (daemon `configure-provider`/`remove-provider`) enables/disables it without a restart.
- **`datamancer-transport-iceoryx2`** — optional same-host zero-copy iceoryx2 transport (data + diagnostics planes). Depends on `datamancer-core` only; isolates the heavy iceoryx2 dependency tree behind a hard crate boundary. `datamancer` pulls it in via the `transport-iceoryx2` feature and re-exports it as `datamancer::transport`. `SymbolId`/interning are sink-local, never core.
- **`datamancer-transport-ws`** — optional remote WebSocket client transport (one connection = one session of the daemon, which starts with `hello`; JSON control lines + event frames, instrument carried inline, no interning). Depends on `datamancer-core` only. `datamancer` pulls it in via the `transport-ws` feature and re-exports it as `datamancer::transport_ws`; `datamancerd` gates its listener/connection glue behind its own `ws` feature. Both features are **off by default**. Alongside `datamancer-transport-iceoryx2`, the two worked examples for a future unified client-transport trait.
- **`datamancer-winsec`** — shared Windows security-primitives crate: token/handle identity (process token user SID, pipe owner SID) and process integrity-level reading, plus the pure cross-platform integrity classifier that carries the CI coverage. The workspace's single audited `unsafe` surface for these primitives (`forbid(unsafe_code)` off Windows, `deny` + one scoped `ffi` allow on Windows). `datamancer-client` and `datamancerd` depend on it (Windows only); `datamancer-core` and `datamancer-credentials` never do.
- **`datamancer-credentials`** — credential storage for datamancer providers: one store, two consumers (`datamancerd`'s broker and in-process embedders), OS keychain/secret-service with a locked-down file fallback (backend chosen at runtime, surfaced via `HealthView.daemon.credential_backend`). Synchronous/blocking API by design (async callers wrap in `spawn_blocking`). Its values are `datamancer-provider`'s `ProviderCredentials`. Depends on `datamancer-provider` only — never the orchestrator.
- **`datamancer-provider`** — the credential wire a launcher and the daemon share when a launcher gives the daemon a provider's keys: core's `ProviderId` (re-exported, one type), `Mode` (`paper`/`live`, closed), `Secret` (redacted, cleared on drop, constant-time equality) and `ProviderCredentials` (shapes `api_key_pair`, `api_key` and a reserved `gateway`; reads a newer launcher's fields, never quotes a secret). No I/O. Depends on `datamancer-core` only. Its `ProviderCredentials` is datamancer's one credential type: the store, the daemon and the client all use it, and its `Secret` is also the secret of `datamancer`'s `AlpacaCredentials`, which `AlpacaCredentials::from_credentials` maps from it.
- **`datamancer-client`** — optional consumer-side crate: the control vocabulary extracted from `datamancerd` (`spec`, `codes`, `protocol::control`) plus, behind features `ws`/`iceoryx2`, two implementations of one generic `Client` trait: a client is one cloneable value whose calls take `&self`, and `Client::link` gives a `LinkWatch` on its connection (`LinkStatus`: up, unresponsive, or ended and why), and `Client::watch_health` a `HealthStream` of the daemon's health views on its session. `#![forbid(unsafe_code)]` on every platform — its Windows named-pipe owner-SID/integrity checks (`win_pipe`) delegate all Win32 FFI to `datamancer-winsec`, so this crate carries no `unsafe` and no direct `windows-sys` dependency of its own. Depends on `datamancer-core`, `datamancer-provider` (its `Mode`, `ProviderCredentials` and `Secret`, re-exported at the root), the relevant transport crate, and (Windows only) `datamancer-winsec` — never the orchestrator. `datamancer` pulls it in via the `client-ws`/`client-iceoryx2` features and re-exports it as `datamancer::client`; both features are **off by default**. `datamancerd` re-imports the same vocabulary rather than duplicating it. Feature `feed` (off by default, implies neither transport) adds `Connect`, how a link to the daemon is obtained: a `Link` is a client, its event stream and what the connect adds, a failure is a `ConnectError` whose `retry` says whether another attempt can help, and `Attach<C>` connects to a running daemon. It also adds `Feed`: one task owns the link and keeps what a consumer wants subscribed on it and on each link that follows, acting on the daemon's verdicts, and `FeedEvents` tells the link's events with one folded `SubscriptionState` per wanted pair and a `Gap` with no span for each subscription the feed opens for a pair that was given data (a backfill is taken up on the next link 1 ns after the last data event given), beside the link's state, each pair's answer and each provider's health as latest values; `Feed::lookup` and `Feed::admin` answer from the current link and are taken per use. Feature `app` (implies `feed`, `iceoryx2` and `ws`, off by default; `ws` carries the Windows data plane) adds `Ensure`, a `Connect` that finds or spawns a same-host daemon, names its client `{client_name}-{pid}-{attempt}`, and whose link carries an `AdminHandle`: typed `HealthView` health, `set_credentials`/`get_credentials`/`clear_credentials` against the daemon's credential broker, `set_mode` against its live/paper switch, `check_credentials`/`provider_status` against its key checks, and the config and shutdown calls, with no new protocol semantics.
- **`datamancerd`** — the standalone server: a thin **binary** (`#![forbid(unsafe_code)]`; on Windows, EXT-1 relaxes to `#![deny(unsafe_code)]` with one scoped allow in `win_control` for the named-pipe control transport) that wraps `datamancer` (with `transport-iceoryx2`) and serves multiple same-host consumer processes. It adds **no** new ordering/transport/event semantics — only composition, process lifecycle, a newline-JSON control surface over a platform-native local endpoint (UDS on Unix, owner-DACL named pipe on Windows — see `crates/datamancerd/README.md`; every request on it is answered within 35 s, `timed_out` if need be, and a session is sent a beat every second and, when one of its queries ends, a `query-end` push that says how the fetch ended), an optional WS client surface (feature `ws`; its connections are sessions served by the same connection machine, their peer a remote one that is refused the owner's ops and queries), and graceful shutdown. Owns the credential broker (`datamancer-credentials`-backed, same-uid gated — Unix peer-cred / Windows pipe owner-DACL, hot-applies to running providers on `set-credentials`). Started with `--hosted`, a launcher gives it its mode, keys and options with the `provision` op (`provision.rs`): kept in memory only, with the credential store never opened, `mode.toml` never read or written, and the owner's mode, credential and provider ops refused `hosted`. Owns a `ConfigHub` (config service, spec cycle 3): every compiled-in provider is a fixed set constructed at boot, but each starts disabled unless its `[provider.*]` section is present — `get-config` (ungated; the socket itself admits only its owner)/`configure-provider`/`remove-provider` (same-uid gated, persist-then-apply) enable/disable providers at runtime with no restart, since `provider.*` is the sole `Hot`-classified config surface (`config_class.rs`); `shutdown` (same-uid gated) runs the full drain. It owns the one daemon-wide live/paper switch: `set-mode` (same-uid gated) persists the choice to `mode.toml` in the data directory (`DATAMANCER_MODE_FILE` overrides it) before it applies, and `ping` and every health view report `switch`. It answers two more owner-gated ops that name a brokerage (what a key belongs to; `alpaca` -> entries `alpaca`, `alpaca-crypto`; each is described once, as a `Brokerage` in `brokerage.rs`: its key type, check and provisioned sections, and each entry names its brokerage by type): `check-credentials` checks a key for a mode with one read-only provider request and changes nothing, within 10 s, and `provider-status` reports per brokerage whether its key was accepted and per entry the key its watch holds, its environment and its health state (`key_check.rs`). The daemon is the sole runtime writer of its own config. It also owns the health/observability surface (cycle 4): the ungated (the socket itself admits only its owner), daemon-stamped `health` op (ping-adjacent, `HealthView` schema 5) plus, to a session that sends `watch-health`, a `health` push on its control connection when a provider's part of the view or the live/paper switch changes, and `[log]`-configured structured logging (`RUST_LOG` always wins over `level`). Operator contracts (TOML config schema, control protocol, stable JSON error codes) are documented in `crates/datamancerd/README.md`.

Default features: `provider-alpaca`, `storage-turso`. `provider-yahoo`, `transport-iceoryx2`, `transport-ws`, `client-ws`, and `client-iceoryx2` are **off by default**. `datamancer`'s `test-support` (off by default) only lets a test record a credential refusal by hand and use the shared log-capture helper (`datamancer::test_support::{capture, with_captured}`); `datamancerd`'s tests turn it on, and no release build does. All optional; pulling in a new provider/transport should be additive and gated behind a feature. `datamancerd` additionally has a `scripted-provider` feature (off by default) that compiles in its own scripted, network-free test provider (`crates/datamancerd/src/scripted.rs`, config section `[provider.scripted]`) for the hermetic daemon e2e tests.

Workspace-wide lints: `clippy::pedantic = deny` (with `priority = -1` so individual lints can be relaxed per call site). Member crates opt in via `[lints] workspace = true`. **`#![forbid(unsafe_code)]` in all nine crates**, with EXT-1 exceptions where Win32/FFI is unavoidable: the iceoryx2 transport (its gate confirms `ZeroCopySend` is a safe derive), `datamancer-winsec` (`#![deny(unsafe_code)]` on Windows with one scoped `#[allow(unsafe_code)]` confined to its `ffi` module — the workspace's single audited surface for token/handle identity and integrity reads), and — on **Windows only** — `datamancerd`, which relaxes to `#![deny(unsafe_code)]` with a *single* scoped `#[allow(unsafe_code)]` confined to its `win_control` module for named-pipe creation + SDDL (#36). `datamancer-client` is `#![forbid(unsafe_code)]` on every platform (its `win_pipe` delegates all FFI to `datamancer-winsec`); non-Windows builds of every crate stay `forbid`; every `unsafe` block carries a `// SAFETY:` proof. See those crates' docs.

## Common commands

```bash
cargo build                              # workspace build, default features
cargo test                               # all unit + integration tests (skips #[ignore])
cargo test -p datamancer-core            # core only
cargo test --test session_integration    # one integration test file
cargo test some_test_name                # by name
cargo clippy --workspace --all-targets --all-features -- -D warnings   # what CI runs
cargo fmt
cargo run --example crypto_ticker        # requires provider-alpaca (default)
cargo run -p datamancerd -- --config datamancerd.toml   # the standalone server
```

Integration tests live in `crates/datamancer/tests/`. `alpaca_real.rs` is `#[ignore]`d — it hits real Alpaca and needs credentials; run with `cargo test --test alpaca_real -- --ignored`. The daemon end-to-end tests (`crates/datamancerd/tests/daemon_e2e.rs`) are `#[ignore]`d — they spawn the binary and need a live iceoryx2 runtime; run with `cargo test -p datamancerd --test daemon_e2e -- --ignored` (the ones whose `#[ignore]` reason names Alpaca credentials also need them). The hermetic ones against the scripted provider (`crates/datamancerd/tests/scripted_e2e.rs`) need no credentials; run with `cargo test -p datamancerd --all-features --test scripted_e2e -- --ignored --test-threads=1`.

**Before opening a PR, run the CI gates locally** — the licenses/semver job has repeatedly failed only in CI:

```bash
git fetch origin main
cargo deny check                              # licenses, advisories, sources
.github/scripts/semver-checks.sh origin/main  # semver vs the PR base (needs cargo-semver-checks)
```

## Branch shape — rebase onto main, never merge main in

`main` is **semi-linear**: every PR lands as a merge commit whose branch sits
*on top of* main, with no merges of its own. The `semi-linear history` CI job
(`.github/scripts/semilinear-check.sh`) checks that shape, and it is one of the
`main` ruleset's required checks: a red gate blocks the merge.

```bash
git fetch origin && git rebase origin/main && git push --force-with-lease
```

- **Rebase, never back-merge.** `git merge main` into your branch leaves a
  bubble inside the merge and fails the gate. Rebase instead.
- **Be current at queue time.** GitHub's merge queue uses the `MERGE` method,
  which preserves merge commits but does **not** rebase for you — and "require
  branches to be up to date" is not enforced for PRs entering a queue.

The gate runs twice: as a pre-flight on the PR (advisory by nature — main can
still move after it goes green) and on the `merge_group` ref, where it inspects
the exact merge commit the queue is about to fast-forward onto main. The second
one is authoritative.

**One PR in the queue at a time.** A queue entry is built on top of the entries
ahead of it, not on main, so if you queue behind someone else your entry's first
parent is *their* merge commit — which your branch is not rebased onto, so the
gate rejects it. That rejection is correct (merging there would land a bubble),
but it means concurrent queueing does not work under this rule: land one PR,
rebase, then queue the next. `max_entries_to_build` is `1`, so a merge group
never holds more than one PR.

## Versioning — release-plz owns it, never bump by hand

All nine crates share `[workspace.package] version` in the root `Cargo.toml`, which keeps `datamancer-client`/`datamancerd` in lockstep for the ping version gate. **release-plz owns that field**: it bumps it in the `chore: release` PR, and merging that PR is what tags `vX.Y.Z`. Do not edit the version in a feature PR — the `release` job tags whatever version lands on `main`, so a hand-bump self-releases on merge and leaves the standing release PR computing against a surprise tag. Full flow and the pre-1.0 bump table (while major is `0`, release-plz demotes every bump: `feat:` → patch, `feat!:` → minor) live in `RELEASING.md`.

Because the version is unchanged in every PR, `semver-checks.sh` does not require a bump. It requires a **declaration**: if `cargo-semver-checks` reports a break, some commit in the PR range must carry a Conventional Commits breaking marker (`type!: subject` or a `BREAKING CHANGE:` footer) — that marker is what release-plz reads to compute the bump, so an undeclared break is the one case that would ship under a too-small version. Additive-only changes pass with a note. If the break was unintentional, make the change additive rather than adding the marker.

`cargo-semver-checks` treats any public-API addition to an exhaustive type as breaking (new enum variant, new pub field on a constructible struct) — so wire-compatible JSON additions still count as breaks. Windows CI runs the ws-portable subset plus a native check that lints the daemon and client and boots the `ws` daemon WS-only — path-shape assertions in tests must be cfg'd per-OS (Windows data dirs nest `data\`).

## Architectural invariants

These are load-bearing design rules — violating them breaks downstream consumers in subtle ways. The crate README (`crates/datamancer/README.md`) is the authoritative design doc; read it before changing public API.

- **Source-agnostic output.** All provider-specific concerns stay inside `datamancer`. Once an event leaves the crate it has the same shape and meaning whichever provider it came from; its `Instrument` still names that provider.
- **Multiplexed stream, per-pair determinism (not global merge).** A `ClientSession` is the primary consumer handle: it holds a mutable `(instrument, kind)` subscription set and presents **one multiplexed stream** over it. The ordering key is `(instrument, kind, seq)` — monotonic *within* each subscription of an `(instrument, kind)` pair (source-stamped, data events only: a control takes no `seq`; a later subscription of the pair starts over), arrival-order *across* pairs (one instrument's trades and quotes are not ordered against each other). It **interleaves**, it does not merge-sort, and there is no cross-pair/global order (the never-realized global-merge model is an explicit non-goal). Per-instrument demux is a consumer concern. The single-pair `Session` is the one-subscription case (its live path is a referrer onto the same shared authoritative session that backs `ClientSession`). A second live open for a pair **shares** the authoritative session rather than conflicting.
- **Three timestamp fields, distinct roles** (on every data event):
  - `source_ts` — provider-reported market time. **Only** field engine logic should reason about. Never assigned by datamancer.
  - `seq: u64` — **per-`(instrument, kind)`** ordering field of **data events
    only**, stamped **once at the source** of the authoritative
    per-`(instrument, kind)` session by a single-writer controller counter, in
    canonical delivery order, before any sink (`stamp → tee → emit`). Identical
    across all consumers of that subscription — it is a property of the shared
    stream, not of per-consumer poll timing. **The sole ordering field**, per
    subscription only: a later subscription of the pair starts its count
    over, there is no order across subscriptions, and the multiplex key
    `(instrument, kind, seq)` is unique within one subscription. Live:
    arrival order.
    Historical fetch: source-timestamp order. A `Control` takes no `seq`
    (`Control { at, kind }`; `MarketEvent::seq()` is `None` for it): only data
    is stamped. Within a subscription a delivered data event's `seq` never goes
    below an earlier one's, and two data events with no loss between them have
    consecutive `seq`. A hole means loss, and the loss is told by a
    `ControlKind::Gap` naming the subscription: an evicted data event consumes
    its slot whether it was stamped at push (the resume buffer) or would have
    been stamped at the seam (a backfill's pending ring, whose flush skips the
    evicted slots). The delivered stream is contiguous only while no data is
    lost. The tap log stores the data a live session tees, with its source
    `seq` verbatim, and no controls. A replay reproduces the logged data's
    `seq` and shows a hole with no `Gap` wherever data was not logged: a
    backfill's data, data evicted at the seam, a stretch with `write_tap_log`
    off, and a backfill its provider ended (it writes nothing to the tap log
    after it gives up the pair, so those prints are delivered but not logged).
  - `rx_ts` — wall-clock at byte receipt. **Observability only.** Engine decision logic must never depend on it (re-introduces wall-clock non-determinism). Datamancer stamps the history it fetches with the wall clock; a control has no `rx_ts`, its `at` is the wall clock when datamancer raised it.
- **`Control` events ride the data stream.** A subscription's state and its gaps are in-band, not a side channel. A query's stream carries data alone and ends with an `Err` when it fails. A provider's errors are not stream controls: they are health notices (`ProviderHealth.notices`; `ProviderNotice`'s rustdoc holds how many are kept and how a repeat folds) and the provider's `detail`; a failed fetch records `Failing` on `surfaces.history`.
- **One state per subscription.** Each `SubscriptionRef` has one
  `SubscriptionState` (`Pending`, `Up { data: MarketDataState }`,
  `Down { cause: DownCause }`, `Ended`; `DownCause` is `Provider(DisconnectCause)`,
  `Link` or `Refused`), told by `ControlKind::Stream { subscription, state }`.
  It opens each subscription on a stream, for its creator and for a joiner
  alike: a `ClientSession` tells `Pending` itself when it accepts a subscribe,
  then the state its session is in (the session's own first `Pending` is
  dropped as a repeat), or `Ended` if the open fails; the single-pair `Session`
  opens with its session's state. After that it is told only when it changes
  (a stream behind is owed only the latest; a retaken one may repeat it, per
  `resume`). `Pending` means accepted and not yet known to be flowing: the open
  is in flight, or its provider has not yet acknowledged it. The controls are `Stream`,
  `Gap { subscription, span: Option<GapSpan> }` and `SessionClosing`.
- **Owed order and loss rule.** A consumer that falls behind is owed what
  it lost, per subscription lifetime, in an order set by what it was told of
  that lifetime; every loss is a `Gap` (`span: None` when the span is not
  known), every failed backfill fetch or read of a cached span sends one,
  and a stream taken again opens like a new joiner. The contract as a
  consumer sees it is the rustdoc of the `resume` module (`crates/datamancer/src/resume.rs`), whose
  "Guarantees" section is the normative part; the per-case order the client
  keeps, which is not contract, is on the private types that link back to it
  (`Lifetime`'s variants and `Owed`, `SentTo::owed_again` for a retake,
  `Backlog`, `Sent`, `SeamRing`). Read both before touching the client ring,
  the fan-out or the backfill seam. The seam's pending ring holds each state
  where it arrived, so its data goes out under the state it arrived under; a
  state is never evicted, and an evicted control leaves no hole.
  The iceoryx2 sink refuses a sample when no subscriber is attached, and the
  daemon holds it until a consumer attaches; an attached subscriber that
  takes nothing is given up on at the stall limit `EventSink::publish`
  states (its "Stall limit" rustdoc is the one rule for every sink). A transport
  failure, a stall included, stops that client's pump with a warn and tears
  the client down.
- **No timestamp re-sort.** Events emit in arrival order, not re-sorted by `source_ts`. Consumers needing strict timestamp ordering buffer themselves.
- **Replay drains as fast as the consumer reads.** No wall-clock pacing. A live session's backfill sends only when every pacing subscriber has room; a subscriber stops pacing after `STALL_LIMIT` (30 s; the rule is `EventSink::publish`'s "Stall limit") without freeing a slot, after the waits on it that began with another subscriber already having room reach 30 s, or when it is full as a seam flush loses a whole ring, and gets a `Gap`.
- **`Instrument` is `(provider, symbol)`.** The provider's canonical symbol, qualified by its provider; one text form, `Instrument::key` (`"provider:symbol"`). Asset class is catalog metadata (`InstrumentMetadata::asset_class`, held by an `InstrumentEntry` and by a catalog row `InstrumentInfo`), not identity. Further structured fields (exchange, contract spec) only when a real use case demands them.
- **Trait dispatch boundary.** `Provider`/`LiveHandle`/`LiveSubscription` are dyn-dispatched at the cold session boundary (a `LiveHandle` subscribes one pair, once, becoming its `LiveSubscription`); per-message decode loops inside each provider stay monomorphic. A provider sends `ProviderEvent`/`ProviderData` and never builds a `MarketEvent`; after every connect it acknowledges, fails or ends each live subscription.

## Scope reminders

Datamancer receives market data from any provider (a brokerage, or a demo or delayed public feed), gives it one common shape, serves it to consumer applications on request, and displays it. It reads only: it places no orders and controls nothing. It is **not** an analysis framework, time-series store, or cross-venue reconciler. Anything it computes for display must be plain arithmetic on one instrument's own numbers with nothing to tune (spread, mid, change from the prior close, day range, age): no period, window, threshold or model. Indicators, signals, scores, rankings by a formula, cross-instrument ratios and pattern detection belong to consumers. Sorting and filtering by a shown column are display, not processing.

Sources are shown, never reconciled. Providers adjust and standardise price history differently, so every price the UI shows names the provider it came from, and every historical price names its `Adjustment`. Where providers differ for the same instrument, the UI shows the values side by side and marks the difference; it never blends them, corrects one from another, or picks a winner.

The data UI is datamancer's own and lives in this repo. Today it is the daemon's read-only introspection surface plus settings (`datamancerd`'s `web` module). The intended design is views for looking across instruments: any served field can be added to a view, every shown column sorts and filters, and a user's arrangement is kept.

Persistence is wired: historical read-through cache (a query and a live
backfill read through it), live tap-log
write-through, and the resume primitive (multi-shot `take_events`,
historical→live backfill seam) are implemented. The tap log stores the
data a live session tees, with its source `seq` and no controls (appends are
strictly end-of-log). Remaining deferred: cache volume/eviction. Keep the session API
free of choices that would preclude local replay-source integration.

Transport: the optional `transport-iceoryx2` crate carries a client's
multiplexed stream to a same-host consumer process over iceoryx2, plus a
diagnostics plane carrying the serialized `SystemSnapshot`. The POD data payload
preserves the timestamp triple end-to-end (`rx_ts` stays observability-only,
never reconstructed by the subscriber) and carries a sink-local `SymbolId` in
place of `Instrument`. Provider errors are diagnostics-plane only; a
subscription's state and its gaps ride the data plane. Wire versions: iceoryx2
`WIRE_VERSION` 6, the WS subprotocol `datamancer.v5`, `HealthView`
`SCHEMA_VERSION` 5; every JSON name is snake_case, `MarketDataState` and
`ControlKind` included. Flush/shutdown ordering is load-bearing:
**tap-log flush before sink flush before service drop** — the sink never drops
samples that `flush` promised, but makes no guarantee a crashed/slow subscriber
consumed them (same-host best-effort; cross-process backpressure deferred).
