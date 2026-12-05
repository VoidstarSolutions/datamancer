# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Workspace

Cargo workspace (resolver 3, edition 2024) with eleven crates:

- **`datamancer-core`** — pure types and trait surface (`Provider`, `LiveHandle`, `TapLog`, `HistoricalCache`, `ReplaySource`, `EventSink`) plus the event model (`MarketEvent`, `Trade`, `Bar`, `Quote`, `Control`), `Instrument`, `Price`, `ProviderCredentials` (tagged per-provider credential shapes), and `health.rs`'s `HealthView` (schema 3: a versioned, per-pair-only reduction of `SystemSnapshot` for app-facing health rendering, judged on evidence rather than silence, with per-provider `ProviderState` — `Connected`/`Connecting`/`Disconnected`/`Unauthenticated`/`CompanionUnreachable`/`Disabled`/`Idle` — and `surfaces` (`history` and `live` judged apart), per-stream `Liveness` — `AwaitingData`/`Live`/`Stale`/`Quiet`/`Gapped`/`Backfilling` — and `daemon.credential_backend`). No I/O, minimal deps. Provider/storage/transport implementation crates depend only on this — never on the orchestrator.
- **`datamancer`** — the session orchestrator. Re-exports the core surface and adds `Datamancer`, `DatamancerBuilder`, `Session`. Holds provider integrations (`providers/alpaca*`; both Alpaca providers run their one shared upstream stream connection on the generic hub in `providers/hub.rs`, which parks on a rejected watched credential until it rotates and backs off on other failures) and storage backends (`storage/turso`) behind cargo features. Per-provider settings arrive via `SettingsSource<T>` (`Static` or `Watch`, alongside the credential-source `CredentialsSource` API) — `Watch(None)` parks a compiled-in provider disabled without tearing it down, so a settings hot-apply (daemon `configure-provider`/`remove-provider`) enables/disables it without a restart.
- **`datamancer-transport-iceoryx2`** — optional same-host zero-copy iceoryx2 transport (data + diagnostics planes). Depends on `datamancer-core` only; isolates the heavy iceoryx2 dependency tree behind a hard crate boundary. `datamancer` pulls it in via the `transport-iceoryx2` feature and re-exports it as `datamancer::transport`. `SymbolId`/interning are sink-local, never core.
- **`datamancer-transport-ws`** — optional remote WebSocket client transport (one connection = one client; JSON control + event frames, instrument carried inline, no interning). Depends on `datamancer-core` only. `datamancer` pulls it in via the `transport-ws` feature and re-exports it as `datamancer::transport_ws`; `datamancerd` gates its listener/connection glue behind its own `ws` feature. Both features are **off by default**. Alongside `datamancer-transport-iceoryx2`, the two worked examples for a future unified client-transport trait.
- **`datamancer-winsec`** — shared Windows security-primitives crate: token/handle identity (process token user SID, pipe owner SID) and process integrity-level reading, plus the pure cross-platform integrity classifier that carries the CI coverage. The workspace's single audited `unsafe` surface for these primitives (`forbid(unsafe_code)` off Windows, `deny` + one scoped `ffi` allow on Windows). `datamancer-client` and `datamancerd` depend on it (Windows only); `datamancer-core` and `datamancer-credentials` never do.
- **`datamancer-board`** — pure synchronous fold of the market event stream into a table of latest values per instrument (`Board::apply(&MarketEvent)`). No async, no clock, no UI; its only I/O is the saved-views file (`view::load` / `view::save`); fixed-point `Price`/`Quantity` only. A row belongs to one `Instrument` (which carries its provider) and values are never filled across providers. Data events are folded in arrival order with no `seq` floor: the board relies on the stream's per-`(instrument, kind)` order and needs no reset when `seq` restarts at 0 on a new session. Each row also holds the last `MarketDataState` told per folded kind, apart from its row state and exactly as the stream told it, so a page can tell delayed, frozen or unknown data from real-time; the row state alone does not say. The staleness limit is board state (`Board::new(stale_after)`) and `take_delta(now)` decides staleness, since it moves with time rather than events. Depends on `datamancer-core`, `serde`, `serde_json` and `thiserror`.
- **`datamancer-credentials`** — credential storage for datamancer providers: one store, two consumers (`datamancerd`'s broker and in-process embedders), OS keychain/secret-service with a locked-down file fallback (backend chosen at runtime, surfaced via `HealthView.daemon.credential_backend`). Synchronous/blocking API by design (async callers wrap in `spawn_blocking`). Depends on `datamancer-core` only — never the orchestrator.
- **`datamancer-client`** — optional consumer-side crate: the control vocabulary extracted from `datamancerd` (`spec`, `codes`, `protocol::{uds,ws}`) plus, behind features `ws`/`iceoryx2`, two implementations of one generic `Client` trait. `#![forbid(unsafe_code)]` on every platform — its Windows named-pipe owner-SID/integrity checks (`win_pipe`) delegate all Win32 FFI to `datamancer-winsec`, so this crate carries no `unsafe` and no direct `windows-sys` dependency of its own. Depends on `datamancer-core`, the relevant transport crate, and (Windows only) `datamancer-winsec` — never the orchestrator. `datamancer` pulls it in via the `client-ws`/`client-iceoryx2` features and re-exports it as `datamancer::client`; both features are **off by default**. `datamancerd` re-imports the same vocabulary rather than duplicating it. Feature `app` (implies `iceoryx2` and `ws`, off by default; `ws` carries the Windows data plane) adds an app-facing `AppHandle::ensure` facade: find-or-spawn-and-connect a same-host daemon plus typed `HealthView` health, and `set_credentials`/`get_credentials`/`clear_credentials` against the daemon's credential broker, with no new protocol semantics.
- **`datamancerd`** — the standalone server: a thin **binary** (`#![forbid(unsafe_code)]`; on Windows, EXT-1 relaxes to `#![deny(unsafe_code)]` with one scoped allow in `win_control` for the named-pipe control transport) that wraps `datamancer` (with `transport-iceoryx2`) and serves multiple same-host consumer processes. It adds **no** new ordering/transport/event semantics — only composition, process lifecycle, a newline-JSON control surface over a platform-native local endpoint (UDS on Unix, owner-DACL named pipe on Windows — see `crates/datamancerd/README.md`), an optional WS client surface (feature `ws`), and graceful shutdown. Owns the credential broker (`datamancer-credentials`-backed, same-uid gated — Unix peer-cred / Windows pipe owner-DACL, hot-applies to running providers on `set-credentials`); the legacy `ALPACA_*` env-var credential fallback is **deprecated** in favor of it (still read at bootstrap when the store is empty, but warns). Owns a `ConfigHub` (config service, spec cycle 3): every compiled-in provider is a fixed set constructed at boot, but each starts disabled unless its `[provider.*]` section is present — `get-config` (ungated)/`configure-provider`/`remove-provider` (same-uid gated, persist-then-apply) enable/disable providers at runtime with no restart, since `provider.*` is the sole `Hot`-classified config surface (`config_class.rs`); `shutdown` (same-uid gated) runs the full drain. The daemon is the sole runtime writer of its own config. It also owns the health/observability surface (cycle 4): the ungated, daemon-stamped `health` op (ping-adjacent, `HealthView` schema 3) plus a periodic push plane on a dedicated `datamancer/health` iceoryx2 service (`AppHandle::watch_health()`'s infallible `HealthStream`), and `[log]`-configured structured logging (`RUST_LOG` always wins over `level`). Operator contracts (TOML config schema, control protocol, stable JSON error codes) are documented in `crates/datamancerd/README.md`.
- **`datamancer-desktop-core`** — the desktop data board's logic, with no Tauri dependency: a pure daemon-connection machine and view/symbol bookkeeping, the status view the page receives, a port over `datamancer-client`'s `AppHandle`, and a tokio driver that feeds a `Board` and paints through an injected trait; `publish = false`, not released.
- **`datamancer-desktop`** — the desktop app's Tauri 2 glue in `apps/desktop/src-tauri` (two webview events, commands that only read state or send to the driver) over the SolidJS page in `apps/desktop/src`; IPC-only webview; `publish = false`, not released; built and linted on macOS only and excluded from the Linux jobs and from the workspace's `default-members`, so a bare `cargo build` or `cargo test` at the root leaves it out (name it with `-p datamancer-desktop`). The Rust `tauri` crate and the page's `@tauri-apps/api` package stay on the same major.minor and move together; `pnpm --dir apps/desktop tauri info` reports a mismatch. The app is run with `pnpm --dir apps/desktop tauri dev` and built with `pnpm --dir apps/desktop tauri build`. It reads one settings file, `settings.json` in the `desktop` folder of datamancer's data directory (`settings_path()`; `~/Library/Application Support/datamancer/desktop/settings.json` on macOS), and never writes it; a missing file means defaults. Its keys are `daemonBinary` (the daemon to start when none is running), `configPath` (the daemon's config file), `controlSocket` (the daemon's control socket) and `staleAfterSecs` (seconds without data before a row reads as stale, default 30). The three daemon keys are read again at every connect, so a change takes effect at the next attempt or Retry; `staleAfterSecs` is read once at launch.

Default features: `provider-alpaca`, `storage-turso`. `transport-iceoryx2`, `transport-ws`, `client-ws`, and `client-iceoryx2` are **off by default**. All optional; pulling in a new provider/transport should be additive and gated behind a feature. `datamancerd` additionally has a `scripted-provider` feature (off by default) that compiles in its own scripted, network-free test provider (`crates/datamancerd/src/scripted.rs`, config section `[provider.scripted]`) for the hermetic daemon e2e tests.

Workspace-wide lints: `clippy::pedantic = deny` (with `priority = -1` so individual lints can be relaxed per call site). Member crates opt in via `[lints] workspace = true`. **`#![forbid(unsafe_code)]` in all eleven crates**, with EXT-1 exceptions where Win32/FFI is unavoidable: the iceoryx2 transport (its gate confirms `ZeroCopySend` is a safe derive), `datamancer-winsec` (`#![deny(unsafe_code)]` on Windows with one scoped `#[allow(unsafe_code)]` confined to its `ffi` module — the workspace's single audited surface for token/handle identity and integrity reads), and — on **Windows only** — `datamancerd`, which relaxes to `#![deny(unsafe_code)]` with a *single* scoped `#[allow(unsafe_code)]` confined to its `win_control` module for named-pipe creation + SDDL (#36). `datamancer-client` is `#![forbid(unsafe_code)]` on every platform (its `win_pipe` delegates all FFI to `datamancer-winsec`); non-Windows builds of every crate stay `forbid`; every `unsafe` block carries a `// SAFETY:` proof. See those crates' docs.

## Common commands

```bash
cargo build                              # default members (every crate but the desktop glue), default features
cargo test                               # all unit + integration tests (skips #[ignore])
cargo test -p datamancer-core            # core only
cargo test --test session_integration    # one integration test file
cargo test some_test_name                # by name
cargo clippy --workspace --exclude datamancer-desktop --all-targets --all-features -- -D warnings   # what the Linux CI job runs
cargo fmt
cargo run --example crypto_ticker        # requires provider-alpaca (default)
cargo run -p datamancerd -- --config datamancerd.toml   # the standalone server
# The desktop app (macOS). The glue embeds the built page, so build the page before any cargo command on datamancer-desktop.
pnpm --dir apps/desktop build
cargo clippy -p datamancer-desktop-core --all-targets -- -D warnings && cargo test -p datamancer-desktop-core   # core gate
cargo clippy -p datamancer-desktop --all-targets -- -D warnings && cargo test -p datamancer-desktop            # glue gate
pnpm --dir apps/desktop format:check && pnpm --dir apps/desktop lint && pnpm --dir apps/desktop typecheck && pnpm --dir apps/desktop test && pnpm --dir apps/desktop build   # frontend gate
pnpm --dir apps/desktop tauri dev        # run the app against the Vite dev server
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

All eleven crates share `[workspace.package] version` in the root `Cargo.toml`, which keeps `datamancer-client`/`datamancerd` in lockstep for the ping version gate. **release-plz owns that field**: it bumps it in the `chore: release` PR, and merging that PR is what tags `vX.Y.Z`. Do not edit the version in a feature PR — the `release` job tags whatever version lands on `main`, so a hand-bump self-releases on merge and leaves the standing release PR computing against a surprise tag. Full flow and the pre-1.0 bump table (while major is `0`, release-plz demotes every bump: `feat:` → patch, `feat!:` → minor) live in `RELEASING.md`.

Because the version is unchanged in every PR, `semver-checks.sh` does not require a bump. It requires a **declaration**: if `cargo-semver-checks` reports a break, some commit in the PR range must carry a Conventional Commits breaking marker (`type!: subject` or a `BREAKING CHANGE:` footer) — that marker is what release-plz reads to compute the bump, so an undeclared break is the one case that would ship under a too-small version. Additive-only changes pass with a note. If the break was unintentional, make the change additive rather than adding the marker.

`cargo-semver-checks` treats any public-API addition to an exhaustive type as breaking (new enum variant, new pub field on a constructible struct) — so wire-compatible JSON additions still count as breaks. Windows CI runs the ws-portable subset plus a native check that lints the daemon and client and boots the `ws` daemon WS-only — path-shape assertions in tests must be cfg'd per-OS (Windows data dirs nest `data\`).

## Architectural invariants

These are load-bearing design rules — violating them breaks downstream consumers in subtle ways. The crate README (`crates/datamancer/README.md`) is the authoritative design doc; read it before changing public API.

- **Source-agnostic output.** All provider-specific concerns stay inside `datamancer`. Once an event leaves the crate it has the same shape and meaning whichever provider it came from; its `Instrument` still names that provider.
- **Multiplexed stream, per-pair determinism (not global merge).** A `ClientSession` is the primary consumer handle: it holds a mutable `(instrument, kind)` subscription set and presents **one multiplexed stream** over it. The ordering key is `(instrument, kind, seq)` — monotonic *within* each `(instrument, kind)` pair (source-stamped), arrival-order *across* pairs (one instrument's trades and quotes are not ordered against each other). It **interleaves**, it does not merge-sort, and there is no cross-pair/global order (the never-realized global-merge model is an explicit non-goal). Per-instrument demux is a consumer concern. The single-pair `Session` is the one-subscription case (its live path is a referrer onto the same shared authoritative session that backs `ClientSession`). A second live open for a pair **shares** the authoritative session rather than conflicting.
- **Three timestamp fields, distinct roles** (on every data event):
  - `source_ts` — provider-reported market time. **Only** field engine logic should reason about. Never assigned by datamancer.
  - `seq: u64` — **per-`(instrument, kind)`** ordering field, stamped **once at the source**
    of the authoritative per-`(instrument, kind)` session by a single-writer
    controller counter, in canonical delivery order, before any sink (Phase 1:
    `stamp → tee → emit`). Identical across all consumers of that symbol — it is
    a property of the shared stream, not of per-consumer poll timing. **The sole
    ordering field**, per `(instrument, kind)` only (there is no order across
    pairs; the multiplex key is `(instrument, kind, seq)` — true fan-out lands
    in Phase 2). Live:
    arrival order. Historical fetch: source-timestamp order. Controls occupy
    `seq` slots. Holes are **real**: an evicted data event consumes its slot
    whether it was stamped at push (the resume buffer) or would have been
    stamped at the seam (a backfill's pending ring, whose flush skips the
    evicted slots), so an overflow is a real `seq` hole, surfaced in-band as
    `Control::Gap` at the evicted span; the delivered stream is contiguous only
    while no data is lost. The pending ring evicts data and `Gap`s only: the
    provider's other controls stay (past 64 of them, the oldest goes) and an
    evicted control leaves no hole. A late joiner has lost nothing:
    `Subscribed` says what its stream carries. The tap log persists this
    source `seq` verbatim (it no longer mints its own), so tap-log replay
    reproduces the delivered stream's `seq`. `Seq::SYNTHETIC = Seq(u64::MAX)`
    tags out-of-band synthetic controls and is exempt from per-pair
    monotonicity.
  - `rx_ts` — wall-clock at byte receipt. **Observability only.** Engine decision logic must never depend on it (re-introduces wall-clock non-determinism). Collapses to `source_ts` in pure-historical replay.
- **`Control` events ride the data stream.** Connectivity changes, gaps, subscription state — all in-band, not a side channel.
- **No timestamp re-sort.** Events emit in arrival order, not re-sorted by `source_ts`. Consumers needing strict timestamp ordering buffer themselves.
- **Replay drains as fast as the consumer reads.** No wall-clock pacing. A live session's backfill sends only when every pacing subscriber has room; a subscriber stops pacing after 30 s without freeing a slot, after the waits on it that began with another subscriber already having room reach 30 s, or when it is full as a seam flush loses a whole ring, and gets a `Gap`.
- **`Instrument` is `(provider, asset class, symbol)`.** Further structured fields (exchange, contract spec) only when a real use case demands them.
- **Trait dispatch boundary.** `Provider`/`LiveHandle` are dyn-dispatched at the cold session boundary; per-message decode loops inside each provider stay monomorphic.

## Scope reminders

Datamancer receives market data from any provider (a brokerage, or a demo or delayed public feed), gives it one common shape, serves it to consumer applications on request, and displays it. It reads only: it places no orders and controls nothing. It is **not** an analysis framework, time-series store, or cross-venue reconciler. Anything it computes for display must be plain arithmetic on one instrument's own numbers with nothing to tune (spread, mid, change from the prior close, day range, age): no period, window, threshold or model. Indicators, signals, scores, rankings by a formula, cross-instrument ratios and pattern detection belong to consumers. Sorting and filtering by a shown column are display, not processing.

Sources are shown, never reconciled. Providers adjust and standardise price history differently, so every price the UI shows names the provider it came from, and every historical price names its `Adjustment`. Where providers differ for the same instrument, the UI shows the values side by side and marks the difference; it never blends them, corrects one from another, or picks a winner.

The data UI is datamancer's own and lives in this repo. Today it is the daemon's read-only introspection surface plus settings (`datamancerd`'s `web` module). The intended design is views for looking across instruments: any served field can be added to a view, every shown column sorts and filters, and a user's arrangement is kept.

Persistence is wired: historical read-through cache, live tap-log
write-through, and the resume primitive (multi-shot `take_events`,
historical→live backfill seam) are implemented. The tap log persists the
source `seq` verbatim (no longer mints its own; appends are strictly
end-of-log). Remaining deferred: cache volume/eviction. Keep the session API
free of choices that would preclude local replay-source integration.

Transport: the optional `transport-iceoryx2` crate carries a client's
multiplexed stream to a same-host consumer process over iceoryx2, plus a
diagnostics plane carrying the serialized `SystemSnapshot`. The POD data payload
preserves the timestamp triple end-to-end (`rx_ts` stays observability-only,
never reconstructed by the subscriber) and carries a sink-local `SymbolId` in
place of `Instrument`. Connection-scoped controls are diagnostics-plane only;
per-symbol controls ride the data plane. Flush/shutdown ordering is load-bearing:
**tap-log flush before sink flush before service drop** — the sink never drops
samples that `flush` promised, but makes no guarantee a crashed/slow subscriber
consumed them (same-host best-effort; cross-process backpressure deferred).
