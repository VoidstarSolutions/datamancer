# Datamancer

A unified subscription and replay layer for financial market data — usable two ways:

- **As a library** (`datamancer`), compiled into your process. Talk to a provider, get a
  normalized, multiplexed stream of typed `MarketEvent`s, with historical read-through
  caching, a live tap log, and resume built in.
- **As a standalone server** (`datamancerd`), a same-host daemon that holds authoritative
  sessions alive and fans each client's multiplexed stream out to a separate consumer
  process — over zero-copy [iceoryx2](https://iceoryx.io/) shared memory on Unix, or
  WebSocket-over-loopback on Windows.

The library is primary; the server is a thin wrapper that adds composition, process
lifecycle, and a control surface — **no** new ordering, transport, or event semantics.

> **Status:** early-stage (`0.x`). The public API is co-evolving with its first
> consumers; expect breaking changes until it stabilizes. Pre-1.0, a `feat!:` bump is a
> *minor* release, so **every minor is potentially breaking**. Dual-licensed
> `MIT OR Apache-2.0` — see [Licensing](#licensing).

## Core design rule: per-pair determinism

Ordering is **per `(instrument, kind)` pair only**. Each subscription of a pair is a
source-stamped total order — the key is `(instrument, kind, seq)`, unique within one
subscription (a later subscription of the pair starts its `seq` over), so a symbol's
trades and quotes count separately and are not ordered against each other. Across pairs
the multiplexed stream *interleaves* in arrival order; it does **not** compute a global,
cross-pair order, and a globally merge-sorted stream is an explicit non-goal. Two
consumers of the same pair observe byte-identical `(seq, source_ts)` because they share
one authoritative per-`(instrument, kind)` session.

Every data event carries three distinct timestamp/identity fields:

| Field | Role |
| --- | --- |
| `source_ts` | provider-reported market time — the **only** field engine logic should reason about |
| `seq: u64` | per-`(instrument, kind)` ordering, stamped **once at the source**; the sole ordering field, identical across consumers |
| `rx_ts` | wall-clock at byte receipt — **observability only**, never feeds engine logic |

Loss is never silent: on a live stream an evicted or missed span is surfaced in-band as
`ControlKind::Gap`, so a delivered stream is contiguous only while nothing was lost. A query
over a bounded range that cannot deliver all of it ends with an `Err`.

## Workspace layout

Cargo workspace (resolver 3, edition 2024), nine crates.

| Crate | What it is |
| --- | --- |
| [`datamancer-core`](crates/datamancer-core) | Pure types + trait surface (`Provider`, `LiveHandle`, `HistoricalCache`, `EventSink`, …), the event model, and the app-facing `HealthView`. No I/O. |
| [`datamancer`](crates/datamancer/README.md) | The session orchestrator. Re-exports core, adds `Datamancer`, `Query`, provider integrations, and storage backends behind features. |
| [`datamancer-transport-iceoryx2`](crates/datamancer-transport-iceoryx2) | Optional same-host zero-copy iceoryx2 transport (data + diagnostics planes). |
| [`datamancer-transport-ws`](crates/datamancer-transport-ws/README.md) | Optional remote WebSocket client transport (one connection = one session; JSON frames, no interning). |
| [`datamancer-client`](crates/datamancer-client/README.md) | Consumer-side crate: the control vocabulary (`spec`, `codes`, `protocol`) plus two implementations of one generic `Client` trait (a cloneable client, and a `LinkWatch` on its connection), a `Feed` that keeps what a consumer wants subscribed on one link and the next, and the `app` facade (`Ensure`). |
| [`datamancer-credentials`](crates/datamancer-credentials/README.md) | Credential storage — OS keychain / secret-service with a locked-down file fallback. Synchronous by design. |
| [`datamancer-provider`](crates/datamancer-provider/README.md) | The credential wire a launcher and the daemon share: core's `ProviderId`, `Mode`, `Secret` and `ProviderCredentials`, datamancer's one credential type. No I/O. |
| [`datamancer-winsec`](crates/datamancer-winsec) | Shared Windows security primitives: token/handle identity and process integrity level. The workspace's single audited `unsafe` surface for these. |
| [`datamancerd`](crates/datamancerd/README.md) | The standalone server binary: TOML config, local control surface, credential broker, config service, health plane, optional web UI and WS client surface. |

**Read the crate READMEs for the authoritative design docs** — [`crates/datamancer/README.md`](crates/datamancer/README.md)
(library design, event model, persistence, transports) and
[`crates/datamancerd/README.md`](crates/datamancerd/README.md) (operator contracts: config
schema, control protocol, error codes).

### `unsafe` policy

`#![forbid(unsafe_code)]` is the default in every crate. Three audited exceptions exist,
each scoped to a single module with a `// SAFETY:` proof on every block:

| Crate | Policy | Why |
| --- | --- | --- |
| `datamancer-winsec` | `deny` on Windows, one scoped `allow` in `ffi` | Win32 token/handle identity and integrity reads |
| `datamancer-transport-iceoryx2` | scoped allow | confirms `ZeroCopySend` is a safe derive |
| `datamancerd` | `deny` on **Windows only**, one scoped allow in `win_control` | named-pipe creation + SDDL |

Every non-Windows build of every crate stays `forbid`. `datamancer-client` is `forbid` on
**every** platform — its Windows pipe checks delegate all FFI to `datamancer-winsec`.

## Build, test, lint

```bash
cargo build                                              # workspace, default features
cargo test                                               # all unit + integration tests (skips #[ignore])
cargo clippy --workspace --all-targets --all-features -- -D warnings   # what CI runs
cargo fmt
```

Ignored tests need live resources:

```bash
cargo test --test alpaca_real -- --ignored               # hits real Alpaca; needs credentials
cargo test -p datamancer-transport-iceoryx2 -- --ignored # needs a live iceoryx2 runtime
cargo test -p datamancerd --test daemon_e2e -- --ignored # spawns the binary + iceoryx2 runtime; some need credentials
cargo test -p datamancerd --all-features --test scripted_e2e -- --ignored --test-threads=1
                                                         # hermetic daemon e2e on the scripted provider; no credentials
```

Before opening a PR, run the CI gates that only fail in CI:

```bash
git fetch origin main
cargo deny check                                         # licenses, advisories, sources
.github/scripts/semver-checks.sh origin/main             # needs cargo-semver-checks
```

Branch shape is **semi-linear**: rebase onto `main`, never merge `main` in, and queue one
PR at a time. Versioning is owned by release-plz — never bump `[workspace.package] version`
by hand. See [`RELEASING.md`](RELEASING.md).

## Using the library

```rust
use datamancer::{Datamancer, PersistenceOptions};

let dm = Datamancer::builder()
    .provider_arc(provider)
    .historical_cache(Box::new(TursoCache::open(TursoCacheConfig::embedded("./cache.db")).await?))
    .build()?;

let mut session = dm
    .session(instrument, kind, scope, PersistenceOptions::cached())
    .await?;

let mut events = session.take_events().await?;
while let Some(event) = events.next().await {
    // … one multiplexed, per-pair-deterministic stream of MarketEvent
}
```

Runnable demos live in [`crates/datamancer/examples`](crates/datamancer/examples):

```bash
cargo run --example crypto_ticker     # live crypto trades (needs Alpaca credentials)
cargo run --example cached_history    # historical read-through cache
cargo run --example client_session    # multiplexed client session over several symbols
cargo run --example resume            # drop and re-take a live stream
cargo run --example tap_replay        # replay from a tap log
```

[`datamancer-client`](crates/datamancer-client/examples) has runnable `backfill_tape`
and `feed_watch` examples against a running daemon (`feed_watch` shows a
[feed](crates/datamancer-client/README.md#a-feed-feature-feed) keeping one pair subscribed
while the daemon is stopped and started), and `datamancerd` a `ws_consumer` example.

## Running the server

```bash
cargo run -p datamancerd -- --config datamancerd.toml
```

`--config` is optional; omitted, the daemon resolves a platform-native default path and
scaffolds a commented starter config on first run. A minimal config (full schema in
[`crates/datamancerd/README.md`](crates/datamancerd/README.md)):

```toml
[provider.alpaca_crypto]
account_type = "paper"            # paper | live
venue = "us"

# Repo-local paths so the sample runs without root; use system paths
# (/var/lib/datamancerd, /run/datamancerd) in a real deployment.
[cache]
backend = "embedded"
path = "./.datamancerd/cache.db"

[tap_log]
backend = "embedded"
path = "./.datamancerd/taplog.db"

[server]
service_prefix = "datamancerd"
shutdown_timeout_secs = 30

[web_ui]                           # optional read-only introspection UI (feature web-ui, default on)
enabled = false
bind = "127.0.0.1"                 # loopback only; a non-loopback bind is rejected
port = 8080

[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"
scope = "live"
persistence = "cached_with_tap"
always_on = true
```

Every compiled-in provider is constructed at boot but starts **disabled** unless its
`[provider.*]` section is present. Providers are enabled and disabled at runtime through
the config service (`configure-provider` / `remove-provider`) with no restart — the daemon
is the sole runtime writer of its own config.

### Credentials

Provider credentials are **not** in the config file. The daemon owns a credential broker
backed by the OS keychain (or a locked-down file fallback); provision through the control
surface:

```jsonc
{"op":"set-credentials","provider":"alpaca-crypto",
 "credentials":{"type":"api_key_pair","key_id":"AK…","secret":"…"}}
```

Credentials hot-apply to running providers. `ProviderCredentials` is tagged per provider
*shape*, not a universal key/secret pair: `api_key_pair` or a single `api_key`, with a
secret-free `gateway` shape (host / port / client id) reserved for companion-process
providers. A provider takes one shape; no shipped provider takes an `api_key`.

The store is the daemon's only source of keys: it reads none from its environment. To
store a key pair in a running daemon without putting it on a command line, use the
[`provision_credentials`](crates/datamancer-client/examples/provision_credentials.rs)
example, which reads the key id and then the secret from standard input (in `bash` or
`zsh`; `read -s` keeps the secret off the screen):

```bash
read -r KEY_ID && read -rs SECRET && printf '%s\n%s\n' "$KEY_ID" "$SECRET" |
  cargo run -p datamancer-client --features app --example provision_credentials -- alpaca-crypto paper
```

The last argument names the environment the key belongs to. The pair is first checked for
it, with one read-only request to the provider, and is stored only if accepted. The store
holds one credential per provider, and the provider's `account_type` selects the endpoints.

### Clients

Clients speak newline-delimited JSON over a platform-native local endpoint — a Unix socket
on macOS/Linux, an owner-only-DACL named pipe on Windows. The op set covers streaming
(`hello` → `subscribe`/`unsubscribe` → `close`), bounded historical queries
(`open-query` / `cancel-query` / `list-queries`), discovery (`instruments`,
`capabilities`), credentials, config, and health (`health`, `watch-health`). Privileged ops are same-uid gated
(peer-cred on Unix, pipe owner SID plus an integrity floor on Windows).

Rather than hand-rolling the wire protocol, depend on
[`datamancer-client`](crates/datamancer-client/README.md) — its `app` feature's
`Ensure` does find-or-spawn-and-connect with a version gate, typed `HealthView`
health, and credential provisioning.

See the [control protocol](crates/datamancerd/README.md#control-protocol-newline-json) for
the full op set and the stable error codes. **Match errors on the stable `codes` strings,
never on message text.**

> **Security:** the control surface and the optional web UI are **same-host,
> single-operator** surfaces — permission-guarded socket or owner-only pipe, loopback-only
> UI. The optional WS surface has an optional bearer token but no TLS. Datamancer is not
> yet a hardened public endpoint; do not expose it to a network.

### Platform differences

| | macOS / Linux | Windows |
| --- | --- | --- |
| Control surface | Unix domain socket (peer-cred gated) | named pipe, owner-only DACL + integrity floor |
| Data plane | iceoryx2 shared memory | WebSocket over loopback (no iceoryx2 node) |
| Historical queries | ✅ | ❌ (no same-host session: `hello` answers `unsupported_on_windows`) |

Windows builds need LLVM and the MSVC toolchain — see
[`docs/windows-native-build.md`](docs/windows-native-build.md).

## Features at a glance

| Crate | Feature | Default | Purpose |
| --- | --- | :-: | --- |
| `datamancer` | `provider-alpaca` | ✅ | Alpaca provider integration (equities + crypto) |
| `datamancer` | `storage-turso` | ✅ | Turso (embedded SQLite-compatible) cache + tap-log backend |
| `datamancer` | `transport-iceoryx2` | — | Same-host zero-copy transport |
| `datamancer` | `transport-ws` | — | Remote WebSocket transport |
| `datamancer` | `client-ws` / `client-iceoryx2` | — | Re-export `datamancer-client` as `datamancer::client` |
| `datamancer-client` | `ws` / `iceoryx2` | — | The two `Client` implementations |
| `datamancer-client` | `ws-native-tls` | — | TLS for the WebSocket client's `wss://` URLs, by the platform's own library (implies `ws`) |
| `datamancer-client` | `feed` | — | `Connect`, `Link` and `Attach`: how a link to the daemon is obtained, and `Feed`, which keeps a consumer's subscriptions on each link it obtains (implies neither transport) |
| `datamancer-client` | `app` | — | `Ensure` find-or-spawn `Connect` with an `AdminHandle` (implies `feed` and both transports) |
| `datamancerd` | `web-ui` | ✅ | Embedded read-only introspection UI + JSON API |
| `datamancerd` | `ws` | — | Remote WebSocket client surface |
| `datamancerd` | `metrics` | — | Prometheus `/metrics` endpoint |
| `datamancerd` | `scripted-provider` | — | Network-free scripted test provider for the hermetic e2e suites |

Pulling in a new provider or transport should always be additive and feature-gated.

## Providers

| Provider | Live | History | Status |
| --- | :-: | :-: | --- |
| Alpaca equities | ✅ | ✅ | shipped |
| Alpaca crypto | ✅ | — | shipped; live only (history is not wired up, `latest` seeds a live subscription) |
| IBKR (TWS / IB Gateway) | — | — | **reserved, not built** — credential and health shapes exist in core; no provider implementation |

## What Datamancer does *not* do

It produces events; it is not an analysis framework, a general-purpose time-series store,
or a cross-venue reconciler. There is no semantic enrichment, no source-timestamp
re-sorting, no wall-clock-paced replay, and no cross-pair/global ordering. Consumers that
need any of those build them on top.

## Licensing

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option. Every crate in the workspace declares
`MIT OR Apache-2.0`.
