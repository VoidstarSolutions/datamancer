# datamancerd

The standalone **datamancer server**: a thin binary that wraps the `datamancer`
library and serves multiple consumer processes on the **same host**. It adds no
new ordering, transport, or event-model semantics — its job is composition,
process lifecycle, and a control surface.

Embedders who want zero hops should keep using the library in-process. Reach for
`datamancerd` when several processes on one machine need to share authoritative
sessions (and their recording) and read a single multiplexed stream each.

> **Security:** the control surface is same-host only, guarded by OS access
> control — an owner-only (`0600`) Unix-domain socket on Unix, or an
> **owner-only-DACL named pipe** on Windows (only the daemon's own user can
> open it). This is **not** a network-safe surface; run it same-host,
> single-operator. See [Control transport](#control-transport-platform). The one
> network-reachable surface is the optional
> [WebSocket one](#websocket-client-surface-feature-ws), off by default.

> **Ordering:** determinism is **per `(instrument, kind)` pair** only. The daemon
> computes **no** cross-pair or global order. Two clients of the same pair observe
> byte-identical `(seq, source_ts)` because they share the one authoritative
> per-`(instrument, kind)` session.

**Writing a consumer?** Don't hand-roll the control protocol below —
`datamancer-client` (`crates/datamancer-client`) is the vocabulary this
daemon speaks (`spec`, `codes`, request/reply framings) plus, behind features
`ws`/`iceoryx2`, ready-made `Client` implementations for both surfaces. See
that crate's README for the trait contract, connect-and-subscribe examples,
and the loss contract per transport.

## Running

```bash
cargo run -p datamancerd -- --config datamancerd.toml
# end-to-end tests need a live iceoryx2 runtime (some also Alpaca credentials)
# and are #[ignore]d:
cargo test -p datamancerd --test daemon_e2e -- --ignored
# the hermetic suite against the scripted provider needs no credentials:
cargo test -p datamancerd --all-features --test scripted_e2e -- --ignored --test-threads=1
```

On macOS a freshly built binary run by hand prompts for access to any Keychain
entry; set `DATAMANCER_CREDENTIALS_FILE` to a file path to keep a throwaway
daemon's credentials there instead, and `DATAMANCER_MODE_FILE` to keep its
live/paper choice apart from the real one (see
[Live/paper switch](#livepaper-switch)).

Provider credentials are **not** in the config. They live in the daemon-owned
credential store, provisioned over the control socket with `set-credentials`
(see [Credentials](#credentials)). The `account_type` selects the paper vs.
live **trading** endpoints. The
market-data stream is account-type independent: paper and live keys both
authenticate on Alpaca's production data host, which the daemon always uses
(the Broker-API *sandbox* stream host rejects ordinary paper keys).

**Data plan and feeds.** The equities stream is IEX. Historical fetches name
their REST feed explicitly (`[provider.alpaca] history_feed`), because
Alpaca's unnamed default is SIP and the free data plan refuses SIP for the
most recent fifteen minutes (`403 subscription does not permit querying
recent SIP data`) — which fails every backfill window that ends at "now".
The history endpoints (bars, trades, quotes) accept only `iex` and `sip`;
`delayed_sip` is a stream/snapshot feed and they answer it with
`400 invalid feed`. Omitted, `history_feed` follows the stream feed:
**`iex`** for the IEX (or delayed-SIP) stream, `sip` for a SIP stream.
Set it explicitly to override — `sip` once the account has the unlimited
plan. It is a `provider.*` field, so `configure-provider` applies it
without a restart.

### Single instance

Only one `datamancerd` runs per user on a host — **regardless of which config it
is given**. At startup, before loading config or opening any storage, the daemon
takes an exclusive advisory lock (`flock`) on a fixed, config-independent
lockfile:

- macOS: `~/Library/Application Support/datamancer/datamancerd.lock`
- Linux: `~/.local/share/datamancer/datamancerd.lock` (`$XDG_DATA_HOME` respected)
- Windows: `%APPDATA%\datamancer\data\datamancerd.lock`

A second launch while one is running fails fast and exits non-zero with, e.g.:

```
another datamancerd is already running (pid 4321); single-instance lock held at \
<data dir>/datamancerd.lock
```

The lock is held for the whole process and released by the kernel on exit —
clean or not — so a crash leaves at most a harmless leftover lockfile that the
next start re-locks. The file's contents (the holder's PID) are diagnostic only;
the lock itself is authoritative. This is a **per-host, per-user** guarantee: it
does not coordinate across users or hosts.

### Config file location

`--config <path>` is **optional**. When given, that path is used verbatim: a
missing explicit path is an error (it is never scaffolded — you asked for a
specific file). When omitted, the daemon resolves the platform-native default:

- macOS: `~/Library/Application Support/datamancer/config.toml`
- Linux: `~/.config/datamancer/config.toml` (`$XDG_CONFIG_HOME` respected)
- Windows: `%APPDATA%\datamancer\config\config.toml`

On first run at the **default path only**, if no file exists there, the daemon
creates the parent directory and atomically writes a commented starter config
(no provider enabled: `[provider.alpaca]` and `[provider.alpaca_crypto]` are
left commented out; web UI enabled on `127.0.0.1:8080`; the control socket
left at its published default; on Windows, a `[ws]` block enabled on
`127.0.0.1:9001`, the only data transport there). Subsequent runs load the existing file
unchanged. Config-file writes (scaffolding and UI saves) are atomic: the new
contents land in a sibling `<path>.tmp` file that is fsynced then renamed over
the target, so a reader never observes a torn file. The config is read
without waiting on what is at the path: anything but a regular file of at
most 1 MiB is a read error.

### Hosted start (`--hosted`)

With `--hosted` a launcher, not the daemon's owner at a terminal, gives the
daemon its live/paper mode and its provider keys, over the control socket with
[`provision`](#provisioning-a-hosted-daemon). The daemon binds its socket and
answers at once, with `switch` `hosted_waiting` until the first `provision` and
`hosted` after it. In a hosted run the daemon:

- never opens the credential store, so no keychain prompt can appear, and
  `credential_backend` reads `none`;
- never reads or writes `mode.toml`;
- runs no provider that takes a brokerage's key until a `provision` lists its
  brokerage. A `[provider.*]` section for such a provider in the config file is
  ignored, and an `always_on` startup session naming one is skipped;
- keeps what it is given in memory only: a restarted daemon waits again.

Everything else, the single-instance lock and the config file included, is as
in a standalone start, which is what a start without the flag is.

## Config (TOML)

```toml
[provider.alpaca]
account_type = "paper"            # paper | live
# history_feed = "iex"            # iex | sip; omitted = follow the stream feed

[provider.alpaca_crypto]
account_type = "paper"
venue = "us"                      # us | us_kraken | eu_kraken

[cache]
backend = "embedded"              # embedded | memory
path = "/var/lib/datamancerd/cache.db"   # optional; default: <data dir>/cache.db

[tap_log]
backend = "embedded"
path = "/var/lib/datamancerd/taplog.db"  # optional; default: <data dir>/taplog.db

[session]
resume_buffer_events = 65536
adjustment = "all"                # raw | split | dividend | spinoff | all
query_persistence = "cached"      # none | cached | cached_with_tap | read_only | refresh | tap_only
max_backfill_days = 7             # oldest start a client's live_backfill may ask for

[server]
# admin_socket defaults to the datamancer-owned well-known path
# ($XDG_RUNTIME_DIR/datamancer/control.sock on Linux,
# ~/Library/Application Support/datamancer/control.sock on macOS); set
# explicitly only to override. On a host with no home/runtime dir, the
# daemon falls back to /run/datamancer/control.sock, but a client's
# `default_control_socket()` cannot discover that path — configure it
# explicitly on both sides.
# admin_socket = "/run/datamancer/control.sock"
# Prefix of every per-client iceoryx2 service name
# (`{service_prefix}/{boot_id}/v{WIRE_VERSION}/data/{id}`); daemons with
# different prefixes never share a service, and the per-process boot id keeps
# a restart off its predecessor's names. Non-empty and short enough that every
# name fits with the widest boot id (about 190 characters at most), checked at
# boot and on a settings save.
service_prefix = "datamancerd"
# Seconds the whole exit may take after SIGTERM/SIGINT, every drain step
# included. At least 1; the web UI's stop takes at most half of it.
# Over 38, a `datamancer-client` consumer may stop waiting first (see Shutdown).
shutdown_timeout_secs = 30
max_concurrent_backfills = 2      # client backfills fetching history at once
# Sessions open or closing at once, WebSocket sessions included; a `hello` past
# it is refused. `[iceoryx2] max_clients` is its old key: still read, with a
# warning at boot, and a config that sets both is refused.
max_clients = 64

[diagnostics]
publish_interval_ms = 1000
cache_catalog_interval_ms = 30000

[iceoryx2]
max_queries = 2                   # concurrent in-flight historical-query cap

[web_ui]                          # optional; requires the `web-ui` feature (default on)
enabled = false                   # off unless explicitly enabled
bind = "127.0.0.1"                # loopback only; a non-loopback bind is rejected
port = 8080
assets_dir = "/usr/share/datamancerd/ui"   # optional static assets (missing dir → warn)
live_state_cadence_ms = 1000      # fast cadence: live-state swap + SSE
cache_catalog_cadence_ms = 30000  # slow cadence: cache-catalog swap (/api/cache)

# Boot-time authoritative sessions held as lifecycle anchors.
[[startup_session]]
provider = "alpaca-crypto"
symbol = "BTC/USD"
kind = "trade"                    # trade | quote | bar1s | bar1m | bar5m | bar15m | bar1h | bar1d
scope = "live"                    # live | live_backfill
# backfill_from = "2026-06-01T00:00:00Z" # required iff scope = live_backfill
# seed = false                    # live only: no latest-value seed (default true)
persistence = "cached_with_tap"   # none | cached | cached_with_tap | read_only | refresh | tap_only
always_on = true                  # hold for the process lifetime regardless of clients

[log]
level = "info"                    # any tracing_subscriber::EnvFilter directive, e.g. "datamancerd=debug,info"
format = "text"                   # text | json
```

Compiled-in providers start disabled: the daemon boots with zero providers
configured, and providers are enabled at runtime via the config service's
`configure-provider` op (or by uncommenting a `[provider.*]` section and
restarting).

A daemon built with the off-by-default `scripted-provider` feature also has
`[provider.scripted]`, a scripted test provider (`src/scripted.rs`) that
serves scripted trades on both surfaces, for instruments naming `scripted`
only, with no network or credentials. Its knobs are `history_prints`,
`history_delay_ms`, `live_interval_ms` (greater than 0), `latest`,
`latest_delay_ms`, `failing_symbol` (history requests for that symbol fail),
`connect_delay_ms` (how long a live subscribe takes to return; nothing is
emitted before it), `failing_live_symbol` (a live subscribe for that symbol
is refused, and a subscribed pair that has become that symbol keeps its
trades until the next reconnect, then fails after every reconnect and gets
no trades; while connected it tries again on a short interval, and once the
symbol changes it is acknowledged and its trades resume) and `connect_error` (a provider error every live subscription
gets after every connect). After each connect it acknowledges every live
subscription it does not fail. Removed and then configured again, it resumes
its open sessions' trades. A daemon built without the feature rejects the
section as unknown.

Validation fails fast on the remaining cross-section invariants: a startup
session naming a provider this binary lacks is refused; one using a cache preset
requires `[cache]`; one writing the tap log requires `[tap_log]`;
`scope = live_backfill` requires a parseable `backfill_from` and refuses a
`seed`, and `scope = live` refuses a `backfill_from`. An `always_on` session's
start must precede the live edge when it opens at boot.

`[session] query_persistence` is the daemon's single cache policy for every
`open-query` — queries carry no per-request persistence selector on the wire.
It defaults to `cached`; if the resolved policy needs a cache but no `[cache]`
is configured, it **degrades to `none` with a logged warning** rather than
failing every `open-query` with `persistence_required` — a cacheless daemon
still serves queries, straight from the provider. `[iceoryx2] max_queries`
bounds concurrent in-flight historical queries (default 2, small on purpose:
provider rate limit, not daemon capacity, is the binding constraint) — an
`open-query` past the cap answers `service_cap_exceeded`, same as `max_clients`
does for `hello`. `[server] max_concurrent_backfills` bounds the client
backfills that fetch history at once, UDS and WS together (default 2). A
subscribe past it is not refused: its backfill waits until another's history
ends, even one the cache could serve whole, and its live arrivals fill the
resume buffer meanwhile, where an overflow is a `gap`. A subscribe that joins
an open session does not count, nor does a `[[startup_session]]`.

`[log]` configures the tracing subscriber installed at the very start of
`main` — before the single-instance lock or config-file resolution/scaffolding
run — via a best-effort, read-only peek of just the `[log]` section (a missing
file, an unreadable path, or unparseable TOML all silently fall back to the
defaults above; the real `Config::load` reports those problems properly once
the normal load path runs). **`RUST_LOG` always wins**: when set, it overrides
`level` entirely (the operator escape hatch for a one-off debug session
without touching the config file). `format = "json"` emits newline-delimited
JSON records instead of the default human-readable text.

The iceoryx2 library logs separately, through its own stderr logger at `info`
by default. Unix/macOS daemons honour `IOX2_LOG_LEVEL` (`trace`, `debug`,
`info`, `warn`, `error`, `fatal`) at startup, so a service open/create
retry or a dead-node cleanup can be followed at boot; `[log]` and `RUST_LOG`
do not affect it.

For `embedded`, `path` is optional and defaults to the platform-native
data directory (`<data dir>` above): macOS
`~/Library/Application Support/datamancer`, Linux
`~/.local/share/datamancer` (`$XDG_DATA_HOME` respected), with `cache.db` and
`taplog.db` database files created on first use. Set `path` explicitly for a
system location like `/var/lib/datamancerd`, or on a headless host with no home
directory (where no default can be derived).

## Connection model

One **long-lived control connection per client**. The client names itself with
`hello`, which makes the connection a **session**: one connection carries one
session, and a second `hello` on it is `bad_request`. The daemon creates
**one** iceoryx2 data-plane service for it
(`{service_prefix}/{boot_id}/v{WIRE_VERSION}/data/{id}`, with a sibling
`.../symbols/{id}` announcement service) and a per-client multiplexing session
whose output is pumped into that service. The reply's `service` is that exact
name: a consumer opens it verbatim and derives the announcement name from it.
`[server].service_prefix` scopes every per-client service, so two daemons
with different prefixes never share a service name; the prefix must form a
valid iceoryx2 service name or the daemon refuses to boot. `{boot_id}` is
`{unix_nanos}-{pid}` of the daemon process, so a daemon never re-creates a
crashed predecessor's names either, even with the same config (see
"Recovering from a crashed predecessor" below). There is strictly **one sink
per client** (never shared), so per-client resume/gap accounting stays
isolated.

A [WebSocket](#websocket-client-surface-feature-ws) connection becomes a session
by the same `hello`. It has no data service: its events come on the connection
itself. What this section says of a session's name, its `max_clients` slot and
its end holds there too.

A client data service takes one subscriber; a second is refused at open
while the first is attached, or after it crashed until iceoryx2 cleans up
the dead node. A full subscriber makes the client's stream wait for it, for
up to 30 s (`STALL_LIMIT`, the bound `EventSink::publish` states for every
transport sink): a same-host app that stays attached but takes
nothing for that long, a killed process included (it stays attached until
iceoryx2 cleans up its dead node), is disconnected: its pump stops with a
warn and its session is ended, as the WebSocket surface does for a
remote consumer that stops reading.
With no subscriber attached the service refuses an event and keeps no
history: the daemon holds the refused event and publishes it again until a
subscriber takes it or the session ends, while the client's session holds
what follows and reports any loss there as a `Gap` per subscription. A
subscriber that attaches later starts at the held event and misses nothing
before it. Samples a subscriber leaves unread when it detaches are lost with
no `Gap`, and a later subscriber of the same service is told nothing of them.

A session ends in one of these ways:

- its `close`;
- a publish to its data service that fails rather than finds nobody to take it
  (a stalled subscriber included);
- its event stream ending inside the daemon with no close asked for, as when the
  task that runs the session fails: the stream then ends with no
  `SessionClosing`, and the daemon closes the connection;
- the daemon's shutdown;
- a request line the daemon cannot take: one over the length limit, or one that
  is not UTF-8;
- a request whose answer is lost inside the daemon;
- a peer that does not take a control line, a beat included, within 30 s
  (`STALL_LIMIT`; see [Sessions](#sessions));
- its connection's **EOF**: the client closed it, or its sending half.

Its end cancels its running queries, flushes its sink and releases its
authoritative refcounts. On the data plane the end reads as
`Polled::Closed { .. }`.

**The terminal `SessionClosing` on the data stream is the test that the stream
is whole**, whichever way the session ended. The daemon publishes it after
everything else it publishes for the session, and nothing after it: a consumer
that stayed attached and reads it has been given all the daemon sent. A stream
that ends without one may be missing its last events. The `datamancer-client`
library's event stream reads on to it after its client is closed or dropped; the
rustdoc of its `Iceoryx2Client` lists the ways it can still be lost.

The end of the control connection says only that the daemon sends nothing more
on it. When the daemon ends a session, it closes the connection after the
session's sink is dropped, so nothing more is published once the connection has
closed. Two ends keep no such order: a peer that does not take a control line
has its connection closed at once, and a drain cut off at its deadline closes
connections as the process exits (see [Shutdown](#shutdown)). In no case does
the connection's end say that the stream is whole.

The close also waits for the replies still owed on the connection, each due
within `answer_within_ms`, and for no more than those. A credential, config or
mode call that hangs, on a keychain prompt nobody answers say, holds the
connection open only until it is answered `timed_out`: it then runs on without
the connection.

Names are unique among live sessions: a `hello` under a live session's name is
`duplicate_client` (verdict `later`), and the connection that sent it may say
`hello` again. `close` answers at once, and the name is free and gone from
`list-clients` from then; the flush and close run on, and until they finish
the session still counts toward `max_clients`. A `hello` refused at the cap
meanwhile says so: its `service_cap_exceeded` message counts the closed clients
still holding slots. A stalled reader holds that up for about 4 s at most: up to
2 s for the session to hand over its stream, then up to 2 s for the sink. A
`subscribe` of that session still waiting for its provider answers
`session_closed` and does not hold the close up: the open is cancelled, and a
stream told the pair's `pending` is told its `ended`, then `SessionClosing`. A
provider connect already under way runs on, and the subscription it returns is
released then.

The daemon may read a further session call between a session's end and its
connection's. Its answer is the same whether the connection's own `close` or the
daemon ended the session:

| Call | Answer |
|---|---|
| `subscribe`, `unsubscribe`, `open-query`, `watch-health` | `session_closed` (verdict `relink`) |
| `cancel-query` | `unknown_query` (verdict `already_so`): the session's queries ended with it |
| `close` | `ok`: the session has ended already |

Once a [shutdown](#shutdown) has started, which the daemon tells a session with
`{"push":"closing"}`, a call in this table that it goes on to read is answered
`shutting_down` (verdict `relink`) instead, and was not carried out. The same
holds, with a session or without, for `hello`, `list-clients`, `list-queries`,
`snapshot`, `ping`, `health` and a further `shutdown`. It holds until the
process ends, after the drain too.

### Lifecycle anchors

`always_on = true` startup sessions are held for the process lifetime regardless
of client presence, so the authoritative stream keeps running and recording
across client churn. Other startup sessions are refcount-driven: with the shared
authoritative registry they come up on first client subscribe and tear down at
the last referrer.

An `always_on` session whose provider is disabled, because the config has no
section for it, is skipped at boot with a warning naming the session, and the
daemon boots without it. Enabling the provider later does not open it; that
takes a restart: `configure-provider` answers `"applied":"restart_required"`,
and `get-config` reports `restart_required` until then. Any other failure to
open one aborts boot.

## Web introspection surface (feature `web-ui`)

An optional HTTP server, embedded in the daemon's shared tokio runtime, that
renders the introspection `SystemSnapshot` for a single same-host operator and
exposes one settings surface for the config file. It is otherwise a pure
consumer of the snapshot — the **same** snapshot the diagnostics plane carries
to client processes — and adds no new ordering, transport, or domain state.
Enable it with `[web_ui] enabled = true`.

> **Reach it at the literal bind address, not `localhost`.** The server binds a
> single address family (`bind = "127.0.0.1"` → IPv4 `127.0.0.1:8080`). On a
> dual-stack host `localhost` resolves to both `127.0.0.1` and `::1`, and a
> browser preferring IPv6 (Happy Eyeballs) can silently land on an unrelated
> service listening on `::1:<port>` — the bind still succeeds, so nothing looks
> wrong. Open `http://127.0.0.1:8080` explicitly, or change `port` if it
> collides. The startup log prints the exact URL to use.

> **Security boundary:** **loopback bind only** (a non-loopback `bind` is
> rejected at startup), **single-origin** (no CORS layer is added — never a
> permissive `Any` origin), `nosniff` + `Content-Security-Policy` response
> headers, and **one mutating route** — `PUT /api/config`, guarded by
> content-type (JSON only, 415 otherwise) and an Origin/Host same-origin check
> (403 otherwise). Every other route is `GET`-only. Auth is **deferred**:
> single operator, no network exposure. This mirrors the control-socket posture
> — **not** a network-safe surface.

The JSON contract **is** the `SystemSnapshot` `Serialize` output (shared with
the diagnostics plane); the section endpoints are pure projections of it. Two
independent refresh tasks publish into two `ArcSwap`s on independent cadences —
a fast live-state swap (`live_state_cadence_ms`) and a slow cache-catalog swap
(`cache_catalog_cadence_ms`) — both warmed before the listener binds, so a
handler never serves an empty snapshot and never invokes the on-demand
(potentially blocking) snapshot accessor.

| Route | Body |
| --- | --- |
| `GET /` | server-rendered operator page (button-less; live via SSE) |
| `GET /config` | server-rendered settings page (reads/writes the config file) |
| `GET /api/snapshot` | the entire live-state `SystemSnapshot` |
| `GET /api/cache` | cache catalog (slow swap): keys + ranges + est. bytes |
| `GET /api/providers` | provider accounting |
| `GET /api/sessions` | authoritative sessions (one per `(instrument, kind)`) + client sessions (one per client, with its pair set) |
| `GET /api/health` | `{"ready": bool, "health": <core HealthView>}` — readiness (at least one enabled provider, every enabled provider `Connected` or `Idle`; disabled providers and idle ones, enabled with nothing requested, never block readiness) plus the full app-facing `HealthView` |
| `GET /api/stream` | SSE of the live-state envelope, one event per refresh |
| `GET /api/config` | the on-disk config file + restart-required flag + path |
| `PUT /api/config` | validate and atomically rewrite the config file |
| `GET /metrics` | Prometheus exposition (only with feature `metrics`) |

### Config settings surface (`GET`/`PUT /api/config`)

`GET /api/config` returns the config **as currently on disk** (so external
hand-edits show up, not just UI-driven ones), plus bookkeeping:

```jsonc
{"config": { /* full Config, same schema as the TOML file */ },
 "restart_required": false,
 "path": "/home/op/.config/datamancer/config.toml"}
```

**Secrets are redacted.** `[ws].auth_token` is never sent to a client: the
`GET`/`PUT` response replaces it with the placeholder `"<redacted>"` (like a
masked password field). On `PUT`, a body that submits the placeholder verbatim
**keeps the stored token unchanged** — the real value is restored from disk
before the write, so a UI round-trip (GET → edit → PUT) never clobbers the
secret and never flags a spurious restart. Submitting a different value rotates
the token; the literal placeholder is never persisted as a token. When the
stored file no longer holds the token (a hand edit removed it since the page
loaded), a save that submits the placeholder is `412` (`config_changed`) and
nothing is written: read the config again and decide on the token there.

`PUT /api/config` takes a full `Config` JSON body, validates it (the same
`Config::validate` the daemon runs at boot), and — on success — atomically
rewrites the file and returns the same envelope shape with the recomputed
`restart_required`. A config that would be more than the 1 MiB the daemon
reads back is refused like an invalid one (`422`). On failure nothing is
written and the file is untouched, with one exception: a `500` whose message
says the write ended without a result may have written it, so read the config
again.

**A save names the config it was made from.** `GET` answers an `ETag`: the
revision of the config the daemon runs, which every accepted write moves on
(this `PUT`, `configure-provider`, `remove-provider`). It names that
revision, not the body, so the answer carries `Cache-Control: no-store`. A
successful `PUT` answers no `ETag`, since what it saved is not the body sent
(an echoed secret is restored): `GET` again for the next revision. A `PUT`
carries the tag back in `If-Match`. Without
`If-Match` it is `428` (`bad_request`); when it names no revision that is
current (another write was accepted since, the daemon restarted, or the tag
is not the strong `ETag` it was given: a weak tag never matches), it is `412`
with code `config_changed` and nothing is written: read the config again
and make the change on it. `If-Match: *` replaces whatever is current; an
`If-Match` that is neither `*` nor a list of entity tags is `400`
(`bad_request`). So a
save made from an old view never undoes a provider change made meanwhile
over the control socket. The page does this itself: on `412` it says so and
reloads.
Errors are `{"code": "...", "message": "..."}` with stable codes: `config`
(read/parse/validate/serialize failures, `422`/`500`) and `bad_request`
(missing/invalid JSON content-type → `415`, whatever the `If-Match`; a body
over the size limit → `413`, malformed JSON → `400`, a value of
the wrong type, such as a negative port, → `400`, a JSON
array where the config or one of its sections is an object, such as `[]` →
`400`, a key given twice in one object → `400`, cross-origin write → `403`). A parse failure's message says whether the file is
not TOML or is TOML the daemon does not take, and the line and column it
failed at, never the file's text or toml's own message, since either can
quote `[ws].auth_token`; the daemon's startup log says the same.

**`restart_required` semantics:** the daemon's runtime is immutable after boot
(apply-on-restart, no hot reload) — `Server::bootstrap` is handed an owned
`Config` clone and never re-reads the file. `get-config` and the control
ops' `applied` field raise `restart_required` for either of two causes, each
judged on the **parsed** config against the boot-time config, not a byte
diff: a Cold-classified field differs, or an `always_on` startup session whose
provider was disabled at boot, and so was skipped, now has that provider
enabled. The web flag adds a third: `GET /api/config` also raises it when the
file on disk differs from the config the hub has applied, which is a hand
edit made while the daemon runs. Writing back exactly the boot config (even
through a save that drops comments) clears the flag. The same flag streams
live over `GET /api/stream`'s SSE envelope:

```jsonc
{"snapshot": { /* SystemSnapshot */ }, "restart_required": true}
```

so the `/config` settings page (and any other client watching the stream) can
show a restart banner without polling. The flag is recomputed by every
accepted config write (`PUT /api/config`, `configure-provider`,
`remove-provider`) and by `GET /api/config`, not by the SSE stream itself:
external hand-edits are reflected after the next settings-page load
(`GET /api/config`); the stream does not re-stat the file itself.

**UI saves drop TOML comments.** The `/config` page's save button `PUT`s the
full validated config back; `Config::save` re-serializes it, so hand-written
comments in the file are lost on the first UI-driven save (values survive,
prose doesn't).

**Per-pair presentation (load-bearing):** every ordered quantity (`seq`,
coverage, latency, gaps) is shown **per-`(instrument, kind)`**. The UI implies
**no** cross-pair order: there is no global event count, stream position, or
merged sequence; `seq` is labelled per pair and `latency_ns` is observability
only (the sanctioned `rx_ts` use).

### Metrics (feature `metrics`)

Off by default until a scraper is deployed; usable independently of `web-ui`
(the recorder installs without the UI; the `/metrics` route registers only when
`web-ui` is also enabled). Per-pair series are labelled per `(instrument,
kind)`, so cardinality is bounded by the number of actively-subscribed units.
The Prometheus recorder is **process-global and one-shot** — installed exactly
once at startup.

## Control transport (platform)

The control surface speaks the same newline-JSON vocabulary over a
platform-native, same-host endpoint. The transport differs; the protocol does
not.

- **Unix — Unix-domain socket.** Bound at `admin_socket` (default
  `$XDG_RUNTIME_DIR/datamancer/control.sock`). **Who can use it:** the socket is
  owner-only (`0600`) from bind. The directory it sits in is the operator's to
  keep: the daemon creates it if it is missing and leaves its permissions as
  they are. It binds inside a private `.<name>.bind` directory there and links
  the socket into place, so `admin_socket` must be at least 8 bytes under the
  platform's socket path limit; validation refuses one that is not. As a second check, the privileged ops (credential ops,
  `configure-provider`/`remove-provider`, `set-mode`, `check-credentials`,
  `provider-status`, `provision`, `shutdown`) are also gated per-request on the connection's
  kernel-reported peer uid (`SO_PEERCRED`) matching the daemon's own effective
  uid.

  The session calls and `list-queries` are not gated: every peer that can
  connect is the owner. `close` and `cancel-query` reach only the session of
  the connection that sends them.

- **Windows — owner-only-DACL named pipe.** Bound at `admin_socket` (default
  `\\.\pipe\datamancer\<user>\control`). Access control is the **pipe object's
  DACL**, not the name: the daemon builds it granting access to exactly one
  principal — its own process-token user SID (SDDL `O:<sid>D:P(A;;GA;;;<sid>)`;
  protected, no inherited `Everyone` ACE, no `SYSTEM` ACE; `O:` stamps the owner
  as the token *user* SID so an elevated daemon's owner isn't the Administrators
  group, which the client owner-check would otherwise reject). A *different* user
  therefore cannot open the pipe at all — the OS enforces same-user **at
  connect time** — so every accepted connection is already privileged (there is
  no per-op peer-cred check; the DACL is the gate). The first instance is
  created with `FILE_FLAG_FIRST_PIPE_INSTANCE`, so if another process squatted
  the control name first, the daemon **fails to start** rather than serve an
  unsecured surface (fail-closed). Any failure to resolve the SID or build the
  DACL likewise aborts startup.

  - **Client-side identity check (defense in depth).** Before sending anything
    privileged, `datamancer-client` verifies the connected pipe's **owner SID
    equals its own token SID**, so a bug that weakened the server DACL cannot
    silently leak credentials to a foreign or same-user-squatted endpoint.
  - **Integrity levels — actively enforced, not just advisory.** The DACL keys
    on the user SID, not the integrity level, so Windows' mandatory
    "no-write-up" policy is a separate concern the daemon and client both
    check explicitly: both the daemon and its clients must run at **Medium**
    integrity. A daemon started elevated (High/System) or sandboxed
    (Low/Untrusted) refuses to bind its control pipe at startup with a clear
    error; a client at a non-Medium integrity level refuses to connect with a
    clear error, and even if it didn't, the daemon independently reads each
    connecting client's integrity off the raw pipe handle before serving it
    and rejects a non-Medium client in-band (`integrity_rejected`).
    Override, when elevation is genuinely required: `[server].allow_any_integrity
    = true` in the daemon's config, or `DATAMANCER_ALLOW_ANY_INTEGRITY=1` in a
    client's environment. **Asymmetry:** the client's env override relaxes
    only that client's own self-check before it dials out — the daemon
    remains the sole authority over what it accepts, and will still reject a
    non-Medium client unless the *daemon* has set `allow_any_integrity = true`.
    Setting the client override without also setting it on the daemon does not
    let an elevated client through.
  - **Scope.** The named-pipe *control* surface is native-Windows (#29). The
    same-host *data* plane (iceoryx2) does not run on Windows; data rides the
    [WebSocket surface](#websocket-client-surface-feature-ws) over loopback there.

## Control protocol (newline-JSON)

One JSON object per line. Every request the daemon takes gets exactly one reply
line, within 35 s of its line being taken (see **Timed out** under
[Sessions](#sessions)), except:

- an `instruments` or `capabilities` lookup still in flight when its session's
  connection ends, which is dropped unanswered;
- a line that is not UTF-8, which ends the connection;
- a request whose peer stopped taking lines, or whose daemon process ended,
  before its reply was written.

A request the daemon had not read when it closed the connection gets none
either, and a blank line is skipped. The only other lines the daemon sends are
[pushes](#sessions), and only on a session.

A request line longer than 1048576 bytes (its newline aside; a `\r` before it
counts) is answered `bad_request` and ends the connection, and its session with
it: no later line is read, and the connection closes once its session's sink is
dropped and, if it asked for a `shutdown`, the drain has ended (see
[Shutdown](#shutdown)).

### Sessions

A connection becomes a session with `hello`. One exchange, each reply under
its request:

```jsonc
{"op":"hello","client":"exec-1"}
  -> {"ok":true,"service":"datamancerd/1729600000123456789-4321/v6/data/0",
      "version":"<crate version>","heartbeat_ms":1000,"answer_within_ms":35000}
{"id":1,"op":"subscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade","scope":"live","persistence":"cached_with_tap"}
  -> {"ok":true,"id":1,"scope":"live"}
// once a second the daemon says, unasked, that it is alive:
  -> {"push":"beat"}
{"id":2,"op":"open-query","provider":"alpaca","symbol":"AAPL","kind":"bar1d","from":1704067200000000000,"to":1704672000000000000}
  -> {"ok":true,"id":2,"service":"datamancerd/1729600000123456789-4321/v6/data/1","query":1}
// the query's fetch fails, and the daemon says why:
  -> {"push":"query-end","query":1,"outcome":{"ok":false,"code":"provider","verdict":"later","message":"…"}}
// the daemon is told to stop, and says so:
  -> {"push":"closing"}
// it sends the rest of the stream on the data service, then closes the connection
```

- **The `hello` reply** carries the daemon's crate `version`, the session's data
  `service`, and two figures the daemon keeps to, in milliseconds.
  `heartbeat_ms` (1000) is how often it sends the session a beat.
  `answer_within_ms` (35000) is the longest a request waits for its answer,
  counted from the daemon taking its line (see **Timed out** below).
- **`id`.** On a session every request carries an `id`, an unsigned integer the
  client chooses, and its reply echoes it. A request without one is
  `bad_request`, as is an `id` of `null` or of any other type. Off a session
  an `id` is optional and echoed when given, on `hello` too. A line that does
  not decode is refused with the `id` it carried where that can be read, and
  with none otherwise. A line that is not UTF-8 ends the connection unanswered.
- **`push`.** A line with a `push` key is one the daemon sends unasked; it has
  no `id` and no `ok`. There are four:
  - `{"push":"beat"}`, sent to a session every `heartbeat_ms` from its `hello`
    reply until its connection closes, through a `close` and a shutdown's drain
    too. It says the daemon is alive, and any other line from the daemon says
    the same.
  - `{"push":"closing"}`, sent to every live session when the daemon starts to
    shut down, before it drains.
  - `{"push":"query-end","query":1,"outcome":{"ok":true}}`, sent when a query of
    the session has ended, a cancelled one too. For a query that ended on an
    error (its fetch failed or panicked; its provider was disabled when an
    uncached stretch came due, or refused the fetch as disabled; a read of its
    cache failed; or the query was interrupted), `outcome` has a refused reply's
    fields, for example
    `{"ok":false,"code":"provider","verdict":"later","message":"…"}`, the message
    being the error's own text. `{"ok":true}` is any other end, and does not say
    that the range was delivered whole: the terminal `SessionClosing` on the
    query's data service does. It is sent once, and never ahead of the query's
    `open-query` reply. It is not sent for a query that ends with its
    session or in a shutdown, nor for one whose `open-query` reply was not
    written.
  - `{"push":"health","view":{ /* HealthView */ }}`, sent to a session that has
    sent `watch-health` when a provider's part of its health view or the
    live/paper switch changes (see [The `health` push](#the-health-push)).

  A `beat`, `closing` or `query-end` push that finds no room on its connection
  is not sent; a `health` view waits its turn, and a newer one takes its place.
  A client skips a `push` it does not know.
- **Session calls.** `subscribe`, `unsubscribe`, `open-query`, `cancel-query`,
  `watch-health` and `close` act on the session of the connection that sends them
  and name no client. Without a session each is `bad_request`.
- **Every other call but `hello`** is served with or without a session on the
  control socket. A WebSocket connection is served nothing before its `hello`.
- **`close`** ends the session. The daemon closes the connection once the
  session's stream is flushed.

**Without a session** a connection is served one request at a time: the next
line is read only after the reply to the last is written.

**On a session** requests are answered concurrently, and replies come in the
order the answers do, so match them by `id`:

- The session calls, and the others the daemon answers from its own state
  (`list-clients`, `list-queries`, `snapshot`, `ping`, `health`), are taken in
  the order sent.
- `instruments` and `capabilities` lookups each run on their own.
- Credential, config and mode calls (`get-config`, `check-credentials` and
  `provider-status` among them) run one at a time per connection, in the order
  sent.
- `close` and `shutdown` are answered before the next line is read.
- At most 256 requests of a connection are in flight, its credential, config
  and mode calls counting as one between them. At that bound the daemon reads
  nothing more from the connection, its EOF included, until one is answered.
  It also stops reading while 64 credential, config and mode calls wait behind
  the one running and another arrives, until that one finds room or its time is
  up.

**Timed out.** A request with no answer within `answer_within_ms` of its line
being taken is refused `timed_out` (verdict `later`), with a session or without.
The connection goes on, and its session with it, but for two cases: a
credential, config or mode call answered so that then ends without a result ends
them both (below), and a `hello` answered so on a WebSocket ends its connection.
A line the daemon has not taken yet, at the bound of 256 say, has no clock
running. What becomes of the request:

| Request | After `timed_out` |
|---|---|
| any the daemon had not started, one behind another credential, config or mode call included | not carried out |
| `subscribe` | undone: the session does not hold the pair by it |
| `hello`, `open-query` | leaves no session and no query open |
| `instruments`, `capabilities` | dropped |
| `ping`, `health`, `snapshot`, the lists | nothing: they change nothing |
| `watch-health` | nothing: a watch the session already had goes on |
| `shutdown` | not carried out: the daemon goes on |
| `unsubscribe`, `cancel-query`, `close` | may still take effect |
| a credential, config or mode call under way | runs to its end, so a write may still take effect, and the calls behind it wait for it |

To settle a write answered so, send it again, once connected again if the
connection has ended: each sets one whole value, as below.

A connection whose peer does not take a line within 30 s (`STALL_LIMIT`) is
closed at once, and its session ends with it. A beat is such a line. A session
whose peer never reads its control connection therefore ends once its unread
beats fill the connection's buffers, however well the peer reads the data
service. A credential, config or mode call running then finishes, its reply sent
to nobody, and the ones queued behind it are not run.

A request whose answer is lost inside the daemon is refused `internal` with the
verdict `relink`, whether or not it carried an `id`, and its connection ends,
its session with it. So is a `set-credentials`, `clear-credentials`,
`configure-provider`, `remove-provider` or `set-mode` whose write ends without
telling the daemon how it went (its task was cut off or failed); a write that
reports its own failure is refused with that failure's code instead. The
credential, config and mode calls queued behind such a call are not run, and
are refused the same way. Such a write that was already answered `timed_out` gets
no second reply: its connection ends, its session with it, and the calls queued
behind it are not run and are refused `internal` with `relink`. If its
connection has closed already, how it ended is only logged. So a request
refused `internal` with `relink` may or may not have been carried out. When a
connection ends, a lookup still in flight is dropped unanswered.

**To settle a change refused so, connect again and send the same request again.**
Each of the five changes above can be repeated safely: it sets one whole value,
over whatever another client has set since, and once it is answered `ok` the
stored value and the running one are the same. Reading the value back does not
settle it. `get-credentials` answers the stored one, and `get-config` and the
`switch` in `ping` and `health` answer the running one; after a write that ended
without a result the two can differ, the change stored and not running.

Two reads are not refused with `relink` when they fail so, since they change
nothing and may simply be asked again. A `snapshot` whose read of the cache
catalog ends without a result, and a `get-credentials` whose read of the store
does, are refused `internal` with the verdict `later`, and the connection goes
on.

**A request with no reply when the daemon closes the connection was not carried
out.** Take the close as the end, and send what was not answered again on
another connection. The daemon may go on reading a connection for a while after
its session has ended, and answers what it takes, but it does not promise to
read anything more. Where it closes with lines of the peer's still unread, the
peer's read may end in a connection reset, not a plain end of the stream (Linux
reports it so); the lines the daemon wrote are read before it either way. In
two cases an unanswered request may have been carried out:

- the peer did not take a line within 30 s;
- the daemon's process ended, at the end of a [shutdown](#shutdown) or
  otherwise.

On **Windows** the control pipe never becomes a session: `hello` is
`unsupported_on_windows`, and so each session call is `bad_request`. Data rides
the [WebSocket surface](#websocket-client-surface-feature-ws) there.

### Operations

On a session (`<t>` is a start within `[session] max_backfill_days`):

```jsonc
{"id":2,"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"trade","scope":"live","seed":false}
  -> {"ok":true,"id":2,"scope":"live","seed":false}
{"id":3,"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"bar1m","scope":"live_backfill","backfill_from":<t>,"persistence":"cached"}
  -> {"ok":true,"id":3,"scope":"live_backfill","backfill_from":<t>}
{"id":1,"op":"subscribe","provider":"alpaca","symbol":"AAPL","kind":"bar1m"}   // from another session
  -> {"ok":true,"id":1,"scope":"live_backfill","backfill_from":<t>,"joined":true}
{"id":4,"op":"unsubscribe","provider":"alpaca","symbol":"AAPL","kind":"trade"}
  -> {"ok":true,"id":4}
{"id":5,"op":"open-query","provider":"alpaca","symbol":"AAPL","kind":"bar1d","from":1704067200000000000,"to":1704672000000000000}
  -> {"ok":true,"id":5,"service":"datamancerd/1729600000123456789-4321/v6/data/2","query":2}
{"id":6,"op":"cancel-query","query":2}
  -> {"ok":true,"id":6}
{"id":8,"op":"watch-health"}
  -> {"ok":true,"id":8,"health":{ /* HealthView; `health` pushes follow on change */ }}
{"id":7,"op":"close"}
  -> {"ok":true,"id":7}
```

With or without a session (shown without, so with no `id`):

```jsonc
{"op":"list-queries"}  -> {"ok":true,"queries":[0,1]}
{"op":"list-clients"}  -> {"ok":true,"clients":["exec-1"]}
{"op":"snapshot"}      -> {"ok":true,"snapshot":{ /* SystemSnapshot */ }}
{"op":"instruments","provider":"alpaca-crypto"}
  -> {"ok":true,"instruments":[{"instrument":{ /* Instrument */ },"live_kinds":["trade"],"history_kinds":[]}]}
{"op":"instruments"}  -> {"ok":true,"instruments":[ /* full catalog across enabled providers */ ]}
{"op":"capabilities","instruments":[{"provider":"alpaca","symbol":"AAPL"},{"provider":"alpaca","symbol":"MSFT"}]}
  -> {"ok":true,"capabilities":[{"instrument":{ /* Instrument */ },"capabilities":{ /* InstrumentCapabilities, optional */ }}]}
{"op":"ping"}          -> {"ok":true,"version":"<crate version>","credential_backend":"keychain",
                           "switch":{"state":"standalone","mode":"paper","from":"default"}}
{"op":"set-credentials","provider":"alpaca-crypto","credentials":{"type":"api_key_pair","key_id":"AK…","secret":"…"}}
  -> {"ok":true}
{"op":"get-credentials","provider":"alpaca-crypto"}
  -> {"ok":true,"credentials":{"type":"api_key_pair","key_id":"AK…","secret":"…"}}
     (with none stored: {"ok":true})
{"op":"clear-credentials","provider":"alpaca-crypto"}
  -> {"ok":true}
{"op":"get-config"}
  -> {"ok":true,"config":{ /* full Config, same schema as the TOML file */ },"restart_required":false}
{"op":"configure-provider","provider":"alpaca","settings":{"account_type":"live"}}
  -> {"ok":true,"applied":"live"}
{"op":"remove-provider","provider":"alpaca"}
  -> {"ok":true,"applied":"live"}
{"op":"shutdown"}
  -> {"ok":true}
{"op":"health"}
  -> {"ok":true,"health":{ /* HealthView, schema_version 5, daemon-stamped */ }}
{"op":"set-mode","mode":"live"}
  -> {"ok":true,"switch":{"state":"standalone","mode":"live","from":"chosen"}}
{"op":"check-credentials","brokerage":"alpaca","mode":"live","credentials":{"type":"api_key_pair","key_id":"AK…","secret":"…"}}
  -> {"ok":true,"check":{"outcome":"accepted"}}
{"op":"provider-status"}
  -> {"ok":true,"switch":{ /* as ping's */ },"brokerages":[{"brokerage":"alpaca","keys":"accepted","key_id":"AK…","entries":[ /* one per entry */ ]}]}
{"op":"provision","mode":"paper","brokerages":{"alpaca":{"credentials":{ /* as above */ },"options":{"data_plan":"basic"}}}}
  -> {"ok":true,"switch":{"state":"hosted","mode":"paper"},"brokerages":[ /* as provider-status */ ]}
```

The credential ops and `configure-provider`/`remove-provider` carry
`provider` as a provider id: one that is not well formed fails the request's
decode and is answered `bad_request`; a well-formed id no provider owns is
`unknown_provider`. The `credentials` of `set-credentials`,
`check-credentials` and `provision` are one of the
[credential shapes](#credential-shapes).

`snapshot` reads the cache catalog, which can wait on the disk; the daemon
answers other requests meanwhile. A `snapshot` asked while another is reading
the catalog gets that read's answer rather than reading again.

`subscribe` opens an unbounded subscription:

- The reply comes once the provider has the pair, which on a provider not yet
  connected includes its connect. If the pair's previous session is still
  tearing down (unsubscribing at the provider, then flushing its tap log),
  the subscribe waits for it, and after 30 s answers `teardown_pending`; it
  can be retried. One with no answer after 35 s is `timed_out`, and the pair is
  not held by it.
- A subscribe is checked before it is opened, and one refused by that check (a
  pair already held, an unknown or disabled provider, a `backfill_from` out of
  range) tells the client's stream nothing. One that passes tells the stream
  the pair's state `pending` without waiting for the provider; if the open
  then fails, the stream is told `ended` and the reply carries the refusal. A
  pair whose earlier subscription ended is opened afresh, and nothing of the
  new one is told before the old one's `ended`.
- While a subscribe waits, for the connect or for that teardown, the session's
  other subscriptions keep streaming and the daemon answers its other requests.
  A session's subscribes are opened concurrently, and none waits on another.
- A session's `subscribe` and `unsubscribe` requests for one pair take effect
  in the order sent: an `unsubscribe` of a pair still being opened answers
  after that open, and one of any other pair does not wait for it.
- The daemon answers no `subscribe` or `unsubscribe` `session_busy`. For those it
  is the library's refusal of a command a session has no room for: 1024 commands
  queued, 1024 subscribes being opened, or 1024 commands waiting behind its
  opens. The 256 requests a connection may have in flight stay under each.
- A `close` sent while a subscribe waits answers at once; the subscribe answers
  `session_closed`, and the session's stream ends with `SessionClosing`
  without waiting for the provider. Until the provider's connect for a
  cancelled open has ended, and what it returned is released, another subscribe
  of that pair waits as it does for a teardown.
- `provider` is a provider id, and only that provider serves the subscription.
  An id no provider owns is `unknown_provider`, here and on `open-query`; an
  id that is not a well-formed provider id is refused as `bad_request`.
- `scope` is `live` (the default) or `live_backfill`.
- `backfill_from` (epoch nanoseconds, inclusive) is required under
  `live_backfill` and refused under `live`; either disagreement is
  `bad_request`.
- `seed` (default `true`, as is `null`) applies under `live`: `true`
  delivers the provider's latest value as the first data event, if the provider
  has one and no live print arrives first, and `false` delivers no data event
  before the first live print. With no `scope`, `seed` is under `live`. Under
  `live_backfill`, which never seeds, a non-null `seed` is `bad_request` and
  `null` reads as absent.
- A `backfill_from` at or past the live edge is `backfill_not_in_past`, on a
  subscribe that would create the session.
- A `backfill_from` more than `[session] max_backfill_days` old is
  `backfill_too_old`, whether the subscribe would create or join. A
  `[[startup_session]]` is the operator's and has no such limit; longer history
  comes from `open-query`.
- At most `[server] max_concurrent_backfills` created backfills fetch history
  at once; one past it waits for its turn, with its live arrivals in the resume
  buffer, where an overflow is a `gap`.
- With a tap log, live arrivals during a backfill reach it at the seam. An
  arrival the seam ring evicts, or one still buffered when the session closes
  before the seam, is not logged and leaves no mark in the log.
- The reply's `scope`, `seed` and `backfill_from` are the scope of the pair's
  shared session, fixed by the subscriber that created it. An absent `scope`
  means `live`, and under `live` an absent `seed` means `true`, so a reply
  carries `seed` only as `false`. An `always_on` startup session under `live`
  creates its pair's session, seeded unless it sets `seed = false`, when it
  was not skipped (see Lifecycle anchors). For a skipped one, or any other
  startup session, the first client to subscribe decides.
- `"joined":true` marks a subscriber that joined an open session; the creator's
  reply omits it. A joiner's stream begins where it joined, with no `Gap` for
  what it missed. `seed: false` means no seed in this stream, for a creator
  and a joiner alike.
- `"seed_pending":true` on a joiner's reply means the session's latest-value
  seed had not settled at the join: a seeded joiner's first data event is the
  seed, unless it resolves empty or a live print comes first. A `seed: false`
  joiner starts after the seed's slot; like every joiner it is first told
  `pending`, then the state the pair's session is in, and when the seed settles
  it is sent the state again if it changed meanwhile (a state, like every
  control, carries no `seq`).
- `"backfill_in_flight":true` on a joiner's reply means a backfill was running
  at the join: its stream carries what is left of it, then the buffered live
  arrivals, then the live tail. A joiner that needs the whole history uses
  `open-query`, and with the flag set must expect the overlap.

An unknown key in a request is `bad_request`, and so is a key given twice in one
object of it.

How a backfill seams into the live tail is in the
[library README](../datamancer/README.md#subscriptions).

`open-query` opens a **bounded historical query** over
`from..to` (inclusive `from`, `to >= from` or `bad_request`) on the
connection's session — **ungated**, like `snapshot`, and it needs no
subscription: the daemon runs its own query (`Datamancer::query`), allocates its
own short-lived data service
(`{service_prefix}/{boot_id}/v{WIRE_VERSION}/data/{id}`, the same id space
and name shape as the sessions' own services, advertised verbatim in
the reply's `service`), and pumps the query's stream into it once the reply is
written and a subscriber has attached. A query nobody attaches to within a few
seconds of its reply being written is reaped without publishing anything,
holding its `max_queries` slot from its opening until then.
A query that delivers its whole range ends with a terminal `SessionClosing`
control on its data stream; an empty range (`from == to`) is that control alone,
and asks nothing of the provider. A query whose fetch fails or panics ends with
no `SessionClosing` after the events it had; so does one whose provider is
disabled when an uncached stretch comes due, or refuses the fetch as disabled,
one that cannot read its cache, and one that is interrupted. Once a query
has ended so, the session is told the refusal on its control connection, by a
`query-end` [push](#sessions), and the `datamancer-client` library yields it as
the query stream's last item, `ClientError::Refused`. The daemon log has the error too, and
a failed fetch's is also on the provider's history surface and in its `notices`
in the health view. For a query cut short for any other cause the push says
`{"ok":true}`, and the library reports `ClientError::QueryDropped`.
Delivered or not, the daemon reaps the entry (and the service) on its own — no
`cancel-query` needed.
`cancel-query` stops an in-flight query's fetch and frees its `max_queries` slot
at once, and ends its data stream and frees its service as soon as its pump has
stopped, even while its subscriber has stopped reading. The session is then told
the query's end by a `query-end`: `{"ok":true}`, or the refusal if the query had
already ended on an error when the cancel came. An error that arises while the
query still waits for its subscriber, or to publish an earlier event, has not
ended it. A cancel reaches only the session's own
queries: a stale, finished or unknown id, or another session's, answers
`unknown_query`. Two things implicitly cancel a query:
**dropping the `datamancer-client` `QueryStream`** (its `Drop` sends
`cancel-query` — a client-library courtesy, not something the daemon detects:
every publish needs a subscriber to take it, so a raw consumer that just
drops its subscriber ends the query at the next event, which nobody takes.
A query whose subscriber stops reading, a killed process included, ends once
one event has waited 30 s (`STALL_LIMIT`) to be taken, freeing its service and `max_queries`
slot; its stream then ends with no `SessionClosing`, so a reader that comes
back reads it as cut short) and
**the end of its session**, however it comes: its `close`, its connection's
EOF, or the daemon ending it. `list-queries` returns every currently in-flight query
id, daemon-wide (not scoped to the caller's connection) — the `list-clients`
analogue. Concurrency is capped by `[iceoryx2] max_queries`
(default 2); an `open-query` past the cap answers `service_cap_exceeded`.
Queries are **unavailable over [WebSocket](#websocket-client-surface-feature-ws)**
(feature `ws`): the daemon refuses `open-query` and `cancel-query` there with
`unsupported_transport`. `WsClient::query` / `cancel_query` fail locally with the
same code and send nothing. On **Windows**, where the daemon has no iceoryx2
node, the local control surface refuses `open-query`/`cancel-query` as
`bad_request`, since no connection to it is a session; `list-queries` instead
answers with an empty list, since there can never be an in-flight query to
report.

`instruments` enumerates the discoverable catalog and, per entry, the
`EventKind`s that instrument supports; `provider` is optional and restricts
the catalog to one provider (a full equities catalog is ~10k rows — prefer
the filter when you know the provider). Without the filter, the catalog
covers **enabled** providers only: a disabled provider (no `[provider.*]`
section, or removed with `remove-provider`) is absent rather than failing the
op. Because it awaits a live provider
REST call, it is dispatched off the single-actor control loop so it cannot
stall other connections, nor, on a session, that session's other requests.

Beside the rows, the reply may carry `notes`: each asked provider's short
disclosures, such as a feed that covers only part of the market, stated once
per provider rather than on every row. A consumer finds a row's note by the
row's provider, a kind and a surface: a note with no `asset_class` applies to
every row of its provider, and one with an `asset_class` applies to rows whose
`asset_class` (catalog metadata, present when the provider knows it) is that
class. The form is
`"notes":[{"provider":"alpaca","notes":[{"kind":"trade","surface":"live","text":"..."}]}]`.
`kind` uses the same text as `live_kinds` (a daily bar is `"bar1d"`); the
history surface is `"history"`. A note may describe
a kind a row does not list, and then explains why it is absent. A provider with
nothing to disclose has no table, and the key is absent when none has one.

`capabilities` looks up on-demand, per-instrument order/fractional
capabilities (`InstrumentCapabilities`: things like fractionable, min order
size, supported order types/time-in-force) for the instruments it names.
`instruments` is a list of instruments, each nested as
`{"provider":"alpaca","symbol":"AAPL"}` (the shape events, snapshots and the
catalog carry; `subscribe`, `unsubscribe` and `open-query` instead flatten
the instrument's `provider` and `symbol` keys into the request, as a
`[[startup_session]]` table does), and each is asked of its own provider,
so one request may mix providers; the reply has one entry per instrument, in
request order. A malformed symbol (empty, longer than 128 bytes, a control
character, or outer whitespace) or a key an instrument does not declare fails
the request's decode and is answered `bad_request`; an instrument whose
provider is unknown or disabled fails the whole request with
`unknown_provider` or `provider_disabled`, and a disabled provider is never
asked. Every instrument's provider is resolved and checked before any is
asked, so an unknown provider anywhere in a mixed request wins, then a
disabled one anywhere; otherwise the first instrument, in request order,
whose lookup fails names the error. That reply carries the code of the
provider's error (such as `provider`, `provider_refused` or `unauthenticated`)
and a message that names the instrument by its key, then gives the provider's
error:
`lookup of alpaca:AAPL failed: provider alpaca: …`. Like `instruments`, it
is an **ungated** read op and, because it awaits a live provider REST call, is
dispatched off the single-actor control loop as `instruments` is. The reply is a list of `InstrumentEntry`
(instrument + optional capabilities) — an absent/`None` field anywhere in a
capabilities block means **unknown**, never "unsupported" or "false"; a
provider that doesn't populate a field simply omits it rather than asserting
`false`. Each entry carries the instrument exactly as asked; the provider
supplies only metadata, so its reply cannot rename the instrument. A provider
that resolves the symbol adds the instrument's `asset_class` (Alpaca returns
`crypto` for a crypto pair, `equity` for an equity); for a provider with no
reference-data surface the entry has no `asset_class`. Alpaca resolves only
its own listed spelling of a symbol (`AAPL`, `BTC/USD`): a symbol it does not
list, an asset id, or `BTCUSD` for `BTC/USD`, is not found and comes back as
asked, with no `asset_class`.

`ping` needs no session on the control socket, and reports the daemon's crate
version plus the active credential-store backend; the app facade uses it for
spawn-readiness and version-skew detection.

`health` returns the app-facing `HealthView` (the versioned, per-pair-only
reduction of `SystemSnapshot` — see `datamancer-core`'s `health.rs`), reduced
and stamped **daemon-side**: `daemon.version`, `daemon.credential_backend`
and `daemon.switch` are filled from the daemon's own crate version, active
credential backend and live/paper switch, not the client's. It is **ungated**
(like `snapshot`), and a WebSocket session may ask for it too.
`AdminHandle::health()` sends this op rather than reducing `snapshot` itself, so the `HealthView.schema_version` field is the daemon's,
not a client-side guess.

Each provider entry also carries `surfaces`: `history` and `live`, each the
outcome of the newest concluded attempt on it, tagged by `state`:

| `state` | Fields | Meaning |
|---|---|---|
| `unknown` | none | No attempt has concluded. A state this build does not know reads the same. |
| `ok` | `at` | The last attempt succeeded, at that wall-clock time. |
| `failing` | `at`, `error` | The last attempt ended in `error`; the next success clears it. |

`history` is recorded where the daemon joins every `fetch_history` call (queries
and backfills alike); a fetch refused because the provider is disabled is not an
attempt and leaves it untouched. `live` follows the open outcomes (an accepted
subscribe, a refused one, a failed start), the subscribes the provider later
acknowledges or refuses, and the provider's connects and disconnects; while any
of the provider's pairs stays refused, it reads `failing`. Every disconnect but a deliberate disable moves it, so a provider's
own hot-apply drop (a credential rotation, a settings change) reads `failing`
until its reconnect lands, as the provider `state` reads `disconnected` for the
same moment. The disable itself is not an attempt and leaves it untouched, and a
provider's error frame moves no surface. Nothing is inferred from silence: an
unused surface is `unknown`, never `ok`. `history` moves when a fetch concludes,
so during a long paced fetch it shows the last concluded attempt.

Surfaces are per provider, not per symbol, and report the newest attempt by any
session: a symbol that keeps failing alternates `failing` and `ok` as other
symbols succeed. Attempts are ordered by wall clock, so a backward clock step
hides outcomes until one is stamped past the held one, and a creator's `ok` is
stamped when its subscribe returns, so a disconnect in the instant between the
provider's ack and that stamp can be ordered before it. A view from a daemon
that predates the field reads both `unknown`.

Each provider entry carries its errors too, never on a subscription's
stream: `detail`, the provider's last error until a newer success on the
surface it came from clears it, and `notices`, its recent errors, oldest
first, each `{"at", "text"}` (wall-clock `at`, free `text`). It keeps the
newest 16, in time order whatever order the provider's sessions record them
in. An error with a kept notice's text folds into it at the newer `at` and
takes that time's place, so one venue error that reached every subscription
is one notice.

```jsonc
"providers": [{
  "provider": "alpaca", "state": "connected",
  "detail": "HTTP 401 from the history endpoint",
  "surfaces": {
    "history": {"state": "failing", "at": 1762380000000000000, "error": "HTTP 401 from the history endpoint"},
    "live":    {"state": "ok",      "at": 1762379990000000000}
  },
  "notices": [
    {"at": 1762380000000000100, "text": "HTTP 401 from the history endpoint"}
  ]
}]
```

### The `health` push

`watch-health` watches the daemon's health on a session. It needs `hello` first
and an `id`, and its reply carries the view as `health` answers it. From when
that reply is written, the daemon sends the session
`{"push":"health","view":{ /* HealthView */ }}`, the whole daemon-stamped view,
when one of its `providers` or `daemon.switch` has changed from what the session
was last given. It is refused `bad_request` without a session or an `id`,
`session_busy` (verdict `later`) before the daemon has begun to write the reply
to the session's last one, `session_closed` once the session is closing, and
`shutting_down` in a shutdown.

- **When.** The daemon compares once every `[diagnostics] publish_interval_ms`
  (default 1000 ms), so a session is sent at most one push per interval, and a
  change undone within one is not sent. A clock tick alone sends nothing:
  `daemon.captured_at` and `streams`, whose liveness, latency and age move with
  the clock, are not compared. Nor are the times (`at`) in a provider's
  `surfaces` and `notices`, so a history fetch that succeeds again sends nothing.
  A pushed view carries the times as they are when it is sent, so between two
  pushes the `at` of a surface or a notice may be behind, and so may `streams`:
  a stream that goes stale or quiet while its provider is unchanged is not
  pushed. The `health` op always gives the current view.
- **Order.** Once the daemon has taken a `watch-health`, it starts no `health`
  push before that reply is written. Asking again once the peer has that reply
  is answered the same way: a push already being written goes out ahead of the
  new reply, and a view whose push has not started is dropped. None is sent once
  a shutdown has started, nor behind the reply to `close`. No op stops the
  pushes; they end with the session.
- **A slow reader** is owed only the newest view. The connection holds one view,
  apart from its line queue, and writes it between queued lines.
- **Size.** A view is one line, with no length limit. A view of many streams is
  a long line.

On Windows the local control surface has no sessions, so `watch-health` is
`bad_request` there. A [WebSocket](#websocket-client-surface-feature-ws) session
watches health as any other does, on Windows too.

### Recovering from a crashed predecessor (iceoryx2)

A `datamancerd` killed while removing one of its iceoryx2 services (the
normal teardown after a client or query closes) leaves that service marked
for destruction with no live owner. iceoryx2 0.10's dead-node cleanup, which
runs when a node is created and when a service is opened, only visits
services a dead node still references, so such a service is never cleaned up
and every later open of its name fails `IsMarkedForDestruction` once the
creation timeout passes. (`SystemInFlux` is a different, transient condition:
open and create alternating because another participant is creating or
removing the same name at that moment, typically a restart's own dead-node
cleanup racing its first create. It clears on its own and is not treated as
stale.)

- **Per-client services never hit this.** Their names carry the daemon
  process's boot id, so a restart re-creates none of its predecessor's names
  and a stale one is simply left behind (one static service file plus its
  dynamic storage under iceoryx2's root, bounded by the number of crashes).
- **The host-global `datamancer/diagnostics` name can.** Clients find it by
  fixed name, so it cannot be boot-scoped. If it is marked for destruction,
  the daemon refuses to boot with
  `iceoryx2 service … is marked for destruction: a predecessor is removing it
  or crashed while doing so`, naming the service and this recovery. A
  predecessor still removing it is done within moments, so try the start
  again first; if it fails again, the predecessor crashed. iceoryx2 0.10 ships
  no supported way for the daemon to remove such a service on its own, so the
  recovery is manual: stop every iceoryx2 process on the host for this user
  (`datamancerd` and its consumers), remove iceoryx2's root directory
  (`/tmp/iceoryx2` by default; `global.root_path` in the iceoryx2 config) and
  the `iox2_*` entries in `/dev/shm`, then start `datamancerd` again. Never
  remove them while any participant is running: that destroys live
  participants' data.

`get-config`/`configure-provider`/`remove-provider`/`shutdown` are the
config-service ops (spec cycle 3); see the dedicated section below for
gating, classification, and semantics.

Errors reply `{"ok":false,"code":"…","verdict":"…","message":"…"}`. The
**verdict** says what the refusal calls for, and is what a client acts on:
`already_so` (the state asked for already holds: a `subscribe` of a pair the
client holds as asked, which also carries what the held subscription opened; an
`unsubscribe` of a pair not held; a `cancel-query` of an id not in flight),
`relink` (the session is finished; connect again: `session_closed`,
`shutting_down`, `events_already_taken`, and `internal` for a request whose
answer, or whose write's result, was lost, since its connection ends; the two
reads excepted are under [Sessions](#sessions)), `later` (the same request may
succeed later: `pair_closed`, `teardown_pending`, `session_busy`,
`service_cap_exceeded`, `provider`, `storage`, any other `internal`,
`credential_backend_unavailable`, `duplicate_client`, `timed_out`) or `refused`
(the same request will be refused again by the daemon as it is now: every other
code).
The **stable codes** say why
(`unsupported_event_kind`, `persistence_required`, `backfill_not_in_past`,
`backfill_too_old`, `duplicate_subscription`, `subscription_differs` (the
client holds the pair with another scope or persistence), `pair_closed` (the
pair's shared session tore down under the subscribe), `teardown_pending` (the
pair's previous session was still tearing down), `not_subscribed`,
`unauthenticated` (the provider has no usable credentials), `provider_refused`
(the provider refused for good, such as a symbol it does not list),
`unknown_provider`, `provider_disabled` (from `subscribe`, creating or joining,
`open-query` under a policy that does not read the
cache, `instruments` filtered to that provider, `capabilities`, and the
`query-end` of a query whose provider was disabled when an uncached stretch came
due),
`provider` (a provider or I/O fault), `storage`, `config`, `internal`,
`duplicate_client` (a live session has the name), `timed_out` (no answer within
`answer_within_ms`; see [Sessions](#sessions)), `service_cap_exceeded`
(`max_clients` on `hello`, `max_queries` on `open-query`), `session_busy` (a
`watch-health` sent before the reply to the session's last one is begun),
`session_closed`, `events_already_taken`, `bad_request`,
`shutting_down`, `credential_backend_unavailable`,
`permission_denied`, `integrity_rejected` (a Windows client not at Medium
integrity), `unknown_config_field`, `key_unsendable`
(`set-credentials` or `provision` was given a key no check would send),
`not_hosted` (`provision` on a daemon started without `--hosted`),
`mode_mismatch` (`provision` named another mode than the daemon runs in),
`hosted` (the op is the launcher's to do on a hosted daemon; see
[Provisioning a hosted daemon](#provisioning-a-hosted-daemon)), `config_changed` (a web UI
config save not made from the config as it now stands: it names no current
revision, or keeps a secret the file no longer holds; see the web UI's
`PUT /api/config`), `unknown_query` (`cancel-query`
named an id that is not one of the session's in flight),
`unsupported_on_windows` (`hello` on a Windows daemon's control pipe, which has
no iceoryx2 node to carry its events), `unsupported_transport` (`open-query` or
`cancel-query` over WebSocket)). These are an operator
contract and are regression-guarded. (`restart_required` is not an error code
— it is the boolean `get-config`/`get`/`PUT /api/config` field and the string
value a mutating config op's `applied` field carries when the config takes a
restart to fully apply: a cold-classified field differs from the boot config,
or an `always_on` startup session skipped at boot has its provider enabled and
stays unopened.)

## Live/paper switch

The whole daemon runs in one mode, `paper` or `live`, reported as `switch` on
`ping`, in `health` (`daemon.switch`) and on every health push. `switch` is
tagged by `state`:

| `state` | Fields | Meaning |
|---|---|---|
| `standalone` | `mode`, `from` | The daemon's owner sets the mode. `from` is `chosen` (the owner chose it), `default` (nothing chosen yet: paper) or `unreadable` (a stored choice could not be read: paper until the owner chooses again). |
| `hosted_waiting` | — | Started with `--hosted`, and no `provision` has been taken yet: no mode, and no keyed provider runs. |
| `hosted` | `mode` | Started with `--hosted`; the first `provision` set the mode, which holds until the daemon exits. |

`mode` is the mode's wire name; read it as a string, since a later daemon may
add a mode. A `state` or `from` name a reader does not know reads as
unknown rather than failing the reply; `switch` is absent only from a daemon that
predates it.

`set-mode` (`{"op":"set-mode","mode":"live"}`) sets the mode. It is
**UDS-only** and **gated** like the credential ops (`permission_denied` for
another uid). The daemon first writes the choice to `mode.toml` in its data
directory (`~/Library/Application Support/datamancer/mode.toml` on macOS,
`$XDG_DATA_HOME/datamancer/mode.toml` on Linux), atomically, then applies it,
and answers the switch as it now stands. A mode file that cannot be written
answers `config` and changes nothing. `DATAMANCER_MODE_FILE`, when set and not
empty, names the file instead. The daemon reads the file once at start: no
file means paper (`from: default`); a file it cannot read, or anything at the
path that is not a regular file of at most 4 KiB (a link whose target has
gone included), means paper
(`from: unreadable`) and one warning naming the path. `set-mode` moves no
config revision: the mode is not part of the config. There is no HTTP
equivalent.

No provider acts on the mode yet: today's data providers are the same in
both modes. A provider whose data or account differs by mode will follow the
switch.

## Key checks and provider status

Both ops are **UDS-only** and **gated** like the credential ops
(`permission_denied` for another uid): one takes keys and the other names
the public ids of keys. Both name a **brokerage**, what a key belongs to, in
a field called `brokerage`, apart from the other ops' `provider`, a
datamancer entry. One Alpaca key pair serves both Alpaca entries, so today
there is one brokerage, `alpaca`, whose entries are `alpaca` and
`alpaca-crypto`. A brokerage the daemon does not have, an entry id such as
`alpaca-crypto` included, is `unknown_provider`.

`check-credentials` checks a key against its brokerage for `mode`
(`paper` or `live`), whatever mode the daemon runs in. Nothing is stored or
applied and the running providers are not touched: for Alpaca it is one
read-only request to the trading host for `mode`, never a stream connect,
since Alpaca takes one market-data socket per key.

```text
{"op":"check-credentials","brokerage":"alpaca","mode":"live","credentials":{"type":"api_key_pair","key_id":"AK…","secret":"…"}}
  -> {"ok":true,"check":{"outcome":"rejected","code":"key_rejected","reason":"…the provider's words…"}}
{"op":"check-credentials","brokerage":"alpaca","mode":"paper"}
  -> {"ok":true,"check":{"outcome":"accepted","key_id":"AK…","held_by":["alpaca"]}}
{"op":"check-credentials","brokerage":"alpaca","mode":"paper"}
  -> {"ok":true,"check":{"outcome":"nothing_held","code":"nothing_held"}}
```

- `credentials` is optional (absent or `null`). Without it the daemon checks
  the key its brokerage's entries hold, the key the first entry holding one
  was last given; the reply's `key_id` names that key (never its secret)
  and is absent for a single `api_key`, and `held_by` names the entries
  holding that very key, since the brokerage's entries can hold different
  keys, even under one id. `held_by` is `[]` when that key was replaced or
  cleared while the check ran. A check of a given key carries neither field.
- Credentials of a shape the brokerage does not take (an `api_key` or a
  `gateway` for Alpaca) are `bad_request`, naming the shape it takes
  (`alpaca takes an api_key_pair`). A decode failure names the field, never
  its value.
- **The check ends within 10 seconds.** A provider that has not answered
  by then gives the outcome `unreachable` with code `deadline`. A refusal
  body longer than 64 KiB is neither cleaned nor shown (its `reason` says it
  was too long), so the work done after the answer stays small. The check
  runs on the connection, whose later credential, config and mode calls wait
  for it. Without a session, so does every later request on it. Other
  connections are not held.

| `outcome` | `code` | When |
|---|---|---|
| `accepted` | — | The provider accepted the key for `mode`. |
| `rejected` | `key_rejected` | The provider refused it (HTTP 401 or 403). `reason` carries the provider's words (for an `api_key`, which is all secret, a refusal body over 64 KiB, or one that could not be cleaned, only a sentence saying so): at most 200 characters (`Reason::MAX_CHARS` in the client vocabulary), control and default-ignorable characters removed, and the key's secret replaced by `********` (for a secret holding a `*`, eight of a character it does not hold, `•` when it can) wherever it was quoted: as it stands, in the reply read with its JSON escapes decoded, or split by a control or default-ignorable character. |
| `rejected` | `key_unsendable` | The key was never sent: it holds a character no brokerage's key holds (anything but visible ASCII, a space or a tab: a pasted line break, a non-ASCII letter), or its id or secret (for an `api_key`, the key) is blank (only spaces and tabs), starts or ends with a space or tab, or is longer than 1024 bytes. `reason` says which, and names no part of the key. Pasting the key again may fix it, where a refused key needs a new one. |
| `unreachable` | `provider_unreachable` | A network or TLS failure, a 429, a 5xx or another status. |
| `unreachable` | `deadline` | No answer within 10 seconds. |
| `nothing_held` | `nothing_held` | No key given, and the brokerage's entries hold none. |

An outcome a reader does not know reads as unknown rather than failing the
reply. Codes are stable; `reason` is free text.

`provider-status` answers one row per brokerage, with one sub-row per entry,
so no entry's state is merged into another's.

```text
{"op":"provider-status"}
  -> {"ok":true,"switch":{"state":"standalone","mode":"paper","from":"chosen"},
      "brokerages":[{"brokerage":"alpaca","keys":"accepted","key_id":"AK…","entries":[
       {"entry":"alpaca","held":{"key_id":"AK…","environment":"paper"},"state":"connected","detail":null,"judged":true},
       {"entry":"alpaca-crypto","held":null,"state":"unauthenticated","detail":"waiting for credentials"}]}]}
```

- `switch` is the daemon's switch, as `ping` gives it, so one poll reads the
  mode and every state.
- `held` is the key the entry was last given, which is the key it uses, or
  `null` when it holds none. It is read from the running daemon, never from
  the credential store, and a key appears here once `set-credentials`
  answers. `key_id` is the key's public name, absent for a single
  `api_key`, which has none. `environment` is its entry's `account_type`,
  absent for an entry with no config section and for one whose key serves
  both modes; on a hosted daemon it is the provisioned mode, for an entry
  that has one. It is the key's, named apart from the daemon's own switch
  `mode`. A held key with neither field is `{}`, not `null`.
- `state` and `detail` are the entry's, as `health` reports them; an entry
  that is not running reads `disabled`.
- `keys` says whether the brokerage's key was accepted, judged on the key
  the first entry holding one holds; the row's `key_id` names that key, and
  is absent when no entry holds one or the key is a single `api_key`. Each
  sub-row holding that very key says `"judged":true`; pair sub-rows with the
  row by it, never by `key_id`, which two entries can share with different
  secrets. An entry holding another key is judged by nothing on the row; its
  own `held` describes the key it holds, with no `key_id` for a single
  `api_key`.

| `keys` | When |
|---|---|
| `none` | No entry holds a key. |
| `accepted` | An entry holding the key is connected; or, with none connected, the last `check-credentials` of that same key in the environment of the first entry holding it whose section names one (any mode when none does) was accepted and came after any refusal of it by a holding entry's stream since the key was last given or connected. |
| `rejected` | With none connected, a holding entry's stream refused that same key since it was last given or connected and no check of it came later; or that check was refused by the provider (`key_rejected`). A check that never sent the key (`key_unsendable`), or did not reach the provider, leaves `keys` as it was. |
| `unchecked` | Nothing has shown yet whether the key is taken. |

A connected stream wins over a check, and so does a refusal after the
check, since a key can be revoked after it was checked. A check counts from
when it was sent, not when its answer came back: a refusal while a check is
answered is newer than it, of two checks of one key in one mode the
later-sent one stands, whichever is answered last, and with no environment
the later-sent check in either mode is the last check. Each entry's stream
records when it last refused each key (the latest 16 keys) at every
refusal, a refused connect it will retry included, and drops a key's
refusal once `set-credentials` gives that key again or the stream connects
with it, so with no entry connected such a key is judged by its checks
alone until it is refused again. A refusal counts only against
the key it refused, and a later refusal of, or connect with, another key
erases none: one of a key held before, or a failure that is no
refusal (a network fault, a connection limit met while streaming), says
nothing of the key held now. A connection limit met as the stream first
connects reads as a refusal: Alpaca's client reports it there the same as
a refused key, so the two cannot yet be told apart. A check that could
not reach the provider, or found nothing held, leaves `keys` as it was. The
daemon keeps only each brokerage's last accepted or rejected check of each
key in each mode, for every key its entries hold and for the last of the
others up to 16 in all (a key tried before it is set never pushes out a held
key's), and each entry's
last refusal, in memory: a restart forgets them. A check answered after a
later-sent one was pushed out is not kept unless the book still holds its
key and mode, so that key reads as before (`unchecked` if nothing else
judged it) until it is checked again.

## Provisioning a hosted daemon

`provision` gives a daemon started with `--hosted` its mode, its keys and
their options, as one whole. It is **UDS-only** and **gated** like the
credential ops.

```text
{"op":"provision","mode":"paper","brokerages":{
   "alpaca":{"credentials":{"type":"api_key_pair","key_id":"AK…","secret":"…"},
             "options":{"data_plan":"basic"}}}}
  -> {"ok":true,"switch":{"state":"hosted","mode":"paper"},
      "brokerages":[ /* the rows provider-status gives */ ]}
```

| Field | Required | Meaning |
|---|---|---|
| `mode` | yes | `paper` or `live`. The first `provision` sets it; each later one must repeat it. |
| `brokerages` | yes | An object keyed by brokerage id. Those listed are the ones enabled; one not listed is disabled and its key dropped. `{}` is valid and sets only the mode. |
| `brokerages.*.credentials` | yes | The key, in the one [shape](#credential-shapes) its brokerage takes. One Alpaca pair feeds both `alpaca` and `alpaca-crypto`, on the account `mode` names. |
| `brokerages.*.options` | no | An object; an absent option takes its default. |

Options of `alpaca`:

| Option | Values | Meaning |
|---|---|---|
| `data_plan` | `basic` (default), `algo_trader_plus` | The account's market-data plan. `basic` requests IEX only and never SIP, history included. `algo_trader_plus` requests stock **history** from SIP. The live stock stream is IEX on either plan. |

- **Whole or not at all.** The request is checked in full before any of it
  applies, and a refused one changes nothing.
- **The same mode again replaces** every key and option in place, with no
  restart and no resubscribe. A brokerage given the key and options it already
  has keeps its stream, unless the provider refused that key: then the key is
  tried again. So a launcher may repeat a `provision` whenever it is unsure
  one arrived.
- **Another mode is refused** (`mode_mismatch`): restart the daemon to change
  mode.
- **`ok` means applied, not connected.** The reply's rows are a first look;
  poll `provider-status`. An entry opens its stream only once something
  subscribes to it, so with no subscriber it stays `idle` however good its key
  is, and a bad key reads `unchecked`: judge a key by `keys`, and take `idle`
  as healthy. To know whether a key is
  good before sending it, use `check-credentials`, which works while
  `hosted_waiting` and for either mode.
- **A consumer may start first.** Until its brokerage is provisioned a
  provider is disabled, so a subscribe to it is `provider_disabled` (verdict
  `refused`) and nothing retries it: the consumer watches health
  (`watch-health`) and subscribes once the provider is no longer `disabled`.
- **No secret comes back.** The reply names a key by its public id alone,
  and one with no public id not at all; no log line, error or refusal
  message quotes a secret.

| Refusal `code` | Verdict | When |
|---|---|---|
| `permission_denied` | `refused` | The peer is not the daemon's user. |
| `not_hosted` | `refused` | The daemon was started without `--hosted`. |
| `mode_mismatch` | `refused` | The daemon already runs in the other mode. |
| `unknown_provider` | `refused` | A brokerage the daemon does not have (an entry id such as `alpaca-crypto` included). |
| `unknown_config_field` | `refused` | An option the brokerage does not have. |
| `key_unsendable` | `refused` | A key `check-credentials` would answer `key_unsendable` for. |
| `bad_request` | `refused` | Anything else malformed: a missing or unknown field, an option's value not listed above, a key given twice, credentials of a shape the brokerage does not take. (Inside `credentials` a field the daemon does not know is skipped, as everywhere keys are read.) |

`internal` with the verdict `relink`, and `timed_out`, mean the same as for any
op; sending the same `provision` again is safe after either.

On a hosted daemon the launcher is the only source of mode and keys, so
`set-mode`, `set-credentials`, `get-credentials`, `clear-credentials`,
`configure-provider` and `remove-provider` are refused with `hosted` (verdict
`refused`), and so is a web UI config save that changes a provider section (`409`). `get-config`
shows the providers as provisioned, never their keys; the config file keeps its
own sections.

## Credentials

This section describes a standalone daemon; a [hosted](#hosted-start---hosted)
one opens no store.

The daemon is the **one holder** of provider credentials: a single
daemon-owned credential store, provisioned and read over the control socket.
Nothing credential-shaped lives in the config file, and the daemon reads no
keys from its environment.

To provision a running daemon by hand, the
[`provision_credentials`](../datamancer-client/examples/provision_credentials.rs)
example reads the key id and then the secret as two lines of standard input,
checks them for the given mode with `check-credentials` (one read-only
provider request), stores an accepted pair with `set-credentials`, and prints
`stored <provider> (<mode>)`, or the daemon's error code or why the pair was
not stored (`bash` or `zsh`; `read -s` keeps the secret off the screen):

```bash
read -r KEY_ID && read -rs SECRET && printf '%s\n%s\n' "$KEY_ID" "$SECRET" |
  cargo run -p datamancer-client --features app --example provision_credentials -- alpaca paper
```

It connects to the default control socket, or the one given by
`--socket <path>`, and starts no daemon. The example stores key pairs only.
The store holds one credential per provider, and the provider's
`account_type` selects the endpoints.

- **Cleared from memory.** A line on the control connection can carry a
  secret. The daemon clears each request line it reads and each reply line it
  writes from its own buffers, and clears what it reads from its credential
  store. It does not clear the JSON decoder's scratch buffer, which holds a
  copy of a string written with escapes, the payload it encodes to save to the
  store, or the buffers of the operating system and of the libraries below.
- **Store + backend selection.** The store opens at bootstrap: the OS
  keychain where it initializes, else a permissions-locked (`0600`) file at
  `<data dir>/credentials.json`. The choice is never silent — `ping` reports
  the active backend as `credential_backend` (`"keychain"`,
  `"secret-service"`, `"credential-manager"`, `"file"`). Setting the `DATAMANCER_CREDENTIALS_FILE`
  env var forces the file backend at that path — a testing/ops escape hatch
  (see `datamancer-credentials/README.md`), not a supported config surface.
  A key the daemon cannot read there, such as one of a shape a newer daemon
  stored, leaves every other provider's key usable, and `set-credentials` or
  `clear-credentials` for its provider replaces or removes it.
- **Local-control-only, same-user gated.** The three credential ops are
  answered **only** on the local control surface (UDS/named pipe); a WebSocket
  peer is refused each of them `permission_denied`. Same-user enforcement
  is platform-native: on Unix each credential op checks the connection's
  kernel-reported peer uid (`SO_PEERCRED`/`getpeereid`) against the daemon's own
  effective uid, and a mismatch — or an unreadable peer — gets
  `permission_denied`; on Windows the pipe's owner-only DACL already restricts
  connect to the daemon's user, so the op runs already-authorized (see
  [Control transport](#control-transport-platform)). Other control ops are
  unaffected by the gate.
- **Hot-apply.** `set-credentials` persists to the store, then applies live:
  the running provider reconnects its stream with the new credentials and
  rebuilds its REST clients on next use. No restart, no resubscribe — the
  session and its `seq` stream carry across the rotation (consumers see the
  usual in-band reconnect controls).
- **A key no check would send is never stored.** `set-credentials` refuses
  with `key_unsendable` (verdict `refused`), storing and applying nothing, a
  key that `check-credentials` would answer `key_unsendable` for (the rule is
  in that op's outcome table, under Key checks and provider status). The message says which part of the rule
  it breaks, and names no part of the key. A key that breaks the rule and
  is in the store at start anyway (saved before this refusal existed) is left
  out with a warning naming why: that provider starts unprovisioned, as with
  no credentials at start.
- **A rejected key parks the provider.** Each provider holds one upstream
  stream connection that all its live sessions share. When the provider
  rejects the stored keys as the stream connects, without saying whether
  the keys are wrong or another connection holds them, the stream retries
  the connect after a backoff a few times first, since a key another
  connection still holds is refused that way until that one closes (a
  `set-credentials` during such a backoff is tried at once); then, or at
  once for a clear rejection or a rejection on a stream already up, it
  stops retrying until
  `set-credentials` delivers new ones or `configure-provider` changes its
  settings. From the first refusal, retries included, a subscribe that
  opens a new pair answers `unauthenticated`, health `state` reads
  `unauthenticated` (while a session is open it reads that session's stream
  state instead, until the stream hears the next one) and
  `provider-status` `keys` reads `rejected`, until a
  connect with that key succeeds or the key is given again. The exact rules,
  including the cases that do not park, are in the `datamancer` crate's
  `providers::alpaca` docs ("Rejected credentials").
- **Clear withdraws the key.** `clear-credentials` empties the store, then
  withdraws the credentials from the running provider: a live stream ends
  with a disconnect whose cause is unauthenticated ("credentials cleared"),
  and the provider parks until `set-credentials` delivers new ones. A
  provider with no stream up gives no such disconnect: one waiting out a
  reconnect backoff parks as "credentials missing" when the wait ends, and
  one already parked on a rejected key stays parked. A `set-credentials`
  that arrives before the provider has seen the clear shows as one rotation
  ("credentials rotated"). The withdrawal is
  asynchronous: the reply does not wait for the stream to end, and a connect
  or a request already under way can still finish on the old key. The
  provider stays enabled; disabling it is `remove-provider`. If
  the store cannot be cleared, the reply is an error and the running provider
  keeps its credentials.
- **Why `get-credentials` exists.** Consuming apps (e.g. a trading process)
  reuse the same keys for their own provider connections; the daemon's store
  is the single copy they read instead of keeping a second one. It returns
  the stored value, so it is exactly what `set-credentials` persisted.
- **An unreadable entry.** When the store fails to read a provider's entry at
  startup, the daemon logs a warning with the store's error and the provider
  starts unprovisioned. So does one whose stored entry is of a shape it does
  not take.
- **No credentials at start.** With no usable entry in the store, the
  provider starts **parked**: it emits no connectivity control, REST-backed
  ops (`instruments`, historical fetch) fail provider-unavailable, and live
  subscribes fail until `set-credentials` arrives — at which point it
  connects without a restart. The bootstrap log states clearly which
  providers started unprovisioned.
- **A store must open, or the daemon won't boot.** On a host with no
  reachable keychain/secret-service **and** no derivable home directory
  (e.g. a minimal service unit without `HOME`), `open_default` has nowhere
  to put the file fallback and bootstrap fails fast with a
  `credential store: …` error. Give the service a `HOME` (or a
  secret-service).

### Credential shapes

`credentials` is an object tagged by `type`:

```text
{"type":"api_key_pair","key_id":"AK…","secret":"…"}
{"type":"api_key","key":"db-…"}
```

`api_key_pair` is a key id, which is public, and its secret. `api_key` is one
key, all of it secret: it has no public id, so no reply carries a `key_id`
for it, and only `get-credentials` returns it. A `gateway` shape (host, port,
client id) is reserved, and no provider takes it.

A provider takes one shape. No shipped provider takes an `api_key`: `alpaca`
and `alpaca-crypto` take an `api_key_pair`.

- `set-credentials` with another shape is `bad_request`, naming the shape the
  provider takes (`provider "alpaca" takes an api_key_pair credential`), and
  stores nothing. `check-credentials` and `provision` refuse one the same way,
  naming the brokerage.
- `set-credentials` for a provider that takes no key is `bad_request`
  (`provider "…" takes no credentials`). Only the scripted test provider is
  one (`yahoo` needs no key, and the daemon does not serve it).
- `check-credentials` and `provision` require `mode` whatever the shape, also
  for a brokerage whose one key serves both modes.

## Config service

Four control-socket ops (spec cycle 3) let an operator or the app facade
read and mutate the daemon's runtime config without hand-editing the file or
restarting — the daemon is the **sole runtime writer** of its own config. A
hand edit made while the daemon is up is not just deferred to the next
restart: it is silently **at risk of being overwritten**. The hub persists
candidates derived from its own in-memory state, not from the file, so the
next mutating op (`configure-provider`/`remove-provider`/the web UI's `PUT`)
writes the hub's view of the config back to disk and clobbers the hand edit
(last-write-wins, by design; a hand edit does not move the revision the web
UI's `PUT` checks). Only a restart picks up a hand edit safely.

> **Provider id vs. section key.** The ops' `provider` field takes the
> provider *id* (`alpaca`, `alpaca-crypto`), while the config JSON/TOML
> section keys are the corresponding *TOML section names*
> (`provider.alpaca`, `provider.alpaca_crypto`) — note the hyphen/underscore
> mismatch for the crypto provider.

```jsonc
{"op":"get-config"}
  -> {"ok":true,"config":{ /* full Config, same schema as the TOML file */ },"restart_required":false}
{"op":"configure-provider","provider":"alpaca","settings":{"account_type":"live"}}
  -> {"ok":true,"applied":"live"}
{"op":"remove-provider","provider":"alpaca"}
  -> {"ok":true,"applied":"live"}
{"op":"shutdown"}
  -> {"ok":true}
```

- **Gating.** `get-config` is ungated — any control-socket connection can read it,
  same posture as `snapshot`/`list-clients`. Credentials never live in the
  config; the one secret-shaped field, `[ws].auth_token`, is redacted
  (replaced with a fixed placeholder) in every `get-config` reply, so
  ungating it does not leak the token. The session cap reads as
  `[server].max_clients`, whichever of its keys set it, or neither.
  `configure-provider`,
  `remove-provider`, and `shutdown` are **mutating** and gated exactly like
  the credential ops: the connection's kernel-reported peer uid must match
  the daemon's own effective uid (`permission_denied` otherwise). A
  [WebSocket](#websocket-client-surface-feature-ws) peer is refused all four
  `permission_denied`.
- **Hot/cold classification.** Whether a change applies live or needs a
  restart is determined by a per-dotted-path classification table in
  `crates/datamancerd/src/config_class.rs` (`CLASSIFICATION`, matched by
  longest prefix) — that module is the single source of truth for "is field
  X hot or cold." Currently **all** `provider.*` fields (including a
  section's presence/absence) are `Hot`; every other top-level section
  (`cache`, `tap_log`, `session`, `server`, `diagnostics`, `iceoryx2`,
  `web_ui`, `ws`, `startup_session`) is `Cold`. A build-time exhaustiveness
  test fails if a new config field is added without a classification entry.
- **`configure-provider`/`remove-provider` apply live.** Because
  `provider.*` is Hot, both ops persist-then-apply in one step. Each answers
  `"applied":"restart_required"` exactly when `get-config` would report
  `restart_required` after the op, for either cause: a Cold field differs
  from the boot config, or an `always_on` startup session skipped at boot has
  its provider enabled and stays unopened. Otherwise it answers
  `"applied":"live"`. A write that has started runs to the end even if the
  asking connection goes away or the write has been answered `timed_out`, so the
  file and the running config never disagree; this holds for the web UI's `PUT`
  too. `settings` is an object (or absent or `null`, for
  the defaults); an array is `bad_request`, never read field by field.
  A key given twice in one object, `settings` included, is `bad_request`,
  as the web `PUT` refuses one (`400`).
  An op that changes nothing, in the running config or the file, writes
  nothing: the file is not rewritten and its revision does not move.
  Settings holding the `"<redacted>"` placeholder as any value are
  `bad_request`: a provider op has no stored value to put back, so it never
  saves the placeholder in place of a secret.
- **Disabled-until-configured posture.** Every compiled-in provider is
  constructed at boot (parked, not literally absent) but starts **disabled**
  unless its `[provider.*]` section is present; a scaffolded/empty config
  enables nothing, so a fresh boot with zero provider sections is a valid,
  well-defined state (`get-config` returns a `provider` table with every
  credentialed provider's section key present and `null` values, e.g.
  `"provider":{"alpaca":null,"alpaca_crypto":null}`; a `scripted-provider`
  build leaves out `scripted` while its section is absent).
  `configure-provider` enables a provider at runtime; uncommenting the
  section and restarting does the same thing at boot.
- **`remove-provider` leaves credentials stored.** It only removes the
  config section (disabling the provider); the credential store is a
  separate lifecycle (see Credentials above) — re-enabling the same
  provider later reuses whatever credentials are already on file.
- **`shutdown` runs the full drain.** It is not a bare process exit: the
  same ordered drain described under Shutdown below runs (tap-log flush
  before sink flush before service drop), gated same-uid like the other
  mutating ops. The `{"ok":true}` reply is written to the asking connection
  before the drain starts: the drain waits for that write for up to a second
  (or half of `shutdown_timeout_secs`, if that is less), so only a peer that
  stops reading its replies can miss it, and the daemon still shuts down
  cleanly. A `shutdown` asked for once one has started is answered
  `shutting_down`: the daemon is stopping already.

## WebSocket client surface (feature `ws`)

An optional remote client transport: a TCP WebSocket listener where **one
connection is one session**. The connection is a [session](#sessions) of the
daemon, as one on the control socket is: it says `hello`, sends the same requests
and is refused with the same codes, and its events come on the connection too
(see [The WebSocket session](#the-websocket-session)). It is a
genuinely separate, network-reachable, mutating surface from the loopback
read-only web UI — treat its security posture independently. Gate it behind
the `ws` cargo feature (off by default) and `[ws] enabled = true` in config.
The surface needs a build with `--features ws`, which the release archive is
not (see [Binary artifacts](../../RELEASING.md#binary-artifacts)).
It is one of two worked client-transport examples alongside the iceoryx2 data
plane; see `crates/datamancer-transport-ws/README.md` for the event frames.

Clients must offer the wire version as the WebSocket subprotocol
(`Sec-WebSocket-Protocol: datamancer.v5`); the handshake is rejected with 400
otherwise, and the daemon echoes the token on acceptance. This is what keeps a
client built against a different wire version from silently misreading the
raw fixed-point size/volume fields (see the transport README for the version
history and the 64-bit-integer parsing requirement).

```toml
[ws]                               # optional; requires the `ws` feature (off by default)
enabled = false                    # off unless explicitly enabled
bind = "127.0.0.1"                 # an IP address (not a host name); loopback default; can be bound off-loopback
port = 9001
auth_token = "change-me"           # optional shared bearer token; omit to disable auth
channel_depth = 1024               # bounded per-connection outbound channel; must be > 0
max_connections = 32               # hard cap on concurrent connections (must be > 0); a client past it is refused with HTTP 503
```

A peer has 5 s to complete the WS handshake, and is dropped after that. Up to 64
handshakes, or `max_connections` of them if that is more, may be under way at
once beside the connections; one more drops the oldest of them. So the daemon
holds up to 96 sockets here by default, each a file descriptor.

A connection counts against `max_connections` from when its handshake is
accepted, its token checked, until its socket is done with: one whose peer has
stopped reading keeps its place until the queued frames are sent, TCP fails the
socket, or a frame waits 30 s (the library's stall limit,
`STALL_LIMIT`) to be taken, which ends the connection with a warn. Its session
takes one of the `[server] max_clients` slots as well, which it shares with the
control socket's sessions. The defaults, 32 of 64, leave half the slots to
clients on the daemon's host; `max_connections` raised to `max_clients` gives that
up, and the daemon warns of it at boot. Raise both to serve more clients.

> **Security:** this surface is mutating (subscribe/unsubscribe)
> and, unlike the web UI, may be bound off-loopback. `auth_token`, when set,
> is checked as a bearer token at the WS handshake
> (`Authorization: Bearer <token>`); a missing or wrong token gets an HTTP 401
> before the WS upgrade completes. A token must be visible ASCII, with spaces
> or tabs only between visible characters, since a header carries it; any
> other (an empty one included) is a config error. A handshake with an `Origin`
> header gets an HTTP 403 once its token is right or none is set, whatever the
> header names (a proxy in front must pass it on): a browser sends one, and
> would let a page of any site open a session here. So no web page can be a
> client, and a client whose WebSocket library sends an `Origin` must turn that
> off. Running with no `auth_token` logs a warning, louder when `bind` is not
> loopback (unauthenticated remote access). TLS is **out of scope**: terminate
> it at a reverse proxy if the deployment needs it. This is a worked example of
> a remote client surface, not yet a hardened public endpoint. The token makes
> nobody the daemon's owner:
> credentials, config, the mode and `shutdown` are refused to every peer here.

When the section is enabled, a `bind` and `port` that do not make an
address (a host name such as `localhost`, say) are a config error: the
daemon refuses to start, and a settings save refuses them, rather than
running without the WS listener. So is an enabled web UI on the same port.
A port another process already holds on the same address refuses boot too,
as the web UI's does.

> **Operational note:** run at most **one** `datamancerd` per host. Two
> daemons on the same host collide on the host-global diagnostics iceoryx2
> single-publisher service regardless of whether `ws` is enabled — this is a
> pre-existing daemon-wide constraint, not specific to the WS surface.

The daemon sends a WebSocket ping every 10 s, and at least one in every 64 KiB it sends,
which WebSocket libraries answer by themselves when read on. A connection on which
not a byte comes for 40 s, not even of that answer, has lost its peer (its network dropped, or its machine sleeps): it is
closed, and its session ends and gives its name back. No key changes these
figures: `[ws] keepalive_secs` is read and has no effect, which the daemon warns
of at boot. A ping frame from the client is
answered with a pong. A connection holds at most 64 MiB of pongs that its
peer has not read; past that, only the latest ping is answered. A line longer
than 64 MiB is not sent: it ends the connection, with a warning in the log.

#### Live bring-up (WS)

A minimal end-to-end run: the daemon serves real market data to an external
client over the WS plane. This is the shipped Windows data path (the daemon
boots WS-only there — no iceoryx2 node — so on Windows this *is* how you consume
live data). The [`ws_consumer`](examples/ws_consumer.rs) example is the client
counterpart to `datamancer`'s in-process `crypto_ticker`.

1. Config (`live.toml`) — Alpaca crypto over WS:

   ```toml
   [provider.alpaca_crypto]
   account_type = "paper"
   venue = "us"

   [server]
   admin_socket = '\\.\pipe\datamancerd-live'   # a UDS path on unix
   service_prefix = "datamancerd-live"

   [ws]
   enabled = true
   bind = "127.0.0.1"
   port = 9001
   ```

2. Credentials: once the daemon of step 3 is up, store a paper key pair for
   `alpaca-crypto` with `set-credentials`, for instance through the
   `provision_credentials` example (see [Credentials](#credentials)). The
   store keeps it for later starts.

3. Boot the daemon (built with `ws`), then run the consumer against it:

   ```text
   # terminal 1
   cargo run -p datamancerd --features ws -- --config live.toml

   # terminal 2 — subscribe to live BTC/USD trades
   cargo run -p datamancerd --features ws --example ws_consumer -- \
       --port 9001 --symbol BTC/USD --kind trade
   ```

   The consumer prints that `hello` and the subscribe were accepted, then live
   `trade`/`quote` frames (prices/sizes unscaled from the `1e9` fixed-point)
   interleaved with the in-band `stream` control that carries each subscription's
   state. On Windows, run at Medium integrity (not elevated) so the control-pipe
   gate is satisfied without `allow_any_integrity`.

### The WebSocket session

The daemon does not look at the path of the URL a client connects to.

Each text message holds one JSON object, with no newline in it (the daemon sends
one over 64 KiB in several frames, which WebSocket libraries join): a line of the
[control protocol](#control-protocol-newline-json), or an event frame. Ids,
concurrent answers, the pushes, `timed_out` and the refusals are as
[Sessions](#sessions) says, and the requests as [Operations](#operations) says.
One exchange:

```jsonc
{"id":0,"op":"hello","client":"chart-1"}
  -> {"ok":true,"id":0,"version":"<crate version>","heartbeat_ms":1000,"answer_within_ms":35000}
{"id":1,"op":"subscribe","provider":"alpaca-crypto","symbol":"BTC/USD","kind":"trade","scope":"live"}
  -> {"type":"stream","instrument":{"provider":"alpaca-crypto","symbol":"BTC/USD"},"kind":"trade","at":…,"state":"pending"}
  -> {"ok":true,"id":1,"scope":"live"}
  -> {"type":"stream","instrument":{"provider":"alpaca-crypto","symbol":"BTC/USD"},"kind":"trade","at":…,"state":{"up":{"data":"realtime"}}}
  -> {"type":"trade","instrument":{"provider":"alpaca-crypto","symbol":"BTC/USD"},"seq":0,"source_ts":…,"rx_ts":…,"price":…,"size":…}
// once a second the daemon says, unasked, that it is alive:
  -> {"push":"beat"}
{"id":2,"op":"get-config"}
  -> {"ok":false,"id":2,"code":"permission_denied","verdict":"refused","message":"…"}
{"id":3,"op":"close"}
  -> {"ok":true,"id":3}
  -> {"type":"session_closing","at":…}
// then a WebSocket Close frame
```

- **Tell frames apart by their keys.** An event frame has `type`, a push has
  `push`, and anything else is a reply, with `ok` and the request's `id`; a
  refusal of a request whose `id` could not be read has none. Skip a `type` or a
  `push` you do not know. Replies and events come in no fixed order: the first
  events of a subscription can come ahead of its reply, and `session_closing`
  ahead of the reply to `close`.
- **`hello` comes first.** Any other request before it is `bad_request`, and the
  connection goes on. The reply names no `service`. Client names are unique among
  all live sessions, the control socket's included, and here are 1 to 128 bytes
  with no control character; any other is `bad_request`. After that refusal,
  `duplicate_client` or `service_cap_exceeded` the connection may say `hello`
  again.
- **A peer here is a remote one**, whatever token it gave. Four of its
  connection's `instruments` and `capabilities` lookups run at a time, and the
  others wait their turn within the answer bound. With 256 requests unanswered
  the daemon reads nothing more of the connection until one is. After `hello` it
  is answered so:

  | Request | Answer |
  |---|---|
  | `subscribe`, `unsubscribe`, `snapshot`, `instruments`, `capabilities`, `ping`, `health`, `watch-health`, `close` | served as on the control socket |
  | `open-query`, `cancel-query` | `unsupported_transport` |
  | `get-config`, `list-clients`, `list-queries`, `set-credentials`, `get-credentials`, `clear-credentials`, `check-credentials`, `provider-status`, `configure-provider`, `remove-provider`, `set-mode`, `provision`, `shutdown` | `permission_denied` |

- **Liveness.** From the `hello` reply on, a daemon that is alive sends something
  every `heartbeat_ms`: a beat, or the frames that left no room for one.
  `datamancer-client` takes the daemon for silent after three beats with nothing
  heard.
- **Read all the time.** Replies, pushes and events share the connection's queue
  (`channel_depth`), so a reply waits behind the events queued ahead of it.
- Binary frames are ignored, and so is a blank text frame with no newline in it.

The daemon ends the connection with a WebSocket Close frame, which has no status
code, except where a shutdown cuts it off (below). It then waits for the peer's
own, reading and dropping what else the peer sends, for 40 s at most: answer it,
as WebSocket libraries do when read on, and the socket is shut at once. If it has
a session, the rest of the session's stream and its `session_closing` go ahead of the Close frame.
The daemon gives a session's end a few seconds, and less when its own shutdown is
short of time: a peer that has not taken a long backlog by then loses the rest of
the stream and `session_closing`. It still gets the Close frame, except in a
shutdown, where a connection still being written when the daemon's time is up is
cut off with none. The daemon ends a connection:

- after a `close`;
- when it shuts down, which it tells a session with `{"push":"closing"}`, if the
  connection has room for it. Nothing else tells a shutdown apart from another
  end. That push and `session_closing` come in no fixed order, and neither says
  that the other has come or will;
- after a request it cannot take. One over 1 MiB (1048576 bytes), or a text frame
  with a newline in it, is refused `bad_request` first, with its `id` where that
  can be read. One more than 64 KiB past that bound gets no refusal;
- after a `hello` refused `timed_out`;
- 10 s after the handshake, if no `hello` was accepted by then. One refused does
  not put that off, and one still unanswered then is waited for;
- after a request refused `internal` with `relink`, whose answer was lost;
- when nothing has come from the peer for 40 s, not even the answer to a ping;
- when a line to send is over 64 MiB, which it is not told. Of what is queued
  behind that line, only the Close frame is sent.

A peer that does not take a frame within 30 s is cut off with no such end. A stream that
ends without `session_closing` may be missing its last events, whatever ended it.
A client that closes the connection ends its session. One that shuts only its
sending side, with no Close frame, has closed it too, and is sent nothing more.

### `instruments` rows: `live_kinds` and `history_kinds`

Each catalog row reports the kinds a provider streams and the kinds it can
backfill **separately**. The two genuinely differ and neither contains the
other: Alpaca equities stream only minute and daily bars while backfilling five
intervals, and a provider may stream a kind it cannot backfill at all.

There is no combined `kinds` field. Compute the union client-side if you want
it — a single list is what let a consumer read "quotes are supported" and
conclude it could backfill quotes, which is the ambiguity this split removes.

**Breaking in 0.8.0.** Rows before 0.8.0 carried one `kinds` array. Neither new
field has a default, so a pre-0.8.0 payload now fails to parse rather than
silently deserializing as "supports nothing." `datamancer-client` and
`datamancerd` bump in lockstep and the `ping` version gate rejects the skew.

### Event frames

Event frames are JSON, tag field `type`: the data frames `trade`, `quote` and
`bar`, and the control frames `gap`, `stream` and `session_closing`. A provider's
errors are no control and have no frame; read them, and connectivity, in the
`health` view (the provider's `detail` and `notices`) or the `snapshot` reply
(its `last_error` and `notices`).

Every data frame carries `instrument` (its `provider` and `symbol`), `seq`,
`source_ts` (the provider's time of the event) and `rx_ts` (when datamancer
received it; for observation only), and beside them:

| `type` | Fields |
|---|---|
| `trade` | `price`, `size` |
| `quote` | `bid`, `bid_size`, `ask`, `ask_size` |
| `bar` | `interval`, `open`, `high`, `low`, `close`, `volume` |

```json
{"type":"bar","instrument":{"provider":"alpaca","symbol":"AAPL"},"interval":"1m","seq":7,"source_ts":1767225600000000000,"rx_ts":1767225660012000000,"open":187500000000,"high":187620000000,"low":187480000000,"close":187600000000,"volume":1200000000000}
```

- **Prices** (`price`, `bid`, `ask`, `open`, `high`, `low`, `close`) are signed
  64-bit integers, and **sizes** (`size`, `bid_size`, `ask_size`, `volume`)
  unsigned ones, both in units of 1e-9: `187500000000` is 187.5.
- **Times**, `at` and the ends of a `span` included, are signed 64-bit integers:
  nanoseconds since the Unix epoch.
- Read all of these as 64-bit integers. A parser that reads JSON numbers as
  doubles, as JavaScript's does, corrupts them silently above 2^53.
- **A data frame belongs to the subscription of its `instrument` and kind.** The
  kind of a `trade` or a `quote` is its `type`. A `bar` carries its `interval`
  (`1s`, `1m`, `5m`, `15m`, `1h` or `1d`) and no `kind`: its subscription's kind
  is `bar` and the interval, `bar1m` for `1m`. A bar's `source_ts` is the start of
  its period.
- **`seq` is consecutive** over one subscription's data: a number left out is lost
  data. A subscription may start at any number, and one opened again may start
  over.

A control frame carries its `at` and no `seq`. A `gap` or `stream` frame names
its subscription by `instrument` and `kind`, and its provider only inside its
`instrument`:
`{"type":"gap","instrument":{"provider":"alpaca","symbol":"AAPL"},"kind":"trade","at":…,"span":{"from_source_ts":…,"to_source_ts":…}}`
(the span includes `from_source_ts` and excludes `to_source_ts`; `"span":null`
when the lost span is not known),
`{"type":"stream","instrument":{"provider":"alpaca","symbol":"AAPL"},"kind":"trade","at":…,"state":{"up":{"data":"delayed"}}}`.

A `stream` frame carries the subscription's whole state, in snake case:
`"pending"` (accepted, and still being opened or not yet acknowledged on the
current connection),
`{"up":{"data":…}}` (acknowledged, or data has arrived; `data` is `"realtime"`,
`"delayed"`, `"frozen"`, `"delayed_frozen"` or `"unknown"`),
`{"down":{"cause":…}}` (not served for now; the cause is
`{"provider":"error"}`, `{"provider":"unauthenticated"}`,
`{"provider":"companion_unreachable"}`, `{"provider":"disabled"}`, `"link"`
or `"refused"`) or `"ended"` (over for good). It is the first event of every
subscription, a joiner's included, and is sent again whenever the state
changes, and only then; hold the last one per subscription.
`datamancer-client` reads a `data` string it does not know as `"unknown"`.

A full outbound channel (`channel_depth`) holds the stream for up to 30 s
(`STALL_LIMIT`). A
remote consumer that has still not read is disconnected. One that keeps reading
but falls behind the live feed stays connected, and what it misses arrives as a
`gap`.

## Shutdown

SIGTERM, SIGINT or the `shutdown` op triggers a bounded drain. First the daemon
queues `{"push":"closing"}` for every live session whose connection has room for
it (a session already ending is not told). Beats go on through the drain, until
each connection closes. Then: drain the web server (if enabled) →
**abort every in-flight historical query** (its service is released;
queries are aborted, not drained) → stop accepting control and WebSocket
connections → stop the diagnostics ticker → close every client, the WebSocket
ones among them, concurrently, each draining its pump
(so a terminal `SessionClosing` reaches the sink instead of being severed) →
drop the startup anchors → **flush the tap log** (the durable record) → flush
it once more → per client flush the sink → drop the clients/sinks. The client
closes share one time limit, half of what is left of the deadline; a close
cut off by it has its pump stopped. No close waits for a provider: a
subscribe in flight is cancelled. A client with one, or one a `close`
was still tearing down, closes alongside the anchor drop and the first
tap-log flush rather than ahead of them. The second flush covers what was
released between the two. A close the limit cut off may release its sessions
later; what those write to the tap log after the second flush is not flushed.
A client a `close` was still tearing down is drained with the
rest, so its sink flush and service drop also come after the tap-log flush.
The drain's last step closes each session's control connection, after every
sink is flushed and its service dropped, so nothing is published for a session
once its connection has closed. Whether its stream is whole is told by the
stream's `SessionClosing`, not by that close. The connection that asked for the
`shutdown` closes at that step too, session or not. A WebSocket connection with
no session closes after that step, and the daemon waits up to 3 s for the
WebSocket connections still open to write what they were sent. A drain that
runs past `server.shutdown_timeout_secs` is cut off and keeps no such order:
the connections close as the process exits, with no promise that
`SessionClosing` was sent, nor that it was not. The closes publish it early
and the cut-off usually lands later (in a stalled tap-log flush, say), so a
client may hold its `SessionClosing` before its connection closes: one that
received it reads a graceful close, one that did not reads a lost connection.
A `datamancer-client` consumer waits 38 s from the `closing` it reads
(`answer_within_ms` and three beats) and then ends the connection itself, beats
or not. Its stream has normally ended well before: the steps ahead of the client
closes take about 6 s at most, and a close about 4 s. With
`server.shutdown_timeout_secs` over 38, a slow tap-log or sink flush can hold the
daemon's close of the connection past those 38 s, and the client then ends the
connection first.
The tap log flushes **before** the best-effort per-client sink flushes (the
load-bearing tap-log-before-sink-flush contract). `server.shutdown_timeout_secs`
(at least 1) bounds the whole exit, counted from the signal or the `shutdown`
request: the web server's drain (5 s at most, and half the budget), the drain,
the wait for the WebSocket connections and the runtime's own shutdown share that
one deadline, so a disk-stalled tap-log flush
cannot hang shutdown forever (it is logged and the process force-exits).
