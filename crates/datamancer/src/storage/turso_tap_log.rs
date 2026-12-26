//! Turso-backed [`TapLog`] (and [`ReplaySource`]).
//!
//! Arrival-order record of the live stream. The persisted `seq` is the
//! source seq, verbatim; the replay ordering key is `ord`, a tap-local,
//! strictly monotonic append ordinal unique across shards and process
//! lifetimes (`ord INTEGER PRIMARY KEY` on every shard table).
//!
//! # Schema (one file per log; `PRAGMA user_version` = `TAP_SCHEMA_VERSION`)
//!
//! That version sits in the `2x` band, disjoint from the cache's `1x` band, so
//! opening the wrong file type refuses, as does an unstamped file holding a
//! table no tap log writes.
//!
//! - `meta` — one row: `next_shard`, `next_ord`, upserted inside **every**
//!   commit, so a crash resumes the counters exactly (tighter than the
//!   prior backend's batch reservation; still satisfies "gaps allowed,
//!   reuse never").
//! - `streams` — registry `(id, provider, symbol, kind_tag, shard_table)`; drives write-path shard resolution and replay
//!   enumeration. (`shard_table`, not `table`: `table` is an SQL keyword.)
//! - `tap_NNNNNN` — one shard table per `(instrument, kind)`, homogeneous
//!   per-kind rows keyed by `ord`.
//!
//! # Durability (load-bearing — spec constraint 2)
//!
//! `append` enqueues; the writer task drains the queue into one open
//! transaction and COMMITs (with `synchronous=FULL`, an fsync) whenever the
//! queue is momentarily empty and always before acking a `flush`. So: a
//! completed `flush` survives SIGKILL; between flushes, durability rides the
//! queue-drain commits (near-per-event at low rates, batched under load).

use std::collections::HashMap;
use std::path::Path;

use async_trait::async_trait;
use datamancer_core::{
    Bar, Error, EventKind, Instrument, MarketEvent, Price, ProviderId, Quantity, Quote,
    ReplayRequest, ReplaySource, Result, Seq, TapLog, Timestamp, Trade,
};
use futures::stream::{self, BoxStream, StreamExt};
use tokio::sync::{mpsc, oneshot};

use super::turso_common::{
    DbLocation, Store, TAP_SHARD_PREFIX, connect, create_stamped, event_columns, execute_retry,
    is_shard_table, open_database, own_unstamped_tables, preflight_user_version, query_rows,
    unstamped_tables,
};

/// `PRAGMA user_version` for the tap log's schema. Deliberately disjoint from
/// the cache's range (tap log uses the `2x` band, cache the `1x` band) so a
/// file opened as the wrong store type is refused by the version guard
/// instead of silently colliding.
const TAP_SCHEMA_VERSION: i64 = 21;

/// Where the tap log is stored. Mirrors `TursoCacheConfig`.
#[derive(Clone, Debug)]
pub enum TursoTapLogConfig {
    /// In-process, ephemeral. Good for tests.
    Memory,
    /// A database file at `path` (parent directories created if absent).
    Embedded { path: std::path::PathBuf },
}

impl TursoTapLogConfig {
    /// Convenience: an embedded tap log at `path`.
    pub fn embedded(path: impl AsRef<Path>) -> Self {
        Self::Embedded {
            path: path.as_ref().to_path_buf(),
        }
    }
}

// ---------------------------------------------------------------------------
// Encode/decode helpers — ported verbatim from the retired tap-log module (deleted
// with it in Task 9).
// ---------------------------------------------------------------------------

/// Deterministic, **injective** record id for a `(instrument, kind)` registry
/// entry. Each component is length-prefixed (`<byte-len>:<bytes>`) before
/// concatenation, so distinct tuples can never alias onto one id even when
/// `provider` or `symbol` contains a separator character — a plain
/// delimiter-join (`a|b|c`) could collide two different streams onto a single
/// `streams` record and corrupt shard resolution after a reopen.
///
/// (Only the *shard table name* must be a plain token, which is why shards
/// are allocated as `tap_NNNNNN`; this id is just the `streams` primary key.)
fn registry_id(instrument: &Instrument, kind: EventKind) -> String {
    let mut id = String::new();
    for part in [
        instrument.provider().as_str(),
        instrument.symbol(),
        &kind.to_string(),
    ] {
        // `<byte-len>:<bytes>` — reading the count then exactly that many bytes
        // is unambiguous regardless of what the bytes contain.
        id.push_str(&part.len().to_string());
        id.push(':');
        id.push_str(part);
    }
    id
}

/// Per-shard INSERT statement, formatted **once per shard** (cached in the
/// writer's shard map) rather than per event — the write path runs on every
/// live market event.
fn insert_sql(shard: &str, kind: EventKind) -> String {
    match kind {
        EventKind::Trade => format!(
            "INSERT INTO {shard} (ord, seq, source_ts, rx_ts, price_raw, size_raw) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)"
        ),
        EventKind::Quote => format!(
            "INSERT INTO {shard} (ord, seq, source_ts, rx_ts, bid_raw, \
             bid_size_raw, ask_raw, ask_size_raw) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)"
        ),
        EventKind::Bar(_) => format!(
            "INSERT INTO {shard} (ord, seq, source_ts, rx_ts, open_raw, high_raw, \
             low_raw, close_raw, volume_raw) \
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)"
        ),
    }
}

fn event_seq(ev: &MarketEvent) -> u64 {
    match ev {
        MarketEvent::Trade(t) => t.seq.0,
        MarketEvent::Quote(q) => q.seq.0,
        MarketEvent::Bar(b) => b.seq.0,
        // A control has no `seq` and is never stored in the tap log; this
        // arm is defensive and its return value is never used for ordering.
        _ => 0,
    }
}

/// `meta.next_shard` is persisted by batch commits, not by the autocommit
/// CREATE TABLE + registry INSERT pair in `ensure_shard`, so a crash in that
/// window reopens with a stale counter. Take the floor from the shard tables
/// that actually exist: reusing a live ordinal would point two registry rows
/// at one shard table and cross-attribute their events on replay.
async fn recompute_next_shard(conn: &::turso::Connection, persisted: u64) -> Result<u64> {
    let names = unstamped_tables(conn).await?;
    Ok(names
        .iter()
        .filter(|name| is_shard_table(name))
        .filter_map(|name| name.strip_prefix(TAP_SHARD_PREFIX)?.parse::<u64>().ok())
        .fold(persisted, |floor, n| floor.max(n.saturating_add(1))))
}

/// Every usable `streams` row as `(instrument, kind, shard_table)`; rows with
/// an unknown tag or a shard name this store never generates are skipped.
async fn load_registry(conn: &::turso::Connection) -> Result<Vec<(Instrument, EventKind, String)>> {
    let rows = query_rows(
        conn,
        "SELECT provider, symbol, kind_tag, shard_table FROM streams",
        (),
        |row| {
            Ok((
                row.get::<String>(0)?,
                row.get::<String>(1)?,
                row.get::<String>(2)?,
                row.get::<String>(3)?,
            ))
        },
    )
    .await?;
    let mut registry = Vec::new();
    for (provider, symbol, kind_tag_s, shard_table) in rows {
        let Ok(kind) = kind_tag_s.parse::<EventKind>() else {
            continue;
        };
        // `shard_table` is data that is interpolated into SQL as an identifier:
        // a tampered or corrupted row must not become executable SQL.
        if !is_shard_table(&shard_table) {
            tracing::warn!(provider = %provider, symbol = %symbol,
                shard_table = %shard_table,
                "skipping streams row whose shard_table is not a generated tap_N name");
            continue;
        }
        let Ok(provider_id) = provider.parse::<ProviderId>() else {
            tracing::warn!(provider = %provider, symbol = %symbol,
                "skipping streams row whose provider is not a well-formed id");
            continue;
        };
        // Every instrument this version writes reads back, and preflight
        // refuses an older version's file, so only a hand edit reaches this
        // skip.
        let Ok(instrument) = Instrument::new(provider_id, &symbol) else {
            tracing::warn!(provider = %provider, symbol = %symbol,
                "skipping streams row whose symbol is not a well-formed symbol");
            continue;
        };
        registry.push((instrument, kind, shard_table));
    }
    Ok(registry)
}

/// The tap log's preflight: `true` when the schema must be created, `false`
/// when the file is stamped with this build's version. A file at
/// `user_version` 0 is refused when it holds a cache's tables or a table no
/// store writes.
async fn preflight_tap_log(conn: &::turso::Connection) -> Result<bool> {
    if !preflight_user_version(conn, TAP_SCHEMA_VERSION, "tap log").await? {
        return Ok(false);
    }
    own_unstamped_tables(conn, Store::TapLog).await?;
    Ok(true)
}

/// The tap log's fixed schema; shard tables are created as streams appear.
fn create_statements() -> [String; 2] {
    [
        "CREATE TABLE IF NOT EXISTS meta (id INTEGER PRIMARY KEY CHECK (id = 0), \
         next_shard INTEGER NOT NULL, next_ord INTEGER NOT NULL)"
            .to_string(),
        "CREATE TABLE IF NOT EXISTS streams (id TEXT PRIMARY KEY, \
         provider TEXT NOT NULL, symbol TEXT NOT NULL, \
         kind_tag TEXT NOT NULL, shard_table TEXT NOT NULL)"
            .to_string(),
    ]
}

// ---------------------------------------------------------------------------
// Writer command channel
// ---------------------------------------------------------------------------

enum WriteCmd {
    Event(MarketEvent),
    Flush(oneshot::Sender<Result<()>>),
}

/// Turso-backed tap log.
pub struct TursoTapLog {
    db: ::turso::Database,
    tx: mpsc::UnboundedSender<WriteCmd>,
}

impl TursoTapLog {
    /// Open the tap log, creating the `meta`/`streams` tables on first use.
    ///
    /// # Errors
    ///
    /// Returns `Error::Storage` if the engine fails to open, schema creation
    /// fails, the file's `user_version` does not match this build, or the file
    /// is unstamped and holds a cache's tables or tables no tap log owns.
    pub async fn open(cfg: TursoTapLogConfig) -> Result<Self> {
        let location = match cfg {
            TursoTapLogConfig::Memory => DbLocation::Memory,
            TursoTapLogConfig::Embedded { path } => DbLocation::File(path),
        };
        let db = open_database(&location).await?;
        let conn = connect(&db).await?;
        // Preflight BEFORE any DDL: a file that is not this tap log's is
        // refused without polluting it with `meta`/`streams`.
        if preflight_tap_log(&conn).await? {
            create_stamped(&conn, TAP_SCHEMA_VERSION, &create_statements()).await?;
        }

        // Load counters + registry (shard tables persist across reopen; no
        // re-DDL needed, unlike the prior backend's re-DEFINE quirk).
        let (next_shard, next_ord) = query_rows(
            &conn,
            "SELECT next_shard, next_ord FROM meta WHERE id = 0",
            (),
            |row| {
                let shard: i64 = row.get(0)?;
                let ord: i64 = row.get(1)?;
                Ok((shard.cast_unsigned(), ord.cast_unsigned()))
            },
        )
        .await?
        .into_iter()
        .next()
        .unwrap_or((0, 0));
        let mut shards: HashMap<Instrument, HashMap<EventKind, String>> = HashMap::new();
        for (instrument, kind, shard_table) in load_registry(&conn).await? {
            shards
                .entry(instrument)
                .or_default()
                .insert(kind, insert_sql(&shard_table, kind));
        }

        let next_shard = recompute_next_shard(&conn, next_shard).await?;

        let (tx, rx) = mpsc::unbounded_channel();
        let writer = Writer {
            conn,
            next_shard,
            next_ord,
            shards,
            tx_open: false,
            last_error: None,
        };
        tokio::spawn(writer.run(rx));
        Ok(Self { db, tx })
    }
}

#[async_trait]
impl TapLog for TursoTapLog {
    async fn append(&self, ev: &MarketEvent) -> Result<()> {
        // Unbounded, non-blocking enqueue: the live stream never waits on
        // disk. A send error means the writer task is gone (log being
        // dropped); that is not a live-session-fatal condition.
        let _ = self.tx.send(WriteCmd::Event(ev.clone()));
        Ok(())
    }

    async fn flush(&self) -> Result<()> {
        let (ack_tx, ack_rx) = oneshot::channel();
        if self.tx.send(WriteCmd::Flush(ack_tx)).is_err() {
            return Ok(()); // writer gone; nothing buffered to lose
        }
        match ack_rx.await {
            Ok(res) => res,
            Err(_) => Ok(()), // writer dropped before replying
        }
    }

    fn as_replay_source(&self) -> Box<dyn ReplaySource> {
        Box::new(TursoTapReplaySource {
            db: self.db.clone(),
        })
    }
}

// ---------------------------------------------------------------------------
// Background writer — the durability core.
// ---------------------------------------------------------------------------

struct Writer {
    conn: ::turso::Connection,
    next_shard: u64,
    next_ord: u64,
    /// Per-stream prebuilt INSERT SQL (see [`insert_sql`]) — the value is the
    /// statement, not the shard name, so the hot write path never formats.
    shards: HashMap<Instrument, HashMap<EventKind, String>>,
    /// A `BEGIN` has been issued and not yet committed.
    tx_open: bool,
    last_error: Option<Error>,
}

impl Writer {
    async fn run(mut self, mut rx: mpsc::UnboundedReceiver<WriteCmd>) {
        while let Some(cmd) = rx.recv().await {
            self.handle(cmd).await;
            // Drain whatever queued behind it, then commit: the durability
            // boundary tracks the queue's momentary-empty points.
            while let Ok(cmd) = rx.try_recv() {
                self.handle(cmd).await;
            }
            if let Err(e) = self.commit_if_open().await {
                tracing::warn!(error = %e, "tap log commit failed");
                self.last_error = Some(e);
            }
        }
        let _ = self.commit_if_open().await;
    }

    async fn handle(&mut self, cmd: WriteCmd) {
        match cmd {
            WriteCmd::Event(ev) => {
                if let Err(e) = self.write_event(&ev).await {
                    tracing::warn!(error = %e, "tap log write failed");
                    self.last_error = Some(e);
                }
            }
            WriteCmd::Flush(ack) => {
                let commit_res = self.commit_if_open().await;
                // Report the freshest failure and clear the buffered one. A
                // commit error outranks a buffered write error: both fail the
                // flush's durability claim, but the commit fault is current
                // (the write error was already logged when it happened).
                let res = match (self.last_error.take(), commit_res) {
                    (_, Err(commit)) => Err(commit),
                    (Some(write), Ok(())) => Err(write),
                    (None, Ok(())) => Ok(()),
                };
                let _ = ack.send(res);
            }
        }
    }

    async fn begin_if_needed(&mut self) -> Result<()> {
        if !self.tx_open {
            execute_retry(&self.conn, "BEGIN", ()).await?;
            self.tx_open = true;
        }
        Ok(())
    }

    /// Persist the counters and COMMIT. On failure, roll back (the batch's
    /// events are lost — best-effort contract; the error surfaces at flush).
    async fn commit_if_open(&mut self) -> Result<()> {
        if !self.tx_open {
            return Ok(());
        }
        self.tx_open = false;
        let persist = execute_retry(
            &self.conn,
            "INSERT OR REPLACE INTO meta (id, next_shard, next_ord) VALUES (0, ?1, ?2)",
            (self.next_shard.cast_signed(), self.next_ord.cast_signed()),
        )
        .await;
        let res = match persist {
            Ok(_) => execute_retry(&self.conn, "COMMIT", ()).await.map(|_| ()),
            Err(e) => Err(e),
        };
        if res.is_err() {
            let _ = self.conn.execute("ROLLBACK", ()).await;
        }
        res
    }

    async fn write_event(&mut self, ev: &MarketEvent) -> Result<()> {
        let (instrument, kind) = match ev {
            MarketEvent::Trade(t) => (&t.instrument, EventKind::Trade),
            MarketEvent::Quote(q) => (&q.instrument, EventKind::Quote),
            MarketEvent::Bar(b) => (&b.instrument, EventKind::Bar(b.interval)),
            // Non-data events are not tapped (defensive; the session gate
            // also filters these).
            _ => return Ok(()),
        };
        self.ensure_shard(instrument, kind).await?;
        let seq = event_seq(ev).cast_signed();
        let ord = self.next_ord.cast_signed();
        self.next_ord = self.next_ord.saturating_add(1);
        self.begin_if_needed().await?;
        let sql = self
            .shards
            .get(instrument)
            .and_then(|kinds| kinds.get(&kind))
            .ok_or_else(|| {
                Error::Storage(format!(
                    "tap log: shard for {instrument} vanished after ensure_shard"
                ))
            })?;
        match ev {
            MarketEvent::Trade(t) => {
                execute_retry(
                    &self.conn,
                    sql,
                    (
                        ord,
                        seq,
                        t.source_ts.0,
                        t.rx_ts.0,
                        t.price.raw(),
                        t.size.raw().cast_signed(),
                    ),
                )
                .await?;
            }
            MarketEvent::Quote(q) => {
                execute_retry(
                    &self.conn,
                    sql,
                    (
                        ord,
                        seq,
                        q.source_ts.0,
                        q.rx_ts.0,
                        q.bid.raw(),
                        q.bid_size.raw().cast_signed(),
                        q.ask.raw(),
                        q.ask_size.raw().cast_signed(),
                    ),
                )
                .await?;
            }
            MarketEvent::Bar(b) => {
                execute_retry(
                    &self.conn,
                    sql,
                    (
                        ord,
                        seq,
                        b.source_ts.0,
                        b.rx_ts.0,
                        b.open.raw(),
                        b.high.raw(),
                        b.low.raw(),
                        b.close.raw(),
                        b.volume.raw().cast_signed(),
                    ),
                )
                .await?;
            }
            _ => {}
        }
        Ok(())
    }

    /// Ensure the shard table for `(instrument, kind)` exists and its INSERT
    /// is cached (allocating on first sight). DDL cannot ride the open batch
    /// transaction safely, so a new shard commits the open batch first, then
    /// runs CREATE TABLE + registry upsert autocommit.
    async fn ensure_shard(&mut self, instrument: &Instrument, kind: EventKind) -> Result<()> {
        if self
            .shards
            .get(instrument)
            .is_some_and(|kinds| kinds.contains_key(&kind))
        {
            return Ok(());
        }
        self.commit_if_open().await?;
        let ordinal = self.next_shard;
        self.next_shard += 1;
        let name = format!("{TAP_SHARD_PREFIX}{ordinal:06}");
        // A crash anywhere between here and the next batch commit leaves
        // `meta.next_shard` stale; reopen recomputes the counter from
        // `sqlite_master` (see `open`), so the ordinal is never reused — a
        // half-created shard (table without a registry row, or with one) is
        // left behind as a harmless dead table rather than being handed to a
        // different stream.
        execute_retry(
            &self.conn,
            &format!(
                "CREATE TABLE IF NOT EXISTS {name} (ord INTEGER PRIMARY KEY, \
                 seq INTEGER NOT NULL, source_ts INTEGER NOT NULL, \
                 rx_ts INTEGER NOT NULL, {})",
                event_columns(kind)
            ),
            (),
        )
        .await?;
        execute_retry(
            &self.conn,
            "INSERT OR REPLACE INTO streams \
             (id, provider, symbol, kind_tag, shard_table) \
             VALUES (?1, ?2, ?3, ?4, ?5)",
            (
                registry_id(instrument, kind),
                instrument.provider().as_str(),
                instrument.symbol(),
                kind.to_string(),
                name.as_str(),
            ),
        )
        .await?;
        self.shards
            .entry(instrument.clone())
            .or_default()
            .insert(kind, insert_sql(&name, kind));
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// ReplaySource
// ---------------------------------------------------------------------------

/// Replays the tap log: enumerate `streams`, filter by requested
/// instruments/kinds, run a per-shard `source_ts`-windowed scan ordered by
/// `ord`, then merge all shards with one global sort on `ord` (unique across
/// shards and process lifetimes, so this sort *is* the k-way merge and
/// reproduces original arrival order).
struct TursoTapReplaySource {
    db: ::turso::Database,
}

#[async_trait]
#[allow(
    clippy::too_many_lines,
    reason = "linear query/decode/merge pipeline kept inline; extraction would obscure the per-kind handling"
)]
impl ReplaySource for TursoTapReplaySource {
    async fn open(
        &self,
        request: ReplayRequest,
    ) -> Result<BoxStream<'static, Result<MarketEvent>>> {
        let from = request.from.0;
        let to = request.to.0;
        if from >= to {
            return Ok(stream::empty().boxed());
        }
        let conn = connect(&self.db).await?;

        // Registry scan, filtered in memory (few streams).
        let regs: Vec<(Instrument, EventKind, String)> = load_registry(&conn)
            .await?
            .into_iter()
            .filter(|(instrument, kind, _)| {
                (request.instruments.is_empty() || request.instruments.contains(instrument))
                    && (request.kinds.is_empty() || request.kinds.contains(kind))
            })
            .collect();

        // Per-shard windowed scans; each is an ord-sorted run, merged below
        // by one global sort (ord is unique across shards and lifetimes).
        let mut all: Vec<(u64, MarketEvent)> = Vec::new();
        for (instrument, kind, shard) in regs {
            match kind {
                EventKind::Trade => {
                    all.extend(
                        query_rows(
                            &conn,
                            &format!(
                                "SELECT ord, seq, source_ts, rx_ts, price_raw, size_raw \
                                 FROM {shard} WHERE source_ts >= ?1 AND source_ts < ?2 \
                                 ORDER BY ord ASC"
                            ),
                            (from, to),
                            |row| {
                                let ord: i64 = row.get(0)?;
                                let seq: i64 = row.get(1)?;
                                let size_raw: i64 = row.get(5)?;
                                Ok((
                                    ord.cast_unsigned(),
                                    MarketEvent::Trade(Trade {
                                        instrument: instrument.clone(),
                                        source_ts: Timestamp(row.get(2)?),
                                        rx_ts: Timestamp(row.get(3)?),
                                        seq: Seq(seq.cast_unsigned()),
                                        price: Price::from_raw(row.get(4)?),
                                        size: Quantity::from_raw(size_raw.cast_unsigned()),
                                    }),
                                ))
                            },
                        )
                        .await?,
                    );
                }
                EventKind::Quote => {
                    all.extend(
                        query_rows(
                            &conn,
                            &format!(
                                "SELECT ord, seq, source_ts, rx_ts, bid_raw, bid_size_raw, \
                                 ask_raw, ask_size_raw FROM {shard} \
                                 WHERE source_ts >= ?1 AND source_ts < ?2 ORDER BY ord ASC"
                            ),
                            (from, to),
                            |row| {
                                let ord: i64 = row.get(0)?;
                                let seq: i64 = row.get(1)?;
                                let bid_size: i64 = row.get(5)?;
                                let ask_size: i64 = row.get(7)?;
                                Ok((
                                    ord.cast_unsigned(),
                                    MarketEvent::Quote(Quote {
                                        instrument: instrument.clone(),
                                        source_ts: Timestamp(row.get(2)?),
                                        rx_ts: Timestamp(row.get(3)?),
                                        seq: Seq(seq.cast_unsigned()),
                                        bid: Price::from_raw(row.get(4)?),
                                        bid_size: Quantity::from_raw(bid_size.cast_unsigned()),
                                        ask: Price::from_raw(row.get(6)?),
                                        ask_size: Quantity::from_raw(ask_size.cast_unsigned()),
                                    }),
                                ))
                            },
                        )
                        .await?,
                    );
                }
                EventKind::Bar(interval) => {
                    all.extend(
                        query_rows(
                            &conn,
                            &format!(
                                "SELECT ord, seq, source_ts, rx_ts, open_raw, high_raw, \
                                 low_raw, close_raw, volume_raw FROM {shard} \
                                 WHERE source_ts >= ?1 AND source_ts < ?2 ORDER BY ord ASC"
                            ),
                            (from, to),
                            |row| {
                                let ord: i64 = row.get(0)?;
                                let seq: i64 = row.get(1)?;
                                let volume_raw: i64 = row.get(8)?;
                                Ok((
                                    ord.cast_unsigned(),
                                    MarketEvent::Bar(Bar {
                                        instrument: instrument.clone(),
                                        interval,
                                        source_ts: Timestamp(row.get(2)?),
                                        rx_ts: Timestamp(row.get(3)?),
                                        seq: Seq(seq.cast_unsigned()),
                                        open: Price::from_raw(row.get(4)?),
                                        high: Price::from_raw(row.get(5)?),
                                        low: Price::from_raw(row.get(6)?),
                                        close: Price::from_raw(row.get(7)?),
                                        volume: Quantity::from_raw(volume_raw.cast_unsigned()),
                                    }),
                                ))
                            },
                        )
                        .await?,
                    );
                }
            }
        }

        // One sort by the globally unique append ordinal IS the k-way merge:
        // it reproduces original arrival order across shards and symbols.
        all.sort_by_key(|(ord, _)| *ord);
        Ok(stream::iter(all.into_iter().map(|(_, ev)| Ok(ev))).boxed())
    }
}

#[cfg(test)]
mod tests {
    use datamancer_core::{
        Instrument, MarketEvent, Price, ProviderId, Quantity, Quote, Seq, TapLog as _, Timestamp,
        Trade,
    };

    use super::super::turso::{TursoCache, TursoCacheConfig};
    use super::super::turso_common::{
        DbLocation, connect, open_database, query_rows, read_user_version, table_names,
    };
    use super::{TursoTapLog, TursoTapLogConfig};

    fn inst() -> Instrument {
        Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL")
    }

    #[tokio::test]
    async fn tap_log_stores_core_kind_text() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tap.db");
        {
            let log = TursoTapLog::open(TursoTapLogConfig::embedded(&path))
                .await
                .unwrap();
            log.append(&MarketEvent::Bar(datamancer_core::Bar {
                instrument: inst(),
                interval: datamancer_core::BarInterval::OneMinute,
                source_ts: Timestamp(1),
                rx_ts: Timestamp(1),
                seq: Seq(1),
                open: Price::from_units(1),
                high: Price::from_units(1),
                low: Price::from_units(1),
                close: Price::from_units(1),
                volume: Quantity::from_units(1),
            }))
            .await
            .unwrap();
            log.flush().await.unwrap();
        }
        let db = open_database(&DbLocation::File(path)).await.unwrap();
        let conn = connect(&db).await.unwrap();
        let kinds: Vec<String> =
            query_rows(&conn, "SELECT kind_tag FROM streams", (), |row| row.get(0))
                .await
                .unwrap();
        assert_eq!(kinds, ["bar1m"]);
    }

    #[tokio::test]
    async fn a_streams_row_with_a_malformed_symbol_is_skipped() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tap.db");
        drop(
            TursoTapLog::open(TursoTapLogConfig::embedded(&path))
                .await
                .unwrap(),
        );
        let db = open_database(&DbLocation::File(path)).await.unwrap();
        let conn = connect(&db).await.unwrap();
        conn.execute(
            "INSERT INTO streams (id, provider, symbol, kind_tag, shard_table) \
             VALUES ('x', 'alpaca', ' AAPL', 'trade', 'tap_1')",
            (),
        )
        .await
        .unwrap();
        assert!(super::load_registry(&conn).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_old_schema_tap_log_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tap.db");
        {
            let db = open_database(&DbLocation::File(path.clone()))
                .await
                .unwrap();
            let conn = connect(&db).await.unwrap();
            conn.execute("PRAGMA user_version = 20", ()).await.unwrap();
        }
        let Err(err) = TursoTapLog::open(TursoTapLogConfig::embedded(&path)).await else {
            panic!("a schema-20 tap log must be refused");
        };
        assert!(
            err.to_string().contains("schema version 20"),
            "unexpected error: {err}"
        );
    }

    fn trade(n: i64) -> MarketEvent {
        MarketEvent::Trade(Trade {
            instrument: inst(),
            source_ts: Timestamp(n),
            rx_ts: Timestamp(n),
            seq: Seq(n.cast_unsigned()),
            price: Price::from_units(100),
            size: Quantity::from_units(1),
        })
    }

    fn quote(n: i64) -> MarketEvent {
        MarketEvent::Quote(Quote {
            instrument: inst(),
            source_ts: Timestamp(n),
            rx_ts: Timestamp(n),
            seq: Seq(n.cast_unsigned()),
            bid: Price::from_units(99),
            bid_size: Quantity::from_units(1),
            ask: Price::from_units(101),
            ask_size: Quantity::from_units(1),
        })
    }

    /// A cache file must be refused by the version preflight BEFORE any DDL:
    /// the refusal must not pollute the file with `meta`/`streams`.
    #[tokio::test]
    async fn cache_file_is_refused_before_any_tap_ddl() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        drop(
            TursoCache::open(TursoCacheConfig::embedded(&path))
                .await
                .unwrap(),
        );

        let Err(err) = TursoTapLog::open(TursoTapLogConfig::embedded(&path)).await else {
            panic!("a cache file must refuse to open as a tap log");
        };
        assert!(
            err.to_string().contains("schema version"),
            "unexpected error: {err}"
        );

        let db = open_database(&DbLocation::File(path)).await.unwrap();
        let conn = connect(&db).await.unwrap();
        let leaked: Vec<String> = query_rows(
            &conn,
            "SELECT name FROM sqlite_master WHERE name IN ('meta', 'streams')",
            (),
            |row| row.get(0),
        )
        .await
        .unwrap();
        assert!(
            leaked.is_empty(),
            "tap-log DDL leaked into a cache file: {leaked:?}"
        );
    }

    /// A crash between shard allocation and the next batch commit leaves
    /// `meta.next_shard` stale; reopen must recompute it from the shard
    /// tables that exist rather than hand a live ordinal to a new stream.
    #[tokio::test]
    async fn stale_next_shard_is_recomputed_on_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tap.db");

        // Stream A allocates tap_000000 and commits.
        {
            let log = TursoTapLog::open(TursoTapLogConfig::embedded(&path))
                .await
                .unwrap();
            log.append(&trade(1)).await.unwrap();
            log.flush().await.unwrap();
        }

        // Simulate the crash window: the shard exists and is registered, but
        // the persisted counter never advanced.
        {
            let db = open_database(&DbLocation::File(path.clone()))
                .await
                .unwrap();
            let conn = connect(&db).await.unwrap();
            conn.execute("UPDATE meta SET next_shard = 0 WHERE id = 0", ())
                .await
                .unwrap();
        }

        // Stream B (same instrument, different kind) must get a fresh shard,
        // not tap_000000.
        {
            let log = TursoTapLog::open(TursoTapLogConfig::embedded(&path))
                .await
                .unwrap();
            log.append(&quote(2)).await.unwrap();
            log.flush().await.unwrap();
        }

        let db = open_database(&DbLocation::File(path)).await.unwrap();
        let conn = connect(&db).await.unwrap();
        let seen: Vec<(String, String)> = query_rows(
            &conn,
            "SELECT kind_tag, shard_table FROM streams ORDER BY kind_tag",
            (),
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .await
        .unwrap();
        assert_eq!(
            seen,
            vec![
                ("quote".to_string(), "tap_000001".to_string()),
                ("trade".to_string(), "tap_000000".to_string()),
            ],
            "the stale counter must not hand tap_000000 to a second stream"
        );
    }

    /// Creates `sql`'s tables in an unstamped file at `path`, asserts the tap
    /// log refuses it with `refusal`, and that the file is left as it was.
    async fn assert_unstamped_file_refused(sql: &[&str], tables: &[&str], refusal: &str) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("other.db");
        {
            let db = open_database(&DbLocation::File(path.clone()))
                .await
                .unwrap();
            let conn = connect(&db).await.unwrap();
            for statement in sql {
                conn.execute(*statement, ()).await.unwrap();
            }
        }

        let Err(err) = TursoTapLog::open(TursoTapLogConfig::embedded(&path)).await else {
            panic!("the file must refuse to open as a tap log");
        };
        assert!(err.to_string().contains(refusal), "unexpected error: {err}");

        let db = open_database(&DbLocation::File(path)).await.unwrap();
        let conn = connect(&db).await.unwrap();
        assert_eq!(table_names(&conn).await, tables);
        assert_eq!(read_user_version(&conn).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn an_unstamped_cache_file_is_refused_before_any_tap_log_ddl() {
        assert_unstamped_file_refused(
            &[
                "CREATE TABLE events_trade (source_ts INTEGER)",
                "CREATE TABLE coverage (segments TEXT)",
            ],
            &["coverage", "events_trade"],
            "a cache's tables",
        )
        .await;
    }

    #[tokio::test]
    async fn an_unstamped_file_holding_a_foreign_table_is_refused_as_a_tap_log() {
        assert_unstamped_file_refused(
            &["CREATE TABLE orders (id INTEGER)"],
            &["orders"],
            "tables no tap log owns (orders)",
        )
        .await;
    }
}
