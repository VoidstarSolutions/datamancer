//! Turso-backed [`HistoricalCache`] (and [`ReplaySource`]).
//!
//! Semantics ported 1:1 from the retired prior backend: one table per
//! kind (`events_{kind}`: `events_trade`, `events_bar1m`, …), a `coverage` table of
//! merged half-open segments per `(provider, symbol, kind, adjustment)`,
//! store-claims-exactly-the-key-range (so a fetched-but-empty range is not
//! re-fetched), adjustment-mode scoping of rows, and replay in `source_ts`
//! order (arrival order within one instant) with `Seq(0)` (the session re-stamps
//! `seq` on delivery).
//!
//! # Schema (one file per cache)
//!
//! Event tables share the composite PRIMARY KEY
//! `(provider, symbol, adjustment, source_ts, ord)`, where `ord` is an
//! event's place among the events of its instant in the batch that stored
//! it, in arrival order: several trades or quotes can share one
//! `source_ts`, and each is kept. The key is also the range-scan index, and
//! a read returns rows in `(source_ts, ord)` order. A store keeps only the
//! events inside the range it claims, after deleting that range, so every
//! instant's events come from one store and re-storing a range never
//! duplicates them. `coverage` rows are keyed by the composite
//! PRIMARY KEY `(provider, symbol, kind, adjustment)` — real columns, not
//! the prior backend's delimiter-joined string id, so a `|` in a symbol
//! can neither alias two keys nor make a row unparseable on catalog scan.
//! Segments are a JSON `[[from,to],…]` column. Schema version rides
//! `PRAGMA user_version`; a file written by an older cache version, or
//! left unstamped by one, is rebuilt empty at open (its data is refetched
//! from providers), and one from a newer version, or from another store,
//! is refused.
//!
//! # Writes
//!
//! All mutations go through the one mutex-guarded write connection inside a
//! `BEGIN`/`COMMIT` (see `turso_common` for why single-writer is load-bearing).

use std::collections::HashMap;
use std::path::Path;

use async_trait::async_trait;
use datamancer_core::{
    Adjustment, Bar, CacheCatalogEntry, CacheCoverage, CacheKey, Error, EventKind, GapSpan,
    HistoricalCache, Instrument, MarketEvent, Price, ProviderId, Quantity, Quote, ReplayRequest,
    ReplaySource, Result, Seq, Timestamp, Trade,
};
use futures::stream::{self, BoxStream, StreamExt};
use tokio::sync::Mutex;

use super::coverage::CoverageDoc;
use super::turso_common::{
    ALL_KINDS, DbLocation, connect, event_columns, execute_retry, open_database,
    preflight_user_version, query_rows, read_user_version, stamp_user_version,
};

/// `PRAGMA user_version` for this cache's schema. Fresh lineage (no carry-over
/// from the prior backend's numbering). Deliberately disjoint from the tap
/// log's range (cache uses the `1x` band, tap log the `2x` band) so a file
/// opened as the wrong store type is refused by the version guard instead of
/// silently colliding. 11: coverage keyed by real columns instead of a
/// `|`-joined id string. 13: event rows keyed by their place within their
/// instant (`ord`), so events sharing a `source_ts` are all kept.
const CACHE_SCHEMA_VERSION: i64 = 13;

/// The lowest `user_version` of the cache's band. A file stamped in
/// `CACHE_BAND_FLOOR..CACHE_SCHEMA_VERSION` was written by an older cache
/// and is rebuilt at open.
const CACHE_BAND_FLOOR: i64 = 10;

/// Where the cache is stored.
#[derive(Clone, Debug)]
pub enum TursoCacheConfig {
    /// In-process, ephemeral. Good for tests.
    Memory,
    /// A database file at `path` (parent directories created if absent).
    Embedded { path: std::path::PathBuf },
}

impl TursoCacheConfig {
    /// Convenience: an embedded cache at `path`.
    pub fn embedded(path: impl AsRef<Path>) -> Self {
        Self::Embedded {
            path: path.as_ref().to_path_buf(),
        }
    }
}

/// Turso-backed historical cache.
pub struct TursoCache {
    db: ::turso::Database,
    /// The one write connection; every mutation locks it (single-writer
    /// discipline — see `turso_common`). Reads open their own connections.
    write: Mutex<::turso::Connection>,
}

impl TursoCache {
    /// Open the cache, creating the schema on first use.
    ///
    /// # Errors
    ///
    /// `Error::Storage` if the engine fails to open, schema creation fails,
    /// or the file's `user_version` is neither this build's nor an older
    /// cache's (a cache written by an older version is rebuilt empty), or
    /// the file is unstamped and holds a tap log's tables.
    pub async fn open(cfg: TursoCacheConfig) -> Result<Self> {
        let location = match cfg {
            TursoCacheConfig::Memory => DbLocation::Memory,
            TursoCacheConfig::Embedded { path } => DbLocation::File(path),
        };
        let db = open_database(&location).await?;
        let write = connect(&db).await?;
        // Version preflight BEFORE any DDL: a tap-log file (or a
        // wrong-generation cache) is refused without polluting it with this
        // store's tables. Stamp only after the schema exists.
        let fresh = preflight_cache(&write).await?;
        for kind in ALL_KINDS {
            let table = Self::table_for(kind);
            let cols = event_columns(kind);
            execute_retry(
                &write,
                &format!(
                    "CREATE TABLE IF NOT EXISTS {table} (\
                       provider TEXT NOT NULL, symbol TEXT NOT NULL, \
                       adjustment TEXT NOT NULL, source_ts INTEGER NOT NULL, \
                       ord INTEGER NOT NULL, rx_ts INTEGER NOT NULL, {cols}, \
                       PRIMARY KEY (provider, symbol, adjustment, source_ts, ord))"
                ),
                (),
            )
            .await?;
        }
        execute_retry(
            &write,
            "CREATE TABLE IF NOT EXISTS coverage (\
               provider TEXT NOT NULL, symbol TEXT NOT NULL, \
               kind TEXT NOT NULL, adjustment TEXT NOT NULL, \
               segments TEXT NOT NULL, event_count INTEGER NOT NULL, \
               PRIMARY KEY (provider, symbol, kind, adjustment))",
            (),
        )
        .await?;
        if fresh {
            stamp_user_version(&write, CACHE_SCHEMA_VERSION).await?;
        }
        Ok(Self {
            db,
            write: Mutex::new(write),
        })
    }

    /// The table holding `kind`'s rows, named from core's kind text
    /// (`events_trade`, `events_bar1m`).
    pub(crate) fn table_for(kind: EventKind) -> String {
        format!("events_{kind}")
    }

    /// Logical bytes per stored row (fixed numeric fields only) — same
    /// best-effort estimate the prior backend reported.
    const fn bytes_per_row(kind: EventKind) -> u64 {
        match kind {
            EventKind::Trade => 4 * 8,
            EventKind::Quote => 6 * 8,
            EventKind::Bar(_) => 7 * 8,
        }
    }

    /// Trades/quotes are never corporate-action adjusted: they store under
    /// `Raw` regardless of the key's mode; only bars segregate by mode.
    pub(crate) fn effective_adjustment(key: &CacheKey) -> Adjustment {
        match key.kind {
            EventKind::Bar(_) => key.adjustment,
            EventKind::Trade | EventKind::Quote => Adjustment::Raw,
        }
    }

    /// Loads the coverage doc for `key`, if any.
    async fn load_coverage(
        conn: &::turso::Connection,
        key: &CacheKey,
    ) -> Result<Option<CoverageDoc>> {
        let raw = query_rows(
            conn,
            "SELECT segments, event_count FROM coverage \
             WHERE provider = ?1 AND symbol = ?2 AND kind = ?3 AND adjustment = ?4",
            (
                key.instrument.provider().as_str(),
                key.instrument.symbol(),
                key.kind.to_string(),
                Self::effective_adjustment(key).as_str(),
            ),
            |row| Ok((row.get::<String>(0)?, row.get::<i64>(1)?)),
        )
        .await?
        .into_iter()
        .next();
        match raw {
            None => Ok(None),
            Some((segments_json, event_count)) => {
                let segments: Vec<(i64, i64)> = serde_json::from_str(&segments_json)
                    .map_err(|e| Error::Storage(format!("coverage segments decode: {e}")))?;
                Ok(Some(CoverageDoc {
                    segments,
                    event_count: event_count.cast_unsigned(),
                }))
            }
        }
    }

    /// Counts rows for `key` in `[from, to)`.
    async fn count_events_in(
        conn: &::turso::Connection,
        key: &CacheKey,
        from: i64,
        to: i64,
    ) -> Result<u64> {
        let table = Self::table_for(key.kind);
        let n = query_rows(
            conn,
            &format!(
                "SELECT count(*) FROM {table} \
                 WHERE provider = ?1 AND symbol = ?2 AND adjustment = ?3 \
                 AND source_ts >= ?4 AND source_ts < ?5"
            ),
            (
                key.instrument.provider().as_str(),
                key.instrument.symbol(),
                Self::effective_adjustment(key).as_str(),
                from,
                to,
            ),
            |row| row.get::<i64>(0),
        )
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| Error::Storage("count(*) returned no row".to_string()))?;
        Ok(n.cast_unsigned())
    }
}

#[async_trait]
impl HistoricalCache for TursoCache {
    async fn lookup(&self, key: &CacheKey) -> Result<Option<CacheCoverage>> {
        let conn = connect(&self.db).await?;
        let Some(doc) = Self::load_coverage(&conn, key).await? else {
            return Ok(None);
        };
        let Some((from, to)) = doc.intersect(key.from.0, key.to.0) else {
            return Ok(None);
        };
        let count = Self::count_events_in(&conn, key, from, to).await?;
        Ok(Some(CacheCoverage {
            from: Timestamp(from),
            to: Timestamp(to),
            event_count: count,
            first_seq: None,
            last_seq: None,
        }))
    }

    async fn store(&self, key: &CacheKey, events: &[MarketEvent]) -> Result<()> {
        let write = self.write.lock().await;
        execute_retry(&write, "BEGIN", ()).await?;
        let res = store_in_tx(&write, key, events).await;
        match res {
            Ok(()) => match execute_retry(&write, "COMMIT", ()).await {
                Ok(_) => Ok(()),
                Err(e) => {
                    // A failed COMMIT can still leave the transaction open on
                    // the shared write connection; every later BEGIN would
                    // then fail until the process restarts. Best-effort
                    // rollback so the connection is usable again — the
                    // original COMMIT error is still the story.
                    let _ = write.execute("ROLLBACK", ()).await;
                    Err(e)
                }
            },
            Err(e) => {
                // Best-effort rollback; the original error is the story.
                let _ = write.execute("ROLLBACK", ()).await;
                Err(e)
            }
        }
    }

    async fn gaps(&self, key: &CacheKey) -> Result<Vec<GapSpan>> {
        let conn = connect(&self.db).await?;
        let doc = Self::load_coverage(&conn, key).await?.unwrap_or_default();
        Ok(doc
            .gaps_within(key.from.0, key.to.0)
            .into_iter()
            .map(|(a, b)| GapSpan::new(Timestamp(a), Timestamp(b)))
            .collect())
    }

    async fn catalog(&self) -> Result<Vec<CacheCatalogEntry>> {
        let conn = connect(&self.db).await?;
        let rows = query_rows(
            &conn,
            "SELECT provider, symbol, kind, adjustment, segments, event_count FROM coverage",
            (),
            |row| {
                Ok((
                    row.get::<String>(0)?,
                    row.get::<String>(1)?,
                    row.get::<String>(2)?,
                    row.get::<String>(3)?,
                    row.get::<String>(4)?,
                    row.get::<i64>(5)?,
                ))
            },
        )
        .await?;
        let mut entries = Vec::new();
        for (provider, symbol, kind_token, adjustment_token, segments_json, event_count) in rows {
            let Ok(kind) = kind_token.parse::<EventKind>() else {
                tracing::warn!(provider = %provider, symbol = %symbol, kind = %kind_token,
                    "skipping coverage row with unknown kind token");
                continue;
            };
            let Ok(adjustment) = adjustment_token.parse::<Adjustment>() else {
                tracing::warn!(provider = %provider, symbol = %symbol,
                    adjustment = %adjustment_token,
                    "skipping coverage row with unknown adjustment token");
                continue;
            };
            let segments: Vec<(i64, i64)> = match serde_json::from_str(&segments_json) {
                Ok(s) => s,
                Err(e) => {
                    tracing::warn!(provider = %provider, symbol = %symbol, error = %e,
                        "skipping coverage row with undecodable segments");
                    continue;
                }
            };
            let Ok(provider_id) = provider.parse::<ProviderId>() else {
                tracing::warn!(provider = %provider, symbol = %symbol,
                    "skipping coverage row whose provider is not a well-formed id");
                continue;
            };
            // `store` writes only an `Instrument`'s symbol, which reads back,
            // and preflight refuses an older version's file, so only a hand
            // edit reaches this skip.
            let Ok(instrument) = Instrument::new(provider_id, symbol.as_str()) else {
                tracing::warn!(provider = %provider, symbol = %symbol,
                    "skipping coverage row whose symbol is not a well-formed symbol");
                continue;
            };
            let event_count = event_count.cast_unsigned();
            let est_bytes = Some(event_count.saturating_mul(Self::bytes_per_row(kind)));
            entries.push(
                CacheCatalogEntry::new(
                    instrument,
                    kind,
                    adjustment,
                    segments
                        .into_iter()
                        .map(|(a, b)| GapSpan::new(Timestamp(a), Timestamp(b)))
                        .collect(),
                    event_count,
                )
                .with_est_bytes(est_bytes),
            );
        }
        Ok(entries)
    }

    fn as_replay_source(&self, key: CacheKey) -> Box<dyn ReplaySource> {
        // Cheap handle: clones the shared `Database` and the requested key so
        // `open` can run its own scan later, independent of this cache value.
        Box::new(TursoCacheReplaySource {
            db: self.db.clone(),
            key,
        })
    }
}

/// The cache's version preflight: [`preflight_user_version`], except that a
/// file written by an older cache version is rebuilt: its event tables and
/// coverage are dropped and it reads as fresh, so the caller recreates the
/// schema and stamps it. A file at `user_version` 0 that already holds a
/// cache table was left unstamped by an older build (the stamp runs last),
/// so it is rebuilt the same way; one that holds a tap log's tables is
/// refused. Dropping is idempotent, so a rebuild cut short is finished at
/// the next open. Returns `true` when the schema must be created and
/// stamped.
async fn preflight_cache(conn: &::turso::Connection) -> Result<bool> {
    let version = read_user_version(conn).await?;
    if version == 0 {
        return preflight_unstamped(conn).await;
    }
    if !(CACHE_BAND_FLOOR..CACHE_SCHEMA_VERSION).contains(&version) {
        return preflight_user_version(conn, CACHE_SCHEMA_VERSION, "cache").await;
    }
    rebuild(conn, version).await?;
    Ok(true)
}

/// The preflight of a file at `user_version` 0: fresh when it holds no
/// table, rebuilt when it holds a cache table an older build left
/// unstamped, refused when it holds a tap log's (`meta`, `streams`).
async fn preflight_unstamped(conn: &::turso::Connection) -> Result<bool> {
    let tables = query_rows(
        conn,
        "SELECT name FROM sqlite_master WHERE type = 'table'",
        (),
        |row| row.get::<String>(0),
    )
    .await?;
    if tables.iter().any(|t| t == "meta" || t == "streams") {
        return Err(Error::Storage(
            "cache: the file at schema version 0 holds a tap log's tables; \
             open it as a tap log or delete the file"
                .to_string(),
        ));
    }
    let cache_tables: Vec<String> = ALL_KINDS
        .into_iter()
        .map(TursoCache::table_for)
        .chain(["coverage".to_string()])
        .collect();
    if tables.iter().any(|t| cache_tables.contains(t)) {
        rebuild(conn, 0).await?;
    }
    Ok(true)
}

/// Drop the cache's event tables and coverage, written under `from`, so the
/// caller recreates them for this build's schema.
async fn rebuild(conn: &::turso::Connection, from: i64) -> Result<()> {
    for kind in ALL_KINDS {
        let table = TursoCache::table_for(kind);
        execute_retry(conn, &format!("DROP TABLE IF EXISTS {table}"), ()).await?;
    }
    execute_retry(conn, "DROP TABLE IF EXISTS coverage", ()).await?;
    tracing::info!(
        from,
        to = CACHE_SCHEMA_VERSION,
        "history cache rebuilt for a new schema; its history is fetched again"
    );
    Ok(())
}

/// The body of `store`, run inside the write transaction. Replaces the
/// claimed range (mode-scoped DELETE, then an INSERT of each event inside
/// it, numbered by its place within its instant), then updates
/// coverage: merge the key range in, recount rows over the merged segments
/// (so re-stores do not drift the count upward), and upsert the doc — all
/// atomically with the row writes.
#[allow(
    clippy::too_many_lines,
    reason = "linear delete/insert-per-kind/coverage-update pipeline kept inline; \
              extraction would obscure the single-transaction ordering"
)]
async fn store_in_tx(
    write: &::turso::Connection,
    key: &CacheKey,
    events: &[MarketEvent],
) -> Result<()> {
    let table = TursoCache::table_for(key.kind);
    let provider = key.instrument.provider().as_str();
    let symbol = key.instrument.symbol();
    let adj_mode = TursoCache::effective_adjustment(key);
    let adj = adj_mode.as_str();

    execute_retry(
        write,
        &format!(
            "DELETE FROM {table} WHERE provider = ?1 AND symbol = ?2 \
             AND adjustment = ?3 AND source_ts >= ?4 AND source_ts < ?5"
        ),
        (provider, symbol, adj, key.from.0, key.to.0),
    )
    .await?;

    // Only the events inside the claim are kept: the DELETE above cleared
    // exactly the claim, so each instant's events all come from this one
    // batch and `ord` counts from 0. An event outside the claim is not
    // covered by it, and storing it could only collide with an instant
    // another store owns.
    let mut ords: HashMap<i64, i64> = HashMap::new();
    for ev in events {
        let ts = match ev {
            MarketEvent::Trade(t) => t.source_ts,
            MarketEvent::Quote(q) => q.source_ts,
            MarketEvent::Bar(b) => b.source_ts,
            _ => continue,
        };
        if ts < key.from || ts >= key.to {
            continue;
        }
        let next = ords.entry(ts.0).or_insert(0);
        let ord = *next;
        *next += 1;
        match ev {
            MarketEvent::Trade(t) => {
                execute_retry(
                    write,
                    &format!(
                        "INSERT INTO {table} \
                         (provider, symbol, adjustment, source_ts, ord, rx_ts, \
                          price_raw, size_raw) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)"
                    ),
                    (
                        provider,
                        symbol,
                        adj,
                        t.source_ts.0,
                        ord,
                        t.rx_ts.0,
                        t.price.raw(),
                        t.size.raw().cast_signed(),
                    ),
                )
                .await?;
            }
            MarketEvent::Quote(q) => {
                execute_retry(
                    write,
                    &format!(
                        "INSERT INTO {table} \
                         (provider, symbol, adjustment, source_ts, ord, rx_ts, \
                          bid_raw, bid_size_raw, ask_raw, ask_size_raw) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)"
                    ),
                    (
                        provider,
                        symbol,
                        adj,
                        q.source_ts.0,
                        ord,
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
                    write,
                    &format!(
                        "INSERT INTO {table} \
                         (provider, symbol, adjustment, source_ts, ord, rx_ts, \
                          open_raw, high_raw, low_raw, close_raw, volume_raw) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)"
                    ),
                    (
                        provider,
                        symbol,
                        adj,
                        b.source_ts.0,
                        ord,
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
    }

    // Coverage reflects exactly the caller-asserted key range, NOT the span
    // of whatever events arrived (fetched-but-empty ranges stay covered).
    let mut doc = TursoCache::load_coverage(write, key)
        .await?
        .unwrap_or_default();
    doc.merge_in(key.from.0, key.to.0, 0);
    let mut total: u64 = 0;
    for &(seg_from, seg_to) in &doc.segments {
        total =
            total.saturating_add(TursoCache::count_events_in(write, key, seg_from, seg_to).await?);
    }
    doc.event_count = total;
    let segments_json = serde_json::to_string(&doc.segments)
        .map_err(|e| Error::Storage(format!("coverage segments encode: {e}")))?;
    execute_retry(
        write,
        "INSERT OR REPLACE INTO coverage \
         (provider, symbol, kind, adjustment, segments, event_count) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        (
            provider,
            symbol,
            key.kind.to_string(),
            adj,
            segments_json,
            doc.event_count.cast_signed(),
        ),
    )
    .await?;
    Ok(())
}

/// Cache replay source: replays `key`'s rows (narrowed by the incoming
/// [`ReplayRequest`]) in `source_ts` ascending order, and within one
/// instant in the order its events arrived.
struct TursoCacheReplaySource {
    db: ::turso::Database,
    key: CacheKey,
}

#[async_trait]
impl ReplaySource for TursoCacheReplaySource {
    #[allow(
        clippy::too_many_lines,
        reason = "one match arm per event kind, each a linear query/decode/push loop; \
                  splitting per-kind would scatter the shared row-decode shape across \
                  several small functions for no clarity gain"
    )]
    async fn open(&self, request: ReplayRequest) -> Result<BoxStream<'static, MarketEvent>> {
        // `ReplayRequest` may narrow the cache key; intersect from/to,
        // instruments, and kinds exactly as the prior source did.
        let kind = self.key.kind;
        let from = request.from.0.max(self.key.from.0);
        let to = request.to.0.min(self.key.to.0);
        let instrument_matches =
            request.instruments.is_empty() || request.instruments.contains(&self.key.instrument);
        if !instrument_matches
            || (!request.kinds.is_empty() && !request.kinds.contains(&kind))
            || from >= to
        {
            return Ok(stream::empty().boxed());
        }
        let conn = connect(&self.db).await?;
        let table = TursoCache::table_for(kind);
        let adj_mode = TursoCache::effective_adjustment(&self.key);
        let params = (
            self.key.instrument.provider().as_str(),
            self.key.instrument.symbol(),
            adj_mode.as_str(),
            from,
            to,
        );
        let instrument = self.key.instrument.clone();
        let events: Vec<MarketEvent> = match kind {
            EventKind::Trade => {
                query_rows(
                    &conn,
                    &format!(
                        "SELECT source_ts, rx_ts, price_raw, size_raw FROM {table} \
                         WHERE provider = ?1 AND symbol = ?2 AND adjustment = ?3 \
                         AND source_ts >= ?4 AND source_ts < ?5 \
                         ORDER BY source_ts ASC, ord ASC"
                    ),
                    params,
                    |row| {
                        let size_raw: i64 = row.get(3)?;
                        Ok(MarketEvent::Trade(Trade {
                            instrument: instrument.clone(),
                            source_ts: Timestamp(row.get(0)?),
                            rx_ts: Timestamp(row.get(1)?),
                            seq: Seq(0),
                            price: Price::from_raw(row.get(2)?),
                            size: Quantity::from_raw(size_raw.cast_unsigned()),
                        }))
                    },
                )
                .await?
            }
            EventKind::Quote => {
                query_rows(
                    &conn,
                    &format!(
                        "SELECT source_ts, rx_ts, bid_raw, bid_size_raw, ask_raw, ask_size_raw \
                         FROM {table} \
                         WHERE provider = ?1 AND symbol = ?2 AND adjustment = ?3 \
                         AND source_ts >= ?4 AND source_ts < ?5 \
                         ORDER BY source_ts ASC, ord ASC"
                    ),
                    params,
                    |row| {
                        let bid_size: i64 = row.get(3)?;
                        let ask_size: i64 = row.get(5)?;
                        Ok(MarketEvent::Quote(Quote {
                            instrument: instrument.clone(),
                            source_ts: Timestamp(row.get(0)?),
                            rx_ts: Timestamp(row.get(1)?),
                            seq: Seq(0),
                            bid: Price::from_raw(row.get(2)?),
                            bid_size: Quantity::from_raw(bid_size.cast_unsigned()),
                            ask: Price::from_raw(row.get(4)?),
                            ask_size: Quantity::from_raw(ask_size.cast_unsigned()),
                        }))
                    },
                )
                .await?
            }
            EventKind::Bar(interval) => {
                query_rows(
                    &conn,
                    &format!(
                        "SELECT source_ts, rx_ts, open_raw, high_raw, low_raw, close_raw, \
                         volume_raw FROM {table} \
                         WHERE provider = ?1 AND symbol = ?2 AND adjustment = ?3 \
                         AND source_ts >= ?4 AND source_ts < ?5 \
                         ORDER BY source_ts ASC, ord ASC"
                    ),
                    params,
                    |row| {
                        let volume_raw: i64 = row.get(6)?;
                        Ok(MarketEvent::Bar(Bar {
                            instrument: instrument.clone(),
                            interval,
                            source_ts: Timestamp(row.get(0)?),
                            rx_ts: Timestamp(row.get(1)?),
                            seq: Seq(0),
                            open: Price::from_raw(row.get(2)?),
                            high: Price::from_raw(row.get(3)?),
                            low: Price::from_raw(row.get(4)?),
                            close: Price::from_raw(row.get(5)?),
                            volume: Quantity::from_raw(volume_raw.cast_unsigned()),
                        }))
                    },
                )
                .await?
            }
        };
        Ok(stream::iter(events).boxed())
    }
}

#[cfg(test)]
mod tests {
    use super::super::turso_common::{
        DbLocation, connect, open_database, query_rows, read_user_version,
    };
    use super::super::turso_tap_log::{TursoTapLog, TursoTapLogConfig};
    use super::{CACHE_SCHEMA_VERSION, TursoCache, TursoCacheConfig};
    use datamancer_core::{
        Adjustment, Bar, BarInterval, CacheKey, EventKind, HistoricalCache, Instrument,
        MarketEvent, Price, ProviderId, Quantity, Seq, Timestamp,
    };

    fn bar_1m(ts: i64) -> MarketEvent {
        MarketEvent::Bar(Bar {
            instrument: Instrument::from_static(ProviderId::from_static("alpaca"), "AAPL"),
            interval: BarInterval::OneMinute,
            source_ts: Timestamp(ts),
            rx_ts: Timestamp(ts),
            seq: Seq(0),
            open: Price::from_units(1),
            high: Price::from_units(1),
            low: Price::from_units(1),
            close: Price::from_units(1),
            volume: Quantity::from_units(1),
        })
    }

    #[tokio::test]
    async fn cache_coverage_stores_core_kind_text() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        let cache = TursoCache::open(TursoCacheConfig::embedded(&path))
            .await
            .unwrap();
        let MarketEvent::Bar(bar) = bar_1m(10) else {
            unreachable!()
        };
        let key = CacheKey {
            instrument: bar.instrument.clone(),
            kind: EventKind::Bar(BarInterval::OneMinute),
            from: Timestamp(0),
            to: Timestamp(100),
            adjustment: Adjustment::default(),
        };
        cache.store(&key, &[bar_1m(10)]).await.unwrap();
        drop(cache);

        let db = open_database(&DbLocation::File(path)).await.unwrap();
        let conn = connect(&db).await.unwrap();
        let kinds: Vec<String> =
            query_rows(&conn, "SELECT kind FROM coverage", (), |row| row.get(0))
                .await
                .unwrap();
        assert_eq!(kinds, ["bar1m"]);
        let tables: Vec<String> = query_rows(
            &conn,
            "SELECT name FROM sqlite_master WHERE name = 'events_bar1m'",
            (),
            |row| row.get(0),
        )
        .await
        .unwrap();
        assert_eq!(tables, ["events_bar1m"]);
    }

    #[tokio::test]
    async fn a_coverage_row_with_a_malformed_symbol_is_left_out_of_the_catalog() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        let cache = TursoCache::open(TursoCacheConfig::embedded(&path))
            .await
            .unwrap();
        let MarketEvent::Bar(bar) = bar_1m(10) else {
            unreachable!()
        };
        let key = CacheKey {
            instrument: bar.instrument.clone(),
            kind: EventKind::Bar(BarInterval::OneMinute),
            from: Timestamp(0),
            to: Timestamp(100),
            adjustment: Adjustment::default(),
        };
        cache.store(&key, &[bar_1m(10)]).await.unwrap();
        {
            let db = open_database(&DbLocation::File(path.clone()))
                .await
                .unwrap();
            let conn = connect(&db).await.unwrap();
            conn.execute(
                "INSERT INTO coverage (provider, symbol, kind, adjustment, segments, event_count) \
                 VALUES ('alpaca', ' AAPL', 'bar1m', 'all', '[[0,100]]', 1)",
                (),
            )
            .await
            .unwrap();
        }
        let catalog = cache.catalog().await.unwrap();
        assert_eq!(catalog.len(), 1, "{catalog:?}");
        assert_eq!(catalog[0].instrument, bar.instrument);
    }

    /// The cache's schema before events of one instant were kept apart:
    /// one row per instant, and its `PRAGMA user_version`.
    const PREVIOUS_SCHEMA_VERSION: i64 = 12;

    async fn user_version(conn: &::turso::Connection) -> i64 {
        read_user_version(conn).await.unwrap()
    }

    /// A cache written by an older version is rebuilt: it opens, its rows
    /// and coverage are gone, and it carries this build's version.
    #[tokio::test]
    async fn an_old_schema_cache_is_rebuilt() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        {
            let db = open_database(&DbLocation::File(path.clone()))
                .await
                .unwrap();
            let conn = connect(&db).await.unwrap();
            for sql in [
                "CREATE TABLE events_trade (\
                   provider TEXT NOT NULL, symbol TEXT NOT NULL, \
                   adjustment TEXT NOT NULL, source_ts INTEGER NOT NULL, \
                   rx_ts INTEGER NOT NULL, price_raw INTEGER NOT NULL, \
                   size_raw INTEGER NOT NULL, \
                   PRIMARY KEY (provider, symbol, adjustment, source_ts))",
                "CREATE TABLE coverage (\
                   provider TEXT NOT NULL, symbol TEXT NOT NULL, \
                   kind TEXT NOT NULL, adjustment TEXT NOT NULL, \
                   segments TEXT NOT NULL, event_count INTEGER NOT NULL, \
                   PRIMARY KEY (provider, symbol, kind, adjustment))",
                "INSERT INTO events_trade VALUES ('alpaca', 'AAPL', 'all', 10, 10, 1, 1)",
                "INSERT INTO coverage VALUES ('alpaca', 'AAPL', 'trade', 'all', '[[0,100]]', 1)",
            ] {
                conn.execute(sql, ()).await.unwrap();
            }
            conn.execute(
                &format!("PRAGMA user_version = {PREVIOUS_SCHEMA_VERSION}"),
                (),
            )
            .await
            .unwrap();
        }

        let cache = TursoCache::open(TursoCacheConfig::embedded(&path))
            .await
            .unwrap();
        assert!(cache.catalog().await.unwrap().is_empty());
        let conn = connect(&cache.db).await.unwrap();
        let rows: Vec<i64> = query_rows(&conn, "SELECT source_ts FROM events_trade", (), |row| {
            row.get(0)
        })
        .await
        .unwrap();
        assert!(rows.is_empty(), "old rows survived the rebuild: {rows:?}");
        assert_eq!(user_version(&conn).await, CACHE_SCHEMA_VERSION);
        drop(conn);
        drop(cache);

        // The rebuilt file reopens as it is.
        let cache = TursoCache::open(TursoCacheConfig::embedded(&path))
            .await
            .unwrap();
        let conn = connect(&cache.db).await.unwrap();
        assert_eq!(user_version(&conn).await, CACHE_SCHEMA_VERSION);
    }

    /// A cache written by a newer version is refused, never rebuilt.
    #[tokio::test]
    async fn a_newer_schema_cache_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        let newer = CACHE_SCHEMA_VERSION + 1;
        {
            let db = open_database(&DbLocation::File(path.clone()))
                .await
                .unwrap();
            let conn = connect(&db).await.unwrap();
            conn.execute(&format!("PRAGMA user_version = {newer}"), ())
                .await
                .unwrap();
        }
        let Err(err) = TursoCache::open(TursoCacheConfig::embedded(&path)).await else {
            panic!("a newer cache must be refused");
        };
        assert!(
            err.to_string().contains(&format!("schema version {newer}")),
            "unexpected error: {err}"
        );
    }

    /// A tap-log file must be refused by the version preflight BEFORE any
    /// DDL: the refusal must not pollute the file with cache tables.
    #[tokio::test]
    async fn tap_log_file_is_refused_before_any_cache_ddl() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tap.db");
        drop(
            TursoTapLog::open(TursoTapLogConfig::embedded(&path))
                .await
                .unwrap(),
        );

        let Err(err) = TursoCache::open(TursoCacheConfig::embedded(&path)).await else {
            panic!("a tap-log file must refuse to open as a cache");
        };
        assert!(
            err.to_string().contains("schema version"),
            "unexpected error: {err}"
        );

        let db = open_database(&DbLocation::File(path)).await.unwrap();
        let conn = connect(&db).await.unwrap();
        let leaked: Vec<String> = query_rows(
            &conn,
            "SELECT name FROM sqlite_master WHERE name IN ('coverage', 'events_trade')",
            (),
            |row| row.get(0),
        )
        .await
        .unwrap();
        assert!(
            leaked.is_empty(),
            "cache DDL leaked into a tap-log file: {leaked:?}"
        );
    }

    /// A cache file whose schema an older build created but did not stamp
    /// (its open stopped before the stamp, which runs last) reads
    /// `user_version` 0 with `ord`-less tables: it is rebuilt, not taken as
    /// fresh, so a store works.
    #[tokio::test]
    async fn an_unstamped_old_schema_file_is_usable_after_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        {
            let db = open_database(&DbLocation::File(path.clone()))
                .await
                .unwrap();
            let conn = connect(&db).await.unwrap();
            // The schema-12 DDL for the bar table and coverage, unstamped.
            for sql in [
                "CREATE TABLE events_bar1m (\
                   provider TEXT NOT NULL, symbol TEXT NOT NULL, \
                   adjustment TEXT NOT NULL, source_ts INTEGER NOT NULL, \
                   rx_ts INTEGER NOT NULL, open_raw INTEGER NOT NULL, \
                   high_raw INTEGER NOT NULL, low_raw INTEGER NOT NULL, \
                   close_raw INTEGER NOT NULL, volume_raw INTEGER NOT NULL, \
                   PRIMARY KEY (provider, symbol, adjustment, source_ts))",
                "CREATE TABLE coverage (\
                   provider TEXT NOT NULL, symbol TEXT NOT NULL, \
                   kind TEXT NOT NULL, adjustment TEXT NOT NULL, \
                   segments TEXT NOT NULL, event_count INTEGER NOT NULL, \
                   PRIMARY KEY (provider, symbol, kind, adjustment))",
            ] {
                conn.execute(sql, ()).await.unwrap();
            }
        }
        let cache = TursoCache::open(TursoCacheConfig::embedded(&path))
            .await
            .unwrap();
        let MarketEvent::Bar(bar) = bar_1m(10) else {
            unreachable!()
        };
        let key = CacheKey {
            instrument: bar.instrument.clone(),
            kind: EventKind::Bar(BarInterval::OneMinute),
            from: Timestamp(0),
            to: Timestamp(100),
            adjustment: Adjustment::default(),
        };
        let stored = cache.store(&key, &[bar_1m(10)]).await;
        assert!(
            stored.is_ok(),
            "store on the opened cache failed: {stored:?}"
        );
    }

    /// A tap-log file its build left unstamped (`meta` and `streams`
    /// exist, `user_version` 0) is refused, not rebuilt, and no cache table
    /// is created in it.
    #[tokio::test]
    async fn an_unstamped_tap_log_file_is_refused_before_any_cache_ddl() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tap.db");
        {
            let db = open_database(&DbLocation::File(path.clone()))
                .await
                .unwrap();
            let conn = connect(&db).await.unwrap();
            for sql in [
                "CREATE TABLE meta (id INTEGER PRIMARY KEY CHECK (id = 0), \
                   next_shard INTEGER NOT NULL, next_ord INTEGER NOT NULL)",
                "CREATE TABLE streams (id TEXT PRIMARY KEY, \
                   provider TEXT NOT NULL, symbol TEXT NOT NULL, \
                   kind_tag TEXT NOT NULL, shard_table TEXT NOT NULL)",
            ] {
                conn.execute(sql, ()).await.unwrap();
            }
        }

        let Err(err) = TursoCache::open(TursoCacheConfig::embedded(&path)).await else {
            panic!("an unstamped tap-log file must refuse to open as a cache");
        };
        assert!(
            err.to_string().contains("tap log"),
            "unexpected error: {err}"
        );

        let db = open_database(&DbLocation::File(path)).await.unwrap();
        let conn = connect(&db).await.unwrap();
        let tables: Vec<String> = query_rows(
            &conn,
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name",
            (),
            |row| row.get(0),
        )
        .await
        .unwrap();
        assert_eq!(tables, ["meta", "streams"]);
        assert_eq!(user_version(&conn).await, 0);
    }
}
