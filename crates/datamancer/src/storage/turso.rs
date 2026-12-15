//! Turso-backed [`HistoricalCache`] (and [`ReplaySource`]).
//!
//! Semantics ported 1:1 from the retired prior backend: one table per
//! kind (`events_{kind}`: `events_trade`, `events_bar1m`, …), a `coverage` table of
//! merged half-open segments per `(provider, symbol, kind, adjustment)`,
//! store-claims-exactly-the-key-range (so a fetched-but-empty range is not
//! re-fetched), adjustment-mode scoping of rows, and replay in `source_ts`
//! order with `Seq(0)` (the session re-stamps `seq` on delivery).
//!
//! # Schema (one file per cache)
//!
//! Event tables share the composite PRIMARY KEY
//! `(provider, symbol, adjustment, source_ts)` — it is both the upsert
//! identity (re-ingest overwrites) and the range-scan index the prior
//! module doc wished for. `coverage` rows are keyed by the composite
//! PRIMARY KEY `(provider, symbol, kind, adjustment)` — real columns, not
//! the prior backend's delimiter-joined string id, so a `|` in a symbol
//! can neither alias two keys nor make a row unparseable on catalog scan.
//! Segments are a JSON `[[from,to],…]` column. Schema version rides
//! `PRAGMA user_version`.
//!
//! # Writes
//!
//! All mutations go through the one mutex-guarded write connection inside a
//! `BEGIN`/`COMMIT` (see `turso_common` for why single-writer is load-bearing).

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
    preflight_user_version, query_rows, stamp_user_version,
};

/// `PRAGMA user_version` for this cache's schema. Fresh lineage (no carry-over
/// from the prior backend's numbering). Deliberately disjoint from the tap
/// log's range (cache uses the `1x` band, tap log the `2x` band) so a file
/// opened as the wrong store type is refused by the version guard instead of
/// silently colliding. 11: coverage keyed by real columns instead of a
/// `|`-joined id string.
const CACHE_SCHEMA_VERSION: i64 = 12;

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
    /// or the file's `user_version` does not match this build.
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
        let fresh = preflight_user_version(&write, CACHE_SCHEMA_VERSION, "cache").await?;
        for kind in ALL_KINDS {
            let table = Self::table_for(kind);
            let cols = event_columns(kind);
            execute_retry(
                &write,
                &format!(
                    "CREATE TABLE IF NOT EXISTS {table} (\
                       provider TEXT NOT NULL, symbol TEXT NOT NULL, \
                       adjustment TEXT NOT NULL, source_ts INTEGER NOT NULL, \
                       rx_ts INTEGER NOT NULL, {cols}, \
                       PRIMARY KEY (provider, symbol, adjustment, source_ts))"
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

/// The body of `store`, run inside the write transaction. Replaces the
/// claimed range (mode-scoped DELETE then INSERT OR REPLACE), then updates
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

    for ev in events {
        match ev {
            MarketEvent::Trade(t) => {
                execute_retry(
                    write,
                    &format!(
                        "INSERT OR REPLACE INTO {table} \
                         (provider, symbol, adjustment, source_ts, rx_ts, price_raw, size_raw) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)"
                    ),
                    (
                        provider,
                        symbol,
                        adj,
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
                    write,
                    &format!(
                        "INSERT OR REPLACE INTO {table} \
                         (provider, symbol, adjustment, source_ts, rx_ts, \
                          bid_raw, bid_size_raw, ask_raw, ask_size_raw) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9)"
                    ),
                    (
                        provider,
                        symbol,
                        adj,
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
                    write,
                    &format!(
                        "INSERT OR REPLACE INTO {table} \
                         (provider, symbol, adjustment, source_ts, rx_ts, \
                          open_raw, high_raw, low_raw, close_raw, volume_raw) \
                         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)"
                    ),
                    (
                        provider,
                        symbol,
                        adj,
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
/// [`ReplayRequest`]) in `source_ts` ascending order.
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
                         ORDER BY source_ts ASC"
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
                         ORDER BY source_ts ASC"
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
                         ORDER BY source_ts ASC"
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
    use super::super::turso_common::{DbLocation, connect, open_database, query_rows};
    use super::super::turso_tap_log::{TursoTapLog, TursoTapLogConfig};
    use super::{TursoCache, TursoCacheConfig};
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

    #[tokio::test]
    async fn an_old_schema_cache_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        {
            let db = open_database(&DbLocation::File(path.clone()))
                .await
                .unwrap();
            let conn = connect(&db).await.unwrap();
            conn.execute("PRAGMA user_version = 11", ()).await.unwrap();
        }
        let Err(err) = TursoCache::open(TursoCacheConfig::embedded(&path)).await else {
            panic!("a schema-11 cache must be refused");
        };
        assert!(
            err.to_string().contains("schema version 11"),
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
}
