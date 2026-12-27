//! Shared plumbing for the Turso-backed stores: database open, connection
//! init, bounded busy-retry, fully drained reads ([`query_rows`]), and the
//! `PRAGMA user_version` schema guard.
//!
//! # Single-writer discipline (load-bearing)
//!
//! turso 0.6.1 surfaces an overlapping writer on a second connection as an
//! **immediate** `Busy` error (`PRAGMA busy_timeout` is accepted but not
//! honored), and the evaluation spike twice observed a wedge where the lock
//! never cleared for a fresh connection. Both stores therefore route every
//! write through exactly one connection (cache: mutex-guarded; tap log: the
//! writer task's own), and [`execute_retry`] bounds any residual conflict so
//! a wedge becomes a loud [`Error::Storage`], never a hang.
//!
//! Consumed by both [`super::turso::TursoCache`] and
//! [`super::turso_tap_log::TursoTapLog`], the two Turso-backed stores.

use std::path::PathBuf;
use std::time::Duration;

use datamancer_core::{Error, EventKind, Result};

/// Bounded busy-retry budget: writes are serialized by design, so `Busy`
/// here is unexpected; retry briefly, then fail loudly.
const BUSY_RETRIES: u32 = 200;
const BUSY_BACKOFF: Duration = Duration::from_millis(5);

/// Where a turso database lives.
pub(crate) enum DbLocation {
    Memory,
    File(PathBuf),
}

// Takes `err` by value (rather than `&::turso::Error`) so it can be passed
// directly as `.map_err(map_err)`, which requires an `FnOnce(E) -> F`.
#[allow(clippy::needless_pass_by_value)]
pub(crate) fn map_err(err: ::turso::Error) -> Error {
    Error::Storage(format!("turso: {err}"))
}

/// turso 0.6.1 renders write-lock conflicts as "database is locked"; match on
/// the message rather than the error variant so a variant rename in a patch
/// release degrades to no-retry instead of a compile error.
fn is_busy(err: &::turso::Error) -> bool {
    err.to_string().contains("locked")
}

/// Open (creating parent directories for the file case — `new_local` creates
/// the file but not its directories).
pub(crate) async fn open_database(location: &DbLocation) -> Result<::turso::Database> {
    let path = match location {
        DbLocation::Memory => ":memory:".to_string(),
        DbLocation::File(path) => {
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)
                    .map_err(|e| Error::Storage(format!("create {}: {e}", parent.display())))?;
            }
            path.to_str()
                .ok_or_else(|| {
                    Error::Storage(format!("non-UTF-8 database path: {}", path.display()))
                })?
                .to_string()
        }
    };
    ::turso::Builder::new_local(&path)
        .build()
        .await
        .map_err(map_err)
}

/// New connection with the durability knob applied. `synchronous=FULL` fsyncs
/// the WAL on every commit — the tap log's flush contract (a completed flush
/// survives process death) depends on it. Turso supports only OFF and FULL.
pub(crate) async fn connect(db: &::turso::Database) -> Result<::turso::Connection> {
    let conn = db.connect().map_err(map_err)?;
    conn.execute("PRAGMA synchronous=FULL", ())
        .await
        .map_err(map_err)?;
    Ok(conn)
}

/// `execute` with a bounded retry on write-lock conflicts.
pub(crate) async fn execute_retry(
    conn: &::turso::Connection,
    sql: &str,
    params: impl ::turso::IntoParams + Clone,
) -> Result<u64> {
    let mut attempts = 0u32;
    loop {
        match conn.execute(sql, params.clone()).await {
            Ok(n) => return Ok(n),
            Err(e) if is_busy(&e) && attempts < BUSY_RETRIES => {
                attempts += 1;
                tokio::time::sleep(BUSY_BACKOFF).await;
            }
            Err(e) => {
                return Err(Error::Storage(format!(
                    "turso: {e} (after {attempts} busy retries)"
                )));
            }
        }
    }
}

/// The file's `PRAGMA user_version`.
pub(crate) async fn read_user_version(conn: &::turso::Connection) -> Result<i64> {
    query_rows(conn, "PRAGMA user_version", (), |row| row.get::<i64>(0))
        .await?
        .into_iter()
        .next()
        .ok_or_else(|| Error::Storage("PRAGMA user_version returned no row".to_string()))
}

/// Schema-version preflight via `PRAGMA user_version` (the idiomatic `SQLite`
/// mechanism; supersedes the prior backends' meta-table markers). Runs
/// **before any DDL** so a file belonging to another store (or another schema
/// generation) is refused without polluting it with this store's tables.
/// Returns `true` when the file is at version 0: the caller must check whose
/// tables it holds, then create its schema with [`create_stamped`]. There is
/// no pre-versioning turso lineage — version numbering starts fresh per
/// store.
pub(crate) async fn preflight_user_version(
    conn: &::turso::Connection,
    expected: i64,
    store: &str,
) -> Result<bool> {
    let version = read_user_version(conn).await?;
    if version == expected {
        return Ok(false);
    }
    if version == 0 {
        return Ok(true);
    }
    Err(version_mismatch(store, version, expected))
}

/// The refusal of a `store` file at `version` by a build that writes
/// `expected`.
pub(crate) fn version_mismatch(store: &str, version: i64, expected: i64) -> Error {
    Error::Storage(format!(
        "{store} schema version {version} does not match this build's {expected}; \
         read it with a matching build or delete the file (data is recoverable \
         from providers)"
    ))
}

/// Runs `sql`, decodes each row, and steps its cursor to the end even after
/// `decode` fails, so no statement is left open on `conn` whatever `decode`
/// returns. Under turso 0.6.1 a read dropped before its last row can end the
/// transaction it ran in: the writes after it commit one by one and the
/// closing `COMMIT` fails because no transaction is active.
///
/// An error stepping the cursor is returned at once, without draining the
/// rest.
pub(crate) async fn query_rows<T>(
    conn: &::turso::Connection,
    sql: &str,
    params: impl ::turso::IntoParams,
    mut decode: impl FnMut(&::turso::Row) -> std::result::Result<T, ::turso::Error>,
) -> Result<Vec<T>> {
    #[expect(clippy::disallowed_methods, reason = "the one draining read")]
    let mut rows = conn.query(sql, params).await.map_err(map_err)?;
    let mut decoded = Vec::new();
    let mut failed = None;
    while let Some(row) = rows.next().await.map_err(map_err)? {
        if failed.is_none() {
            match decode(&row) {
                Ok(value) => decoded.push(value),
                Err(e) => failed = Some(e),
            }
        }
    }
    failed.map_or(Ok(decoded), |e| Err(map_err(e)))
}

/// Every table in the file but the engine's own (`sqlite_*`): what a store
/// judges a file at `user_version` 0 by.
pub(crate) async fn unstamped_tables(conn: &::turso::Connection) -> Result<Vec<String>> {
    let tables: Vec<String> = query_rows(
        conn,
        "SELECT name FROM sqlite_master WHERE type = 'table'",
        (),
        |row| row.get(0),
    )
    .await?;
    Ok(tables
        .into_iter()
        .filter(|name| !name.starts_with("sqlite_"))
        .collect())
}

/// The tables no store owns, sorted and comma-joined; `None` when every table
/// has an owner.
fn unowned_names(tables: &[String]) -> Option<String> {
    let mut unowned: Vec<&str> = tables
        .iter()
        .map(String::as_str)
        .filter(|table| owner(table).is_none())
        .collect();
    unowned.sort_unstable();
    (!unowned.is_empty()).then(|| unowned.join(", "))
}

/// Runs `statements` and stamps `PRAGMA user_version = expected` in one
/// transaction, so a file carries the version only with the schema it names.
///
/// # Errors
///
/// `Error::Storage` if any statement, the stamp or the commit fails; the
/// transaction is rolled back.
pub(crate) async fn create_stamped(
    conn: &::turso::Connection,
    expected: i64,
    statements: &[String],
) -> Result<()> {
    in_transaction(conn, async {
        for statement in statements {
            execute_retry(conn, statement, ()).await?;
        }
        // PRAGMA assignment cannot be parameterized; `expected` is a trusted
        // compile-time constant.
        execute_retry(conn, &format!("PRAGMA user_version = {expected}"), ()).await?;
        Ok(())
    })
    .await
}

/// Runs `body`, which issues its statements on `conn`, inside one
/// transaction: committed if it succeeds, else rolled back.
///
/// # Errors
///
/// `Error::Storage` if `BEGIN` or the commit fails, else `body`'s error.
pub(crate) async fn in_transaction(
    conn: &::turso::Connection,
    body: impl Future<Output = Result<()>>,
) -> Result<()> {
    execute_retry(conn, "BEGIN", ()).await?;
    let result = match body.await {
        Ok(()) => execute_retry(conn, "COMMIT", ()).await.map(|_| ()),
        Err(e) => Err(e),
    };
    // A failed COMMIT can still leave the transaction open, and every later
    // BEGIN on this connection would then fail, so it is rolled back too.
    if result.is_err()
        && let Err(e) = conn.execute("ROLLBACK", ()).await
    {
        // The original error is the story; a connection left inside the
        // transaction is worth a line of its own.
        tracing::warn!(error = %e, "rolling back a failed transaction failed");
    }
    result
}

/// The names of every table in the file, sorted.
#[cfg(test)]
pub(crate) async fn table_names(conn: &::turso::Connection) -> Vec<String> {
    query_rows(
        conn,
        "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name",
        (),
        |row| row.get(0),
    )
    .await
    .unwrap()
}

// ---------------------------------------------------------------------------
// Shared on-disk vocabulary — one definition for both stores.
//
// The cache and the tap log are independent files with independent schema
// versions, but their per-kind row shapes are the same vocabulary on purpose;
// defining it once keeps the two from drifting when a kind is added. Their
// table names are defined together so each store can tell the other's file,
// and a stranger's, from its own.
// ---------------------------------------------------------------------------

/// The tap log's fixed tables.
pub(crate) const TAP_LOG_TABLES: [&str; 2] = ["meta", "streams"];

/// What a tap log's shard table names start with; digits follow.
pub(crate) const TAP_SHARD_PREFIX: &str = "tap_";

/// The cache's coverage table.
pub(crate) const CACHE_COVERAGE_TABLE: &str = "coverage";

/// The cache's table for `kind`'s rows, named from core's kind text
/// (`events_trade`, `events_bar1m`).
pub(crate) fn cache_event_table(kind: EventKind) -> String {
    format!("events_{kind}")
}

/// Whether `name` is exactly a generated shard name: [`TAP_SHARD_PREFIX`]
/// then digits.
pub(crate) fn is_shard_table(name: &str) -> bool {
    name.strip_prefix(TAP_SHARD_PREFIX)
        .is_some_and(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
}

/// Which store writes a table.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Store {
    Cache,
    TapLog,
}

/// The store that writes `table`, or `None` for a table neither does.
pub(crate) fn owner(table: &str) -> Option<Store> {
    if TAP_LOG_TABLES.contains(&table) || is_shard_table(table) {
        Some(Store::TapLog)
    } else if table == CACHE_COVERAGE_TABLE
        || EventKind::enumerate().any(|kind| table == cache_event_table(kind))
    {
        Some(Store::Cache)
    } else {
        None
    }
}

/// The tables of a file at `user_version` 0 that `store` may take over,
/// sorted.
///
/// # Errors
///
/// `Error::Storage` when the file holds the other store's tables or a table no
/// store writes, or cannot be read.
pub(crate) async fn own_unstamped_tables(
    conn: &::turso::Connection,
    store: Store,
) -> Result<Vec<String>> {
    let (name, other, other_name) = match store {
        Store::Cache => ("cache", Store::TapLog, "tap log"),
        Store::TapLog => ("tap log", Store::Cache, "cache"),
    };
    let tables = unstamped_tables(conn).await?;
    if tables.iter().any(|t| owner(t) == Some(other)) {
        return Err(Error::Storage(format!(
            "{name}: the file at schema version 0 holds a {other_name}'s tables; \
             open it as a {other_name} or delete the file"
        )));
    }
    if let Some(names) = unowned_names(&tables) {
        return Err(Error::Storage(format!(
            "{name}: the file at schema version 0 holds tables no {name} owns ({names}); \
             open it with the program that wrote it or delete the file"
        )));
    }
    Ok(tables)
}

/// Column DDL for a `kind`'s fixed numeric payload (shared by the cache's
/// per-kind tables and the tap log's shard tables).
pub(crate) const fn event_columns(kind: EventKind) -> &'static str {
    match kind {
        EventKind::Trade => "price_raw INTEGER NOT NULL, size_raw INTEGER NOT NULL",
        EventKind::Quote => {
            "bid_raw INTEGER NOT NULL, bid_size_raw INTEGER NOT NULL, \
             ask_raw INTEGER NOT NULL, ask_size_raw INTEGER NOT NULL"
        }
        EventKind::Bar(_) => {
            "open_raw INTEGER NOT NULL, high_raw INTEGER NOT NULL, \
             low_raw INTEGER NOT NULL, close_raw INTEGER NOT NULL, \
             volume_raw INTEGER NOT NULL"
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DbLocation, Store, connect, create_stamped, execute_retry, is_shard_table, open_database,
        owner, preflight_user_version, query_rows, read_user_version, table_names,
    };

    /// Only `tap_` and digits name a shard; every other name is judged by
    /// the fixed tables.
    #[test]
    fn a_table_is_owned_by_the_store_that_writes_it() {
        for shard in ["tap_000000", "tap_1234567"] {
            assert!(is_shard_table(shard), "{shard}");
            assert_eq!(owner(shard), Some(Store::TapLog), "{shard}");
        }
        for not_shard in ["tap_dances", "tap_", "tap_-1", "tapX000000"] {
            assert!(!is_shard_table(not_shard), "{not_shard}");
            assert_eq!(owner(not_shard), None, "{not_shard}");
        }
        for tap in ["meta", "streams"] {
            assert_eq!(owner(tap), Some(Store::TapLog), "{tap}");
        }
        for cache in ["coverage", "events_trade", "events_bar1m"] {
            assert_eq!(owner(cache), Some(Store::Cache), "{cache}");
        }
        assert_eq!(owner("users"), None);
    }

    /// A rebuild whose statements fail leaves the file at its old version
    /// with its old tables and rows.
    #[tokio::test]
    async fn a_failed_rebuild_leaves_the_file_as_it_was() {
        let dir = tempfile::tempdir().unwrap();
        let loc = DbLocation::File(dir.path().join("v.db"));
        {
            let db = open_database(&loc).await.unwrap();
            let conn = connect(&db).await.unwrap();
            for sql in [
                "CREATE TABLE old (x INTEGER)",
                "INSERT INTO old VALUES (7)",
                "PRAGMA user_version = 12",
            ] {
                conn.execute(sql, ()).await.unwrap();
            }
            let rebuild = [
                "DROP TABLE old".to_owned(),
                "CREATE TABLE new (x INTEGER".to_owned(),
            ];
            create_stamped(&conn, 13, &rebuild).await.unwrap_err();
        }
        let db = open_database(&loc).await.unwrap();
        let conn = connect(&db).await.unwrap();
        assert_eq!(read_user_version(&conn).await.unwrap(), 12);
        assert_eq!(table_names(&conn).await, ["old"]);
        let rows: Vec<i64> = query_rows(&conn, "SELECT x FROM old", (), |row| row.get(0))
            .await
            .unwrap();
        assert_eq!(rows, [7]);
    }

    fn assert_send_sync<T: Send + Sync>() {}

    /// The whole design holds handles across `.await` in spawned tasks; if
    /// this stops compiling the single-writer layout needs rethinking, not an
    /// `unsafe` shim.
    #[test]
    fn turso_handles_are_send_sync() {
        assert_send_sync::<::turso::Database>();
        assert_send_sync::<::turso::Connection>();
    }

    #[tokio::test]
    async fn fresh_database_is_stamped_and_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let loc = DbLocation::File(dir.path().join("v.db"));
        {
            let db = open_database(&loc).await.unwrap();
            let conn = connect(&db).await.unwrap();
            let fresh = preflight_user_version(&conn, 1, "test store")
                .await
                .unwrap();
            assert!(fresh, "a new file must read as fresh");
            create_stamped(&conn, 1, &[]).await.unwrap();
        }
        let db = open_database(&loc).await.unwrap();
        let conn = connect(&db).await.unwrap();
        let fresh = preflight_user_version(&conn, 1, "test store")
            .await
            .unwrap();
        assert!(!fresh, "a stamped file must not read as fresh");
    }

    #[tokio::test]
    async fn mismatched_user_version_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let loc = DbLocation::File(dir.path().join("v.db"));
        {
            let db = open_database(&loc).await.unwrap();
            let conn = connect(&db).await.unwrap();
            create_stamped(&conn, 999, &[]).await.unwrap();
        }
        let db = open_database(&loc).await.unwrap();
        let conn = connect(&db).await.unwrap();
        let err = preflight_user_version(&conn, 1, "test store")
            .await
            .expect_err("mismatch must refuse");
        assert!(err.to_string().contains("999"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn a_stamp_rolled_back_with_its_tables_leaves_the_file_unstamped_and_empty() {
        let dir = tempfile::tempdir().unwrap();
        let loc = DbLocation::File(dir.path().join("v.db"));
        {
            let db = open_database(&loc).await.unwrap();
            let conn = connect(&db).await.unwrap();
            for sql in [
                "BEGIN",
                "CREATE TABLE t (x INTEGER)",
                "PRAGMA user_version = 21",
                "ROLLBACK",
            ] {
                conn.execute(sql, ()).await.unwrap();
            }
            assert_eq!(read_user_version(&conn).await.unwrap(), 0);
            assert!(table_names(&conn).await.is_empty());
        }
        let db = open_database(&loc).await.unwrap();
        let conn = connect(&db).await.unwrap();
        assert_eq!(read_user_version(&conn).await.unwrap(), 0);
        assert!(table_names(&conn).await.is_empty());
    }

    #[tokio::test]
    async fn execute_retry_passes_through_success_and_real_errors() {
        let db = open_database(&DbLocation::Memory).await.unwrap();
        let conn = connect(&db).await.unwrap();
        execute_retry(&conn, "CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
            .await
            .unwrap();
        let err = execute_retry(&conn, "INSERT INTO nonexistent VALUES (1)", ())
            .await
            .expect_err("real SQL errors must not be retried into oblivion");
        assert!(err.to_string().contains("turso"), "unexpected error: {err}");
    }

    async fn file_with_ids(path: &std::path::Path, ids: &[i64]) -> ::turso::Connection {
        let db = open_database(&DbLocation::File(path.to_path_buf()))
            .await
            .unwrap();
        let conn = connect(&db).await.unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)", ())
            .await
            .unwrap();
        for id in ids {
            conn.execute("INSERT INTO t (id) VALUES (?1)", (*id,))
                .await
                .unwrap();
        }
        conn
    }

    async fn ids_on_disk(path: &std::path::Path) -> Vec<i64> {
        let db = open_database(&DbLocation::File(path.to_path_buf()))
            .await
            .unwrap();
        let conn = connect(&db).await.unwrap();
        query_rows(&conn, "SELECT id FROM t ORDER BY id", (), |row| row.get(0))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn query_rows_returns_every_row_in_order() {
        let db = open_database(&DbLocation::Memory).await.unwrap();
        let conn = connect(&db).await.unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)", ())
            .await
            .unwrap();
        for (id, name) in [(3, "c"), (1, "a"), (2, "b")] {
            conn.execute("INSERT INTO t (id, name) VALUES (?1, ?2)", (id, name))
                .await
                .unwrap();
        }
        let rows: Vec<(i64, String)> = query_rows(
            &conn,
            "SELECT id, name FROM t WHERE id >= ?1 ORDER BY id",
            (1,),
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                (1, "a".to_string()),
                (2, "b".to_string()),
                (3, "c".to_string())
            ]
        );
    }

    // The `COMMIT` is what fails if the read is left undrained: the
    // transaction has ended, so there is none to commit.
    #[tokio::test]
    async fn decode_error_inside_a_transaction_leaves_the_connection_writable() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.db");
        {
            let conn = file_with_ids(&path, &[1, 2, 3]).await;
            conn.execute("BEGIN", ()).await.unwrap();
            let err = query_rows(&conn, "SELECT id FROM t ORDER BY id", (), |row| {
                row.get::<i64>(1)
            })
            .await
            .expect_err("a one-column row has no column 1");
            assert!(err.to_string().contains("turso"), "unexpected error: {err}");
            conn.execute("INSERT INTO t (id) VALUES (4)", ())
                .await
                .unwrap();
            conn.execute("COMMIT", ()).await.unwrap();
        }
        assert_eq!(ids_on_disk(&path).await, vec![1, 2, 3, 4]);
    }

    // Cannot fail on turso 0.6.1, since `query_rows` drains; it guards
    // against a turso upgrade that changes read-then-write in a transaction.
    #[tokio::test]
    async fn read_then_write_in_one_transaction_persists() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("t.db");
        {
            let conn = file_with_ids(&path, &[1, 2, 3]).await;
            conn.execute("BEGIN", ()).await.unwrap();
            let ids: Vec<i64> =
                query_rows(&conn, "SELECT id FROM t ORDER BY id", (), |row| row.get(0))
                    .await
                    .unwrap();
            assert!(!ids.contains(&4));
            conn.execute("INSERT INTO t (id) VALUES (4)", ())
                .await
                .unwrap();
            conn.execute("COMMIT", ()).await.unwrap();
        }
        assert_eq!(ids_on_disk(&path).await, vec![1, 2, 3, 4]);
    }
}
