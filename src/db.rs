use std::collections::BTreeMap;
use std::ops::Deref;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use rusqlite::Connection;

/// SQLite access layer.
///
/// Concurrency contract: reads never block writes and writes are
/// serialized through exactly one connection-writer. WAL mode gives readers
/// their own snapshots, so a pool of reader connections is used instead of
/// sharing the writer's mutex. All DB calls run through `spawn_blocking`.
#[derive(Clone)]
pub struct Db {
    writer: Arc<Mutex<Connection>>,
    readers: Arc<ReaderPool>,
}

/// A pool of read-only SQLite connections. It starts small and opens extra
/// readers on demand up to a cap, so concurrent reads never queue behind each
/// other just because the machine has fewer CPUs. The idle-list lock is held
/// only while taking/returning a connection, never while a query runs.
struct ReaderPool {
    path: PathBuf,
    state: Mutex<ReaderPoolState>,
    available: Condvar,
    max: usize,
    /// Caps the one-off readers opened when the pool is saturated. Without
    /// it every timed-out waiter would open its own connection, up to the
    /// blocking pool size, each with its own page cache and file handles.
    overflow: Arc<tokio::sync::Semaphore>,
}

struct ReaderPoolState {
    idle: Vec<Connection>,
    open: usize,
}

struct ReaderGuard {
    pool: Arc<ReaderPool>,
    conn: Option<Connection>,
}

const READER_POOL_MAX: usize = 64;
/// Extra one-off readers allowed when the pool is saturated. Beyond this,
/// reads queue on the writer instead of growing the connection count.
const READER_OVERFLOW_MAX: usize = 8;
/// A read that cannot obtain a pooled connection within this window falls back
/// to the writer instead of waiting on the condvar forever.
const READER_WAIT: Duration = Duration::from_secs(5);

/// Lock a mutex, recovering from poisoning instead of panicking.
///
/// A panic while a guard was held leaves the mutex poisoned; with a plain
/// `.expect()` every later lock would panic too, so one bad request could take
/// down all reads until restart. The pool state is just counters and a list, so
/// a poisoned guard is still safe to use.
fn lock_ignoring_poison<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

impl ReaderPool {
    fn new(path: PathBuf, connections: Vec<Connection>) -> ReaderPool {
        let open = connections.len();
        ReaderPool {
            path,
            state: Mutex::new(ReaderPoolState {
                idle: connections,
                open,
            }),
            available: Condvar::new(),
            max: READER_POOL_MAX,
            overflow: Arc::new(tokio::sync::Semaphore::new(READER_OVERFLOW_MAX)),
        }
    }

    fn acquire(self: &Arc<Self>) -> rusqlite::Result<ReaderGuard> {
        loop {
            let mut state = lock_ignoring_poison(&self.state);
            if let Some(conn) = state.idle.pop() {
                return Ok(ReaderGuard {
                    pool: Arc::clone(self),
                    conn: Some(conn),
                });
            }
            if state.open < self.max {
                state.open += 1;
                drop(state);
                match open_reader(&self.path) {
                    Ok(conn) => {
                        return Ok(ReaderGuard {
                            pool: Arc::clone(self),
                            conn: Some(conn),
                        });
                    }
                    Err(e) => {
                        let mut state = lock_ignoring_poison(&self.state);
                        state.open -= 1;
                        self.available.notify_one();
                        return Err(e);
                    }
                }
            }
            let (state, timed_out) = self
                .available
                .wait_timeout(state, READER_WAIT)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if timed_out.timed_out() {
                drop(state);
                return Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                    Some("timed out waiting for a reader connection".to_string()),
                ));
            }
        }
    }

    fn release(&self, conn: Connection) {
        let mut state = lock_ignoring_poison(&self.state);
        state.idle.push(conn);
        self.available.notify_one();
    }
}

impl Deref for ReaderGuard {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        self.conn.as_ref().expect("reader guard already released")
    }
}

impl Drop for ReaderGuard {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            self.pool.release(conn);
        }
    }
}

pub const MAX_ENVELOPE: usize = 100_000;
/// Blob references an event may carry (0-8; empty is valid). A live event
/// that lists a blob keeps it until the event's own expiry; validation still
/// never requires the blob to exist.
pub const MAX_BLOB_REFS: usize = 8;
/// Maximum event lifetime: `expires_at - created_at` must not exceed 400
/// days. Compiled-in protocol constant — same in every build, with no
/// config knob and no POLICY bypass: enforcement happens at ingest in
/// `parse_and_verify`, before POLICY (eviction exemption only) is ever
/// consulted.
pub const MAX_TTL_SECONDS: i64 = 400 * 86400;
/// Latest representable `expires_at`: 9999-12-31T23:59:59Z. Timestamp
/// sanity ceiling only (also the clamp eviction ranking applies to corrupt
/// or legacy rows); the acceptance limit for new events is
/// [`MAX_TTL_SECONDS`].
pub const MAX_EXPIRY_SECONDS: i64 = 253_402_300_799;
pub const MIN_TTL_SECONDS: i64 = 60; // expires_at must be > created_at + 60s
/// An unclaimed blob lives 6 hours from its first upload. Reads do not
/// extend it; claiming it from an event replaces this with the event's
/// `expires_at`.
pub const BLOB_UNCLAIMED_TTL_SECONDS: i64 = 6 * 3600;
/// Access tracking is write-throttled: a read only touches the row when the
/// previous touch is at least this old, bounding writer load.
pub const BLOB_REFRESH_SECONDS: i64 = 3600;
/// A freshly uploaded blob is never a pressure candidate before this.
pub const BLOB_GRACE_SECONDS: i64 = 3600;
/// Idle longer than this makes a blob "cold" (pressure tier 2).
pub const BLOB_COLD_AFTER_SECONDS: i64 = 86400;
/// Idle shorter than this makes a blob "active" (pressure tier 4, last resort).
pub const BLOB_ACTIVE_WINDOW_SECONDS: i64 = 3600;

impl Db {
    pub fn open(data_dir: &Path) -> Db {
        let path = data_dir.join("index.db");
        let c = Connection::open(&path).expect("cannot open /data/index.db");
        configure_connection(&c);
        c.pragma_update(None, "journal_mode", "WAL").ok();
        migrate(&c)
            .unwrap_or_else(|e| panic!("database migration failed for {}: {e}", path.display()));
        crate::store::blobs::reconcile_blob_expiry(&c).ok();
        reconcile_counters(&c);

        // One writer + a reader pool. WAL lets readers run against a stable
        // snapshot while the writer commits; they never share its lock.
        let reader_count = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .clamp(2, 8);
        let mut readers = Vec::with_capacity(reader_count);
        for _ in 0..reader_count {
            readers.push(open_reader(&path).expect("cannot open read connection"));
        }

        Db {
            writer: Arc::new(Mutex::new(c)),
            readers: Arc::new(ReaderPool::new(path, readers)),
        }
    }

    /// Run a closure against the single writer connection inside a blocking
    /// task; writes are serialized, readers are not.
    pub async fn write<T, F>(&self, f: F) -> T
    where
        F: FnOnce(&Connection) -> T + Send + 'static,
        T: Send + 'static,
    {
        let writer = self.writer.clone();
        tokio::task::spawn_blocking(move || {
            // Recover rather than wedge the single writer forever: SQLite rolls
            // back any uncommitted transaction while the panic unwinds.
            let c = writer
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            f(&c)
        })
        .await
        .expect("db write task panicked")
    }

    /// Read-only closure on a pooled connection; short queries only. The
    /// connection is checked out for the duration of `f`, so concurrent reads
    /// proceed independently and never queue behind a writer.
    pub async fn read<T, F>(&self, f: F) -> T
    where
        F: FnOnce(&Connection) -> T + Send + 'static,
        T: Send + 'static,
    {
        let pool = self.readers.clone();
        let writer = self.writer.clone();
        let path = self.readers.path.clone();
        tokio::task::spawn_blocking(move || match pool.acquire() {
            Ok(c) => f(&c),
            Err(e) => {
                // The reader pool is an optimization, not a requirement. Prefer
                // a one-off read-only connection so a busy pool does not
                // serialize reads on (and stall) the writer, but keep the
                // overflow bounded.
                if let Ok(_permit) = pool.overflow.clone().try_acquire_owned() {
                    match open_reader(&path) {
                        Ok(c) => {
                            tracing::warn!(
                                error = %e,
                                "reader pool unavailable; using a one-off reader"
                            );
                            return f(&c);
                        }
                        Err(open_err) => {
                            tracing::warn!(
                                error = %e,
                                open_error = %open_err,
                                "reader pool unavailable; falling back to the writer"
                            );
                        }
                    }
                }
                // Last resort: the writer still completes the read, but this
                // is the only path that can block writes.
                let c = writer
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                f(&c)
            }
        })
        .await
        .expect("db read task panicked")
    }
}

fn open_reader(path: &Path) -> rusqlite::Result<Connection> {
    let c = Connection::open(path)?;
    configure_connection(&c);
    // Map the database so reads come straight from the OS page cache (the
    // mapping is shared between connections), and bound each connection's own
    // page cache so the 64-reader pool cannot add up to hundreds of MB.
    c.pragma_update(None, "mmap_size", 64i64 * 1024 * 1024).ok();
    c.pragma_update(None, "cache_size", -1024).ok();
    c.pragma_update(None, "query_only", true).ok();
    Ok(c)
}

fn configure_connection(c: &Connection) {
    c.pragma_update(None, "synchronous", "NORMAL").ok();
    c.pragma_update(None, "temp_store", "MEMORY").ok();
    // POLICY globs compile to `LIKE ... ESCAPE '\'` and must match
    // case-sensitively; the node runs no other LIKE, so this is safe
    // connection-wide.
    c.pragma_update(None, "case_sensitive_like", true).ok();
    c.busy_timeout(std::time::Duration::from_secs(10)).ok();
}

/// Recompute the live_bytes counters from the tables themselves — a periodic
/// hygiene pass, and the boot-time repair. `live_bytes` is normally maintained
/// per transaction, never recomputed.
pub fn reconcile_counters(c: &Connection) {
    // Compute every aggregate first: a failed query must leave the existing
    // counters intact, never overwrite them with zeros.
    let compute = || -> rusqlite::Result<(i64, i64, i64)> {
        let ev = c.query_row("SELECT COALESCE(SUM(size),0) FROM events", [], |r| r.get(0))?;
        let bl = c.query_row("SELECT COALESCE(SUM(size),0) FROM blobs", [], |r| r.get(0))?;
        let cl = c.query_row(
            "SELECT COALESCE(SUM(b.size),0)
               FROM blobs b
              WHERE EXISTS (
                  SELECT 1 FROM blob_refs r
                    JOIN events e ON e.id = r.event_id
                   WHERE r.hash = b.hash
                )",
            [],
            |r| r.get(0),
        )?;
        Ok((ev, bl, cl))
    };
    let (ev, bl, cl) = match compute() {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(
                error = %e,
                "counter reconciliation failed; keeping existing counters"
            );
            return;
        }
    };
    c.execute_batch(&format!(
        "INSERT INTO counters(k,v) VALUES
           ('live_bytes_events',{ev}),
           ('live_bytes_blobs',{bl}),
           ('live_bytes_claimed_blobs',{cl})
         ON CONFLICT(k) DO UPDATE SET v=excluded.v;"
    ))
    .ok();
    tracing::info!(
        "counters reconciled: events {} + claimed blobs {} (all blobs {}) bytes",
        ev,
        cl,
        bl
    );
}

/// Schema produced by migration 1.
///
/// Frozen once shipped: later schema changes belong in a new migration, not
/// here. It stays public for tests that need a working database.
pub const SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS events (
  id          BLOB(32) PRIMARY KEY,   -- raw sha256 digest
  owner       BLOB(32) NOT NULL,
  collection  TEXT    NOT NULL,
  created_at  INTEGER NOT NULL,
  expires_at  INTEGER NOT NULL,       -- time of death; reaper deletes <= now
  data        BLOB    NOT NULL,       -- stored envelope JSON (canonical + id + sig)
  size        INTEGER NOT NULL        -- envelope bytes (as served)
);
CREATE INDEX IF NOT EXISTS ev_collection ON events(collection);
CREATE INDEX IF NOT EXISTS ev_owner      ON events(owner);
CREATE INDEX IF NOT EXISTS ev_created_id ON events(created_at, id);
CREATE INDEX IF NOT EXISTS ev_expires    ON events(expires_at);

CREATE TABLE IF NOT EXISTS labels (
  event_id BLOB(32) NOT NULL,
  label    TEXT     NOT NULL,
  PRIMARY KEY (event_id, label)
);
CREATE INDEX IF NOT EXISTS lab_label ON labels(label);

CREATE TABLE IF NOT EXISTS blobs (
  hash      BLOB(32) PRIMARY KEY,     -- raw sha256 of the bytes
  size      INTEGER NOT NULL,
  stored_at INTEGER NOT NULL,         -- unix seconds; never resets
  expires_at INTEGER NOT NULL,        -- claimed: max event expiry; else stored_at + 6h
  last_access_at INTEGER NOT NULL DEFAULT 0, -- 0 = never read since upload
  access_count   INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS blob_expires ON blobs(expires_at);
CREATE INDEX IF NOT EXISTS blob_access  ON blobs(last_access_at);

CREATE TABLE IF NOT EXISTS blob_refs (
  hash     BLOB(32) NOT NULL,         -- referenced blob
  event_id BLOB(32) NOT NULL,         -- live event carrying it in `blobs`
  PRIMARY KEY (hash, event_id)
);
CREATE INDEX IF NOT EXISTS bref_event ON blob_refs(event_id);

CREATE TABLE IF NOT EXISTS counters (
  k TEXT PRIMARY KEY,
  v INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_meta (
  id          INTEGER PRIMARY KEY CHECK (id = 1),
  epoch       BLOB(16) NOT NULL,
  battery     REAL      NOT NULL,
  battery_at  INTEGER   NOT NULL,
  created_at  INTEGER   NOT NULL,
  tier        INTEGER   NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS sync_peers (
  url             TEXT PRIMARY KEY,
  last_seen_at    INTEGER NOT NULL DEFAULT 0,
  last_success_at INTEGER,
  last_error      TEXT,
  last_error_at   INTEGER
);

CREATE TABLE IF NOT EXISTS peer_battery (
  url        TEXT PRIMARY KEY,
  remaining  REAL NOT NULL,
  max        REAL NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS sync_nonces (
  peer_key   BLOB(32) NOT NULL,
  nonce      BLOB NOT NULL,
  expires_at INTEGER NOT NULL,
  PRIMARY KEY (peer_key, nonce)
);
CREATE INDEX IF NOT EXISTS idx_sync_nonces_expires ON sync_nonces(expires_at);

CREATE TABLE IF NOT EXISTS sync_blob_queue (
  hash            BLOB(32) PRIMARY KEY,
  state           TEXT NOT NULL DEFAULT 'pending',
  attempts        INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  first_seen_at   INTEGER NOT NULL
);
"#;

/// Ordered, append-only schema migrations tracked by `PRAGMA user_version`:
/// migration `n` is `MIGRATIONS[n - 1]`, so a database at version `v` has had
/// the first `v` migrations applied. Never edit or reorder a shipped entry;
/// append a new one instead.
const MIGRATIONS: &[&str] = &[SCHEMA];

/// Schema version this binary builds.
const SCHEMA_VERSION: u32 = MIGRATIONS.len() as u32;

/// Bring the database to [`SCHEMA_VERSION`], one transaction per migration.
///
/// `user_version = 0` on a database that already has tables means it predates
/// versioning. Such a database is adopted only when its shape matches
/// migration 1 exactly; a mismatch is refused rather than silently stamped as
/// migrated.
fn migrate(c: &Connection) -> Result<(), String> {
    let raw_version: i64 = c
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .map_err(|e| format!("cannot read user_version: {e}"))?;
    let mut version =
        u32::try_from(raw_version).map_err(|_| format!("invalid user_version {raw_version}"))?;
    if version > SCHEMA_VERSION {
        return Err(format!(
            "database schema version {version} is newer than this binary supports \
             (max {SCHEMA_VERSION}); upgrade Rabta or restore an older database"
        ));
    }
    if version == 0 && !is_empty_database(c).map_err(|e| format!("cannot inspect database: {e}"))? {
        adopt_unversioned(c)?;
        version = 1;
    }
    for (index, sql) in MIGRATIONS.iter().enumerate().skip(version as usize) {
        apply_migration(c, index as u32 + 1, sql)?;
    }
    Ok(())
}

/// A brand-new database file has no user tables yet.
fn is_empty_database(c: &Connection) -> rusqlite::Result<bool> {
    let tables: i64 = c.query_row(
        "SELECT COUNT(*) FROM sqlite_master
          WHERE type = 'table' AND name NOT LIKE 'sqlite_%'",
        [],
        |r| r.get(0),
    )?;
    Ok(tables == 0)
}

fn apply_migration(c: &Connection, version: u32, sql: &str) -> Result<(), String> {
    let tx = c
        .unchecked_transaction()
        .map_err(|e| format!("cannot start migration {version}: {e}"))?;
    tx.execute_batch(sql)
        .map_err(|e| format!("migration {version} failed: {e}"))?;
    tx.pragma_update(None, "user_version", i64::from(version))
        .map_err(|e| format!("cannot record migration {version}: {e}"))?;
    tx.commit()
        .map_err(|e| format!("cannot commit migration {version}: {e}"))
}

/// Adopt a database created before versioning, but only when its shape is
/// exactly what migration 1 produces.
fn adopt_unversioned(c: &Connection) -> Result<(), String> {
    let expected = Connection::open_in_memory()
        .and_then(|c| {
            c.execute_batch(MIGRATIONS[0])?;
            Ok(c)
        })
        .map_err(|e| format!("cannot build the expected schema: {e}"))?;
    let expected = database_shape(&expected)
        .map_err(|e| format!("cannot inspect the expected schema: {e}"))?;
    let actual =
        database_shape(c).map_err(|e| format!("cannot inspect the existing schema: {e}"))?;
    if expected != actual {
        return Err(format!(
            "existing unversioned database does not match schema version 1 ({}); \
             back it up and recreate it, exporting any data you need first",
            describe_shape_mismatch(&expected, &actual)
        ));
    }
    c.pragma_update(None, "user_version", 1)
        .map_err(|e| format!("cannot adopt the existing database: {e}"))?;
    tracing::info!("adopted existing unversioned database as schema version 1");
    Ok(())
}

/// The comparable shape of a database: table columns and named indexes.
#[derive(Debug, PartialEq, Eq)]
struct DatabaseShape {
    /// Table name -> sorted column descriptors. Column order is ignored
    /// because older databases appended `sync_peers.last_seen_at` with
    /// `ALTER TABLE`.
    tables: BTreeMap<String, Vec<String>>,
    /// Index name -> `table(columns) unique=…`.
    indexes: BTreeMap<String, String>,
}

fn database_shape(c: &Connection) -> rusqlite::Result<DatabaseShape> {
    let mut tables = BTreeMap::new();
    let mut indexes = BTreeMap::new();

    let table_names = {
        let mut stmt = c.prepare(
            "SELECT name FROM sqlite_master
              WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
              ORDER BY name",
        )?;
        let rows = stmt.query_map([], |r| r.get::<_, String>(0))?;
        rows.collect::<rusqlite::Result<Vec<_>>>()?
    };

    for table in table_names {
        let mut columns = Vec::new();
        {
            let mut stmt = c.prepare(&format!("PRAGMA table_info({})", quote_ident(&table)))?;
            let mut rows = stmt.query([])?;
            while let Some(row) = rows.next()? {
                let name: String = row.get(1)?;
                let ty: String = row.get(2)?;
                let not_null: i64 = row.get(3)?;
                let default: Option<String> = row.get(4)?;
                let pk: i64 = row.get(5)?;
                let mut column = format!("{name} {ty}");
                if not_null != 0 {
                    column.push_str(" NOT NULL");
                }
                if let Some(default) = default {
                    column.push_str(&format!(" DEFAULT {default}"));
                }
                if pk != 0 {
                    column.push_str(&format!(" PK{pk}"));
                }
                columns.push(column);
            }
        }
        columns.sort();
        tables.insert(table.clone(), columns);

        let mut stmt = c.prepare(&format!("PRAGMA index_list({})", quote_ident(&table)))?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let name: String = row.get(1)?;
            let unique: i64 = row.get(2)?;
            let origin: String = row.get(3)?;
            if origin != "c" {
                // Skip the autoindexes that PRIMARY KEY/UNIQUE constraints make.
                continue;
            }
            let columns = {
                let mut stmt = c.prepare(&format!("PRAGMA index_info({})", quote_ident(&name)))?;
                let mut rows = stmt.query([])?;
                let mut columns = Vec::new();
                while let Some(row) = rows.next()? {
                    let column: Option<String> = row.get(2)?;
                    columns.push(column.unwrap_or_else(|| "<expression>".to_string()));
                }
                columns
            };
            indexes.insert(
                name,
                format!("{table}({}) unique={unique}", columns.join(",")),
            );
        }
    }

    Ok(DatabaseShape { tables, indexes })
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn describe_shape_mismatch(expected: &DatabaseShape, actual: &DatabaseShape) -> String {
    let mut problems = Vec::new();
    for (table, columns) in &expected.tables {
        match actual.tables.get(table) {
            None => problems.push(format!("missing table `{table}`")),
            Some(found) if found != columns => {
                let missing = columns
                    .iter()
                    .filter(|column| !found.contains(*column))
                    .cloned()
                    .collect::<Vec<_>>();
                let extra = found
                    .iter()
                    .filter(|column| !columns.contains(*column))
                    .cloned()
                    .collect::<Vec<_>>();
                let mut parts = Vec::new();
                if !missing.is_empty() {
                    parts.push(format!("missing {}", quote_list(&missing)));
                }
                if !extra.is_empty() {
                    parts.push(format!("unexpected {}", quote_list(&extra)));
                }
                problems.push(format!("table `{table}`: {}", parts.join(", ")));
            }
            Some(_) => {}
        }
    }
    for table in actual
        .tables
        .keys()
        .filter(|table| !expected.tables.contains_key(table.as_str()))
    {
        problems.push(format!("unexpected table `{table}`"));
    }
    for (index, expected_desc) in &expected.indexes {
        match actual.indexes.get(index) {
            None => problems.push(format!("missing index `{index}`")),
            Some(actual_desc) if actual_desc != expected_desc => problems.push(format!(
                "index `{index}` is `{actual_desc}`, expected `{expected_desc}`"
            )),
            Some(_) => {}
        }
    }
    for index in actual
        .indexes
        .keys()
        .filter(|index| !expected.indexes.contains_key(index.as_str()))
    {
        problems.push(format!("unexpected index `{index}`"));
    }
    if problems.is_empty() {
        "no structural difference found".to_string()
    } else {
        problems.join("; ")
    }
}

fn quote_list(items: &[String]) -> String {
    items
        .iter()
        .map(|item| format!("`{item}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// O(1) budget totals from the counters table (never SUM(size) on hot paths).
/// Returns `(events, claimed blobs)`: the bytes charged to the single budget.
/// Unclaimed blobs are intentionally excluded.
pub fn live_bytes(c: &Connection) -> (i64, i64) {
    let get = |k: &str| -> i64 {
        c.query_row("SELECT v FROM counters WHERE k = ?", [k], |r| r.get(0))
            .unwrap_or(0)
    };
    (get("live_bytes_events"), get("live_bytes_claimed_blobs"))
}

/// All live blob bytes, claimed or not, for diagnostics.
pub fn blob_bytes(c: &Connection) -> i64 {
    c.query_row(
        "SELECT v FROM counters WHERE k = 'live_bytes_blobs'",
        [],
        |r| r.get(0),
    )
    .unwrap_or(0)
}

/// Combined budget usage: events plus claimed blobs.
pub fn used_bytes(c: &Connection) -> i64 {
    let (ev, cl) = live_bytes(c);
    ev.max(0).saturating_add(cl.max(0))
}

pub fn bump_counters(
    c: &Connection,
    events_delta: i64,
    blobs_delta: i64,
    claimed_delta: i64,
) -> rusqlite::Result<()> {
    for (key, delta) in [
        ("live_bytes_events", events_delta),
        ("live_bytes_blobs", blobs_delta),
        ("live_bytes_claimed_blobs", claimed_delta),
    ] {
        if delta != 0 {
            c.execute(
                "INSERT INTO counters(k,v) VALUES(?1, ?2)
                 ON CONFLICT(k) DO UPDATE SET v = v + ?2",
                rusqlite::params![key, delta],
            )?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    fn user_version(c: &Connection) -> i64 {
        c.query_row("PRAGMA user_version", [], |r| r.get(0))
            .unwrap()
    }

    #[test]
    fn fresh_database_reaches_version_1_and_is_not_remigrated() {
        let dir = temp_dir("db-migrations");
        let db = Db::open(&dir);
        {
            let c = db.writer.lock().unwrap();
            assert_eq!(user_version(&c), 1);
            // A re-run of migration 1 on the next open would recreate this.
            c.execute_batch("DROP INDEX ev_created_id").unwrap();
        }
        drop(db);

        let db = Db::open(&dir);
        {
            let c = db.writer.lock().unwrap();
            assert_eq!(user_version(&c), 1);
            let recreated: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM sqlite_master
                      WHERE type = 'index' AND name = 'ev_created_id'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(recreated, 0, "migration 1 ran again on a migrated database");
        }
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn matching_unversioned_database_is_adopted() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(SCHEMA).unwrap();

        migrate(&c).unwrap();

        assert_eq!(user_version(&c), 1);
    }

    #[test]
    fn unversioned_database_with_appended_peer_column_is_adopted() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(SCHEMA).unwrap();
        // Reproduce a database upgraded by the old ensure_peer_last_seen code:
        // the column exists, but was appended after the original ones.
        c.execute_batch(
            "ALTER TABLE sync_peers DROP COLUMN last_seen_at;
             ALTER TABLE sync_peers ADD COLUMN last_seen_at INTEGER NOT NULL DEFAULT 0;",
        )
        .unwrap();

        migrate(&c).unwrap();

        assert_eq!(user_version(&c), 1);
    }

    #[test]
    fn mismatched_unversioned_database_is_refused() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(SCHEMA).unwrap();
        c.execute_batch("DROP INDEX ev_created_id").unwrap();

        let err = migrate(&c).unwrap_err();

        assert!(
            err.contains("does not match schema version 1"),
            "unexpected error: {err}"
        );
        assert!(
            err.contains("ev_created_id"),
            "error should name the difference: {err}"
        );
        assert_eq!(
            user_version(&c),
            0,
            "a mismatched database must not be marked as migrated"
        );
    }

    #[test]
    fn reconcile_counters_keeps_existing_values_on_query_error() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(SCHEMA).unwrap();
        c.execute_batch(
            "INSERT INTO counters(k,v) VALUES
               ('live_bytes_events',42),
               ('live_bytes_blobs',7),
               ('live_bytes_claimed_blobs',3);",
        )
        .unwrap();

        // Break the schema so the first aggregate query fails.
        c.execute_batch("DROP TABLE events").unwrap();
        reconcile_counters(&c);

        let get = |k: &str| -> i64 {
            c.query_row("SELECT v FROM counters WHERE k = ?1", [k], |r| r.get(0))
                .unwrap()
        };
        assert_eq!(get("live_bytes_events"), 42, "events counter was zeroed");
        assert_eq!(get("live_bytes_blobs"), 7, "blobs counter was zeroed");
        assert_eq!(
            get("live_bytes_claimed_blobs"),
            3,
            "claimed counter was zeroed"
        );
    }

    /// A panic that poisons the pool lock must not make every later read panic.
    #[test]
    fn reader_pool_lock_recovers_after_a_panic() {
        let state = Arc::new(Mutex::new(0u32));
        let poisoner = Arc::clone(&state);
        let joined = std::thread::spawn(move || {
            let _guard = poisoner.lock().unwrap();
            panic!("poison the pool mutex");
        })
        .join();
        assert!(joined.is_err(), "the helper thread should have panicked");
        assert!(state.lock().is_err(), "mutex should be poisoned");

        // The poisoned guard is recovered instead of panicking.
        *lock_ignoring_poison(&state) += 1;
        assert_eq!(*lock_ignoring_poison(&state), 1);
    }

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rabta-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    // Intentional: the test holds the writer lock across the read to prove the
    // reader pool completes without it.
    #[allow(clippy::await_holding_lock)]
    async fn reads_do_not_share_the_writer_lock() {
        let dir = temp_dir("db-readers");
        let db = Db::open(&dir);

        // Simulate an in-flight write holding the writer connection.
        let writer = db.writer.lock().unwrap();
        let read = tokio::time::timeout(
            Duration::from_secs(1),
            db.read(|c| c.query_row("SELECT 1", [], |r| r.get::<_, i64>(0)).unwrap()),
        )
        .await;
        drop(writer);

        assert_eq!(read.expect("read blocked behind the writer"), 1);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A reader that cannot be opened must surface an error immediately, not
    /// park the request on a condvar that nothing can signal.
    #[test]
    fn reader_pool_open_failure_returns_an_error() {
        let missing = std::env::temp_dir()
            .join(format!(
                "rabta-missing-{}-{}",
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos()
            ))
            .join("index.db");
        let pool = Arc::new(ReaderPool::new(missing, Vec::new()));

        let start = std::time::Instant::now();
        let err = match pool.acquire() {
            Ok(_) => panic!("an unopenable reader must report an error"),
            Err(e) => e,
        };
        assert!(start.elapsed() < Duration::from_secs(2), "acquire stalled");
        assert!(
            err.to_string().contains("unable to open"),
            "unexpected error: {err}"
        );
    }
}
