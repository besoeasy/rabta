//! Periodic maintenance: SQLite compaction and the reaper task tick.

use std::sync::atomic::{AtomicI64, Ordering};

use rusqlite::Connection;

use crate::config::Config;
use crate::db::Db;

use super::evict_pass;
use super::now;
use super::stats::mark_sweep_at;
use super::sweep::prune_stale_peers;
use super::sweep_once;

/// Run a full SQLite compaction at most once per day.
const COMPACT_INTERVAL_SECONDS: i64 = 24 * 60 * 60;
/// Compact only when at least this much space is free and at least 20% of the
/// database is reclaimable, avoiding expensive VACUUMs for small churn.
const COMPACT_MIN_FREE_BYTES: u64 = 16 * 1024 * 1024;
static LAST_COMPACT_AT: AtomicI64 = AtomicI64::new(0);

/// Reclaim free SQLite pages occasionally when enough space has accumulated.
/// VACUUM is intentionally thresholded and rate-limited because it rewrites
/// the database and temporarily serializes writes.
fn compact_if_needed(c: &Connection, now: i64) -> rusqlite::Result<bool> {
    let last = LAST_COMPACT_AT.load(Ordering::Relaxed);
    if now.saturating_sub(last) < COMPACT_INTERVAL_SECONDS {
        return Ok(false);
    }

    let page_size: u64 = c.pragma_query_value(None, "page_size", |r| r.get(0))?;
    let page_count: u64 = c.pragma_query_value(None, "page_count", |r| r.get(0))?;
    let free_pages: u64 = c.pragma_query_value(None, "freelist_count", |r| r.get(0))?;
    let file_bytes = page_size.saturating_mul(page_count);
    let free_bytes = page_size.saturating_mul(free_pages);
    if free_bytes < COMPACT_MIN_FREE_BYTES || free_bytes.saturating_mul(5) < file_bytes {
        return Ok(false);
    }

    // Set the cooldown before starting so a failed/slow attempt is not retried
    // on every five-minute reaper tick.
    LAST_COMPACT_AT.store(now, Ordering::Relaxed);
    tracing::info!(file_bytes, free_bytes, "compacting SQLite database");
    c.execute_batch("VACUUM")?;
    let _ = c.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)");
    tracing::info!(free_bytes, "SQLite database compaction complete");
    Ok(true)
}

/// The reaper task body. A failed or panicking pass must never kill the
/// periodic loop or leave `last_sweep_at` looking fresh.
pub async fn reaper_tick(db: &Db, cfg: Config) {
    let tick = db
        .write(move |conn: &Connection| {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                // Cheap table scan once per cadence: repair any counter drift before
                // this pass makes eviction decisions from those totals.
                crate::db::reconcile_counters(conn);
                sweep_once(conn, &cfg)?;
                evict_pass(conn, &cfg)?;
                let _ = conn.execute("DELETE FROM sync_nonces WHERE expires_at < ?1", [now()]);
                let _ = conn.execute(
                    "DELETE FROM sync_blob_queue
                     WHERE attempts >= 10
                        OR (?1 - first_seen_at) > 86400
                        OR hash NOT IN (SELECT hash FROM blob_refs)",
                    [now()],
                );
                let removed = crate::store::blobs::cleanup_tmp(
                    &cfg.data_dir,
                    crate::store::blobs::TMP_FILE_TTL,
                );
                if removed > 0 {
                    tracing::info!(removed, "removed stale upload temp files");
                }
                let (peers, batteries) = prune_stale_peers(conn, &cfg, now())?;
                if peers > 0 || batteries > 0 {
                    tracing::info!(peers, batteries, "pruned stale peer state");
                }
                match compact_if_needed(conn, now()) {
                    Ok(true) => {}
                    Ok(false) => {}
                    Err(e) => tracing::warn!(error = %e, "SQLite database compaction failed"),
                }
                Ok::<(), rusqlite::Error>(())
            }))
        })
        .await;

    match tick {
        Ok(Ok(())) => {
            mark_sweep_at(now());
            tracing::debug!("reaper tick completed");
        }
        Ok(Err(e)) => {
            tracing::error!(error = %e, "reaper tick failed; retaining the previous sweep time");
        }
        Err(_) => {
            tracing::error!("reaper tick panicked; keeping the periodic loop alive");
        }
    }
}
