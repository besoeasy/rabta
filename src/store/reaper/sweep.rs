//! Expiry sweep and stale peer-state pruning.

use rusqlite::Connection;

use crate::config::Config;
use crate::types::EventId;

use super::eviction::in_transaction;
use super::now;
use super::stats::{COUNTERS, EvictionStats, add, sync_cache};

/// Forget inactive, non-configured peer state after three months.
pub(super) const PEER_STATE_TTL_SECONDS: i64 = 90 * 24 * 60 * 60;

/// Remove stale peer diagnostics and their cached battery snapshots. Peers
/// explicitly configured for outbound sync are retained even while offline.
pub(super) fn prune_stale_peers(
    c: &Connection,
    cfg: &Config,
    now: i64,
) -> rusqlite::Result<(u64, u64)> {
    let cutoff = now.saturating_sub(PEER_STATE_TTL_SECONDS);
    let peers_removed = if cfg.sync_nodes.is_empty() {
        c.execute("DELETE FROM sync_peers WHERE last_seen_at < ?1", [cutoff])? as u64
    } else {
        let placeholders = std::iter::repeat_n("?", cfg.sync_nodes.len())
            .collect::<Vec<_>>()
            .join(",");
        let sql = format!(
            "DELETE FROM sync_peers
              WHERE last_seen_at < ?1 AND url NOT IN ({placeholders})"
        );
        let mut params: Vec<&dyn rusqlite::ToSql> = vec![&cutoff];
        for url in &cfg.sync_nodes {
            params.push(url);
        }
        c.execute(&sql, params.as_slice())? as u64
    };

    // This is display/cache data, not authoritative peer state. Expire old
    // snapshots independently and remove any left behind by a deleted peer.
    let batteries_removed = c.execute(
        "DELETE FROM peer_battery
          WHERE updated_at < ?1
             OR NOT EXISTS (
                 SELECT 1 FROM sync_peers p WHERE p.url = peer_battery.url
             )",
        [cutoff],
    )? as u64;
    Ok((peers_removed, batteries_removed))
}

/// Layer 1: expiry sweep — events by `expires_at` (≤ now), then blobs by
/// their derived deadline (event claim or the 6-hour unclaimed window).
pub fn sweep_once(c: &Connection, cfg: &Config) -> rusqlite::Result<EvictionStats> {
    let mut out = EvictionStats::default();
    let now_n = now();

    let mut ids: Vec<EventId> = Vec::new();
    {
        let mut stmt = c.prepare("SELECT id FROM events WHERE expires_at <= ?1")?;
        let mut rows = stmt.query([now_n])?;
        while let Some(r) = rows.next()? {
            let id_raw: Vec<u8> = r.get(0)?;
            let Some(id) = EventId::from_slice(&id_raw) else {
                tracing::warn!(
                    len = id_raw.len(),
                    "skipping expired event with a malformed id"
                );
                continue;
            };
            ids.push(id);
        }
    }
    // One transaction for the whole expired batch: either every expired
    // event (with refs, labels, counters) goes, or none does. On failure
    // the batch rolled back, so nothing counts as evicted.
    let (freed, deleted) =
        match in_transaction(c, |tx| crate::store::events::delete_events(tx, &ids)) {
            Ok(pair) => pair,
            Err(e) => {
                tracing::warn!(error = %e, "expired event deletion failed; continuing");
                (0, 0)
            }
        };
    out.events_evicted = deleted.max(0) as u64;
    out.bytes_reclaimed = freed.max(0) as u64;
    add(&COUNTERS.events_evicted, out.events_evicted);
    add(&COUNTERS.bytes_reclaimed, out.bytes_reclaimed);

    let report = crate::store::blobs::blob_pass(c, now_n, &cfg.data_dir).unwrap_or_default();
    out.blobs_evicted = report.blobs_removed as u64;
    out.bytes_reclaimed += report.blob_bytes.max(0) as u64;
    add(&COUNTERS.blobs_evicted, out.blobs_evicted);

    // Enforce the unclaimed byte and blob-count caps even without a new
    // upload, so a lowered cap takes effect on the next sweep.
    let mut unlinks = crate::store::blobs::UnlinkQueue::new();
    if let Some(trim) = crate::store::blobs::trim_unclaimed(c, cfg, 0, &mut unlinks)? {
        add(&COUNTERS.unclaimed_blobs_evicted, trim.blobs);
        add(&COUNTERS.unclaimed_bytes_reclaimed, trim.bytes);
    }
    unlinks.flush();

    sync_cache(c);
    Ok(out)
}
