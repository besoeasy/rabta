//! Pressure eviction: delete event and blob victims until the budget target
//! is met.

use rusqlite::Connection;

use crate::config::Config;
use crate::store::blobs::UnlinkQueue;

use super::candidates::next_event_victim;
use super::now;
use super::stats::{EvictionStats, record, sync_cache};

/// Run `f` inside a transaction when `c` is in autocommit mode; join the
/// caller's transaction otherwise. Ingest/install paths already hold a
/// transaction (a nested BEGIN would fail), while the reaper tick runs
/// in autocommit — batch atomicity must not depend on the caller.
pub(super) fn in_transaction<T>(
    c: &Connection,
    f: impl FnOnce(&Connection) -> rusqlite::Result<T>,
) -> rusqlite::Result<T> {
    if c.is_autocommit() {
        let tx = c.unchecked_transaction()?;
        let out = f(&tx)?;
        tx.commit()?;
        Ok(out)
    } else {
        f(c)
    }
}

/// Delete live events one at a time, highest storage-time burden first, until
/// charged usage is at or below `target`. Each iteration re-reads the
/// authoritative combined counter, so eviction stops as soon as the needed
/// space is free.
pub(super) fn event_evict_to(
    c: &Connection,
    cfg: &Config,
    target: i64,
) -> rusqlite::Result<EvictionStats> {
    let mut out = EvictionStats::default();

    let used0 = crate::db::used_bytes(c);
    let mut used = used0;
    if used <= target {
        return Ok(out);
    }

    // Recompute the next victim after every deletion: deleting an event can
    // turn a shared blob into a sole-claimed one, which changes the ranking
    // of the remaining candidates.
    while used > target {
        let Some(victim) = next_event_victim(c, cfg)? else {
            break;
        };
        let victim_now = now();
        tracing::debug!(
            id = %victim.id,
            envelope = victim.envelope_size,
            blobs = victim.blob_bytes,
            footprint = victim.footprint(),
            remaining_hours = victim.remaining_hours(victim_now),
            weight = victim.eviction_weight(victim_now),
            used,
            target,
            "evicting next event victim"
        );
        // One transaction per victim: a crash or error mid-delete must
        // not leave a live event stripped of its blob refs and labels.
        let deleted = in_transaction(c, |tx| {
            crate::store::events::delete_events(tx, std::slice::from_ref(&victim.id))
        });
        match deleted {
            Ok((n, _)) if n > 0 => {}
            Ok(_) => continue,
            Err(e) => {
                tracing::warn!(error = %e, "event eviction failed; stopping");
                break;
            }
        }
        used = crate::db::used_bytes(c);
        out.events_evicted += 1;
    }
    if used > target && out.events_evicted == 0 && !cfg.policy.is_empty() {
        tracing::warn!(
            used,
            target,
            rules = cfg.policy.rule_count(),
            "over budget but only policy-exempt events remain; writes will be refused"
        );
    }
    out.bytes_reclaimed = (used0 - used).max(0) as u64;
    if out.events_evicted > 0 {
        tracing::info!(
            evicted = out.events_evicted,
            freed_bytes = out.bytes_reclaimed,
            used_after = used,
            target,
            "event eviction complete"
        );
    }
    Ok(out)
}

/// Delete the tiered blob victims until charged usage is at or below
/// `target`. The tier list lives in `blobs::blob_pressure_pass_with`.
pub(super) fn blob_evict_to(
    c: &Connection,
    cfg: &Config,
    now: i64,
    target: i64,
    unlinks: &mut UnlinkQueue,
) -> EvictionStats {
    let mut out = EvictionStats::default();
    let report = crate::store::blobs::blob_pressure_pass_with(
        c,
        now,
        target,
        &cfg.data_dir,
        unlinks,
        &cfg.policy,
    )
    .unwrap_or_default();
    out.blobs_evicted = report.blobs_removed as u64;
    out.bytes_reclaimed = report.blob_bytes.max(0) as u64;
    out
}

/// Pressure-only maintenance: trim the combined budget when usage is over
/// the watermark. Expiry is handled by `sweep_once`, which `reaper_tick`
/// runs first, so this pass never repeats the expiry work.
pub fn evict_pass(c: &Connection, cfg: &Config) -> rusqlite::Result<EvictionStats> {
    let mut unlinks = UnlinkQueue::new();
    let out = evict_pass_with(c, cfg, &mut unlinks);
    unlinks.flush();
    out
}

fn evict_pass_with(
    c: &Connection,
    cfg: &Config,
    unlinks: &mut UnlinkQueue,
) -> rusqlite::Result<EvictionStats> {
    let mut out = EvictionStats::default();
    let now = now();

    let used0 = crate::db::used_bytes(c);
    sync_cache(c);

    if used0.max(0) as u64 > cfg.watermark_bytes() {
        let r = event_evict_to(c, cfg, cfg.target_bytes() as i64)?;
        out.events_evicted += r.events_evicted;
        out.bytes_reclaimed += r.bytes_reclaimed;
    }

    // Expired blobs are reclaimed by `sweep_once`; this pass is pressure-only
    // and must not repeat that scan.
    if crate::db::used_bytes(c).max(0) as u64 > cfg.watermark_bytes() {
        let r = blob_evict_to(c, cfg, now, cfg.target_bytes() as i64, unlinks);
        out.blobs_evicted += r.blobs_evicted;
        out.bytes_reclaimed += r.bytes_reclaimed;
    }

    sync_cache(c);
    record(&out);
    Ok(out)
}
