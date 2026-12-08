//! Write admission: reclaim space for an incoming event or claimed blob.

use rusqlite::Connection;

use crate::config::Config;
use crate::store::blobs::UnlinkQueue;

use super::eviction::{blob_evict_to, event_evict_to};
use super::now;
use super::stats::{EvictionStats, record, sync_cache};

/// A failed eviction query must refuse the write, never panic the request.
fn eviction_error(e: rusqlite::Error) -> crate::error::ApiError {
    tracing::error!(error = %e, "eviction query failed");
    crate::error::ApiError::internal("storage failure")
}

/// Combined-budget admission for a write of `incoming` charged bytes
/// (envelope plus any blobs it newly claims). Reclaims events first, then
/// claimed blobs. Err(`at_watermark`) when the write cannot fit.
pub fn event_pressure_check(
    c: &Connection,
    cfg: &Config,
    incoming: u64,
) -> Result<(), crate::error::ApiError> {
    sync_cache(c);

    // An item that cannot fit even in an empty store must be refused before
    // we destroy existing data trying to make room for it.
    if incoming > cfg.watermark_bytes() {
        return Err(crate::error::ApiError::at_watermark());
    }

    for _ in 0..40 {
        let used = crate::db::used_bytes(c).max(0) as u64;
        if used + incoming <= cfg.watermark_bytes() {
            return Ok(());
        }
        let target = cfg
            .target_bytes()
            .min(cfg.watermark_bytes().saturating_sub(incoming)) as i64;
        let out = event_evict_to(c, cfg, target).map_err(eviction_error)?;
        record(&out);
        if out.events_evicted == 0 {
            // Deleting an event also unclaims any blobs only it referenced,
            // so event eviction alone always frees the charged blob bytes.
            return Err(crate::error::ApiError::at_watermark());
        }
    }
    Err(crate::error::ApiError::at_watermark())
}

/// Admission for a blob write. Unclaimed uploads are free (6-hour window);
/// claimed uploads are charged and may trigger combined eviction.
pub fn blob_pressure_check(
    c: &Connection,
    cfg: &Config,
    incoming: u64,
    claimed: bool,
    unlinks: &mut UnlinkQueue,
) -> Result<(), crate::error::ApiError> {
    if !claimed {
        return Ok(());
    }
    let now = now();
    sync_cache(c);

    if incoming > cfg.watermark_bytes() {
        return Err(crate::error::ApiError::at_watermark());
    }

    // Expired blobs are free capacity and never count against the target.
    let report =
        crate::store::blobs::blob_pass_with(c, now, &cfg.data_dir, unlinks).unwrap_or_default();
    if report.blobs_removed > 0 {
        let out = EvictionStats {
            blobs_evicted: report.blobs_removed as u64,
            bytes_reclaimed: report.blob_bytes.max(0) as u64,
            ..Default::default()
        };
        record(&out);
    }

    for _ in 0..40 {
        let used = crate::db::used_bytes(c).max(0) as u64;
        if used + incoming <= cfg.watermark_bytes() {
            sync_cache(c);
            return Ok(());
        }
        let target = cfg
            .target_bytes()
            .min(cfg.watermark_bytes().saturating_sub(incoming)) as i64;
        let ev = event_evict_to(c, cfg, target).map_err(eviction_error)?;
        record(&ev);
        if crate::db::used_bytes(c).max(0) as u64 + incoming <= cfg.watermark_bytes() {
            sync_cache(c);
            return Ok(());
        }
        let out = blob_evict_to(c, cfg, now, target, unlinks);
        record(&out);
        if ev.events_evicted == 0 && out.blobs_evicted == 0 {
            return Err(crate::error::ApiError::at_watermark());
        }
    }
    Err(crate::error::ApiError::at_watermark())
}
