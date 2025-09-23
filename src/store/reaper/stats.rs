//! Eviction counters and the last-sweep timestamp shared with `/api/v1/node`.

use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

use rusqlite::Connection;

/// Eviction & reclaim counters for /api/v1/node.
#[derive(Debug, Default, Clone, Copy)]
pub struct EvictionStats {
    pub events_evicted: u64,
    pub blobs_evicted: u64,
    pub bytes_reclaimed: u64,
}

pub struct Counters {
    pub events_evicted: AtomicU64,
    pub blobs_evicted: AtomicU64,
    pub bytes_reclaimed: AtomicU64,
    pub unclaimed_blobs_evicted: AtomicU64,
    pub unclaimed_bytes_reclaimed: AtomicU64,
    pub live_blobs_cache: AtomicI64,
    pub live_events_cache: AtomicI64,
}

pub static COUNTERS: Counters = Counters {
    events_evicted: AtomicU64::new(0),
    blobs_evicted: AtomicU64::new(0),
    bytes_reclaimed: AtomicU64::new(0),
    unclaimed_blobs_evicted: AtomicU64::new(0),
    unclaimed_bytes_reclaimed: AtomicU64::new(0),
    live_blobs_cache: AtomicI64::new(0),
    live_events_cache: AtomicI64::new(0),
};

/// Unix seconds of the last completed reaper tick (0 before the first).
static LAST_SWEEP_AT: AtomicI64 = AtomicI64::new(0);

pub fn last_sweep_at() -> i64 {
    LAST_SWEEP_AT.load(Ordering::Relaxed)
}

pub(super) fn mark_sweep_at(at: i64) {
    LAST_SWEEP_AT.store(at, Ordering::Relaxed);
}

pub(super) fn add(a: &AtomicU64, n: u64) {
    a.fetch_add(n, Ordering::Relaxed);
}

pub(super) fn record(out: &EvictionStats) {
    add(&COUNTERS.events_evicted, out.events_evicted);
    add(&COUNTERS.blobs_evicted, out.blobs_evicted);
    add(&COUNTERS.bytes_reclaimed, out.bytes_reclaimed);
}

/// Record unclaimed-cap evictions separately from TTL/pressure eviction.
pub fn record_unclaimed_eviction(blobs: u64, bytes: u64) {
    add(&COUNTERS.unclaimed_blobs_evicted, blobs);
    add(&COUNTERS.unclaimed_bytes_reclaimed, bytes);
}

pub(super) fn sync_cache(c: &Connection) {
    let (ev, cl) = crate::db::live_bytes(c);
    COUNTERS.live_events_cache.store(ev, Ordering::Relaxed);
    COUNTERS.live_blobs_cache.store(cl, Ordering::Relaxed);
}
