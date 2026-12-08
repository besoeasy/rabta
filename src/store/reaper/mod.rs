//! Storage reaper: expiry sweeps, pressure eviction, write admission and
//! periodic maintenance.
//!
//! This file is the module map. It declares the submodules, re-exports their
//! public surface at the original `store::reaper` paths, and keeps the shared
//! clock and cadence.

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, SystemTime};

mod admission;
mod candidates;
mod eviction;
mod maintenance;
mod stats;
mod summary;
mod sweep;

#[cfg(test)]
mod tests;

pub use admission::{blob_pressure_check, event_pressure_check};
#[allow(unused_imports)]
pub use candidates::EventVictim;
#[cfg(test)]
pub use candidates::event_victims;
pub use eviction::evict_pass;
pub use maintenance::reaper_tick;
pub use stats::{COUNTERS, last_sweep_at, record_unclaimed_eviction};
// Kept at their original `store::reaper` paths even when nothing else in the
// crate names them directly.
#[allow(unused_imports)]
pub use stats::{Counters, EvictionStats};
#[allow(unused_imports)]
pub use summary::{EvictionSummary, LargestEventCandidate};
pub use summary::{eviction_summary, policy_bytes};
pub use sweep::sweep_once;

/// Periodic maintenance cadence. The startup pass runs immediately; after
/// that, idle nodes still reclaim expired data without waiting an hour.
pub const REAPER_INTERVAL: Duration = Duration::from_secs(300);

/// Last successfully observed Unix time. A pre-1970 system clock must not
/// silently freeze time (which would stall expiry, battery refill, and
/// compaction), so fall back to the last known good value and log once.
static LAST_NOW: AtomicI64 = AtomicI64::new(0);
static CLOCK_ERROR_LOGGED: AtomicBool = AtomicBool::new(false);

pub fn now() -> i64 {
    match SystemTime::now().duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => {
            let secs = d.as_secs() as i64;
            LAST_NOW.store(secs, Ordering::Relaxed);
            CLOCK_ERROR_LOGGED.store(false, Ordering::Relaxed);
            secs
        }
        Err(e) => {
            let last = LAST_NOW.load(Ordering::Relaxed);
            if !CLOCK_ERROR_LOGGED.swap(true, Ordering::Relaxed) {
                tracing::error!(
                    error = %e,
                    last_known = last,
                    "system clock is before the Unix epoch; using last known time"
                );
            }
            last
        }
    }
}
