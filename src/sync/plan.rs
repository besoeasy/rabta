//! Cached outbound reconciliation plan.
//!
//! Computing the root summary and the adaptive ranges costs a full pass over
//! the live events, but the answer only changes when the event set changes.
//! The cache is keyed by the committed event version (a database counter, so
//! readers only see it after the changing transaction commits) and is also
//! dropped once `now` reaches the earliest expiry it counted.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use crate::sync::range::RangeSummary;

/// Safety net for a writer that fails to bump the committed version: a plan
/// is never reused for longer than this.
const PLAN_MAX_AGE: Duration = Duration::from_secs(300);

#[derive(Clone)]
pub struct ReconcilePlan {
    pub root: RangeSummary,
    pub ranges: Vec<RangeSummary>,
}

struct Cached {
    version: u64,
    /// Earliest `expires_at` among the counted events; `i64::MAX` when empty.
    min_expires: i64,
    /// The peer-suggested windows the plan was built from (empty = adaptive).
    windows: Vec<(i64, i64)>,
    computed_at: Instant,
    plan: ReconcilePlan,
}

#[derive(Default)]
pub struct PlanCache {
    inner: Mutex<Option<Cached>>,
}

impl PlanCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, version: u64, now: i64, windows: &[(i64, i64)]) -> Option<ReconcilePlan> {
        let guard = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let cached = guard.as_ref()?;
        if cached.version != version
            || now >= cached.min_expires
            || cached.windows != windows
            || cached.computed_at.elapsed() > PLAN_MAX_AGE
        {
            return None;
        }
        Some(cached.plan.clone())
    }

    pub fn put(
        &self,
        version: u64,
        min_expires: i64,
        windows: Vec<(i64, i64)>,
        plan: ReconcilePlan,
    ) {
        *self.inner.lock().unwrap_or_else(|p| p.into_inner()) = Some(Cached {
            version,
            min_expires,
            windows,
            computed_at: Instant::now(),
            plan,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn summary(start: i64, end: i64) -> RangeSummary {
        RangeSummary {
            start,
            end,
            count: 1,
            digest: "0000000000000000".into(),
        }
    }

    fn plan() -> ReconcilePlan {
        ReconcilePlan {
            root: summary(0, i64::MAX),
            ranges: vec![summary(0, 10)],
        }
    }

    #[test]
    fn only_reuses_a_plan_for_the_same_version_windows_and_expiry() {
        let cache = PlanCache::new();
        assert!(cache.get(1, 100, &[]).is_none());

        cache.put(1, 200, Vec::new(), plan());
        assert!(cache.get(1, 100, &[]).is_some());
        // A different committed version, window set, or an event expiry
        // all force a recompute.
        assert!(cache.get(2, 100, &[]).is_none());
        assert!(cache.get(1, 100, &[(0, 10)]).is_none());
        assert!(cache.get(1, 200, &[]).is_none());
    }
}
