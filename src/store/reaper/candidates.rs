//! Pressure-eviction candidates and their storage-time burden ranking.

use rusqlite::Connection;

use crate::config::Config;
use crate::db::MAX_EXPIRY_SECONDS;
use crate::types::{EventId, Timestamp};

use super::now;

/// Cap on the remaining lifetime used in ranking arithmetic. Internal
/// mechanics only: it keeps `footprint * remaining_hours` inside `i64` even
/// for corrupt legacy rows, and never causes an ingest rejection. Valid
/// events (TTL at most 400 days, the compiled-in protocol cap) stay far
/// below it; `MAX_EXPIRY_SECONDS` likewise only clamps legacy/corrupt rows
/// here, it is not an acceptance limit.
pub(super) const MAX_REMAINING_HOURS: i64 = 100_000_000;

/// One pressure-eviction candidate: a live event plus the blobs only it keeps
/// alive. `footprint` is what deleting this event actually frees from the
/// combined budget.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EventVictim {
    pub id: EventId,
    /// Envelope bytes charged to the budget.
    pub envelope_size: i64,
    /// Live blob bytes that become uncharged when this event is deleted.
    pub blob_bytes: i64,
    pub created_at: Timestamp,
    pub expires_at: Timestamp,
}

impl EventVictim {
    /// Total charged bytes reclaimed by deleting this event.
    pub fn footprint(&self) -> i64 {
        self.envelope_size.saturating_add(self.blob_bytes)
    }

    /// Remaining lifetime in whole hours (minimum 1, capped for ranking
    /// arithmetic). Measured forward from `now`, not from `created_at`: time
    /// already held is sunk cost, what matters is how much longer the bytes
    /// will occupy the store. Near-expiry events are therefore protected,
    /// and fresh long-lived events go first.
    pub fn remaining_hours(&self, now: i64) -> i64 {
        let capped_expiry = self.expires_at.get().min(MAX_EXPIRY_SECONDS);
        (capped_expiry.saturating_sub(now) / 3600).clamp(1, MAX_REMAINING_HOURS)
    }

    /// Storage-time burden: reclaimable bytes * remaining hours. Higher
    /// means evict first under pressure.
    pub fn eviction_weight(&self, now: i64) -> i64 {
        self.footprint().saturating_mul(self.remaining_hours(now))
    }
}

/// Correlated expression: live blob bytes that only the outer `e` event keeps
/// alive. A blob shared with another live event is worth zero here because
/// deleting one claimant frees no charged bytes.
pub(super) const SOLE_CLAIMED_BLOB_BYTES: &str = "COALESCE((
    SELECT SUM(b.size)
      FROM blob_refs r
      JOIN blobs b ON b.hash = r.hash
     WHERE r.event_id = e.id
       AND NOT EXISTS (
           SELECT 1
             FROM blob_refs r2
             JOIN events e2 ON e2.id = r2.event_id
            WHERE r2.hash = r.hash
              AND e2.id <> e.id
       )
), 0)";

/// Live events ranked as pressure victims, highest storage-time burden first.
///
/// Burden is `reclaimable_bytes * remaining_hours`, where
/// `reclaimable_bytes` is the event envelope plus every live blob that
/// **only** this event claims and `remaining_hours` is
/// `(expires_at - now) / 3600` (min 1, capped for ranking arithmetic).
/// Remaining lifetime, not the original TTL: storage-time already paid is
/// sunk, the forward burden is what pressure eviction should price. A blob
/// shared with another live event frees no charged bytes when one claimant
/// goes, so it is not counted. Events matching a `POLICY` rule are excluded
/// entirely; TTL still expires them.
///
/// Ties fall back to larger reclaimable footprint, sooner expiry, older
/// created_at, then lower id, so eviction is deterministic.
///
/// Test-only reference implementation: the reaper itself deletes one victim at
/// a time via [`next_event_victim`] and reports via [`largest_event_candidate`].
#[cfg(test)]
pub fn event_victims(c: &Connection, cfg: &Config) -> rusqlite::Result<Vec<EventVictim>> {
    let now = now();
    let sql = format!(
        "SELECT e.id, e.size, e.created_at, e.expires_at, {}
           FROM events e{}",
        SOLE_CLAIMED_BLOB_BYTES,
        cfg.policy
            .exclusion_where("e", now)
            .map(|(w, _)| format!(" {w}"))
            .unwrap_or_default()
    );
    let params: Vec<rusqlite::types::Value> = cfg
        .policy
        .rule_clause("e", false, 1, now)
        .map(|(_, p)| p)
        .unwrap_or_default();

    let mut stmt = c.prepare(&sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(params.iter()))?;
    let mut victims = Vec::new();
    while let Some(r) = rows.next()? {
        let id_raw: Vec<u8> = r.get(0)?;
        let Some(id) = EventId::from_slice(&id_raw) else {
            tracing::warn!(
                len = id_raw.len(),
                "skipping event row with a malformed id during eviction"
            );
            continue;
        };
        victims.push(EventVictim {
            id,
            envelope_size: r.get(1)?,
            created_at: r.get(2)?,
            expires_at: r.get(3)?,
            blob_bytes: r.get(4)?,
        });
    }

    victims.sort_by(|a, b| {
        b.eviction_weight(now)
            .cmp(&a.eviction_weight(now))
            .then(b.footprint().cmp(&a.footprint()))
            .then(a.expires_at.cmp(&b.expires_at))
            .then(a.created_at.cmp(&b.created_at))
            .then(a.id.cmp(&b.id))
    });
    Ok(victims)
}

/// Select the single event pressure eviction should delete next, ranked by
/// storage-time burden with the same deterministic tie-breaking as
/// `event_victims`. Recomputed per deletion so a blob that becomes
/// sole-claimed by a surviving event is reflected immediately.
pub(super) fn next_event_victim(
    c: &Connection,
    cfg: &Config,
) -> rusqlite::Result<Option<EventVictim>> {
    let now = now();
    // `now` and the ceilings are formatted as integer literals (never user
    // input) so the policy `?` holes keep their existing binding order.
    let remaining = format!(
        "MIN(MAX((MIN(e.expires_at, {MAX_EXPIRY_SECONDS}) - {now}) / 3600, 1), {MAX_REMAINING_HOURS})"
    );
    let sql = format!(
        "WITH victims AS (
             SELECT e.id, e.size AS envelope_size, e.created_at, e.expires_at,
                    {sole} AS blob_bytes,
                    (e.size + {sole}) AS footprint,
                    {remaining} AS remaining_hours,
                    ((e.size + {sole}) * {remaining}) AS weight
               FROM events e{where_clause}
         )
         SELECT id, envelope_size, blob_bytes, created_at, expires_at
           FROM victims
          ORDER BY weight DESC, footprint DESC, expires_at ASC, created_at ASC, id ASC
          LIMIT 1",
        sole = SOLE_CLAIMED_BLOB_BYTES,
        where_clause = match cfg.policy.exclusion_where("e", now) {
            Some((w, _)) => format!(" {w} AND length(e.id) = 32"),
            None => " WHERE length(e.id) = 32".to_string(),
        }
    );
    let params: Vec<rusqlite::types::Value> = cfg
        .policy
        .rule_clause("e", false, 1, now)
        .map(|(_, p)| p)
        .unwrap_or_default();
    let mut stmt = c.prepare(&sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(params.iter()))?;
    let Some(r) = rows.next()? else {
        return Ok(None);
    };
    let id_raw: Vec<u8> = r.get(0)?;
    let Some(id) = EventId::from_slice(&id_raw) else {
        tracing::warn!(
            len = id_raw.len(),
            "skipping event row with a malformed id during eviction"
        );
        return Ok(None);
    };
    Ok(Some(EventVictim {
        id,
        envelope_size: r.get(1)?,
        blob_bytes: r.get(2)?,
        created_at: r.get(3)?,
        expires_at: r.get(4)?,
    }))
}
