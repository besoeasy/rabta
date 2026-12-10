//! Eviction summaries and policy-byte accounting for `/api/v1/node`.

use rusqlite::{Connection, OptionalExtension};

use crate::config::Config;
use crate::types::{EventId, Timestamp};

use super::candidates::{MAX_REMAINING_HOURS, SOLE_CLAIMED_BLOB_BYTES};
use super::now;
use crate::db::MAX_EXPIRY_SECONDS;

/// Snapshot of what pressure eviction could reclaim right now, without
/// building the full victim list. Used by `/api/v1/node` and operator diagnostics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvictionSummary {
    /// Live events that may be evicted (policy-exempt records excluded).
    pub candidates: i64,
    /// Charged envelope bytes across those candidates.
    pub envelope_bytes: i64,
    /// Blob bytes that would become uncharged if every candidate went.
    pub blob_bytes: i64,
    /// Footprint of the single largest candidate, in charged bytes.
    pub largest_footprint: i64,
    /// Metadata for the candidate that pressure eviction would try first.
    pub largest_event: Option<LargestEventCandidate>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LargestEventCandidate {
    pub id: EventId,
    pub collection: String,
    pub envelope_bytes: i64,
    pub blob_bytes: i64,
    pub reclaimable_bytes: i64,
    pub created_at: Timestamp,
    pub expires_at: Timestamp,
    /// Remaining lifetime in whole hours at snapshot time (minimum 1).
    pub remaining_hours: i64,
    pub weight: i64,
}

impl EvictionSummary {
    /// Total charged bytes reclaimable from all candidates.
    pub fn reclaimable_bytes(&self) -> i64 {
        self.envelope_bytes.saturating_add(self.blob_bytes)
    }
}

/// Summarize the current eviction candidates in one scan.
pub fn eviction_summary(c: &Connection, cfg: &Config) -> rusqlite::Result<EvictionSummary> {
    let now = now();
    let sql = format!(
        "WITH victims AS (
             SELECT e.size AS envelope_size,
                    e.size + {sole} AS footprint
               FROM events e{where_clause}
         )
         SELECT COUNT(*),
                COALESCE(SUM(envelope_size), 0),
                COALESCE(SUM(footprint), 0)
           FROM victims",
        sole = SOLE_CLAIMED_BLOB_BYTES,
        where_clause = cfg
            .policy
            .exclusion_where("e", now)
            .map(|(w, _)| format!(" {w}"))
            .unwrap_or_default()
    );

    let params: Vec<rusqlite::types::Value> = cfg
        .policy
        .rule_clause("e", false, 1, now)
        .map(|(_, p)| p)
        .unwrap_or_default();
    let (candidates, envelope_bytes, footprint_bytes) =
        c.query_row(&sql, rusqlite::params_from_iter(params.iter()), |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?;
    let largest_event = largest_event_candidate(c, cfg)?;
    let largest_footprint = largest_event
        .as_ref()
        .map(|e| e.reclaimable_bytes)
        .unwrap_or(0);
    Ok(EvictionSummary {
        candidates,
        envelope_bytes,
        blob_bytes: footprint_bytes.saturating_sub(envelope_bytes),
        largest_footprint,
        largest_event,
    })
}

/// Return the first event pressure eviction would consider, with the same
/// burden and deterministic tie-breaking as `event_victims`.
fn largest_event_candidate(
    c: &Connection,
    cfg: &Config,
) -> rusqlite::Result<Option<LargestEventCandidate>> {
    let now = now();
    // Integer literals only (never user input), so policy `?` holes keep
    // their existing binding order. Mirrors `next_event_victim`.
    let remaining = format!(
        "MIN(MAX((MIN(e.expires_at, {MAX_EXPIRY_SECONDS}) - {now}) / 3600, 1), {MAX_REMAINING_HOURS})"
    );
    let sql = format!(
        "WITH victims AS (
             SELECT e.id, e.collection, e.size AS envelope_bytes, e.created_at, e.expires_at,
                    {sole} AS blob_bytes,
                    (e.size + {sole}) AS reclaimable_bytes,
                    {remaining} AS remaining_hours,
                    ((e.size + {sole}) * {remaining}) AS weight
               FROM events e{where_clause}
         )
         SELECT id, collection, envelope_bytes, blob_bytes, reclaimable_bytes,
                created_at, expires_at, remaining_hours, weight
           FROM victims
          ORDER BY weight DESC, reclaimable_bytes DESC, expires_at ASC, created_at ASC, id ASC
          LIMIT 1",
        sole = SOLE_CLAIMED_BLOB_BYTES,
        where_clause = cfg
            .policy
            .exclusion_where("e", now)
            .map(|(w, _)| format!(" {w}"))
            .unwrap_or_default()
    );
    let params: Vec<rusqlite::types::Value> = cfg
        .policy
        .rule_clause("e", false, 1, now)
        .map(|(_, p)| p)
        .unwrap_or_default();
    c.query_row(&sql, rusqlite::params_from_iter(params.iter()), |r| {
        Ok(LargestEventCandidate {
            id: r.get(0)?,
            collection: r.get(1)?,
            envelope_bytes: r.get(2)?,
            blob_bytes: r.get(3)?,
            reclaimable_bytes: r.get(4)?,
            created_at: r.get(5)?,
            expires_at: r.get(6)?,
            remaining_hours: r.get(7)?,
            weight: r.get(8)?,
        })
    })
    .optional()
}

/// Bytes held by policy-matching records: live envelopes plus the blobs their live
/// events claim, each blob counted once. Used by /api/v1/node so an operator
/// can see why a write was refused when only policy data remains.
pub fn policy_bytes(c: &Connection, cfg: &Config) -> (i64, i64) {
    if cfg.policy.is_empty() {
        return (0, 0);
    }
    let now = now();
    // Defensive: `is_empty()` returned above, but never unwrap on the
    // invariant in case policy construction changes.
    let Some((events_frag, events_params)) = cfg.policy.rule_clause("e", false, 1, now) else {
        return (0, 0);
    };
    let events = c
        .query_row(
            &format!("SELECT COALESCE(SUM(size),0) FROM events e WHERE ({events_frag})"),
            rusqlite::params_from_iter(events_params.iter()),
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0);

    let Some((blobs_frag, blobs_params)) = cfg.policy.rule_clause("e2", false, 1, now) else {
        return (events, 0);
    };
    let blobs = c
        .query_row(
            &format!(
                "SELECT COALESCE(SUM(size),0) FROM blobs b
                  WHERE EXISTS (
                      SELECT 1 FROM blob_refs r
                        JOIN events e2 ON e2.id = r.event_id
                       WHERE r.hash = b.hash AND ({blobs_frag})
                    )"
            ),
            rusqlite::params_from_iter(blobs_params.iter()),
            |r| r.get::<_, i64>(0),
        )
        .unwrap_or(0);

    (events, blobs)
}
