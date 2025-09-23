//! Eviction summary for `/api/v1/node`.

use rusqlite::{Connection, OptionalExtension};

use crate::types::{EventId, Timestamp};

use super::candidates::{MAX_REMAINING_HOURS, SOLE_CLAIMED_BLOB_BYTES};
use super::now;
use crate::db::MAX_EXPIRY_SECONDS;

/// Snapshot of what pressure eviction could reclaim right now, without
/// building the full victim list. Used by `/api/v1/node` and operator diagnostics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvictionSummary {
    /// Live events that may be evicted.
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

/// Summarize the current eviction candidates in one scan.
pub fn eviction_summary(c: &Connection) -> rusqlite::Result<EvictionSummary> {
    let sql = format!(
        "WITH victims AS (
             SELECT e.size AS envelope_size,
                    e.size + {SOLE_CLAIMED_BLOB_BYTES} AS footprint
               FROM events e
         )
         SELECT COUNT(*),
                COALESCE(SUM(envelope_size), 0),
                COALESCE(SUM(footprint), 0)
           FROM victims"
    );

    let (candidates, envelope_bytes, footprint_bytes) = c.query_row(&sql, [], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, i64>(2)?,
        ))
    })?;
    let largest_event = largest_event_candidate(c)?;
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
fn largest_event_candidate(c: &Connection) -> rusqlite::Result<Option<LargestEventCandidate>> {
    let now = now();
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
               FROM events e
         )
         SELECT id, collection, envelope_bytes, blob_bytes, reclaimable_bytes,
                created_at, expires_at, remaining_hours, weight
           FROM victims
          ORDER BY weight DESC, reclaimable_bytes DESC, expires_at ASC, created_at ASC, id ASC
          LIMIT 1",
        sole = SOLE_CLAIMED_BLOB_BYTES,
    );
    c.query_row(&sql, [], |r| {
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
