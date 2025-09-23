use std::sync::atomic::{AtomicU64, Ordering};

use rusqlite::OptionalExtension;

use crate::types::{BlobHash, EventId};

use super::envelope::ParsedEvent;

/// Bytes that a new event would add to the combined budget by claiming
/// existing blobs. Blobs already claimed by another live event, missing
/// blobs, and dangling hashes add nothing.
pub fn new_claim_bytes(c: &rusqlite::Connection, blobs: &[BlobHash]) -> rusqlite::Result<i64> {
    let mut total = 0i64;
    for hash in blobs {
        if crate::store::blobs::blob_is_claimed(c, hash)? {
            continue;
        }
        let size: Option<i64> = c
            .query_row("SELECT size FROM blobs WHERE hash = ?1", [hash], |r| {
                r.get(0)
            })
            .optional()?;
        total = total.saturating_add(size.unwrap_or(0));
    }
    Ok(total)
}

/// Global monotonic store mutation version counter.
/// Bumped whenever a new event is inserted or an existing event is deleted.
/// Used for zero-cost HTTP 304 Not Modified fast-path caching.
pub static EVENT_STATE_VERSION: AtomicU64 = AtomicU64::new(1);

#[inline]
pub fn bump_event_version() {
    EVENT_STATE_VERSION.fetch_add(1, Ordering::SeqCst);
}

#[inline]
pub fn current_event_version() -> u64 {
    EVENT_STATE_VERSION.load(Ordering::SeqCst)
}

/// Seed the in-memory version from the durable counter at boot so ETag
/// versions remain monotonic across restarts.
#[inline]
pub fn seed_event_version(v: u64) {
    EVENT_STATE_VERSION.fetch_max(v.max(1), Ordering::SeqCst);
}

/// Durable twin of [`EVENT_STATE_VERSION`]: stored in the database, so a
/// reader only observes it after the transaction that changed events has
/// committed. Cache keys that must not race an in-flight write use this.
const EVENT_VERSION_KEY: &str = "events_version";

fn bump_committed_event_version(c: &rusqlite::Connection) -> rusqlite::Result<()> {
    c.execute(
        "INSERT INTO counters(k, v) VALUES (?1, 1)
         ON CONFLICT(k) DO UPDATE SET v = v + 1",
        [EVENT_VERSION_KEY],
    )?;
    Ok(())
}

/// The committed event-set version. Read it *before* computing anything it
/// is meant to guard: a newer version later only causes a cache miss.
pub fn committed_event_version(c: &rusqlite::Connection) -> rusqlite::Result<u64> {
    let v: Option<i64> = c
        .query_row(
            "SELECT v FROM counters WHERE k = ?1",
            [EVENT_VERSION_KEY],
            |r| r.get(0),
        )
        .optional()?;
    Ok(v.unwrap_or(0).max(0) as u64)
}

/// Insert a verified event. Idempotent by id (re-delivery is a no-op).
/// Returns `true` when a new row was written. Blobs are stored separately, but
/// a live event's `blobs` references keep the named blobs until the event
/// expires and charge their bytes to the shared budget.
pub fn insert_event(c: &rusqlite::Connection, ev: &ParsedEvent) -> rusqlite::Result<bool> {
    if event_exists(c, &ev.id)? {
        return Ok(false);
    }

    c.execute(
        "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        rusqlite::params![
            ev.id,
            ev.owner,
            ev.collection,
            ev.created_at,
            ev.expires_at,
            &ev.served_bytes[..],
            ev.size as i64
        ],
    )?;
    for l in &ev.labels {
        c.execute(
            "INSERT OR IGNORE INTO labels(event_id, label) VALUES (?1, ?2)",
            rusqlite::params![ev.id, l],
        )?;
    }
    for hash in &ev.blobs {
        let was_claimed = crate::store::blobs::blob_is_claimed(c, hash)?;
        c.execute(
            "INSERT OR IGNORE INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
            rusqlite::params![hash, ev.id],
        )?;
        if !was_claimed {
            let size: Option<i64> = c
                .query_row("SELECT size FROM blobs WHERE hash = ?1", [hash], |r| {
                    r.get(0)
                })
                .optional()?;
            if let Some(size) = size {
                crate::db::bump_counters(c, 0, 0, size)?;
            }
        }
        crate::store::blobs::refresh_blob_expiry(c, hash)?;
    }
    crate::db::bump_counters(c, ev.size as i64, 0, 0)?;
    bump_event_version();
    bump_committed_event_version(c)?;
    Ok(true)
}

/// Delete events rows (+ labels, refs, counters) for the given raw ids. Caller
/// owns the transaction boundary: wrap the call in a transaction so a failure
/// mid-batch cannot leave a live event whose blob refs are already gone (the
/// blobs would then expire under a live event). Ids with no row are skipped.
/// Returns (bytes freed, events actually deleted).
pub fn delete_events(c: &rusqlite::Connection, ids: &[EventId]) -> rusqlite::Result<(i64, i64)> {
    let mut freed = 0i64;
    let mut deleted = 0i64;
    let mut deleted_any = false;
    for id in ids {
        let Some(size): Option<i64> = c
            .query_row("SELECT size FROM events WHERE id = ?1", [id], |r| r.get(0))
            .optional()?
        else {
            continue;
        };

        // Capture the blobs this event was keeping alive, drop its refs, then
        // re-derive each deadline from the remaining live events.
        let mut hashes: Vec<BlobHash> = Vec::new();
        {
            let mut stmt = c.prepare("SELECT hash FROM blob_refs WHERE event_id = ?1")?;
            let mut rows = stmt.query([id])?;
            while let Some(r) = rows.next()? {
                let h: Vec<u8> = r.get(0)?;
                if let Some(hash) = BlobHash::from_slice(&h) {
                    hashes.push(hash);
                }
            }
        }
        c.execute("DELETE FROM blob_refs WHERE event_id = ?1", [id])?;

        let n = c.execute("DELETE FROM events WHERE id = ?1", [id])?;
        if n == 0 {
            continue;
        }
        deleted_any = true;
        deleted += 1;
        c.execute("DELETE FROM labels WHERE event_id = ?1", [id])?;
        for h in &hashes {
            crate::store::blobs::refresh_blob_expiry(c, h)?;
            if !crate::store::blobs::blob_is_claimed(c, h)? {
                let size: Option<i64> = c
                    .query_row("SELECT size FROM blobs WHERE hash = ?1", [h], |r| r.get(0))
                    .optional()?;
                if let Some(size) = size {
                    crate::db::bump_counters(c, 0, 0, -size)?;
                }
            }
        }
        crate::db::bump_counters(c, -size, 0, 0)?;
        freed += size;
    }
    if deleted_any {
        bump_event_version();
        bump_committed_event_version(c)?;
    }
    Ok((freed, deleted))
}

pub fn event_exists(c: &rusqlite::Connection, id: &EventId) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(SELECT 1 FROM events WHERE id = ?1)",
        [id],
        |r| r.get::<_, i64>(0),
    )
    .map(|n| n != 0)
}
