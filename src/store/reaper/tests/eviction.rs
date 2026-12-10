//! Pressure eviction, victim ranking and summary tests.

use rusqlite::Connection;

use crate::config::Config;
use crate::db::Db;
use crate::store::blobs::UnlinkQueue;
use crate::store::policy::PolicyRules;
use crate::types::{EventId, Timestamp};

use super::super::eviction::event_evict_to;
use super::super::{
    blob_pressure_check, event_pressure_check, event_victims, evict_pass, eviction_summary,
};
use super::{insert_blob_ref, insert_event, insert_event_created, seed_events, temp_dir, test_cfg};

/// Passive maintenance must do nothing at exactly the event watermark,
/// while a demand write must free room for itself.
#[tokio::test]
async fn evicts_to_admit_an_incoming_event_at_the_watermark() {
    let dir = temp_dir("reaper-demand");
    let db = Db::open(&dir);
    let cfg = test_cfg(&dir);

    let cfg_idle = cfg.clone();
    let idle = db
        .write(move |c| {
            // Exactly the event watermark (100 bytes).
            seed_events(c, 2, 50);
            evict_pass(c, &cfg_idle).unwrap()
        })
        .await;
    assert_eq!(
        idle.events_evicted, 0,
        "passive pass evicted at the watermark"
    );

    let cfg_pressure = cfg.clone();
    let (live, _) = db
        .write(move |c| {
            event_pressure_check(c, &cfg_pressure, 10).unwrap();
            crate::db::live_bytes(c)
        })
        .await;
    assert!(
        live <= cfg.target_bytes() as i64,
        "store {} still above target {}",
        live,
        cfg.target_bytes()
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn unclaimed_blob_upload_never_evicts_events() {
    let dir = temp_dir("reaper-blob-isolation");
    let db = Db::open(&dir);
    let cfg = Config::test_cfg(dir.clone(), 100);
    let cfg2 = cfg.clone();
    let events = db
        .write(move |c| {
            seed_events(c, 1, 90);
            c.execute(
                "INSERT INTO blobs(hash,size,stored_at,expires_at)
                 VALUES (?1, 90, 1, 9999999999)",
                rusqlite::params![&[7u8; 32][..]],
            )
            .unwrap();
            crate::db::bump_counters(c, 0, 90, 0).unwrap();
            let mut unlinks = UnlinkQueue::new();
            blob_pressure_check(c, &cfg2, 20, false, &mut unlinks).unwrap();
            unlinks.flush();
            crate::db::live_bytes(c).0
        })
        .await;
    assert_eq!(events, 90, "unclaimed blob pressure reclaimed events");

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A corrupt row must be skipped, not unwrapped into a panic that would
/// take the whole reaper task down with it.
#[test]
fn malformed_event_id_is_skipped_during_eviction() {
    let dir = temp_dir("reaper-malformed-id");
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    c.execute(
        "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
         VALUES (?1, ?2, 'c', 1, 9999999999, x'', 90)",
        rusqlite::params![[2u8; 32], [0u8; 32]],
    )
    .unwrap();
    // SQLite does not enforce BLOB(32); simulate a corrupt/short id.
    c.execute(
        "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
         VALUES (x'010203', ?1, 'c', 1, 9999999999, x'', 90)",
        rusqlite::params![[0u8; 32]],
    )
    .unwrap();
    crate::db::bump_counters(&c, 180, 0, 0).unwrap();

    let out = evict_pass(&c, &test_cfg(&dir)).expect("a malformed row aborted eviction");
    assert_eq!(out.events_evicted, 1);
    let remaining: i64 = c
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(remaining, 1, "the malformed row was unexpectedly deleted");

    let _ = std::fs::remove_dir_all(&dir);
}

/// Recomputing the next victim after each deletion avoids evicting extra
/// events when a shared blob becomes sole-claimed by a survivor.
#[test]
fn eviction_recomputes_after_a_blob_becomes_sole_claimed() {
    let dir = temp_dir("reaper-stale-ranking");
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    // A (80) and B (10) share a 100-byte blob; C (60) and D (50) are plain.
    insert_event(&c, 1, [0u8; 32], 80, 9_999_999_999);
    insert_event(&c, 2, [0u8; 32], 10, 9_999_999_999);
    insert_event(&c, 3, [0u8; 32], 60, 9_999_999_999);
    insert_event(&c, 4, [0u8; 32], 50, 9_999_999_999);
    crate::db::bump_counters(&c, 200, 0, 0).unwrap();

    let shared = [0xAAu8; 32];
    c.execute(
        "INSERT INTO blobs(hash,size,stored_at,expires_at) VALUES (?1, 100, 1, 9999999999)",
        rusqlite::params![&shared[..]],
    )
    .unwrap();
    for id in [1u8, 2] {
        c.execute(
            "INSERT INTO blob_refs(hash,event_id) VALUES (?1, ?2)",
            rusqlite::params![&shared[..], &[id; 32][..]],
        )
        .unwrap();
    }
    crate::db::bump_counters(&c, 0, 100, 100).unwrap();

    // Used = 300. The precomputed order (A, C, D, B) would evict A, C, D.
    // Recomputing evicts A, then B (now 110-byte footprint), stopping at
    // 110 <= 150.
    let out = event_evict_to(&c, &test_cfg(&dir), 150).unwrap();
    assert_eq!(out.events_evicted, 2, "stale ranking evicted extra events");
    assert_eq!(crate::db::used_bytes(&c), 110);

    let _ = std::fs::remove_dir_all(&dir);
}

/// Ranking uses the event envelope **plus** blobs only that event keeps
/// alive; a shared blob counts for nobody.
#[tokio::test]
async fn event_victims_rank_by_envelope_plus_sole_claimed_blobs() {
    let dir = temp_dir("reaper-footprint");
    let db = Db::open(&dir);
    let cfg = test_cfg(&dir);

    db.write(|c| -> rusqlite::Result<()> {
        // Event 1: 10-byte envelope + a 100-byte blob only it claims = 110.
        insert_event(c, 1, [0u8; 32], 10, 9_999_999_999);
        insert_blob_ref(c, 1, 1, 100);
        // Event 2: 150-byte envelope, no blobs = 150.
        insert_event(c, 2, [0u8; 32], 150, 9_999_999_999);
        // Event 3: 20-byte envelope, no blobs = 20.
        insert_event(c, 3, [0u8; 32], 20, 9_999_999_999);
        crate::db::bump_counters(c, 180, 0, 0)
    })
    .await
    .unwrap();

    let cfg_victims = cfg.clone();
    let victims = db
        .read(move |c| event_victims(c, &cfg_victims))
        .await
        .unwrap();
    assert_eq!(
        victims.iter().map(|v| v.id).collect::<Vec<_>>(),
        vec![
            EventId::new([2u8; 32]),
            EventId::new([1u8; 32]),
            EventId::new([3u8; 32])
        ],
        "victims were not ranked by envelope + sole-claimed blob bytes"
    );
    assert_eq!(victims[1].blob_bytes, 100);
    assert_eq!(victims[1].footprint(), 110);
    assert_eq!(victims[0].footprint(), 150);

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn shared_blobs_are_not_counted_in_any_event_footprint() {
    let dir = temp_dir("reaper-shared-blob");
    let db = Db::open(&dir);
    let cfg = test_cfg(&dir);

    db.write(|c| -> rusqlite::Result<()> {
        insert_event(c, 1, [0u8; 32], 40, 9_999_999_999);
        insert_event(c, 2, [0u8; 32], 20, 9_999_999_999);
        insert_event(c, 3, [0u8; 32], 10, 9_999_999_999);
        crate::db::bump_counters(c, 70, 0, 0)?;
        // One 100-byte blob kept alive by both event 1 and event 2.
        insert_blob_ref(c, 9, 1, 100);
        c.execute(
            "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
            rusqlite::params![&[9u8; 32][..], &[2u8; 32][..]],
        )?;
        Ok(())
    })
    .await
    .unwrap();

    let cfg_victims = cfg.clone();
    let victims = db
        .read(move |c| event_victims(c, &cfg_victims))
        .await
        .unwrap();
    assert_eq!(
        victims.iter().map(|v| v.blob_bytes).collect::<Vec<_>>(),
        vec![0, 0, 0],
        "a shared blob was charged to a victim"
    );
    assert_eq!(
        victims.iter().map(|v| v.id).collect::<Vec<_>>(),
        vec![
            EventId::new([1u8; 32]),
            EventId::new([2u8; 32]),
            EventId::new([3u8; 32])
        ],
        "shared-blob events were not ranked by envelope size"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Pressure eviction ranks by forward storage-time burden: reclaimable
/// bytes * remaining hours. A fresh long-lived event goes before a bigger
/// one that is about to expire, even when the near-expiry event's original
/// TTL was far longer (time already held is sunk cost).
#[tokio::test]
async fn event_victims_rank_by_remaining_weight() {
    let dir = temp_dir("reaper-remaining-weight");
    let db = Db::open(&dir);
    let cfg = test_cfg(&dir);
    let now = crate::store::reaper::now();

    db.write(move |c| -> rusqlite::Result<()> {
        // Event 1: 10B, fresh, 30 days remaining => weight 10 * 720 = 7200.
        insert_event_created(c, 1, [0u8; 32], 10, now, now + 30 * 24 * 3600);
        // Event 2: 100B, created 10 years ago (original TTL ~10 years) but
        // only 1 hour remaining => weight 100 * 1 = 100. The old
        // original-TTL ranking would have evicted this first.
        insert_event_created(c, 2, [0u8; 32], 100, now - 10 * 365 * 24 * 3600, now + 3600);
        // Event 3: 50B, fresh, 2 hours remaining => weight 50 * 2 = 100.
        insert_event_created(c, 3, [0u8; 32], 50, now, now + 2 * 3600);
        crate::db::bump_counters(c, 160, 0, 0)
    })
    .await
    .unwrap();

    let cfg_victims = cfg.clone();
    let victims = db
        .read(move |c| event_victims(c, &cfg_victims))
        .await
        .unwrap();
    assert_eq!(
        victims.iter().map(|v| v.id).collect::<Vec<_>>(),
        vec![
            EventId::new([1u8; 32]),
            EventId::new([2u8; 32]),
            EventId::new([3u8; 32])
        ],
        "expected remaining-weight order: fresh long-lived first, near-expiry protected"
    );
    assert_eq!(victims[0].eviction_weight(now), 7200);
    assert_eq!(victims[1].eviction_weight(now), 100);
    assert_eq!(victims[1].footprint(), 100);
    assert_eq!(victims[2].eviction_weight(now), 100);
    assert_eq!(victims[2].footprint(), 50);

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `/api/v1/node` sees what eviction could reclaim: candidates, bytes, largest.
#[tokio::test]
async fn eviction_summary_reports_candidates_and_reclaimable_bytes() {
    let dir = temp_dir("reaper-summary");
    let db = Db::open(&dir);
    let mut cfg = test_cfg(&dir);
    let pinned = [0x55u8; 32];
    cfg.policy = PolicyRules::test_owner(pinned);

    db.write(move |c| -> rusqlite::Result<()> {
        // Evictable: 10-byte envelope + a 100-byte sole blob = 110.
        insert_event(c, 1, [0u8; 32], 10, 9_999_999_999);
        insert_blob_ref(c, 1, 1, 100);
        // Evictable: 20-byte envelope, no blobs.
        insert_event(c, 2, [0u8; 32], 20, 9_999_999_999);
        // Pinned: excluded from the summary.
        insert_event(c, 3, pinned, 30, 9_999_999_999);
        insert_blob_ref(c, 2, 3, 200);
        crate::db::bump_counters(c, 60, 0, 0)
    })
    .await
    .unwrap();

    let cfg_summary = cfg.clone();
    let summary = db
        .read(move |c| eviction_summary(c, &cfg_summary))
        .await
        .unwrap();
    assert_eq!(summary.candidates, 2);
    assert_eq!(summary.envelope_bytes, 30);
    assert_eq!(summary.blob_bytes, 100);
    assert_eq!(summary.envelope_bytes + summary.blob_bytes, 130);
    assert_eq!(summary.largest_footprint, 110);
    let largest = summary.largest_event.expect("largest candidate missing");
    assert_eq!(largest.id, EventId::new([1u8; 32]));
    assert_eq!(largest.collection, "c");
    assert_eq!(largest.envelope_bytes, 10);
    assert_eq!(largest.blob_bytes, 100);
    assert_eq!(largest.reclaimable_bytes, 110);
    assert_eq!(largest.created_at, Timestamp::new(1));
    assert_eq!(largest.expires_at, Timestamp::new(9_999_999_999));
    // Remaining hours are a snapshot against the wall clock, so allow the
    // hour boundary to tick between this read and the summary query; the
    // reported weight must still be exactly reclaimable * remaining.
    let expected_remaining = ((9_999_999_999 - crate::store::reaper::now()) / 3600).max(1);
    assert!(
        (largest.remaining_hours - expected_remaining).abs() <= 1,
        "remaining_hours {} vs expected ~{expected_remaining}",
        largest.remaining_hours
    );
    assert_eq!(
        largest.weight,
        largest.reclaimable_bytes * largest.remaining_hours
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Evict the biggest total footprint first and stop as soon as the target
/// is reached, without deleting extra events.
#[tokio::test]
async fn eviction_removes_biggest_footprint_first_and_stops_at_target() {
    let dir = temp_dir("reaper-footprint-evict");
    let db = Db::open(&dir);
    let cfg = test_cfg(&dir); // store 100 -> watermark 100, target 95

    db.write(move |c| -> rusqlite::Result<()> {
        for i in 1..=3u8 {
            insert_event(c, i, [0u8; 32], 30, 9_999_999_999);
        }
        crate::db::bump_counters(c, 90, 0, 0)?;
        // Event 2 is 30-byte envelope + a sole-claimed 40-byte blob = 70,
        // making it the biggest victim.
        insert_blob_ref(c, 2, 2, 40);
        Ok(())
    })
    .await
    .unwrap();

    let cfg_evict = cfg.clone();
    let out = db
        .write(move |c| event_evict_to(c, &cfg_evict, cfg_evict.target_bytes() as i64))
        .await
        .unwrap();

    // 130 charged bytes; deleting event 2 frees 70, leaving 60 <= 95.
    assert_eq!(out.events_evicted, 1);
    let (present, used) = db
        .read(|c| {
            let exists = |id: u8| -> i64 {
                c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM events WHERE id = ?1)",
                    [&[id; 32][..]],
                    |r| r.get(0),
                )
                .unwrap()
            };
            (exists(2), crate::db::used_bytes(c))
        })
        .await;
    assert_eq!(present, 0, "the biggest-footprint event was not evicted");
    assert!(
        used <= cfg.target_bytes() as i64,
        "used {used} above target"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// Pressure eviction deletes events to stay under budget.
#[tokio::test]
async fn pressure_eviction_removes_events() {
    let dir = temp_dir("reaper-evict-events");
    let db = Db::open(&dir);
    let cfg = test_cfg(&dir);

    db.write(move |c| -> rusqlite::Result<()> {
        for i in 1..=4u8 {
            insert_event(c, i, [0u8; 32], 30, 9_999_999_999);
        }
        crate::db::bump_counters(c, 120, 0, 0)?;
        Ok(())
    })
    .await
    .unwrap();

    let cfg_evict = cfg.clone();
    let out = db
        .write(move |c| event_evict_to(c, &cfg_evict, cfg_evict.target_bytes() as i64))
        .await
        .unwrap();
    assert!(out.events_evicted > 0, "something was evicted");

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
