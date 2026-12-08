//! Sweep, tick and peer-state maintenance tests.

use rusqlite::Connection;

use crate::db::Db;
use crate::store::blobs;
use crate::types::BlobHash;

use super::super::sweep::{PEER_STATE_TTL_SECONDS, prune_stale_peers};
use super::super::{last_sweep_at, now, reaper_tick, sweep_once};
use super::{temp_dir, test_cfg};

#[test]
fn stale_peer_cleanup_preserves_configured_and_recent_peers() {
    let dir = temp_dir("reaper-peer-cleanup");
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();
    let now = PEER_STATE_TTL_SECONDS + 10_000;
    let cutoff = now - PEER_STATE_TTL_SECONDS;
    let configured = "https://configured.example";
    let stale = "peer:stale";
    let recent = "peer:recent";
    let orphan = "peer:orphan-battery";

    for (url, last_seen) in [
        (configured, cutoff - 1),
        (stale, cutoff - 1),
        (recent, cutoff + 1),
    ] {
        c.execute(
            "INSERT INTO sync_peers (url, last_seen_at) VALUES (?1, ?2)",
            rusqlite::params![url, last_seen],
        )
        .unwrap();
    }
    for (url, updated_at) in [
        (configured, now),
        (stale, now),
        (recent, now),
        (orphan, now),
    ] {
        c.execute(
            "INSERT INTO peer_battery (url, remaining, max, updated_at)
             VALUES (?1, 1.0, 1.0, ?2)",
            rusqlite::params![url, updated_at],
        )
        .unwrap();
    }

    let mut cfg = test_cfg(&dir);
    cfg.sync_nodes = vec![configured.to_string()];
    let (peers_removed, batteries_removed) = prune_stale_peers(&c, &cfg, now).unwrap();
    assert_eq!(peers_removed, 1);
    assert_eq!(batteries_removed, 2);

    let peers: Vec<String> = {
        let mut stmt = c
            .prepare("SELECT url FROM sync_peers ORDER BY url")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    assert_eq!(
        peers,
        vec![configured.to_string(), recent.to_string()],
        "configured offline and recently active peers should remain"
    );
    let batteries: Vec<String> = {
        let mut stmt = c
            .prepare("SELECT url FROM peer_battery ORDER BY url")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap()
    };
    assert_eq!(batteries, vec![configured.to_string(), recent.to_string()]);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn tick_reconciles_drifted_counters_and_records_sweep_time() {
    let dir = temp_dir("reaper-reconcile");
    let db = Db::open(&dir);
    let cfg = test_cfg(&dir);
    let cfg_tick = cfg.clone();

    db.write(|c| {
        c.execute(
            "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
             VALUES (?1, ?2, 'c', 1, 9999999999, x'', 30)",
            rusqlite::params![[9u8; 32], [0u8; 32]],
        )
        .unwrap();
        // Deliberately leave live_bytes_events stale at zero.
    })
    .await;

    let before = now();
    reaper_tick(&db, cfg_tick).await;

    let (ev, _) = db.read(crate::db::live_bytes).await;
    assert_eq!(ev, 30, "reaper did not reconcile the event byte counter");
    assert!(
        last_sweep_at() >= before,
        "reaper did not record the sweep time"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A broken schema is reported as an error, never as a panic.
#[test]
fn sweep_reports_a_missing_schema_instead_of_panicking() {
    let dir = temp_dir("reaper-noschema");
    let c = Connection::open_in_memory().unwrap();
    let err = sweep_once(&c, &test_cfg(&dir)).expect_err("missing schema must be an error");
    assert!(
        err.to_string().contains("no such table"),
        "unexpected error: {err}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

/// The periodic loop survives a failed tick and stays alive for the next.
#[tokio::test]
async fn reaper_tick_survives_a_broken_schema() {
    let dir = temp_dir("reaper-broken");
    let db = Db::open(&dir);
    db.write(|c| c.execute("DROP TABLE events", []).unwrap())
        .await;

    reaper_tick(&db, test_cfg(&dir)).await;
    // Reaching this point is the assertion: the tick did not panic.

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A lowered unclaimed byte cap takes effect on the next sweep, without
/// waiting for a new upload, and evicts the oldest orphan first.
#[tokio::test]
async fn sweep_enforces_the_unclaimed_byte_cap() {
    let dir = temp_dir("reaper-unclaimed-cap");
    blobs::init_dirs(&dir).unwrap();
    let db = Db::open(&dir);
    let mut cfg = test_cfg(&dir);
    cfg.unclaimed_limit_bytes = 10;

    let old = [0x51u8; 32];
    let new = [0x52u8; 32];
    let cfg2 = cfg.clone();
    let dir2 = dir.clone();
    db.write(move |c| -> rusqlite::Result<()> {
        for (hash, stored_at) in [(old, 1), (new, 2)] {
            c.execute(
                "INSERT INTO blobs(hash,size,stored_at,expires_at)
                 VALUES (?1, 8, ?2, 9999999999)",
                rusqlite::params![&hash[..], stored_at],
            )?;
            std::fs::write(blobs::blob_path(&dir2, &BlobHash::new(hash)), [0u8; 8]).unwrap();
        }
        crate::db::bump_counters(c, 0, 16, 0)?;
        sweep_once(c, &cfg2)?;
        Ok(())
    })
    .await
    .unwrap();

    let (old_row, new_row) = db
        .read(move |c| {
            let exists = |h: &[u8; 32]| -> i64 {
                c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                    [&h[..]],
                    |r| r.get(0),
                )
                .unwrap()
            };
            (exists(&old), exists(&new))
        })
        .await;
    assert_eq!(old_row, 0, "the sweep did not evict the oldest orphan");
    assert_eq!(new_row, 1, "the sweep over-evicted past the cap");
    assert!(!blobs::blob_path(&dir, &BlobHash::new(old)).exists());
    assert!(blobs::blob_path(&dir, &BlobHash::new(new)).exists());

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}
