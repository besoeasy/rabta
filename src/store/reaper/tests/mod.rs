//! Shared fixtures for the reaper tests.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::Connection;

use crate::config::Config;

mod eviction;
mod policy;
mod sweep;

pub(super) fn temp_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rabta-{tag}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub(super) fn test_cfg(dir: &std::path::Path) -> Config {
    Config::test_cfg(dir.to_path_buf(), 100)
}

pub(super) fn seed_events(c: &Connection, count: u8, size: i64) {
    for i in 1..=count {
        c.execute(
            "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
             VALUES (?1, ?2, 'c', 1, 9999999999, x'', ?3)",
            rusqlite::params![[i; 32], [0u8; 32], size],
        )
        .unwrap();
    }
    crate::db::bump_counters(c, size * count as i64, 0, 0).unwrap();
}

pub(super) fn insert_event(c: &Connection, id: u8, owner: [u8; 32], size: i64, expires_at: i64) {
    insert_event_created(c, id, owner, size, 1, expires_at);
}

pub(super) fn insert_event_created(
    c: &Connection,
    id: u8,
    owner: [u8; 32],
    size: i64,
    created_at: i64,
    expires_at: i64,
) {
    c.execute(
        "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
         VALUES (?1, ?2, 'c', ?3, ?4, x'', ?5)",
        rusqlite::params![[id; 32], &owner[..], created_at, expires_at, size],
    )
    .unwrap();
}

/// Insert one live blob and claim it from `event_id`. The counters move the
/// same way a real upload + event reference would (blob bytes and
/// sole-claimed bytes).
pub(super) fn insert_blob_ref(c: &Connection, hash: u8, event_id: u8, size: i64) {
    c.execute(
        "INSERT INTO blobs(hash, size, stored_at, expires_at)
         VALUES (?1, ?2, 1, 9999999999)",
        rusqlite::params![[hash; 32], size],
    )
    .unwrap();
    c.execute(
        "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
        rusqlite::params![[hash; 32], [event_id; 32]],
    )
    .unwrap();
    crate::db::bump_counters(c, 0, size, size).unwrap();
}

pub(super) fn insert_event_in(
    c: &Connection,
    id: u8,
    owner: [u8; 32],
    collection: &str,
    size: i64,
    expires_at: i64,
    labels: &[&str],
) {
    c.execute(
        "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
         VALUES (?1, ?2, ?3, 1, ?4, x'', ?5)",
        rusqlite::params![[id; 32], &owner[..], collection, expires_at, size],
    )
    .unwrap();
    for l in labels {
        c.execute(
            "INSERT OR IGNORE INTO labels(event_id, label) VALUES (?1, ?2)",
            rusqlite::params![[id; 32], l],
        )
        .unwrap();
    }
}
