use std::path::PathBuf;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use super::paths::tmp_dir;
use super::upload::{Staged, UploadGovernor};
use super::wire::wire_wrap;
use crate::db::Db;
use crate::types::BlobHash;

pub(super) fn temp_dir(tag: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rabta-{tag}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

pub(super) fn test_cfg(dir: &std::path::Path) -> crate::config::Config {
    crate::config::Config::test_cfg(dir.to_path_buf(), 100)
}

pub(super) fn staged_file(dir: &std::path::Path, hash: [u8; 32], body: &[u8], tag: &str) -> Staged {
    let wrapped = wire_wrap(body);
    let path = tmp_dir(dir).join(tag);
    std::fs::write(&path, &wrapped).unwrap();
    Staged::new(BlobHash::new(hash), wrapped.len() as u64, path)
}

pub(super) async fn seed_event(db: &Db, id: [u8; 32], size: i64) {
    db.write(move |c: &rusqlite::Connection| -> rusqlite::Result<()> {
        c.execute(
            "INSERT INTO events(id,owner,collection,created_at,expires_at,data,size)
             VALUES (?1,?2,'c',1,9999999999,x'7b7d',?3)",
            rusqlite::params![&id[..], &[0u8; 32], size],
        )?;
        crate::db::bump_counters(c, size, 0, 0)?;
        Ok(())
    })
    .await
    .unwrap();
}

/// Insert a live blob plus the event that claims it, as an upload followed
/// by a publish would.
pub(super) async fn seed_claimed_blob(
    db: &Db,
    hash: [u8; 32],
    event_id: [u8; 32],
    size: i64,
    stored_at: i64,
) {
    db.write(move |c: &rusqlite::Connection| -> rusqlite::Result<()> {
        c.execute(
            "INSERT INTO events(id,owner,collection,created_at,expires_at,data,size)
             VALUES (?1,?2,'c',1,9999999999,x'7b7d',0)",
            rusqlite::params![&event_id[..], &[0u8; 32][..]],
        )?;
        c.execute(
            "INSERT INTO blobs(hash,size,stored_at,expires_at)
             VALUES (?1,?2,?3,9999999999)",
            rusqlite::params![&hash[..], size, stored_at],
        )?;
        c.execute(
            "INSERT INTO blob_refs(hash,event_id) VALUES (?1,?2)",
            rusqlite::params![&hash[..], &event_id[..]],
        )?;
        crate::db::bump_counters(c, 0, size, size)
    })
    .await
    .unwrap();
}

pub(super) fn test_governor(tmp_budget: i64, free_floor: u64) -> Arc<UploadGovernor> {
    UploadGovernor::for_test(tmp_budget, free_floor)
}

pub(super) fn tmp_files(dir: &std::path::Path) -> usize {
    std::fs::read_dir(tmp_dir(dir))
        .map(|entries| entries.flatten().filter(|e| e.path().is_file()).count())
        .unwrap_or(0)
}
