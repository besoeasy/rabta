use std::path::{Path, PathBuf};

use rusqlite::OptionalExtension;

use super::passes::refresh_blob_expiry;
use super::paths::blob_path;
use super::trim::{UnclaimedEviction, trim_unclaimed};
use super::upload::Staged;
use super::wire::validate_wire_file;
use crate::types::BlobHash;

/// File removals deferred until the surrounding DB transaction commits.
/// Eviction can run inside an admission transaction; unlinking immediately
/// would leave rows without bytes if that transaction rolls back.
#[derive(Debug, Default)]
pub struct UnlinkQueue {
    paths: Vec<PathBuf>,
}

impl UnlinkQueue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, path: PathBuf) {
        self.paths.push(path);
    }

    pub fn flush(&mut self) {
        for path in self.paths.drain(..) {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Move a staged temp file into its content-addressed slot.
/// Returns Ok(false) when the bytes already exist (dedupe: existing wins).
/// Called inside the install transaction, before commit; a crash between the
/// move and the commit leaves an orphan file the boot sweep removes.
pub fn materialize(data_dir: &Path, staged: &Staged) -> std::io::Result<bool> {
    let dest = blob_path(data_dir, &staged.hash);
    if dest.is_file() {
        std::fs::remove_file(&staged.path)?;
        return Ok(false);
    }
    std::fs::rename(&staged.path, &dest).map(|_| true)
}

/// Whether a live event currently claims this blob.
pub fn blob_is_claimed(c: &rusqlite::Connection, hash: &BlobHash) -> rusqlite::Result<bool> {
    c.query_row(
        "SELECT EXISTS(
           SELECT 1 FROM blob_refs r
             JOIN events e ON e.id = r.event_id
            WHERE r.hash = ?1)",
        [hash],
        |r| r.get::<_, i64>(0),
    )
    .map(|n| n != 0)
}

/// Blob-row insert; idempotent by hash (dedupe by content). Must run inside
/// the caller's transaction so the row and its counter move together. The
/// final watermark re-check uses the authoritative counter table.
///
/// A duplicate only refreshes access metadata and re-derives expiry from the
/// current event references; it can never extend an unclaimed blob past its
/// 6-hour window.
pub fn insert_blob_row(
    c: &rusqlite::Connection,
    hash: &BlobHash,
    size: u64,
    stored_at: i64,
    expires_at: i64,
    store_watermark: u64,
) -> rusqlite::Result<BlobInsertResult> {
    let exists: i64 = c.query_row(
        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
        [hash],
        |r| r.get(0),
    )?;
    if exists == 1 {
        c.execute(
            "UPDATE blobs SET last_access_at = MAX(last_access_at, ?2) WHERE hash = ?1",
            rusqlite::params![hash, stored_at],
        )?;
        refresh_blob_expiry(c, hash)?;
        return Ok(BlobInsertResult::Deduped);
    }

    // Unclaimed uploads are outside the budget: they live in the 6-hour
    // window and only the disk free floor applies. A blob already claimed by
    // an event is charged and must fit the combined budget.
    let claimed = blob_is_claimed(c, hash)?;
    if claimed && crate::db::used_bytes(c).max(0) as u64 + size > store_watermark {
        return Ok(BlobInsertResult::WatermarkFull);
    }

    c.execute(
        "INSERT INTO blobs(hash, size, stored_at, expires_at)
         VALUES (?1, ?2, ?3, ?4)",
        rusqlite::params![hash, size as i64, stored_at, expires_at],
    )?;
    // An event may already reference this hash (uploaded out of order), in
    // which case the blob inherits that event's expiry immediately.
    refresh_blob_expiry(c, hash)?;
    crate::db::bump_counters(c, 0, size as i64, if claimed { size as i64 } else { 0 })?;
    Ok(BlobInsertResult::Inserted)
}

#[derive(Debug, PartialEq)]
pub enum BlobInsertResult {
    Inserted,
    Deduped,
    WatermarkFull,
}

/// Destination of an install attempt.
#[derive(Debug, PartialEq)]
pub enum Install {
    Fresh,
    Deduped,
    Refused,
    /// Battery below the ingress floor; regen restores admission.
    Quota {
        retry_after: u64,
    },
    /// Staged bytes are not a RABTA1 encrypted container.
    NotEncrypted,
}

/// Install a staged temp file: transactional accept-or-refuse + file move.
///
/// Admission and any eviction it triggers run in the same transaction as the
/// blob row, so a failed insert rolls the eviction back.
///
/// The file is moved into its content-addressed slot *inside* the writer lock
/// but before the row commit. A crash before the commit leaves an orphan file
/// (removed by boot hygiene); a crash after it leaves a complete row+file pair.
/// A materialization failure rolls the row back, so we never publish a row
/// whose bytes are missing.
pub async fn install_staged(
    db: &crate::db::Db,
    cfg: &crate::config::Config,
    staged: Staged,
    battery_cost: f64,
) -> rusqlite::Result<Install> {
    let (outcome, leftover) = install_staged_keep(db, cfg, staged, battery_cost).await?;
    if let Some(staged) = leftover {
        staged.discard();
    }
    Ok(outcome)
}

/// Like `install_staged`, but returns the staged file when admission is
/// refused so the caller can stream it through without caching it.
pub async fn install_staged_keep(
    db: &crate::db::Db,
    cfg: &crate::config::Config,
    staged: Staged,
    battery_cost: f64,
) -> rusqlite::Result<(Install, Option<Staged>)> {
    let dir = cfg.data_dir.clone();
    let water = cfg.watermark_bytes();
    let cfg2 = cfg.clone();
    let hash = staged.hash;
    let size = staged.size;
    let now = crate::store::reaper::now();
    let expires_at = now.saturating_add(crate::db::BLOB_UNCLAIMED_TTL_SECONDS);

    db.write(
        move |c: &rusqlite::Connection| -> rusqlite::Result<(Install, Option<Staged>)> {
            let tx = c.unchecked_transaction()?;
            let mut unlinks = UnlinkQueue::new();

            // A duplicate install adds no bytes: never evict for a retry.
            let exists: i64 = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                [&hash],
                |r| r.get(0),
            )?;
            let mut unclaimed_eviction = UnclaimedEviction::default();
            if exists == 0 {
                // The relay stores client-encrypted containers only. The
                // upload door checks the stream as bytes arrive; this is the
                // authoritative check on the staged file (covers blobs a
                // malicious peer's worker downloaded).
                if validate_wire_file(&staged.path).is_err() {
                    drop(tx);
                    return Ok((Install::NotEncrypted, Some(staged)));
                }
                // A duplicate adds no bytes and pays no battery; new
                // bytes pay before any eviction work happens. Charging
                // inside the transaction means a later rollback (no
                // room, watermark full, materialize failure) refunds it.
                if battery_cost > 0.0 {
                    match crate::sync::battery::reserve_battery(
                        &tx,
                        battery_cost,
                        now,
                        crate::sync::battery::SYNC_BATTERY_MAX,
                        cfg2.battery_regen_per_sec,
                    ) {
                        Ok(_) => {}
                        Err(retry) => {
                            drop(tx);
                            return Ok((Install::Quota { retry_after: retry }, Some(staged)));
                        }
                    }
                }
                let claimed = blob_is_claimed(&tx, &hash)?;
                if claimed {
                    // Claimed uploads are charged to the combined budget.
                    if crate::store::reaper::blob_pressure_check(
                        &tx,
                        &cfg2,
                        size,
                        claimed,
                        &mut unlinks,
                    )
                    .is_err()
                    {
                        drop(tx); // rollback any eviction
                        return Ok((Install::Refused, Some(staged)));
                    }
                } else {
                    // Unclaimed uploads are outside the combined budget but
                    // share a separate byte ceiling. Make room by
                    // evicting the oldest unclaimed rows.
                    match trim_unclaimed(&tx, &cfg2, size, &mut unlinks)? {
                        Some(ev) => unclaimed_eviction = ev,
                        None => {
                            drop(tx); // rollback any eviction
                            return Ok((Install::Refused, Some(staged)));
                        }
                    }
                }
            }
            let r = insert_blob_row(&tx, &hash, size, now, expires_at, water)?;
            if r == BlobInsertResult::WatermarkFull {
                drop(tx); // rollback any eviction
                return Ok((Install::Refused, Some(staged)));
            }
            let moved = match materialize(&dir, &staged) {
                Ok(moved) => moved,
                Err(e) => {
                    tracing::error!("materialize {}: {e}", staged.hash);
                    drop(tx); // rollback the row: never publish a row without bytes
                    return Ok((Install::Refused, Some(staged)));
                }
            };
            let _ = tx.execute("DELETE FROM sync_blob_queue WHERE hash = ?1", [hash]);
            if let Err(e) = tx.commit() {
                if moved && r == BlobInsertResult::Inserted {
                    let _ = std::fs::remove_file(blob_path(&dir, &hash));
                }
                return Err(e);
            }
            // The row is durable; now it is safe to unlink evicted files.
            unlinks.flush();
            if unclaimed_eviction.blobs > 0 {
                crate::store::reaper::record_unclaimed_eviction(
                    unclaimed_eviction.blobs,
                    unclaimed_eviction.bytes,
                );
            }
            let outcome = if r == BlobInsertResult::Inserted {
                Install::Fresh
            } else {
                Install::Deduped
            };
            Ok((outcome, None))
        },
    )
    .await
}

/// Remove one blob row + its file. Returns freed bytes.
/// File removal is immediate; transactional callers use `delete_blob_with`
/// and flush the queue only after commit.
pub fn delete_blob(
    c: &rusqlite::Connection,
    hash: &BlobHash,
    data_dir: &Path,
) -> rusqlite::Result<i64> {
    let mut unlinks = UnlinkQueue::new();
    let freed = delete_blob_with(c, hash, data_dir, &mut unlinks)?;
    unlinks.flush();
    Ok(freed)
}

/// Transaction-safe variant: records the file path instead of unlinking it.
pub fn delete_blob_with(
    c: &rusqlite::Connection,
    hash: &BlobHash,
    data_dir: &Path,
    unlinks: &mut UnlinkQueue,
) -> rusqlite::Result<i64> {
    let Some(size): Option<i64> = c
        .query_row("SELECT size FROM blobs WHERE hash = ?1", [hash], |r| r.get(0))
        .optional()?
    else {
        return Ok(0);
    };
    let claimed = blob_is_claimed(c, hash)?;
    let n = c.execute("DELETE FROM blobs WHERE hash = ?1", [hash])?;
    if n == 0 {
        return Ok(0);
    }
    crate::db::bump_counters(c, 0, -size, if claimed { -size } else { 0 })?;
    unlinks.push(blob_path(data_dir, hash));
    Ok(size)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Db;
    use crate::store::blobs::test_util::*;
    use crate::store::blobs::{blob_pass, init_dirs, tmp_dir, wire_wrap};
    use crate::sync::battery::SYNC_BATTERY_MAX;

    #[tokio::test]
    async fn blob_install_charges_battery_duplicates_are_free_quota_refuses() {
        let dir = temp_dir("blob-battery-charge");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);

        async fn battery(db: &Db) -> f64 {
            db.read(|c| {
                c.query_row("SELECT battery FROM sync_meta WHERE id = 1", [], |r| {
                    r.get(0)
                })
                .unwrap()
            })
            .await
        }

        // Fresh install pays the ingress price.
        let a = staged_file(&dir, [7u8; 32], b"battery-a", "a");
        assert_eq!(
            install_staged(&db, &cfg, a, 100.0).await.unwrap(),
            Install::Fresh
        );
        let after_first: f64 = battery(&db).await;
        assert!((after_first - (SYNC_BATTERY_MAX - 100.0)).abs() < 1.0);

        // The same bytes again: free.
        let dup = staged_file(&dir, [7u8; 32], b"battery-a", "a2");
        assert_eq!(
            install_staged(&db, &cfg, dup, 100.0).await.unwrap(),
            Install::Deduped
        );
        let after_dup: f64 = battery(&db).await;
        assert!((after_dup - after_first).abs() < 1.0);

        // Drained tank: refused with a regen wait, nothing installed.
        db.write(|c| {
            c.execute("UPDATE sync_meta SET battery = 50.0", [])
                .unwrap();
            Ok::<(), rusqlite::Error>(())
        })
        .await
        .unwrap();
        let b = staged_file(&dir, [8u8; 32], b"battery-b", "b");
        match install_staged(&db, &cfg, b, 100.0).await.unwrap() {
            Install::Quota { retry_after } => assert!(retry_after >= 1),
            other => panic!("expected quota refusal, got {other:?}"),
        }
        let exists: i64 = db
            .read(|c| {
                c.query_row(
                    "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                    [[8u8; 32]],
                    |r| r.get(0),
                )
                .unwrap()
            })
            .await;
        assert_eq!(exists, 0);
    }
    #[tokio::test]
    async fn install_rejects_a_peer_served_plaintext_file() {
        let dir = temp_dir("blob-wire-install");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);

        let path = tmp_dir(&dir).join("peer-raw");
        std::fs::write(&path, b"plain bytes, no container").unwrap();
        let staged = Staged::new(BlobHash::new([0xEEu8; 32]), 24, path.clone());

        let r = install_staged(&db, &cfg, staged, 0.0).await.unwrap();
        assert_eq!(r, Install::NotEncrypted);
        assert!(!path.exists(), "refused staged file was discarded");
        let rows: i64 = db
            .read(|c| {
                c.query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
                    .unwrap()
            })
            .await;
        assert_eq!(rows, 0);
        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn unclaimed_blob_admission_never_evicts_events() {
        let dir = temp_dir("blob-local-keep-events");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        seed_event(&db, [9u8; 32], 90).await;

        let local = staged_file(&dir, [4u8; 32], b"0123456789", "local");
        let outcome = install_staged(&db, &cfg, local, 0.0).await.unwrap();
        assert_eq!(outcome, Install::Fresh);
        let events: i64 = db
            .read(|c| {
                c.query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
                    .unwrap()
            })
            .await;
        assert_eq!(
            events, 1,
            "an unclaimed upload reclaimed events from the combined budget"
        );

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn watermark_refusal_discards_staged_file() {
        let dir = temp_dir("blob-refusal");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = crate::config::Config::test_cfg(dir.clone(), 10);

        let path = tmp_dir(&dir).join("staged");
        let bytes = wire_wrap(b"0123456789");
        std::fs::write(&path, &bytes).unwrap();
        let staged = Staged::new(BlobHash::new([7u8; 32]), bytes.len() as u64, path.clone());

        seed_event(&db, [9u8; 32], 9).await;
        // Claim the (not yet uploaded) hash so the install is charged to the
        // combined budget instead of the free 6-hour window.
        db.write(|c: &rusqlite::Connection| {
            c.execute(
                "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
                rusqlite::params![&[7u8; 32][..], &[9u8; 32][..]],
            )
        })
        .await
        .unwrap();

        let outcome = install_staged(&db, &cfg, staged, 0.0).await.unwrap();
        assert_eq!(outcome, Install::Refused);
        assert!(!path.exists(), "refused upload left its temp file behind");

        let rows: i64 = db
            .read(|c| {
                c.query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
                    .unwrap()
            })
            .await;
        assert_eq!(rows, 0);

        let events: i64 = db
            .read(|c| {
                c.query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
                    .unwrap()
            })
            .await;
        assert_eq!(events, 1, "a refused blob upload reclaimed events");

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn failed_materialize_rolls_back_the_blob_row() {
        let dir = temp_dir("blob-materialize-fail");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);

        let hash = [7u8; 32];
        // A directory at the destination makes the final rename fail.
        std::fs::create_dir_all(blob_path(&dir, &BlobHash::new(hash))).unwrap();
        let staged = staged_file(&dir, hash, b"0123456789", "fail");
        let path = staged.path.clone();

        let outcome = install_staged(&db, &cfg, staged, 0.0).await.unwrap();
        assert_eq!(outcome, Install::Refused);
        assert!(
            !path.exists(),
            "failed materialization left its temp file behind"
        );
        let rows: i64 = db
            .read(|c| {
                c.query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
                    .unwrap()
            })
            .await;
        assert_eq!(rows, 0, "row was published without its bytes");

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn refusal_keeps_the_staged_file_for_stream_through() {
        let dir = temp_dir("blob-refusal-keep");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = crate::config::Config::test_cfg(dir.clone(), 10);

        let path = tmp_dir(&dir).join("staged");
        let bytes = wire_wrap(b"0123456789");
        std::fs::write(&path, &bytes).unwrap();
        let staged = Staged::new(BlobHash::new([7u8; 32]), bytes.len() as u64, path.clone());

        seed_event(&db, [9u8; 32], 9).await;
        db.write(|c: &rusqlite::Connection| {
            c.execute(
                "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
                rusqlite::params![&[7u8; 32][..], &[9u8; 32][..]],
            )
        })
        .await
        .unwrap();

        let (outcome, leftover) = install_staged_keep(&db, &cfg, staged, 0.0).await.unwrap();
        assert_eq!(outcome, Install::Refused);
        assert!(path.exists(), "stream-through staging was discarded");
        leftover.unwrap().discard();
        assert!(!path.exists());

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn deduped_install_heals_a_missing_file() {
        let dir = temp_dir("blob-heal");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        let hash = [8u8; 32];
        let dest = blob_path(&dir, &BlobHash::new(hash));

        let first = install_staged(&db, &cfg, staged_file(&dir, hash, b"abcd", "first"), 0.0)
            .await
            .unwrap();
        assert_eq!(first, Install::Fresh);
        assert_eq!(std::fs::read(&dest).unwrap(), wire_wrap(b"abcd"));

        std::fs::remove_file(&dest).unwrap();
        let second = install_staged(&db, &cfg, staged_file(&dir, hash, b"abcd", "second"), 0.0)
            .await
            .unwrap();
        assert_eq!(second, Install::Deduped);
        assert_eq!(
            std::fs::read(&dest).unwrap(),
            wire_wrap(b"abcd"),
            "dedupe did not heal the file"
        );

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn unclaimed_blob_expires_after_six_hours() {
        let dir = temp_dir("blob-lease");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        let hash = [5u8; 32];
        let dest = blob_path(&dir, &BlobHash::new(hash));

        let outcome = install_staged(&db, &cfg, staged_file(&dir, hash, b"abcd", "lease"), 0.0)
            .await
            .unwrap();
        assert_eq!(outcome, Install::Fresh);

        let (stored_at, expires_at): (i64, i64) = db
            .read(move |c| {
                c.query_row(
                    "SELECT stored_at, expires_at FROM blobs WHERE hash = ?1",
                    [&hash[..]],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .unwrap()
            })
            .await;
        assert_eq!(
            expires_at,
            stored_at + crate::db::BLOB_UNCLAIMED_TTL_SECONDS,
            "an unclaimed blob did not get the 6-hour window"
        );

        let dir2 = dir.clone();
        db.write(move |c| {
            let report = blob_pass(c, expires_at + 1, &dir2).unwrap();
            assert_eq!(report.blobs_removed, 1);
        })
        .await;
        assert!(!dest.exists(), "expired blob file survived the sweep");
        let rows: i64 = db
            .read(|c| {
                c.query_row("SELECT COUNT(*) FROM blobs", [], |r| r.get(0))
                    .unwrap()
            })
            .await;
        assert_eq!(rows, 0, "expired blob row survived the sweep");

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn upload_after_event_claim_inherits_event_expiry() {
        let dir = temp_dir("blob-claim-late");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        let hash = [0x33u8; 32];
        let event_id = [0x44u8; 32];
        let now = crate::store::reaper::now();
        let event_expiry = now + 5_000;

        db.write(move |c| {
            c.execute(
                "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
                 VALUES (?1, ?2, 'test', ?3, ?4, '{}', 2)",
                rusqlite::params![&event_id[..], &[7u8; 32][..], now, event_expiry],
            )
            .unwrap();
            c.execute(
                "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
                rusqlite::params![&hash[..], &event_id[..]],
            )
            .unwrap();
        })
        .await;

        let outcome = install_staged(&db, &cfg, staged_file(&dir, hash, b"abcd", "late"), 0.0)
            .await
            .unwrap();
        assert_eq!(outcome, Install::Fresh);

        let expires_at: i64 = db
            .read(move |c| {
                c.query_row(
                    "SELECT expires_at FROM blobs WHERE hash = ?1",
                    [&hash[..]],
                    |r| r.get(0),
                )
                .unwrap()
            })
            .await;
        assert_eq!(
            expires_at, event_expiry,
            "upload ignored an event that already claimed the hash"
        );

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn dedupe_never_extends_an_unclaimed_blob() {
        let dir = temp_dir("blob-dedupe");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        let hash = [6u8; 32];

        let first = install_staged(&db, &cfg, staged_file(&dir, hash, b"abcd", "first"), 0.0)
            .await
            .unwrap();
        assert_eq!(first, Install::Fresh);

        let stored_at: i64 = db
            .read(move |c| {
                c.query_row(
                    "SELECT stored_at FROM blobs WHERE hash = ?1",
                    [&hash[..]],
                    |r| r.get(0),
                )
                .unwrap()
            })
            .await;

        let far = stored_at + crate::db::BLOB_UNCLAIMED_TTL_SECONDS + 10_000;
        db.write(move |c| {
            c.execute(
                "UPDATE blobs SET expires_at = ?1 WHERE hash = ?2",
                rusqlite::params![far, &hash[..]],
            )
            .unwrap();
        })
        .await;

        let second = install_staged(&db, &cfg, staged_file(&dir, hash, b"abcd", "second"), 0.0)
            .await
            .unwrap();
        assert_eq!(second, Install::Deduped);
        let stored: i64 = db
            .read(move |c| {
                c.query_row(
                    "SELECT expires_at FROM blobs WHERE hash = ?1",
                    [&hash[..]],
                    |r| r.get(0),
                )
                .unwrap()
            })
            .await;
        assert_eq!(
            stored,
            stored_at + crate::db::BLOB_UNCLAIMED_TTL_SECONDS,
            "re-upload extended an unclaimed blob past 6 hours"
        );

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
