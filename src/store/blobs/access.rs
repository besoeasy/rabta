use std::time::Duration;

use crate::db::Db;
use crate::types::BlobHash;

/// Record a successful read (`GET` 200/206, `HEAD` 200, `GET` 304) for
/// eviction ordering. Reads never extend a blob's deadline. Throttled by
/// `BLOB_REFRESH_SECONDS` so a hot blob costs at most one writer transaction
/// per hour. A miss or expired row is a no-op.
pub fn touch_blob(c: &rusqlite::Connection, hash: &BlobHash, now: i64) -> rusqlite::Result<bool> {
    let n = c.execute(
        "UPDATE blobs
         SET last_access_at = ?2,
             access_count = access_count + 1
         WHERE hash = ?1
           AND expires_at > ?2
           AND last_access_at <= ?2 - ?3",
        rusqlite::params![hash, now, crate::db::BLOB_REFRESH_SECONDS],
    )?;
    Ok(n > 0)
}

/// Queue depth: reads beyond this drop their touch instead of growing memory.
const ACCESS_QUEUE: usize = 1024;
/// Distinct blobs coalesced into one transaction before an early flush.
const ACCESS_BATCH: usize = 256;
/// How often a partial batch is committed.
const ACCESS_FLUSH: Duration = Duration::from_secs(5);

/// Coalescing queue for blob access touches. Reads enqueue `(hash, now)` and
/// never wait on the writer; one flusher commits a batch every few seconds.
/// A full queue drops the touch, matching the best-effort bookkeeping contract.
#[derive(Clone, Debug)]
pub struct AccessTracker {
    tx: tokio::sync::mpsc::Sender<(BlobHash, i64)>,
}

/// Owns the flusher task so the caller can join it on shutdown.
pub struct AccessFlusher {
    pub tracker: AccessTracker,
    pub handle: tokio::task::JoinHandle<()>,
}

impl AccessTracker {
    /// Spawn the access flusher and return both the tracker and its task handle.
    pub fn spawn(db: Db) -> AccessFlusher {
        Self::spawn_with(db, ACCESS_FLUSH)
    }

    fn spawn_with(db: Db, flush_every: Duration) -> AccessFlusher {
        let (tx, mut rx) = tokio::sync::mpsc::channel(ACCESS_QUEUE);
        let handle = tokio::spawn(async move {
            let mut pending: std::collections::HashMap<BlobHash, i64> =
                std::collections::HashMap::new();
            let mut ticker = tokio::time::interval(flush_every);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    msg = rx.recv() => match msg {
                        Some((hash, now)) => {
                            pending.insert(hash, now);
                            if pending.len() >= ACCESS_BATCH {
                                flush_access(&db, &mut pending).await;
                            }
                        }
                        None => {
                            flush_access(&db, &mut pending).await;
                            break;
                        }
                    },
                    _ = ticker.tick() => flush_access(&db, &mut pending).await,
                }
            }
        });
        AccessFlusher {
            tracker: AccessTracker { tx },
            handle,
        }
    }

    /// Record one successful read. Never blocks and never fails the read.
    pub fn record(&self, hash: BlobHash, now: i64) {
        let _ = self.tx.try_send((hash, now));
    }
}

async fn flush_access(db: &Db, pending: &mut std::collections::HashMap<BlobHash, i64>) {
    if pending.is_empty() {
        return;
    }
    let batch = std::mem::take(pending);
    db.write(move |c| {
        for (hash, now) in &batch {
            // touch_blob re-checks the throttle and skips missing/expired rows.
            let _ = touch_blob(c, hash, *now);
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::blobs::test_util::*;
    use crate::store::blobs::{init_dirs, install_staged};

    #[tokio::test]
    async fn read_records_access_without_extending_expiry() {
        let dir = temp_dir("blob-touch");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        let hash = [0x41u8; 32];
        install_staged(&db, &cfg, staged_file(&dir, hash, b"abcd", "touch"), 0.0)
            .await
            .unwrap();

        let now = crate::store::reaper::now();
        let fixed_expiry = now + 10_000;
        db.write(move |c| {
            c.execute(
                "UPDATE blobs SET stored_at = ?1, expires_at = ?2, last_access_at = 0
                 WHERE hash = ?3",
                rusqlite::params![now, fixed_expiry, &hash[..]],
            )
            .unwrap();
        })
        .await;

        let first = db
            .write(move |c| touch_blob(c, &BlobHash::new(hash), now))
            .await
            .unwrap();
        assert!(first, "a successful read was not recorded");

        let (expires, touched, hits) = db
            .read(move |c| {
                c.query_row(
                    "SELECT expires_at, last_access_at, access_count FROM blobs WHERE hash = ?1",
                    [&hash[..]],
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, i64>(2)?,
                        ))
                    },
                )
                .unwrap()
            })
            .await;
        assert_eq!(expires, fixed_expiry, "a read extended the blob deadline");
        assert_eq!(touched, now);
        assert_eq!(hits, 1);

        let throttled = db
            .write(move |c| touch_blob(c, &BlobHash::new(hash), now + 10))
            .await
            .unwrap();
        assert!(!throttled, "access tracking was not throttled");

        let later = now + crate::db::BLOB_REFRESH_SECONDS + 1;
        let renewed = db
            .write(move |c| touch_blob(c, &BlobHash::new(hash), later))
            .await
            .unwrap();
        assert!(renewed, "access tracking stayed throttled past the window");

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn access_tracker_flushes_touches_off_the_request_path() {
        let dir = temp_dir("blob-access-tracker");
        let db = Db::open(&dir);
        let hash = [0x5Au8; 32];
        db.write(move |c| {
            c.execute(
                "INSERT INTO blobs(hash,size,stored_at,expires_at)
                 VALUES (?1,1,0,9999999999)",
                [&hash[..]],
            )
            .unwrap();
        })
        .await;

        let flusher = AccessTracker::spawn_with(db.clone(), Duration::from_millis(25));
        let tracker = flusher.tracker;
        tracker.record(BlobHash::new(hash), 12_000);

        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        loop {
            let touched: i64 = db
                .read(move |c| {
                    c.query_row(
                        "SELECT last_access_at FROM blobs WHERE hash = ?1",
                        [&hash[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                })
                .await;
            if touched == 12_000 {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "queued touch was never flushed"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
