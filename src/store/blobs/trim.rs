use super::install::{UnlinkQueue, delete_blob_with};
use crate::types::BlobHash;

/// Live blobs with no live event reference, as `(count, bytes)`. Expired rows
/// are included until the reaper removes them.
pub fn unclaimed_stats(c: &rusqlite::Connection) -> rusqlite::Result<(i64, i64)> {
    c.query_row(
        "SELECT COUNT(*), COALESCE(SUM(b.size), 0)
           FROM blobs b
          WHERE NOT EXISTS (
                SELECT 1 FROM blob_refs r
                  JOIN events e ON e.id = r.event_id
                 WHERE r.hash = b.hash
            )",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
}

/// Unclaimed rows removed to satisfy the unclaimed caps.
#[derive(Debug, Default, Clone, Copy)]
pub struct UnclaimedEviction {
    pub blobs: u64,
    pub bytes: u64,
}

/// Evict the coldest unclaimed blobs until one more `incoming`-byte blob fits
/// both the byte cap and the blob-count cap (the reaper sweep passes
/// `incoming = 0` and enforces the caps as-is). Coldness is the effective
/// last touch, `MAX(stored_at, last_access_at)`: a never-read blob ranks by
/// upload time, a recently read one is protected even if uploaded earlier;
/// equal ages prefer the lower `access_count` (least-read evicted first).
/// `None` means the incoming blob cannot fit the byte cap even after
/// clearing every unclaimed row. File removals are queued.
pub fn trim_unclaimed(
    c: &rusqlite::Connection,
    cfg: &crate::config::Config,
    incoming: u64,
    unlinks: &mut UnlinkQueue,
) -> rusqlite::Result<Option<UnclaimedEviction>> {
    let (count, bytes) = unclaimed_stats(c)?;
    let mut bytes = bytes.max(0) as u64;
    let mut count = count.max(0) as u64;
    let mut out = UnclaimedEviction::default();

    if incoming > cfg.unclaimed_limit_bytes {
        return Ok(None);
    }
    // One upload occupies one row; the sweep passes incoming = 0. Sound
    // because every real upload is at least 1 byte: the PUT door refuses
    // empty bodies (blobs_api::stage_body) and sync refuses empty peer
    // transfers (blob::download_blob).
    let incoming_rows = u64::from(incoming > 0);
    let fits = |bytes: u64, count: u64| {
        bytes.saturating_add(incoming) <= cfg.unclaimed_limit_bytes
            && count + incoming_rows <= cfg.max_unclaimed_blobs
    };
    if fits(bytes, count) {
        return Ok(Some(out));
    }

    let mut hashes: Vec<BlobHash> = Vec::new();
    {
        let mut stmt = c.prepare(
            "SELECT b.hash FROM blobs b
              WHERE NOT EXISTS (
                    SELECT 1 FROM blob_refs r
                      JOIN events e ON e.id = r.event_id
                     WHERE r.hash = b.hash
                )
              ORDER BY MAX(b.stored_at, b.last_access_at) ASC,
                       b.access_count ASC,
                       b.stored_at ASC,
                       b.hash ASC",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(row) = rows.next()? {
            let raw: Vec<u8> = row.get(0)?;
            if let Some(hash) = BlobHash::from_slice(&raw) {
                hashes.push(hash);
            }
        }
    }

    for hash in hashes {
        if fits(bytes, count) {
            break;
        }
        let freed = delete_blob_with(c, &hash, &cfg.data_dir, unlinks)?;
        if freed <= 0 {
            continue;
        }
        bytes = bytes.saturating_sub(freed as u64);
        count = count.saturating_sub(1);
        out.blobs += 1;
        out.bytes = out.bytes.saturating_add(freed as u64);
    }

    if fits(bytes, count) {
        Ok(Some(out))
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Db;
    use crate::store::blobs::test_util::*;
    use crate::store::blobs::{Install, blob_path, init_dirs, install_staged};

    /// The unclaimed blob-count cap evicts the oldest orphan regardless of
    /// bytes: many small blobs cannot crowd out the staging plane.
    #[tokio::test]
    async fn unclaimed_count_cap_evicts_oldest() {
        let dir = temp_dir("blob-unclaimed-count-cap");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let mut cfg = test_cfg(&dir);
        // Byte cap out of the way; the count cap binds instead.
        cfg.unclaimed_limit_bytes = u64::MAX;
        cfg.max_unclaimed_blobs = 3;

        let a = [0x41u8; 32];
        let b = [0x42u8; 32];
        let c = [0x43u8; 32];
        let d = [0x44u8; 32];
        for (hash, body, tag) in [(a, b"aaaa", "a"), (b, b"bbbb", "b"), (c, b"cccc", "c")] {
            let out = install_staged(&db, &cfg, staged_file(&dir, hash, body, tag), 0.0)
                .await
                .unwrap();
            assert_eq!(out, Install::Fresh);
        }
        db.write(move |conn| -> rusqlite::Result<()> {
            conn.execute("UPDATE blobs SET stored_at = 10 WHERE hash = ?1", [&a[..]])?;
            conn.execute("UPDATE blobs SET stored_at = 20 WHERE hash = ?1", [&b[..]])?;
            conn.execute("UPDATE blobs SET stored_at = 30 WHERE hash = ?1", [&c[..]])?;
            Ok(())
        })
        .await
        .unwrap();

        // Three unclaimed blobs at the count cap: the fourth evicts `a`.
        let out = install_staged(&db, &cfg, staged_file(&dir, d, b"dddd", "d"), 0.0)
            .await
            .unwrap();
        assert_eq!(out, Install::Fresh);

        let (a_row, b_row, c_row, d_row) = db
            .read(move |conn| {
                let exists = |h: &[u8; 32]| -> i64 {
                    conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                        [&h[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                };
                (exists(&a), exists(&b), exists(&c), exists(&d))
            })
            .await;
        assert_eq!(a_row, 0, "the oldest unclaimed blob was not evicted");
        assert_eq!(b_row, 1, "a newer unclaimed blob was evicted");
        assert_eq!(c_row, 1);
        assert_eq!(d_row, 1, "the incoming blob was not installed");
        assert!(!blob_path(&dir, &BlobHash::new(a)).exists());

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    /// Among equally cold unclaimed blobs, eviction prefers the least-read
    /// one: `access_count` breaks ties, so a repeatedly pulled blob survives
    /// a single-touch neighbour uploaded later.
    #[tokio::test]
    async fn unclaimed_trim_spares_frequently_read_blobs() {
        let dir = temp_dir("blob-unclaimed-frequency");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let mut cfg = test_cfg(&dir);
        // Wrapped blobs are 64 bytes each; the cap holds exactly two.
        cfg.unclaimed_limit_bytes = 128;

        let hot = [0x61u8; 32];
        let stale = [0x62u8; 32];
        for (hash, body, tag) in [(hot, b"hhhh", "hot"), (stale, b"ssss", "stale")] {
            let out = install_staged(&db, &cfg, staged_file(&dir, hash, body, tag), 0.0)
                .await
                .unwrap();
            assert_eq!(out, Install::Fresh);
        }
        db.write(move |conn| -> rusqlite::Result<()> {
            // Equal touch (100) for both; `hot` was read seven times,
            // `stale` never.
            conn.execute(
                "UPDATE blobs SET stored_at = 10, last_access_at = 100, access_count = 7
                 WHERE hash = ?1",
                [&hot[..]],
            )?;
            conn.execute(
                "UPDATE blobs SET stored_at = 20, last_access_at = 100 WHERE hash = ?1",
                [&stale[..]],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        // 2x64 unclaimed bytes at the 128 cap + 64 incoming exceeds it.
        // Both victims tie on touch; `access_count` decides: `stale` (0)
        // goes, not `hot` (7) - which the upload-time ranking would have
        // evicted, being the older upload.
        let fresh = [0x44u8; 32];
        let out = install_staged(&db, &cfg, staged_file(&dir, fresh, b"ffff", "f"), 0.0)
            .await
            .unwrap();
        assert_eq!(out, Install::Fresh);

        let (hot_row, stale_row, fresh_row) = db
            .read(move |conn| {
                let exists = |h: &[u8; 32]| -> i64 {
                    conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                        [&h[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                };
                (exists(&hot), exists(&stale), exists(&fresh))
            })
            .await;
        assert_eq!(stale_row, 0, "the least-read blob was not evicted first");
        assert_eq!(hot_row, 1, "cap eviction killed a frequently read blob");
        assert_eq!(fresh_row, 1, "the incoming blob was not installed");
        assert!(!blob_path(&dir, &BlobHash::new(stale)).exists());
        assert!(blob_path(&dir, &BlobHash::new(hot)).exists());

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    /// Cap eviction ranks unclaimed blobs by effective last touch: a blob
    /// that was read recently survives an older, never-read upload, so sync
    /// bursts and active reads are not thrashed by stale orphans.
    #[tokio::test]
    async fn unclaimed_trim_spares_recently_read_blobs() {
        let dir = temp_dir("blob-unclaimed-lru");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let mut cfg = test_cfg(&dir);
        // Wrapped blobs are 64 bytes each; the cap holds exactly two.
        cfg.unclaimed_limit_bytes = 128;

        let hot = [0x51u8; 32];
        let stale = [0x52u8; 32];
        for (hash, body, tag) in [(hot, b"hhhh", "hot"), (stale, b"ssss", "stale")] {
            let out = install_staged(&db, &cfg, staged_file(&dir, hash, body, tag), 0.0)
                .await
                .unwrap();
            assert_eq!(out, Install::Fresh);
        }
        db.write(move |conn| -> rusqlite::Result<()> {
            // `hot` is the older upload but was read recently; `stale` is
            // newer on disk and has never been read.
            conn.execute(
                "UPDATE blobs SET stored_at = 10, last_access_at = 100 WHERE hash = ?1",
                [&hot[..]],
            )?;
            conn.execute(
                "UPDATE blobs SET stored_at = 20 WHERE hash = ?1",
                [&stale[..]],
            )?;
            Ok(())
        })
        .await
        .unwrap();

        // 2x64 unclaimed bytes at the 128 cap + 64 incoming exceeds it.
        // The coldest orphan is `stale` (touched at 20), not `hot` (100):
        // the oldest-by-upload victim would have been `hot`.
        let fresh = [0x44u8; 32];
        let out = install_staged(&db, &cfg, staged_file(&dir, fresh, b"ffff", "f"), 0.0)
            .await
            .unwrap();
        assert_eq!(out, Install::Fresh);

        let (hot_row, stale_row, fresh_row) = db
            .read(move |conn| {
                let exists = |h: &[u8; 32]| -> i64 {
                    conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                        [&h[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                };
                (exists(&hot), exists(&stale), exists(&fresh))
            })
            .await;
        assert_eq!(stale_row, 0, "the coldest unclaimed blob was not evicted");
        assert_eq!(hot_row, 1, "cap eviction killed a recently read blob");
        assert_eq!(fresh_row, 1, "the incoming blob was not installed");
        assert!(!blob_path(&dir, &BlobHash::new(stale)).exists());
        assert!(blob_path(&dir, &BlobHash::new(hot)).exists());

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    /// The unclaimed byte cap evicts the oldest orphan first and never touches
    /// claimed blobs, which are charged to the combined budget instead.
    #[tokio::test]
    async fn unclaimed_byte_cap_evicts_oldest_and_spares_claimed() {
        let dir = temp_dir("blob-unclaimed-byte-cap");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let mut cfg = test_cfg(&dir);
        // Wrapped blobs are 64 bytes each; the cap fits exactly two, so the
        // third incoming one must evict the oldest orphan.
        cfg.unclaimed_limit_bytes = 128;

        let claimed = [0x01u8; 32];
        seed_claimed_blob(&db, claimed, [0x10u8; 32], 4, 1).await;
        std::fs::write(blob_path(&dir, &BlobHash::new(claimed)), b"dddd").unwrap();

        let a = [0x41u8; 32];
        let b = [0x42u8; 32];
        let c = [0x43u8; 32];
        for (hash, body, tag) in [(a, b"aaaa", "a"), (b, b"bbbb", "b")] {
            let out = install_staged(&db, &cfg, staged_file(&dir, hash, body, tag), 0.0)
                .await
                .unwrap();
            assert_eq!(out, Install::Fresh);
        }
        db.write(move |c| -> rusqlite::Result<()> {
            c.execute("UPDATE blobs SET stored_at = 10 WHERE hash = ?1", [&a[..]])?;
            c.execute("UPDATE blobs SET stored_at = 20 WHERE hash = ?1", [&b[..]])?;
            Ok(())
        })
        .await
        .unwrap();

        // 2×64 unclaimed bytes at the 128 cap + 64 incoming exceeds it: evict `a`.
        let out = install_staged(&db, &cfg, staged_file(&dir, c, b"cccc", "c"), 0.0)
            .await
            .unwrap();
        assert_eq!(out, Install::Fresh);

        let (a_row, b_row, c_row, claimed_row) = db
            .read(move |conn| {
                let exists = |h: &[u8; 32]| -> i64 {
                    conn.query_row(
                        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                        [&h[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                };
                (exists(&a), exists(&b), exists(&c), exists(&claimed))
            })
            .await;
        assert_eq!(a_row, 0, "the oldest unclaimed blob was not evicted");
        assert_eq!(b_row, 1, "a newer unclaimed blob was evicted");
        assert_eq!(c_row, 1);
        assert_eq!(claimed_row, 1, "cap eviction touched a claimed blob");
        assert!(!blob_path(&dir, &BlobHash::new(a)).exists());
        assert!(blob_path(&dir, &BlobHash::new(b)).exists());
        assert!(blob_path(&dir, &BlobHash::new(c)).exists());
        assert!(blob_path(&dir, &BlobHash::new(claimed)).exists());

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    /// A blob larger than the whole unclaimed byte cap is refused instead of
    /// evicting every orphan for bytes that still would not fit.
    #[tokio::test]
    async fn oversized_unclaimed_upload_is_refused_without_evicting() {
        let dir = temp_dir("blob-unclaimed-oversized");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let mut cfg = test_cfg(&dir);
        cfg.unclaimed_limit_bytes = 100;

        let kept = [0x61u8; 32];
        let out = install_staged(&db, &cfg, staged_file(&dir, kept, b"aaaa", "kept"), 0.0)
            .await
            .unwrap();
        assert_eq!(out, Install::Fresh);

        cfg.unclaimed_limit_bytes = 3;
        let big = [0x62u8; 32];
        let staged = staged_file(&dir, big, b"bbbb", "big");
        let staged_path = staged.path.clone();
        let out = install_staged(&db, &cfg, staged, 0.0).await.unwrap();
        assert_eq!(out, Install::Refused);
        assert!(!staged_path.exists(), "refused upload left its temp file");

        let (kept_row, big_row) = db
            .read(move |c| {
                let exists = |h: &[u8; 32]| -> i64 {
                    c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                        [&h[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                };
                (exists(&kept), exists(&big))
            })
            .await;
        assert_eq!(kept_row, 1, "a refused upload evicted existing blobs");
        assert_eq!(big_row, 0);
        assert!(blob_path(&dir, &BlobHash::new(kept)).exists());

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
