use std::path::Path;

use super::install::{UnlinkQueue, delete_blob_with};
use crate::types::BlobHash;

/// Blob expiry pass — deletes every live blob whose derived deadline has
/// passed. The deadline already accounts for event claims; this pass only
/// reads `expires_at`.
/// Called after the event sweep and after every eviction pass.
pub fn blob_pass(
    c: &rusqlite::Connection,
    now: i64,
    data_dir: &Path,
) -> rusqlite::Result<BlobPassReport> {
    let mut unlinks = UnlinkQueue::new();
    let report = blob_pass_with(c, now, data_dir, &mut unlinks)?;
    unlinks.flush();
    Ok(report)
}

/// Transaction-safe variant: file removals are queued for after commit.
pub fn blob_pass_with(
    c: &rusqlite::Connection,
    now: i64,
    data_dir: &Path,
    unlinks: &mut UnlinkQueue,
) -> rusqlite::Result<BlobPassReport> {
    let mut report = BlobPassReport::default();

    {
        let sql = "SELECT hash, size FROM blobs WHERE expires_at <= ?1";
        let mut stmt = c.prepare(sql)?;
        let mut rows = stmt.query([now])?;
        while let Some(r) = rows.next()? {
            let hash: Vec<u8> = r.get(0)?;
            let size: i64 = r.get(1)?;
            let Some(h) = BlobHash::from_slice(&hash) else {
                continue;
            };
            report.victims.push((h, size));
        }
    }

    for (h, _size) in report.victims.iter() {
        let freed = delete_blob_with(c, h, data_dir, unlinks)?;
        report.blob_bytes += freed;
        report.blobs_removed += 1;
    }
    Ok(report)
}

/// Pressure-only reclaim for the combined budget. Only blobs claimed by a
/// live event are charged, so only they are candidates here. Unclaimed blobs
/// expire through the 6-hour sweep instead.
///
/// A blob claimed by any live event matching a `POLICY` rule is never a
/// victim, even if an unprotected event also references it.
///
/// Candidates are tiered so cold data leaves first, and inside a tier the
/// **largest blob goes first** (fewest deletions per byte freed). Tiers:
///
///   0. deadline already passed            (housekeeping, should be gone)
///   1. never read and past the grace     (uploaded, never fetched)
///   2. idle at least a day               (cold)
///   3. idle at least an hour             (cooling)
///   4. everything else                   (active; last resort)
///
/// Ties inside a tier fall back to least-recently-touched, then hash, so the
/// victim list is deterministic. Deletion stops as soon as charged usage is at
/// or below `target_bytes`.
pub fn blob_pressure_pass_with(
    c: &rusqlite::Connection,
    now: i64,
    target_bytes: i64,
    data_dir: &Path,
    unlinks: &mut UnlinkQueue,
    policy: &crate::store::policy::PolicyRules,
) -> rusqlite::Result<BlobPassReport> {
    let mut report = BlobPassReport::default();
    let mut live = crate::db::used_bytes(c);
    if live <= target_bytes {
        return Ok(report);
    }

    let mut rule_params: Vec<rusqlite::types::Value> = Vec::new();
    // Numbered holes from `?5` on: a bare `?` would collide with `?1`, which
    // first appears later in the ORDER BY.
    let pinned = match policy.rule_clause("pe", true, 5, now) {
        None => String::new(),
        Some((frag, params)) => {
            rule_params = params;
            format!(
                " AND NOT EXISTS (
                     SELECT 1 FROM blob_refs pr
                       JOIN events pe ON pe.id = pr.event_id
                      WHERE pr.hash = blobs.hash
                        AND ({frag})
                   )"
            )
        }
    };

    let mut victims: Vec<(BlobHash, i64)> = Vec::new();
    {
        let sql = format!(
            "SELECT hash, size FROM blobs
             WHERE EXISTS (
                 SELECT 1 FROM blob_refs r
                   JOIN events e ON e.id = r.event_id
                  WHERE r.hash = blobs.hash
               ){pinned}
             ORDER BY
               CASE
                 WHEN expires_at <= ?1 THEN 0
                 WHEN last_access_at = 0
                      AND ?1 - stored_at >= ?2 THEN 1
                 WHEN ?1 - MAX(stored_at, last_access_at) >= ?3 THEN 2
                 WHEN ?1 - MAX(stored_at, last_access_at) >= ?4 THEN 3
                 ELSE 4
               END ASC,
               size DESC,
               MAX(stored_at, last_access_at) ASC,
               hash ASC"
        );
        let grace = crate::db::BLOB_GRACE_SECONDS;
        let cold = crate::db::BLOB_COLD_AFTER_SECONDS;
        let active = crate::db::BLOB_ACTIVE_WINDOW_SECONDS;
        let mut binds: Vec<&dyn rusqlite::ToSql> = vec![&now, &grace, &cold, &active];
        for value in &rule_params {
            binds.push(value);
        }
        let mut stmt = c.prepare(&sql)?;
        let mut rows = stmt.query(binds.as_slice())?;
        while let Some(r) = rows.next()? {
            let hash: Vec<u8> = r.get(0)?;
            let size: i64 = r.get(1)?;
            let Some(h) = BlobHash::from_slice(&hash) else {
                continue;
            };
            victims.push((h, size));
        }
    }

    for (h, _size) in victims {
        if live <= target_bytes {
            break;
        }
        let freed = delete_blob_with(c, &h, data_dir, unlinks)?;
        report.blob_bytes += freed;
        report.blobs_removed += 1;
        live = crate::db::used_bytes(c);
    }
    Ok(report)
}

/// Re-derive one blob's deadline from its live event references.
/// Claimed blobs expire with the latest referencing event; unclaimed blobs
/// fall back to 6 hours after their first upload. Call after any change to
/// `blob_refs`.
pub fn refresh_blob_expiry(c: &rusqlite::Connection, hash: &BlobHash) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE blobs
         SET expires_at = COALESCE(
             (SELECT MAX(e.expires_at)
                FROM blob_refs r
                JOIN events e ON e.id = r.event_id
               WHERE r.hash = ?1),
             stored_at + ?2)
         WHERE hash = ?1",
        rusqlite::params![hash, crate::db::BLOB_UNCLAIMED_TTL_SECONDS],
    )?;
    Ok(())
}

/// Boot-time repair: re-derive every blob deadline from the refs table.
pub fn reconcile_blob_expiry(c: &rusqlite::Connection) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE blobs
         SET expires_at = COALESCE(
             (SELECT MAX(e.expires_at)
                FROM blob_refs r
                JOIN events e ON e.id = r.event_id
               WHERE r.hash = blobs.hash),
             blobs.stored_at + ?1)",
        [crate::db::BLOB_UNCLAIMED_TTL_SECONDS],
    )?;
    Ok(())
}

#[derive(Debug, Default)]
pub struct BlobPassReport {
    pub blobs_removed: usize,
    pub blob_bytes: i64,
    victims: Vec<(BlobHash, i64)>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Db;
    use crate::store::blobs::test_util::*;
    use crate::store::blobs::{Install, init_dirs, install_staged, wire_wrap};

    /// Never-accessed blobs outrank larger ones that are still being read.
    #[tokio::test]
    async fn unaccessed_blob_goes_before_a_larger_accessed_one() {
        let dir = temp_dir("blob-tier-unaccessed");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        let never_read = [0x11u8; 32];
        let read = [0x22u8; 32];

        let a = install_staged(
            &db,
            &cfg,
            staged_file(&dir, never_read, &[1u8; 15], "never"),
            0.0,
        )
        .await
        .unwrap();
        assert_eq!(a, Install::Fresh);
        let b = install_staged(&db, &cfg, staged_file(&dir, read, &[2u8; 30], "read"), 0.0)
            .await
            .unwrap();
        assert_eq!(b, Install::Fresh);

        // Only claimed blobs are charged, so both need a live reference.
        seed_event(&db, [0x31u8; 32], 0).await;
        seed_event(&db, [0x32u8; 32], 0).await;
        db.write(move |c| {
            c.execute(
                "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
                rusqlite::params![&never_read[..], &[0x31u8; 32][..]],
            )
            .unwrap();
            c.execute(
                "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
                rusqlite::params![&read[..], &[0x32u8; 32][..]],
            )
            .unwrap();
            crate::db::bump_counters(c, 0, 0, 45).unwrap();
        })
        .await;

        let now = crate::store::reaper::now();
        let dir2 = dir.clone();
        db.write(move |c| {
            // Both are old uploads; only `read` was fetched afterwards.
            c.execute(
                "UPDATE blobs SET stored_at = ?1 WHERE hash = ?2",
                rusqlite::params![now - 7200, &never_read[..]],
            )
            .unwrap();
            c.execute(
                "UPDATE blobs SET stored_at = ?1, last_access_at = ?1, access_count = 1
                 WHERE hash = ?2",
                rusqlite::params![now - 7200, &read[..]],
            )
            .unwrap();
            let mut unlinks = UnlinkQueue::new();
            // 45 charged bytes, target 35: exactly one blob must go.
            blob_pressure_pass_with(c, now, 35, &dir2, &mut unlinks, &Default::default()).unwrap();
            unlinks.flush();
        })
        .await;

        let (never_present, read_present) = db
            .read(move |c| {
                let exists = |h: &[u8; 32]| -> i64 {
                    c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                        [&h[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                };
                (exists(&never_read), exists(&read))
            })
            .await;
        assert_eq!(never_present, 0, "unaccessed blob survived the pass");
        assert_eq!(read_present, 1, "the accessed blob was evicted first");

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    #[tokio::test]
    async fn unclaimed_blobs_are_never_evicted_by_pressure() {
        let dir = temp_dir("blob-tier-claimed");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        let claimed = [0x51u8; 32];
        let unclaimed = [0x52u8; 32];

        for (hash, body, tag) in [
            (claimed, &[1u8; 30][..], "claimed"),
            (unclaimed, &[2u8; 15][..], "unclaimed"),
        ] {
            let out = install_staged(&db, &cfg, staged_file(&dir, hash, body, tag), 0.0)
                .await
                .unwrap();
            assert_eq!(out, Install::Fresh);
        }

        let now = crate::store::reaper::now();
        let event_id = [0x53u8; 32];
        let dir2 = dir.clone();
        db.write(move |c| {
            c.execute(
                "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
                 VALUES (?1, ?2, 'test', ?3, ?4, '{}', 2)",
                rusqlite::params![&event_id[..], &[7u8; 32][..], now, now + 86_400],
            )
            .unwrap();
            c.execute(
                "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
                rusqlite::params![&claimed[..], &event_id[..]],
            )
            .unwrap();
            crate::db::bump_counters(c, 2, 30, 30).unwrap();
            crate::store::blobs::refresh_blob_expiry(c, &BlobHash::new(claimed)).unwrap();

            let mut unlinks = UnlinkQueue::new();
            // Charged usage is 32 (event 2 + claimed blob 30). Target 0 forces
            // a victim; only the claimed blob is a candidate.
            blob_pressure_pass_with(c, now, 0, &dir2, &mut unlinks, &Default::default()).unwrap();
            unlinks.flush();
        })
        .await;

        let (claimed_present, unclaimed_present) = db
            .read(move |c| {
                let exists = |h: &[u8; 32]| -> i64 {
                    c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                        [&h[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                };
                (exists(&claimed), exists(&unclaimed))
            })
            .await;
        assert_eq!(unclaimed_present, 1, "an unclaimed blob was evicted");
        assert_eq!(claimed_present, 0, "the claimed blob survived the pass");

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    /// Inside one tier the largest blob is reclaimed first.
    #[tokio::test]
    async fn biggest_blob_goes_first_inside_a_tier() {
        let dir = temp_dir("blob-tier-biggest");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);
        let cfg = test_cfg(&dir);
        let small = [0x31u8; 32];
        let big = [0x32u8; 32];
        let medium = [0x33u8; 32];

        // Bodies stay >= 25 bytes so the wire-format padding (min payload)
        // keeps the wrapped sizes proportional: 74 / 84 / 79.
        for (hash, size) in [(small, 35usize), (big, 45), (medium, 40)] {
            let body = vec![7u8; size];
            let staged = staged_file(&dir, hash, &body, &hex::encode(hash));
            assert_eq!(
                install_staged(&db, &cfg, staged, 0.0).await.unwrap(),
                Install::Fresh
            );
        }

        // Claim all three so they are charged and eligible for pressure.
        for (i, hash) in [small, big, medium].into_iter().enumerate() {
            let id = [0x40u8 + i as u8; 32];
            seed_event(&db, id, 0).await;
            db.write(move |c: &rusqlite::Connection| {
                c.execute(
                    "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
                    rusqlite::params![&hash[..], &id[..]],
                )
            })
            .await
            .unwrap();
        }
        let charged: i64 = [35usize, 45, 40]
            .iter()
            .map(|size| wire_wrap(&vec![7u8; *size]).len() as i64)
            .sum();
        db.write(move |c: &rusqlite::Connection| crate::db::bump_counters(c, 0, 0, charged))
            .await
            .unwrap();

        let now = crate::store::reaper::now();
        let dir2 = dir.clone();
        // Target reaches by deleting exactly the biggest wrapped blob; all
        // three are equally cold, so size decides.
        let target = charged - wire_wrap(&[7u8; 45]).len() as i64;
        db.write(move |c| {
            c.execute(
                "UPDATE blobs SET stored_at = ?1",
                rusqlite::params![now - 7200],
            )
            .unwrap();
            let mut unlinks = UnlinkQueue::new();
            blob_pressure_pass_with(c, now, target, &dir2, &mut unlinks, &Default::default())
                .unwrap();
            unlinks.flush();
        })
        .await;

        let (s, b, m) = db
            .read(move |c| {
                let exists = |h: &[u8; 32]| -> i64 {
                    c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                        [&h[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                };
                (exists(&small), exists(&big), exists(&medium))
            })
            .await;
        assert_eq!(b, 0, "the largest blob was not reclaimed first");
        assert_eq!(s, 1);
        assert_eq!(m, 1);

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
    /// A blob claimed by a protected event is not a pressure victim, even
    /// when it sorts first. The unprotected blob goes instead.
    #[tokio::test]
    async fn blob_claimed_by_a_protected_event_survives_pressure() {
        let dir = temp_dir("blob-pinned-claim");
        init_dirs(&dir).unwrap();
        let db = Db::open(&dir);

        let pinned_blob = [0xa1u8; 32];
        let loose_blob = [0xa2u8; 32];
        let pinned_owner = [0x55u8; 32];

        db.write(move |c| -> rusqlite::Result<()> {
            for (hash, id, owner) in [
                (pinned_blob, [0x61u8; 32], pinned_owner),
                (loose_blob, [0x62u8; 32], [0u8; 32]),
            ] {
                c.execute(
                    "INSERT INTO events(id, owner, collection, created_at, expires_at, data, size)
                     VALUES (?1, ?2, 'c', 1, 9999999999, x'7b7d', 10)",
                    rusqlite::params![&id[..], &owner[..]],
                )?;
                c.execute(
                    "INSERT INTO blob_refs(hash, event_id) VALUES (?1, ?2)",
                    rusqlite::params![&hash[..], &id[..]],
                )?;
                c.execute(
                    "INSERT INTO blobs(hash, size, stored_at, expires_at)
                     VALUES (?1, 20, 1, 9999999999)",
                    rusqlite::params![&hash[..]],
                )?;
            }
            // 40 charged bytes; events are uncharged here because the tier
            // sweep only looks at claimed blobs.
            crate::db::bump_counters(c, 20, 0, 40)
        })
        .await
        .unwrap();

        let policy = crate::store::policy::PolicyRules::test_owner(pinned_owner);

        let now = crate::store::reaper::now();
        let dir2 = dir.clone();
        db.write(move |c| -> rusqlite::Result<()> {
            let mut unlinks = UnlinkQueue::new();
            // 60 charged bytes; target 50: deleting the loose 20-byte blob
            // reaches it, and the protected one must not be touched.
            blob_pressure_pass_with(c, now, 50, &dir2, &mut unlinks, &policy)?;
            unlinks.flush();
            Ok(())
        })
        .await
        .unwrap();

        let (pinned_present, loose_present) = db
            .read(move |c| {
                let exists = |h: &[u8; 32]| -> i64 {
                    c.query_row(
                        "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                        [&h[..]],
                        |r| r.get(0),
                    )
                    .unwrap()
                };
                (exists(&pinned_blob), exists(&loose_blob))
            })
            .await;
        assert_eq!(pinned_present, 1, "the protected claim was evicted");
        assert_eq!(loose_present, 0, "the unprotected blob survived");

        drop(db);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
