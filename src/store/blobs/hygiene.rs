use std::path::{Path, PathBuf};
use std::time::Duration;

use super::install::delete_blob;
use super::paths::{blob_path, tmp_dir};
use crate::db::Db;
use crate::types::BlobHash;

/// Stale temp files older than this are removed by the reaper.
pub const TMP_FILE_TTL: Duration = Duration::from_secs(24 * 3600);

/// Remove stale temp files left behind by cancelled uploads or crashes.
/// Boot hygiene clears the directory unconditionally; this periodic pass
/// only touches files older than `max_age` so active slow uploads survive.
pub fn cleanup_tmp(data_dir: &Path, max_age: Duration) -> usize {
    let now = std::time::SystemTime::now();
    let Ok(entries) = std::fs::read_dir(tmp_dir(data_dir)) else {
        return 0;
    };
    let mut removed = 0;
    for entry in entries.flatten() {
        let Ok(meta) = entry.metadata() else { continue };
        if !meta.is_file() {
            continue;
        }
        let Ok(modified) = meta.modified() else {
            continue;
        };
        if now.duration_since(modified).unwrap_or_default() > max_age
            && std::fs::remove_file(entry.path()).is_ok()
        {
            removed += 1;
        }
    }
    removed
}

/// Full data-dir open + boot hygiene: remove leftover temp files, remove
/// files with no row (crash leftovers, collected at boot only — no dir
/// scans in steady state, the DB stays the source of truth).
pub async fn boot_hygiene(db: &Db, data_dir: PathBuf) -> rusqlite::Result<()> {
    db.write(move |c| {
        // stale temp files
        if let Ok(entries) = std::fs::read_dir(tmp_dir(&data_dir)) {
            for e in entries.flatten() {
                let _ = std::fs::remove_file(e.path()); // between boots, nothing temp is live
            }
        }
        // files on disk with no row
        if let Ok(buckets) = std::fs::read_dir(data_dir.join("blobs")) {
            for bucket in buckets.flatten() {
                let Ok(files) = std::fs::read_dir(bucket.path()) else {
                    continue;
                };
                for f in files.flatten() {
                    let hash_hex = f.file_name().to_string_lossy().to_string();
                    let Ok(id) = BlobHash::from_hex_lenient(&hash_hex) else {
                        continue;
                    };
                    let exists: i64 = c
                        .query_row(
                            "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
                            [id],
                            |r| r.get(0),
                        )
                        .unwrap_or(1); // on query error, keep (fail open)
                    if exists == 0 {
                        let _ = std::fs::remove_file(f.path());
                    }
                }
            }
        }
        // rows whose file went missing (crash between rename & delete): drop
        // them here so reads never 500 afterwards
        let mut orphans: Vec<BlobHash> = Vec::new();
        {
            let mut stmt = c.prepare("SELECT hash FROM blobs")?;
            let mut rows = stmt.query([])?;
            while let Some(r) = rows.next()? {
                let h: Vec<u8> = r.get(0)?;
                // A malformed-length row has no valid blob file by
                // definition; count it as orphaned rather than slicing
                // or encoding unchecked DB bytes into a path.
                let exists = BlobHash::from_slice(&h)
                    .map(|hash| blob_path(&data_dir, &hash).exists())
                    .unwrap_or(false);
                if !exists && let Some(hash) = BlobHash::from_slice(&h) {
                    orphans.push(hash);
                }
            }
        }
        for h in orphans {
            delete_blob(c, &h, &data_dir)?;
        }
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::blobs::init_dirs;
    use crate::store::blobs::test_util::temp_dir;

    #[test]
    fn cleanup_tmp_removes_only_stale_files() {
        let dir = temp_dir("blob-tmp-cleanup");
        init_dirs(&dir).unwrap();
        let old = tmp_dir(&dir).join("old");
        std::fs::write(&old, b"x").unwrap();
        let old_time = std::time::SystemTime::now() - Duration::from_secs(2 * 3600);
        std::fs::File::options()
            .write(true)
            .open(&old)
            .unwrap()
            .set_times(std::fs::FileTimes::new().set_modified(old_time))
            .unwrap();

        let fresh = tmp_dir(&dir).join("fresh");
        std::fs::write(&fresh, b"x").unwrap();

        assert_eq!(cleanup_tmp(&dir, Duration::from_secs(3600)), 1);
        assert!(!old.exists());
        assert!(fresh.exists());
        assert_eq!(cleanup_tmp(&dir, Duration::from_secs(3600)), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
