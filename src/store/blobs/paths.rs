use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::types::BlobHash;

/// Blob file layout: `/data/blobs/ab/<64-hex>` — one file per blob,
/// 2-hex bucket dirs, bytes verified once at store time. Taking the raw
/// 32-byte hash (never a caller-supplied string) makes path traversal
/// unrepresentable: the hex encoding is derived here, and its first two
/// chars are always an ASCII bucket name.
pub fn blob_path(data_dir: &Path, hash: &BlobHash) -> PathBuf {
    let hash_hex = hash.to_hex();
    data_dir.join("blobs").join(&hash_hex[..2]).join(hash_hex)
}

pub fn tmp_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("tmp")
}

/// Ensure the on-disk layout exists (called once at boot).
pub fn init_dirs(data_dir: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(tmp_dir(data_dir))?;
    std::fs::create_dir_all(data_dir.join("blobs"))?;
    for i in 0..256u32 {
        std::fs::create_dir_all(data_dir.join("blobs").join(format!("{i:02x}")))?;
    }
    Ok(())
}

/// A process-wide counter makes temp names unique even when two uploads start
/// in the same clock tick. `create_new` also refuses to truncate a stale file
/// left behind by a crashed process.
static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

pub(super) fn create_temp_file(data_dir: &Path) -> std::io::Result<(PathBuf, std::fs::File)> {
    loop {
        let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
        let path = tmp_dir(data_dir).join(format!("p{}-{seq}", std::process::id()));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
        {
            Ok(file) => return Ok((path, file)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::BlobHash;

    #[test]
    fn blob_path_layout_buckets_by_first_byte() {
        let dir = Path::new("/data");
        let hash = [0xabu8; 32];
        assert_eq!(
            blob_path(dir, &BlobHash::new(hash)),
            dir.join("blobs").join("ab").join("ab".repeat(32))
        );
        let zero = [0u8; 32];
        assert_eq!(
            blob_path(dir, &BlobHash::new(zero)),
            dir.join("blobs").join("00").join("00".repeat(32))
        );
    }
}
