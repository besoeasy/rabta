use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reqwest::Client;
use rusqlite::{Connection, params};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;

use crate::types::BlobHash;

/// Abort if a chunk stalls for more than 30 seconds
pub const BLOB_STALL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub struct BlobQueueItem {
    pub hash: BlobHash,
}

/// Enqueue missing blob hashes when an event referencing them is accepted.
/// Returns the list of hashes that were actually missing and newly enqueued.
pub fn enqueue_missing_blobs(
    c: &Connection,
    hashes: &[BlobHash],
    now: i64,
) -> rusqlite::Result<Vec<BlobHash>> {
    let mut missing = Vec::new();
    for hash in hashes {
        // Check if already in blobs table
        let exists: bool = c.query_row(
            "SELECT EXISTS(SELECT 1 FROM blobs WHERE hash = ?1)",
            params![hash],
            |r| r.get(0),
        )?;
        if exists {
            continue;
        }

        let inserted = c.execute(
            "INSERT OR IGNORE INTO sync_blob_queue (hash, state, first_seen_at)
             VALUES (?1, 'pending', ?2)",
            params![hash, now],
        )?;
        if inserted > 0 {
            missing.push(*hash);
        }
    }
    Ok(missing)
}

/// Fetch next pending blobs for download.
pub fn next_pending_blobs(
    c: &Connection,
    limit: usize,
    now: i64,
) -> rusqlite::Result<Vec<BlobQueueItem>> {
    let mut stmt = c.prepare(
        "SELECT hash FROM sync_blob_queue
         WHERE state = 'pending' AND next_attempt_at <= ?1
         ORDER BY attempts ASC, first_seen_at ASC
         LIMIT ?2",
    )?;

    let rows = stmt.query_map(params![now, limit as i64], |r| {
        let raw: Vec<u8> = r.get(0)?;
        // Malformed queue rows have always folded to the zero hash here.
        let hash = BlobHash::from_slice(&raw).unwrap_or_else(|| BlobHash::new([0u8; 32]));
        Ok(BlobQueueItem { hash })
    })?;

    let mut items = Vec::new();
    for row in rows {
        items.push(row?);
    }
    Ok(items)
}

/// Claim one pending queue row for download. Returns false when another
/// worker won the race, so callers never download the same blob twice.
pub fn mark_blob_downloading(c: &Connection, hash: &BlobHash) -> rusqlite::Result<bool> {
    let claimed = c.execute(
        "UPDATE sync_blob_queue SET state = 'downloading'
         WHERE hash = ?1 AND state = 'pending'",
        params![hash],
    )?;
    Ok(claimed > 0)
}

pub fn mark_blob_completed(c: &Connection, hash: &BlobHash) -> rusqlite::Result<()> {
    c.execute("DELETE FROM sync_blob_queue WHERE hash = ?1", params![hash])?;
    Ok(())
}

pub fn mark_blob_failed(c: &Connection, hash: &BlobHash, now: i64) -> rusqlite::Result<()> {
    c.execute(
        "UPDATE sync_blob_queue
         SET state = 'pending', attempts = attempts + 1,
             next_attempt_at = ?2 + MIN(3600, 30 * (1 << MIN(attempts, 6)))
         WHERE hash = ?1",
        params![hash, now],
    )?;
    Ok(())
}

/// Requeue blobs left in 'downloading' by a process exit. Only 'pending'
/// rows are ever selected for download, so without this reset a blob
/// interrupted mid-transfer would wedge the queue forever. Attempts are
/// preserved (an exit is not the peer's failure); the existing backoff
/// schedule still applies. Returns rows reset. Call once at boot.
pub fn reset_interrupted_downloads(c: &Connection, now: i64) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE sync_blob_queue
         SET state = 'pending',
             next_attempt_at = ?1 + MIN(3600, 30 * (1 << MIN(attempts, 6)))
         WHERE state = 'downloading'",
        params![now],
    )
}

/// Per-process counter that keeps concurrent downloads of the same blob on
/// distinct temp files. Two peer workers may race to download one hash; a
/// shared path would let one truncate or delete the other's bytes.
static DOWNLOAD_SEQ: AtomicU64 = AtomicU64::new(0);

fn download_tmp_path(data_dir: &Path, hash: &BlobHash) -> PathBuf {
    let seq = DOWNLOAD_SEQ.fetch_add(1, Ordering::Relaxed);
    data_dir.join("tmp").join(format!(
        "sync-blob-{}-{}-{seq}.tmp",
        hash.to_hex(),
        std::process::id()
    ))
}

/// Upload a locally stored blob to a remote peer.
pub async fn upload_blob(
    client: &Client,
    peer_url: &str,
    hash: &BlobHash,
    data_dir: &Path,
) -> Result<(), String> {
    let path = crate::store::blobs::blob_path(data_dir, hash);
    if !path.exists() {
        return Err("blob not found locally".into());
    }
    let file = tokio::fs::File::open(&path)
        .await
        .map_err(|e| e.to_string())?;
    let stream = tokio_util::io::ReaderStream::new(file);
    let body = reqwest::Body::wrap_stream(stream);
    let url = format!("{}/api/v1/blobs", peer_url.trim_end_matches('/'));
    let resp = client
        .put(&url)
        .body(body)
        .send()
        .await
        .map_err(|e| e.to_string())?;
    if resp.status().is_success() {
        Ok(())
    } else {
        Err(format!("upload returned HTTP {}", resp.status()))
    }
}

/// Download a blob from a remote peer with strict chunk stall detection and
/// size bounds (at least 1 byte, at most `max_single_blob`). Designed for
/// low-bandwidth connections (10 KB/s to 100 KB/s); enforces a 30-second
/// chunk stall timeout.
pub async fn download_blob(
    client: &Client,
    peer_url: &str,
    hash: &BlobHash,
    data_dir: &Path,
    max_single_blob: u64,
) -> Result<PathBuf, String> {
    let hash_hex = hash.to_hex();
    let url = format!(
        "{}/api/v1/blobs/{}",
        peer_url.trim_end_matches('/'),
        hash_hex
    );
    let tmp_dir = data_dir.join("tmp");
    tokio::fs::create_dir_all(&tmp_dir)
        .await
        .map_err(|e| e.to_string())?;
    let tmp_file_path = download_tmp_path(data_dir, hash);

    let mut resp = client
        .get(&url)
        .send()
        .await
        .map_err(|e| format!("request error: {e}"))?;

    if !resp.status().is_success() {
        return Err(format!("peer returned HTTP {}", resp.status()));
    }

    let mut file = tokio::fs::File::create(&tmp_file_path)
        .await
        .map_err(|e| format!("cannot create temp file: {e}"))?;

    let mut hasher = Sha256::new();
    let mut total_bytes: u64 = 0;

    loop {
        // Enforce 30-second stall timeout between chunks
        let next_chunk = match tokio::time::timeout(BLOB_STALL_TIMEOUT, resp.chunk()).await {
            Ok(Ok(Some(chunk))) => chunk,
            Ok(Ok(None)) => break, // Stream completed
            Ok(Err(e)) => {
                let _ = tokio::fs::remove_file(&tmp_file_path).await;
                return Err(format!("stream read error: {e}"));
            }
            Err(_) => {
                let _ = tokio::fs::remove_file(&tmp_file_path).await;
                return Err("blob transfer stalled for >30s; aborted".to_string());
            }
        };

        total_bytes = total_bytes.saturating_add(next_chunk.len() as u64);
        if total_bytes > max_single_blob {
            let _ = tokio::fs::remove_file(&tmp_file_path).await;
            return Err(format!(
                "blob exceeded maximum allowed size of {max_single_blob} bytes"
            ));
        }

        file.write_all(&next_chunk)
            .await
            .map_err(|e| format!("write error: {e}"))?;
        hasher.update(&next_chunk);
    }

    file.flush().await.map_err(|e| e.to_string())?;

    // The empty input hashes to a well-known digest, so a zero-byte transfer
    // can satisfy the hash check when the requested hash is the empty one.
    // Refuse it before the digest compare: a 0-byte blob would be a
    // meaningless row and would break the unclaimed trim invariant that
    // every real upload occupies one row.
    if total_bytes == 0 {
        let _ = tokio::fs::remove_file(&tmp_file_path).await;
        return Err("peer served an empty blob".to_string());
    }

    let digest = BlobHash::new(hasher.finalize().into());
    let actual_hex = digest.to_hex();
    if digest != *hash {
        let _ = tokio::fs::remove_file(&tmp_file_path).await;
        return Err(format!(
            "sha256 mismatch: expected {hash_hex}, got {actual_hex}"
        ));
    }

    Ok(tmp_file_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rabta-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn interrupted_downloads_are_requeued_at_boot() {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch(crate::db::SCHEMA).unwrap();
        for (hash_byte, state) in [(1u8, "downloading"), (2u8, "pending"), (3u8, "downloading")] {
            c.execute(
                "INSERT INTO sync_blob_queue (hash, state, attempts, next_attempt_at, first_seen_at)
                 VALUES (?1, ?2, 2, 0, 100)",
                rusqlite::params![&[hash_byte; 32][..], state],
            )
            .unwrap();
        }

        let reset = reset_interrupted_downloads(&c, 1_000).unwrap();
        assert_eq!(reset, 2);

        let (state, next_attempt_at): (String, i64) = c
            .query_row(
                "SELECT state, next_attempt_at FROM sync_blob_queue WHERE hash = ?1",
                [&[1u8; 32][..]],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(state, "pending");
        // Backoff for attempts=2: 30 * 2^2 = 120s after the reset time.
        assert_eq!(next_attempt_at, 1_000 + 120);

        // Pending rows are untouched.
        let untouched: i64 = c
            .query_row(
                "SELECT next_attempt_at FROM sync_blob_queue WHERE hash = ?1",
                [&[2u8; 32][..]],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(untouched, 0);

        // Idempotent: a second boot reset finds nothing.
        assert_eq!(reset_interrupted_downloads(&c, 2_000).unwrap(), 0);
    }

    #[test]
    fn download_temp_paths_are_unique_per_attempt() {
        let dir = temp_dir("sync-blob-paths");
        let hash = BlobHash::new([9u8; 32]);
        let a = download_tmp_path(&dir, &hash);
        let b = download_tmp_path(&dir, &hash);
        assert_ne!(a, b, "two attempts shared a temp path");
        assert_eq!(a.parent(), Some(dir.join("tmp").as_path()));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mark_downloading_claims_a_pending_row_once() {
        let c = Connection::open_in_memory().unwrap();
        c.execute_batch(crate::db::SCHEMA).unwrap();
        c.execute(
            "INSERT INTO sync_blob_queue (hash, state, attempts, next_attempt_at, first_seen_at)
             VALUES (?1, 'pending', 0, 0, 100)",
            params![&[1u8; 32][..]],
        )
        .unwrap();
        let hash = BlobHash::new([1u8; 32]);
        assert!(mark_blob_downloading(&c, &hash).unwrap());
        assert!(!mark_blob_downloading(&c, &hash).unwrap());
    }

    /// A peer serving zero bytes is refused before the digest compare: the
    /// empty input hashes to a well-known digest, so only the explicit size
    /// bound stops a 0-byte blob from installing.
    #[tokio::test]
    async fn empty_peer_transfer_is_refused() {
        let app = axum::Router::new().route(
            "/api/v1/blobs/{hash}",
            axum::routing::get(|| async { String::new() }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = temp_dir("sync-empty-blob");
        let client = Client::new();
        let err = download_blob(
            &client,
            &format!("http://{addr}"),
            &BlobHash::new([7u8; 32]),
            &dir,
            1_000_000,
        )
        .await
        .unwrap_err();
        assert!(err.contains("empty"), "unexpected error: {err}");

        // The refused transfer left no temp file behind.
        let leftovers = std::fs::read_dir(dir.join("tmp")).unwrap().count();
        assert_eq!(leftovers, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
