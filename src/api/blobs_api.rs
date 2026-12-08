use axum::Json;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};

use super::AppState;
use super::dto;
use super::events::run;
use super::routes;
use crate::error::{ApiError, ApiResult};
use crate::store::blobs::{self, BlobUpload, Install, Staged};
use crate::store::ingest::quota_err;

// ---------------------------------------------------------------------------
// PUT /api/v1/blobs — raw blob upload. The server derives identity from the
// bytes; there is no filename, no extension gate, and no multipart path.
// ---------------------------------------------------------------------------

#[utoipa::path(
    put,
    path = routes::BLOBS,
    tag = "blobs",
    operation_id = "uploadBlob",
    summary = "Upload a client-encrypted blob container",
    description = "Accepts only a `RABTA1` client-encrypted container (magic `RABTA1`, version 1, 16-byte salt, AEAD ciphertext of at least 25 bytes, 16-byte tag; minimum 64 bytes total). The relay validates shape and never learns a key. The hash address is SHA-256 over the wrapped bytes. Re-uploading the same bytes is deduplicated.",
    request_body(content = Vec<u8>, content_type = "application/octet-stream", description = "The wrapped `RABTA1` container bytes."),
    responses(
        (status = 201, description = "Blob stored.", body = dto::BlobUploadResponse,
            headers(("Location" = String, description = "Versioned download path for this blob."))),
        (status = 200, description = "The blob already existed; access metadata was refreshed.", body = dto::BlobUploadResponse),
        (status = 400, description = "Empty body, a failed body stream, or a body that is not a `RABTA1` client-encrypted container (`empty_body`, `bad_body`, `blob_not_encrypted`).", body = crate::error::ErrorBody),
        (status = 408, description = "The body stalled or exceeded the overall upload deadline (`timeout`).", body = crate::error::ErrorBody),
        (status = 413, description = "The blob exceeds 0.1% of `STORAGE` (`too_large`).", body = crate::error::ErrorBody),
        (status = 429, description = "No upload slot or temp-file budget is available (`busy`), or the battery is below the write floor (`battery_empty`).", body = crate::error::ErrorBody),
        (status = 500, description = "Storage failure (`internal`).", body = crate::error::ErrorBody),
        (status = 507, description = "Storage is at the watermark or below the free-space floor (`at_watermark`, `disk_full`).", body = crate::error::ErrorBody),
    ),
)]
pub async fn put(State(n): State<AppState>, req: Request<Body>) -> Response {
    run(put_inner(n, req).await)
}

async fn put_inner(n: AppState, req: Request<Body>) -> ApiResult<Response> {
    // Fail fast before receiving a large body into a read-only node.
    {
        let regen = n.cfg.battery_regen_per_sec;
        let state =
            n.db.write(move |c| {
                crate::sync::battery::refill_battery(
                    c,
                    crate::store::reaper::now(),
                    crate::sync::battery::SYNC_BATTERY_MAX,
                    regen,
                )
            })
            .await
            .map_err(|e| ApiError::internal(format!("battery refill: {e}")))?;
        if !state.local_admitted() {
            return Err(crate::store::ingest::quota_err(
                state.retry_after_to(crate::sync::battery::READONLY_FLOOR),
                "read-only",
            ));
        }
    }

    // Early rejection when Content-Length already says "too big".
    if let Some(cl) = req
        .headers()
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        && cl > n.cfg.max_single_blob
    {
        return Err(ApiError::too_large("single blob exceeds 0.1% of STORAGE"));
    }

    let staged = stage_body(&n, req.into_body()).await?;
    respond_stored(&n, staged).await
}

/// Overall staging deadline for one upload, scaled to the largest blob
/// this node accepts at a 10 KiB/s floor (plus one idle window). The
/// per-frame idle timeout alone would let a trickling client hold a
/// governor slot and its byte reservation forever; this bounds the
/// total hold while still allowing genuinely slow links to finish a
/// max-size blob.
fn upload_deadline(max_single_blob: u64) -> std::time::Duration {
    let by_size = max_single_blob / (10 * 1024) + blobs::UPLOAD_IDLE_TIMEOUT.as_secs();
    std::time::Duration::from_secs(by_size.max(60))
}

/// Stream one raw body into a verified temp file. Shared by the upload door
/// and the blob reconciler.
///
/// The file writes and SHA-256 run on the blocking pool inside [`BlobUpload`];
/// this loop only polls the body, forwards chunks over a bounded channel and
/// enforces the per-frame idle timeout plus the overall deadline.
pub(crate) async fn stage_body(n: &AppState, mut body: Body) -> ApiResult<Staged> {
    use axum::body::HttpBody;
    let mut upload = BlobUpload::start(&n.uploads, &n.cfg.data_dir, n.cfg.max_single_blob).await?;
    let deadline = tokio::time::Instant::now() + upload_deadline(n.cfg.max_single_blob);
    let mut received: u64 = 0;

    loop {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            upload.discard().await;
            return Err(ApiError::timeout());
        }
        let next = tokio::time::timeout(
            remaining.min(blobs::UPLOAD_IDLE_TIMEOUT),
            std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)),
        )
        .await;
        match next {
            Err(_) => {
                upload.discard().await;
                return Err(ApiError::timeout());
            }
            Ok(Some(Ok(frame))) => {
                if let Ok(chunk) = frame.into_data() {
                    received += chunk.len() as u64;
                    if let Err(a) = upload.push(&chunk).await {
                        upload.discard().await;
                        return Err(a.into());
                    }
                }
            }
            Ok(Some(Err(_))) => {
                upload.discard().await;
                return Err(ApiError::new(
                    StatusCode::BAD_REQUEST,
                    "bad_body",
                    "request body stream failed",
                ));
            }
            Ok(None) => break,
        }
    }

    if received == 0 {
        upload.discard().await;
        return Err(ApiError::empty_body());
    }

    upload.finish().await.map_err(ApiError::from)
}

/// Finalize the public blob door: one accept-or-refuse transaction, then
/// materialize the file. A duplicate refreshes access metadata only; the
/// response always carries the blob's current deadline.
pub async fn respond_stored(n: &AppState, staged: Staged) -> ApiResult<Response> {
    let hash = staged.hash;
    let hash_hex = hash.to_hex();
    let size = staged.size;

    let outcome = blobs::install_staged(&n.db, &n.cfg, staged, crate::sync::battery::BLOB_COST)
        .await
        .map_err(|e| ApiError::internal(format!("blob row: {e}")))?;

    if let blobs::Install::Quota { retry_after } = outcome {
        return Err(quota_err(retry_after, "ingress"));
    }
    if outcome == blobs::Install::NotEncrypted {
        return Err(ApiError::blob_not_encrypted());
    }
    if outcome == Install::Refused {
        return Err(ApiError::at_watermark());
    }

    let expires_at: i64 =
        n.db.read(move |c: &rusqlite::Connection| {
            c.query_row(
                "SELECT expires_at FROM blobs WHERE hash = ?1",
                [hash],
                |r| r.get(0),
            )
            .unwrap_or(0)
        })
        .await;

    let status = if outcome == Install::Fresh {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let body = dto::BlobUploadResponse {
        hash,
        size,
        url: routes::blob_url(&hash_hex),
        expires_at: crate::types::Timestamp::new(expires_at),
    };
    let mut resp = (status, Json(body)).into_response();
    if status == StatusCode::CREATED
        && let Ok(loc) = header::HeaderValue::from_str(&routes::blob_url(&hash_hex))
    {
        resp.headers_mut().insert(header::LOCATION, loc);
    }
    Ok(resp)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rabta-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn upload_deadline_scales_with_blob_size_and_has_a_floor() {
        // Floor for tiny blobs.
        assert_eq!(upload_deadline(1), std::time::Duration::from_secs(60));
        assert_eq!(upload_deadline(1024), std::time::Duration::from_secs(60));
        // 20 MiB at 10 KiB/s = 2048s + one 30s idle window.
        assert_eq!(
            upload_deadline(20 * 1024 * 1024),
            std::time::Duration::from_secs(2048 + 30)
        );
        // Monotonic in blob size.
        assert!(upload_deadline(2_000_000) < upload_deadline(20_000_000));
    }

    /// An empty upload is refused before staging. A 0-byte blob would be a
    /// meaningless row and would break the unclaimed trim invariant that
    /// every real upload occupies one row.
    #[tokio::test]
    async fn empty_upload_body_is_refused() {
        let dir = temp_dir("blob-api-empty-body");
        crate::store::blobs::init_dirs(&dir).unwrap();
        let cfg = crate::config::Config::test_cfg(dir.clone(), 1_000_000);
        let identity = crate::identity::NodeIdentity::generate();
        let db = crate::db::Db::open(&dir);
        let access = crate::store::blobs::AccessTracker::spawn(db.clone());
        let n = crate::api::Node::new(cfg, db, identity, access.tracker);

        let err = stage_body(&n, Body::empty()).await.unwrap_err();
        assert_eq!(err.code, "empty_body");

        drop(n);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The upload door validates the container while staging and hashes the
    /// bytes it stored, not the plaintext.
    #[tokio::test]
    async fn stage_body_accepts_a_container_and_rejects_plaintext() {
        use sha2::{Digest, Sha256};
        let dir = temp_dir("blob-api-stage");
        crate::store::blobs::init_dirs(&dir).unwrap();
        let cfg = crate::config::Config::test_cfg(dir.clone(), 1_000_000);
        let identity = crate::identity::NodeIdentity::generate();
        let db = crate::db::Db::open(&dir);
        let access = crate::store::blobs::AccessTracker::spawn(db.clone());
        let n = crate::api::Node::new(cfg, db, identity, access.tracker);

        let jpeg: Vec<u8> = [[0xFF, 0xD8, 0xFF].as_slice(), &[0u8; 100][..]].concat();
        let err = stage_body(&n, Body::from(axum::body::Bytes::from(jpeg)))
            .await
            .unwrap_err();
        assert_eq!(err.code, "blob_not_encrypted");

        let wrapped = crate::store::blobs::wire_wrap(&[9u8; 300]);
        let staged = stage_body(&n, Body::from(axum::body::Bytes::from(wrapped.clone())))
            .await
            .unwrap();
        let expect: [u8; 32] = Sha256::digest(&wrapped).into();
        assert_eq!(staged.hash, crate::types::BlobHash::new(expect));
        assert_eq!(staged.size as usize, wrapped.len());
        assert_eq!(std::fs::read(&staged.path).unwrap(), wrapped);
        staged.discard();

        drop(n);
        let _ = std::fs::remove_dir_all(&dir);
    }
}
