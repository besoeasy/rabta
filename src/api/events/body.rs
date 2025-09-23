use axum::body::Body;
use axum::extract::Request;

use crate::error::{ApiError, ApiResult};

/// Overall deadline for reading a request body. The size cap alone does
/// not stop slowloris: a peer trickling bytes below any idle threshold
/// could hold the handler (and its connection) indefinitely. 15s for a
/// ≤100 KB envelope still allows ~7 KB/s clients.
const EVENT_BODY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);
/// Read the whole body with a hard cap and an overall deadline; oversize
/// answers with the contract's JSON error (`too_large`), not the default
/// plaintext 413, and a body that stalls past the deadline answers
/// `timeout` instead of holding the handler open.
pub async fn read_body_capped(req: Request<Body>, cap: usize) -> ApiResult<axum::body::Bytes> {
    match tokio::time::timeout(
        EVENT_BODY_TIMEOUT,
        axum::body::to_bytes(req.into_body(), cap),
    )
    .await
    {
        Ok(Ok(b)) => Ok(b),
        Ok(Err(_)) => Err(ApiError::too_large("request body exceeds the cap")),
        Err(_) => Err(ApiError::timeout()),
    }
}
