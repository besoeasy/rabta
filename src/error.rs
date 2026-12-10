use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

/// Every failure route answers with the same JSON envelope:
/// `{"error": "<human-readable>", "code": "<machine-readable>"}`.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
pub struct ErrorBody {
    /// Human-readable message.
    pub error: String,
    /// Stable machine-readable code, such as `not_found` or `at_watermark`.
    pub code: String,
}

/// Every failure route answers with the same JSON envelope:
/// `{"error": "<human-readable>", "code": "<machine-readable>"}`.
#[derive(Debug)]
pub struct ApiError {
    pub status: StatusCode,
    pub message: String,
    pub code: &'static str,
    /// Delay before retrying, sent as a `Retry-After` header (seconds).
    pub retry_after: Option<u64>,
}

pub type ApiResult<T> = Result<T, ApiError>;

impl ApiError {
    pub fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> ApiError {
        ApiError {
            status,
            code,
            message: message.into(),
            retry_after: None,
        }
    }

    /// Attach a `Retry-After` delay (minimum 1s) sent with the response.
    pub fn with_retry_after(mut self, secs: u64) -> ApiError {
        self.retry_after = Some(secs.max(1));
        self
    }

    pub fn bad_json(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::BAD_REQUEST, "bad_json", msg)
    }
    pub fn bad_sig(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::UNAUTHORIZED, "bad_sig", msg)
    }
    pub fn bad_collection() -> ApiError {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "bad_collection",
            "collection must match ^[a-z0-9/_-]{1,32}$",
        )
    }
    pub fn bad_label(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::BAD_REQUEST, "bad_label", msg)
    }
    pub fn bad_blobs(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::BAD_REQUEST, "bad_blobs", msg)
    }
    pub fn bad_owner() -> ApiError {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "bad_owner",
            "owner must be `ed25519:<64-hex pubkey>`",
        )
    }
    pub fn unauthorized(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::UNAUTHORIZED, "unauthorized", msg)
    }
    pub fn battery_empty(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::TOO_MANY_REQUESTS, "battery_empty", msg)
    }
    pub fn blob_not_encrypted() -> ApiError {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "blob_not_encrypted",
            "not a RABTA1 container",
        )
    }
    pub fn replay(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::CONFLICT, "replay", msg)
    }
    pub fn ttl_range(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::BAD_REQUEST, "ttl_range", msg)
    }
    pub fn too_large(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::PAYLOAD_TOO_LARGE, "too_large", msg)
    }
    pub fn empty_body() -> ApiError {
        ApiError::new(
            StatusCode::BAD_REQUEST,
            "empty_body",
            "upload body is empty",
        )
    }
    pub fn at_watermark() -> ApiError {
        ApiError::new(
            StatusCode::INSUFFICIENT_STORAGE,
            "at_watermark",
            "storage at watermark — write refused",
        )
    }
    pub fn busy() -> ApiError {
        ApiError::new(
            StatusCode::TOO_MANY_REQUESTS,
            "busy",
            "too many concurrent uploads or temp storage is full — retry shortly",
        )
    }
    pub fn disk_full() -> ApiError {
        ApiError::new(
            StatusCode::INSUFFICIENT_STORAGE,
            "disk_full",
            "free disk space is below the safety floor — upload aborted",
        )
    }
    pub fn timeout() -> ApiError {
        ApiError::new(
            StatusCode::REQUEST_TIMEOUT,
            "timeout",
            "request body stalled — upload aborted",
        )
    }
    pub fn not_found(msg: impl Into<String>) -> ApiError {
        ApiError::new(StatusCode::NOT_FOUND, "not_found", msg)
    }
    pub fn method_not_allowed() -> ApiError {
        ApiError::new(
            StatusCode::METHOD_NOT_ALLOWED,
            "method_not_allowed",
            "method not allowed",
        )
    }
    pub fn internal(msg: impl Into<String>) -> ApiError {
        // Callers pass diagnostic detail (usually raw storage errors) for
        // the server log; clients only ever see the generic message —
        // raw rusqlite text would leak schema/constraint internals.
        let detail = msg.into();
        tracing::error!("internal error: {detail}");
        ApiError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "internal server error",
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = ErrorBody {
            error: self.message,
            code: self.code.to_string(),
        };
        let mut resp = (self.status, axum::Json(body)).into_response();
        if let Some(secs) = self.retry_after
            && let Ok(val) = axum::http::HeaderValue::from_str(&secs.to_string())
        {
            resp.headers_mut()
                .insert(axum::http::header::RETRY_AFTER, val);
        }
        resp
    }
}

impl From<rusqlite::Error> for ApiError {
    fn from(e: rusqlite::Error) -> Self {
        // internal() logs the detail server-side and keeps it off the wire.
        ApiError::internal(format!("storage failure: {e}"))
    }
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} [{}/{}]", self.message, self.status, self.code)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_after_is_sent_as_a_header() {
        use axum::response::IntoResponse;
        let err = ApiError::battery_empty("battery below ingress floor").with_retry_after(42);
        let resp = err.into_response();
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers().get("retry-after").unwrap(), "42");
        // A zero delay still advertises a sane minimum wait.
        let err = ApiError::battery_empty("x").with_retry_after(0);
        assert_eq!(err.retry_after, Some(1));
    }

    #[test]
    fn internal_errors_are_generic_on_the_wire() {
        let e = ApiError::internal("storage failure: no such table: events");
        assert_eq!(e.code, "internal");
        assert_eq!(e.message, "internal server error");

        let from_sqlite = ApiError::from(rusqlite::Error::InvalidQuery);
        assert_eq!(from_sqlite.message, "internal server error");
        assert!(!from_sqlite.message.contains("storage failure"));
    }
}
