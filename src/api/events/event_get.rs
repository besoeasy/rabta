use axum::Json;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};

use super::etag::{etag_headers, if_none_match_ok};
use super::{Connection, run};
use crate::api::{AppState, dto, routes};
use crate::error::{ApiError, ApiResult};
use crate::store::queries;
use crate::store::reaper;
use crate::types::EventId;

#[utoipa::path(
    get,
    path = routes::EVENT_BY_ID,
    tag = "events",
    operation_id = "getEvent",
    summary = "Fetch one stored envelope",
    description = "Returns the exact stored canonical envelope. Invalid, unknown, and expired ids all return 404.",
    params(
        ("id" = EventId, Path, description = "64-hex event id."),
        ("If-None-Match" = Option<String>, Header, description = "A quoted ETag, the bare value, or `*`. A match returns 304."),
    ),
    responses(
        (status = 200, description = "The stored canonical envelope.", body = dto::EventEnvelope,
            headers(
                ("ETag" = String, description = "Quoted event id."),
                ("X-Content-Type-Options" = String, description = "Always `nosniff`."),
            )),
        (status = 304, description = "The client's ETag matches; no body.",
            headers(("ETag" = String, description = "Quoted event id."))),
        (status = 404, description = "Invalid, unknown, or expired event id (`not_found`).", body = crate::error::ErrorBody),
    ),
)]
pub async fn get_one(
    State(n): State<AppState>,
    headers: HeaderMap,
    Path(id): Path<String>,
) -> Response {
    run(get_one_inner(n, headers, id).await)
}
async fn get_one_inner(n: AppState, headers: HeaderMap, id: String) -> ApiResult<Response> {
    let idb =
        EventId::from_hex_lenient(&id).map_err(|_| ApiError::not_found("not a valid event id"))?;
    let now = reaper::now();
    let row =
        n.db.read(move |c: &Connection| queries::get_event(c, &idb))
            .await
            .map_err(|e| ApiError::internal(format!("event lookup: {e}")))?;
    let Some(row) = row else {
        return Err(ApiError::not_found("no such event"));
    };
    if row.expires_at.get() <= now {
        return Err(ApiError::not_found("event expired"));
    }
    let id_hex = row.id.to_hex();
    if if_none_match_ok(&headers, &id_hex) {
        let (etag, _ct) = etag_headers(&id_hex);
        let mut resp = StatusCode::NOT_MODIFIED.into_response();
        resp.headers_mut().insert(header::ETAG, etag);
        return Ok(resp);
    }
    let (etag, ct) = etag_headers(&id_hex);
    let resp = axum::http::Response::builder()
        .status(StatusCode::OK)
        .header(header::ETAG, etag)
        .header(header::CONTENT_TYPE, ct)
        .header(
            header::X_CONTENT_TYPE_OPTIONS,
            header::HeaderValue::from_static("nosniff"),
        )
        .body(Body::from(row.served))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response());
    Ok(resp)
}
#[utoipa::path(
    get,
    path = routes::EVENT_SIZE,
    tag = "events",
    operation_id = "getEventSize",
    summary = "Event size metadata",
    description = "The stored envelope size plus the sizes of the live blobs named in `blobs`. Dangling and repeated references add nothing.",
    params(("id" = EventId, Path, description = "64-hex event id.")),
    responses(
        (status = 200, description = "Envelope and total attached size.", body = dto::EventSize),
        (status = 404, description = "Invalid, unknown, or expired event id (`not_found`).", body = crate::error::ErrorBody),
    ),
)]
pub async fn size(State(n): State<AppState>, Path(id): Path<String>) -> Response {
    run(size_inner(n, id).await)
}
async fn size_inner(n: AppState, id: String) -> ApiResult<Response> {
    let idb =
        EventId::from_hex_lenient(&id).map_err(|_| ApiError::not_found("not a valid event id"))?;
    let now = reaper::now();
    let row =
        n.db.read(move |c: &Connection| queries::get_event(c, &idb))
            .await
            .map_err(|e| ApiError::internal(format!("event lookup: {e}")))?;
    let Some(row) = row else {
        return Err(ApiError::not_found("no such event"));
    };
    if row.expires_at.get() <= now {
        return Err(ApiError::not_found("event expired"));
    }
    let attachment_bytes =
        n.db.read(move |c: &Connection| queries::attached_blob_bytes(c, &idb))
            .await
            .map_err(|e| ApiError::internal(format!("blob size lookup: {e}")))?;
    let body = dto::EventSize {
        id: row.id,
        envelope_size: row.size,
        total_size: row.size.saturating_add(attachment_bytes),
    };
    Ok(Json(body).into_response())
}
