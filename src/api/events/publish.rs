use axum::Json;
use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};

use super::read_body_capped;
use super::run;
use crate::api::{AppState, dto, routes};
use crate::error::ApiResult;
use crate::store::events;
use crate::store::ingest;
use crate::store::reaper;

const MAX_ENVELOPE: usize = crate::db::MAX_ENVELOPE;
// ---------------------------------------------------------------------------
// POST /api/v1/events — publish (application/json only)
// ---------------------------------------------------------------------------

#[utoipa::path(
    post,
    path = routes::EVENTS,
    tag = "events",
    operation_id = "publishEvent",
    summary = "Publish a signed envelope",
    description = "Validates the canonical envelope, its SHA-256 id, and its Ed25519 signature, then stores it. Republishing the same id is idempotent and adds no bytes.",
    request_body = dto::EventEnvelope,
    responses(
        (status = 201, description = "Event stored.", body = dto::PublishResponse),
        (status = 200, description = "Event already stored; no bytes added.", body = dto::PublishResponse),
        (status = 400, description = "Malformed JSON or an invalid field (`bad_json`, `bad_collection`, `bad_label`, `bad_blobs`, `bad_owner`, `ttl_range`).", body = crate::error::ErrorBody),
        (status = 401, description = "The signature does not verify (`bad_sig`).", body = crate::error::ErrorBody),
        (status = 408, description = "The request body did not arrive within 15 seconds (`timeout`).", body = crate::error::ErrorBody),
        (status = 413, description = "The envelope exceeds 100,000 bytes (`too_large`).", body = crate::error::ErrorBody),
        (status = 429, description = "Battery empty; writes are refused until it regenerates (`battery_empty`).", body = crate::error::ErrorBody),
        (status = 500, description = "Storage failure (`internal`).", body = crate::error::ErrorBody),
        (status = 507, description = "Storage is at the admission watermark (`at_watermark`).", body = crate::error::ErrorBody),
    ),
)]
pub async fn publish(State(n): State<AppState>, req: Request<Body>) -> Response {
    // The one event door: envelope JSON only. Blobs are a separate plane and
    // their bytes are never embedded in an event; `blobs` only references them.
    let bytes = match read_body_capped(req, MAX_ENVELOPE).await {
        Ok(b) => b.to_vec(),
        Err(e) => return e.into_response(),
    };
    run(publish_envelope(n, bytes).await)
}
/// Core publish: validate → one atomic insert.
pub async fn publish_envelope(n: AppState, bytes: Vec<u8>) -> ApiResult<Response> {
    let now = reaper::now();
    let ev = events::parse_and_verify(&bytes, now)?;
    let inserted = ingest::event(&n, ev.clone()).await?;

    let body = dto::PublishResponse {
        status: if inserted {
            dto::PublishStatus::Stored
        } else {
            dto::PublishStatus::Duplicate
        },
        id: ev.id,
    };
    let status = if inserted {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(body)).into_response())
}
