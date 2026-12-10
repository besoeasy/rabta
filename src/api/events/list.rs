use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_core::Stream;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::pin::Pin;
use std::task::{Context, Poll};

use super::etag::parse_list_etag;
use super::query::{owner_filter_for, validate_filters, validate_labels};
use super::{Connection, run};
use crate::api::{AppState, dto, routes};
use crate::error::{ApiError, ApiResult};
use crate::store::events::{self, ListFilters, ListedRow};
use crate::store::reaper;
use crate::types::{OwnerKey, Timestamp};

/// Parsed query filter for `GET /api/v1/events`.
#[derive(Debug, Default)]
pub struct ListQuery {
    pub collection: Option<String>,
    /// Wildcard collection match; mutually exclusive with `collection`.
    pub collection_glob: Option<String>,
    pub labels: Vec<String>,
    pub owner: Option<String>,
    pub limit: Option<u32>,
    pub cursor: Option<String>,
    pub created_at: Option<events::TimeRange>,
    pub expires_at: Option<events::TimeRange>,
}
/// Query string parameters for `GET /api/v1/events`.
#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(deny_unknown_fields)]
pub struct EventsGetParams {
    /// Exact collection match.
    pub collection: Option<String>,
    /// Wildcard collection match (* = zero or more, ? = one char).
    pub collection_glob: Option<String>,
    /// Comma-separated labels. All supplied labels must be present (AND).
    pub labels: Option<String>,
    /// ed25519:<64 hex> only.
    #[param(value_type = OwnerKey, required = false)]
    pub owner: Option<String>,
    /// Page size, 1..100. Default 20.
    #[param(minimum = 1, maximum = 100)]
    pub limit: Option<u32>,
    /// Opaque cursor from next_cursor.
    pub cursor: Option<String>,
    /// Inclusive lower bound on created_at (unix seconds).
    pub since: Option<Timestamp>,
    /// Exclusive upper bound on created_at (unix seconds).
    pub until: Option<Timestamp>,
    /// Inclusive lower bound on expires_at (unix seconds).
    pub expires_since: Option<Timestamp>,
    /// Exclusive upper bound on expires_at (unix seconds).
    pub expires_until: Option<Timestamp>,
}
impl TryFrom<EventsGetParams> for ListQuery {
    type Error = ApiError;

    fn try_from(p: EventsGetParams) -> Result<Self, Self::Error> {
        if let Some(limit) = p.limit
            && !(1..=100).contains(&limit)
        {
            return Err(ApiError::bad_json("limit must be between 1 and 100"));
        }
        // Empty parts are kept: `validate_labels` rejects them as client
        // mistakes instead of the parser silently dropping them.
        let labels = match p.labels {
            Some(s) => s.split(',').map(|part| part.trim().to_string()).collect(),
            None => Vec::new(),
        };
        let created_at = if p.since.is_some() || p.until.is_some() {
            Some(events::TimeRange {
                gte: p.since,
                lt: p.until,
            })
        } else {
            None
        };
        let expires_at = if p.expires_since.is_some() || p.expires_until.is_some() {
            Some(events::TimeRange {
                gte: p.expires_since,
                lt: p.expires_until,
            })
        } else {
            None
        };
        Ok(ListQuery {
            collection: p.collection,
            collection_glob: p.collection_glob,
            labels,
            owner: p.owner,
            limit: p.limit,
            cursor: p.cursor,
            created_at,
            expires_at,
        })
    }
}
pub fn compute_query_hash(q: &ListQuery) -> u64 {
    let mut hasher = Sha256::new();
    if let Some(col) = &q.collection {
        hasher.update(b"col:");
        hasher.update(col.as_bytes());
    }
    if let Some(glob) = &q.collection_glob {
        hasher.update(b"glob:");
        hasher.update(glob.as_bytes());
    }
    for l in &q.labels {
        hasher.update(b"label:");
        hasher.update(l.as_bytes());
    }
    if let Some(owner) = &q.owner {
        hasher.update(b"owner:");
        hasher.update(owner.as_bytes());
    }
    hasher.update(b"limit:");
    hasher.update(q.limit.unwrap_or(20).to_be_bytes());
    if let Some(cursor) = &q.cursor {
        hasher.update(b"cur:");
        hasher.update(cursor.as_bytes());
    }
    if let Some(cr) = &q.created_at {
        if let Some(gte) = cr.gte {
            hasher.update(b"cr_gte:");
            hasher.update(gte.get().to_be_bytes());
        }
        if let Some(lt) = cr.lt {
            hasher.update(b"cr_lt:");
            hasher.update(lt.get().to_be_bytes());
        }
    }
    if let Some(ex) = &q.expires_at {
        if let Some(gte) = ex.gte {
            hasher.update(b"ex_gte:");
            hasher.update(gte.get().to_be_bytes());
        }
        if let Some(lt) = ex.lt {
            hasher.update(b"ex_lt:");
            hasher.update(lt.get().to_be_bytes());
        }
    }
    let result = hasher.finalize();
    u64::from_be_bytes(result[..8].try_into().unwrap())
}
pub async fn list_with_etag(n: AppState, p: ListQuery, headers: &HeaderMap) -> ApiResult<Response> {
    validate_labels(&p.labels)?;
    validate_filters(
        &p.collection,
        &p.collection_glob,
        &p.created_at,
        &p.expires_at,
    )?;

    let now = reaper::now();
    let qhash = compute_query_hash(&p);
    let current_ver = events::current_event_version();

    // Fast-path: If client sent an If-None-Match matching the current store version
    // and query parameters match, check if any events in that set have expired.
    // If not expired, return 304 Not Modified immediately with ZERO SQLite queries!
    if let Some(inm) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    {
        for part in inm.split(',') {
            if let Some(parsed) = parse_list_etag(part)
                && parsed.qhash == qhash
                && parsed.version == current_ver
                && (parsed.min_exp.get() == 0 || now < parsed.min_exp.get())
            {
                let etag_val = format!(
                    "\"v{current_ver}-{qhash:016x}-{:016x}-{:016x}\"",
                    parsed.min_exp.get().max(0) as u64,
                    parsed.chash
                );
                let mut resp = StatusCode::NOT_MODIFIED.into_response();
                if let Ok(val) = header::HeaderValue::from_str(&etag_val) {
                    resp.headers_mut().insert(header::ETAG, val);
                }
                resp.headers_mut().insert(
                    header::CACHE_CONTROL,
                    header::HeaderValue::from_static("public, no-cache"),
                );
                return Ok(resp);
            }
        }
    }

    let res = execute_list(&n, &p, now).await?;
    let min_exp = res
        .rows
        .iter()
        .map(|r| r.expires_at)
        .min()
        .unwrap_or_default();
    let mut chash_hasher = Sha256::new();
    chash_hasher.update((res.rows.len() as u64).to_be_bytes());
    for r in &res.rows {
        chash_hasher.update(r.id.as_bytes());
    }
    let chash = u64::from_be_bytes(chash_hasher.finalize()[..8].try_into().unwrap());
    let current_ver = events::current_event_version();
    let computed_etag = format!(
        "\"v{current_ver}-{qhash:016x}-{:016x}-{:016x}\"",
        min_exp.get().max(0) as u64,
        chash
    );

    // Normal-path ETag comparison:
    if let Some(inm) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    {
        let matches = inm.split(',').any(|part| {
            let part = part.trim();
            if part == "*" {
                return true;
            }
            if let Some(parsed) = parse_list_etag(part) {
                parsed.qhash == qhash && parsed.chash == chash && parsed.min_exp == min_exp
            } else {
                false
            }
        });
        if matches {
            let mut resp = StatusCode::NOT_MODIFIED.into_response();
            if let Ok(val) = header::HeaderValue::from_str(&computed_etag) {
                resp.headers_mut().insert(header::ETAG, val);
            }
            resp.headers_mut().insert(
                header::CACHE_CONTROL,
                header::HeaderValue::from_static("public, no-cache"),
            );
            return Ok(resp);
        }
    }

    let mut resp = Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(list_body(res.rows, res.next_cursor))
        .map_err(|_| ApiError::internal("response"))?;
    if let Ok(val) = header::HeaderValue::from_str(&computed_etag) {
        resp.headers_mut().insert(header::ETAG, val);
    }
    resp.headers_mut().insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("public, no-cache"),
    );
    Ok(resp)
}
struct ListResult {
    rows: Vec<ListedRow>,
    next_cursor: Option<String>,
}
/// One-shot stream over pre-built body chunks. Stored envelopes go out as the
/// bytes they were stored as; nothing is decoded into `serde_json::Value`.
struct Chunks(std::vec::IntoIter<Bytes>);

impl Stream for Chunks {
    type Item = Result<Bytes, std::convert::Infallible>;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.next().map(Ok))
    }
}
/// Assemble the list response directly from stored rows: prefix, each envelope
/// byte-for-byte, cursor, suffix. Streaming keeps peak memory at one copy of
/// the page instead of a `Value` tree plus its re-serialization.
fn list_body(rows: Vec<ListedRow>, next_cursor: Option<String>) -> Body {
    let count = rows.len();
    let mut parts = Vec::with_capacity(count + 2);
    parts.push(Bytes::from(format!("{{\"count\":{count},\"events\":[")));
    for (i, row) in rows.into_iter().enumerate() {
        if i > 0 {
            parts.push(Bytes::from_static(b","));
        }
        parts.push(Bytes::from(row.served));
    }
    let cursor = match next_cursor {
        Some(c) => serde_json::to_string(&c).unwrap_or_else(|_| "null".to_string()),
        None => "null".to_string(),
    };
    parts.push(Bytes::from(format!("],\"next_cursor\":{cursor}}}")));
    Body::from_stream(Chunks(parts.into_iter()))
}
async fn execute_list(n: &AppState, p: &ListQuery, now: i64) -> ApiResult<ListResult> {
    let filters = ListFilters {
        collection: p.collection.clone(),
        collection_glob: p.collection_glob.clone(),
        labels: p.labels.clone(),
        owner: owner_filter_for(&p.owner)?,
        limit: p.limit.unwrap_or(20),
        created_at: p.created_at.unwrap_or_default(),
        expires_at: p.expires_at.unwrap_or_default(),
    };
    let cursor = match &p.cursor {
        Some(c) => match events::decode_cursor(c) {
            Some(x) => Some(x),
            None => return Err(ApiError::bad_json("invalid cursor")),
        },
        None => None,
    };

    let (pred, mut binds) = events::build_predicate(&filters, now);
    let sql = events::list_sql(pred, &mut binds, cursor, filters.limit);
    let rows: Vec<ListedRow> =
        n.db.read(move |c: &Connection| events::run_list(c, &sql, &binds))
            .await
            .map_err(ApiError::from)?;

    let next_cursor = if rows.len() == filters.limit as usize {
        rows.last()
            .map(|r| events::encode_cursor(r.created_at, &r.id))
    } else {
        None
    };
    Ok(ListResult { rows, next_cursor })
}
#[cfg(test)]
async fn list_fresh(n: AppState, p: ListQuery) -> ApiResult<Response> {
    validate_labels(&p.labels)?;
    validate_filters(
        &p.collection,
        &p.collection_glob,
        &p.created_at,
        &p.expires_at,
    )?;
    let now = reaper::now();
    let res = execute_list(&n, &p, now).await?;
    Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(list_body(res.rows, res.next_cursor))
        .map_err(|_| ApiError::internal("response"))
}
#[cfg(test)]
pub(super) async fn list_inner(n: AppState, p: ListQuery) -> ApiResult<Response> {
    list_fresh(n, p).await
}
#[utoipa::path(
    get,
    path = routes::EVENTS,
    tag = "events",
    operation_id = "listEvents",
    summary = "List live events with ETag caching",
    description = "Returns live, unexpired envelopes matching query parameters. Supports conditional caching via ETag and If-None-Match.",
    params(
        EventsGetParams,
        ("If-None-Match" = Option<String>, Header, description = "A quoted ETag, the bare value, or `*`. A match returns 304."),
    ),
    responses(
        (status = 200, description = "One page of matching envelopes.", body = dto::EventList,
            headers(
                ("ETag" = String, description = "Cache validator for this page."),
                ("Cache-Control" = String, description = "Always `public, no-cache`."),
            )),
        (status = 304, description = "Not Modified. Cached response is still fresh.",
            headers(("ETag" = String, description = "Cache validator for this page."))),
        (status = 400, description = "Invalid label, owner, cursor, or query parameters (`bad_label`, `bad_owner`, `bad_json`).", body = crate::error::ErrorBody),
        (status = 500, description = "Storage failure (`internal`).", body = crate::error::ErrorBody),
    ),
)]
pub async fn list_get(
    State(n): State<AppState>,
    headers: HeaderMap,
    params: Result<axum::extract::Query<EventsGetParams>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let params = match params {
        Ok(axum::extract::Query(p)) => p,
        Err(e) => {
            return ApiError::bad_json(format!("invalid query parameters: {e}")).into_response();
        }
    };
    let q = match ListQuery::try_from(params) {
        Ok(q) => q,
        Err(e) => return e.into_response(),
    };
    run(list_with_etag(n, q, &headers).await)
}
