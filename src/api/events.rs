use axum::Json;
use axum::body::{Body, Bytes};
use axum::extract::{Path, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_core::Stream;
use serde::Deserialize;
#[cfg(test)]
use serde_json::json;
use sha2::{Digest, Sha256};
use std::pin::Pin;
use std::task::{Context, Poll};

use super::{AppState, dto, routes};
use crate::error::{ApiError, ApiResult};
use crate::store::events::{self, ListFilters, ListedRow};
use crate::store::ingest;
use crate::store::queries;
use crate::store::reaper;
use crate::types::{EventId, OwnerKey, Timestamp};

type Connection = rusqlite::Connection;

const MAX_ENVELOPE: usize = crate::db::MAX_ENVELOPE;

/// Overall deadline for reading a request body. The size cap alone does
/// not stop slowloris: a peer trickling bytes below any idle threshold
/// could hold the handler (and its connection) indefinitely. 15s for a
/// ≤100 KB envelope still allows ~7 KB/s clients.
const EVENT_BODY_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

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

pub fn run<T: IntoResponse>(r: ApiResult<T>) -> Response {
    match r {
        Ok(x) => x.into_response(),
        Err(e) => e.into_response(),
    }
}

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

// ---------------------------------------------------------------------------
// GET /api/v1/events — list with query parameters + ETag caching
// ---------------------------------------------------------------------------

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
        let labels = match p.labels {
            Some(s) => s
                .split(',')
                .map(|part| part.trim().to_string())
                .filter(|part| !part.is_empty())
                .collect(),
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

#[derive(Debug, PartialEq, Eq)]
struct ParsedListEtag {
    version: u64,
    qhash: u64,
    min_exp: Timestamp,
    chash: u64,
}

fn parse_list_etag(s: &str) -> Option<ParsedListEtag> {
    let s = s.trim();
    let s = s.strip_prefix("W/").unwrap_or(s);
    let s = s.trim_matches('"');
    let s = s.strip_prefix('v')?;
    let mut parts = s.split('-');
    let version_str = parts.next()?;
    let qhash_str = parts.next()?;
    let min_exp_str = parts.next()?;
    let chash_str = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let version = version_str.parse::<u64>().ok()?;
    let qhash = u64::from_str_radix(qhash_str, 16).ok()?;
    let min_exp = Timestamp::new(u64::from_str_radix(min_exp_str, 16).ok()? as i64);
    let chash = u64::from_str_radix(chash_str, 16).ok()?;
    Some(ParsedListEtag {
        version,
        qhash,
        min_exp,
        chash,
    })
}

/// Distinct labels mean AND. Empty or duplicate labels are client
/// mistakes (duplicates add no selectivity and inflate the SQL predicate).
fn validate_labels(labels: &[String]) -> ApiResult<()> {
    let mut seen = std::collections::HashSet::with_capacity(labels.len());
    for label in labels {
        if label.is_empty() {
            return Err(ApiError::bad_label("label filter must not be empty"));
        }
        if !seen.insert(label.as_str()) {
            return Err(ApiError::bad_label(format!(
                "duplicate label filter `{label}`"
            )));
        }
    }
    Ok(())
}

/// `owner` filter takes the canonical `ed25519:<64hex>` form (same as the
/// envelope), normalized lowercase. No bare-hex shorthand.
fn owner_filter_for(s: &Option<String>) -> ApiResult<Option<OwnerKey>> {
    match s {
        None => Ok(None),
        Some(raw) => raw.parse().map(Some).map_err(|_| ApiError::bad_owner()),
    }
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
async fn list_inner(n: AppState, p: ListQuery) -> ApiResult<Response> {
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

// ---------------------------------------------------------------------------
// GET /api/v1/events/count — real-time count of matching events
// ---------------------------------------------------------------------------

/// Parsed query filter for `GET /api/v1/events/count`.
#[derive(Debug, Default, Clone)]
pub struct CountQuery {
    pub collection: Option<String>,
    /// Wildcard collection match (`*` / `?`); mutually exclusive with
    /// `collection`. Charset mirrors `collection` plus the metacharacters.
    pub collection_glob: Option<String>,
    pub labels: Vec<String>,
    pub owner: Option<String>,
    pub created_at: Option<events::TimeRange>,
    pub expires_at: Option<events::TimeRange>,
}

/// Query string parameters for `GET /api/v1/events/count`.
#[derive(Debug, Default, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(deny_unknown_fields)]
pub struct EventsCountGetParams {
    /// Exact collection match.
    pub collection: Option<String>,
    /// Wildcard collection match (* = zero or more, ? = one char).
    pub collection_glob: Option<String>,
    /// Comma-separated labels. All supplied labels must be present (AND).
    pub labels: Option<String>,
    /// ed25519:<64 hex> only.
    #[param(value_type = OwnerKey, required = false)]
    pub owner: Option<String>,
    /// Inclusive lower bound on created_at (unix seconds).
    pub since: Option<Timestamp>,
    /// Exclusive upper bound on created_at (unix seconds).
    pub until: Option<Timestamp>,
    /// Inclusive lower bound on expires_at (unix seconds).
    pub expires_since: Option<Timestamp>,
    /// Exclusive upper bound on expires_at (unix seconds).
    pub expires_until: Option<Timestamp>,
}

impl TryFrom<EventsCountGetParams> for CountQuery {
    type Error = ApiError;

    fn try_from(p: EventsCountGetParams) -> Result<Self, Self::Error> {
        let labels = match p.labels {
            Some(s) => s
                .split(',')
                .map(|part| part.trim().to_string())
                .filter(|part| !part.is_empty())
                .collect(),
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
        Ok(CountQuery {
            collection: p.collection,
            collection_glob: p.collection_glob,
            labels,
            owner: p.owner,
            created_at,
            expires_at,
        })
    }
}

#[utoipa::path(
    get,
    path = routes::EVENTS_COUNT,
    tag = "events",
    operation_id = "countEventsGet",
    summary = "Count live events via query parameters",
    description = "Counts live, unexpired envelopes matching query parameters. Returns an uncached fresh count.",
    params(EventsCountGetParams),
    responses(
        (status = 200, description = "Number of matching live events.", body = dto::EventCount),
        (status = 400, description = "Invalid label, owner, or query parameters (`bad_label`, `bad_owner`, `bad_json`).", body = crate::error::ErrorBody),
        (status = 500, description = "Storage failure (`internal`).", body = crate::error::ErrorBody),
    ),
)]
pub async fn count_get(
    State(n): State<AppState>,
    params: Result<
        axum::extract::Query<EventsCountGetParams>,
        axum::extract::rejection::QueryRejection,
    >,
) -> Response {
    let params = match params {
        Ok(axum::extract::Query(p)) => p,
        Err(e) => {
            return ApiError::bad_json(format!("invalid query parameters: {e}")).into_response();
        }
    };
    let q = match CountQuery::try_from(params) {
        Ok(q) => q,
        Err(e) => return e.into_response(),
    };
    run(count_inner(n, q).await)
}

/// A range body must bind at least one side and keep `[gte, lt)` ordered;
/// otherwise it is a client mistake, not a silent match-all.
fn validate_time_range(r: &events::TimeRange) -> ApiResult<()> {
    if r.gte.is_none() && r.lt.is_none() {
        return Err(ApiError::bad_json(
            "time range needs at least one of `gte` or `lt`",
        ));
    }
    if let (Some(gte), Some(lt)) = (r.gte, r.lt)
        && gte >= lt
    {
        return Err(ApiError::bad_json("time range is empty (gte >= lt)"));
    }
    Ok(())
}

/// Glob patterns share the collection charset plus `*` / `?`; character
/// classes (`[...]`) stay rejected so patterns never need escaping — stored
/// collections cannot contain metacharacters either.
fn validate_collection_glob(pat: &str) -> ApiResult<()> {
    if pat.is_empty() {
        return Err(ApiError::bad_json("collection_glob must not be empty"));
    }
    if pat.len() > 64 {
        return Err(ApiError::bad_json("collection_glob exceeds 64 characters"));
    }
    if !pat.bytes().all(|b| {
        b.is_ascii_lowercase()
            || b.is_ascii_digit()
            || matches!(b, b'/' | b'_' | b'-' | b'*' | b'?')
    }) {
        return Err(ApiError::bad_json(
            "collection_glob allows a-z, 0-9, /, _, -, *, ? only",
        ));
    }
    Ok(())
}

/// Filter rules shared by `/events/query` and `/events/query/count`: exact and
/// wildcard collection are one-of, patterns follow the glob charset, and each
/// time range must bind at least one ordered side.
fn validate_filters(
    collection: &Option<String>,
    collection_glob: &Option<String>,
    created_at: &Option<events::TimeRange>,
    expires_at: &Option<events::TimeRange>,
) -> ApiResult<()> {
    if collection.is_some() && collection_glob.is_some() {
        return Err(ApiError::bad_json(
            "`collection` and `collection_glob` are mutually exclusive",
        ));
    }
    if let Some(pat) = collection_glob {
        validate_collection_glob(pat)?;
    }
    if let Some(r) = created_at {
        validate_time_range(r)?;
    }
    if let Some(r) = expires_at {
        validate_time_range(r)?;
    }
    Ok(())
}

async fn count_inner(n: AppState, p: CountQuery) -> ApiResult<Response> {
    validate_labels(&p.labels)?;
    validate_filters(
        &p.collection,
        &p.collection_glob,
        &p.created_at,
        &p.expires_at,
    )?;
    let now = reaper::now();
    let filters = ListFilters {
        collection: p.collection.clone(),
        collection_glob: p.collection_glob,
        labels: p.labels,
        owner: owner_filter_for(&p.owner)?,
        limit: 0,
        created_at: p.created_at.unwrap_or_default(),
        expires_at: p.expires_at.unwrap_or_default(),
    };

    let (pred, binds) = events::build_predicate(&filters, now);
    let count =
        n.db.read(move |c: &Connection| events::run_count(c, &pred, &binds))
            .await
            .map_err(ApiError::from)?;
    Ok(Json(dto::EventCount { count }).into_response())
}

// ---------------------------------------------------------------------------
// GET /api/v1/events/{id} + GET /api/v1/events/{id}/size
// ---------------------------------------------------------------------------

fn if_none_match_ok(headers: &HeaderMap, etag: &str) -> bool {
    let Some(im) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
    else {
        return false;
    };
    let wanted = format!("\"{etag}\"");
    im.split(',')
        .any(|p| p.trim() == "*" || p.trim() == wanted || p.trim() == etag)
}

fn etag_headers(id_hex: &str) -> (header::HeaderValue, header::HeaderValue) {
    let etag = header::HeaderValue::from_str(&format!("\"{id_hex}\""))
        .unwrap_or_else(|_| header::HeaderValue::from_static("\"\""));
    (etag, header::HeaderValue::from_static("application/json"))
}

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

#[cfg(test)]
mod tests {
    use super::*;
    use ed25519_dalek::{Signer, SigningKey};
    use sha2::{Digest, Sha256};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rabta-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn test_state(dir: &std::path::Path) -> AppState {
        let cfg = crate::config::Config::test_cfg(dir.to_path_buf(), 10_000_000);
        let identity = crate::identity::NodeIdentity::generate();
        crate::api::Node::new(cfg, crate::db::Db::open(dir), identity)
    }

    /// Insert one live row directly, without the publish verify path.
    async fn insert_chat_row(n: &AppState) {
        let now = reaper::now();
        let served = br#"{"collection":"chat","data":{"n":1}}"#.to_vec();
        let size = served.len() as i64;
        n.db.write(move |c: &Connection| {
            c.execute(
                "INSERT INTO events(id,owner,collection,created_at,expires_at,data,size)
                 VALUES (?1,?2,'chat',?3,?4,?5,?6)",
                rusqlite::params![&[1u8; 32], &[9u8; 32], now - 1, now + 3600, &served, size],
            )
            .unwrap();
        })
        .await;
    }

    #[tokio::test]
    async fn publish_returns_json_content_type() {
        let dir = temp_dir("event-content-type");
        let n = test_state(&dir);

        let now = reaper::now();
        let created_at = now - 10;
        let expires_at = now + 3600;
        let key = SigningKey::from_bytes(&[7u8; 32]);
        let owner = format!("ed25519:{}", hex::encode(key.verifying_key().to_bytes()));
        let data = json!({"message": "hello"});
        let canonical =
            crate::canon::digest_value("test", created_at, expires_at, &owner, &[], &data, &[]);
        let digest: [u8; 32] = Sha256::digest(crate::canon::canonical_value(&canonical)).into();
        let sig = key.sign(&digest);
        let envelope = json!({
            "collection": "test",
            "created_at": created_at,
            "data": data,
            "expires_at": expires_at,
            "labels": [],
            "blobs": [],
            "owner": owner,
            "id": hex::encode(digest),
            "sig": hex::encode(sig.to_bytes()),
        });

        let resp = publish_envelope(n, serde_json::to_vec(&envelope).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(
            resp.headers()
                .get(header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn query_returns_matching_window() {
        let dir = temp_dir("event-query-list");
        let n = test_state(&dir);
        insert_chat_row(&n).await;

        let resp = list_inner(
            n.clone(),
            ListQuery {
                collection: Some("chat".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["count"], 1);
        assert!(body["events"].is_array());
        assert!(body.get("next_cursor").is_some());

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Insert one row with full identity/timing control, including labels,
    /// without the publish verify path.
    async fn insert_row(
        n: &AppState,
        id: u8,
        collection: &str,
        owner: u8,
        created_at: i64,
        expires_at: i64,
        labels: &[&str],
    ) {
        let served = format!(r#"{{"collection":"{collection}","data":{{}}}}"#).into_bytes();
        let size = served.len() as i64;
        let collection = collection.to_string();
        let labels: Vec<String> = labels.iter().map(|l| l.to_string()).collect();
        n.db.write(move |c: &Connection| {
            c.execute(
                "INSERT INTO events(id,owner,collection,created_at,expires_at,data,size)
                 VALUES (?1,?2,?3,?4,?5,?6,?7)",
                rusqlite::params![
                    &[id; 32][..],
                    &[owner; 32][..],
                    collection,
                    created_at,
                    expires_at,
                    &served,
                    size
                ],
            )
            .unwrap();
            for l in &labels {
                c.execute(
                    "INSERT OR IGNORE INTO labels(event_id, label) VALUES (?1, ?2)",
                    rusqlite::params![&[id; 32][..], l],
                )
                .unwrap();
            }
        })
        .await;
    }

    #[tokio::test]
    async fn count_matches_filters_and_ranges() {
        let dir = temp_dir("event-count");
        let n = test_state(&dir);

        // Two bucketed chat rows, one labelled, one expired, one other collection.
        insert_row(&n, 1, "chat", 9, 1_700_000_000, 9_999_999_999, &["team"]).await;
        insert_row(&n, 2, "chat", 9, 1_700_500_000, 9_999_999_999, &[]).await;
        insert_row(&n, 3, "chat", 9, 1_700_000_000, 0, &[]).await;
        insert_row(&n, 4, "docs", 8, 1_700_000_000, 9_999_999_999, &[]).await;

        async fn count(n: &AppState, p: CountQuery) -> i64 {
            let resp = count_inner(n.clone(), p).await.unwrap();
            let body: serde_json::Value = serde_json::from_slice(
                &axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap(),
            )
            .unwrap();
            body["count"].as_i64().unwrap()
        }

        let owner_9 = format!("ed25519:{}", hex::encode([9u8; 32]));
        assert_eq!(
            count(&n, CountQuery::default()).await,
            3,
            "expired row counted"
        );
        assert_eq!(
            count(
                &n,
                CountQuery {
                    collection: Some("docs".into()),
                    ..Default::default()
                }
            )
            .await,
            1
        );
        assert_eq!(
            count(
                &n,
                CountQuery {
                    owner: Some(owner_9),
                    ..Default::default()
                }
            )
            .await,
            2,
            "owner 9 owns rows 1..3, docs owner differs"
        );
        assert_eq!(
            count(
                &n,
                CountQuery {
                    labels: vec!["team".into()],
                    ..Default::default()
                }
            )
            .await,
            1
        );

        // Half-open buckets [lo, hi) tile the timeline without overlap.
        let created_bucket = |lo: Option<i64>, hi: Option<i64>| CountQuery {
            created_at: Some(events::TimeRange {
                gte: lo.map(Timestamp::new),
                lt: hi.map(Timestamp::new),
            }),
            ..Default::default()
        };
        assert_eq!(
            count(&n, created_bucket(Some(1_700_300_000), None)).await,
            1
        );
        assert_eq!(
            count(&n, created_bucket(Some(1_700_000_000), Some(1_700_300_000))).await,
            2
        );
        assert_eq!(
            count(&n, created_bucket(Some(1_700_300_000), Some(1_700_600_000))).await,
            1
        );
        // A matching expires_at window still requires liveness.
        assert_eq!(
            count(
                &n,
                CountQuery {
                    expires_at: Some(events::TimeRange {
                        lt: Some(Timestamp::new(1_000_000)),
                        ..Default::default()
                    }),
                    ..Default::default()
                }
            )
            .await,
            0
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn query_supports_glob_and_time_ranges() {
        let dir = temp_dir("event-query-glob");
        let n = test_state(&dir);

        insert_row(&n, 1, "chat/room-42", 9, 1_700_000_000, 9_999_999_999, &[]).await;
        insert_row(&n, 2, "chat/room-43", 9, 1_700_500_000, 9_999_999_999, &[]).await;
        insert_row(
            &n,
            3,
            "sensor/temp-east",
            9,
            1_700_000_000,
            9_999_999_999,
            &[],
        )
        .await;

        async fn list(n: &AppState, p: ListQuery) -> ApiResult<serde_json::Value> {
            let resp = list_inner(n.clone(), p).await?;
            Ok(serde_json::from_slice(
                &axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap(),
            )
            .unwrap())
        }

        let body = list(
            &n,
            ListQuery {
                collection_glob: Some("chat/*".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(body["count"], 2);

        // Glob and range compose: only the newer chat row is in the bucket.
        let body = list(
            &n,
            ListQuery {
                collection_glob: Some("chat/*".into()),
                created_at: Some(events::TimeRange {
                    gte: Some(Timestamp::new(1_700_300_000)),
                    lt: None,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(body["count"], 1);

        let err = list(
            &n,
            ListQuery {
                collection: Some("chat".into()),
                collection_glob: Some("chat/*".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, "bad_json", "exact and wildcard are one-of");

        let err = list(
            &n,
            ListQuery {
                collection_glob: Some("[x]".into()),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, "bad_json", "classes are not part of the glob");

        let err = list(
            &n,
            ListQuery {
                expires_at: Some(events::TimeRange {
                    gte: None,
                    lt: None,
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap_err();
        assert_eq!(err.code, "bad_json", "an empty range binds no side");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn label_filters_reject_empty_and_duplicates() {
        let q = ListQuery::try_from(EventsGetParams {
            labels: Some("team,urgent".to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(q.labels, vec!["team".to_string(), "urgent".to_string()]);
        validate_labels(&q.labels).unwrap();

        let empty = vec![String::new()];
        assert_eq!(validate_labels(&empty).unwrap_err().code, "bad_label");
        let duplicate = vec!["team".to_string(), "team".to_string()];
        assert_eq!(validate_labels(&duplicate).unwrap_err().code, "bad_label");
    }

    #[test]
    fn invalid_owner_filter_is_rejected() {
        let err = owner_filter_for(&Some("ed25519:not-hex".into())).unwrap_err();
        assert_eq!(err.code, "bad_owner");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);
        assert!(owner_filter_for(&None).unwrap().is_none());

        let canonical = format!("ed25519:{}", "AB".repeat(32));
        let ok = owner_filter_for(&Some(canonical)).unwrap();
        assert_eq!(ok, Some(OwnerKey::new([0xab; 32])));
    }

    #[test]
    fn count_time_range_validation() {
        let err = validate_time_range(&events::TimeRange {
            gte: None,
            lt: None,
        })
        .unwrap_err();
        assert_eq!(err.code, "bad_json", "an empty range binds no side");

        let err = validate_time_range(&events::TimeRange {
            gte: Some(Timestamp::new(5)),
            lt: Some(Timestamp::new(5)),
        })
        .unwrap_err();
        assert_eq!(
            err.code, "bad_json",
            "an inverted range is a client mistake"
        );

        validate_time_range(&events::TimeRange {
            gte: Some(Timestamp::new(4)),
            lt: Some(Timestamp::new(5)),
        })
        .unwrap();
        validate_time_range(&events::TimeRange {
            gte: None,
            lt: Some(Timestamp::new(5)),
        })
        .unwrap();
        validate_time_range(&events::TimeRange {
            gte: Some(Timestamp::new(4)),
            lt: None,
        })
        .unwrap();
    }

    #[test]
    fn count_glob_validation() {
        assert!(validate_collection_glob("chat/*").is_ok());
        assert!(validate_collection_glob("chat/room-4?").is_ok());
        assert!(validate_collection_glob("chat/room-42").is_ok());
        assert!(validate_collection_glob("*").is_ok());

        assert_eq!(
            validate_collection_glob("").unwrap_err().code,
            "bad_json",
            "an empty pattern matches nothing by intent"
        );
        assert_eq!(
            validate_collection_glob("chat/*[a-z]").unwrap_err().code,
            "bad_json",
            "character classes are not supported"
        );
        assert_eq!(
            validate_collection_glob("Chat/*").unwrap_err().code,
            "bad_json"
        );
        assert_eq!(
            validate_collection_glob("chat/бый").unwrap_err().code,
            "bad_json",
            "non-ascii bytes are not part of the collection charset"
        );

        let long = format!("{}/{}", "a".repeat(30), "*".repeat(35));
        assert_eq!(
            validate_collection_glob(&long).unwrap_err().code,
            "bad_json",
            "patterns exceeding 64 chars are rejected"
        );
    }

    #[tokio::test]
    async fn count_rejects_collection_and_glob_together() {
        let dir = temp_dir("event-count-both");
        let n = test_state(&dir);

        let mut p = CountQuery {
            collection: Some("chat".into()),
            ..Default::default()
        };
        assert!(
            count_inner(n.clone(), p.clone()).await.is_ok(),
            "collection alone stays valid"
        );

        p.collection_glob = Some("chat/*".into());
        let err = count_inner(n.clone(), p).await.unwrap_err();
        assert_eq!(err.code, "bad_json");
        assert_eq!(err.status, StatusCode::BAD_REQUEST);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn count_glob_matches_subtrees() {
        let dir = temp_dir("event-count-glob");
        let n = test_state(&dir);

        insert_row(&n, 1, "chat/room-42", 9, 1_700_000_000, 9_999_999_999, &[]).await;
        insert_row(&n, 2, "chat/room-43", 9, 1_700_000_000, 9_999_999_999, &[]).await;
        insert_row(
            &n,
            3,
            "sensor/temp-east",
            9,
            1_700_000_000,
            9_999_999_999,
            &[],
        )
        .await;
        insert_row(&n, 4, "chat/room-44", 9, 1_700_000_000, 0, &[]).await; // expired

        async fn count(n: &AppState, glob: &str) -> i64 {
            let resp = count_inner(
                n.clone(),
                CountQuery {
                    collection_glob: Some(glob.into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let body: serde_json::Value = serde_json::from_slice(
                &axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap(),
            )
            .unwrap();
            body["count"].as_i64().unwrap()
        }

        assert_eq!(count(&n, "chat/*").await, 2, "expired subtree row excluded");
        assert_eq!(count(&n, "chat/room-4?").await, 2);
        assert_eq!(count(&n, "sensor/*").await, 1);
        assert_eq!(count(&n, "chat/room-42").await, 1);
        assert_eq!(count(&n, "*").await, 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn test_etag_parser_roundtrip_and_validation() {
        let tag = "\"v42-0000000000001234-000000006ae34800-000000000000abcd\"";
        let parsed = parse_list_etag(tag).expect("should parse valid etag");
        assert_eq!(parsed.version, 42);
        assert_eq!(parsed.qhash, 0x1234);
        assert_eq!(parsed.min_exp.get(), 1793280000);
        assert_eq!(parsed.chash, 0xabcd);

        // Weak prefix
        let weak_tag = "W/\"v42-0000000000001234-000000006ae34800-000000000000abcd\"";
        let parsed_weak = parse_list_etag(weak_tag).expect("should parse weak etag");
        assert_eq!(parsed, parsed_weak);

        // Malformed etags
        assert!(parse_list_etag("invalid").is_none());
        assert!(parse_list_etag("42-1234-5678-9abc").is_none());
        assert!(parse_list_etag("v-1234-5678-9abc").is_none());
    }

    #[tokio::test]
    async fn test_get_events_etag_caching_and_invalidation() {
        let dir = temp_dir("event-get-etag");
        let n = test_state(&dir);

        // 1. Initial query when store is empty
        let resp1 = list_get(
            State(n.clone()),
            HeaderMap::new(),
            Ok(axum::extract::Query(EventsGetParams::default())),
        )
        .await;
        assert_eq!(resp1.status(), StatusCode::OK);
        let etag1 = resp1
            .headers()
            .get(header::ETAG)
            .expect("must have ETag header")
            .to_str()
            .unwrap()
            .to_string();
        let cache_ctrl = resp1
            .headers()
            .get(header::CACHE_CONTROL)
            .expect("must have Cache-Control")
            .to_str()
            .unwrap();
        assert_eq!(cache_ctrl, "public, no-cache");

        // 2. Query with matching If-None-Match -> 304 Not Modified (fast path)
        let mut headers = HeaderMap::new();
        headers.insert(header::IF_NONE_MATCH, etag1.parse().unwrap());
        let resp2 = list_get(
            State(n.clone()),
            headers.clone(),
            Ok(axum::extract::Query(EventsGetParams::default())),
        )
        .await;
        assert_eq!(resp2.status(), StatusCode::NOT_MODIFIED);
        assert_eq!(
            resp2.headers().get(header::ETAG).unwrap().to_str().unwrap(),
            etag1.as_str()
        );
        let body_bytes = axum::body::to_bytes(resp2.into_body(), 1024).await.unwrap();
        assert!(body_bytes.is_empty(), "304 body must be empty");

        // 3. Insert an event -> bumps version and invalidates cache
        insert_chat_row(&n).await;
        crate::store::events::bump_event_version();

        // 4. Query again with old ETag -> 200 OK with new content and new ETag
        let resp3 = list_get(
            State(n.clone()),
            headers,
            Ok(axum::extract::Query(EventsGetParams::default())),
        )
        .await;
        assert_eq!(resp3.status(), StatusCode::OK);
        let etag2 = resp3
            .headers()
            .get(header::ETAG)
            .expect("must have new ETag")
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(etag1, etag2, "new event must yield a different ETag");

        // 5. Query with new ETag -> 304 Not Modified
        let mut headers2 = HeaderMap::new();
        headers2.insert(header::IF_NONE_MATCH, etag2.parse().unwrap());
        let resp4 = list_get(
            State(n.clone()),
            headers2,
            Ok(axum::extract::Query(EventsGetParams::default())),
        )
        .await;
        assert_eq!(resp4.status(), StatusCode::NOT_MODIFIED);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_get_events_query_param_filtering() {
        let dir = temp_dir("event-get-filtering");
        let n = test_state(&dir);

        insert_row(
            &n,
            1,
            "chat/room-1",
            9,
            1_700_000_100,
            9_999_999_999,
            &["team"],
        )
        .await;
        insert_row(&n, 2, "sensor/temp", 9, 1_700_000_200, 9_999_999_999, &[]).await;

        // Filter by collection
        let params_col = EventsGetParams {
            collection: Some("chat/room-1".into()),
            ..Default::default()
        };
        let resp = list_get(
            State(n.clone()),
            HeaderMap::new(),
            Ok(axum::extract::Query(params_col)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["count"], 1);
        assert_eq!(body["events"][0]["collection"], "chat/room-1");

        // Filter by label
        let params_label = EventsGetParams {
            labels: Some("team".into()),
            ..Default::default()
        };
        let resp = list_get(
            State(n.clone()),
            HeaderMap::new(),
            Ok(axum::extract::Query(params_label)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["count"], 1);

        // Filter by since
        let params_since = EventsGetParams {
            since: Some(Timestamp::new(1_700_000_150)),
            ..Default::default()
        };
        let resp = list_get(
            State(n.clone()),
            HeaderMap::new(),
            Ok(axum::extract::Query(params_since)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["count"], 1);
        assert_eq!(body["events"][0]["collection"], "sensor/temp");

        // Invalid limit 0 -> 400 bad_json
        let params_bad_limit = EventsGetParams {
            limit: Some(0),
            ..Default::default()
        };
        let resp = list_get(
            State(n.clone()),
            HeaderMap::new(),
            Ok(axum::extract::Query(params_bad_limit)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn test_get_events_count() {
        let dir = temp_dir("event-get-count");
        let n = test_state(&dir);

        insert_row(
            &n,
            1,
            "chat/room-1",
            9,
            1_700_000_100,
            9_999_999_999,
            &["team"],
        )
        .await;
        insert_row(&n, 2, "sensor/temp", 9, 1_700_000_200, 9_999_999_999, &[]).await;

        // 1. Count all
        let resp = count_get(
            State(n.clone()),
            Ok(axum::extract::Query(EventsCountGetParams::default())),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            resp.headers().get(header::ETAG).is_none(),
            "Count must not set ETag"
        );
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["count"], 2);

        // 2. Count by collection
        let params_col = EventsCountGetParams {
            collection: Some("chat/room-1".into()),
            ..Default::default()
        };
        let resp = count_get(State(n.clone()), Ok(axum::extract::Query(params_col))).await;
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["count"], 1);

        // 3. Count by label
        let params_label = EventsCountGetParams {
            labels: Some("team".into()),
            ..Default::default()
        };
        let resp = count_get(State(n.clone()), Ok(axum::extract::Query(params_label))).await;
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(body["count"], 1);

        let _ = std::fs::remove_dir_all(&dir);
    }
}
