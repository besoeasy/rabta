use axum::Json;
use axum::extract::State;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;

use super::query::{owner_filter_for, validate_filters, validate_labels};
use super::{Connection, run};
use crate::api::{AppState, dto, routes};
use crate::error::{ApiError, ApiResult};
use crate::store::events::{self, ListFilters};
use crate::store::reaper;
use crate::types::{OwnerKey, Timestamp};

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
pub(super) async fn count_inner(n: AppState, p: CountQuery) -> ApiResult<Response> {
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
