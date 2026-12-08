use crate::error::{ApiError, ApiResult};
use crate::store::events;
use crate::types::OwnerKey;

/// Distinct labels mean AND. Empty or duplicate labels are client
/// mistakes (duplicates add no selectivity and inflate the SQL predicate).
pub(super) fn validate_labels(labels: &[String]) -> ApiResult<()> {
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
pub(super) fn owner_filter_for(s: &Option<String>) -> ApiResult<Option<OwnerKey>> {
    match s {
        None => Ok(None),
        Some(raw) => raw.parse().map(Some).map_err(|_| ApiError::bad_owner()),
    }
}
/// A range body must bind at least one side and keep `[gte, lt)` ordered;
/// otherwise it is a client mistake, not a silent match-all.
pub(super) fn validate_time_range(r: &events::TimeRange) -> ApiResult<()> {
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
pub(super) fn validate_collection_glob(pat: &str) -> ApiResult<()> {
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
pub(super) fn validate_filters(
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
