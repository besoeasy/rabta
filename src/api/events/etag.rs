use axum::http::{HeaderMap, header};

use crate::types::Timestamp;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct ParsedListEtag {
    pub(super) version: u64,
    pub(super) qhash: u64,
    pub(super) min_exp: Timestamp,
    pub(super) chash: u64,
}
pub(super) fn parse_list_etag(s: &str) -> Option<ParsedListEtag> {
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
pub(super) fn if_none_match_ok(headers: &HeaderMap, etag: &str) -> bool {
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
pub(super) fn etag_headers(id_hex: &str) -> (header::HeaderValue, header::HeaderValue) {
    let etag = header::HeaderValue::from_str(&format!("\"{id_hex}\""))
        .unwrap_or_else(|_| header::HeaderValue::from_static("\"\""));
    (etag, header::HeaderValue::from_static("application/json"))
}
