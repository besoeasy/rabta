use serde::Deserialize;

use crate::types::{EventId, OwnerKey, Timestamp};

// ---------------------------------------------------------------------------
// Listing / paging (typed POST query)
// ---------------------------------------------------------------------------

/// Opaque page cursor: **base64url unpadded** of 8-byte BE `created_at` ++ 32-byte id.
pub fn encode_cursor(created_at: Timestamp, id: &EventId) -> String {
    use base64::Engine;
    let mut b = Vec::with_capacity(40);
    b.extend_from_slice(&created_at.get().to_be_bytes());
    b.extend_from_slice(id.as_bytes());
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b)
}

/// Decode a cursor produced by [`encode_cursor`]. One format, no fallbacks.
pub fn decode_cursor(s: &str) -> Option<(Timestamp, EventId)> {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
    let raw = URL_SAFE_NO_PAD.decode(s.trim()).ok()?;
    if raw.len() != 40 {
        return None;
    }
    let mut at = [0u8; 8];
    at.copy_from_slice(&raw[..8]);
    let id = EventId::from_slice(&raw[8..])?;
    Some((Timestamp::new(i64::from_be_bytes(at)), id))
}

/// Half-open time range `[gte, lt)` on a unix-seconds column. Either bound
/// may be absent; the route layer rejects ranges that bind neither side.
#[derive(Debug, Default, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeRange {
    pub gte: Option<Timestamp>,
    pub lt: Option<Timestamp>,
}

#[derive(Debug, Default, Clone)]
pub struct ListFilters {
    pub collection: Option<String>,
    /// Wildcard collection match (`*` = zero-or-more, `?` = one char).
    /// Mutually exclusive with `collection`: the route layer guarantees only
    /// one is set.
    pub collection_glob: Option<String>,
    pub labels: Vec<String>,
    pub owner: Option<OwnerKey>,
    pub limit: u32,
    pub created_at: TimeRange,
    pub expires_at: TimeRange,
}

#[derive(Debug, Clone)]
pub struct ListedRow {
    pub id: EventId,
    pub created_at: Timestamp,
    pub expires_at: Timestamp,
    pub served: Vec<u8>,
}

/// Send + clone-able bind value (rusqlite's boxed ToSql isn't Send).
#[derive(Debug, Clone)]
pub enum SqlParam {
    I(i64),
    S(String),
    B(Vec<u8>),
}

impl rusqlite::ToSql for SqlParam {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        use rusqlite::types::{ToSqlOutput, Value as SV, ValueRef};
        Ok(match self {
            SqlParam::I(v) => ToSqlOutput::Owned(SV::Integer(*v)),
            SqlParam::S(v) => ToSqlOutput::Borrowed(ValueRef::Text(v.as_bytes())),
            SqlParam::B(v) => ToSqlOutput::Borrowed(ValueRef::Blob(v)),
        })
    }
}

/// Push one bind and return its positional placeholder.
pub fn next_bind(binds: &mut Vec<SqlParam>, v: SqlParam) -> String {
    binds.push(v);
    format!("?{}", binds.len())
}

/// Single source of the liveness rule for events: a row is readable — by the
/// public reads and by peer reconciliation alike — only while unexpired.
/// `bind` is the 1-based positional placeholder for `now`.
pub fn live_clause(bind: usize) -> String {
    format!("expires_at > ?{bind}")
}

/// Shared WHERE predicate for the events table: live, not-expired, plus the
/// caller's filters. Positional binds; `?1` is always `now`.
pub fn build_predicate(f: &ListFilters, now: i64) -> (String, Vec<SqlParam>) {
    let mut sql = live_clause(1);
    let mut binds: Vec<SqlParam> = vec![SqlParam::I(now)];

    if let Some(col) = &f.collection {
        let p = next_bind(&mut binds, SqlParam::S(col.clone()));
        sql.push_str(&format!(" AND collection = {p}"));
    } else if let Some(pat) = &f.collection_glob {
        push_collection_glob(&mut sql, &mut binds, pat);
    }
    if let Some(owner) = &f.owner {
        let p = next_bind(&mut binds, SqlParam::B(owner.as_bytes().to_vec()));
        sql.push_str(&format!(" AND owner = {p}"));
    }
    if !f.labels.is_empty() {
        let mut placeholders = Vec::with_capacity(f.labels.len());
        for l in &f.labels {
            placeholders.push(next_bind(&mut binds, SqlParam::S(l.clone())));
        }
        sql.push_str(&format!(
            " AND id IN (SELECT event_id FROM labels WHERE label IN ({}) GROUP BY event_id HAVING COUNT(DISTINCT label) = {})",
            placeholders.join(","),
            f.labels.len()
        ));
    }
    push_time_range(&mut sql, &mut binds, "created_at", &f.created_at);
    push_time_range(&mut sql, &mut binds, "expires_at", &f.expires_at);
    (sql, binds)
}

/// Half-open `[gte, lt)` clause on a unix-seconds column. Bounds are validated
/// by the route layer (at least one bound, `gte < lt`); this only emits SQL.
fn push_time_range(sql: &mut String, binds: &mut Vec<SqlParam>, col: &str, r: &TimeRange) {
    if let Some(v) = r.gte {
        let p = next_bind(binds, SqlParam::I(v.get()));
        sql.push_str(&format!(" AND {col} >= {p}"));
    }
    if let Some(v) = r.lt {
        let p = next_bind(binds, SqlParam::I(v.get()));
        sql.push_str(&format!(" AND {col} < {p}"));
    }
}

/// First byte offset of `pat`'s first metacharacter (`*` / `?`), or the whole
/// length. Everything before it is an indexable literal prefix (route
/// validation keeps the charset ASCII, so byte offsets are char boundaries).
fn glob_literal_len(pat: &str) -> usize {
    pat.bytes()
        .position(|b| b == b'*' || b == b'?')
        .unwrap_or(pat.len())
}

/// Shortest string strictly greater than every string starting with
/// `prefix`, for the validated printable-ASCII collection charset.
fn excl_upper(prefix: &str) -> Option<String> {
    let mut b = prefix.as_bytes().to_vec();
    let last = b.last_mut()?;
    if *last >= 0x7f {
        return None;
    }
    *last += 1;
    String::from_utf8(b).ok()
}

/// Wildcard `collection` filter: bounds derived from the constant prefix keep
/// the scan index-shaped, and the meta tail becomes a residual GLOB. A
/// pattern that opens with a metacharacter gets no bounds (live-row scan).
fn push_collection_glob(sql: &mut String, binds: &mut Vec<SqlParam>, pat: &str) {
    let lit = pat.get(..glob_literal_len(pat)).unwrap_or(pat);
    if !lit.is_empty() {
        let lo = next_bind(binds, SqlParam::S(lit.to_string()));
        sql.push_str(&format!(" AND collection >= {lo}"));
        if let Some(hi) = excl_upper(lit) {
            let p = next_bind(binds, SqlParam::S(hi));
            sql.push_str(&format!(" AND collection < {p}"));
        }
    }
    let g = next_bind(binds, SqlParam::S(pat.to_string()));
    sql.push_str(&format!(" AND collection GLOB {g}"));
}

/// List route finisher: cursor + deterministic order + limit.
/// Newer first; ties ordered by id DESC; cursor = (created_at, id) of the
/// last row on the previous page.
pub fn list_sql(
    mut pred: String,
    binds: &mut Vec<SqlParam>,
    cursor: Option<(Timestamp, EventId)>,
    limit: u32,
) -> String {
    if let Some((c, id)) = cursor {
        let p1 = next_bind(binds, SqlParam::I(c.get()));
        let p2 = next_bind(binds, SqlParam::I(c.get()));
        let p3 = next_bind(binds, SqlParam::B(id.into_bytes().to_vec()));
        pred.push_str(&format!(
            " AND (created_at < {p1} OR (created_at = {p2} AND id < {p3}))"
        ));
    }
    let lim = next_bind(binds, SqlParam::I(limit as i64));
    pred.push_str(&format!(" ORDER BY created_at DESC, id DESC LIMIT {lim}"));
    pred
}

/// Run a SELECT over (id, created_at, data); `sql` = predicate + finishers.
pub fn run_list(
    c: &rusqlite::Connection,
    sql: &str,
    binds: &[SqlParam],
) -> rusqlite::Result<Vec<ListedRow>> {
    let full = format!("SELECT id, created_at, expires_at, data FROM events WHERE {sql}");
    let refs: Vec<&dyn rusqlite::ToSql> = binds.iter().map(|b| b as &dyn rusqlite::ToSql).collect();
    let mut stmt = c.prepare_cached(&full)?;
    let mut rows = stmt.query(refs.as_slice())?;
    let mut out = Vec::new();
    while let Some(r) = rows.next()? {
        out.push(ListedRow {
            id: r.get(0)?,
            created_at: r.get(1)?,
            expires_at: r.get(2)?,
            served: r.get(3)?,
        });
    }
    Ok(out)
}

/// Run `SELECT COUNT(*)` over the predicate alone: no envelope bytes leave the
/// store and no paging applies. Pair with [`build_predicate`].
pub fn run_count(
    c: &rusqlite::Connection,
    pred: &str,
    binds: &[SqlParam],
) -> rusqlite::Result<i64> {
    let full = format!("SELECT COUNT(*) FROM events WHERE {pred}");
    let refs: Vec<&dyn rusqlite::ToSql> = binds.iter().map(|b| b as &dyn rusqlite::ToSql).collect();
    let mut stmt = c.prepare_cached(&full)?;
    stmt.query_row(refs.as_slice(), |r| r.get(0))
}
