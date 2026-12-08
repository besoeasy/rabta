//! Static policy rules: `POLICY` decides which records pressure
//! eviction must never touch (TTL expiry still applies).
//!
//! Env shape: single-line JSON `{"rules":[{...},...]}`. A rule lists optional
//! positive `owner` / `collection` / `labels` arrays and their negated
//! counterparts `not_owner` / `not_collection` / `not_labels`; an omitted (or
//! empty) field is a no-op, and a literal `*` in a positive field promotes it
//! to a wildcard (in a negated field it is refused: it would exclude every
//! record). Rules OR, fields within a rule AND; matching any rule exempts a
//! record. Patterns compile to `LIKE` (`*` wildcard only), matched
//! case-sensitively via the connection's `case_sensitive_like` pragma.
//!
//! Malformed values refuse the boot, never silently pin a partial list —
//! the same discipline the replaced `WHITELIST_PUBKEYS` var had.

use serde_json::Value as Json;

/// Maximum number of rules accepted in one `POLICY` value.
pub const MAX_POLICY_RULES: usize = 16;
/// Maximum list length of each field inside one rule.
pub const MAX_FIELD_VALUES: usize = 32;
/// Maximum bytes of one collection or label glob.
const MAX_PATTERN_BYTES: usize = 256;
/// Seconds in one day, for the day-valued range fields.
const SECONDS_PER_DAY: i64 = 86400;
/// Maximum value of a size bound: no envelope can exceed this.
const MAX_SIZE_BOUND: i64 = crate::db::MAX_ENVELOPE as i64;
/// Maximum value of a day bound: no event lives longer than this.
const MAX_DAY_BOUND: i64 = crate::db::MAX_TTL_SECONDS / SECONDS_PER_DAY;

/// One rule: every field present must match. A positive field's list matches
/// when at least one pattern matches; a negated field's list matches when none
/// does. An omitted or empty list is a no-op (for positive fields that means
/// "matches anything"), as is a literal `*` in a positive field.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PolicyRule {
    /// Exact owner keys; empty when the field is a wildcard.
    owners: Vec<[u8; 32]>,
    /// Collection glob patterns for `LIKE` matching (`*` is the only
    /// wildcard); compiled to LIKE patterns at parse time.
    collections: Vec<String>,
    /// Label glob patterns matched against any of the event's labels.
    labels: Vec<String>,
    /// Exact owner keys to exclude.
    not_owners: Vec<[u8; 32]>,
    /// Collection glob patterns to exclude.
    not_collections: Vec<String>,
    /// Label glob patterns to exclude: the event must own none of them.
    not_labels: Vec<String>,
    /// Envelope-size bounds in bytes.
    min_size: Option<i64>,
    max_size: Option<i64>,
    /// Age bounds in days: `older_than_days` caps it, `newer_than_days` floors it.
    older_than_days: Option<i64>,
    newer_than_days: Option<i64>,
    /// Original-TTL bounds in days (`expires_at - created_at`).
    min_ttl_days: Option<i64>,
    max_ttl_days: Option<i64>,
}

impl PolicyRule {
    /// True when this rule matches every record in the store.
    fn matches_everything(&self) -> bool {
        self.owners.is_empty()
            && self.collections.is_empty()
            && self.labels.is_empty()
            && self.not_owners.is_empty()
            && self.not_collections.is_empty()
            && self.not_labels.is_empty()
            && self.min_size.is_none()
            && self.max_size.is_none()
            && self.older_than_days.is_none()
            && self.newer_than_days.is_none()
            && self.min_ttl_days.is_none()
            && self.max_ttl_days.is_none()
    }
}

/// All parsed rules, with the compiled SQL handed to the eviction queries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PolicyRules {
    rules: Vec<PolicyRule>,
}

impl PolicyRules {
    /// Resolve the env value at the environment boundary: absent, empty, or
    /// whitespace-only means no rules. Anything else parses strictly and
    /// refuses boot with the variable name when malformed.
    pub fn resolve(raw: Option<String>, var: &str) -> PolicyRules {
        match raw {
            None => PolicyRules::default(),
            Some(s) if s.trim().is_empty() => PolicyRules::default(),
            Some(s) => {
                let parsed = PolicyRules::parse(&s).unwrap_or_else(|e| panic!("{var}: {e}"));
                if parsed.matches_everything() {
                    tracing::warn!(
                        "{var}: a rule with no field (or `*` everywhere) matches every record; \
                         pressure eviction is effectively disabled and writes will be \
                         refused once the store fills with policy-exempt data"
                    );
                }
                parsed
            }
        }
    }

    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    pub fn rule_count(&self) -> usize {
        self.rules.len()
    }

    /// True when some rule matches everything (all three fields wildcards).
    pub fn matches_everything(&self) -> bool {
        self.rules.iter().any(|r| r.matches_everything())
    }

    /// Parse `{"rules":[...]}` with strict field checking.
    pub fn parse(json: &str) -> Result<PolicyRules, String> {
        let root: Json = serde_json::from_str(json).map_err(|e| format!("invalid JSON: {e}"))?;
        let obj = root.as_object().ok_or("top level must be a JSON object")?;
        if let Some(extra) = obj.keys().find(|k| *k != "rules") {
            return Err(format!("unknown field `{extra}` (expected only `rules`)"));
        }
        let mut rules = Vec::new();
        if let Some(raw_rules) = obj.get("rules") {
            let list = raw_rules.as_array().ok_or("`rules` must be an array")?;
            for (i, raw) in list.iter().enumerate() {
                rules.push(parse_rule(raw).map_err(|e| format!("rule {i}: {e}"))?);
            }
        }
        if rules.len() > MAX_POLICY_RULES {
            return Err(format!("more than {MAX_POLICY_RULES} rules"));
        }
        Ok(PolicyRules { rules })
    }

    /// SQL `WHERE` fragment excluding policy-matching records for the events table
    /// row aliased `alias`: `WHERE NOT (<any policy rule matches>)`, with
    /// plain `?` holes. `now` is the Unix time age bounds are evaluated at.
    /// `None` when no rules are configured.
    pub fn exclusion_where(
        &self,
        alias: &str,
        now: i64,
    ) -> Option<(String, Vec<rusqlite::types::Value>)> {
        let (frag, params) = self.rule_clause(alias, false, 1, now)?;
        Some((format!("WHERE NOT ({frag})"), params))
    }

    /// SQL fragment matching any policy rule for the aliased events row,
    /// or `None` when no rules are configured. `numbered` emits `?N` holes
    /// starting at `first_index` (statements that bind other params first);
    /// plain `?` holes otherwise. `now` is the Unix time age bounds are
    /// evaluated at.
    pub fn rule_clause(
        &self,
        alias: &str,
        numbered: bool,
        first_index: usize,
        now: i64,
    ) -> Option<(String, Vec<rusqlite::types::Value>)> {
        if self.rules.is_empty() {
            return None;
        }
        let mut counter = first_index;
        let mut or_terms = Vec::with_capacity(self.rules.len());
        let mut params = Vec::new();
        for rule in &self.rules {
            let (frag, mut owned) = rule.fragment(alias, numbered, &mut counter, now);
            params.append(&mut owned);
            or_terms.push(frag);
        }
        Some((or_terms.join(" OR "), params))
    }
}

impl PolicyRule {
    /// Per-rule predicate: positive fields AND negated fields AND numeric
    /// bounds, each part a list-OR expression (`NOT (...)` for the
    /// negations); holes bind in field order: owner, collection, labels, the
    /// negations, then size, age and TTL bounds.
    fn fragment(
        &self,
        alias: &str,
        numbered: bool,
        counter: &mut usize,
        now: i64,
    ) -> (String, Vec<rusqlite::types::Value>) {
        let mut params = Vec::new();
        let mut parts: Vec<String> = Vec::new();

        // Owner
        if !self.owners.is_empty() {
            let holes = self
                .owners
                .iter()
                .map(|_| next_hole(numbered, counter))
                .collect::<Vec<_>>()
                .join(",");
            for k in &self.owners {
                params.push(rusqlite::types::Value::Blob(k.to_vec()));
            }
            parts.push(format!("{alias}.owner IN ({holes})"));
        }

        // Collection
        if !self.collections.is_empty() {
            let mut arms = Vec::new();
            for pattern in &self.collections {
                arms.push(like_arm(
                    &format!("{alias}.collection"),
                    pattern,
                    numbered,
                    counter,
                    &mut params,
                ));
            }
            parts.push(format!("({})", arms.join(" OR ")));
        }

        // Labels: the event must own at least one label matching any pattern.
        if !self.labels.is_empty() {
            let mut arms = Vec::new();
            for pattern in &self.labels {
                arms.push(like_arm(
                    "lbl.label",
                    pattern,
                    numbered,
                    counter,
                    &mut params,
                ));
            }
            parts.push(format!(
                "EXISTS (SELECT 1 FROM labels lbl WHERE lbl.event_id = {alias}.id AND ({}))",
                arms.join(" OR ")
            ));
        }

        // Negated owner
        if !self.not_owners.is_empty() {
            let holes = self
                .not_owners
                .iter()
                .map(|_| next_hole(numbered, counter))
                .collect::<Vec<_>>()
                .join(",");
            for k in &self.not_owners {
                params.push(rusqlite::types::Value::Blob(k.to_vec()));
            }
            parts.push(format!("{alias}.owner NOT IN ({holes})"));
        }

        // Negated collection
        if !self.not_collections.is_empty() {
            let mut arms = Vec::new();
            for pattern in &self.not_collections {
                arms.push(like_arm(
                    &format!("{alias}.collection"),
                    pattern,
                    numbered,
                    counter,
                    &mut params,
                ));
            }
            parts.push(format!("NOT ({})", arms.join(" OR ")));
        }

        // Negated labels: the event must own no label matching any pattern.
        if !self.not_labels.is_empty() {
            let mut arms = Vec::new();
            for pattern in &self.not_labels {
                arms.push(like_arm(
                    "lbl.label",
                    pattern,
                    numbered,
                    counter,
                    &mut params,
                ));
            }
            parts.push(format!(
                "NOT EXISTS (SELECT 1 FROM labels lbl WHERE lbl.event_id = {alias}.id AND ({}))",
                arms.join(" OR ")
            ));
        }

        // Numeric bounds. Age is evaluated against `now`; a day bound becomes
        // a Unix-time threshold bound as a parameter so the SQL stays
        // deterministic.
        if let Some(min) = self.min_size {
            parts.push(format!("{alias}.size >= {}", next_hole(numbered, counter)));
            params.push(rusqlite::types::Value::Integer(min));
        }
        if let Some(max) = self.max_size {
            parts.push(format!("{alias}.size <= {}", next_hole(numbered, counter)));
            params.push(rusqlite::types::Value::Integer(max));
        }
        if let Some(days) = self.older_than_days {
            parts.push(format!(
                "{alias}.created_at <= {}",
                next_hole(numbered, counter)
            ));
            params.push(rusqlite::types::Value::Integer(
                now - days * SECONDS_PER_DAY,
            ));
        }
        if let Some(days) = self.newer_than_days {
            parts.push(format!(
                "{alias}.created_at >= {}",
                next_hole(numbered, counter)
            ));
            params.push(rusqlite::types::Value::Integer(
                now - days * SECONDS_PER_DAY,
            ));
        }
        if let Some(days) = self.min_ttl_days {
            parts.push(format!(
                "({alias}.expires_at - {alias}.created_at) >= {}",
                next_hole(numbered, counter)
            ));
            params.push(rusqlite::types::Value::Integer(days * SECONDS_PER_DAY));
        }
        if let Some(days) = self.max_ttl_days {
            parts.push(format!(
                "({alias}.expires_at - {alias}.created_at) <= {}",
                next_hole(numbered, counter)
            ));
            params.push(rusqlite::types::Value::Integer(days * SECONDS_PER_DAY));
        }

        // A rule with no fields matches every record; `1` keeps the SQL valid.
        if parts.is_empty() {
            parts.push("1".to_string());
        }

        (parts.join(" AND "), params)
    }
}

/// One `col LIKE ? ESCAPE '\'` arm; the pattern is already LIKE-compiled at
/// parse time, and the hole advances the shared counter. Case-sensitivity
/// comes from the `case_sensitive_like` pragma set by `configure_connection`.
fn like_arm(
    col: &str,
    pattern: &str,
    numbered: bool,
    counter: &mut usize,
    params: &mut Vec<rusqlite::types::Value>,
) -> String {
    params.push(rusqlite::types::Value::Text(pattern.to_string()));
    format!("{col} LIKE {} ESCAPE '\\'", next_hole(numbered, counter))
}

fn next_hole(numbered: bool, counter: &mut usize) -> String {
    if numbered {
        let hole = format!("?{counter}");
        *counter += 1;
        hole
    } else {
        "?".to_string()
    }
}

/// How a list field treats a literal `*` entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Wildcard {
    /// `*` promotes the field to a wildcard matching anything.
    Allow,
    /// `*` is refused: in a negated field it would exclude every record.
    Reject,
}

/// Parse one rule object; allowed fields are the positive `owner`,
/// `collection`, `labels`, the negated `not_owner`, `not_collection`,
/// `not_labels`, and the numeric bounds `min_size`, `max_size`,
/// `older_than_days`, `newer_than_days`, `min_ttl_days`, `max_ttl_days`.
fn parse_rule(raw: &Json) -> Result<PolicyRule, String> {
    let obj = raw.as_object().ok_or("each rule must be a JSON object")?;
    if let Some(extra) = obj.keys().find(|k| {
        !matches!(
            k.as_str(),
            "owner"
                | "collection"
                | "labels"
                | "not_owner"
                | "not_collection"
                | "not_labels"
                | "min_size"
                | "max_size"
                | "older_than_days"
                | "newer_than_days"
                | "min_ttl_days"
                | "max_ttl_days"
        )
    }) {
        return Err(format!("unknown field `{extra}`"));
    }

    let rule = PolicyRule {
        owners: parse_owner_list(obj.get("owner"), "owner", Wildcard::Allow)?,
        collections: parse_pattern_list(obj.get("collection"), "collection", Wildcard::Allow)?,
        labels: parse_pattern_list(obj.get("labels"), "labels", Wildcard::Allow)?,
        not_owners: parse_owner_list(obj.get("not_owner"), "not_owner", Wildcard::Reject)?,
        not_collections: parse_pattern_list(
            obj.get("not_collection"),
            "not_collection",
            Wildcard::Reject,
        )?,
        not_labels: parse_pattern_list(obj.get("not_labels"), "not_labels", Wildcard::Reject)?,
        min_size: parse_bound(obj.get("min_size"), "min_size", MAX_SIZE_BOUND)?,
        max_size: parse_bound(obj.get("max_size"), "max_size", MAX_SIZE_BOUND)?,
        older_than_days: parse_bound(obj.get("older_than_days"), "older_than_days", MAX_DAY_BOUND)?,
        newer_than_days: parse_bound(obj.get("newer_than_days"), "newer_than_days", MAX_DAY_BOUND)?,
        min_ttl_days: parse_bound(obj.get("min_ttl_days"), "min_ttl_days", MAX_DAY_BOUND)?,
        max_ttl_days: parse_bound(obj.get("max_ttl_days"), "max_ttl_days", MAX_DAY_BOUND)?,
    };

    if let (Some(min), Some(max)) = (rule.min_size, rule.max_size)
        && min > max
    {
        return Err(format!("`min_size` ({min}) must be <= `max_size` ({max})"));
    }
    if let (Some(min), Some(max)) = (rule.min_ttl_days, rule.max_ttl_days)
        && min > max
    {
        return Err(format!(
            "`min_ttl_days` ({min}) must be <= `max_ttl_days` ({max})"
        ));
    }
    // `newer_than_days` is the minimum age, `older_than_days` the maximum.
    if let (Some(newest), Some(oldest)) = (rule.newer_than_days, rule.older_than_days)
        && newest > oldest
    {
        return Err(format!(
            "`newer_than_days` ({newest}) must be <= `older_than_days` ({oldest})"
        ));
    }
    Ok(rule)
}

/// One positive integer bound; values above `max` refuse boot.
fn parse_bound(raw: Option<&Json>, field: &str, max: i64) -> Result<Option<i64>, String> {
    let Some(raw) = raw else {
        return Ok(None);
    };
    let n = raw
        .as_i64()
        .ok_or_else(|| format!("`{field}` must be an integer"))?;
    if n <= 0 {
        return Err(format!("`{field}` must be positive"));
    }
    if n > max {
        return Err(format!("`{field}` exceeds {max}"));
    }
    Ok(Some(n))
}

/// Owner entries are `*` or `ed25519:<64-hex>` — the protocol's wire format,
/// same as every other owner field on the node; duplicates collapse, order
/// is preserved.
fn parse_owner_list(
    raw: Option<&Json>,
    field: &str,
    wildcard: Wildcard,
) -> Result<Vec<[u8; 32]>, String> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let list = raw
        .as_array()
        .ok_or(format!("`{field}` must be an array of strings"))?;
    let mut seen: Vec<[u8; 32]> = Vec::new();
    for (i, v) in list.iter().enumerate() {
        let s = v
            .as_str()
            .ok_or(format!("`{field}[{i}]` must be a string"))?;
        if s.trim() == "*" {
            match wildcard {
                Wildcard::Allow => return Ok(Vec::new()),
                Wildcard::Reject => {
                    return Err(format!(
                        "`{field}[{i}]` must not be `*` (it would exclude every record)"
                    ));
                }
            }
        }
        let hex_part = s.strip_prefix("ed25519:").ok_or_else(|| {
            format!("`{field}[{i}]` = `{s}`: keys must use the `ed25519:<64 hex>` form")
        })?;
        if hex_part.len() != 64 || !hex_part.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(format!(
                "`{field}[{i}]` = `{s}`: expected `ed25519:` followed by 64 hex characters"
            ));
        }
        let bytes = hex::decode(hex_part).map_err(|e| format!("`{field}[{i}]`: {e}"))?;
        let key: [u8; 32] = bytes
            .try_into()
            .map_err(|_| format!("`{field}[{i}]`: expected 32 bytes"))?;
        ed25519_dalek::VerifyingKey::from_bytes(&key)
            .map_err(|_| format!("`{field}[{i}]` = `{s}`: not a valid Ed25519 public key"))?;
        if !seen.contains(&key) {
            seen.push(key);
        }
        if seen.len() > MAX_FIELD_VALUES {
            return Err(format!(
                "`{field}` lists more than {MAX_FIELD_VALUES} unique keys"
            ));
        }
    }
    Ok(seen)
}

/// Collection / label entries are `*` or a glob whose only wildcard is `*`.
fn parse_pattern_list(
    raw: Option<&Json>,
    field: &str,
    wildcard: Wildcard,
) -> Result<Vec<String>, String> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let list = raw
        .as_array()
        .ok_or(format!("`{field}` must be an array of strings"))?;
    let mut seen: Vec<String> = Vec::new();
    for (i, v) in list.iter().enumerate() {
        let s = v
            .as_str()
            .ok_or(format!("`{field}[{i}]` must be a string"))?;
        if s.trim() == "*" {
            match wildcard {
                Wildcard::Allow => return Ok(Vec::new()),
                Wildcard::Reject => {
                    return Err(format!(
                        "`{field}[{i}]` must not be `*` (it would exclude every record)"
                    ));
                }
            }
        }
        if s.is_empty() {
            return Err(format!("`{field}[{i}]` must not be empty"));
        }
        if s.len() > MAX_PATTERN_BYTES {
            return Err(format!("`{field}[{i}]` exceeds {MAX_PATTERN_BYTES} bytes"));
        }
        let compiled = compile_pattern(s);
        if !seen.contains(&compiled) {
            seen.push(compiled);
        }
        if seen.len() > MAX_FIELD_VALUES {
            return Err(format!(
                "`{field}` lists more than {MAX_FIELD_VALUES} unique patterns"
            ));
        }
    }
    Ok(seen)
}

/// Tiny glob dialect translated to `LIKE`: user `*` becomes `%`; the LIKE
/// metacharacters `%`, `_`, `\` are backslash-escaped to literals. `?` and
/// `[` are plain text in LIKE and need no treatment.
fn compile_pattern(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len());
    for ch in pattern.chars() {
        match ch {
            '*' => out.push('%'),
            '%' | '_' | '\\' => {
                out.push('\\');
                out.push(ch);
            }
            _ => out.push(ch),
        }
    }
    out
}

#[cfg(test)]
impl PolicyRules {
    /// A single owner-key rule built directly, bypassing JSON validation so
    /// tests can pin synthetic keys that are not real Ed25519 points.
    pub(crate) fn test_owner(key: [u8; 32]) -> PolicyRules {
        PolicyRules::test_rules(vec![PolicyRule::test_rule(
            vec![key],
            Vec::new(),
            Vec::new(),
        )])
    }

    /// Arbitrary rules built directly, bypassing JSON validation.
    pub(crate) fn test_rules(rules: Vec<PolicyRule>) -> PolicyRules {
        PolicyRules { rules }
    }
}

#[cfg(test)]
impl PolicyRule {
    pub(crate) fn test_rule(
        owners: Vec<[u8; 32]>,
        collections: Vec<String>,
        labels: Vec<String>,
    ) -> PolicyRule {
        PolicyRule {
            owners,
            collections: collections.iter().map(|p| compile_pattern(p)).collect(),
            labels: labels.iter().map(|p| compile_pattern(p)).collect(),
            ..PolicyRule::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Fixed Unix time for deterministic age bounds.
    const NOW: i64 = 2_000_000_000;

    fn key_hex(seed: u8) -> String {
        let sk = ed25519_dalek::SigningKey::from_bytes(&[seed; 32]);
        hex::encode(sk.verifying_key().to_bytes())
    }

    fn key_bytes(seed: u8) -> [u8; 32] {
        hex::decode(key_hex(seed)).unwrap().try_into().unwrap()
    }

    #[test]
    fn absent_and_blank_mean_no_rules() {
        assert!(PolicyRules::resolve(None, "POLICY").is_empty());
        assert!(PolicyRules::resolve(Some(String::new()), "POLICY").is_empty());
        assert!(PolicyRules::resolve(Some("  ".into()), "POLICY").is_empty());
        assert!(PolicyRules::parse("{}").unwrap().is_empty());
    }

    #[test]
    fn parse_owner_collection_and_labels() {
        let rules = PolicyRules::parse(
            &r#"{"rules":[{"owner":["ed25519:<hex>"],"collection":["notes"],"labels":["keep"]},{"collection":["archive/*"]}]}"#
                .replace("<hex>", &key_hex(1)),
        )
        .unwrap();
        assert_eq!(rules.rule_count(), 2);
        let first = &rules.rules[0];
        assert_eq!(first.owners, vec![key_bytes(1)]);
        assert_eq!(first.collections, vec!["notes"]);
        assert_eq!(first.labels, vec!["keep"]);
        assert_eq!(rules.rules[1].collections, vec!["archive/%"]);
        assert!(rules.rules[1].owners.is_empty() && rules.rules[1].labels.is_empty());
    }

    #[test]
    fn wildcard_promotes_the_field() {
        let rules = PolicyRules::parse(
            r#"{"rules":[{"owner":["*"],"collection":["a*","*"],"labels":["keep","*"]}]}"#,
        )
        .unwrap();
        let rule = &rules.rules[0];
        assert!(rule.owners.is_empty());
        assert!(rule.collections.is_empty()); // an explicit `*` swallows the other arms
        assert!(rule.labels.is_empty());
    }

    #[test]
    fn negation_fields_parse_and_render() {
        let rules = PolicyRules::parse(&format!(
            r#"{{"rules":[
                {{"collection":["journal/*"],"not_collection":["journal/tmp/*"]}},
                {{"not_owner":["ed25519:{key}"],"not_labels":["secret*","tmp"]}}
            ]}}"#,
            key = key_hex(4)
        ))
        .unwrap();
        let first = &rules.rules[0];
        assert_eq!(first.collections, vec!["journal/%"]);
        assert_eq!(first.not_collections, vec!["journal/tmp/%"]);
        assert!(first.owners.is_empty() && first.labels.is_empty());
        let second = &rules.rules[1];
        assert_eq!(second.not_owners, vec![key_bytes(4)]);
        assert_eq!(second.not_labels, vec!["secret%", "tmp"]);

        // `*` would exclude every record: refused in each negated field.
        for field in ["not_owner", "not_collection", "not_labels"] {
            let payload = format!(r#"{{"rules":[{{"{field}":["*"]}}]}}"#);
            let e = PolicyRules::parse(&payload).unwrap_err();
            assert!(e.contains("must not be `*`"), "{field}: {e}");
        }

        // An empty list is a no-op, not a wildcard and not an exclusion.
        let empty = PolicyRules::parse(
            r#"{"rules":[{"not_owner":[],"not_collection":[],"not_labels":[]}]}"#,
        )
        .unwrap();
        assert!(empty.matches_everything());
        assert!(empty.rules[0].not_owners.is_empty());
        assert!(empty.rules[0].not_collections.is_empty());
        assert!(empty.rules[0].not_labels.is_empty());
    }

    #[test]
    fn empty_rules_array_and_wildcard_everything() {
        assert!(PolicyRules::parse(r#"{"rules":[]}"#).unwrap().is_empty());
        let everything = PolicyRules::parse(r#"{"rules":[{},{},{}]}"#).unwrap();
        assert_eq!(everything.rule_count(), 3);
        assert!(everything.rule_clause("e", false, 1, NOW).is_some());
        assert!(everything.matches_everything());
    }

    #[test]
    fn rejects_malformed_values() {
        assert!(PolicyRules::parse("not json").is_err());
        assert!(PolicyRules::parse(r#"[1,2]"#).is_err());
        assert!(PolicyRules::parse(r#"{"rules":{}}"#).is_err());
        assert!(PolicyRules::parse(r#"{"rules":[{"unknown":[]}]}"#).is_err());
        assert!(PolicyRules::parse(r#"{"unknown":[],"rules":[]}"#).is_err());
        assert!(PolicyRules::parse(r#"{"rules":[{"collection":"notes"}]}"#).is_err());
        assert!(PolicyRules::parse(r#"{"rules":[{"owner":"*"}]}"#).is_err());
        assert!(PolicyRules::parse(r#"{"rules":[{"owner":["abc"]}]}"#).is_err());
        assert!(PolicyRules::parse(r#"{"rules":[{"owner":[""]}]}"#).is_err());
        assert!(PolicyRules::parse(r#"{"rules":[{"collection":[""]}]}"#).is_err());
        // Not a valid Ed25519 point.
        let invalid = (0u8..=255)
            .map(|b| [b; 32])
            .find(|k| ed25519_dalek::VerifyingKey::from_bytes(k).is_err())
            .unwrap();
        let payload = format!(r#"{{"rules":[{{"owner":["{}"]}}]}}"#, hex::encode(invalid));
        assert!(PolicyRules::parse(&payload).is_err());
        // Bare 64-hex is not accepted; the `ed25519:` prefix is required.
        assert!(
            PolicyRules::parse(&format!(r#"{{"rules":[{{"owner":["{}"]}}]}}"#, key_hex(3)))
                .is_err()
        );
    }

    #[test]
    fn caps_on_rules_values_and_pattern_bytes() {
        let too_long = PolicyRules::parse(&format!(
            r#"{{"rules":[{{"collection":["a*","{}"]}}]}}"#,
            "b".repeat(MAX_PATTERN_BYTES + 1)
        ))
        .unwrap_err();
        assert!(too_long.contains("exceeds"), "{too_long}");

        let make_list = |n: usize| {
            (1..=n)
                .map(|i| format!(r#""l{i}""#))
                .collect::<Vec<_>>()
                .join(",")
        };
        let too_many_values = format!(r#"{{"rules":[{{"labels":[{mk}]}}]}}"#, mk = make_list(33));
        let e = PolicyRules::parse(&too_many_values).unwrap_err();
        assert!(e.contains("more than"), "{e}");

        let max_list = format!(r#"{{"rules":[{{"labels":[{mk}]}}]}}"#, mk = make_list(32));
        assert!(PolicyRules::parse(&max_list).is_ok());

        let rank = |i: usize| format!(r#"{{"collection":["c{i}"]}}"#);
        let too_many_rules = format!(
            r#"{{"rules":[{rules}]}}"#,
            rules = (0..MAX_POLICY_RULES + 1)
                .map(rank)
                .collect::<Vec<_>>()
                .join(",")
        );
        let e = PolicyRules::parse(&too_many_rules).unwrap_err();
        assert!(e.contains("more than"), "{e}");

        // 32 owner keys pass, 33 refuse.
        let owner_list = |n: usize| {
            (0u8..n as u8)
                .map(key_hex)
                .map(|k| format!(r#""ed25519:{k}""#))
                .collect::<Vec<_>>()
                .join(",")
        };
        let too_many_owners = format!(r#"{{"rules":[{{"owner":[{}]}}]}}"#, owner_list(33));
        let e = PolicyRules::parse(&too_many_owners).unwrap_err();
        assert!(e.contains("more than"), "{e}");

        let max_owners = format!(r#"{{"rules":[{{"owner":[{}]}}]}}"#, owner_list(32));
        assert_eq!(PolicyRules::parse(&max_owners).unwrap().rule_count(), 1);
    }

    #[test]
    fn duplicate_values_collapse() {
        let rules = PolicyRules::parse(
            r#"{"rules":[{"collection":["notes","notes","not*"],"labels":["keep","keep"]}]}"#,
        )
        .unwrap();
        assert_eq!(rules.rules[0].collections.len(), 2);
        assert_eq!(rules.rules[0].labels.len(), 1);
    }

    #[test]
    fn clause_is_none_without_rules() {
        let empty = PolicyRules::default();
        assert!(empty.rule_clause("e", false, 1, NOW).is_none());
        assert!(empty.exclusion_where("e", NOW).is_none());
    }

    #[test]
    #[should_panic(expected = "POLICY")]
    fn malformed_policy_refuses_boot() {
        PolicyRules::resolve(Some("{rules[".into()), "POLICY");
    }

    #[test]
    fn matches_everything_only_when_all_fields_wildcard() {
        let n = PolicyRules::parse(r#"{"rules":[{"collection":["notes/*"]}]}"#).unwrap();
        assert!(!n.matches_everything());
        let y = PolicyRules::parse(r#"{"rules":[{"collection":["*"]}]}"#).unwrap();
        assert!(y.matches_everything());
    }

    #[test]
    fn numeric_bounds_parse_and_validate() {
        let rules = PolicyRules::parse(
            r#"{"rules":[{"min_size":1024,"max_size":50000,
                          "older_than_days":30,"newer_than_days":1,
                          "min_ttl_days":2,"max_ttl_days":7}]}"#,
        )
        .unwrap();
        let rule = &rules.rules[0];
        assert_eq!(rule.min_size, Some(1024));
        assert_eq!(rule.max_size, Some(50000));
        assert_eq!(rule.older_than_days, Some(30));
        assert_eq!(rule.newer_than_days, Some(1));
        assert_eq!(rule.min_ttl_days, Some(2));
        assert_eq!(rule.max_ttl_days, Some(7));
        assert!(!rules.matches_everything());

        // Type and sign are strict.
        for bad in [
            r#"{"min_size":0}"#,
            r#"{"min_size":-1}"#,
            r#"{"max_size":1.5}"#,
            r#"{"older_than_days":"30"}"#,
            r#"{"newer_than_days":null}"#,
            r#"{"min_ttl_days":true}"#,
        ] {
            let payload = format!(r#"{{"rules":[{bad}]}}"#);
            assert!(PolicyRules::parse(&payload).is_err(), "{bad}");
        }

        // Inverted pairs refuse boot.
        for bad in [
            r#"{"min_size":10,"max_size":5}"#,
            r#"{"min_ttl_days":10,"max_ttl_days":5}"#,
            // newer_than_days is the minimum age, older_than_days the maximum.
            r#"{"newer_than_days":10,"older_than_days":5}"#,
        ] {
            let payload = format!(r#"{{"rules":[{bad}]}}"#);
            let e = PolicyRules::parse(&payload).unwrap_err();
            assert!(e.contains("must be <="), "{bad}: {e}");
        }

        // Caps: the envelope and TTL limits of the protocol.
        assert!(PolicyRules::parse(r#"{"rules":[{"min_size":100001}]}"#).is_err());
        assert!(PolicyRules::parse(r#"{"rules":[{"older_than_days":401}]}"#).is_err());
        assert!(PolicyRules::parse(r#"{"rules":[{"min_size":100000}]}"#).is_ok());
        assert!(PolicyRules::parse(r#"{"rules":[{"older_than_days":400}]}"#).is_ok());
    }

    #[test]
    fn numeric_semantics_in_sql() {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        c.execute_batch(
            "CREATE TABLE events (
                 id INTEGER PRIMARY KEY,
                 size INTEGER NOT NULL,
                 created_at INTEGER NOT NULL,
                 expires_at INTEGER NOT NULL
             );",
        )
        .unwrap();
        let day = 86400;
        // (id, size, age in days, original TTL in days)
        let rows = [
            (1, 1000, 10, 5),
            (2, 5000, 40, 30),
            (3, 2000, 2, 400),
            (4, 100, 30, 10), // exact 30-day boundary
        ];
        {
            let mut ins = c
                .prepare(
                    "INSERT INTO events (id, size, created_at, expires_at) VALUES (?1, ?2, ?3, ?4)",
                )
                .unwrap();
            for (id, size, age_days, ttl_days) in rows {
                let created = NOW - age_days * day;
                ins.execute(rusqlite::params![
                    id,
                    size,
                    created,
                    created + ttl_days * day
                ])
                .unwrap();
            }
        }
        let ids = |rules: &PolicyRules| -> Vec<i64> {
            let (frag, params) = rules.rule_clause("e", false, 1, NOW).unwrap();
            let mut stmt = c
                .prepare(&format!(
                    "SELECT id FROM events e WHERE ({frag}) ORDER BY id"
                ))
                .unwrap();
            stmt.query_map(rusqlite::params_from_iter(params.iter()), |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<i64>>>()
                .unwrap()
        };
        let parse = |json: &str| PolicyRules::parse(json).unwrap();

        assert_eq!(ids(&parse(r#"{"rules":[{"min_size":2000}]}"#)), vec![2, 3]);
        assert_eq!(ids(&parse(r#"{"rules":[{"max_size":1000}]}"#)), vec![1, 4]);
        // Boundaries are inclusive.
        assert_eq!(
            ids(&parse(r#"{"rules":[{"older_than_days":30}]}"#)),
            vec![2, 4]
        );
        assert_eq!(
            ids(&parse(r#"{"rules":[{"newer_than_days":10}]}"#)),
            vec![1, 3]
        );
        assert_eq!(
            ids(&parse(
                r#"{"rules":[{"min_ttl_days":10,"max_ttl_days":30}]}"#
            )),
            vec![2, 4]
        );
        // Bounds AND together.
        assert_eq!(
            ids(&parse(
                r#"{"rules":[{"min_size":1000,"older_than_days":20}]}"#
            )),
            vec![2]
        );
    }

    #[test]
    fn sql_clause_orders_numeric_params_after_identity() {
        let rules = PolicyRules::parse(&format!(
            r#"{{"rules":[{{"owner":["ed25519:{k}"],"min_size":10,"max_size":20,
                          "older_than_days":3,"newer_than_days":2,
                          "min_ttl_days":1,"max_ttl_days":5}}]}}"#,
            k = key_hex(6)
        ))
        .unwrap();
        let (frag, params) = rules.rule_clause("e", true, 5, NOW).unwrap();
        assert!(frag.contains("e.owner IN (?5)"), "{frag}");
        assert!(frag.contains("e.size >= ?6"), "{frag}");
        assert!(frag.contains("e.size <= ?7"), "{frag}");
        assert!(frag.contains("e.created_at <= ?8"), "{frag}");
        assert!(frag.contains("e.created_at >= ?9"), "{frag}");
        assert!(
            frag.contains("(e.expires_at - e.created_at) >= ?10"),
            "{frag}"
        );
        assert!(
            frag.contains("(e.expires_at - e.created_at) <= ?11"),
            "{frag}"
        );
        assert_eq!(params.len(), 7);
        // Age thresholds are bound relative to `now`, not computed in SQL.
        assert_eq!(params[3], rusqlite::types::Value::Integer(NOW - 3 * 86400));
        assert_eq!(params[4], rusqlite::types::Value::Integer(NOW - 2 * 86400));
        assert_eq!(params[6], rusqlite::types::Value::Integer(5 * 86400));
    }

    #[test]
    fn like_pattern_neutralizes_meta_but_keeps_star() {
        use super::compile_pattern;
        assert_eq!(compile_pattern("notes/*"), "notes/%");
        assert_eq!(compile_pattern(r"a%b_c\de?f[gh]"), r"a\%b\_c\\de?f[gh]");
        assert_eq!(compile_pattern("*"), "%");
    }

    #[test]
    fn like_escape_supported_by_bundled_sqlite() {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        c.pragma_update(None, "case_sensitive_like", true).ok();
        // `*` is the wildcard.
        let yes: i64 = c
            .query_row("SELECT 'abc' LIKE 'a%' ESCAPE '\\'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(yes, 1);
        // A backslash-escaped `%` is a literal.
        let no: i64 = c
            .query_row("SELECT 'abc' LIKE 'a\\%' ESCAPE '\\'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(no, 0);
        // Case-sensitive under the pragma.
        let mixed: i64 = c
            .query_row("SELECT 'KeEp' LIKE 'keep' ESCAPE '\\'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mixed, 0);
    }

    #[test]
    fn sql_clause_orders_params_owner_collection_labels_then_negations() {
        let rules = PolicyRules::parse(&format!(
            r#"{{"rules":[{{"owner":["ed25519:{k1}"],"collection":["notes/*"],"labels":["keep"],
                          "not_owner":["ed25519:{k2}"],"not_collection":["notes/tmp/*"],
                          "not_labels":["drop*"]}}]}}"#,
            k1 = key_hex(2),
            k2 = key_hex(3)
        ))
        .unwrap();
        let (frag, params) = rules.rule_clause("e", true, 5, NOW).unwrap();
        assert!(frag.contains("e.owner IN (?5)"), "{frag}");
        assert!(
            frag.contains(r#"e.collection LIKE ?6 ESCAPE '\'"#),
            "{frag}"
        );
        assert!(
            frag.contains("labels lbl WHERE lbl.event_id = e.id"),
            "{frag}"
        );
        assert!(frag.contains(r#"lbl.label LIKE ?7 ESCAPE '\'"#), "{frag}");
        assert!(frag.contains("e.owner NOT IN (?8)"), "{frag}");
        assert!(
            frag.contains(r#"NOT (e.collection LIKE ?9 ESCAPE '\')"#),
            "{frag}"
        );
        assert!(
            frag.contains(r#"NOT EXISTS (SELECT 1 FROM labels lbl WHERE lbl.event_id = e.id AND (lbl.label LIKE ?10 ESCAPE '\'))"#),
            "{frag}"
        );
        assert_eq!(params.len(), 6);
    }

    #[test]
    fn negation_semantics_in_sql() {
        let c = rusqlite::Connection::open_in_memory().unwrap();
        c.pragma_update(None, "case_sensitive_like", true).ok();
        c.execute_batch(
            "CREATE TABLE events (id INTEGER PRIMARY KEY, owner BLOB NOT NULL, collection TEXT NOT NULL);
             CREATE TABLE labels (event_id INTEGER NOT NULL, label TEXT NOT NULL);",
        )
        .unwrap();
        let a = key_bytes(10);
        let b = key_bytes(11);
        {
            let mut ins = c
                .prepare("INSERT INTO events (id, owner, collection) VALUES (?1, ?2, ?3)")
                .unwrap();
            ins.execute(rusqlite::params![1, a.as_slice(), "journal/a"])
                .unwrap();
            ins.execute(rusqlite::params![2, a.as_slice(), "journal/tmp/x"])
                .unwrap();
            ins.execute(rusqlite::params![3, b.as_slice(), "journal/a"])
                .unwrap();
            ins.execute(rusqlite::params![4, b.as_slice(), "notes"])
                .unwrap();
        }
        {
            let mut ins = c
                .prepare("INSERT INTO labels (event_id, label) VALUES (?1, ?2)")
                .unwrap();
            for (id, label) in [(1, "keep"), (2, "keep"), (3, "secret"), (3, "tmp")] {
                ins.execute(rusqlite::params![id, label]).unwrap();
            }
        }
        let ids = |rules: PolicyRules| -> Vec<i64> {
            let (frag, params) = rules.rule_clause("e", false, 1, NOW).unwrap();
            let mut stmt = c
                .prepare(&format!(
                    "SELECT id FROM events e WHERE ({frag}) ORDER BY id"
                ))
                .unwrap();
            stmt.query_map(rusqlite::params_from_iter(params.iter()), |r| r.get(0))
                .unwrap()
                .collect::<rusqlite::Result<Vec<i64>>>()
                .unwrap()
        };

        // Everything under journal/ except journal/tmp/.
        let scoped = PolicyRules::parse(
            r#"{"rules":[{"collection":["journal/*"],"not_collection":["journal/tmp/*"]}]}"#,
        )
        .unwrap();
        assert_eq!(ids(scoped), vec![1, 3]);

        // The event must own no label matching any pattern.
        let unlabeled =
            PolicyRules::parse(r#"{"rules":[{"not_labels":["secret*","tmp"]}]}"#).unwrap();
        assert_eq!(ids(unlabeled), vec![1, 2, 4]);

        // Excluded owner.
        let owner = PolicyRules::parse(&format!(
            r#"{{"rules":[{{"not_owner":["ed25519:{}"]}}]}}"#,
            hex::encode(b)
        ))
        .unwrap();
        assert_eq!(ids(owner), vec![1, 2]);

        // Positive and negative fields AND.
        let both = PolicyRules::parse(&format!(
            r#"{{"rules":[{{"collection":["journal/*"],"not_collection":["journal/tmp/*"],
                            "not_owner":["ed25519:{}"]}}]}}"#,
            hex::encode(b)
        ))
        .unwrap();
        assert_eq!(ids(both), vec![1]);
    }
}
