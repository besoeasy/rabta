//! Parsing and validation of the `POLICY` JSON value.

use serde_json::Value as Json;

use super::{
    MAX_DAY_BOUND, MAX_FIELD_VALUES, MAX_PATTERN_BYTES, MAX_POLICY_RULES, MAX_SIZE_BOUND,
    PolicyRule, PolicyRules,
};
use crate::types::OwnerKey;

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
) -> Result<Vec<OwnerKey>, String> {
    let Some(raw) = raw else {
        return Ok(Vec::new());
    };
    let list = raw
        .as_array()
        .ok_or(format!("`{field}` must be an array of strings"))?;
    let mut seen: Vec<OwnerKey> = Vec::new();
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
        let key: OwnerKey = s.parse().map_err(|_| {
            if s.starts_with("ed25519:") {
                format!("`{field}[{i}]` = `{s}`: expected `ed25519:` followed by 64 hex characters")
            } else {
                format!("`{field}[{i}]` = `{s}`: keys must use the `ed25519:<64 hex>` form")
            }
        })?;
        ed25519_dalek::VerifyingKey::from_bytes(key.as_bytes())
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
pub(super) fn compile_pattern(pattern: &str) -> String {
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
