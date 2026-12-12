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

mod parse;
mod sql;

#[cfg(test)]
mod tests;

use crate::types::OwnerKey;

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
/// Maximum value of a day bound, derived from the protocol's compiled-in
/// maximum TTL: no valid event lives longer than this, so a larger bound
/// could never match (and absurd values could overflow the SQL
/// arithmetic) — either refuses boot. POLICY matches within the cap; it
/// can never bypass it.
const MAX_DAY_BOUND: i64 = crate::db::MAX_TTL_SECONDS / SECONDS_PER_DAY;

/// One rule: every field present must match. A positive field's list matches
/// when at least one pattern matches; a negated field's list matches when none
/// does. An omitted or empty list is a no-op (for positive fields that means
/// "matches anything"), as is a literal `*` in a positive field.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PolicyRule {
    /// Exact owner keys; empty when the field is a wildcard.
    owners: Vec<OwnerKey>,
    /// Collection glob patterns for `LIKE` matching (`*` is the only
    /// wildcard); compiled to LIKE patterns at parse time.
    collections: Vec<String>,
    /// Label glob patterns matched against any of the event's labels.
    labels: Vec<String>,
    /// Exact owner keys to exclude.
    not_owners: Vec<OwnerKey>,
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
}
