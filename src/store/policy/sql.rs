//! SQL clause building for policy rules.

use super::{PolicyRule, PolicyRules, SECONDS_PER_DAY};

impl PolicyRules {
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
                params.push(rusqlite::types::Value::Blob(k.as_bytes().to_vec()));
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
                params.push(rusqlite::types::Value::Blob(k.as_bytes().to_vec()));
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
