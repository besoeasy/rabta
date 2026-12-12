//! Tests for policy parsing, matching and SQL clause building.

use super::*;

/// Fixed Unix time for deterministic age bounds.
const NOW: i64 = 2_000_000_000;

/// A single owner-key rule built directly, bypassing JSON validation so
/// tests can pin synthetic keys that are not real Ed25519 points.
impl PolicyRules {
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

impl PolicyRule {
    pub(crate) fn test_rule(
        owners: Vec<[u8; 32]>,
        collections: Vec<String>,
        labels: Vec<String>,
    ) -> PolicyRule {
        PolicyRule {
            owners: owners.into_iter().map(OwnerKey::new).collect(),
            collections: collections
                .iter()
                .map(|p| super::parse::compile_pattern(p))
                .collect(),
            labels: labels
                .iter()
                .map(|p| super::parse::compile_pattern(p))
                .collect(),
            ..PolicyRule::default()
        }
    }
}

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
    assert_eq!(first.owners, vec![OwnerKey::new(key_bytes(1))]);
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
    assert_eq!(second.not_owners, vec![OwnerKey::new(key_bytes(4))]);
    assert_eq!(second.not_labels, vec!["secret%", "tmp"]);

    // `*` would exclude every record: refused in each negated field.
    for field in ["not_owner", "not_collection", "not_labels"] {
        let payload = format!(r#"{{"rules":[{{"{field}":["*"]}}]}}"#);
        let e = PolicyRules::parse(&payload).unwrap_err();
        assert!(e.contains("must not be `*`"), "{field}: {e}");
    }

    // An empty list is a no-op, not a wildcard and not an exclusion.
    let empty =
        PolicyRules::parse(r#"{"rules":[{"not_owner":[],"not_collection":[],"not_labels":[]}]}"#)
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
        PolicyRules::parse(&format!(r#"{{"rules":[{{"owner":["{}"]}}]}}"#, key_hex(3))).is_err()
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

    // Caps: the envelope limit of the protocol, and the 400-day protocol
    // TTL cap on day bounds. POLICY never bypasses the cap, so a bound
    // above it could never match a valid event and refuses boot.
    assert!(PolicyRules::parse(r#"{"rules":[{"min_size":100001}]}"#).is_err());
    assert!(PolicyRules::parse(r#"{"rules":[{"older_than_days":401}]}"#).is_err());
    assert!(PolicyRules::parse(r#"{"rules":[{"min_ttl_days":401}]}"#).is_err());
    assert!(PolicyRules::parse(r#"{"rules":[{"min_size":100000}]}"#).is_ok());
    assert!(PolicyRules::parse(r#"{"rules":[{"older_than_days":400}]}"#).is_ok());
    let too_many_days = format!(
        r#"{{"rules":[{{"older_than_days":{}}}]}}"#,
        MAX_DAY_BOUND + 1
    );
    assert!(PolicyRules::parse(&too_many_days).is_err());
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
    use super::parse::compile_pattern;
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
    let unlabeled = PolicyRules::parse(r#"{"rules":[{"not_labels":["secret*","tmp"]}]}"#).unwrap();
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
