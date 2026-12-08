//! Policy-protection tests: eviction excludes configured rules, TTL does not.

use rusqlite::Connection;

use crate::db::Db;
use crate::store::policy::{PolicyRule, PolicyRules};

use super::super::{event_pressure_check, evict_pass, now, policy_bytes, sweep_once};
use super::{insert_blob_ref, insert_event, insert_event_in, temp_dir, test_cfg};

#[tokio::test]
async fn protected_events_survive_pressure_eviction() {
    let dir = temp_dir("reaper-whitelist-keep");
    let db = Db::open(&dir);
    let pinned = [0x55u8; 32];

    let mut cfg = test_cfg(&dir);
    cfg.policy = PolicyRules::test_owner(pinned);

    db.write(move |c| -> rusqlite::Result<()> {
        for i in 1..=3u8 {
            insert_event(c, i, [0u8; 32], 30, 9_999_999_999);
        }
        insert_event(c, 9, pinned, 30, 9_999_999_999);
        crate::db::bump_counters(c, 120, 0, 0)
    })
    .await
    .unwrap();

    let cfg_evict = cfg.clone();
    db.write(move |c| evict_pass(c, &cfg_evict)).await.unwrap();

    let (pinned_rows, used) = db
        .read(move |c| {
            let rows: i64 = c
                .query_row(
                    "SELECT COUNT(*) FROM events WHERE owner = ?1",
                    [&pinned[..]],
                    |r| r.get(0),
                )
                .unwrap();
            (rows, crate::db::used_bytes(c))
        })
        .await;
    assert_eq!(pinned_rows, 1, "the protected event was evicted");
    assert!(
        used <= cfg.watermark_bytes() as i64,
        "eviction left {used}, watermark {}",
        cfg.watermark_bytes()
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn protected_events_still_expire_on_ttl() {
    let dir = temp_dir("reaper-whitelist-ttl");
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    let pinned = [0x55u8; 32];
    insert_event(&c, 9, pinned, 30, now() - 1);
    crate::db::bump_counters(&c, 30, 0, 0).unwrap();

    let mut cfg = test_cfg(&dir);
    cfg.policy = PolicyRules::test_owner(pinned);

    let out = sweep_once(&c, &cfg).unwrap();
    assert_eq!(
        out.events_evicted, 1,
        "TTL must still apply to protected records"
    );
    let remaining: i64 = c
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(remaining, 0);

    let _ = std::fs::remove_dir_all(&dir);
}

/// A `collection: ["arch*"]` rule protects `archive/*` events only.
#[tokio::test]
async fn collection_glob_rule_protects_matching_events() {
    let dir = temp_dir("reaper-policy-collection");
    let db = Db::open(&dir);
    let mut cfg = test_cfg(&dir);
    cfg.policy = PolicyRules::test_rules(vec![PolicyRule::test_rule(
        Vec::new(),
        vec!["arch*".into()],
        Vec::new(),
    )]);

    let pinned = [0x55u8; 32];
    db.write(move |c| -> rusqlite::Result<()> {
        insert_event_in(c, 1, [0u8; 32], "notes", 40, 9_999_999_999, &[]);
        insert_event_in(c, 2, [0u8; 32], "other", 40, 9_999_999_999, &[]);
        insert_event_in(c, 3, pinned, "archive/a/b", 30, 9_999_999_999, &[]);
        crate::db::bump_counters(c, 110, 0, 0)
    })
    .await
    .unwrap();

    let cfg_evict = cfg.clone();
    db.write(move |c| evict_pass(c, &cfg_evict)).await.unwrap();

    let (archive_left, notes_left) = db
        .read(move |c| {
            let in_c = |col: &str| -> i64 {
                c.query_row(
                    "SELECT COUNT(*) FROM events WHERE collection = ?1",
                    [col],
                    |r| r.get(0),
                )
                .unwrap()
            };
            (in_c("archive/a/b"), in_c("notes"))
        })
        .await;
    assert_eq!(
        archive_left, 1,
        "the collection rule did not protect archive/*"
    );
    assert_eq!(notes_left, 0, "unprotected events escaped eviction");

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A `labels: ["keep"]` rule protects every event carrying that label.
#[tokio::test]
async fn label_rule_protects_matching_events() {
    let dir = temp_dir("reaper-policy-label");
    let db = Db::open(&dir);
    let mut cfg = test_cfg(&dir);
    cfg.policy = PolicyRules::test_rules(vec![PolicyRule::test_rule(
        Vec::new(),
        Vec::new(),
        vec!["keep*".into()],
    )]);

    db.write(move |c| -> rusqlite::Result<()> {
        insert_event_in(c, 1, [0u8; 32], "c", 30, 9_999_999_999, &[]);
        insert_event_in(c, 2, [0u8; 32], "c", 30, 9_999_999_999, &["keep"]);
        insert_event_in(c, 3, [0u8; 32], "c", 30, 9_999_999_999, &["keeper"]); // glob arm
        insert_event_in(c, 4, [0u8; 32], "c", 30, 9_999_999_999, &["other"]);
        crate::db::bump_counters(c, 120, 0, 0)
    })
    .await
    .unwrap();

    let cfg_evict = cfg.clone();
    db.write(move |c| evict_pass(c, &cfg_evict)).await.unwrap();

    let keepers: i64 = db
        .read(move |c| {
            c.query_row(
                "SELECT COUNT(*) FROM events e
                  WHERE EXISTS (SELECT 1 FROM labels l WHERE l.event_id = e.id
                                AND l.label IN ('keep', 'keeper'))",
                [],
                |r| r.get(0),
            )
            .unwrap()
        })
        .await;
    assert_eq!(
        keepers, 2,
        "label-rule events were not both protected by the glob"
    );

    drop(db);
    let _ = std::fs::remove_dir_all(&dir);
}

/// `policy_bytes` sums policy-exempt envelopes and each claimed blob once.
#[test]
fn policy_bytes_counts_envelopes_and_claimed_blobs() {
    let dir = temp_dir("reaper-policy-bytes");
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    let pinned = [0x55u8; 32];
    insert_event(&c, 9, pinned, 30, 9_999_999_999);
    insert_blob_ref(&c, 1, 9, 100);
    insert_event(&c, 2, [0u8; 32], 50, 9_999_999_999);
    insert_blob_ref(&c, 3, 2, 70);

    let mut cfg = test_cfg(&dir);
    cfg.policy = PolicyRules::test_owner(pinned);

    let (events, blobs) = policy_bytes(&c, &cfg);
    assert_eq!(events, 30);
    assert_eq!(blobs, 100);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn protected_only_store_refuses_new_writes() {
    let dir = temp_dir("reaper-whitelist-full");
    let c = Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    // 99 of the 100-byte budget, all protected: the incoming write
    // crosses the admission line and nothing evictable remains.
    let pinned = [0x55u8; 32];
    for i in 1..=3u8 {
        insert_event(&c, i, pinned, 33, 9_999_999_999);
    }
    crate::db::bump_counters(&c, 99, 0, 0).unwrap();

    let mut cfg = test_cfg(&dir);
    cfg.policy = PolicyRules::test_owner(pinned);

    assert!(
        event_pressure_check(&c, &cfg, 10).is_err(),
        "a protected-only store must refuse rather than evict pinned data"
    );
    let remaining: i64 = c
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        remaining, 3,
        "protected events were deleted to admit a write"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
