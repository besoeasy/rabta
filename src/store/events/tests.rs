use super::*;

use crate::db::MAX_TTL_SECONDS;
use crate::types::{BlobHash, EventId, OwnerKey, Timestamp};
use serde_json::Value;

fn test_event(id_byte: u8) -> ParsedEvent {
    ParsedEvent {
        id: EventId::new([id_byte; 32]),
        owner: OwnerKey::new([7u8; 32]),
        collection: "test".into(),
        created_at: Timestamp::new(1),
        expires_at: Timestamp::new(9_999_999_999),
        labels: vec!["team".into()],
        blobs: vec![],
        served_bytes: br#"{"collection":"test"}"#.to_vec(),
        size: 21,
    }
}

#[test]
fn duplicate_reinsert_is_idempotent() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    let ev = test_event(1);
    assert!(insert_event(&c, &ev).unwrap());
    assert!(
        !insert_event(&c, &ev).unwrap(),
        "duplicate wrote a second row"
    );
    let rows: i64 = c
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 1);
    assert_eq!(crate::db::live_bytes(&c), (ev.size as i64, 0));
}

#[test]
fn committed_event_version_tracks_changes() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();
    assert_eq!(committed_event_version(&c).unwrap(), 0);

    let ev = test_event(2);
    assert!(insert_event(&c, &ev).unwrap());
    assert_eq!(committed_event_version(&c).unwrap(), 1);

    // A duplicate is not a change.
    assert!(!insert_event(&c, &ev).unwrap());
    assert_eq!(committed_event_version(&c).unwrap(), 1);

    delete_events(&c, &[ev.id]).unwrap();
    assert_eq!(committed_event_version(&c).unwrap(), 2);
}

#[test]
fn time_range_predicate_bounds_count() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    let insert = |id: u8, created: i64, expires: i64| {
        c.execute(
            "INSERT INTO events(id,owner,collection,created_at,expires_at,data,size)
             VALUES (?1,?2,'chat',?3,?4,x'7b7d',2)",
            rusqlite::params![&[id; 32][..], &[9u8; 32], created, expires],
        )
        .unwrap();
    };
    insert(1, 100, 9_999_999_999);
    insert(2, 200, 9_999_999_999);
    insert(3, 300, 9_999_999_999);
    insert(4, 200, 0); // already expired

    let filters = |created_at: TimeRange| ListFilters {
        collection: Some("chat".into()),
        created_at,
        ..Default::default()
    };
    let now = 0;
    let count = |f: &ListFilters| -> i64 {
        let (pred, binds) = build_predicate(f, now);
        run_count(&c, &pred, &binds).unwrap()
    };

    assert_eq!(
        count(&filters(Default::default())),
        3,
        "expired row counted"
    );
    // [gte, lt): bucket boundaries never overlap.
    assert_eq!(
        count(&filters(TimeRange {
            gte: Some(Timestamp::new(100)),
            lt: Some(Timestamp::new(200))
        })),
        1
    );
    assert_eq!(
        count(&filters(TimeRange {
            gte: Some(Timestamp::new(200)),
            lt: None
        })),
        2
    );
    assert_eq!(
        count(&filters(TimeRange {
            gte: None,
            lt: Some(Timestamp::new(200))
        })),
        1
    );
    assert_eq!(
        count(&filters(TimeRange {
            gte: Some(Timestamp::new(400)),
            lt: Some(Timestamp::new(500))
        })),
        0
    );
}

#[test]
fn collection_glob_predicate_matches_subtrees() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    for (i, col) in ["chat/room-42", "chat/room-43", "sensor/temp-east"]
        .iter()
        .enumerate()
    {
        c.execute(
            "INSERT INTO events(id,owner,collection,created_at,expires_at,data,size)
             VALUES (?1,?2,?3,10,9999999999,x'7b7d',2)",
            rusqlite::params![&[i as u8 + 1; 32][..], &[9u8; 32], col],
        )
        .unwrap();
    }

    let count = |pat: &str| -> i64 {
        let f = ListFilters {
            collection_glob: Some(pat.into()),
            ..Default::default()
        };
        let (pred, binds) = build_predicate(&f, 0);
        run_count(&c, &pred, &binds).unwrap()
    };

    // Subtree: `*` matches zero or more chars after the literal prefix.
    assert_eq!(count("chat/*"), 2);
    // Mid-pattern: literal prefix still bounds the scan.
    assert_eq!(count("chat/room-4?"), 2);
    assert_eq!(count("sens*r/*"), 1);
    // Meta-free pattern is a plain equality; no such row.
    assert_eq!(count("chat/room-4"), 0);
    assert_eq!(count("chat/room-42"), 1);
    assert_eq!(count("chat"), 0);
    // Leading metacharacters drop the index bounds but the count holds.
    assert_eq!(count("*"), 3);
    assert_eq!(count("?hat/*"), 2);
}

#[test]
fn blob_reference_controls_blob_expiry() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    let stored_at = 1_700_000_000i64;
    let hash = [0xabu8; 32];
    let hash_typed = BlobHash::new(hash);
    let unclaimed = stored_at + crate::db::BLOB_UNCLAIMED_TTL_SECONDS;
    c.execute(
        "INSERT INTO blobs(hash, size, stored_at, expires_at)
         VALUES (?1, 4, ?2, ?3)",
        rusqlite::params![&hash[..], stored_at, unclaimed],
    )
    .unwrap();

    let expiry = |c: &rusqlite::Connection| -> i64 {
        c.query_row(
            "SELECT expires_at FROM blobs WHERE hash = ?1",
            [&hash[..]],
            |r| r.get(0),
        )
        .unwrap()
    };

    // A short event pulls the blob down to its own expiry.
    let mut short = test_event(3);
    short.expires_at = Timestamp::new(stored_at + 5_000);
    short.blobs = vec![hash_typed];
    assert!(insert_event(&c, &short).unwrap());
    assert_eq!(expiry(&c), stored_at + 5_000);

    // The longest-lived referencing event wins.
    let mut long = test_event(4);
    long.expires_at = Timestamp::new(stored_at + 9_000);
    long.blobs = vec![hash_typed];
    assert!(insert_event(&c, &long).unwrap());
    assert_eq!(expiry(&c), stored_at + 9_000);

    // Removing it falls back to the remaining event.
    delete_events(&c, &[long.id]).unwrap();
    assert_eq!(expiry(&c), stored_at + 5_000);

    // With no live references the 6-hour unclaimed window applies again.
    delete_events(&c, &[short.id]).unwrap();
    assert_eq!(expiry(&c), unclaimed);
    let refs: i64 = c
        .query_row("SELECT COUNT(*) FROM blob_refs", [], |r| r.get(0))
        .unwrap();
    assert_eq!(refs, 0, "deleted events left blob references behind");
}

#[test]
fn delete_events_skips_missing_ids_and_batch_rolls_back() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();
    let ev = test_event(1);
    assert!(insert_event(&c, &ev).unwrap());

    // Missing ids are skipped; present ones are deleted and counted.
    let (freed, deleted) = delete_events(&c, &[EventId::new([9u8; 32]), ev.id]).unwrap();
    assert_eq!(deleted, 1);
    assert_eq!(freed, ev.size as i64);
    let rows: i64 = c
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 0);

    // A failure mid-batch inside a caller transaction deletes nothing:
    // rolling back leaves the event row intact.
    assert!(insert_event(&c, &ev).unwrap());
    c.execute_batch(
        "CREATE TRIGGER fail_label_delete BEFORE DELETE ON labels
         BEGIN SELECT RAISE(ABORT, 'boom'); END;",
    )
    .unwrap();
    let tx = c.unchecked_transaction().unwrap();
    assert!(delete_events(&tx, &[ev.id]).is_err());
    drop(tx);
    assert!(event_exists(&c, &ev.id).unwrap());
}

#[test]
fn event_row_and_counters_roll_back_when_labels_fail() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();
    c.execute_batch(
        "CREATE TRIGGER fail_label BEFORE INSERT ON labels
         BEGIN SELECT RAISE(ABORT, 'boom'); END;",
    )
    .unwrap();

    let ev = test_event(2);
    // `insert_event` is a transaction body: the caller owns the boundary.
    let tx = c.unchecked_transaction().unwrap();
    assert!(insert_event(&tx, &ev).is_err());
    drop(tx); // roll back

    let rows: i64 = c
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 0, "partial event row survived a failed insert");
    assert_eq!(crate::db::live_bytes(&c), (0, 0));
}

#[test]
fn failed_admission_rolls_back_eviction() {
    let c = rusqlite::Connection::open_in_memory().unwrap();
    c.execute_batch(crate::db::SCHEMA).unwrap();

    let old_id = [1u8; 32];
    c.execute(
        "INSERT INTO events(id,owner,collection,created_at,expires_at,data,size)
         VALUES (?1,?2,'c',1,9999999999,x'7b7d',90)",
        rusqlite::params![&old_id[..], &[0u8; 32]],
    )
    .unwrap();
    crate::db::bump_counters(&c, 90, 0, 0).unwrap();

    let dir = std::env::temp_dir().join(format!(
        "rabta-admission-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = crate::config::Config::test_cfg(dir.clone(), 100);

    c.execute_batch(
        "CREATE TRIGGER fail_label BEFORE INSERT ON labels
         BEGIN SELECT RAISE(ABORT, 'boom'); END;",
    )
    .unwrap();

    let tx = c.unchecked_transaction().unwrap();
    crate::store::reaper::event_pressure_check(&tx, &cfg, 10).unwrap();
    let ev = test_event(2);
    assert!(insert_event(&tx, &ev).is_err());
    drop(tx); // rollback

    let old: i64 = c
        .query_row(
            "SELECT COUNT(*) FROM events WHERE id=?1",
            [&old_id[..]],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(old, 1, "eviction survived a failed admission");
    assert_eq!(crate::db::live_bytes(&c), (90, 0));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn ttl_subtraction_overflow_is_rejected_not_panicking() {
    let key = ed25519_dalek::SigningKey::from_bytes(&[7u8; 32]);
    let owner = format!("ed25519:{}", hex::encode(key.verifying_key().to_bytes()));
    let envelope = serde_json::json!({
        "id": "00".repeat(32),
        "sig": "00".repeat(64),
        "owner": owner,
        "collection": "test",
        "created_at": i64::MIN,
        "expires_at": i64::MAX,
        "data": {},
        "labels": [],
        "blobs": [],
    });
    let err = match parse_and_verify(&serde_json::to_vec(&envelope).unwrap(), 100) {
        Ok(_) => panic!("overflowing ttl was accepted"),
        Err(e) => e,
    };
    assert_eq!(err.code, "ttl_range");
}

fn signed_envelope(created_at: i64, expires_at: i64) -> Vec<u8> {
    signed_envelope_blobs(created_at, expires_at, &[])
}

fn signed_envelope_blobs(created_at: i64, expires_at: i64, blobs: &[String]) -> Vec<u8> {
    use ed25519_dalek::{Signer, SigningKey};
    use sha2::{Digest, Sha256};

    let key = SigningKey::from_bytes(&[7u8; 32]);
    let owner = format!("ed25519:{}", hex::encode(key.verifying_key().to_bytes()));
    let data = serde_json::json!({ "n": 1 });
    let canonical =
        crate::canon::digest_value("test", created_at, expires_at, &owner, &[], &data, blobs);
    let digest: [u8; 32] = Sha256::digest(crate::canon::canonical_value(&canonical)).into();
    let sig = key.sign(&digest);
    let envelope = serde_json::json!({
        "collection": "test",
        "created_at": created_at,
        "data": data,
        "expires_at": expires_at,
        "labels": [],
        "blobs": blobs,
        "owner": owner,
        "id": hex::encode(digest),
        "sig": hex::encode(sig.to_bytes()),
    });
    serde_json::to_vec(&envelope).unwrap()
}

/// Envelope with arbitrary `blobs` and otherwise-valid shape. Validation of
/// `blobs` runs before the digest, so the id/sig can stay dummy values.
fn envelope_with_blobs(blobs: Value) -> Vec<u8> {
    let now = 1_700_000_000;
    serde_json::to_vec(&serde_json::json!({
        "id": "00".repeat(32),
        "sig": "00".repeat(64),
        "owner": format!("ed25519:{}", "11".repeat(32)),
        "collection": "test",
        "created_at": now,
        "expires_at": now + 3600,
        "data": {},
        "labels": [],
        "blobs": blobs,
    }))
    .unwrap()
}

fn expect_bad_blobs(body: &[u8]) {
    let err = match parse_and_verify(body, 1_700_000_000) {
        Ok(_) => panic!("invalid blobs were accepted"),
        Err(e) => e,
    };
    assert_eq!(err.code, "bad_blobs", "unexpected error: {}", err.message);
}

#[test]
fn blobs_round_trip_in_order_and_are_digested() {
    let now = 1_700_000_000;
    let blobs = vec!["b".repeat(64), "a".repeat(64)];
    let body = signed_envelope_blobs(now, now + 3600, &blobs);

    let parsed = parse_and_verify(&body, now).expect("valid blobs were rejected");
    let served: Value = serde_json::from_slice(&parsed.served_bytes).unwrap();
    let served_blobs: Vec<String> = served["blobs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect();
    assert_eq!(served_blobs, blobs, "client order was not preserved");
    assert_eq!(served["id"].as_str().unwrap(), parsed.id.to_hex());
    assert_eq!(
        parsed.blobs.iter().map(|h| h.to_hex()).collect::<Vec<_>>(),
        blobs
    );
}

#[test]
fn blobs_reject_bad_shapes() {
    expect_bad_blobs(&envelope_with_blobs(serde_json::json!(
        (0..9).map(|i| format!("{i:064x}")).collect::<Vec<_>>()
    )));
    expect_bad_blobs(&envelope_with_blobs(serde_json::json!([
        "a".repeat(64),
        "a".repeat(64)
    ])));
    expect_bad_blobs(&envelope_with_blobs(serde_json::json!(["A".repeat(64)])));
    expect_bad_blobs(&envelope_with_blobs(serde_json::json!(["a".repeat(63)])));
    expect_bad_blobs(&envelope_with_blobs(serde_json::json!(["g".repeat(64)])));
    expect_bad_blobs(&envelope_with_blobs(serde_json::json!("a".repeat(64))));
    expect_bad_blobs(&envelope_with_blobs(serde_json::json!([1])));
}

#[test]
fn blobs_are_required() {
    let now = 1_700_000_000;
    let body = serde_json::to_vec(&serde_json::json!({
        "id": "00".repeat(32),
        "sig": "00".repeat(64),
        "owner": format!("ed25519:{}", "11".repeat(32)),
        "collection": "test",
        "created_at": now,
        "expires_at": now + 3600,
        "data": {},
        "labels": [],
    }))
    .unwrap();
    expect_bad_blobs(&body);
}

#[test]
fn empty_blobs_are_valid_and_present() {
    let now = 1_700_000_000;
    let body = signed_envelope(now, now + 3600);
    let parsed = parse_and_verify(&body, now).expect("valid envelope was rejected");
    assert!(parsed.blobs.is_empty());
    let served: Value = serde_json::from_slice(&parsed.served_bytes).unwrap();
    assert_eq!(served["blobs"], serde_json::json!([]));
}

#[test]
fn ttl_is_capped_at_400_days() {
    let now = 1_700_000_000;
    let max_ttl = now + MAX_TTL_SECONDS;

    // Exactly at the compiled-in cap: accepted.
    assert!(
        parse_and_verify(&signed_envelope(now, max_ttl), now).is_ok(),
        "ttl at the 400-day cap was rejected"
    );

    // One second past the cap, and far beyond it: rejected. No config
    // bypass exists — this gate is the only ingest path.
    for expires in [max_ttl + 1, now + 30 * 365 * 86400] {
        let err = match parse_and_verify(&signed_envelope(now, expires), now) {
            Ok(_) => panic!("ttl beyond the 400-day cap was accepted"),
            Err(e) => e,
        };
        assert_eq!(err.code, "ttl_range");
    }
}

#[test]
fn backdated_created_at_beyond_cap_is_rejected() {
    let now = 1_700_000_000;
    // Created a decade ago, expiring tomorrow: original TTL > 10 years, so
    // the 400-day cap rejects it even though its remaining life is one day.
    // (No backward compatibility: such events are not grandfathered.)
    let created = now - 10 * 365 * 86400;
    let err = match parse_and_verify(&signed_envelope(created, now + 86400), now) {
        Ok(_) => panic!("backdated event beyond the cap was accepted"),
        Err(e) => e,
    };
    assert_eq!(err.code, "ttl_range");

    // Backdated but within the cap is still accepted.
    let created = now - 86400;
    assert!(
        parse_and_verify(&signed_envelope(created, now + 86400), now).is_ok(),
        "backdated event within the cap was rejected"
    );
}

#[test]
fn past_expiry_is_rejected() {
    let now = 1_700_000_000;
    let err = match parse_and_verify(&signed_envelope(now - 7200, now - 3600), now) {
        Ok(_) => panic!("dead-on-arrival event was accepted"),
        Err(e) => e,
    };
    assert_eq!(err.code, "ttl_range");
}

#[test]
fn future_created_at_within_skew_is_accepted() {
    let now = 1_700_000_000;
    // Inclusive bound: exactly CLOCK_SKEW_SECS ahead is accepted.
    assert!(
        parse_and_verify(&signed_envelope(now + 60, now + 60 + 3600), now).is_ok(),
        "created_at exactly at the skew bound was rejected"
    );
}

#[test]
fn future_created_at_beyond_skew_is_rejected() {
    let now = 1_700_000_000;
    let err = match parse_and_verify(&signed_envelope(now + 61, now + 61 + 3600), now) {
        Ok(_) => panic!("created_at beyond the skew bound was accepted"),
        Err(e) => e,
    };
    assert_eq!(err.code, "ttl_range");
}

#[test]
fn past_expiry_within_skew_is_accepted() {
    let now = 1_700_000_000;
    // Inclusive bound: expiry exactly CLOCK_SKEW_SECS in the past, with a
    // TTL inside the window, is accepted at ingest (a client clock up to
    // 60s behind the server sent it while it was still live for them).
    assert!(
        parse_and_verify(&signed_envelope(now - 3600, now - 60), now).is_ok(),
        "expires_at exactly at the skew bound was rejected"
    );
}

#[test]
fn past_expiry_beyond_skew_is_rejected() {
    let now = 1_700_000_000;
    let err = match parse_and_verify(&signed_envelope(now - 3600, now - 61), now) {
        Ok(_) => panic!("expires_at beyond the skew bound was accepted"),
        Err(e) => e,
    };
    assert_eq!(err.code, "ttl_range");
}

#[test]
fn skew_bounds_do_not_bypass_min_ttl() {
    let now = 1_700_000_000;
    // Both bounds abused at once: created 60s ahead, expires 60s behind.
    // Each bound passes on its own, but the TTL is negative, so the TTL
    // window still rejects it.
    let err = match parse_and_verify(&signed_envelope(now + 60, now - 60), now) {
        Ok(_) => panic!("negative-TTL envelope within both skew bounds was accepted"),
        Err(e) => e,
    };
    assert_eq!(err.code, "ttl_range");
}
