use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use ed25519_dalek::{Signer, SigningKey};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

use super::Connection;
use super::count::{CountQuery, EventsCountGetParams, count_get, count_inner};
use super::etag::parse_list_etag;
use super::list::{EventsGetParams, ListQuery, list_get, list_inner};
use super::publish::publish_envelope;
use super::query::{
    owner_filter_for, validate_collection_glob, validate_labels, validate_time_range,
};
use crate::api::AppState;
use crate::error::ApiResult;
use crate::store::events;
use crate::store::reaper;
use crate::types::{OwnerKey, Timestamp};

fn temp_dir(tag: &str) -> std::path::PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let dir = std::env::temp_dir().join(format!("rabta-{tag}-{}-{nanos}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn test_state(dir: &std::path::Path) -> AppState {
    let cfg = crate::config::Config::test_cfg(dir.to_path_buf(), 10_000_000);
    let identity = crate::identity::NodeIdentity::generate();
    let db = crate::db::Db::open(dir);
    let access = crate::store::blobs::AccessTracker::spawn(db.clone());
    crate::api::Node::new(cfg, db, identity, access.tracker)
}

/// Insert one live row directly, without the publish verify path.
async fn insert_chat_row(n: &AppState) {
    let now = reaper::now();
    let served = br#"{"collection":"chat","data":{"n":1}}"#.to_vec();
    let size = served.len() as i64;
    n.db.write(move |c: &Connection| {
        c.execute(
            "INSERT INTO events(id,owner,collection,created_at,expires_at,data,size)
             VALUES (?1,?2,'chat',?3,?4,?5,?6)",
            rusqlite::params![&[1u8; 32], &[9u8; 32], now - 1, now + 3600, &served, size],
        )
        .unwrap();
    })
    .await;
}

#[tokio::test]
async fn publish_returns_json_content_type() {
    let dir = temp_dir("event-content-type");
    let n = test_state(&dir);

    let now = reaper::now();
    let created_at = now - 10;
    let expires_at = now + 3600;
    let key = SigningKey::from_bytes(&[7u8; 32]);
    let owner = format!("ed25519:{}", hex::encode(key.verifying_key().to_bytes()));
    let data = json!({"message": "hello"});
    let canonical =
        crate::canon::digest_value("test", created_at, expires_at, &owner, &[], &data, &[]);
    let digest: [u8; 32] = Sha256::digest(crate::canon::canonical_value(&canonical)).into();
    let sig = key.sign(&digest);
    let envelope = json!({
        "collection": "test",
        "created_at": created_at,
        "data": data,
        "expires_at": expires_at,
        "labels": [],
        "blobs": [],
        "owner": owner,
        "id": hex::encode(digest),
        "sig": hex::encode(sig.to_bytes()),
    });

    let resp = publish_envelope(n, serde_json::to_vec(&envelope).unwrap())
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/json")
    );
    // Stored vs duplicate is the status code; the body carries only id.
    let body: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["id"], hex::encode(digest));
    assert!(body.get("status").is_none());

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn query_returns_matching_window() {
    let dir = temp_dir("event-query-list");
    let n = test_state(&dir);
    insert_chat_row(&n).await;

    let resp = list_inner(
        n.clone(),
        ListQuery {
            collection: Some("chat".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["events"].as_array().unwrap().len(), 1);
    assert!(body.get("next_cursor").is_some());

    let _ = std::fs::remove_dir_all(&dir);
}

/// Insert one row with full identity/timing control, including labels,
/// without the publish verify path.
async fn insert_row(
    n: &AppState,
    id: u8,
    collection: &str,
    owner: u8,
    created_at: i64,
    expires_at: i64,
    labels: &[&str],
) {
    let served = format!(r#"{{"collection":"{collection}","data":{{}}}}"#).into_bytes();
    let size = served.len() as i64;
    let collection = collection.to_string();
    let labels: Vec<String> = labels.iter().map(|l| l.to_string()).collect();
    n.db.write(move |c: &Connection| {
        c.execute(
            "INSERT INTO events(id,owner,collection,created_at,expires_at,data,size)
             VALUES (?1,?2,?3,?4,?5,?6,?7)",
            rusqlite::params![
                &[id; 32][..],
                &[owner; 32][..],
                collection,
                created_at,
                expires_at,
                &served,
                size
            ],
        )
        .unwrap();
        for l in &labels {
            c.execute(
                "INSERT OR IGNORE INTO labels(event_id, label) VALUES (?1, ?2)",
                rusqlite::params![&[id; 32][..], l],
            )
            .unwrap();
        }
    })
    .await;
}

#[tokio::test]
async fn count_matches_filters_and_ranges() {
    let dir = temp_dir("event-count");
    let n = test_state(&dir);

    // Two bucketed chat rows, one labelled, one expired, one other collection.
    insert_row(&n, 1, "chat", 9, 1_700_000_000, 9_999_999_999, &["team"]).await;
    insert_row(&n, 2, "chat", 9, 1_700_500_000, 9_999_999_999, &[]).await;
    insert_row(&n, 3, "chat", 9, 1_700_000_000, 0, &[]).await;
    insert_row(&n, 4, "docs", 8, 1_700_000_000, 9_999_999_999, &[]).await;

    async fn count(n: &AppState, p: CountQuery) -> i64 {
        let resp = count_inner(n.clone(), p).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        body["count"].as_i64().unwrap()
    }

    let owner_9 = format!("ed25519:{}", hex::encode([9u8; 32]));
    assert_eq!(
        count(&n, CountQuery::default()).await,
        3,
        "expired row counted"
    );
    assert_eq!(
        count(
            &n,
            CountQuery {
                collection: Some("docs".into()),
                ..Default::default()
            }
        )
        .await,
        1
    );
    assert_eq!(
        count(
            &n,
            CountQuery {
                owner: Some(owner_9),
                ..Default::default()
            }
        )
        .await,
        2,
        "owner 9 owns rows 1..3, docs owner differs"
    );
    assert_eq!(
        count(
            &n,
            CountQuery {
                labels: vec!["team".into()],
                ..Default::default()
            }
        )
        .await,
        1
    );

    // Half-open buckets [lo, hi) tile the timeline without overlap.
    let created_bucket = |lo: Option<i64>, hi: Option<i64>| CountQuery {
        created_at: Some(events::TimeRange {
            gte: lo.map(Timestamp::new),
            lt: hi.map(Timestamp::new),
        }),
        ..Default::default()
    };
    assert_eq!(
        count(&n, created_bucket(Some(1_700_300_000), None)).await,
        1
    );
    assert_eq!(
        count(&n, created_bucket(Some(1_700_000_000), Some(1_700_300_000))).await,
        2
    );
    assert_eq!(
        count(&n, created_bucket(Some(1_700_300_000), Some(1_700_600_000))).await,
        1
    );
    // A matching expires_at window still requires liveness.
    assert_eq!(
        count(
            &n,
            CountQuery {
                expires_at: Some(events::TimeRange {
                    lt: Some(Timestamp::new(1_000_000)),
                    ..Default::default()
                }),
                ..Default::default()
            }
        )
        .await,
        0
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn query_supports_glob_and_time_ranges() {
    let dir = temp_dir("event-query-glob");
    let n = test_state(&dir);

    insert_row(&n, 1, "chat/room-42", 9, 1_700_000_000, 9_999_999_999, &[]).await;
    insert_row(&n, 2, "chat/room-43", 9, 1_700_500_000, 9_999_999_999, &[]).await;
    insert_row(
        &n,
        3,
        "sensor/temp-east",
        9,
        1_700_000_000,
        9_999_999_999,
        &[],
    )
    .await;

    async fn list(n: &AppState, p: ListQuery) -> ApiResult<serde_json::Value> {
        let resp = list_inner(n.clone(), p).await?;
        Ok(serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap())
    }

    let body = list(
        &n,
        ListQuery {
            collection_glob: Some("chat/*".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(body["events"].as_array().unwrap().len(), 2);

    // Glob and range compose: only the newer chat row is in the bucket.
    let body = list(
        &n,
        ListQuery {
            collection_glob: Some("chat/*".into()),
            created_at: Some(events::TimeRange {
                gte: Some(Timestamp::new(1_700_300_000)),
                lt: None,
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert_eq!(body["events"].as_array().unwrap().len(), 1);

    let err = list(
        &n,
        ListQuery {
            collection: Some("chat".into()),
            collection_glob: Some("chat/*".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "bad_json", "exact and wildcard are one-of");

    let err = list(
        &n,
        ListQuery {
            collection_glob: Some("[x]".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "bad_json", "classes are not part of the glob");

    let err = list(
        &n,
        ListQuery {
            expires_at: Some(events::TimeRange {
                gte: None,
                lt: None,
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(err.code, "bad_json", "an empty range binds no side");

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn label_filters_reject_empty_and_duplicates() {
    let q = ListQuery::try_from(EventsGetParams {
        labels: Some("team,urgent".to_string()),
        ..Default::default()
    })
    .unwrap();
    assert_eq!(q.labels, vec!["team".to_string(), "urgent".to_string()]);
    validate_labels(&q.labels).unwrap();

    let empty = vec![String::new()];
    assert_eq!(validate_labels(&empty).unwrap_err().code, "bad_label");
    let duplicate = vec!["team".to_string(), "team".to_string()];
    assert_eq!(validate_labels(&duplicate).unwrap_err().code, "bad_label");

    // The HTTP parsers must not silently drop empty parts before validation:
    // `labels=`, `labels=team,,urgent`, and duplicates all stay `bad_label`
    // on both the list and count doors.
    for raw in ["", "team,,urgent", "team,team"] {
        let q = ListQuery::try_from(EventsGetParams {
            labels: Some(raw.to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            validate_labels(&q.labels).unwrap_err().code,
            "bad_label",
            "{raw}"
        );
        let q = CountQuery::try_from(EventsCountGetParams {
            labels: Some(raw.to_string()),
            ..Default::default()
        })
        .unwrap();
        assert_eq!(
            validate_labels(&q.labels).unwrap_err().code,
            "bad_label",
            "{raw}"
        );
    }
}

#[test]
fn invalid_owner_filter_is_rejected() {
    let err = owner_filter_for(&Some("ed25519:not-hex".into())).unwrap_err();
    assert_eq!(err.code, "bad_owner");
    assert_eq!(err.status, StatusCode::BAD_REQUEST);
    assert!(owner_filter_for(&None).unwrap().is_none());

    let canonical = format!("ed25519:{}", "AB".repeat(32));
    let ok = owner_filter_for(&Some(canonical)).unwrap();
    assert_eq!(ok, Some(OwnerKey::new([0xab; 32])));
}

#[test]
fn count_time_range_validation() {
    let err = validate_time_range(&events::TimeRange {
        gte: None,
        lt: None,
    })
    .unwrap_err();
    assert_eq!(err.code, "bad_json", "an empty range binds no side");

    let err = validate_time_range(&events::TimeRange {
        gte: Some(Timestamp::new(5)),
        lt: Some(Timestamp::new(5)),
    })
    .unwrap_err();
    assert_eq!(
        err.code, "bad_json",
        "an inverted range is a client mistake"
    );

    validate_time_range(&events::TimeRange {
        gte: Some(Timestamp::new(4)),
        lt: Some(Timestamp::new(5)),
    })
    .unwrap();
    validate_time_range(&events::TimeRange {
        gte: None,
        lt: Some(Timestamp::new(5)),
    })
    .unwrap();
    validate_time_range(&events::TimeRange {
        gte: Some(Timestamp::new(4)),
        lt: None,
    })
    .unwrap();
}

#[test]
fn count_glob_validation() {
    assert!(validate_collection_glob("chat/*").is_ok());
    assert!(validate_collection_glob("chat/room-4?").is_ok());
    assert!(validate_collection_glob("chat/room-42").is_ok());
    assert!(validate_collection_glob("*").is_ok());

    assert_eq!(
        validate_collection_glob("").unwrap_err().code,
        "bad_json",
        "an empty pattern matches nothing by intent"
    );
    assert_eq!(
        validate_collection_glob("chat/*[a-z]").unwrap_err().code,
        "bad_json",
        "character classes are not supported"
    );
    assert_eq!(
        validate_collection_glob("Chat/*").unwrap_err().code,
        "bad_json"
    );
    assert_eq!(
        validate_collection_glob("chat/бый").unwrap_err().code,
        "bad_json",
        "non-ascii bytes are not part of the collection charset"
    );

    let long = format!("{}/{}", "a".repeat(30), "*".repeat(35));
    assert_eq!(
        validate_collection_glob(&long).unwrap_err().code,
        "bad_json",
        "patterns exceeding 64 chars are rejected"
    );
}

#[tokio::test]
async fn count_rejects_collection_and_glob_together() {
    let dir = temp_dir("event-count-both");
    let n = test_state(&dir);

    let mut p = CountQuery {
        collection: Some("chat".into()),
        ..Default::default()
    };
    assert!(
        count_inner(n.clone(), p.clone()).await.is_ok(),
        "collection alone stays valid"
    );

    p.collection_glob = Some("chat/*".into());
    let err = count_inner(n.clone(), p).await.unwrap_err();
    assert_eq!(err.code, "bad_json");
    assert_eq!(err.status, StatusCode::BAD_REQUEST);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn count_glob_matches_subtrees() {
    let dir = temp_dir("event-count-glob");
    let n = test_state(&dir);

    insert_row(&n, 1, "chat/room-42", 9, 1_700_000_000, 9_999_999_999, &[]).await;
    insert_row(&n, 2, "chat/room-43", 9, 1_700_000_000, 9_999_999_999, &[]).await;
    insert_row(
        &n,
        3,
        "sensor/temp-east",
        9,
        1_700_000_000,
        9_999_999_999,
        &[],
    )
    .await;
    insert_row(&n, 4, "chat/room-44", 9, 1_700_000_000, 0, &[]).await; // expired

    async fn count(n: &AppState, glob: &str) -> i64 {
        let resp = count_inner(
            n.clone(),
            CountQuery {
                collection_glob: Some(glob.into()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let body: serde_json::Value = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();
        body["count"].as_i64().unwrap()
    }

    assert_eq!(count(&n, "chat/*").await, 2, "expired subtree row excluded");
    assert_eq!(count(&n, "chat/room-4?").await, 2);
    assert_eq!(count(&n, "sensor/*").await, 1);
    assert_eq!(count(&n, "chat/room-42").await, 1);
    assert_eq!(count(&n, "*").await, 3);

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn test_etag_parser_roundtrip_and_validation() {
    let tag = "\"v42-0000000000001234-000000006ae34800-000000000000abcd\"";
    let parsed = parse_list_etag(tag).expect("should parse valid etag");
    assert_eq!(parsed.version, 42);
    assert_eq!(parsed.qhash, 0x1234);
    assert_eq!(parsed.min_exp.get(), 1793280000);
    assert_eq!(parsed.chash, 0xabcd);

    // Weak prefix
    let weak_tag = "W/\"v42-0000000000001234-000000006ae34800-000000000000abcd\"";
    let parsed_weak = parse_list_etag(weak_tag).expect("should parse weak etag");
    assert_eq!(parsed, parsed_weak);

    // Malformed etags
    assert!(parse_list_etag("invalid").is_none());
    assert!(parse_list_etag("42-1234-5678-9abc").is_none());
    assert!(parse_list_etag("v-1234-5678-9abc").is_none());
}

#[tokio::test]
async fn test_get_events_etag_caching_and_invalidation() {
    let dir = temp_dir("event-get-etag");
    let n = test_state(&dir);

    // 1. Initial query when store is empty
    let resp1 = list_get(
        State(n.clone()),
        HeaderMap::new(),
        Ok(axum::extract::Query(EventsGetParams::default())),
    )
    .await;
    assert_eq!(resp1.status(), StatusCode::OK);
    let etag1 = resp1
        .headers()
        .get(header::ETAG)
        .expect("must have ETag header")
        .to_str()
        .unwrap()
        .to_string();
    let cache_ctrl = resp1
        .headers()
        .get(header::CACHE_CONTROL)
        .expect("must have Cache-Control")
        .to_str()
        .unwrap();
    assert_eq!(cache_ctrl, "public, no-cache");

    // 2. Query with matching If-None-Match -> 304 Not Modified (fast path)
    let mut headers = HeaderMap::new();
    headers.insert(header::IF_NONE_MATCH, etag1.parse().unwrap());
    let resp2 = list_get(
        State(n.clone()),
        headers.clone(),
        Ok(axum::extract::Query(EventsGetParams::default())),
    )
    .await;
    assert_eq!(resp2.status(), StatusCode::NOT_MODIFIED);
    assert_eq!(
        resp2.headers().get(header::ETAG).unwrap().to_str().unwrap(),
        etag1.as_str()
    );
    let body_bytes = axum::body::to_bytes(resp2.into_body(), 1024).await.unwrap();
    assert!(body_bytes.is_empty(), "304 body must be empty");

    // 3. Insert an event -> bumps version and invalidates cache
    insert_chat_row(&n).await;
    crate::store::events::bump_event_version();

    // 4. Query again with old ETag -> 200 OK with new content and new ETag
    let resp3 = list_get(
        State(n.clone()),
        headers,
        Ok(axum::extract::Query(EventsGetParams::default())),
    )
    .await;
    assert_eq!(resp3.status(), StatusCode::OK);
    let etag2 = resp3
        .headers()
        .get(header::ETAG)
        .expect("must have new ETag")
        .to_str()
        .unwrap()
        .to_string();
    assert_ne!(etag1, etag2, "new event must yield a different ETag");

    // 5. Query with new ETag -> 304 Not Modified
    let mut headers2 = HeaderMap::new();
    headers2.insert(header::IF_NONE_MATCH, etag2.parse().unwrap());
    let resp4 = list_get(
        State(n.clone()),
        headers2,
        Ok(axum::extract::Query(EventsGetParams::default())),
    )
    .await;
    assert_eq!(resp4.status(), StatusCode::NOT_MODIFIED);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_get_events_query_param_filtering() {
    let dir = temp_dir("event-get-filtering");
    let n = test_state(&dir);

    insert_row(
        &n,
        1,
        "chat/room-1",
        9,
        1_700_000_100,
        9_999_999_999,
        &["team"],
    )
    .await;
    insert_row(&n, 2, "sensor/temp", 9, 1_700_000_200, 9_999_999_999, &[]).await;

    // Filter by collection
    let params_col = EventsGetParams {
        collection: Some("chat/room-1".into()),
        ..Default::default()
    };
    let resp = list_get(
        State(n.clone()),
        HeaderMap::new(),
        Ok(axum::extract::Query(params_col)),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["events"].as_array().unwrap().len(), 1);
    assert!(body.get("count").is_none(), "page size is events.len()");
    assert_eq!(body["events"][0]["collection"], "chat/room-1");

    // Filter by label
    let params_label = EventsGetParams {
        labels: Some("team".into()),
        ..Default::default()
    };
    let resp = list_get(
        State(n.clone()),
        HeaderMap::new(),
        Ok(axum::extract::Query(params_label)),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["events"].as_array().unwrap().len(), 1);

    // Filter by since
    let params_since = EventsGetParams {
        since: Some(Timestamp::new(1_700_000_150)),
        ..Default::default()
    };
    let resp = list_get(
        State(n.clone()),
        HeaderMap::new(),
        Ok(axum::extract::Query(params_since)),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["events"].as_array().unwrap().len(), 1);
    assert_eq!(body["events"][0]["collection"], "sensor/temp");

    // Invalid limit 0 -> 400 bad_json
    let params_bad_limit = EventsGetParams {
        limit: Some(0),
        ..Default::default()
    };
    let resp = list_get(
        State(n.clone()),
        HeaderMap::new(),
        Ok(axum::extract::Query(params_bad_limit)),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn test_get_events_count() {
    let dir = temp_dir("event-get-count");
    let n = test_state(&dir);

    insert_row(
        &n,
        1,
        "chat/room-1",
        9,
        1_700_000_100,
        9_999_999_999,
        &["team"],
    )
    .await;
    insert_row(&n, 2, "sensor/temp", 9, 1_700_000_200, 9_999_999_999, &[]).await;

    // 1. Count all
    let resp = count_get(
        State(n.clone()),
        Ok(axum::extract::Query(EventsCountGetParams::default())),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(
        resp.headers().get(header::ETAG).is_none(),
        "Count must not set ETag"
    );
    let body: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["count"], 2);

    // 2. Count by collection
    let params_col = EventsCountGetParams {
        collection: Some("chat/room-1".into()),
        ..Default::default()
    };
    let resp = count_get(State(n.clone()), Ok(axum::extract::Query(params_col))).await;
    let body: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["count"], 1);

    // 3. Count by label
    let params_label = EventsCountGetParams {
        labels: Some("team".into()),
        ..Default::default()
    };
    let resp = count_get(State(n.clone()), Ok(axum::extract::Query(params_label))).await;
    let body: serde_json::Value = serde_json::from_slice(
        &axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["count"], 1);

    let _ = std::fs::remove_dir_all(&dir);
}
