use axum::Json;
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
#[cfg(test)]
use serde_json::json;

use super::AppState;
use super::dto;
use super::routes;
use crate::db::MIN_TTL_SECONDS;
use crate::store::reaper;
use crate::sync::battery::{
    BLOB_COST, EVENT_COST, PUSH_MULTIPLIER, READONLY_FLOOR, SYNC_BATTERY_MAX, SYNC_FLOOR, Tier,
};

fn endpoint(method: &str, path: &str) -> String {
    format!("{method} {}", routes::api_url(path))
}

/// Self-contained node status page (no external assets), embedded at build time.
pub const INDEX_HTML: &str = include_str!("../../ui/index.html");

/// `GET /` — self-contained HTML status page (UI only).
pub async fn index() -> axum::response::Response {
    (
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            // The page is rebuilt with the binary; browsers must not serve
            // a stale copy after an upgrade.
            (header::CACHE_CONTROL, "no-store"),
        ],
        INDEX_HTML,
    )
        .into_response()
}

/// `GET /ui/{path}` — dashboard assets embedded at build time.
///
/// Everything the page needs ships inside the binary: Vue and tweetnacl are
/// vendored under `ui/vendor/`, never loaded from a CDN.
fn ui_asset_lookup(path: &str) -> Option<(&'static str, &'static [u8])> {
    match path {
        "styles.css" => Some((
            "text/css; charset=utf-8",
            include_bytes!("../../ui/styles.css"),
        )),
        "app.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/app.js"),
        )),
        "lib/vue.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/vue.js"),
        )),
        "lib/format.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/format.js"),
        )),
        "lib/store.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/store.js"),
        )),
        "lib/copy.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/copy.js"),
        )),
        "lib/motion.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/motion.js"),
        )),
        "lib/sigil.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/lib/sigil.js"),
        )),
        "components/vitals-grid.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/vitals-grid.js"),
        )),
        "components/storage-panel.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/storage-panel.js"),
        )),
        "components/eviction-watch.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/eviction-watch.js"),
        )),
        "components/sync-battery.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/sync-battery.js"),
        )),
        "components/recent-events.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/recent-events.js"),
        )),
        "components/node-status.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/node-status.js"),
        )),
        "components/protocol-strip.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/protocol-strip.js"),
        )),
        "components/shared-canvas.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/shared-canvas.js"),
        )),
        "components/agent-prompt.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/agent-prompt.js"),
        )),
        "components/node-sigil.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/components/node-sigil.js"),
        )),
        "vendor/vue.global.prod.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/vendor/vue.global.prod.js"),
        )),
        "vendor/tweetnacl.min.js" => Some((
            "text/javascript; charset=utf-8",
            include_bytes!("../../ui/vendor/tweetnacl.min.js"),
        )),
        _ => None,
    }
}

/// `GET /ui/{path}` — serve one embedded dashboard asset.
pub async fn ui_asset(
    axum::extract::Path(path): axum::extract::Path<String>,
) -> axum::response::Response {
    match ui_asset_lookup(&path) {
        Some((content_type, bytes)) => (
            StatusCode::OK,
            [
                (header::CONTENT_TYPE, content_type),
                (header::CACHE_CONTROL, "no-store"),
            ],
            bytes,
        )
            .into_response(),
        None => crate::error::ApiError::not_found("no such asset").into_response(),
    }
}

/// `GET /api/v1/` — JSON route index for API clients.
///
/// The server URL is `/api/v1`, so this route is documented as `/`.
#[utoipa::path(
    get,
    path = "/",
    tag = "meta",
    operation_id = "getApiIndex",
    summary = "JSON route index",
    description = "Lists the public routes with a short description, plus this node's identity and API version.",
    responses(
        (status = 200, description = "The route index.", body = dto::ApiIndex),
    ),
)]
pub async fn api_index(State(n): State<AppState>) -> Json<dto::ApiIndex> {
    Json(index_json(&n))
}

/// Route descriptions for the index, derived from the OpenAPI summaries
/// so the index and the spec cannot drift apart. The spec is static, so
/// the derived map is built once and cached. Spec paths are relative to
/// the `/api/v1` server URL; its root (`/`) is this index itself.
fn route_descriptions() -> &'static std::collections::BTreeMap<String, String> {
    static CACHE: std::sync::OnceLock<std::collections::BTreeMap<String, String>> =
        std::sync::OnceLock::new();
    CACHE.get_or_init(|| {
        let document =
            serde_json::to_value(super::openapi::spec()).expect("openapi spec serializes");
        let paths = document["paths"]
            .as_object()
            .expect("openapi spec has paths");
        let mut routes = std::collections::BTreeMap::new();
        for (path, item) in paths {
            let item = item.as_object().expect("path item is an object");
            for (lower_method, operation) in item {
                let method = match lower_method.as_str() {
                    "get" => "GET",
                    "post" => "POST",
                    "put" => "PUT",
                    "head" => "HEAD",
                    "delete" => "DELETE",
                    "patch" => "PATCH",
                    "options" => "OPTIONS",
                    "trace" => "TRACE",
                    _ => continue,
                };
                let summary = operation
                    .get("summary")
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or_else(|| panic!("openapi operation {method} {path} has no summary"));
                let wire_path = if path == "/" { "" } else { path.as_str() };
                routes.insert(endpoint(method, wire_path), summary.to_string());
            }
        }
        routes
    })
}

fn index_json(n: &AppState) -> dto::ApiIndex {
    dto::ApiIndex {
        service: "rabta".to_string(),
        version: env!("CARGO_PKG_VERSION").to_string(),
        api_version: routes::API_VERSION.to_string(),
        base_path: routes::PREFIX.to_string(),
        node_id: n.identity.node_id_hex(),
        public_key: n.identity.public_key_string(),
        routes: route_descriptions().clone(),
    }
}

/// `GET /api/v1/health` — liveness probe.
#[utoipa::path(
    get,
    path = routes::HEALTH,
    tag = "ops",
    operation_id = "getHealth",
    summary = "Liveness probe",
    responses(
        (status = 200, description = "The node is alive.", body = dto::HealthResponse),
        (status = 500, description = "The embedded SQLite probe failed; the node is not usable.", body = dto::HealthError),
    ),
)]
pub async fn health(State(n): State<AppState>) -> impl IntoResponse {
    let counts =
        n.db.read(|c: &rusqlite::Connection| -> rusqlite::Result<(i64, i64)> {
            Ok((
                crate::store::queries::count_live(c)?,
                crate::store::queries::count_live_blobs(c)?,
            ))
        })
        .await;
    let (live_events, live_blobs) = match counts {
        Ok(v) => v,
        Err(e) => {
            tracing::warn!(error = %e, "health count query failed");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(dto::HealthError {
                    status: dto::HealthStatus::Error,
                }),
            )
                .into_response();
        }
    };
    (
        StatusCode::OK,
        Json(dto::HealthResponse {
            status: dto::HealthStatus::Ok,
            node_id: n.identity.node_id_hex(),
            live_events,
            live_blobs,
        }),
    )
        .into_response()
}

/// `GET /api/v1/node` — unified node identity, runtime telemetry, storage, and peer health.
#[utoipa::path(
    get,
    path = routes::NODE,
    tag = "ops",
    operation_id = "getNodeIdentity",
    summary = "This node's identity",
    description = "This node's identity and runtime snapshot.",
    responses(
        (status = 200, description = "The node identity and runtime snapshot.", body = dto::NodeIdentity),
    ),
)]
pub async fn node(State(n): State<AppState>) -> Json<dto::NodeIdentity> {
    let cfg = n.cfg.clone();
    let now = reaper::now();
    let cfg_stats = cfg.clone();

    let (
        events,
        blobs,
        event_bytes,
        claimed_bytes,
        blob_bytes,
        policy_events,
        policy_blobs,
        eviction,
        unclaimed_count,
        peer_items,
        local_battery,
    ) =
        n.db.read(move |c: &rusqlite::Connection| {
            let events = crate::store::queries::count_live(c).unwrap_or_else(|e| {
                tracing::warn!(error = %e, "count_live failed");
                0
            });
            let blobs = crate::store::queries::count_live_blobs(c).unwrap_or_else(|e| {
                tracing::warn!(error = %e, "count_live_blobs failed");
                0
            });
            let (event_bytes, claimed_bytes) = crate::db::live_bytes(c);
            let blob_bytes = crate::db::blob_bytes(c);
            let (policy_events, policy_blobs) = reaper::policy_bytes(c, &cfg_stats);
            let eviction = reaper::eviction_summary(c, &cfg_stats).unwrap_or_default();
            let unclaimed_count = crate::store::blobs::unclaimed_stats(c)
                .map(|(count, _)| count)
                .unwrap_or(0);

            let mut items = Vec::new();
            if let Ok(mut stmt) = c.prepare(
                "SELECT p.url, p.last_success_at, p.last_error, p.last_error_at,
                        b.remaining, b.max, b.updated_at
                 FROM sync_peers p
                 LEFT JOIN peer_battery b ON b.url = p.url
                 ORDER BY p.url",
            ) && let Ok(rows) = stmt.query_map([], |r| {
                let remaining = r.get::<_, Option<f64>>(4)?;
                let max = r.get::<_, Option<f64>>(5)?;
                let updated_at = r.get::<_, Option<i64>>(6)?;
                let battery = match (remaining, max, updated_at) {
                    (Some(remaining), Some(max), Some(updated_at)) => Some(dto::StatsPeerBattery {
                        remaining,
                        max,
                        updated_at,
                    }),
                    _ => None,
                };
                Ok(dto::StatsPeer {
                    url: r.get::<_, String>(0)?,
                    last_success_at: r.get::<_, Option<i64>>(1)?,
                    last_error: r.get::<_, Option<String>>(2)?,
                    last_error_at: r.get::<_, Option<i64>>(3)?,
                    battery,
                })
            }) {
                items = rows.filter_map(|row| row.ok()).collect();
            }

            let local_battery = c
                .query_row(
                    "SELECT battery, battery_at, tier FROM sync_meta WHERE id = 1",
                    [],
                    |r| {
                        Ok((
                            r.get::<_, f64>(0)?,
                            r.get::<_, i64>(1)?,
                            r.get::<_, i64>(2)?,
                        ))
                    },
                )
                .ok()
                .map(|(stored, at, tier_db)| {
                    let elapsed = (now - at).max(0) as f64;
                    let regen = cfg_stats.battery_regen_per_sec;
                    let remaining = (stored + elapsed * regen).min(SYNC_BATTERY_MAX);
                    let tier = Tier::current(remaining, Tier::from_db(tier_db));
                    let mode = match tier {
                        Tier::ReadWrite => dto::BatteryMode::Readwrite,
                        Tier::SyncDisabled => dto::BatteryMode::SyncDisabled,
                        Tier::ReadOnly => dto::BatteryMode::ReadOnly,
                    };
                    dto::StatsLocalBattery {
                        remaining,
                        max: SYNC_BATTERY_MAX,
                        mode,
                    }
                });

            (
                events,
                blobs,
                event_bytes,
                claimed_bytes,
                blob_bytes,
                policy_events,
                policy_blobs,
                eviction,
                unclaimed_count,
                items,
                local_battery,
            )
        })
        .await;

    let idx = &reaper::COUNTERS;
    let free = crate::config::free_bytes_public(&cfg.data_dir);
    let last_sweep = reaper::last_sweep_at();
    let uptime_s = now.saturating_sub(n.started_at);

    Json(dto::NodeIdentity {
        node_id: n.identity.node_id_hex(),
        public_key: n.identity.public_key_string(),
        sync: n.cfg.sync_nodes.clone(),
        donate: n.cfg.bitcoin.clone(),
        started_at: n.started_at,
        uptime_s,
        version: env!("CARGO_PKG_VERSION").to_string(),
        api_version: routes::API_VERSION.to_string(),
        events: dto::StatsEvents {
            live: events,
            bytes: event_bytes,
        },
        limits: dto::StatsLimits {
            min_ttl_s: MIN_TTL_SECONDS,
            battery: dto::StatsBatteryLimits {
                event_cost: EVENT_COST,
                blob_cost: BLOB_COST,
                push_multiplier: PUSH_MULTIPLIER,
                regen_per_sec: n.cfg.battery_regen_per_sec,
                sync_floor: SYNC_FLOOR,
                read_only_floor: READONLY_FLOOR,
            },
        },
        blobs: dto::StatsBlobs {
            live: blobs,
            bytes: blob_bytes,
            claimed_bytes,
            unclaimed: unclaimed_count,
            unclaimed_limit_bytes: cfg.unclaimed_limit_bytes,
            unclaimed_max_blobs: cfg.max_unclaimed_blobs,
            max_single_bytes: cfg.max_single_blob,
        },
        storage: dto::StatsStorage {
            store_bytes: cfg.store,
            target_bytes: cfg.target_bytes(),
            configured_bytes: cfg.store_configured,
            clamped_to_free: cfg.storage_clamped,
            free_bytes: free,
            policy_rules: cfg.policy.rule_count(),
            policy_event_bytes: policy_events,
            policy_blob_bytes: policy_blobs,
        },
        reaper: dto::StatsReaper {
            interval_s: reaper::REAPER_INTERVAL.as_secs(),
            last_sweep_at: (last_sweep > 0).then_some(last_sweep),
        },
        eviction: dto::StatsEviction {
            events_evicted: idx
                .events_evicted
                .load(std::sync::atomic::Ordering::Relaxed),
            blobs_evicted: idx.blobs_evicted.load(std::sync::atomic::Ordering::Relaxed),
            bytes_reclaimed: idx
                .bytes_reclaimed
                .load(std::sync::atomic::Ordering::Relaxed),
            unclaimed_blobs_evicted: idx
                .unclaimed_blobs_evicted
                .load(std::sync::atomic::Ordering::Relaxed),
            unclaimed_bytes_reclaimed: idx
                .unclaimed_bytes_reclaimed
                .load(std::sync::atomic::Ordering::Relaxed),
            candidates: dto::StatsEvictionCandidates {
                events: eviction.candidates,
                envelope_bytes: eviction.envelope_bytes,
                blob_bytes: eviction.blob_bytes,
                largest_event: eviction.largest_event.as_ref().map(|event| {
                    dto::StatsLargestEvent {
                        id: event.id,
                        collection: event.collection.clone(),
                        envelope_bytes: event.envelope_bytes,
                        blob_bytes: event.blob_bytes,
                        created_at: event.created_at,
                        expires_at: event.expires_at,
                        remaining_hours: event.remaining_hours,
                    }
                }),
            },
        },
        upload: dto::StatsUpload {
            inflight_bytes: n.uploads.inflight_bytes(),
        },
        peers: dto::StatsPeers {
            local_battery,
            items: peer_items,
        },
    })
}

/// Add `X-Rabta-Node-Id` to every response, including errors and 404s.
pub async fn node_header(
    State(node_id): State<String>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let mut res = next.run(req).await;
    if let Ok(value) = axum::http::HeaderValue::from_bytes(node_id.as_bytes()) {
        res.headers_mut().insert("x-rabta-node-id", value);
    }
    // Every response body carries an explicit media type; stop browsers
    // from sniffing a different one (handlers already set it on the
    // event/blob downloads — this covers health, index, node, errors).
    res.headers_mut().insert(
        "x-content-type-options",
        header::HeaderValue::from_static("nosniff"),
    );
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    fn temp_dir(tag: &str) -> std::path::PathBuf {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rabta-{tag}-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn node_route_exposes_identity() {
        let dir = temp_dir("node-route");
        let mut cfg = crate::config::Config::test_cfg(dir.clone(), 1_000_000);
        cfg.sync_nodes = vec![
            "https://peer-a.example.com".into(),
            "https://peer-b.example.com".into(),
        ];
        let identity = crate::identity::NodeIdentity::generate();
        let db = crate::db::Db::open(&dir);
        let access = crate::store::blobs::AccessTracker::spawn(db.clone());
        let n = crate::api::Node::new(cfg, db, identity, access.tracker);
        let Json(body) = node(State(n.clone())).await;
        let body = serde_json::to_value(&body).unwrap();
        assert_eq!(body["node_id"], n.identity.node_id_hex());
        assert_eq!(body["public_key"], n.identity.public_key_string());
        // Constant and derivable fields are not shipped (see api.md):
        // clients derive charged bytes as events.bytes + blobs.claimed_bytes.
        for absent in ["algorithm", "source"] {
            assert!(body.get(absent).is_none(), "{absent} must not be exposed");
        }
        assert!(body["storage"].get("used_bytes").is_none());
        assert!(body["storage"].get("data_dir").is_none());
        assert!(body["blobs"].get("unclaimed_bytes").is_none());
        assert!(
            body["eviction"]["candidates"]
                .get("reclaimable_bytes")
                .is_none()
        );
        assert_eq!(body["api_version"], routes::API_VERSION);
        assert_eq!(
            body["sync"],
            json!(["https://peer-a.example.com", "https://peer-b.example.com"])
        );
        // Unset `BITCOIN` is an explicit null, never an omission.
        assert!(body["donate"].is_null());
        // Unified telemetry blocks are now present in /node
        assert!(body["events"]["live"].is_number());
        assert!(body["storage"]["store_bytes"].is_number());
        assert!(body["storage"]["configured_bytes"].is_number());
        assert!(body["limits"]["min_ttl_s"].is_number());
        assert!(body["eviction"]["candidates"]["largest_event"].is_null());
        assert!(body["peers"]["local_battery"].is_null());
        assert_eq!(body["peers"]["items"], json!([]));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn node_route_exposes_donation_address() {
        let dir = temp_dir("node-donate");
        let mut cfg = crate::config::Config::test_cfg(dir.clone(), 1_000_000);
        cfg.bitcoin = Some("bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4".into());
        let identity = crate::identity::NodeIdentity::generate();
        let db = crate::db::Db::open(&dir);
        let access = crate::store::blobs::AccessTracker::spawn(db.clone());
        let n = crate::api::Node::new(cfg, db, identity, access.tracker);
        let Json(body) = node(State(n.clone())).await;
        let body = serde_json::to_value(&body).unwrap();
        assert_eq!(body["donate"], "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn node_header_is_stamped_on_success_and_404() {
        let app = axum::Router::new()
            .route("/", axum::routing::get(|| async { "ok" }))
            .layer(axum::middleware::from_fn_with_state(
                "abc123".to_string(),
                node_header,
            ));

        let ok = app
            .clone()
            .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(ok.status(), StatusCode::OK);
        assert_eq!(
            ok.headers()
                .get("x-rabta-node-id")
                .unwrap()
                .to_str()
                .unwrap(),
            "abc123"
        );
        assert_eq!(
            ok.headers()
                .get("x-content-type-options")
                .unwrap()
                .to_str()
                .unwrap(),
            "nosniff"
        );

        let missing = app
            .oneshot(
                Request::builder()
                    .uri("/missing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(missing.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            missing
                .headers()
                .get("x-rabta-node-id")
                .unwrap()
                .to_str()
                .unwrap(),
            "abc123"
        );
        assert_eq!(
            missing
                .headers()
                .get("x-content-type-options")
                .unwrap()
                .to_str()
                .unwrap(),
            "nosniff"
        );
    }

    fn test_state(tag: &str) -> (AppState, std::path::PathBuf) {
        let dir = temp_dir(tag);
        let cfg = crate::config::Config::test_cfg(dir.clone(), 1_000_000);
        let identity = crate::identity::NodeIdentity::generate();
        let db = crate::db::Db::open(&dir);
        let access = crate::store::blobs::AccessTracker::spawn(db.clone());
        let state = crate::api::Node::new(cfg, db, identity, access.tracker);
        (state, dir)
    }

    #[tokio::test]
    async fn node_reports_peer_health() {
        let (n, dir) = test_state("stats-peers");
        n.db.write(|c| {
            c.execute(
                "INSERT INTO sync_peers (url, last_success_at)
                 VALUES (?1, ?2)",
                rusqlite::params!["https://peer-a.example.com", 1_700_000_000_i64],
            )?;
            c.execute(
                "INSERT INTO peer_battery (url, remaining, max, updated_at)
                 VALUES (?1, ?2, ?3, ?4)",
                rusqlite::params![
                    "https://peer-a.example.com",
                    90_000_f64,
                    100_000_f64,
                    1_700_000_010_i64
                ],
            )
        })
        .await
        .unwrap();

        let res = node(State(n.clone())).await.into_response();
        let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body["peers"]["items"][0]["url"],
            "https://peer-a.example.com"
        );
        assert_eq!(body["peers"]["items"][0]["battery"]["remaining"], 90_000.0);
        assert_eq!(body["peers"]["items"][0]["battery"]["max"], 100_000.0);
        assert_eq!(
            body["peers"]["items"][0]["battery"]["updated_at"],
            1_700_000_010_i64
        );
        assert!(body["peers"]["battery"].is_null());
        assert_eq!(body["limits"]["min_ttl_s"], 60);
        // No maximum TTL is advertised: lifetime is the publisher's choice.
        assert!(body["limits"].get("max_ttl_s").is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn index_is_html_only_and_api_index_is_json() {
        let (n, dir) = test_state("index-routes");
        let res = index().await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            res.headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap(),
            "text/html; charset=utf-8"
        );

        let Json(body) = api_index(State(n.clone())).await;
        assert_eq!(body.service, "rabta");
        assert!(body.routes.contains_key("GET /api/v1/health"));
        // The peer protocol is internal: the public route index must not list it.
        assert!(
            body.routes.keys().all(|k| !k.contains("/sync")),
            "the route index must not advertise the internal sync endpoint"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The index descriptions are the OpenAPI summaries, derived at
    /// runtime — this test re-derives them independently from the spec
    /// so a renamed summary or a new route cannot silently drift.
    #[tokio::test]
    async fn index_descriptions_match_openapi_summaries() {
        let (n, dir) = test_state("index-summaries");
        let Json(body) = api_index(State(n.clone())).await;

        let document = serde_json::to_value(crate::api::openapi::spec()).expect("spec serializes");
        let mut expected = std::collections::BTreeMap::new();
        for (path, item) in document["paths"].as_object().unwrap() {
            for (method, operation) in item.as_object().unwrap() {
                if !matches!(method.as_str(), "get" | "post" | "put" | "head") {
                    continue;
                }
                let wire_path = if path == "/" {
                    "/api/v1".to_string()
                } else {
                    format!("/api/v1{path}")
                };
                expected.insert(
                    format!("{} {wire_path}", method.to_ascii_uppercase()),
                    operation["summary"].as_str().unwrap().to_string(),
                );
            }
        }
        assert_eq!(body.routes, expected);
        // The index lists itself and every public operation, nothing else.
        assert_eq!(body.routes.len(), 12);
        assert_eq!(
            body.routes.get("GET /api/v1").map(String::as_str),
            Some("JSON route index")
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn status_page_is_self_contained() {
        // No external origins: the page only uses assets served by this binary.
        for needle in [
            "https://unpkg.com",
            "cdn.jsdelivr",
            "cdnjs",
            "fonts.googleapis",
        ] {
            assert!(
                !INDEX_HTML.contains(needle),
                "index must not reference {needle}"
            );
        }
        assert!(INDEX_HTML.contains("/ui/vendor/vue.global.prod.js"));
        assert!(INDEX_HTML.contains("/ui/vendor/tweetnacl.min.js"));
        assert!(INDEX_HTML.contains("/ui/app.js"));
        assert!(INDEX_HTML.contains("/ui/styles.css"));

        // Every /ui/ reference in the page resolves to an embedded asset.
        let mut checked = 0;
        for part in INDEX_HTML.split("/ui/").skip(1) {
            let path = part.split(['"', '\'', ')']).next().unwrap_or("");
            if path.is_empty() || path.contains('<') {
                continue;
            }
            assert!(
                ui_asset_lookup(path).is_some(),
                "missing embedded asset: /ui/{path}"
            );
            checked += 1;
        }
        assert!(checked >= 4);
    }
}
