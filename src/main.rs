#![recursion_limit = "256"]

mod api;
mod bitcoin;
mod canon;
mod config;
mod db;
mod error;
mod identity;
mod store;
mod sync;
mod telemetry;
mod types;

use std::future::IntoFuture;
use std::net::SocketAddr;

use axum::Router;
use axum::routing::{get, head, post, put};
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::{DefaultMakeSpan, DefaultOnResponse, TraceLayer};
use tracing::Level;

use api::AppState;
use api::routes;

/// Bound on draining connections after SIGTERM/SIGINT.
const SHUTDOWN_DRAIN: std::time::Duration = std::time::Duration::from_secs(5);

/// Owns background tasks so they can be joined during shutdown.
struct Tasks {
    handles: Vec<tokio::task::JoinHandle<()>>,
}

impl Tasks {
    fn new() -> Self {
        Self {
            handles: Vec::new(),
        }
    }

    fn spawn(&mut self, fut: impl std::future::Future<Output = ()> + Send + 'static) {
        self.handles.push(tokio::spawn(fut));
    }

    fn push(&mut self, handle: tokio::task::JoinHandle<()>) {
        self.handles.push(handle);
    }

    async fn join_all(self) {
        for handle in self.handles {
            let _ = handle.await;
        }
    }
}

fn data_dir() -> std::path::PathBuf {
    std::path::PathBuf::from(std::env::var("DATA").unwrap_or_else(|_| "/data".to_string()))
}

/// Install the subscriber: `RUST_LOG` filters, `LOG_FORMAT=json` switches the
/// output from the human-readable default to one JSON object per event.
fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let json = std::env::var("LOG_FORMAT").is_ok_and(|v| v.eq_ignore_ascii_case("json"));
    if json {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }
}

#[tokio::main]
async fn main() {
    init_tracing();

    let dir = data_dir();
    if let Err(e) = std::fs::create_dir_all(&dir) {
        panic!("cannot create data dir {}: {e}", dir.display());
    }

    let cfg = config::Config::load();
    let port = cfg.port;

    let identity = identity::NodeIdentity::generate();
    let node_id = identity.node_id_hex();
    let public_key = identity.public_key_string();
    tracing::info!(
        node_id = %node_id,
        public_key = %public_key,
        "ephemeral node identity generated for this process"
    );

    if let Err(e) = store::blobs::init_dirs(&dir) {
        panic!("cannot initialize blob layout: {e}");
    }

    let database = db::Db::open(&dir);

    tracing::info!(
        regen_per_sec = cfg.battery_regen_per_sec,
        storage = crate::config::fmt_bytes(cfg.store),
        "node config"
    );

    // Blob plane boot hygiene: drop crashed temp files and orphan bytes.
    if let Err(e) = store::blobs::boot_hygiene(&database, cfg.data_dir.clone()).await {
        tracing::error!("blob boot hygiene: {e}");
    }

    // Downloads interrupted by a previous exit sit in 'downloading' forever
    // (only 'pending' is ever selected): requeue them with backoff.
    match database
        .write(|c| sync::blob::reset_interrupted_downloads(c, store::reaper::now()))
        .await
    {
        Ok(0) => {}
        Ok(n) => tracing::info!(reset = n, "requeued interrupted blob downloads"),
        Err(e) => tracing::error!("reset interrupted downloads: {e}"),
    }

    // Apply expiry + watermark immediately instead of waiting one interval.
    store::reaper::reaper_tick(&database, cfg.clone()).await;

    // One flag stops the listener for graceful shutdown.
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut tasks = Tasks::new();
    let access = store::blobs::AccessTracker::spawn(database.clone());
    tasks.push(access.handle);
    let state = api::Node::new(cfg.clone(), database.clone(), identity, access.tracker);

    if !cfg.policy.is_empty() {
        tracing::info!(
            rules = cfg.policy.rule_count(),
            global = cfg.policy.matches_everything(),
            "records matching POLICY rules are exempt from pressure eviction"
        );
        if cfg.policy.matches_everything() {
            tracing::warn!(
                "POLICY configures a rule that matches every record; writes will \
                 be refused once the store fills with policy-exempt data"
            );
        }
    }

    if !cfg.sync_nodes.is_empty() {
        tracing::info!(
            nodes = cfg.sync_nodes.len(),
            "peer node URLs exposed via GET /api/v1/node"
        );
        for peer in cfg.sync_nodes.clone() {
            let st = state.clone();
            let rx = shutdown_rx.clone();
            tasks.spawn(async move {
                sync::worker::run_peer_worker(st, peer, rx).await;
            });
        }
    }

    let app = router(state.clone());

    // Reaper: expiry sweep (Layer 1) + pressure cleanup every 5 minutes.
    {
        let db = database.clone();
        let rcfg = cfg.clone();
        let mut rx = shutdown_rx.clone();
        tasks.spawn(async move {
            let start = tokio::time::Instant::now() + store::reaper::REAPER_INTERVAL;
            let mut ticker = tokio::time::interval_at(start, store::reaper::REAPER_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                tokio::select! {
                    _ = ticker.tick() => {
                        store::reaper::reaper_tick(&db, rcfg.clone()).await;
                    }
                    _ = rx.changed() => {
                        if *rx.borrow() {
                            break;
                        }
                    }
                }
            }
        });
    }

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .unwrap_or_else(|e| panic!("cannot bind {addr}: {e}"));
    tracing::info!("rabta listening on {addr}");

    let serve = axum::serve(listener, app)
        .with_graceful_shutdown({
            let mut rx = shutdown_rx.clone();
            async move { api::wait_for_shutdown(&mut rx).await }
        })
        .into_future();
    tokio::pin!(serve);

    // Flip the flag, then bound the drain so a
    // stuck client cannot turn a clean stop into SIGKILL.
    tokio::select! {
        res = &mut serve => {
            if let Err(e) = res {
                tracing::error!("server error: {e}");
            }
        }
        _ = shutdown_signal() => {
            tracing::info!("shutdown signal received");
            let _ = shutdown_tx.send(true);
            match tokio::time::timeout(SHUTDOWN_DRAIN, &mut serve).await {
                Ok(res) => {
                    if let Err(e) = res {
                        tracing::error!("server error during shutdown: {e}");
                    }
                }
                Err(_) => tracing::warn!(
                    "drain timed out after {}s; exiting",
                    SHUTDOWN_DRAIN.as_secs()
                ),
            }
        }
    }
    // Stop background loops and give them a bounded window to finish their
    // current pass. With peer IO abortable at shutdown this normally
    // completes immediately; anything still running after the window is
    // dropped with the runtime (boot-time hygiene requeues its work).
    let _ = shutdown_tx.send(true);
    match tokio::time::timeout(SHUTDOWN_DRAIN, tasks.join_all()).await {
        Ok(()) => {}
        Err(_) => tracing::warn!(
            "background loops did not stop within {}s; exiting",
            SHUTDOWN_DRAIN.as_secs()
        ),
    }
    tracing::info!("shutdown complete");
}

pub(crate) fn router(state: AppState) -> Router {
    let big = axum::extract::DefaultBodyLimit::disable();
    // Backstop handler deadlines (body reads also have their own tighter
    // deadlines). The blob upload route is exempt: stage_body enforces a
    // deadline scaled to the blob size, which a flat layer would cut off
    // for slow links.
    let make_timeout = || {
        TimeoutLayer::with_status_code(
            axum::http::StatusCode::REQUEST_TIMEOUT,
            std::time::Duration::from_secs(60),
        )
    };

    let v1 = Router::new()
        .route(routes::HEALTH, get(api::misc::health))
        .route(routes::NODE, get(api::misc::node))
        .route(routes::OPENAPI, get(api::openapi::serve))
        .route(
            routes::EVENTS,
            post(api::events::publish)
                .get(api::events::list_get)
                .layer(big),
        )
        .route(routes::EVENTS_COUNT, get(api::events::count_get))
        .route(routes::EVENT_BY_ID, get(api::events::get_one))
        .route(routes::EVENT_SIZE, get(api::events::size))
        .route(routes::BLOB_BY_HASH, get(api::blob_get::get))
        .route(routes::BLOB_BY_HASH, head(api::blob_get::head))
        .merge(Router::new().route(routes::BLOBS, put(api::blobs_api::put).layer(big)))
        // JSON envelope for unmatched paths and wrong methods, set before
        // the timeout layer wraps the routes into plain services.
        .method_not_allowed_fallback(method_not_allowed)
        .fallback(route_not_found)
        .layer(make_timeout());

    // Peer replication lives outside the public API prefix on purpose: it is
    // an internal node-to-node protocol, not a client or agent API.
    let sync_router = Router::new()
        .route(routes::SYNC, post(api::sync::handle).layer(big))
        .method_not_allowed_fallback(method_not_allowed)
        .layer(make_timeout());

    let node_id = state.identity.node_id_hex();
    Router::new()
        .route("/", get(api::misc::index))
        .route("/ui/{*path}", get(api::misc::ui_asset))
        .route(routes::INDEX, get(api::misc::api_index))
        .route(routes::OPENAPI, get(api::openapi::serve))
        .route(routes::METRICS, get(telemetry::metrics))
        .merge(sync_router)
        .nest(routes::PREFIX, v1)
        .method_not_allowed_fallback(method_not_allowed)
        .fallback(route_not_found)
        .with_state(state)
        .layer(axum::middleware::from_fn_with_state(
            node_id,
            api::misc::node_header,
        ))
        .layer(axum::middleware::from_fn(cors_middleware))
        .layer(axum::middleware::from_fn(telemetry::track))
        // Outermost: one span per request with a completion log carrying
        // method, path, status and latency. INFO keeps it visible at the
        // default RUST_LOG=info.
        .layer(
            TraceLayer::new_for_http()
                .make_span_with(DefaultMakeSpan::new().level(Level::INFO))
                .on_response(DefaultOnResponse::new().level(Level::INFO)),
        )
}

/// Unmatched path: same JSON envelope as every handled failure.
async fn route_not_found() -> axum::response::Response {
    use axum::response::IntoResponse;
    crate::error::ApiError::not_found("no such route").into_response()
}

/// Path exists but method does not: same JSON envelope, code `method_not_allowed`.
async fn method_not_allowed() -> axum::response::Response {
    use axum::response::IntoResponse;
    crate::error::ApiError::method_not_allowed().into_response()
}

/// Methods this router actually implements (no DELETE routes exist).
const CORS_ALLOW_METHODS: &str = "GET, POST, PUT, HEAD, OPTIONS";

async fn cors_middleware(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if req.method() == axum::http::Method::OPTIONS {
        return axum::response::Response::builder()
            .status(axum::http::StatusCode::NO_CONTENT)
            .header("access-control-allow-origin", "*")
            .header("access-control-allow-methods", CORS_ALLOW_METHODS)
            .header("access-control-allow-headers", "*")
            .header("access-control-max-age", "86400")
            .body(axum::body::Body::empty())
            .unwrap();
    }
    let mut res = next.run(req).await;
    let h = res.headers_mut();
    h.insert(
        "access-control-allow-origin",
        axum::http::HeaderValue::from_static("*"),
    );
    h.insert(
        "access-control-allow-methods",
        axum::http::HeaderValue::from_static(CORS_ALLOW_METHODS),
    );
    h.insert(
        "access-control-allow-headers",
        axum::http::HeaderValue::from_static("*"),
    );
    res
}

async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {
            _ = ctrl_c => {},
            _ = term.recv() => {},
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tower::ServiceExt;

    /// The peer protocol is internal: it must live outside `/api/v1` so clients
    /// and agents reading the public route index never see it as a client API.
    #[tokio::test]
    async fn sync_is_mounted_outside_the_public_api_prefix() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir = std::env::temp_dir().join(format!("rabta-router-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = crate::config::Config::test_cfg(&dir, 1_000_000);
        let identity = crate::identity::NodeIdentity::generate();
        let db = crate::db::Db::open(&dir);
        let access = crate::store::blobs::AccessTracker::spawn(db.clone());
        let state = crate::api::Node::new(cfg, db, identity, access.tracker);
        let app = router(state);

        let post = |path: &str| {
            axum::http::Request::builder()
                .method(axum::http::Method::POST)
                .uri(path)
                .header("content-type", "application/json")
                .body(axum::body::Body::from("{}"))
                .unwrap()
        };

        let old = app.clone().oneshot(post("/api/v1/sync")).await.unwrap();
        assert_eq!(
            old.status(),
            axum::http::StatusCode::NOT_FOUND,
            "the old /api/v1/sync path must not be served"
        );

        let new = app.oneshot(post(routes::SYNC)).await.unwrap();
        assert_ne!(
            new.status(),
            axum::http::StatusCode::NOT_FOUND,
            "{} is not mounted",
            routes::SYNC
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Unmatched paths and wrong methods answer with the same JSON error
    /// envelope as handled failures, on every router (root, nested v1,
    /// merged sync), and still carry the node-id/CORS headers.
    #[tokio::test]
    async fn unmatched_and_wrong_method_return_json_envelope() {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("rabta-fallback-{}-{nanos}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();

        let cfg = crate::config::Config::test_cfg(&dir, 1_000_000);
        let identity = crate::identity::NodeIdentity::generate();
        let db = crate::db::Db::open(&dir);
        let access = crate::store::blobs::AccessTracker::spawn(db.clone());
        let state = crate::api::Node::new(cfg, db, identity, access.tracker);
        let app = router(state);

        async fn body_of(res: axum::response::Response) -> serde_json::Value {
            let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
                .await
                .unwrap();
            serde_json::from_slice(&bytes).unwrap()
        }
        let request = |method: axum::http::Method, uri: &str| {
            axum::http::Request::builder()
                .method(method)
                .uri(uri)
                .body(axum::body::Body::empty())
                .unwrap()
        };

        // Unknown routes: outside the prefix and inside the nested v1 router.
        for uri in ["/nope", "/api/v1/nope"] {
            let res = app
                .clone()
                .oneshot(request(axum::http::Method::GET, uri))
                .await
                .unwrap();
            assert_eq!(res.status(), axum::http::StatusCode::NOT_FOUND, "{uri}");
            assert_eq!(body_of(res).await["code"], "not_found", "{uri}");
        }

        // Wrong methods on known paths, covering root, nested v1, the
        // merged blob route, and the merged sync router.
        for (method, uri) in [
            (axum::http::Method::POST, "/api/v1/health"),
            (axum::http::Method::GET, "/api/v1/blobs"),
            (axum::http::Method::DELETE, "/api/v1/events"),
            (axum::http::Method::GET, routes::SYNC),
            (axum::http::Method::POST, "/"),
        ] {
            let res = app.clone().oneshot(request(method, uri)).await.unwrap();
            assert_eq!(
                res.status(),
                axum::http::StatusCode::METHOD_NOT_ALLOWED,
                "{uri}"
            );
            let (parts, _body) = res.into_parts();
            assert!(parts.headers.contains_key("x-rabta-node-id"), "{uri}");
            assert_eq!(
                parts.headers.get("x-content-type-options").unwrap(),
                "nosniff",
                "{uri}"
            );
            let res = axum::response::Response::from_parts(parts, _body);
            assert_eq!(body_of(res).await["code"], "method_not_allowed", "{uri}");
        }

        // CORS preflight advertises only implemented methods.
        let res = app
            .oneshot(
                axum::http::Request::builder()
                    .method(axum::http::Method::OPTIONS)
                    .uri("/api/v1/events")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let allow = res
            .headers()
            .get("access-control-allow-methods")
            .unwrap()
            .to_str()
            .unwrap();
        assert_eq!(allow, "GET, POST, PUT, HEAD, OPTIONS");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
