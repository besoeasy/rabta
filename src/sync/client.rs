use reqwest::Client;
use serde::{Deserialize, Serialize};

use super::auth::create_signed_headers;
use super::range::RangeSummary;
use crate::identity::NodeIdentity;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncRequest {
    pub epoch: String,
    pub root: RangeSummary,
    pub ranges: Vec<RangeSummary>,
    pub push_events: Vec<serde_json::Value>,
    pub request_id: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct SyncResponse {
    pub epoch: String,
    pub accepted: usize,
    pub rejected: Vec<RejectedItem>,
    pub pull_events: Vec<serde_json::Value>,
    pub known_ids: Vec<String>,
    pub divergent_ranges: Vec<(i64, i64)>,
    pub sub_ranges: Vec<RangeSummary>,
    pub missing_blobs: Vec<String>,
    pub battery: BatterySectionResponse,
    pub peer: PeerSectionResponse,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct RejectedItem {
    pub id: String,
    pub code: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct BatterySectionResponse {
    pub remaining: f64,
    pub max: f64,
    pub regen_per_sec: f64,
    pub cost: f64,
    pub retry_after_s: u64,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct PeerSectionResponse {
    pub next_poll_after_ms: u64,
}

/// Upper bounds mirroring what an honest rabta peer can send in one
/// `SyncResponse` (the responder caps pull events at 100, inbound ranges
/// at 32 with ≤100 known ids and ≤2 sub-ranges per range). A peer
/// exceeding these is broken or malicious; its response is rejected
/// rather than processed into unbounded local work.
const MAX_PULL_EVENTS: usize = 100;
const MAX_DIVERGENT_RANGES: usize = 32;
const MAX_SUB_RANGES: usize = 64;
const MAX_KNOWN_IDS: usize = 3200;
const MAX_RESPONSE_LIST: usize = 8192;

fn validate_response(resp: &SyncResponse) -> Result<(), String> {
    let checks = [
        ("pull_events", resp.pull_events.len(), MAX_PULL_EVENTS),
        (
            "divergent_ranges",
            resp.divergent_ranges.len(),
            MAX_DIVERGENT_RANGES,
        ),
        ("sub_ranges", resp.sub_ranges.len(), MAX_SUB_RANGES),
        ("known_ids", resp.known_ids.len(), MAX_KNOWN_IDS),
        ("missing_blobs", resp.missing_blobs.len(), MAX_RESPONSE_LIST),
        ("rejected", resp.rejected.len(), MAX_RESPONSE_LIST),
    ];
    for (field, len, max) in checks {
        if len > max {
            return Err(format!(
                "peer response field {field} has {len} entries (cap {max})"
            ));
        }
    }
    Ok(())
}

pub struct SyncClient {
    client: Client,
    identity: NodeIdentity,
}

impl SyncClient {
    pub fn new(identity: NodeIdentity) -> Self {
        Self {
            client: Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                // Peers are fixed, configured endpoints: following a
                // redirect would let a compromised peer (or MITM on an
                // http:// link) bounce sync/blob traffic to arbitrary
                // internal addresses (SSRF). A 3xx surfaces as a peer
                // HTTP-status error instead.
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .expect("sync HTTP client build failed"),
            identity,
        }
    }

    pub fn http(&self) -> &Client {
        &self.client
    }

    pub async fn send_sync(
        &self,
        peer_url: &str,
        req: &SyncRequest,
        now: i64,
    ) -> Result<SyncResponse, String> {
        let url = format!(
            "{}{}",
            peer_url.trim_end_matches('/'),
            crate::api::routes::SYNC
        );
        let body_bytes = serde_json::to_vec(req).map_err(|e| e.to_string())?;

        let headers = create_signed_headers(&self.identity, &body_bytes, now);
        let mut request_builder = self.client.post(&url);
        for (k, v) in headers {
            request_builder = request_builder.header(k, v);
        }

        let mut resp = request_builder
            .body(body_bytes)
            .send()
            .await
            .map_err(|e| format!("sync request error: {e}"))?;

        if !resp.status().is_success() {
            return Err(format!("peer HTTP status: {}", resp.status()));
        }

        // Cap the body at the same wire limit peers enforce on inbound
        // requests: a hostile peer streaming gigabytes of JSON must not
        // be able to exhaust this node's memory inside the timeout.
        let mut body = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| format!("cannot read sync response: {e}"))?
        {
            if body.len().saturating_add(chunk.len()) > super::MAX_SYNC_WIRE {
                return Err(format!(
                    "sync response exceeds {} byte cap",
                    super::MAX_SYNC_WIRE
                ));
            }
            body.extend_from_slice(&chunk);
        }

        let sync_resp: SyncResponse = serde_json::from_slice(&body)
            .map_err(|e| format!("cannot parse sync response: {e}"))?;
        validate_response(&sync_resp)?;

        Ok(sync_resp)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    fn test_response() -> SyncResponse {
        SyncResponse {
            epoch: "0".repeat(32),
            accepted: 0,
            rejected: Vec::new(),
            pull_events: Vec::new(),
            known_ids: Vec::new(),
            divergent_ranges: Vec::new(),
            sub_ranges: Vec::new(),
            missing_blobs: Vec::new(),
            battery: BatterySectionResponse {
                remaining: 0.0,
                max: 0.0,
                regen_per_sec: 0.0,
                cost: 0.0,
                retry_after_s: 0,
            },
            peer: PeerSectionResponse {
                next_poll_after_ms: 0,
            },
        }
    }

    fn test_request() -> SyncRequest {
        SyncRequest {
            epoch: "0".repeat(32),
            root: RangeSummary {
                start: 0,
                end: 0,
                count: 0,
                digest: "00".repeat(8),
            },
            ranges: Vec::new(),
            push_events: Vec::new(),
            request_id: "test".to_string(),
        }
    }

    async fn spawn(app: axum::Router) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        format!("http://{addr}")
    }

    #[test]
    fn validate_response_rejects_oversized_fields() {
        let mut resp = test_response();
        assert!(validate_response(&resp).is_ok());

        resp.pull_events = vec![serde_json::Value::Null; MAX_PULL_EVENTS + 1];
        let err = validate_response(&resp).unwrap_err();
        assert!(err.contains("pull_events"), "{err}");
        resp.pull_events.clear();

        resp.known_ids = vec!["aa".to_string(); MAX_KNOWN_IDS + 1];
        let err = validate_response(&resp).unwrap_err();
        assert!(err.contains("known_ids"), "{err}");
    }

    #[tokio::test]
    async fn send_sync_does_not_follow_redirects() {
        let hits = Arc::new(AtomicUsize::new(0));
        let hits2 = hits.clone();
        let target = spawn(axum::Router::new().route(
            "/sync/v1",
            axum::routing::post(move || {
                let hits = hits2.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    axum::Json(test_response())
                }
            }),
        ))
        .await;

        let target_url = format!("{target}/sync/v1");
        let peer = spawn(axum::Router::new().route(
            "/sync/v1",
            axum::routing::post(move || {
                let target_url = target_url.clone();
                async move { axum::response::Redirect::temporary(&target_url) }
            }),
        ))
        .await;

        let client = SyncClient::new(NodeIdentity::generate());
        let err = client
            .send_sync(&peer, &test_request(), 1_700_000_000)
            .await
            .unwrap_err();
        assert!(err.contains("307"), "{err}");
        assert_eq!(hits.load(Ordering::SeqCst), 0, "redirect was followed");
    }

    #[tokio::test]
    async fn send_sync_rejects_oversized_body() {
        let peer = spawn(axum::Router::new().route(
            "/sync/v1",
            axum::routing::post(|| async {
                axum::body::Body::from(vec![b'x'; crate::sync::MAX_SYNC_WIRE + 1])
            }),
        ))
        .await;

        let client = SyncClient::new(NodeIdentity::generate());
        let err = client
            .send_sync(&peer, &test_request(), 1_700_000_000)
            .await
            .unwrap_err();
        assert!(err.contains("exceeds"), "{err}");
    }

    #[tokio::test]
    async fn send_sync_rejects_oversized_pull_events() {
        let peer = spawn(axum::Router::new().route(
            "/sync/v1",
            axum::routing::post(|| async {
                let mut resp = test_response();
                resp.pull_events = vec![serde_json::Value::Null; MAX_PULL_EVENTS + 1];
                axum::Json(resp)
            }),
        ))
        .await;

        let client = SyncClient::new(NodeIdentity::generate());
        let err = client
            .send_sync(&peer, &test_request(), 1_700_000_000)
            .await
            .unwrap_err();
        assert!(err.contains("pull_events"), "{err}");
    }
}
