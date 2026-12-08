//! Process-wide request telemetry.
//!
//! Counters are plain atomics: a few relaxed adds per request, no allocation
//! and no lock on the hot path. They are exposed in the Prometheus text
//! format at [`crate::api::routes::METRICS`].

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use axum::extract::Request;
use axum::http::{StatusCode, header};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

/// Lock-free request counters.
#[derive(Debug, Default)]
pub struct Telemetry {
    /// Every response that passed through [`track`].
    pub requests: AtomicU64,
    /// Responses by status class. Four labels only: no path, method or
    /// status-code cardinality.
    pub responses_2xx: AtomicU64,
    pub responses_3xx: AtomicU64,
    pub responses_4xx: AtomicU64,
    pub responses_5xx: AtomicU64,
    /// Total handler latency in microseconds and the number of samples, the
    /// `_sum`/`_count` pair of a Prometheus summary.
    pub latency_micros_sum: AtomicU64,
    pub latency_micros_count: AtomicU64,
}

impl Telemetry {
    pub const fn new() -> Telemetry {
        Telemetry {
            requests: AtomicU64::new(0),
            responses_2xx: AtomicU64::new(0),
            responses_3xx: AtomicU64::new(0),
            responses_4xx: AtomicU64::new(0),
            responses_5xx: AtomicU64::new(0),
            latency_micros_sum: AtomicU64::new(0),
            latency_micros_count: AtomicU64::new(0),
        }
    }

    /// Record one finished request.
    pub fn record(&self, status: StatusCode, latency: Duration) {
        let micros = u64::try_from(latency.as_micros()).unwrap_or(u64::MAX);
        self.requests.fetch_add(1, Ordering::Relaxed);
        // 1xx (informational) responses have no class counter of their own;
        // they still count in the total and the latency pair.
        match status.as_u16() / 100 {
            2 => self.responses_2xx.fetch_add(1, Ordering::Relaxed),
            3 => self.responses_3xx.fetch_add(1, Ordering::Relaxed),
            4 => self.responses_4xx.fetch_add(1, Ordering::Relaxed),
            5 => self.responses_5xx.fetch_add(1, Ordering::Relaxed),
            _ => 0,
        };
        self.latency_micros_sum.fetch_add(micros, Ordering::Relaxed);
        self.latency_micros_count.fetch_add(1, Ordering::Relaxed);
    }

    /// Point-in-time copy of every counter.
    pub fn snapshot(&self) -> Snapshot {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        Snapshot {
            requests: load(&self.requests),
            responses_2xx: load(&self.responses_2xx),
            responses_3xx: load(&self.responses_3xx),
            responses_4xx: load(&self.responses_4xx),
            responses_5xx: load(&self.responses_5xx),
            latency_micros_sum: load(&self.latency_micros_sum),
            latency_micros_count: load(&self.latency_micros_count),
        }
    }
}

/// The process-wide counters.
pub static TELEMETRY: Telemetry = Telemetry::new();

/// Copy of the process-wide counters.
pub fn snapshot() -> Snapshot {
    TELEMETRY.snapshot()
}

/// Plain values of [`Telemetry`] at one instant, used for rendering and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Snapshot {
    pub requests: u64,
    pub responses_2xx: u64,
    pub responses_3xx: u64,
    pub responses_4xx: u64,
    pub responses_5xx: u64,
    pub latency_micros_sum: u64,
    pub latency_micros_count: u64,
}

/// Middleware: time the inner stack and record the response.
pub async fn track(req: Request, next: Next) -> Response {
    let started = Instant::now();
    let res = next.run(req).await;
    TELEMETRY.record(res.status(), started.elapsed());
    res
}

/// `GET /metrics` — Prometheus text exposition.
pub async fn metrics() -> impl IntoResponse {
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        render(&snapshot()),
    )
}

/// Render counters as Prometheus text.
pub fn render(s: &Snapshot) -> String {
    let mut out = String::with_capacity(1024);
    out.push_str(
        "# HELP rabta_http_requests_total HTTP requests handled.\n\
         # TYPE rabta_http_requests_total counter\n",
    );
    out.push_str(&format!("rabta_http_requests_total {}\n", s.requests));

    out.push_str(
        "# HELP rabta_http_responses_total HTTP responses by status class.\n\
         # TYPE rabta_http_responses_total counter\n",
    );
    for (class, value) in [
        ("2xx", s.responses_2xx),
        ("3xx", s.responses_3xx),
        ("4xx", s.responses_4xx),
        ("5xx", s.responses_5xx),
    ] {
        out.push_str(&format!(
            "rabta_http_responses_total{{class=\"{class}\"}} {value}\n"
        ));
    }

    out.push_str(
        "# HELP rabta_http_request_duration_microseconds Request latency in microseconds.\n\
         # TYPE rabta_http_request_duration_microseconds summary\n",
    );
    out.push_str(&format!(
        "rabta_http_request_duration_microseconds_sum {}\n",
        s.latency_micros_sum
    ));
    out.push_str(&format!(
        "rabta_http_request_duration_microseconds_count {}\n",
        s.latency_micros_count
    ));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use axum::routing::get;
    use tower::ServiceExt;

    #[test]
    fn renders_prometheus_text_from_known_counters() {
        let s = Snapshot {
            requests: 7,
            responses_2xx: 3,
            responses_3xx: 1,
            responses_4xx: 2,
            responses_5xx: 1,
            latency_micros_sum: 1_234,
            latency_micros_count: 7,
        };
        let text = render(&s);
        assert!(text.contains("# TYPE rabta_http_requests_total counter\n"));
        assert!(text.contains("rabta_http_requests_total 7\n"));
        assert!(text.contains("rabta_http_responses_total{class=\"2xx\"} 3\n"));
        assert!(text.contains("rabta_http_responses_total{class=\"3xx\"} 1\n"));
        assert!(text.contains("rabta_http_responses_total{class=\"4xx\"} 2\n"));
        assert!(text.contains("rabta_http_responses_total{class=\"5xx\"} 1\n"));
        assert!(text.contains("rabta_http_request_duration_microseconds_sum 1234\n"));
        assert!(text.contains("rabta_http_request_duration_microseconds_count 7\n"));
    }

    #[tokio::test]
    async fn one_request_increments_the_counters() {
        let app = axum::Router::new()
            .route("/ok", get(|| async { "ok" }))
            .layer(axum::middleware::from_fn(track));

        let before = snapshot();
        let res = app
            .clone()
            .oneshot(Request::builder().uri("/ok").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);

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

        // Other tests share the process-wide counters, so assert lower bounds.
        let after = snapshot();
        assert!(after.requests >= before.requests + 2);
        assert!(after.responses_2xx > before.responses_2xx);
        assert!(after.responses_4xx > before.responses_4xx);
        assert!(after.latency_micros_count >= before.latency_micros_count + 2);
    }
}
