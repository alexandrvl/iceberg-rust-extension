//! Prometheus listener for `iceberg-pg-server`. Separate from the Postgres wire port.

use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, Request, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::json;
use tokio::net::TcpListener;

use crate::error::unexpected;
use crate::metrics::{FlightRing, PROMETHEUS_CONTENT_TYPE, ProcessIdentity, token_eq};

use super::config::PgConfig;

/// Process-local Prometheus registry for one Postgres process.
#[derive(Clone)]
pub struct ProducerMetrics {
    ring: Arc<FlightRing>,
}

impl ProducerMetrics {
    /// Empty producer registry with `role` and `instance` labels. The process-up gauge is set.
    pub fn new(role: &str, instance: &str) -> iceberg::Result<Self> {
        Ok(Self {
            ring: Arc::new(FlightRing::with_identity(Some(ProcessIdentity {
                role: role.to_string(),
                instance: instance.to_string(),
            }))?),
        })
    }

    /// Shared flight ring. Query recording writes here.
    pub(crate) fn ring(&self) -> Arc<FlightRing> {
        Arc::clone(&self.ring)
    }
}

#[derive(Clone)]
struct MetricsState {
    ring: Arc<FlightRing>,
    token: String,
}

/// Build the process ring and, when `metrics.listen` is set, serve it until the process stops.
pub(crate) async fn spawn_from_config(config: &PgConfig) -> iceberg::Result<ProducerMetrics> {
    let instance = config
        .metrics
        .instance
        .clone()
        .or_else(|| config.metrics.listen.clone())
        .unwrap_or_else(|| config.pg.listen.clone());
    let metrics = ProducerMetrics::new(&config.metrics.role, &instance)?;
    let Some(listen) = config.metrics.listen.as_deref() else {
        return Ok(metrics);
    };
    let token = config.metrics.scrape_token.clone().unwrap_or_default();
    let listener = TcpListener::bind(listen)
        .await
        .map_err(|e| unexpected(format!("metrics listen {listen}: {e}")))?;
    let addr = listener.local_addr().map_err(|e| unexpected(format!("metrics local_addr: {e}")))?;
    tracing::info!("postgres metrics listening on {addr}");
    let serve_metrics = metrics.clone();
    tokio::spawn(async move {
        if let Err(err) = serve_metrics_on(listener, serve_metrics, token).await {
            tracing::error!("postgres metrics listener stopped: {err}");
        }
    });
    Ok(metrics)
}

/// Serve health, metrics, and flight on an already bound listener. Tests use this.
pub async fn serve_metrics_on(listener: TcpListener, metrics: ProducerMetrics, token: String) -> iceberg::Result<()> {
    let state = MetricsState { ring: metrics.ring, token };
    let app = Router::new()
        .route("/health", get(health))
        .route("/metrics", get(metrics_handler))
        .route("/v1/metrics", get(metrics_handler))
        .route("/v1/flight", get(flight))
        .layer(middleware::from_fn_with_state(state.clone(), authorize))
        .with_state(state);
    axum::serve(listener, app).await.map_err(|e| unexpected(format!("metrics serve: {e}")))
}

async fn health() -> impl IntoResponse {
    axum::Json(json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
    }))
}

async fn metrics_handler(State(state): State<MetricsState>) -> Response {
    match state.ring.encode_prometheus() {
        Ok((body, content_type)) => {
            let ctype = HeaderValue::from_str(&content_type).unwrap_or_else(|_| HeaderValue::from_static(PROMETHEUS_CONTENT_TYPE));
            ([(header::CONTENT_TYPE, ctype)], body).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn flight(State(state): State<MetricsState>) -> Response {
    match state.ring.flight_json() {
        Ok(body) => axum::Json(body).into_response(),
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}

async fn authorize(State(state): State<MetricsState>, req: Request<Body>, next: Next) -> Response {
    let path = req.uri().path();
    if req.method() == axum::http::Method::GET && path == "/health" {
        return next.run(req).await;
    }
    match bearer(req.headers()) {
        None => (StatusCode::UNAUTHORIZED, axum::Json(json!({"error": "missing_bearer_token"}))).into_response(),
        Some(token) if token_eq(&token, &state.token) => next.run(req).await,
        Some(_) => (StatusCode::UNAUTHORIZED, axum::Json(json!({"error": "invalid_token"}))).into_response(),
    }
}

fn bearer(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(header::AUTHORIZATION)?.to_str().ok()?;
    let token = value.strip_prefix("Bearer ").or_else(|| value.strip_prefix("bearer "))?;
    Some(token.to_string())
}
