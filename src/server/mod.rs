//! Optional HTTP server (feature `server`).
//!
//! The binary is a thin wrapper. This module owns the router so it can call crate-private
//! write helpers and so integration tests can drive it without a socket.

mod auth;
mod config;
mod group;
mod handlers;
mod ingest;
mod json;
mod metrics;
mod scrape;
mod state;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::{HeaderMap, Request, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use tower_http::limit::RequestBodyLimitLayer;
use tower_http::timeout::TimeoutLayer;
use tower_http::trace::{DefaultMakeSpan, DefaultOnEos, DefaultOnRequest, DefaultOnResponse, TraceLayer};

use crate::error::ext;

pub use config::{ProcessRole, ServerConfig};
pub use state::{AppState, expire_once, optimize_once};

/// Router used by the binary and by in-process tests.
pub fn router(state: Arc<AppState>) -> Router {
    let timeout = Duration::from_secs(state.config.server.request_timeout_secs);
    let limit = state.config.server.max_json_bytes;
    Router::new()
        .route("/health", get(handlers::health))
        .route("/v1/health", get(handlers::health))
        .route("/metrics", get(handlers::metrics))
        .route("/v1/metrics", get(handlers::metrics))
        .route("/v1/tables/{namespace}/{table}/query", post(handlers::query))
        .route("/v1/tables/{namespace}/{table}/write", post(handlers::write))
        .route(
            "/v1/tables/{namespace}/{table}/indexes",
            get(handlers::list_indexes).post(handlers::create_index),
        )
        .route("/v1/tables/{namespace}/{table}/indexes/refresh", post(handlers::refresh_indexes))
        .route(
            "/v1/tables/{namespace}/{table}/properties",
            get(handlers::get_properties).patch(handlers::patch_properties),
        )
        .layer(middleware::from_fn_with_state(state.clone(), authorize_request))
        // `Bytes` applies Axum's 2 MiB default unless this matches `max_json_bytes`.
        // The tower layer does not raise that extractor cap, so a larger batch is
        // rejected before the configured limit and the client sees a closed connection.
        .layer(DefaultBodyLimit::max(limit))
        .layer(RequestBodyLimitLayer::new(limit))
        .layer(TimeoutLayer::with_status_code(StatusCode::REQUEST_TIMEOUT, timeout))
        .layer(
            // tower-http defaults the span, request start, and end-of-stream to DEBUG.
            // Access (method, path, status) stays INFO. Start and end-of-stream stay TRACE
            // so they are not written at info or debug. The filter drops the access line
            // when `log_level` is warn or error. Failures stay at ERROR.
            TraceLayer::new_for_http()
                .make_span_with(DefaultMakeSpan::new().level(tracing::Level::INFO))
                .on_request(DefaultOnRequest::new().level(tracing::Level::TRACE))
                .on_response(DefaultOnResponse::new().level(tracing::Level::INFO))
                .on_eos(DefaultOnEos::new().level(tracing::Level::TRACE)),
        )
        .with_state(state)
}

/// Bind `config.server.listen` and serve until SIGINT.
pub async fn serve(mut config: ServerConfig) -> iceberg::Result<()> {
    config.apply_process_env()?;
    tracing::info!(
        role = config.role.as_str(),
        optimize = config.server.optimize.enabled,
        expire_ms = config.server.optimize.expire_interval_ms,
        orphan_ms = config.server.optimize.orphan_max_age_ms.unwrap_or(0),
        "process role"
    );
    let state = AppState::connect(config).await?;
    let listen = state.config.server.listen.clone();
    let shutdown = Arc::clone(&state);
    let app = router(state);
    let listener = tokio::net::TcpListener::bind(&listen).await.map_err(ext("bind"))?;
    axum::serve(listener, app)
        .with_graceful_shutdown({
            let shutdown = Arc::clone(&shutdown);
            async move {
                wait_for_shutdown().await;
                shutdown.begin_drain();
            }
        })
        .await
        .map_err(ext("serve"))?;
    // Detached flush drivers are not HTTP tasks; wait for them after the listener closes.
    if let Some(hub) = &shutdown.ingest {
        hub.join_inflight().await;
    }
    Ok(())
}

async fn authorize_request(State(state): State<Arc<AppState>>, req: Request<Body>, next: Next) -> Response {
    let method = req.method().as_str().to_string();
    let path = req.uri().path().to_string();
    let token = bearer(req.headers());
    match auth::authorize(&state.config, &method, &path, token.as_deref()) {
        Ok(()) => next.run(req).await,
        Err(failure) => {
            let status = StatusCode::from_u16(failure.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
            (status, axum::Json(failure.body)).into_response()
        }
    }
}

async fn wait_for_shutdown() {
    let ctrl_c = tokio::signal::ctrl_c();
    #[cfg(unix)]
    {
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = ctrl_c => {}
            _ = async {
                if let Some(terminate) = terminate.as_mut() {
                    terminate.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = ctrl_c.await;
    }
}

fn bearer(headers: &HeaderMap) -> Option<String> {
    let value = headers.get(axum::http::header::AUTHORIZATION)?.to_str().ok()?;
    let token = value.strip_prefix("Bearer ").or_else(|| value.strip_prefix("bearer "))?;
    Some(token.to_string())
}
