use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};

use super::super::state::AppState;

/// Prometheus text exposition (`text/plain; version=0.0.4`).
pub async fn metrics(State(state): State<Arc<AppState>>) -> Response {
    if let Some(hub) = &state.ingest {
        let (decode, retained, flush) = hub.budget.high_water();
        state.metrics.set_pool_high_water(decode, retained, flush);
    }
    match state.metrics.encode_prometheus() {
        Ok((body, content_type)) => {
            let ctype = HeaderValue::from_str(&content_type).unwrap_or_else(|_| HeaderValue::from_static("text/plain; version=0.0.4; charset=utf-8"));
            ([(header::CONTENT_TYPE, ctype)], body).into_response()
        }
        Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
    }
}
