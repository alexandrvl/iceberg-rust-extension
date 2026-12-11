mod health;
mod index;
mod metrics;
mod properties;
mod query;
mod write;

use axum::Json;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use iceberg::{ErrorKind, NamespaceIdent, TableIdent};
use serde_json::json;

use crate::error::invalid;

pub use health::health;
pub use index::{create as create_index, list as list_indexes, refresh as refresh_indexes};
pub use metrics::metrics;
pub use properties::{get_properties, patch_properties};
pub use query::query;
pub use write::write;

pub struct ApiError {
    err: iceberg::Error,
    /// Managed write routes use the §4.2 codes. Other handlers keep the legacy mapper.
    managed: bool,
}

impl From<iceberg::Error> for ApiError {
    fn from(err: iceberg::Error) -> Self {
        Self { err, managed: false }
    }
}

impl ApiError {
    pub(crate) fn managed(err: iceberg::Error) -> Self {
        Self { err, managed: true }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let message = self.err.message().to_string();
        if self.managed
            && let Some(response) = managed_write_response(&self.err, &message)
        {
            return response;
        }
        let (status, mut code) = match self.err.kind() {
            ErrorKind::DataInvalid | ErrorKind::FeatureUnsupported => (StatusCode::BAD_REQUEST, "invalid_request"),
            ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound => (StatusCode::NOT_FOUND, "not_found"),
            ErrorKind::CatalogCommitConflicts => (StatusCode::CONFLICT, "conflict"),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        };
        if message.starts_with("index_required") {
            code = "index_required";
        }
        json_error(status, code, &message, None).into_response()
    }
}

fn json_error(status: StatusCode, code: &str, message: &str, extra: Option<serde_json::Value>) -> Response {
    let mut body = json!({"error": code, "message": message});
    if let Some(extra) = extra
        && let (Some(obj), Some(more)) = (body.as_object_mut(), extra.as_object())
    {
        for (key, value) in more {
            obj.insert(key.clone(), value.clone());
        }
    }
    (status, Json(body)).into_response()
}

/// Status codes from the managed write contract. `commit_unknown` is chosen before the
/// catalog conflict kind so a lost response is not a retryable `409`.
fn managed_write_response(err: &iceberg::Error, message: &str) -> Option<Response> {
    // Prefer the typed context bit. Display/message alone can miss a cloned unknown.
    if crate::commit::is_state_unknown(err)
        || err.to_string().contains(crate::commit::COMMIT_STATE_UNKNOWN)
        || message.contains(crate::commit::COMMIT_STATE_UNKNOWN)
    {
        return Some(json_error(StatusCode::INTERNAL_SERVER_ERROR, "commit_unknown", message, None));
    }
    if message.contains("flush_not_committed") {
        return Some(json_error(StatusCode::GATEWAY_TIMEOUT, "flush_not_committed", message, None));
    }
    if message.contains("drain_aborted") {
        return Some(json_error(StatusCode::SERVICE_UNAVAILABLE, "drain_aborted", message, None));
    }
    if message.contains("working_set_too_large") {
        return Some(json_error(StatusCode::UNPROCESSABLE_ENTITY, "write_working_set_too_large", message, None));
    }
    if message.contains("binding_changed") {
        return Some(json_error(StatusCode::CONFLICT, "binding_changed", message, None));
    }
    if let Some(rest) = message.split("ingest_refuse:").nth(1) {
        let mut parts = rest.split(':');
        let tag = parts.next().unwrap_or("").trim();
        let mapped = match tag {
            "duplicate_key" => {
                let scope = parts.next().unwrap_or("request").trim();
                let row_index = parts.next().unwrap_or("0").trim().parse::<u64>().unwrap_or(0);
                Some(json_error(
                    StatusCode::CONFLICT,
                    "duplicate_key",
                    "duplicate primary key",
                    Some(json!({"scope": scope, "row_index": row_index})),
                ))
            }
            "buffer_full" => Some(json_error(StatusCode::TOO_MANY_REQUESTS, "buffer_full", message, None)),
            "request_too_large" => Some(json_error(StatusCode::PAYLOAD_TOO_LARGE, "request_too_large", message, None)),
            "draining" => Some(json_error(StatusCode::SERVICE_UNAVAILABLE, "draining", message, None)),
            _ => None,
        };
        if mapped.is_some() {
            return mapped;
        }
    }
    if err.kind() == ErrorKind::CatalogCommitConflicts {
        return Some(json_error(StatusCode::CONFLICT, "conflict", message, None));
    }
    None
}

fn ident(ns: &str, table: &str) -> iceberg::Result<TableIdent> {
    if ns.is_empty() || table.is_empty() {
        return Err(invalid("namespace and table are required"));
    }
    Ok(TableIdent::new(NamespaceIdent::new(ns.to_string()), table.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::to_bytes;
    use iceberg::ErrorKind;

    async fn body_of(message: &str) -> (StatusCode, serde_json::Value) {
        let response = ApiError::from(iceberg::Error::new(ErrorKind::DataInvalid, message.to_string())).into_response();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let value = serde_json::from_slice(&bytes).unwrap();
        (status, value)
    }

    /// Unmanaged handlers keep the legacy invalid-request mapping for these tags.
    #[tokio::test]
    async fn i10_char_tagged_errors_are_invalid_request() {
        for message in [
            "ingest_refuse:duplicate_key:request:1",
            "binding_changed: schema changed",
            "working_set_too_large: decoded rows 9 exceed scratch 1",
        ] {
            let (status, body) = body_of(message).await;
            assert_eq!(status, StatusCode::BAD_REQUEST, "{message} {body}");
            assert_eq!(body["error"], "invalid_request", "{message} {body}");
        }
    }

    async fn managed_body(message: &str, kind: ErrorKind) -> (StatusCode, serde_json::Value) {
        let response = ApiError::managed(iceberg::Error::new(kind, message.to_string())).into_response();
        let status = response.status();
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    #[tokio::test]
    async fn managed_write_codes_follow_the_contract() {
        let (status, body) = managed_body("ingest_refuse:duplicate_key:request:1", ErrorKind::DataInvalid).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "duplicate_key");
        assert_eq!(body["scope"], "request");
        assert_eq!(body["row_index"], 1);

        let (status, body) = managed_body("binding_changed: schema changed", ErrorKind::DataInvalid).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "binding_changed");

        let (status, body) = managed_body("working_set_too_large: decoded rows 9 exceed scratch 1", ErrorKind::DataInvalid).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["error"], "write_working_set_too_large");

        let (status, body) = managed_body("ingest_refuse:buffer_full: ring slots", ErrorKind::DataInvalid).await;
        assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(body["error"], "buffer_full");

        let (status, body) = managed_body("ingest_refuse:request_too_large: body", ErrorKind::DataInvalid).await;
        assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(body["error"], "request_too_large");

        let (status, body) = managed_body("ingest_refuse:draining: admission is closed", ErrorKind::DataInvalid).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["error"], "draining");

        let (status, body) = managed_body("flush_not_committed: worker deadline before a base submission", ErrorKind::DataInvalid).await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(body["error"], "flush_not_committed");

        let (status, body) = managed_body("drain_aborted: shutdown deadline before a base submission", ErrorKind::DataInvalid).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["error"], "drain_aborted");

        let unknown = iceberg::Error::new(ErrorKind::CatalogCommitConflicts, "lost").with_context(crate::commit::COMMIT_STATE_UNKNOWN, "true");
        let response = ApiError::managed(unknown).into_response();
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"], "commit_unknown");

        let (status, body) = managed_body("requirement failed", ErrorKind::CatalogCommitConflicts).await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "conflict");
    }
}
