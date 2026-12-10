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

pub struct ApiError(iceberg::Error);

impl From<iceberg::Error> for ApiError {
    fn from(err: iceberg::Error) -> Self {
        Self(err)
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let message = self.0.message().to_string();
        let (status, mut code) = match self.0.kind() {
            ErrorKind::DataInvalid | ErrorKind::FeatureUnsupported => (StatusCode::BAD_REQUEST, "invalid_request"),
            ErrorKind::TableNotFound | ErrorKind::NamespaceNotFound => (StatusCode::NOT_FOUND, "not_found"),
            ErrorKind::CatalogCommitConflicts => (StatusCode::CONFLICT, "conflict"),
            _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal"),
        };
        if message.starts_with("index_required") {
            code = "index_required";
        }
        (status, Json(json!({"error": code, "message": message}))).into_response()
    }
}

fn ident(ns: &str, table: &str) -> iceberg::Result<TableIdent> {
    if ns.is_empty() || table.is_empty() {
        return Err(invalid("namespace and table are required"));
    }
    Ok(TableIdent::new(NamespaceIdent::new(ns.to_string()), table.to_string()))
}
