//! YAML configuration for the REST server.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use iceberg::io::{
    LocalFsStorageFactory, S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION,
    S3_SECRET_ACCESS_KEY,
};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{Catalog, CatalogBuilder, Result};
use serde::Deserialize;

use crate::commit::{CatalogSwapCommitter, TableCommitter};
use crate::error::{ext, invalid};
use crate::mutate::WriteMode;
use crate::rest_commit::RestCommitter;

fn default_true() -> bool {
    true
}

fn default_timeout() -> u64 {
    30
}

fn default_body() -> usize {
    8_388_608
}

fn default_rows() -> usize {
    10_000
}

fn default_group_rows() -> u64 {
    50_000
}

/// `server` section.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerSection {
    pub listen: String,
    #[serde(default)]
    pub workers: Option<usize>,
    #[serde(default = "default_timeout")]
    pub request_timeout_secs: u64,
    #[serde(default = "default_body")]
    pub max_json_bytes: usize,
    #[serde(default = "default_rows")]
    pub max_rows: usize,
    /// How long the first append or merge-on-read of a group waits for more requests.
    /// `0` commits alone unless another request of the same mode is already queued.
    /// `20` is the value to set when enabling.
    #[serde(default)]
    pub group_commit_linger_ms: u64,
    /// Incoming rows that may share one append or merge-on-read commit.
    #[serde(default = "default_group_rows")]
    pub group_commit_max_batch_rows: u64,
}

/// `rest` or `memory`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CatalogKind {
    Rest,
    Memory,
}

/// `s3` or `local`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageKind {
    S3,
    Local,
}

/// `catalog.storage` section.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageSection {
    #[serde(rename = "type")]
    pub kind: StorageKind,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub access_key_id: Option<String>,
    #[serde(default)]
    pub secret_access_key: Option<String>,
    #[serde(default)]
    pub region: Option<String>,
    /// SeaweedFS and MinIO need path-style access. Set false for virtual-hosted AWS S3.
    #[serde(default = "default_true")]
    pub path_style_access: bool,
    #[serde(default)]
    pub warehouse_path: Option<String>,
}

/// `catalog` section.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CatalogSection {
    #[serde(rename = "type")]
    pub kind: CatalogKind,
    #[serde(default)]
    pub uri: Option<String>,
    #[serde(default)]
    pub warehouse: Option<String>,
    /// Required for `rest`. The empty string means the catalog has no prefix
    /// (`/v1/transactions/commit`). Polaris uses the catalog name.
    #[serde(default)]
    pub prefix: Option<String>,
    #[serde(default)]
    pub token: Option<String>,
    pub storage: StorageSection,
}

/// One exposed table, keyed `namespace.table` in the file.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableSection {
    pub write_mode: WriteMode,
    #[serde(default = "default_true")]
    pub allow_mode_override: bool,
    #[serde(default)]
    pub primary_key: Option<Vec<String>>,
    #[serde(default)]
    pub read_tokens: Vec<String>,
    #[serde(default)]
    pub write_tokens: Vec<String>,
}

/// Loaded server configuration. Tokens have already been expanded from the environment.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ServerConfig {
    pub server: ServerSection,
    pub catalog: CatalogSection,
    #[serde(default)]
    pub admin_tokens: Vec<String>,
    pub tables: BTreeMap<String, TableSection>,
}

impl ServerConfig {
    /// Parse YAML, substitute `${NAME}` from the process environment, and validate.
    pub fn from_yaml(text: &str) -> Result<Self> {
        Self::from_yaml_with(text, |name| std::env::var(name).ok())
    }

    /// Read a config file.
    pub fn from_path(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path).map_err(ext("read config"))?;
        Self::from_yaml(&text)
    }

    fn from_yaml_with(text: &str, get: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let mut cfg: Self = serde_yaml::from_str(text).map_err(ext("parse config"))?;
        cfg.expand(&get)?;
        cfg.validate()?;
        Ok(cfg)
    }

    fn expand(&mut self, get: &impl Fn(&str) -> Option<String>) -> Result<()> {
        expand_opt(&mut self.catalog.uri, get)?;
        expand_opt(&mut self.catalog.warehouse, get)?;
        expand_opt(&mut self.catalog.prefix, get)?;
        expand_opt(&mut self.catalog.token, get)?;
        expand_opt(&mut self.catalog.storage.endpoint, get)?;
        expand_opt(&mut self.catalog.storage.access_key_id, get)?;
        expand_opt(&mut self.catalog.storage.secret_access_key, get)?;
        expand_opt(&mut self.catalog.storage.region, get)?;
        expand_opt(&mut self.catalog.storage.warehouse_path, get)?;
        expand_list(&mut self.admin_tokens, get)?;
        for table in self.tables.values_mut() {
            if let Some(cols) = table.primary_key.as_mut() {
                expand_list(cols, get)?;
            }
            expand_list(&mut table.read_tokens, get)?;
            expand_list(&mut table.write_tokens, get)?;
        }
        Ok(())
    }

    fn validate(&self) -> Result<()> {
        self.server
            .listen
            .parse::<std::net::SocketAddr>()
            .map_err(|_| invalid(format!("server.listen is not an address: {}", self.server.listen)))?;
        if self.server.workers == Some(0) {
            return Err(invalid("server.workers must be >= 1"));
        }
        if self.server.request_timeout_secs == 0 {
            return Err(invalid("server.request_timeout_secs must be >= 1"));
        }
        if self.server.max_json_bytes == 0 || self.server.max_rows == 0 {
            return Err(invalid("server.max_json_bytes and server.max_rows must be >= 1"));
        }
        reject_empty_tokens("admin_tokens", &self.admin_tokens)?;
        match self.catalog.kind {
            CatalogKind::Rest => {
                if self.catalog.uri.as_deref().unwrap_or("").is_empty() {
                    return Err(invalid("catalog.uri is required for a rest catalog"));
                }
                if self.catalog.prefix.is_none() {
                    return Err(invalid(
                        "catalog.prefix is required for a rest catalog (use \"\" when the catalog has no prefix)",
                    ));
                }
            }
            CatalogKind::Memory => {
                if self.catalog.storage.kind != StorageKind::Local {
                    return Err(invalid("a memory catalog uses local storage"));
                }
                if self.catalog.storage.warehouse_path.as_deref().unwrap_or("").is_empty() {
                    return Err(invalid("catalog.storage.warehouse_path is required for a memory catalog"));
                }
            }
        }
        if self.catalog.token.as_deref() == Some("") {
            return Err(invalid("catalog.token is empty"));
        }
        if self.tables.is_empty() {
            return Err(invalid("tables must name at least one table"));
        }
        for (key, table) in &self.tables {
            let Some((ns, name)) = key.split_once('.') else {
                return Err(invalid(format!("table key {key:?} must be namespace.table")));
            };
            if ns.is_empty() || name.is_empty() || name.contains('.') || ns.contains('/') || name.contains('/') {
                return Err(invalid(format!("table key {key:?} must be a single namespace and table")));
            }
            reject_empty_tokens(&format!("{key} read_tokens"), &table.read_tokens)?;
            reject_empty_tokens(&format!("{key} write_tokens"), &table.write_tokens)?;
            let needs_key = table.write_mode != WriteMode::Append || table.allow_mode_override;
            match &table.primary_key {
                Some(cols) if cols.len() == 1 && !cols[0].is_empty() => {}
                None if !needs_key => {}
                Some(_) => return Err(invalid(format!("{key} primary_key must contain exactly one column"))),
                None => return Err(invalid(format!("{key} primary_key is required for this write mode"))),
            }
        }
        Ok(())
    }

    /// Open the catalog and the committer described by this file.
    pub async fn connect(&self) -> Result<(Arc<dyn Catalog>, Arc<dyn TableCommitter>)> {
        match self.catalog.kind {
            CatalogKind::Memory => {
                let path = self.catalog.storage.warehouse_path.clone().unwrap_or_default();
                let catalog = MemoryCatalogBuilder::default()
                    .with_storage_factory(Arc::new(LocalFsStorageFactory))
                    .load("memory", std::collections::HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path)]))
                    .await?;
                let catalog: Arc<dyn Catalog> = Arc::new(catalog);
                let committer: Arc<dyn TableCommitter> = Arc::new(CatalogSwapCommitter::new(catalog.clone()));
                Ok((catalog, committer))
            }
            CatalogKind::Rest => {
                let uri = self.catalog.uri.clone().unwrap_or_default();
                let prefix = self.catalog.prefix.clone().unwrap_or_default();
                let mut props = std::collections::HashMap::new();
                props.insert(iceberg_catalog_rest::REST_CATALOG_PROP_URI.to_string(), uri.clone());
                if let Some(w) = &self.catalog.warehouse {
                    props.insert(iceberg_catalog_rest::REST_CATALOG_PROP_WAREHOUSE.to_string(), w.clone());
                }
                if let Some(t) = &self.catalog.token {
                    props.insert("token".to_string(), t.clone());
                }
                if !prefix.is_empty() {
                    props.insert("prefix".to_string(), prefix.clone());
                }
                let factory: Arc<dyn iceberg::io::StorageFactory> = match self.catalog.storage.kind {
                    StorageKind::Local => Arc::new(LocalFsStorageFactory),
                    StorageKind::S3 => {
                        if let Some(v) = &self.catalog.storage.endpoint {
                            props.insert(S3_ENDPOINT.to_string(), v.clone());
                        }
                        if let Some(v) = &self.catalog.storage.access_key_id {
                            props.insert(S3_ACCESS_KEY_ID.to_string(), v.clone());
                        }
                        if let Some(v) = &self.catalog.storage.secret_access_key {
                            props.insert(S3_SECRET_ACCESS_KEY.to_string(), v.clone());
                        }
                        if let Some(v) = &self.catalog.storage.region {
                            props.insert(S3_REGION.to_string(), v.clone());
                        }
                        props.insert(
                            S3_PATH_STYLE_ACCESS.to_string(),
                            if self.catalog.storage.path_style_access { "true" } else { "false" }.to_string(),
                        );
                        if self.catalog.storage.access_key_id.is_some() {
                            props.insert(S3_DISABLE_CONFIG_LOAD.to_string(), "true".to_string());
                            props.insert(S3_DISABLE_EC2_METADATA.to_string(), "true".to_string());
                        }
                        Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::S3 {
                            customized_credential_load: None,
                        })
                    }
                };
                let catalog = iceberg_catalog_rest::RestCatalogBuilder::default()
                    .with_storage_factory(factory)
                    .load("rest", props)
                    .await?;
                let catalog: Arc<dyn Catalog> = Arc::new(catalog);
                let mut committer = RestCommitter::new(&uri, (!prefix.is_empty()).then_some(prefix.as_str()));
                if let Some(t) = &self.catalog.token {
                    committer = committer.with_token(t.clone());
                }
                Ok((catalog, Arc::new(committer)))
            }
        }
    }
}

fn reject_empty_tokens(what: &str, tokens: &[String]) -> Result<()> {
    if tokens.iter().any(|t| t.is_empty()) {
        return Err(invalid(format!("{what} contains an empty token")));
    }
    Ok(())
}

fn expand_list(list: &mut [String], get: &impl Fn(&str) -> Option<String>) -> Result<()> {
    for item in list {
        *item = expand_with(item, get)?;
    }
    Ok(())
}

fn expand_opt(value: &mut Option<String>, get: &impl Fn(&str) -> Option<String>) -> Result<()> {
    if let Some(v) = value {
        *v = expand_with(v, get)?;
    }
    Ok(())
}

fn expand_with(input: &str, get: &impl Fn(&str) -> Option<String>) -> Result<String> {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let Some(end) = after.find('}') else {
            return Err(invalid(format!("unclosed environment substitution in {input:?}")));
        };
        let name = &after[..end];
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(invalid(format!("invalid environment variable name {name:?}")));
        }
        let val = get(name).ok_or_else(|| invalid(format!("environment variable {name} is not set")))?;
        out.push_str(&val);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rest_shell(tables: &str) -> String {
        format!(
            r#"
server:
  listen: "127.0.0.1:8080"
catalog:
  type: rest
  uri: "http://localhost:8181"
  warehouse: "wh"
  prefix: ""
  storage:
    type: local
tables:
{tables}
"#
        )
    }

    #[test]
    fn expands_environment_values() {
        let text = r#"
server:
  listen: "127.0.0.1:8080"
catalog:
  type: rest
  uri: "http://localhost:8181"
  warehouse: "wh"
  prefix: "wh"
  token: "${CATALOG_TOKEN_FOR_TEST}"
  storage:
    type: local
admin_tokens: ["${ADMIN_TOKEN_FOR_TEST}"]
tables:
  "ns.orders":
    write_mode: append
    allow_mode_override: false
"#;
        let cfg = ServerConfig::from_yaml_with(text, |name| match name {
            "CATALOG_TOKEN_FOR_TEST" => Some("catalog-secret".into()),
            "ADMIN_TOKEN_FOR_TEST" => Some("admin-secret".into()),
            _ => None,
        })
        .unwrap();
        assert_eq!(cfg.catalog.token.as_deref(), Some("catalog-secret"));
        assert_eq!(cfg.admin_tokens, vec!["admin-secret".to_string()]);
    }

    #[test]
    fn unset_variable_fails() {
        let text = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: false
    read_tokens: ["${MISSING_CONFIG_TOKEN}"]
"#,
        );
        let err = ServerConfig::from_yaml_with(&text, |_| None).unwrap_err();
        assert!(err.to_string().contains("MISSING_CONFIG_TOKEN"), "{err}");
    }

    #[test]
    fn merge_mode_requires_one_primary_key() {
        let text = rest_shell(
            r#"
  "ns.orders":
    write_mode: merge_on_read
"#,
        );
        assert!(ServerConfig::from_yaml(&text).is_err());
    }

    #[test]
    fn override_on_append_requires_a_key() {
        let missing = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: true
"#,
        );
        assert!(ServerConfig::from_yaml(&missing).is_err());
        let present = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: true
    primary_key: ["id"]
"#,
        );
        assert!(ServerConfig::from_yaml(&present).is_ok());
        let locked = rest_shell(
            r#"
  "ns.orders":
    write_mode: append
    allow_mode_override: false
"#,
        );
        assert!(ServerConfig::from_yaml(&locked).is_ok());
    }

    #[test]
    fn rejects_nested_namespace_keys() {
        let text = rest_shell(
            r#"
  "a.b.c":
    write_mode: append
    allow_mode_override: false
"#,
        );
        let err = ServerConfig::from_yaml(&text).unwrap_err();
        assert!(err.to_string().contains("a.b.c"), "{err}");
    }
}
