//! YAML for `iceberg-pg-server`. The `catalog` section is the same one the HTTP server uses.

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::Path;

use serde::Deserialize;

use crate::catalog_io::{CatalogSection, validate_catalog};
use crate::error::{ext, invalid};
use crate::runtime::IndexDefaults;

fn default_listen() -> String {
    "127.0.0.1:5432".to_string()
}

fn default_catalog_name() -> String {
    "ice".to_string()
}

fn default_schema() -> String {
    "public".to_string()
}

fn default_group_commit_max_batch_rows() -> u64 {
    50_000
}

/// Listen address, DataFusion catalog name, and the Iceberg namespace used as `search_path`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgSection {
    #[serde(default = "default_listen")]
    pub listen: String,
    /// Startup `database` must equal this name. It is also the DataFusion catalog.
    #[serde(default = "default_catalog_name")]
    pub catalog_name: String,
    /// Initial `search_path`. Unqualified table names resolve here.
    #[serde(default = "default_schema")]
    pub schema: String,
    /// How long an append or merge-on-read `INSERT` waits for peers on the same table.
    /// `0` yields once, so a lone statement does not wait and statements already queued can share a snapshot.
    #[serde(default)]
    pub group_commit_linger_ms: u64,
    /// Row cap for one grouped `INSERT` commit. A statement larger than this commits alone.
    #[serde(default = "default_group_commit_max_batch_rows")]
    pub group_commit_max_batch_rows: u64,
}

fn default_metrics_role() -> String {
    "writer".to_string()
}

/// Prometheus listen on a Postgres process. Separate from the wire port.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsSection {
    /// When set, this process serves `GET /metrics` on that address.
    #[serde(default)]
    pub listen: Option<String>,
    /// Dedicated scrape token. Required when `listen` is set. Not a PG password.
    #[serde(default)]
    pub scrape_token: Option<String>,
    /// `writer`, `query`, or `maintain`. Stamped on producer series.
    #[serde(default = "default_metrics_role")]
    pub role: String,
    /// Replica or listen identity. Defaults to `listen` when omitted.
    #[serde(default)]
    pub instance: Option<String>,
}

impl Default for MetricsSection {
    fn default() -> Self {
        Self {
            listen: None,
            scrape_token: None,
            role: default_metrics_role(),
            instance: None,
        }
    }
}

/// Optional per-table policy for `iceberg-pg-server`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgTableSection {
    /// Page and row-group defaults applied when `CREATE INDEX` omits those `WITH` keys.
    #[serde(default)]
    pub index_defaults: Option<IndexDefaults>,
}

/// Process configuration. Passwords are the read, write, and admin token lists.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PgConfig {
    pub pg: PgSection,
    pub catalog: CatalogSection,
    #[serde(default)]
    pub metrics: MetricsSection,
    #[serde(default)]
    pub read_tokens: Vec<String>,
    #[serde(default)]
    pub write_tokens: Vec<String>,
    #[serde(default)]
    pub admin_tokens: Vec<String>,
    /// Per-table policy keyed `namespace.table`. Empty means crate defaults only.
    #[serde(default)]
    pub tables: BTreeMap<String, PgTableSection>,
}

impl PgConfig {
    pub fn from_path(path: &Path) -> iceberg::Result<Self> {
        let text = std::fs::read_to_string(path).map_err(ext("read postgres config"))?;
        let mut config: Self = serde_saphyr::from_str(&text).map_err(ext("parse postgres config"))?;
        config.expand(|name| std::env::var(name).ok())?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> iceberg::Result<()> {
        if self.pg.listen.parse::<SocketAddr>().is_err() {
            return Err(invalid(format!("pg.listen {} is not an address", self.pg.listen)));
        }
        if self.pg.catalog_name.is_empty() {
            return Err(invalid("pg.catalog_name is empty"));
        }
        if self.pg.schema.is_empty() {
            return Err(invalid("pg.schema is empty"));
        }
        if let Some(listen) = &self.metrics.listen {
            if listen.parse::<SocketAddr>().is_err() {
                return Err(invalid(format!("metrics.listen {listen} is not an address")));
            }
            match self.metrics.scrape_token.as_deref() {
                Some(token) if !token.is_empty() => {}
                _ => return Err(invalid("metrics.scrape_token is required when metrics.listen is set")),
            }
        }
        if !matches!(self.metrics.role.as_str(), "writer" | "query" | "maintain") {
            return Err(invalid(format!("metrics.role must be writer, query, or maintain, got {:?}", self.metrics.role)));
        }
        if self.read_tokens.is_empty() && self.write_tokens.is_empty() && self.admin_tokens.is_empty() {
            return Err(invalid("configure at least one of read_tokens, write_tokens, or admin_tokens"));
        }
        for (name, tokens) in [
            ("read_tokens", &self.read_tokens),
            ("write_tokens", &self.write_tokens),
            ("admin_tokens", &self.admin_tokens),
        ] {
            if tokens.iter().any(|t| t.is_empty()) {
                return Err(invalid(format!("{name} contains an empty token")));
            }
        }
        validate_catalog(&self.catalog)?;
        for (key, table) in &self.tables {
            let Some((ns, name)) = key.split_once('.') else {
                return Err(invalid(format!("table key {key:?} must be namespace.table")));
            };
            if ns.is_empty() || name.is_empty() || name.contains('.') || ns.contains('/') || name.contains('/') {
                return Err(invalid(format!("table key {key:?} must be a single namespace and table")));
            }
            if let Some(defaults) = &table.index_defaults {
                if defaults.page_size_bytes == Some(0) {
                    return Err(invalid(format!("{key} index_defaults.page_size_bytes must be > 0")));
                }
                if defaults.page_row_limit == Some(0) {
                    return Err(invalid(format!("{key} index_defaults.page_row_limit must be > 0")));
                }
                if defaults.row_group_size_bytes == Some(0) {
                    return Err(invalid(format!("{key} index_defaults.row_group_size_bytes must be > 0")));
                }
                if defaults.row_group_row_limit == Some(0) {
                    return Err(invalid(format!("{key} index_defaults.row_group_row_limit must be > 0")));
                }
            }
        }
        Ok(())
    }

    /// Index defaults keyed `namespace.table` for [`crate::sql::IndexedSession`].
    pub fn index_defaults_map(&self) -> HashMap<String, IndexDefaults> {
        self.tables
            .iter()
            .filter_map(|(key, table)| table.index_defaults.clone().map(|defaults| (key.clone(), defaults)))
            .collect()
    }

    fn expand(&mut self, get: impl Fn(&str) -> Option<String>) -> iceberg::Result<()> {
        self.pg.listen = expand_with(&self.pg.listen, &get)?;
        self.pg.catalog_name = expand_with(&self.pg.catalog_name, &get)?;
        self.pg.schema = expand_with(&self.pg.schema, &get)?;
        expand_opt(&mut self.metrics.listen, &get)?;
        expand_opt(&mut self.metrics.scrape_token, &get)?;
        expand_opt(&mut self.metrics.instance, &get)?;
        self.metrics.role = expand_with(&self.metrics.role, &get)?;
        expand_list(&mut self.read_tokens, &get)?;
        expand_list(&mut self.write_tokens, &get)?;
        expand_list(&mut self.admin_tokens, &get)?;
        expand_opt(&mut self.catalog.uri, &get)?;
        expand_opt(&mut self.catalog.warehouse, &get)?;
        expand_opt(&mut self.catalog.prefix, &get)?;
        expand_opt(&mut self.catalog.token, &get)?;
        expand_opt(&mut self.catalog.storage.endpoint, &get)?;
        expand_opt(&mut self.catalog.storage.access_key_id, &get)?;
        expand_opt(&mut self.catalog.storage.secret_access_key, &get)?;
        expand_opt(&mut self.catalog.storage.region, &get)?;
        expand_opt(&mut self.catalog.storage.warehouse_path, &get)?;
        Ok(())
    }
}

fn expand_list(list: &mut [String], get: &impl Fn(&str) -> Option<String>) -> iceberg::Result<()> {
    for item in list {
        *item = expand_with(item, get)?;
    }
    Ok(())
}

fn expand_opt(value: &mut Option<String>, get: &impl Fn(&str) -> Option<String>) -> iceberg::Result<()> {
    if let Some(v) = value {
        *v = expand_with(v, get)?;
    }
    Ok(())
}

fn expand_with(input: &str, get: &impl Fn(&str) -> Option<String>) -> iceberg::Result<String> {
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

    #[test]
    fn example_pg_yaml_parses() {
        let text = r#"
pg:
  listen: "0.0.0.0:5432"
  catalog_name: ice
  schema: metering
  group_commit_linger_ms: 500
  group_commit_max_batch_rows: 50000
catalog:
  type: rest
  uri: "http://polaris:8181/api/catalog"
  warehouse: "${CATALOG_NAME}"
  prefix: "${CATALOG_NAME}"
  token: "${CATALOG_TOKEN}"
  storage:
    type: s3
    endpoint: "http://seaweedfs:8333"
    access_key_id: "${AWS_ACCESS_KEY_ID}"
    secret_access_key: "${AWS_SECRET_ACCESS_KEY}"
    region: "us-east-1"
    path_style_access: true
read_tokens: ["${READ_TOKEN}"]
write_tokens: ["${WRITE_TOKEN}"]
admin_tokens: ["${ADMIN_TOKEN}"]
tables:
  "metering.meter_readings":
    index_defaults:
      page_size_bytes: 65536
      page_row_limit: 1000
      row_group_size_bytes: 8388608
      row_group_row_limit: 50000
"#;
        let mut config: PgConfig = serde_saphyr::from_str(text).unwrap();
        config
            .expand(|name| match name {
                "CATALOG_NAME" | "CATALOG_TOKEN" | "AWS_ACCESS_KEY_ID" | "AWS_SECRET_ACCESS_KEY" | "READ_TOKEN" | "WRITE_TOKEN" | "ADMIN_TOKEN" => {
                    Some(format!("test-{name}"))
                }
                _ => None,
            })
            .unwrap();
        config.validate().unwrap();
        assert_eq!(config.pg.listen, "0.0.0.0:5432");
        assert_eq!(config.pg.schema, "metering");
        assert_eq!(config.catalog.warehouse.as_deref(), Some("test-CATALOG_NAME"));
        assert_eq!(config.read_tokens, vec!["test-READ_TOKEN".to_string()]);
        assert!(config.metrics.listen.is_none());
        let defaults = config.tables["metering.meter_readings"].index_defaults.as_ref().unwrap();
        assert_eq!(defaults.page_size_bytes, Some(65536));
        assert_eq!(defaults.page_row_limit, Some(1000));
        assert_eq!(defaults.row_group_size_bytes, Some(8388608));
        assert_eq!(defaults.row_group_row_limit, Some(50000));
    }

    #[test]
    fn metrics_listen_requires_scrape_token() {
        let text = r#"
pg:
  listen: "127.0.0.1:5432"
catalog:
  type: memory
  storage:
    type: local
    warehouse_path: "/tmp/ice"
metrics:
  listen: "127.0.0.1:9091"
admin_tokens: ["admin"]
"#;
        let mut config: PgConfig = serde_saphyr::from_str(text).unwrap();
        config.expand(|_| None).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("metrics.scrape_token"), "{err}");
    }

    #[test]
    fn rejects_zero_index_defaults() {
        let text = r#"
pg:
  listen: "127.0.0.1:5432"
catalog:
  type: memory
  storage:
    type: local
    warehouse_path: /tmp/iceberg
admin_tokens: ["secret"]
tables:
  "ns.orders":
    index_defaults:
      page_size_bytes: 0
"#;
        let config: PgConfig = serde_saphyr::from_str(text).unwrap();
        let err = config.validate().unwrap_err();
        assert!(err.to_string().contains("page_size_bytes must be > 0"), "{err}");
    }
}
