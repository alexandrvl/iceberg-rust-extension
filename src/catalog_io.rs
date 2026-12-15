//! Open a memory or REST Iceberg catalog. Shared by the HTTP server and the Postgres frontend.

use std::collections::HashMap;
use std::sync::Arc;

use iceberg::io::{
    LocalFsStorageFactory, S3_ACCESS_KEY_ID, S3_DISABLE_CONFIG_LOAD, S3_DISABLE_EC2_METADATA, S3_ENDPOINT, S3_PATH_STYLE_ACCESS, S3_REGION,
    S3_SECRET_ACCESS_KEY,
};
use iceberg::memory::{MEMORY_CATALOG_WAREHOUSE, MemoryCatalogBuilder};
use iceberg::{Catalog, CatalogBuilder, Result};
use serde::Deserialize;

use crate::commit::{CatalogSwapCommitter, TableCommitter};
use crate::error::invalid;
use crate::rest_commit::RestCommitter;

fn default_true() -> bool {
    true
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

impl StorageSection {
    /// Build an S3 [`OpendalFileLister`](crate::OpendalFileLister) suitable for the given table location.
    pub fn build_s3_lister(&self, location: &str) -> Result<crate::OpendalFileLister> {
        let parts = crate::pointer_path::split_uri(location)
            .ok_or_else(|| iceberg::Error::new(iceberg::ErrorKind::DataInvalid, format!("Invalid S3 location: {location}")))?;
        let bucket = parts.authority;
        if bucket.is_empty() {
            return Err(iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                format!("Missing bucket in S3 location: {location}"),
            ));
        }

        let mut cfg = opendal::services::S3Config::default();
        cfg.bucket = bucket.to_string();
        cfg.enable_virtual_host_style = !self.path_style_access;
        if let Some(v) = &self.endpoint {
            cfg.endpoint = Some(v.clone());
        }
        if let Some(v) = &self.access_key_id {
            cfg.access_key_id = Some(v.clone());
        }
        if let Some(v) = &self.secret_access_key {
            cfg.secret_access_key = Some(v.clone());
        }
        if let Some(v) = &self.region {
            cfg.region = Some(v.clone());
        }
        if self.access_key_id.is_some() {
            cfg.disable_config_load = true;
            cfg.disable_ec2_metadata = true;
        }

        use opendal::Configurator;
        let op = opendal::Operator::new(cfg.into_builder())
            .map_err(|e| iceberg::Error::new(iceberg::ErrorKind::Unexpected, "failed to build opendal operator").with_source(e))?;

        Ok(crate::OpendalFileLister::s3(op, bucket))
    }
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

/// Open the catalog and the committer described by `section`.
pub async fn connect(section: &CatalogSection) -> Result<(Arc<dyn Catalog>, Arc<dyn TableCommitter>)> {
    match section.kind {
        CatalogKind::Memory => {
            let path = section.storage.warehouse_path.clone().unwrap_or_default();
            let catalog = MemoryCatalogBuilder::default()
                .with_storage_factory(Arc::new(LocalFsStorageFactory))
                .load("memory", HashMap::from([(MEMORY_CATALOG_WAREHOUSE.to_string(), path)]))
                .await?;
            let catalog: Arc<dyn Catalog> = Arc::new(catalog);
            let committer: Arc<dyn TableCommitter> = Arc::new(CatalogSwapCommitter::new(catalog.clone()));
            Ok((catalog, committer))
        }
        CatalogKind::Rest => {
            let uri = section.uri.clone().unwrap_or_default();
            let prefix = section.prefix.clone().unwrap_or_default();
            let mut props = HashMap::new();
            props.insert(iceberg_catalog_rest::REST_CATALOG_PROP_URI.to_string(), uri.clone());
            if let Some(w) = &section.warehouse {
                props.insert(iceberg_catalog_rest::REST_CATALOG_PROP_WAREHOUSE.to_string(), w.clone());
            }
            if let Some(t) = &section.token {
                props.insert("token".to_string(), t.clone());
            }
            if !prefix.is_empty() {
                props.insert("prefix".to_string(), prefix.clone());
            }
            let factory: Arc<dyn iceberg::io::StorageFactory> = match section.storage.kind {
                StorageKind::Local => Arc::new(LocalFsStorageFactory),
                StorageKind::S3 => {
                    if let Some(v) = &section.storage.endpoint {
                        props.insert(S3_ENDPOINT.to_string(), v.clone());
                    }
                    if let Some(v) = &section.storage.access_key_id {
                        props.insert(S3_ACCESS_KEY_ID.to_string(), v.clone());
                    }
                    if let Some(v) = &section.storage.secret_access_key {
                        props.insert(S3_SECRET_ACCESS_KEY.to_string(), v.clone());
                    }
                    if let Some(v) = &section.storage.region {
                        props.insert(S3_REGION.to_string(), v.clone());
                    }
                    props.insert(
                        S3_PATH_STYLE_ACCESS.to_string(),
                        if section.storage.path_style_access { "true" } else { "false" }.to_string(),
                    );
                    if section.storage.access_key_id.is_some() {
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
            if let Some(t) = &section.token {
                committer = committer.with_token(t.clone());
            }
            Ok((catalog, Arc::new(committer)))
        }
    }
}

/// Reject a catalog section that cannot be opened. Callers add their own listener checks.
pub fn validate_catalog(section: &CatalogSection) -> Result<()> {
    match section.kind {
        CatalogKind::Rest => {
            if section.uri.as_deref().unwrap_or("").is_empty() {
                return Err(invalid("catalog.uri is required for a rest catalog"));
            }
            if section.prefix.is_none() {
                return Err(invalid(
                    "catalog.prefix is required for a rest catalog (use \"\" when the catalog has no prefix)",
                ));
            }
        }
        CatalogKind::Memory => {
            if section.storage.kind != StorageKind::Local {
                return Err(invalid("a memory catalog uses local storage"));
            }
            if section.storage.warehouse_path.as_deref().unwrap_or("").is_empty() {
                return Err(invalid("catalog.storage.warehouse_path is required for a memory catalog"));
            }
        }
    }
    if section.token.as_deref() == Some("") {
        return Err(invalid("catalog.token is empty"));
    }
    Ok(())
}
