use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use iceberg::spec::{FormatVersion, NestedField, PrimitiveType, Schema, Type};
use iceberg::{Catalog, CatalogBuilder, NamespaceIdent, TableCreation, TableIdent};
use iceberg_catalog_rest::{REST_CATALOG_PROP_URI, REST_CATALOG_PROP_WAREHOUSE, RestCatalogBuilder};
use iceberg_index_ext::{CreateIndexOptions, IndexManager};
use serde_json::Value;

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}

async fn fetch_polaris_token(uri: &str, client_id: &str, client_secret: &str) -> Result<String, Box<dyn std::error::Error>> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()?;
    let url = format!("{uri}/v1/oauth/tokens");
    println!("Fetching token from {url}...");
    let resp: Value = client
        .post(&url)
        .form(&[
            ("grant_type", "client_credentials"),
            ("client_id", client_id),
            ("client_secret", client_secret),
            ("scope", "PRINCIPAL_ROLE:ALL"),
        ])
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let token = resp["access_token"]
        .as_str()
        .ok_or("missing access_token in response")?
        .to_string();
    Ok(token)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let polaris_uri = env_or("POLARIS_URI", "http://polaris:8181/api/catalog");
    let catalog_name = env_or("CATALOG_NAME", "loadtest");
    let client_id = env_or("ROOT_CLIENT_ID", "root");
    let client_secret = env_or("ROOT_CLIENT_SECRET", "s3cr3t");
    let s3_endpoint = env_or("S3_ENDPOINT", "http://seaweedfs:8333");
    let s3_access_key = env_or("S3_ACCESS_KEY", "admin");
    let s3_secret_key = env_or("S3_SECRET_KEY", "secret");
    let s3_region = env_or("S3_REGION", "us-east-1");

    println!("Waiting for Polaris catalog to be accessible at {polaris_uri}...");
    let mut token = String::new();
    for attempt in 1..=30 {
        match fetch_polaris_token(&polaris_uri, &client_id, &client_secret).await {
            Ok(t) => {
                token = t;
                println!("Obtained Polaris OAuth token on attempt {attempt}");
                break;
            }
            Err(e) => {
                println!("Attempt {attempt}/30 failed: {e}. Retrying in 2 seconds...");
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
    }
    if token.is_empty() {
        return Err("Failed to obtain Polaris OAuth token after 30 attempts".into());
    }

    let props = HashMap::from([
        (REST_CATALOG_PROP_URI.to_string(), polaris_uri.clone()),
        (REST_CATALOG_PROP_WAREHOUSE.to_string(), catalog_name.clone()),
        ("token".to_string(), token.clone()),
        ("prefix".to_string(), catalog_name.clone()),
        ("s3.endpoint".to_string(), s3_endpoint.clone()),
        ("s3.access-key-id".to_string(), s3_access_key.clone()),
        ("s3.secret-access-key".to_string(), s3_secret_key.clone()),
        ("s3.region".to_string(), s3_region.clone()),
        ("s3.path-style-access".to_string(), "true".to_string()),
        ("s3.disable-config-load".to_string(), "true".to_string()),
        ("s3.disable-ec2-metadata".to_string(), "true".to_string()),
    ]);

    let factory = Arc::new(iceberg_storage_opendal::OpenDalStorageFactory::S3 {
        customized_credential_load: None,
    });
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(factory)
        .load("polaris", props)
        .await?;
    let catalog: Arc<dyn Catalog> = Arc::new(catalog);

    // 1. Create namespace `metering`
    let ns = NamespaceIdent::new("metering".to_string());
    if !catalog.namespace_exists(&ns).await? {
        println!("Creating namespace `metering`...");
        catalog.create_namespace(&ns, HashMap::new()).await?;
    } else {
        println!("Namespace `metering` already exists.");
    }

    // 2. Create table `meter_readings` (Iceberg Format V2)
    let ident = TableIdent::new(ns.clone(), "meter_readings".to_string());
    if !catalog.table_exists(&ident).await? {
        println!("Creating table `metering.meter_readings` (Format V2)...");
        let schema = Schema::builder()
            .with_fields(vec![
                Arc::new(NestedField::required(1, "surrogate_key", Type::Primitive(PrimitiveType::String))),
                Arc::new(NestedField::required(2, "interval_id", Type::Primitive(PrimitiveType::String))),
                Arc::new(NestedField::required(3, "eic_code", Type::Primitive(PrimitiveType::String))),
                Arc::new(NestedField::required(4, "interval_start", Type::Primitive(PrimitiveType::Timestamp))),
                Arc::new(NestedField::required(5, "interval_end", Type::Primitive(PrimitiveType::Timestamp))),
                Arc::new(NestedField::required(6, "reading_type", Type::Primitive(PrimitiveType::String))),
                Arc::new(NestedField::required(7, "value", Type::Primitive(PrimitiveType::Double))),
                Arc::new(NestedField::required(8, "status", Type::Primitive(PrimitiveType::String))),
                Arc::new(NestedField::required(9, "active", Type::Primitive(PrimitiveType::Boolean))),
                Arc::new(NestedField::required(10, "received_at", Type::Primitive(PrimitiveType::Timestamp))),
            ])
            .build()?;
        let creation = TableCreation::builder()
            .name("meter_readings".into())
            .schema(schema)
            .format_version(FormatVersion::V2)
            .build();
        catalog.create_table(&ns, creation).await?;
        println!("Table `metering.meter_readings` created successfully.");
    } else {
        println!("Table `metering.meter_readings` already exists.");
    }

    // 3. Create secondary indexes
    let mgr = IndexManager::new(catalog.clone());
    let existing_indexes = mgr.list_indexes(&ident).await?;
    let index_names: Vec<String> = existing_indexes.into_iter().map(|idx| idx.name).collect();

    // Primary key index for Merge-On-Read
    if !index_names.contains(&"idx_surrogate_key".to_string()) {
        println!("Creating secondary index `idx_surrogate_key` on `surrogate_key` (64 buckets)...");
        mgr.create_index(
            &ident,
            "idx_surrogate_key",
            "surrogate_key",
            CreateIndexOptions {
                buckets: 64,
                ..Default::default()
            },
        )
        .await?;
        println!("Secondary index `idx_surrogate_key` created.");
    } else {
        println!("Secondary index `idx_surrogate_key` already exists.");
    }

    // Covering index on interval_id for fast lookup of previous interval values
    if !index_names.contains(&"idx_interval_id".to_string()) {
        println!("Creating secondary covering index `idx_interval_id` on `interval_id` with INCLUDE (surrogate_key, value, status, active)...");
        mgr.create_index(
            &ident,
            "idx_interval_id",
            "interval_id",
            CreateIndexOptions {
                buckets: 64,
                included: vec![
                    "surrogate_key".to_string(),
                    "value".to_string(),
                    "status".to_string(),
                    "active".to_string(),
                ],
                ..Default::default()
            },
        )
        .await?;
        println!("Secondary index `idx_interval_id` created.");
    } else {
        println!("Secondary index `idx_interval_id` already exists.");
    }

    std::fs::write("/tmp/init-done", "ready")?;
    println!("Initialization completed successfully. /tmp/init-done written.");
    Ok(())
}
