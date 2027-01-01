//! Index registry stored in the base table's properties under `ext.index.<name>`.

use std::collections::BTreeMap;

use iceberg::spec::{TableMetadata, Transform};
use iceberg::{NamespaceIdent, Result, TableIdent};
use serde::{Deserialize, Serialize};

use crate::error::{ext, invalid};

/// Property key prefix used for index definitions on the base table.
pub const INDEX_PROPERTY_PREFIX: &str = "ext.index.";

/// Format version of an index definition without included columns.
pub const DEFINITION_VERSION: u32 = 1;

/// Format version of an index definition that stores [`IndexDefinition::included`] columns.
/// Version 1 JSON (no `included` field) still loads.
pub const DEFINITION_VERSION_COVERING: u32 = 2;

/// How lookups and writers treat an index. Missing JSON field → [`IndexUse::Active`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexUse {
    /// Planner uses it; writers maintain it.
    #[default]
    Active,
    /// Writers maintain it; lookups ignore it (canary).
    Shadow,
    /// Lookups and writers ignore it. The index table is kept for re-enable.
    Disabled,
}

/// Who created the index. Missing JSON field → [`IndexOrigin::User`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IndexOrigin {
    #[default]
    User,
    Auto,
}

/// How an index is partitioned relative to the base table. Missing JSON field → [`PartitionStrategy::Global`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartitionStrategy {
    /// `bucket(N, index_key)` only. The default.
    #[default]
    Global,
    /// Base partition transforms, then `bucket(N, index_key)` as the last field.
    Aligned,
}

/// One base partition source stored on an aligned index.
///
/// `index_field_id` is a field of the index schema, never a copied base field id.
/// It is `1` when the source is the indexed column.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionSource {
    /// Base column name. Also the index column name when this source is stored as its own field.
    pub name: String,
    /// Field id of the column in the base table.
    pub field_id: i32,
    /// Field id of the column in the index schema that the partition spec reads.
    pub index_field_id: i32,
    /// Partition field name on the index spec.
    pub partition_name: String,
    /// Transform copied from the base partition spec.
    pub transform: Transform,
}

/// A top-level base column copied into the index next to the key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IncludedColumn {
    /// Column name in the base table and in the index table.
    pub name: String,
    /// Field id of the column in the base table schema.
    pub field_id: i32,
}

/// A secondary index attached to a base table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDefinition {
    /// Definition format version. `1` has no included columns; `2` may.
    pub version: u32,
    /// Index name, unique per base table.
    pub name: String,
    /// Indexed column of the base table (by name, resolved to `column_field_id`).
    pub column: String,
    /// Field id of the indexed column in the base table schema.
    pub column_field_id: i32,
    /// Namespace of the index table.
    pub index_namespace: Vec<String>,
    /// Name of the index table.
    pub index_table: String,
    /// Number of hash buckets (`bucket(N, index_key)` partitioning).
    pub buckets: u32,
    /// Rebuild generation; a rebuild writes a fresh index table and swaps the definition.
    pub generation: u32,
    /// Base table snapshot that the index fully covers. `None` = base was empty.
    pub synced_snapshot_id: Option<i64>,
    /// Sequence number of `synced_snapshot_id` (0 when empty).
    pub synced_sequence_number: i64,
    /// Payload columns stored beside the key. Empty for version 1.
    #[serde(default)]
    pub included: Vec<IncludedColumn>,
    /// Planner/writer mode. Missing field loads as [`IndexUse::Active`].
    #[serde(default)]
    pub use_state: IndexUse,
    /// Missing field loads as [`IndexOrigin::User`] (never auto-disabled).
    #[serde(default)]
    pub origin: IndexOrigin,
    /// Missing field loads as [`PartitionStrategy::Global`].
    #[serde(default)]
    pub strategy: PartitionStrategy,
    /// Base partition sources for [`PartitionStrategy::Aligned`]. Empty for a global index.
    #[serde(default)]
    pub partition_sources: Vec<PartitionSource>,
    /// Base partition spec ids that existed when an aligned index was created.
    /// A spec id outside this list fails refresh and asks for a rebuild.
    #[serde(default)]
    pub partition_spec_ids: Vec<i32>,
}

impl IndexDefinition {
    /// Identifier of the index table.
    ///
    /// # Errors
    ///
    /// Returns an error when the stored namespace is not a valid Iceberg namespace.
    pub fn index_ident(&self) -> Result<TableIdent> {
        Ok(TableIdent::new(
            NamespaceIdent::from_vec(self.index_namespace.clone())?,
            self.index_table.clone(),
        ))
    }

    /// Property key of this definition.
    pub fn property_key(&self) -> String {
        property_key(&self.name)
    }

    /// Serialize to the property value.
    ///
    /// # Errors
    ///
    /// Returns an error when the definition cannot be serialized as JSON.
    pub fn to_property_value(&self) -> Result<String> {
        serde_json::to_string(self).map_err(ext("serialize index definition"))
    }

    /// Lookups may use this definition.
    pub fn planner_visible(&self) -> bool {
        self.use_state == IndexUse::Active
    }

    /// Writers append entries for new data files.
    pub fn is_maintained(&self) -> bool {
        self.use_state != IndexUse::Disabled
    }

    /// Parse a property value.
    ///
    /// # Errors
    ///
    /// Returns an error when the JSON is invalid or the definition version is unsupported.
    pub fn from_property_value(value: &str) -> Result<Self> {
        let def: Self = serde_json::from_str(value).map_err(ext("parse index definition"))?;
        match def.version {
            DEFINITION_VERSION if def.included.is_empty() => {}
            DEFINITION_VERSION => {
                return Err(invalid(format!("index {} is definition version 1 and cannot store included columns", def.name)));
            }
            DEFINITION_VERSION_COVERING => {}
            other => {
                return Err(invalid(format!("unsupported index definition version {other} for index {}", def.name)));
            }
        }
        Ok(def)
    }
}

/// Property key for an index name.
pub fn property_key(name: &str) -> String {
    format!("{INDEX_PROPERTY_PREFIX}{name}")
}

/// Index name used for optimizer-created indexes (`auto_<column>`).
///
/// # Errors
///
/// Returns an error when the generated name is not `[A-Za-z0-9_]+`.
#[cfg(feature = "server")]
pub fn auto_index_name(column: &str) -> Result<String> {
    let name = format!("auto_{column}");
    validate_index_name(&name)?;
    Ok(name)
}

/// Validate an index name: `[a-zA-Z0-9_]+`.
///
/// # Errors
///
/// Returns an error when `name` is empty or contains a character outside `[A-Za-z0-9_]`.
pub fn validate_index_name(name: &str) -> Result<()> {
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(invalid(format!("invalid index name {name:?}, expected [A-Za-z0-9_]+")));
    }
    Ok(())
}

/// All index definitions of a base table, keyed by name.
///
/// # Errors
///
/// Returns an error when a stored definition is invalid.
pub fn list_indexes(metadata: &TableMetadata) -> Result<BTreeMap<String, IndexDefinition>> {
    metadata
        .properties()
        .iter()
        .filter_map(|(k, v)| k.strip_prefix(INDEX_PROPERTY_PREFIX).map(|n| (n, v)))
        .map(|(n, v)| Ok((n.to_string(), IndexDefinition::from_property_value(v)?)))
        .collect()
}

/// Find an index by name.
///
/// # Errors
///
/// Returns an error when the stored definition is invalid.
pub fn get_index(metadata: &TableMetadata, name: &str) -> Result<Option<IndexDefinition>> {
    metadata
        .properties()
        .get(&property_key(name))
        .map(|v| IndexDefinition::from_property_value(v))
        .transpose()
}

/// Find an **active** index on the given column (first by name order). Shadow and
/// disabled definitions are skipped so lookups fall back to a scan.
///
/// # Errors
///
/// Returns an error when a stored definition is invalid.
pub fn find_index_for_column(metadata: &TableMetadata, column: &str) -> Result<Option<IndexDefinition>> {
    Ok(list_indexes(metadata)?.into_values().find(|d| d.column == column && d.planner_visible()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip() {
        let d = IndexDefinition {
            version: DEFINITION_VERSION,
            name: "idx_email".into(),
            column: "email".into(),
            column_field_id: 2,
            index_namespace: vec!["ns".into()],
            index_table: "orders__idx_email".into(),
            buckets: 16,
            generation: 0,
            synced_snapshot_id: Some(42),
            synced_sequence_number: 3,
            included: vec![],
            use_state: IndexUse::Active,
            origin: IndexOrigin::User,
            strategy: PartitionStrategy::Global,
            partition_sources: vec![],
            partition_spec_ids: vec![],
        };
        let v = d.to_property_value().unwrap();
        assert_eq!(IndexDefinition::from_property_value(&v).unwrap(), d);
        assert_eq!(d.property_key(), "ext.index.idx_email");
    }

    #[test]
    fn version_one_json_still_loads() {
        let v1 = r#"{"version":1,"name":"idx_email","column":"email","column_field_id":2,"index_namespace":["ns"],"index_table":"orders__idx_email","buckets":16,"generation":0,"synced_snapshot_id":42,"synced_sequence_number":3}"#;
        let def = IndexDefinition::from_property_value(v1).unwrap();
        assert_eq!(def.version, DEFINITION_VERSION);
        assert!(def.included.is_empty());
        assert_eq!(def.use_state, IndexUse::Active);
        assert_eq!(def.origin, IndexOrigin::User);
        assert_eq!(def.strategy, PartitionStrategy::Global);
        assert!(def.partition_sources.is_empty());
        let v1_with_include = r#"{"version":1,"name":"idx_email","column":"email","column_field_id":2,"index_namespace":["ns"],"index_table":"orders__idx_email","buckets":16,"generation":0,"synced_snapshot_id":null,"synced_sequence_number":0,"included":[{"name":"amount","field_id":3}]}"#;
        assert!(IndexDefinition::from_property_value(v1_with_include).is_err());
    }

    #[test]
    fn names() {
        assert!(validate_index_name("idx_1").is_ok());
        assert!(validate_index_name("").is_err());
        assert!(validate_index_name("a.b").is_err());
    }

    #[test]
    fn serde_index_use_default_active() {
        let v1 = r#"{"version":1,"name":"idx_email","column":"email","column_field_id":2,"index_namespace":["ns"],"index_table":"orders__idx_email","buckets":16,"generation":0,"synced_snapshot_id":42,"synced_sequence_number":3}"#;
        let def = IndexDefinition::from_property_value(v1).unwrap();
        assert_eq!(def.use_state, IndexUse::Active);
        assert_eq!(def.origin, IndexOrigin::User);
        assert!(def.planner_visible() && def.is_maintained());
        let mut shadow = def.clone();
        shadow.use_state = IndexUse::Shadow;
        shadow.origin = IndexOrigin::Auto;
        assert!(!shadow.planner_visible() && shadow.is_maintained());
        shadow.use_state = IndexUse::Disabled;
        assert!(!shadow.planner_visible() && !shadow.is_maintained());
    }
}
