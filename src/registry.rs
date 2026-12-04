//! Index registry stored in the base table's properties under `ext.index.<name>`.

use std::collections::BTreeMap;

use iceberg::spec::TableMetadata;
use iceberg::{NamespaceIdent, Result, TableIdent};
use serde::{Deserialize, Serialize};

use crate::error::{ext, invalid};

/// Property key prefix used for index definitions on the base table.
pub const INDEX_PROPERTY_PREFIX: &str = "ext.index.";

/// Format version of the index definition JSON.
pub const DEFINITION_VERSION: u32 = 1;

/// A secondary index attached to a base table.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDefinition {
    /// Definition format version.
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
}

impl IndexDefinition {
    /// Identifier of the index table.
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
    pub fn to_property_value(&self) -> Result<String> {
        serde_json::to_string(self).map_err(ext("serialize index definition"))
    }

    /// Parse a property value.
    pub fn from_property_value(value: &str) -> Result<Self> {
        let def: Self = serde_json::from_str(value).map_err(ext("parse index definition"))?;
        if def.version != DEFINITION_VERSION {
            return Err(invalid(format!("unsupported index definition version {} for index {}", def.version, def.name)));
        }
        Ok(def)
    }
}

/// Property key for an index name.
pub fn property_key(name: &str) -> String {
    format!("{INDEX_PROPERTY_PREFIX}{name}")
}

/// Validate an index name: `[a-zA-Z0-9_]+`.
pub fn validate_index_name(name: &str) -> Result<()> {
    if name.is_empty() || !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(invalid(format!("invalid index name {name:?}, expected [A-Za-z0-9_]+")));
    }
    Ok(())
}

/// All index definitions of a base table, keyed by name.
pub fn list_indexes(metadata: &TableMetadata) -> Result<BTreeMap<String, IndexDefinition>> {
    metadata
        .properties()
        .iter()
        .filter_map(|(k, v)| k.strip_prefix(INDEX_PROPERTY_PREFIX).map(|n| (n, v)))
        .map(|(n, v)| Ok((n.to_string(), IndexDefinition::from_property_value(v)?)))
        .collect()
}

/// Find an index by name.
pub fn get_index(metadata: &TableMetadata, name: &str) -> Result<Option<IndexDefinition>> {
    metadata
        .properties()
        .get(&property_key(name))
        .map(|v| IndexDefinition::from_property_value(v))
        .transpose()
}

/// Find an index on the given column (first by name order).
pub fn find_index_for_column(metadata: &TableMetadata, column: &str) -> Result<Option<IndexDefinition>> {
    Ok(list_indexes(metadata)?.into_values().find(|d| d.column == column))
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
        };
        let v = d.to_property_value().unwrap();
        assert_eq!(IndexDefinition::from_property_value(&v).unwrap(), d);
        assert_eq!(d.property_key(), "ext.index.idx_email");
    }

    #[test]
    fn names() {
        assert!(validate_index_name("idx_1").is_ok());
        assert!(validate_index_name("").is_err());
        assert!(validate_index_name("a.b").is_err());
    }
}
