//! Layout of the index table.
//!
//! | id | field                  | type             |
//! |----|------------------------|------------------|
//! | 1  | `index_key`            | indexed col type |
//! | 2  | `file_path`            | string           |
//! | 3  | `pos`                  | long             |
//! | 4  | `data_sequence_number` | long             |
//!
//! Partitioned by `bucket(N, index_key)`, sorted by `index_key`.
//!
//! A `(file_path, pos)` pointer is immutable (Iceberg data files are never modified), so
//! entries never become *wrong*, only *dead*: dead pointers are removed at query time by
//! intersecting with the live files of the base snapshot and applying its deletes, and
//! physically by index compaction (phase 4).

use std::sync::Arc;

use iceberg::Result;
use iceberg::spec::{NestedField, NullOrder, PrimitiveType, Schema, SortDirection, SortField, SortOrder, Transform, Type, UnboundPartitionSpec};

use crate::error::feature;

pub const COL_KEY: &str = "index_key";
pub const COL_FILE: &str = "file_path";
pub const COL_POS: &str = "pos";
pub const COL_SEQ: &str = "data_sequence_number";

pub const FIELD_KEY: i32 = 1;
pub const FIELD_FILE: i32 = 2;
pub const FIELD_POS: i32 = 3;
pub const FIELD_SEQ: i32 = 4;

/// Types that can be indexed (must support equality + bucket transform).
pub fn check_indexable(ty: &Type) -> Result<()> {
    match ty {
        Type::Primitive(
            PrimitiveType::Int
            | PrimitiveType::Long
            | PrimitiveType::String
            | PrimitiveType::Date
            | PrimitiveType::Uuid
            | PrimitiveType::Binary
            | PrimitiveType::Decimal { .. }
            | PrimitiveType::Timestamp
            | PrimitiveType::Timestamptz,
        ) => Ok(()),
        other => Err(feature(format!("column type {other} cannot be indexed"))),
    }
}

/// Index table schema for the given key type.
pub fn index_schema(key_type: &Type) -> Result<Schema> {
    check_indexable(key_type)?;
    Schema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            Arc::new(NestedField::optional(FIELD_KEY, COL_KEY, key_type.clone())),
            Arc::new(NestedField::required(FIELD_FILE, COL_FILE, Type::Primitive(PrimitiveType::String))),
            Arc::new(NestedField::required(FIELD_POS, COL_POS, Type::Primitive(PrimitiveType::Long))),
            Arc::new(NestedField::required(FIELD_SEQ, COL_SEQ, Type::Primitive(PrimitiveType::Long))),
        ])
        .build()
}

pub fn index_partition_spec(buckets: u32) -> Result<UnboundPartitionSpec> {
    UnboundPartitionSpec::builder()
        .with_spec_id(0)
        .add_partition_field(FIELD_KEY, format!("{COL_KEY}_bucket"), Transform::Bucket(buckets))
        .map(|b| b.build())
}

pub fn index_sort_order(schema: &Schema) -> Result<SortOrder> {
    SortOrder::builder()
        .with_order_id(1)
        .with_sort_field(SortField {
            source_id: FIELD_KEY,
            transform: Transform::Identity,
            direction: SortDirection::Ascending,
            null_order: NullOrder::First,
        })
        .build(schema)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layout() {
        let s = index_schema(&Type::Primitive(PrimitiveType::String)).unwrap();
        assert_eq!(s.field_by_name(COL_POS).unwrap().id, FIELD_POS);
        index_partition_spec(16).unwrap().bind(Arc::new(s.clone())).unwrap();
        index_sort_order(&s).unwrap();
        assert!(index_schema(&Type::Primitive(PrimitiveType::Double)).is_err());
    }
}
