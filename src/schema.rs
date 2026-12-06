//! Layout of the index table.
//!
//! | id | field                  | type             |
//! |----|------------------------|------------------|
//! | 1  | `index_key`            | indexed col type |
//! | 2  | `file_path`            | string           |
//! | 3  | `pos`                  | long             |
//! | 4  | `data_sequence_number` | long             |
//! | 5+ | included column names  | base column type |
//!
//! Partitioned by `bucket(N, index_key)`, sorted by `index_key`. The index table is always
//! Iceberg format version 3, independent of the base table. Included columns are
//! definition version 2: top-level primitives, nullability copied from the base field.
//!
//! A `(file_path, pos)` pointer is immutable (Iceberg data files are never modified), so
//! entries never become *wrong*, only *dead*: dead pointers are removed at query time by
//! intersecting with the live files of the base snapshot and applying its deletes, and
//! physically by index compaction (phase 4).

use std::sync::Arc;

use iceberg::Result;
use iceberg::spec::{NestedField, NullOrder, PrimitiveType, Schema, SortDirection, SortField, SortOrder, Transform, Type, UnboundPartitionSpec};

use crate::error::{feature, invalid};
use crate::registry::IncludedColumn;

pub const COL_KEY: &str = "index_key";
pub const COL_FILE: &str = "file_path";
pub const COL_POS: &str = "pos";
pub const COL_SEQ: &str = "data_sequence_number";

pub const FIELD_KEY: i32 = 1;
pub const FIELD_FILE: i32 = 2;
pub const FIELD_POS: i32 = 3;
pub const FIELD_SEQ: i32 = 4;
/// First field id used for an included payload column.
pub const FIELD_INCLUDE_BASE: i32 = 5;

/// One included column as it is stored in the index schema.
#[derive(Debug, Clone)]
pub struct IncludedField {
    pub name: String,
    pub field_type: Type,
    pub required: bool,
}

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

/// Index table schema for the given key type and no included columns.
pub fn index_schema(key_type: &Type) -> Result<Schema> {
    index_schema_with(key_type, &[])
}

/// Index table schema. `included` columns are appended at field ids `5+` in order.
pub fn index_schema_with(key_type: &Type, included: &[IncludedField]) -> Result<Schema> {
    check_indexable(key_type)?;
    let mut fields = vec![
        Arc::new(NestedField::optional(FIELD_KEY, COL_KEY, key_type.clone())),
        Arc::new(NestedField::required(FIELD_FILE, COL_FILE, Type::Primitive(PrimitiveType::String))),
        Arc::new(NestedField::required(FIELD_POS, COL_POS, Type::Primitive(PrimitiveType::Long))),
        Arc::new(NestedField::required(FIELD_SEQ, COL_SEQ, Type::Primitive(PrimitiveType::Long))),
    ];
    let reserved = [COL_KEY, COL_FILE, COL_POS, COL_SEQ];
    for (i, col) in included.iter().enumerate() {
        if reserved.contains(&col.name.as_str()) {
            return Err(invalid(format!("included column {} collides with an index column", col.name)));
        }
        if !col.field_type.is_primitive() {
            return Err(feature(format!("included column {} is not a top-level primitive", col.name)));
        }
        let id = FIELD_INCLUDE_BASE + i as i32;
        let field = if col.required {
            NestedField::required(id, &col.name, col.field_type.clone())
        } else {
            NestedField::optional(id, &col.name, col.field_type.clone())
        };
        fields.push(Arc::new(field));
    }
    Schema::builder().with_schema_id(0).with_fields(fields).build()
}

/// Field id of included column `index` in the index schema.
pub fn included_field_id(index: usize) -> i32 {
    FIELD_INCLUDE_BASE + index as i32
}

/// Included columns of a definition, resolved against the base schema.
pub fn included_fields(base: &Schema, included: &[IncludedColumn]) -> Result<Vec<IncludedField>> {
    let mut names = std::collections::BTreeSet::new();
    included
        .iter()
        .map(|col| {
            if !names.insert(col.name.as_str()) {
                return Err(invalid(format!("included column {} is duplicated", col.name)));
            }
            let field = base
                .field_by_id(col.field_id)
                .ok_or_else(|| invalid(format!("included column {} was dropped", col.name)))?;
            if field.name != col.name {
                return Err(invalid(format!("included column {} does not match field id {}", col.name, col.field_id)));
            }
            if !field.field_type.is_primitive() {
                return Err(feature(format!("included column {} is not a top-level primitive", col.name)));
            }
            Ok(IncludedField {
                name: col.name.clone(),
                field_type: field.field_type.as_ref().clone(),
                required: field.required,
            })
        })
        .collect()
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
