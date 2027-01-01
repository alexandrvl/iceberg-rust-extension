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
use iceberg::scan::FileScanTask;
use iceberg::spec::{
    NestedField, NullOrder, PartitionSpec, PrimitiveLiteral, PrimitiveType, Schema, SortDirection, SortField, SortOrder, Struct, Transform, Type,
    UnboundPartitionSpec,
};

use crate::error::{feature, invalid};
use crate::registry::{IncludedColumn, IndexDefinition, PartitionSource};

pub const COL_KEY: &str = "index_key";
pub const COL_FILE: &str = "file_path";
pub const COL_POS: &str = "pos";
pub const COL_SEQ: &str = "data_sequence_number";

/// Partition field written by [`index_partition_spec`]: `bucket(N, index_key)`.
pub const INDEX_BUCKET_FIELD: &str = "index_key_bucket";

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
#[cfg(test)]
pub fn index_schema(key_type: &Type) -> Result<Schema> {
    index_schema_with(key_type, &[])
}

/// Index table schema. `included` columns are appended at field ids `5+` in order.
#[cfg(test)]
pub fn index_schema_with(key_type: &Type, included: &[IncludedField]) -> Result<Schema> {
    index_schema_with_extras(key_type, included, &[])
}

/// [`index_schema_with`] plus aligned partition source columns.
///
/// `extras` are `(field_id, name, type, required)`. Their ids are chosen by the caller and
/// sit after the included columns. They are not copies of base field ids.
pub fn index_schema_with_extras(key_type: &Type, included: &[IncludedField], extras: &[(i32, String, Type, bool)]) -> Result<Schema> {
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
    for (id, name, field_type, required) in extras {
        if reserved.contains(&name.as_str()) || included.iter().any(|c| &c.name == name) {
            return Err(invalid(format!("partition source {name} collides with an index column")));
        }
        if !field_type.is_primitive() {
            return Err(feature(format!("partition source {name} is not a top-level primitive")));
        }
        let field = if *required {
            NestedField::required(*id, name, field_type.clone())
        } else {
            NestedField::optional(*id, name, field_type.clone())
        };
        fields.push(Arc::new(field));
    }
    Schema::builder().with_schema_id(0).with_fields(fields).build()
}

/// Partition sources that occupy their own index column (not the key, not an included column).
/// Deduplicated by `index_field_id` so two transforms on one base column yield one extra column.
pub fn extra_partition_sources(def: &IndexDefinition) -> Vec<&PartitionSource> {
    let mut seen = std::collections::HashSet::new();
    def.partition_sources
        .iter()
        .filter(|src| {
            src.index_field_id != FIELD_KEY
                && def.included.iter().enumerate().all(|(i, _)| included_field_id(i) != src.index_field_id)
                && seen.insert(src.index_field_id)
        })
        .collect()
}

/// Index column a partition equality on base column `name` prunes.
pub fn index_column_for_partition(def: &IndexDefinition, name: &str) -> Result<String> {
    let src = def
        .partition_sources
        .iter()
        .find(|s| s.name == name)
        .ok_or_else(|| invalid(format!("partition column {name} is not a source of index {}", def.name)))?;
    if src.index_field_id == FIELD_KEY {
        return Ok(COL_KEY.to_string());
    }
    if let Some(col) = def.included.iter().find(|c| c.field_id == src.field_id) {
        return Ok(col.name.clone());
    }
    Ok(src.name.clone())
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

#[cfg(test)]
pub fn index_partition_spec(buckets: u32) -> Result<UnboundPartitionSpec> {
    index_partition_spec_with(buckets, &[])
}

/// Base partition transforms first, then `bucket(N, index_key)`.
pub fn index_partition_spec_with(buckets: u32, sources: &[PartitionSource]) -> Result<UnboundPartitionSpec> {
    let mut builder = UnboundPartitionSpec::builder().with_spec_id(0);
    for src in sources {
        if src.partition_name == INDEX_BUCKET_FIELD {
            return Err(invalid(format!("partition field {} collides with {INDEX_BUCKET_FIELD}", src.partition_name)));
        }
        builder = builder.add_partition_field(src.index_field_id, &src.partition_name, src.transform)?;
    }
    builder
        .add_partition_field(FIELD_KEY, INDEX_BUCKET_FIELD, Transform::Bucket(buckets))
        .map(|b| b.build())
}

/// Bucket id stored in [`INDEX_BUCKET_FIELD`].
///
/// `None` means the task is unscoped: the field is missing, null, or not an int, and the
/// caller reads every index file. A leading identity field does not hide the bucket.
pub(crate) fn index_bucket_id(spec: &PartitionSpec, partition: &Struct) -> Option<i32> {
    let idx = spec.fields().iter().position(|f| f.name == INDEX_BUCKET_FIELD)?;
    let value = partition.fields().get(idx)?.as_ref()?;
    match value.as_primitive_literal() {
        Some(PrimitiveLiteral::Int(id)) => Some(id),
        _ => None,
    }
}

/// [`index_bucket_id`] for a planned file. No spec or no partition values is unscoped.
pub(crate) fn task_bucket_id(task: &FileScanTask) -> Option<i32> {
    let (Some(spec), Some(partition)) = (task.partition_spec(), task.partition()) else {
        return None;
    };
    index_bucket_id(spec, partition)
}

/// Full partition key for grouping index files into per-partition buckets.
///
/// For a global index this is the single bucket field. For an aligned index it includes
/// the leading base partition fields so one bucket across N days does not count as N files
/// in one bucket. `None` is the unscoped group when [`task_bucket_id`] returns `None`.
pub(crate) fn task_partition_key(task: &FileScanTask) -> Option<Struct> {
    task_bucket_id(task)?;
    task.partition().cloned()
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
    use iceberg::spec::Literal;

    #[test]
    fn layout() {
        let s = index_schema(&Type::Primitive(PrimitiveType::String)).unwrap();
        assert_eq!(s.field_by_name(COL_POS).unwrap().id, FIELD_POS);
        index_partition_spec(16).unwrap().bind(Arc::new(s.clone())).unwrap();
        index_sort_order(&s).unwrap();
        assert!(index_schema(&Type::Primitive(PrimitiveType::Double)).is_err());
    }

    fn spec_from(columns: Vec<NestedField>, parts: Vec<(&str, &str, Transform)>) -> PartitionSpec {
        let schema = Schema::builder()
            .with_schema_id(0)
            .with_fields(columns.into_iter().map(std::sync::Arc::new))
            .build()
            .unwrap();
        let mut builder = PartitionSpec::builder(schema);
        for (source, name, transform) in parts {
            builder = builder.add_partition_field(source, name, transform).unwrap();
        }
        builder.build().unwrap()
    }

    #[test]
    fn bucket_id_reads_the_named_field() {
        let one = index_schema(&Type::Primitive(PrimitiveType::String)).unwrap();
        let one_spec = index_partition_spec(16).unwrap().bind(Arc::new(one)).unwrap();
        let only: Struct = vec![Some(Literal::int(4))].into_iter().collect();
        assert_eq!(index_bucket_id(&one_spec, &only), Some(4));

        let aligned = spec_from(
            vec![
                NestedField::optional(FIELD_KEY, COL_KEY, Type::Primitive(PrimitiveType::String)),
                NestedField::optional(5, "day", Type::Primitive(PrimitiveType::Int)),
            ],
            vec![
                ("day", "day_identity", Transform::Identity),
                (COL_KEY, INDEX_BUCKET_FIELD, Transform::Bucket(16)),
            ],
        );
        let both: Struct = vec![Some(Literal::int(20_240)), Some(Literal::int(7))].into_iter().collect();
        assert_eq!(index_bucket_id(&aligned, &both), Some(7));

        let no_bucket = spec_from(
            vec![NestedField::optional(5, "day", Type::Primitive(PrimitiveType::Int))],
            vec![("day", "day_identity", Transform::Identity)],
        );
        let day_only: Struct = vec![Some(Literal::int(1))].into_iter().collect();
        assert_eq!(index_bucket_id(&no_bucket, &day_only), None);

        let text: Struct = vec![Some(Literal::string("nope"))].into_iter().collect();
        assert_eq!(index_bucket_id(&one_spec, &text), None);
        let missing: Struct = vec![None].into_iter().collect();
        assert_eq!(index_bucket_id(&one_spec, &missing), None);
    }
}
