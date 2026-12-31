//! Small arrow helpers.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::types::{Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef, BooleanArray, LargeStringArray, RecordBatch, RunArray, StringArray};
use arrow_schema::{DataType, SchemaRef as ArrowSchemaRef};
use iceberg::Result;
use iceberg::arrow::arrow_primitive_to_literal;
use iceberg::spec::{Datum, FormatVersion, Literal, TableMetadata, Type};
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use parquet::arrow::PARQUET_FIELD_ID_META_KEY;
use parquet::basic::{BrotliLevel, Compression, GzipLevel, ZstdLevel};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterPropertiesBuilder};
use serde::{Deserialize, Serialize};

use crate::error::{ext, invalid, unexpected};

pub const PROP_PARQUET_PAGE_SIZE_BYTES: &str = "write.parquet.page-size-bytes";
pub const PROP_PARQUET_PAGE_ROW_LIMIT: &str = "write.parquet.page-row-limit";
pub const PROP_PARQUET_ROW_GROUP_SIZE_BYTES: &str = "write.parquet.row-group-size-bytes";
pub const PROP_PARQUET_ROW_GROUP_ROW_LIMIT: &str = "write.parquet.row-group-row-limit";
pub const PROP_PARQUET_DICT_SIZE_BYTES: &str = "write.parquet.dict-size-bytes";
pub const PROP_PARQUET_COMPRESSION_CODEC: &str = "write.parquet.compression-codec";
pub const PROP_PARQUET_COMPRESSION_LEVEL: &str = "write.parquet.compression-level";

/// ZSTD level when `write.parquet.compression-level` is absent. Pinned here so a change
/// in the parquet crate's `ZstdLevel::default` does not change ingest.
pub const DEFAULT_ZSTD_LEVEL: i32 = 1;

/// ZSTD level for files [`crate::maintenance::Maintenance::compact_data_files`] encodes
/// when the resolved codec is ZSTD. Another codec, such as a table property of Snappy,
/// stays as resolved. A zero-copy pack copies compressed column bytes and does not use this level.
pub const COMPACTION_ZSTD_LEVEL: i32 = 3;

fn zstd(level: i32) -> Compression {
    Compression::ZSTD(ZstdLevel::try_new(level).unwrap_or_default())
}

/// Configurable Parquet writer options for base tables and writers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ParquetWriterConfig {
    #[serde(default)]
    pub page_size_bytes: Option<usize>,
    #[serde(default)]
    pub page_row_limit: Option<usize>,
    #[serde(default)]
    pub row_group_size_bytes: Option<usize>,
    #[serde(default)]
    pub row_group_row_limit: Option<usize>,
    #[serde(default)]
    pub dict_size_bytes: Option<usize>,
    #[serde(default)]
    pub compression_codec: Option<String>,
    #[serde(default)]
    pub compression_level: Option<usize>,
    /// When true, overrides table metadata properties with these values.
    /// When false (default), values act as fallbacks when table properties are unset.
    #[serde(default)]
    pub enforce: bool,
}

impl ParquetWriterConfig {
    pub fn new() -> Self {
        Self::default()
    }

    /// Preset optimized for tables queried via secondary indexes (point lookups):
    /// 64 KiB pages, 1,000 rows per page, 64 MiB row groups, and ZSTD compression.
    pub fn point_lookup_preset() -> Self {
        Self {
            page_size_bytes: Some(64 * 1024),
            page_row_limit: Some(1000),
            row_group_size_bytes: Some(64 * 1024 * 1024),
            row_group_row_limit: Some(100_000),
            dict_size_bytes: Some(2 * 1024 * 1024),
            compression_codec: Some("zstd".to_string()),
            compression_level: Some(3),
            enforce: false,
        }
    }

    /// Preset optimized for analytical scans:
    /// 1 MiB pages, 20,000 rows per page, 128 MiB row groups, and ZSTD compression.
    pub fn analytical_preset() -> Self {
        Self {
            page_size_bytes: Some(1024 * 1024),
            page_row_limit: Some(20_000),
            row_group_size_bytes: Some(128 * 1024 * 1024),
            row_group_row_limit: None,
            dict_size_bytes: Some(2 * 1024 * 1024),
            compression_codec: Some("zstd".to_string()),
            compression_level: None,
            enforce: false,
        }
    }

    pub fn with_page_size_bytes(mut self, n: usize) -> Self {
        self.page_size_bytes = Some(n);
        self
    }

    pub fn with_page_row_limit(mut self, n: usize) -> Self {
        self.page_row_limit = Some(n);
        self
    }

    pub fn with_row_group_size_bytes(mut self, n: usize) -> Self {
        self.row_group_size_bytes = Some(n);
        self
    }

    pub fn with_row_group_row_limit(mut self, n: usize) -> Self {
        self.row_group_row_limit = Some(n);
        self
    }

    pub fn with_dict_size_bytes(mut self, n: usize) -> Self {
        self.dict_size_bytes = Some(n);
        self
    }

    pub fn with_compression(mut self, codec: impl Into<String>, level: Option<usize>) -> Self {
        self.compression_codec = Some(codec.into());
        self.compression_level = level;
        self
    }

    pub fn with_enforce(mut self, enforce: bool) -> Self {
        self.enforce = enforce;
        self
    }

    /// Validate that all configured integer properties are strictly greater than 0 and codecs are valid.
    ///
    /// # Errors
    ///
    /// Returns an error when a size or level is zero or the compression codec is unsupported.
    pub fn validate(&self) -> Result<()> {
        if self.page_size_bytes == Some(0) {
            return Err(invalid("page_size_bytes must be greater than 0"));
        }
        if self.page_row_limit == Some(0) {
            return Err(invalid("page_row_limit must be greater than 0"));
        }
        if self.row_group_size_bytes == Some(0) {
            return Err(invalid("row_group_size_bytes must be greater than 0"));
        }
        if self.row_group_row_limit == Some(0) {
            return Err(invalid("row_group_row_limit must be greater than 0"));
        }
        if self.dict_size_bytes == Some(0) {
            return Err(invalid("dict_size_bytes must be greater than 0"));
        }
        if self.compression_level == Some(0) {
            return Err(invalid("compression_level must be greater than 0"));
        }
        if let Some(codec) = &self.compression_codec
            && parse_compression_codec(codec, self.compression_level).is_none()
        {
            return Err(invalid(format!("unsupported compression codec {codec:?}")));
        }
        Ok(())
    }

    /// Convert this configuration to standard `write.parquet.*` table properties.
    pub fn to_properties(&self) -> HashMap<String, String> {
        let mut props = HashMap::new();
        self.apply_to_properties(&mut props);
        props
    }

    /// Insert this configuration's standard `write.parquet.*` properties into a map.
    pub fn apply_to_properties(&self, props: &mut HashMap<String, String>) {
        if let Some(v) = self.page_size_bytes {
            props.insert(PROP_PARQUET_PAGE_SIZE_BYTES.to_string(), v.to_string());
        }
        if let Some(v) = self.page_row_limit {
            props.insert(PROP_PARQUET_PAGE_ROW_LIMIT.to_string(), v.to_string());
        }
        if let Some(v) = self.row_group_size_bytes {
            props.insert(PROP_PARQUET_ROW_GROUP_SIZE_BYTES.to_string(), v.to_string());
        }
        if let Some(v) = self.row_group_row_limit {
            props.insert(PROP_PARQUET_ROW_GROUP_ROW_LIMIT.to_string(), v.to_string());
        }
        if let Some(v) = self.dict_size_bytes {
            props.insert(PROP_PARQUET_DICT_SIZE_BYTES.to_string(), v.to_string());
        }
        if let Some(codec) = &self.compression_codec {
            props.insert(PROP_PARQUET_COMPRESSION_CODEC.to_string(), codec.clone());
        }
        if let Some(level) = self.compression_level {
            props.insert(PROP_PARQUET_COMPRESSION_LEVEL.to_string(), level.to_string());
        }
    }

    /// Apply these properties to an active table [`Transaction`].
    ///
    /// # Errors
    ///
    /// Returns an error when the property update cannot be applied to `tx`.
    pub fn apply_to_transaction(&self, tx: Transaction) -> Result<Transaction> {
        let mut action = tx.update_table_properties();
        for (k, v) in self.to_properties() {
            action = action.set(k, v);
        }
        action.apply(tx)
    }
}

/// Parse a positive `usize` from table properties, returning `None` if absent, malformed, or zero.
pub fn parse_property_usize(props: &HashMap<String, String>, key: &str) -> Option<usize> {
    props.get(key).and_then(|v| v.trim().parse::<usize>().ok()).filter(|&n| n > 0)
}

/// Parse compression codec name and optional compression level into Parquet [`Compression`].
pub fn parse_compression_codec(codec: &str, level: Option<usize>) -> Option<Compression> {
    let trimmed = codec.trim();
    match trimmed.to_ascii_lowercase().as_str() {
        "uncompressed" => Some(Compression::UNCOMPRESSED),
        "snappy" => Some(Compression::SNAPPY),
        "gzip" => {
            let lvl = level.and_then(|l| GzipLevel::try_new(l as u32).ok()).unwrap_or_default();
            Some(Compression::GZIP(lvl))
        }
        "lzo" => Some(Compression::LZO),
        "brotli" => {
            let lvl = level.and_then(|l| BrotliLevel::try_new(l as u32).ok()).unwrap_or_default();
            Some(Compression::BROTLI(lvl))
        }
        "lz4" => Some(Compression::LZ4),
        "lz4_raw" => Some(Compression::LZ4_RAW),
        "zstd" => Some(zstd(level.map(|l| l as i32).unwrap_or(DEFAULT_ZSTD_LEVEL))),
        _ => trimmed.parse::<Compression>().ok(),
    }
}

/// Create a [`WriterPropertiesBuilder`] configured with standard `write.parquet.*` table properties
/// and an optional [`ParquetWriterConfig`] (acting as fallback or override depending on `enforce`).
pub fn writer_properties_builder_with_config(metadata: &TableMetadata, config: Option<&ParquetWriterConfig>) -> WriterPropertiesBuilder {
    let props = metadata.properties();
    let mut builder = WriterProperties::builder();

    let enforce = config.map(|c| c.enforce).unwrap_or(false);

    let resolve_usize = |table_key: &str, cfg_val: Option<usize>| -> Option<usize> {
        let table_val = parse_property_usize(props, table_key);
        if enforce { cfg_val.or(table_val) } else { table_val.or(cfg_val) }
    };

    // 1. Row group sizing
    if let Some(bytes) = resolve_usize(PROP_PARQUET_ROW_GROUP_SIZE_BYTES, config.and_then(|c| c.row_group_size_bytes)) {
        builder = builder.set_max_row_group_bytes(Some(bytes));
    }
    if let Some(rows) = resolve_usize(PROP_PARQUET_ROW_GROUP_ROW_LIMIT, config.and_then(|c| c.row_group_row_limit)) {
        builder = builder.set_max_row_group_row_count(Some(rows));
    }

    // 2. Data page sizing
    if let Some(bytes) = resolve_usize(PROP_PARQUET_PAGE_SIZE_BYTES, config.and_then(|c| c.page_size_bytes)) {
        builder = builder.set_data_page_size_limit(bytes);
    }
    if let Some(rows) = resolve_usize(PROP_PARQUET_PAGE_ROW_LIMIT, config.and_then(|c| c.page_row_limit)) {
        builder = builder.set_data_page_row_count_limit(rows);
        builder = builder.set_write_batch_size(rows.min(1024));
    }

    // 3. Dictionary page sizing
    if let Some(bytes) = resolve_usize(PROP_PARQUET_DICT_SIZE_BYTES, config.and_then(|c| c.dict_size_bytes)) {
        builder = builder.set_dictionary_page_size_limit(bytes);
    }

    // 4. Compression codec & level
    builder = builder.set_compression(compression_for_metadata(metadata, config));

    // 5. Mandatory page statistics for V2/V3
    if metadata.format_version() >= FormatVersion::V2 {
        builder = builder.set_statistics_enabled(EnabledStatistics::Page);
    }

    builder
}

/// Roll size for a write. An explicit override wins. Otherwise the table property
/// `write.target-file-size-bytes`. The Iceberg getter returns the 512 MiB constant when
/// the property is absent; a value that does not parse uses that same constant.
pub fn target_file_size_bytes(table: &Table, override_size: Option<usize>) -> u64 {
    if let Some(size) = override_size {
        return size as u64;
    }
    let props = iceberg::spec::TableProperties::new(table.metadata().properties());
    props
        .write_target_file_size_bytes()
        .unwrap_or(iceberg::spec::TableProperties::PROPERTY_WRITE_TARGET_FILE_SIZE_BYTES_DEFAULT) as u64
}

/// Create a [`WriterPropertiesBuilder`] configured with standard `write.parquet.*` table properties.
pub fn writer_properties_builder_for_metadata(metadata: &TableMetadata) -> WriterPropertiesBuilder {
    writer_properties_builder_with_config(metadata, None)
}

/// Create a [`WriterPropertiesBuilder`] configured with standard `write.parquet.*` table properties.
pub fn writer_properties_builder_for_table(table: &Table) -> WriterPropertiesBuilder {
    writer_properties_builder_for_metadata(table.metadata())
}

/// Create a [`WriterPropertiesBuilder`] configured with standard `write.parquet.*` table properties and config.
pub fn writer_properties_builder_for_table_with_config(table: &Table, config: Option<&ParquetWriterConfig>) -> WriterPropertiesBuilder {
    writer_properties_builder_with_config(table.metadata(), config)
}

/// Build [`WriterProperties`] derived from table properties, with an optional builder callback.
pub fn writer_properties_for_table(table: &Table, extra_builder: impl FnOnce(WriterPropertiesBuilder) -> WriterPropertiesBuilder) -> WriterProperties {
    writer_properties_for_table_with_config(table, None, extra_builder)
}

fn compression_for_metadata(metadata: &TableMetadata, config: Option<&ParquetWriterConfig>) -> Compression {
    let props = metadata.properties();
    let enforce = config.map(|c| c.enforce).unwrap_or(false);
    let table_codec = props.get(PROP_PARQUET_COMPRESSION_CODEC).cloned();
    let table_level = parse_property_usize(props, PROP_PARQUET_COMPRESSION_LEVEL);
    let (chosen_codec, chosen_level) = if enforce {
        let c = config.and_then(|c| c.compression_codec.clone()).or(table_codec);
        let l = config.and_then(|c| c.compression_level).or(table_level);
        (c, l)
    } else {
        let c = table_codec.or_else(|| config.and_then(|c| c.compression_codec.clone()));
        let l = table_level.or_else(|| config.and_then(|c| c.compression_level));
        (c, l)
    };
    chosen_codec
        .as_deref()
        .and_then(|codec| parse_compression_codec(codec, chosen_level))
        .unwrap_or_else(|| zstd(DEFAULT_ZSTD_LEVEL))
}

/// Writer properties for one base data file.
///
/// `compaction` raises a resolved ZSTD codec to [`COMPACTION_ZSTD_LEVEL`], so a table level
/// of 1 still encodes a compaction rewrite at level 3. A non-ZSTD codec is left as resolved.
/// Page size and the other `write.parquet.*` settings stay as resolved. Ingest passes
/// `compaction = false`.
pub fn data_file_writer_properties(table: &Table, config: Option<&ParquetWriterConfig>, page_index: bool, compaction: bool) -> WriterProperties {
    writer_properties_for_table_with_config(table, config, |mut b| {
        if page_index {
            b = b.set_statistics_enabled(EnabledStatistics::Page);
        }
        if compaction && matches!(compression_for_metadata(table.metadata(), config), Compression::ZSTD(_)) {
            b = b.set_compression(zstd(COMPACTION_ZSTD_LEVEL));
        }
        b
    })
}

/// Build [`WriterProperties`] derived from table properties and config, with an optional builder callback.
pub fn writer_properties_for_table_with_config(
    table: &Table,
    config: Option<&ParquetWriterConfig>,
    extra_builder: impl FnOnce(WriterPropertiesBuilder) -> WriterPropertiesBuilder,
) -> WriterProperties {
    extra_builder(writer_properties_builder_for_table_with_config(table, config)).build()
}

/// Materialize a string-like column (Utf8, LargeUtf8 or RunEndEncoded<_, Utf8>) as a plain
/// `StringArray`. Iceberg emits the `_file` metadata column run-end encoded.
///
/// # Errors
///
/// Returns an error when `col` is not a supported string encoding.
pub fn to_string_array(col: &ArrayRef) -> Result<StringArray> {
    fn from_iter<'a>(it: impl Iterator<Item = Option<&'a str>>) -> StringArray {
        it.collect()
    }
    match col.data_type() {
        DataType::Utf8 => Ok(col
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| unexpected("utf8 column downcast failed"))?
            .clone()),
        DataType::LargeUtf8 => Ok(from_iter(
            col.as_any()
                .downcast_ref::<LargeStringArray>()
                .ok_or_else(|| unexpected("large utf8 column downcast failed"))?
                .iter(),
        )),
        DataType::RunEndEncoded(re, _) => {
            macro_rules! ree {
                ($t:ty) => {{
                    let run = col
                        .as_any()
                        .downcast_ref::<RunArray<$t>>()
                        .ok_or_else(|| unexpected("run-end encoded column downcast failed"))?;
                    let typed = run
                        .downcast::<StringArray>()
                        .ok_or_else(|| unexpected("run-end encoded column is not utf8"))?;
                    Ok(from_iter(typed.into_iter()))
                }};
            }
            match re.data_type() {
                DataType::Int16 => ree!(Int16Type),
                DataType::Int32 => ree!(Int32Type),
                DataType::Int64 => ree!(Int64Type),
                other => Err(unexpected(format!("unsupported run end type {other}"))),
            }
        }
        DataType::Dictionary(_, _) => {
            let utf8 = arrow_cast::cast(col, &DataType::Utf8).map_err(ext("cast dictionary string"))?;
            to_string_array(&utf8)
        }
        other => Err(unexpected(format!("expected string column, got {other}"))),
    }
}

/// Field id stored in arrow field metadata, if any.
pub fn field_id(field: &arrow_schema::Field) -> Option<i32> {
    field.metadata().get(PARQUET_FIELD_ID_META_KEY)?.parse().ok()
}

/// Reshape `batch` to `target`: pick columns by field id (falling back to name), cast types.
///
/// # Errors
///
/// Returns an error when a target column is missing or a cast fails.
pub fn conform(batch: &RecordBatch, target: &ArrowSchemaRef) -> Result<RecordBatch> {
    let src = batch.schema();
    let cols = target
        .fields()
        .iter()
        .map(|tf| {
            let tid = field_id(tf);
            let idx = src
                .fields()
                .iter()
                .position(|sf| tid.is_some() && field_id(sf) == tid)
                .or_else(|| src.index_of(tf.name()).ok())
                .ok_or_else(|| unexpected(format!("column {} missing in batch", tf.name())))?;
            let col = batch.column(idx);
            if col.data_type() == tf.data_type() {
                Ok(col.clone())
            } else {
                arrow_cast::cast(col, tf.data_type()).map_err(ext("cast column"))
            }
        })
        .collect::<Result<Vec<ArrayRef>>>()?;
    RecordBatch::try_new_with_options(
        target.clone(),
        cols,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
    .map_err(ext("build batch"))
}

/// Pointer columns for one data file: `file_path` is a one-value dictionary, positions are a
/// contiguous `Int64` range, and `data_sequence_number` is one run. `n` must fit in `i32`.
pub(crate) fn repeated_pointer_columns(path: &str, pos0: i64, n: usize, seq: i64) -> Result<(ArrayRef, ArrayRef, ArrayRef)> {
    let n_i32 = i32::try_from(n).map_err(|_| unexpected(format!("index batch of {n} rows does not fit an int32 dictionary")))?;
    let keys = arrow_array::Int32Array::from(vec![0i32; n]);
    let values = Arc::new(StringArray::from(vec![path])) as ArrayRef;
    let files = arrow_array::DictionaryArray::<Int32Type>::try_new(keys, values).map_err(ext("dictionary file path"))?;
    let positions = arrow_array::Int64Array::from_iter_values(pos0..pos0 + n as i64);
    let ends = arrow_array::Int32Array::from(vec![n_i32]);
    let seqs = arrow_array::Int64Array::from(vec![seq]);
    let seq_run = RunArray::<Int32Type>::try_new(&ends, &seqs).map_err(ext("constant sequence"))?;
    Ok((Arc::new(files), Arc::new(positions), Arc::new(seq_run)))
}

/// Boolean mask of rows whose `key_col` value equals one of `keys`.
///
/// # Errors
///
/// Returns an error when `key_col` is missing or the column cannot be converted to Iceberg literals.
pub fn key_mask(batch: &RecordBatch, key_col: &str, key_type: &Type, keys: &[Datum]) -> Result<BooleanArray> {
    let idx = batch.schema().index_of(key_col).map_err(ext("key column"))?;
    let lits = arrow_primitive_to_literal(batch.column(idx), key_type)?;
    let wanted: Vec<Literal> = keys.iter().map(|d| Literal::Primitive(d.literal().clone())).collect();
    Ok(lits.iter().map(|l| Some(l.as_ref().is_some_and(|l| wanted.contains(l)))).collect())
}

/// Map a SQL shorthand (`page_size_bytes`) onto the Iceberg writer property key.
#[cfg(any(feature = "datafusion-sql", feature = "server"))]
pub fn normalize_property_key(key: &str) -> String {
    let unquoted = key.trim_matches('\'').trim_matches('"');
    match unquoted {
        "page_size_bytes" => PROP_PARQUET_PAGE_SIZE_BYTES.to_string(),
        "page_row_limit" => PROP_PARQUET_PAGE_ROW_LIMIT.to_string(),
        "row_group_size_bytes" => PROP_PARQUET_ROW_GROUP_SIZE_BYTES.to_string(),
        "row_group_row_limit" => PROP_PARQUET_ROW_GROUP_ROW_LIMIT.to_string(),
        "dict_size_bytes" => PROP_PARQUET_DICT_SIZE_BYTES.to_string(),
        "compression_codec" => PROP_PARQUET_COMPRESSION_CODEC.to_string(),
        "compression_level" => PROP_PARQUET_COMPRESSION_LEVEL.to_string(),
        other => other.to_string(),
    }
}

/// Reject a zero or an unknown codec for the known Parquet writer properties.
/// Other keys are stored as given.
///
/// # Errors
///
/// Returns an error when a known writer property is zero, unparsable, or an unsupported codec.
#[cfg(any(feature = "datafusion-sql", feature = "server"))]
pub fn validate_table_property(key: &str, val: &str) -> Result<()> {
    match key {
        PROP_PARQUET_PAGE_SIZE_BYTES
        | PROP_PARQUET_PAGE_ROW_LIMIT
        | PROP_PARQUET_ROW_GROUP_SIZE_BYTES
        | PROP_PARQUET_ROW_GROUP_ROW_LIMIT
        | PROP_PARQUET_DICT_SIZE_BYTES
        | PROP_PARQUET_COMPRESSION_LEVEL => {
            let n = val.trim().parse::<usize>().map_err(|_| invalid(format!("invalid {key} {val:?}")))?;
            if n == 0 {
                return Err(invalid(format!("{key} must be greater than 0")));
            }
        }
        PROP_PARQUET_COMPRESSION_CODEC if parse_compression_codec(val, None).is_none() => {
            return Err(invalid(format!("unsupported compression codec {val:?}")));
        }
        _ => {}
    }
    Ok(())
}

/// Keep rows whose `key_col` value equals one of `keys` (exact re-check of index hits).
///
/// # Errors
///
/// Returns an error when `key_col` is missing, the column cannot be converted, or the filter fails.
pub fn filter_by_keys(batch: &RecordBatch, key_col: &str, key_type: &Type, keys: &[Datum]) -> Result<RecordBatch> {
    let mask = key_mask(batch, key_col, key_type, keys)?;
    arrow_select::filter::filter_record_batch(batch, &mask).map_err(ext("filter batch"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pointer_columns_share_one_path_and_one_sequence_run() {
        let n = 200_000;
        let (files, pos, seq) = repeated_pointer_columns("s3://bucket/data.parquet", 0, n, 7).unwrap();
        let dict = files.as_any().downcast_ref::<arrow_array::DictionaryArray<Int32Type>>().unwrap();
        assert_eq!(dict.values().len(), 1);
        assert_eq!(dict.keys().len(), n);
        assert_eq!(pos.len(), n);
        let run = seq.as_any().downcast_ref::<RunArray<Int32Type>>().unwrap();
        assert_eq!(run.len(), n);
        assert_eq!(run.run_ends().values(), &[n as i32]);
        assert_eq!(run.values().len(), 1);
    }

    #[test]
    fn parse_property_usize_validations() {
        let mut props = HashMap::new();
        props.insert("valid".to_string(), " 65536 ".to_string());
        props.insert("zero".to_string(), "0".to_string());
        props.insert("neg".to_string(), "-10".to_string());
        props.insert("invalid".to_string(), "abc".to_string());

        assert_eq!(parse_property_usize(&props, "valid"), Some(65536));
        assert_eq!(parse_property_usize(&props, "zero"), None);
        assert_eq!(parse_property_usize(&props, "neg"), None);
        assert_eq!(parse_property_usize(&props, "invalid"), None);
        assert_eq!(parse_property_usize(&props, "missing"), None);
    }

    #[test]
    fn parse_compression_codec_variants() {
        assert_eq!(parse_compression_codec("uncompressed", None), Some(Compression::UNCOMPRESSED));
        assert_eq!(parse_compression_codec("SNAPPY", None), Some(Compression::SNAPPY));
        assert_eq!(
            parse_compression_codec("zstd", None),
            Some(Compression::ZSTD(ZstdLevel::try_new(DEFAULT_ZSTD_LEVEL).unwrap()))
        );
        assert_eq!(
            parse_compression_codec("zstd", Some(3)),
            Some(Compression::ZSTD(ZstdLevel::try_new(3).unwrap()))
        );
        assert_eq!(
            parse_compression_codec("gzip", Some(9)),
            Some(Compression::GZIP(GzipLevel::try_new(9).unwrap()))
        );
        assert_eq!(parse_compression_codec("unknown", None), None);
    }

    #[test]
    fn parquet_writer_config_presets_and_properties() {
        let point = ParquetWriterConfig::point_lookup_preset();
        assert_eq!(point.page_size_bytes, Some(64 * 1024));
        assert_eq!(point.page_row_limit, Some(1000));
        assert_eq!(point.row_group_size_bytes, Some(64 * 1024 * 1024));
        assert_eq!(point.row_group_row_limit, Some(100_000));
        assert_eq!(point.compression_codec.as_deref(), Some("zstd"));
        assert_eq!(point.compression_level, Some(3));
        assert!(!point.enforce);

        let props = point.to_properties();
        assert_eq!(props.get(PROP_PARQUET_PAGE_SIZE_BYTES).map(|s| s.as_str()), Some("65536"));
        assert_eq!(props.get(PROP_PARQUET_PAGE_ROW_LIMIT).map(|s| s.as_str()), Some("1000"));
        assert_eq!(props.get(PROP_PARQUET_ROW_GROUP_SIZE_BYTES).map(|s| s.as_str()), Some("67108864"));
        assert_eq!(props.get(PROP_PARQUET_ROW_GROUP_ROW_LIMIT).map(|s| s.as_str()), Some("100000"));
        assert_eq!(props.get(PROP_PARQUET_COMPRESSION_CODEC).map(|s| s.as_str()), Some("zstd"));
        assert_eq!(props.get(PROP_PARQUET_COMPRESSION_LEVEL).map(|s| s.as_str()), Some("3"));

        let analytic = ParquetWriterConfig::analytical_preset();
        assert_eq!(analytic.page_size_bytes, Some(1024 * 1024));
        assert_eq!(analytic.page_row_limit, Some(20_000));
        assert_eq!(analytic.row_group_size_bytes, Some(128 * 1024 * 1024));
    }

    #[test]
    fn parquet_writer_config_validation() {
        assert!(ParquetWriterConfig::point_lookup_preset().validate().is_ok());
        assert!(ParquetWriterConfig::analytical_preset().validate().is_ok());
        assert!(ParquetWriterConfig::default().validate().is_ok());

        assert!(ParquetWriterConfig::new().with_page_size_bytes(0).validate().is_err());
        assert!(ParquetWriterConfig::new().with_page_row_limit(0).validate().is_err());
        assert!(ParquetWriterConfig::new().with_row_group_size_bytes(0).validate().is_err());
        assert!(ParquetWriterConfig::new().with_row_group_row_limit(0).validate().is_err());
        assert!(ParquetWriterConfig::new().with_dict_size_bytes(0).validate().is_err());
        assert!(ParquetWriterConfig::new().with_compression("invalid_codec", None).validate().is_err());
    }
}
