//! Writing positional deletes for a set of `(data file, positions)`.
//!
//! * Format v3: one Puffin file with one `deletion-vector-v1` blob per data file. The v3 spec
//!   allows at most one DV per data file, so an existing DV is read, merged and its manifest
//!   entry removed; positions from v2 positional delete files still referencing the data
//!   file are merged too (readers may ignore those once a DV exists).
//! * Format v2: one Parquet position delete file (`file_path`, `pos`, sorted) per partition.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use iceberg::Result;
use iceberg::arrow::schema_to_arrow_schema;
use iceberg::metadata_columns::{RESERVED_FIELD_ID_POS, delete_file_path_field, delete_file_pos_field};
use iceberg::puffin::{Blob, CompressionCodec, DELETION_VECTOR_V1, PuffinWriter};
use iceberg::scan::FileScanTask;
use iceberg::spec::{DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, PartitionKey, Schema, Struct};
use iceberg::table::Table;
use iceberg::writer::file_writer::location_generator::{DefaultLocationGenerator, LocationGenerator};
use iceberg::writer::file_writer::{FileWriter, FileWriterBuilder, ParquetWriterBuilder};
use parquet::file::properties::WriterProperties;
use roaring::RoaringTreemap;

use crate::deletes::{encode_deletion_vector, read_deletion_vector, read_position_deletes};
use crate::error::{ext, feature, invalid, unexpected};
use crate::snapshot::DeleteFileKey;

/// New deleted positions of one live data file (as planned in the current snapshot).
pub struct FileDeletes {
    pub task: FileScanTask,
    pub positions: BTreeSet<i64>,
}

/// Delete files to add / remove in the snapshot.
#[derive(Debug, Default)]
pub struct DeleteWrite {
    pub added: Vec<(DataFile, i32)>,
    pub removed: Vec<DeleteFileKey>,
}

/// Puffin magic (`PFA1`) written before the first blob.
const PUFFIN_HEADER_LEN: i64 = 4;

pub async fn write_deletes(table: &Table, files: Vec<FileDeletes>) -> Result<DeleteWrite> {
    let files: Vec<FileDeletes> = files.into_iter().filter(|f| !f.positions.is_empty()).collect();
    if files.is_empty() {
        return Ok(DeleteWrite::default());
    }
    if table.encryption_manager().is_some() {
        return Err(feature("writing deletes to encrypted tables is not supported"));
    }
    if files.iter().any(|f| f.positions.first().is_some_and(|p| *p < 0)) {
        return Err(invalid("negative row position"));
    }
    match table.metadata().format_version() {
        FormatVersion::V1 => Err(feature("row-level deletes need format version 2 or 3")),
        FormatVersion::V2 => write_position_delete_files(table, files).await,
        FormatVersion::V3 => write_deletion_vectors(table, files).await,
    }
}

fn partition_of(task: &FileScanTask) -> Result<(Struct, i32)> {
    let spec = task
        .partition_spec()
        .ok_or_else(|| unexpected(format!("scan task for {} lacks its partition spec", task.data_file_path())))?;
    let data = match task.partition() {
        Some(p) => p.clone(),
        None if spec.is_unpartitioned() => Struct::empty(),
        None => return Err(unexpected(format!("scan task for {} lacks partition data", task.data_file_path()))),
    };
    Ok((data, spec.spec_id()))
}

fn location(table: &Table, task: &FileScanTask, data: &Struct, name: &str) -> Result<String> {
    let locgen = DefaultLocationGenerator::new(table.metadata())?;
    let spec = task.partition_spec().map(|s| s.as_ref().clone());
    let pk = spec.map(|s| PartitionKey::new(s, table.metadata().current_schema().clone(), data.clone()));
    Ok(locgen.generate_location(pk.as_ref(), name))
}

async fn write_deletion_vectors(table: &Table, files: Vec<FileDeletes>) -> Result<DeleteWrite> {
    let file_io = table.file_io();
    let name = format!("{}-deletes.puffin", uuid::Uuid::new_v4());
    // One Puffin file for all DVs; partitioned tables still get a single file (the DV entries
    // carry their own partition tuple), placed under the first file's partition directory.
    let (first_part, _) = partition_of(&files[0].task)?;
    let path = location(table, &files[0].task, &first_part, &name)?;
    let output = file_io.new_output(&path)?;
    let mut writer = PuffinWriter::new(&output, HashMap::new(), false).await?;

    let mut out = DeleteWrite::default();
    let mut pending = Vec::with_capacity(files.len());
    let mut offset = PUFFIN_HEADER_LEN;
    for f in files {
        let data_path = f.task.data_file_path().to_string();
        let mut bitmap: RoaringTreemap = f.positions.iter().map(|p| *p as u64).collect();
        for d in f.task.deletes() {
            match (d.file_type, d.file_format) {
                (DataContentType::PositionDeletes, DataFileFormat::Puffin) => {
                    bitmap |= read_deletion_vector(file_io, d).await?;
                    out.removed.push((d.file_path.clone(), d.referenced_data_file.clone()));
                }
                (DataContentType::PositionDeletes, DataFileFormat::Parquet) => {
                    let wanted = BTreeSet::from([data_path.clone()]);
                    let map = read_position_deletes(file_io, d, &wanted).await?;
                    if let Some(pos) = map.get(&data_path) {
                        bitmap.extend(pos.iter().filter(|p| **p >= 0).map(|p| *p as u64));
                    }
                }
                (DataContentType::PositionDeletes, other) => {
                    return Err(invalid(format!("unsupported position delete format {other:?}")));
                }
                _ => {} // equality deletes stay; data: n/a
            }
        }
        let blob = encode_deletion_vector(&bitmap)?;
        let len = blob.len() as i64;
        let cardinality = bitmap.len();
        writer
            .add(
                Blob::builder()
                    .r#type(DELETION_VECTOR_V1.to_string())
                    .fields(vec![RESERVED_FIELD_ID_POS])
                    // Unknown at write time; the spec requires -1 for DV blobs.
                    .snapshot_id(-1)
                    .sequence_number(-1)
                    .data(blob)
                    .properties(HashMap::from([
                        ("referenced-data-file".to_string(), data_path.clone()),
                        ("cardinality".to_string(), cardinality.to_string()),
                    ]))
                    .build(),
                CompressionCodec::None,
            )
            .await?;
        let (partition, spec_id) = partition_of(&f.task)?;
        pending.push((data_path, partition, spec_id, offset, len, cardinality));
        offset += len;
    }
    let size = writer.close().await?.size;

    for (data_path, partition, spec_id, off, len, cardinality) in pending {
        let file = DataFileBuilder::default()
            .content(DataContentType::PositionDeletes)
            .file_path(path.clone())
            .file_format(DataFileFormat::Puffin)
            .partition(partition)
            .partition_spec_id(spec_id)
            .record_count(cardinality)
            .file_size_in_bytes(size)
            .referenced_data_file(Some(data_path))
            .content_offset(Some(off))
            .content_size_in_bytes(Some(len))
            .build()
            .map_err(ext("build deletion vector entry"))?;
        out.added.push((file, spec_id));
    }
    Ok(out)
}

async fn write_position_delete_files(table: &Table, files: Vec<FileDeletes>) -> Result<DeleteWrite> {
    let schema = Arc::new(
        Schema::builder()
            .with_fields([delete_file_path_field().clone(), delete_file_pos_field().clone()])
            .build()?,
    );
    let arrow = Arc::new(schema_to_arrow_schema(&schema)?);
    let builder = ParquetWriterBuilder::new(WriterProperties::builder().build(), schema.clone());

    // Group by partition; within a group, rows sorted by (file_path, pos) as the spec requires.
    type Group = (FileScanTask, BTreeMap<String, BTreeSet<i64>>);
    let mut groups: HashMap<(Struct, i32), Group> = HashMap::new();
    for f in files {
        let key = partition_of(&f.task)?;
        let path = f.task.data_file_path().to_string();
        let entry = groups.entry(key).or_insert_with(|| (f.task.clone(), BTreeMap::new()));
        entry.1.entry(path).or_default().extend(f.positions);
    }

    let mut out = DeleteWrite::default();
    for ((partition, spec_id), (task, by_file)) in groups {
        let name = format!("{}-pos-deletes.parquet", uuid::Uuid::new_v4());
        let path = location(table, &task, &partition, &name)?;
        let (paths, pos): (Vec<&str>, Vec<i64>) = by_file.iter().flat_map(|(f, ps)| ps.iter().map(move |p| (f.as_str(), *p))).unzip();
        let batch = RecordBatch::try_new(
            arrow.clone(),
            vec![Arc::new(StringArray::from(paths)) as ArrayRef, Arc::new(Int64Array::from(pos)) as ArrayRef],
        )
        .map_err(ext("build position delete batch"))?;
        let mut w = builder.build(table.file_io().new_output(&path)?).await?;
        w.write(&batch).await?;
        let referenced = (by_file.len() == 1).then(|| by_file.keys().next().unwrap().clone());
        for mut b in w.close().await? {
            b.content(DataContentType::PositionDeletes)
                .partition(partition.clone())
                .partition_spec_id(spec_id)
                .referenced_data_file(referenced.clone());
            out.added.push((b.build().map_err(ext("build position delete entry"))?, spec_id));
        }
    }
    Ok(out)
}
