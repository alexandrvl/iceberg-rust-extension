//! In-memory tap of data-file rows. Positions are assigned after the writers close,
//! per partition, in the order that partition's files were rolled. Iceberg 0.11 does not
//! split a record batch, so a batch that would cross a file boundary is an error.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use iceberg::Result;
use iceberg::arrow::{RecordBatchPartitionSplitter, schema_to_arrow_schema};
use iceberg::spec::{DataFile, DataFileFormat, Schema, Struct};
use iceberg::table::Table;
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::partitioning::PartitioningWriter;
use iceberg::writer::partitioning::fanout_writer::FanoutWriter;
use iceberg::writer::partitioning::unpartitioned_writer::UnpartitionedWriter;

use crate::arrow_util::{ParquetWriterConfig, field_id, repeated_pointer_columns, writer_properties_for_table_with_config};
use crate::error::unexpected;
use crate::registry::IndexDefinition;

type Rolling = RollingFileWriterBuilder<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;
type Built = DataFileWriterBuilder<ParquetWriterBuilder, DefaultLocationGenerator, DefaultFileNameGenerator>;

enum Writers {
    Plain(Box<UnpartitionedWriter<Built>>),
    Fanout(Box<FanoutWriter<Built>>, Box<RecordBatchPartitionSplitter>),
}

/// Rows of one partition, in write order. `RecordBatch` columns are shared.
pub(crate) struct DataStream {
    pub partition: Struct,
    pub batches: Vec<RecordBatch>,
}

pub(crate) struct ClosedTap {
    pub files: Vec<DataFile>,
    /// Dropped after the last index has consumed the rows so the tap heap does not sit
    /// through snapshot build and catalog commit.
    pub streams: Vec<DataStream>,
}

pub(crate) struct DataTap {
    writers: Writers,
    streams: HashMap<Struct, Vec<RecordBatch>>,
    arrow: arrow_schema::SchemaRef,
}

impl DataTap {
    #[allow(dead_code)]
    pub(crate) fn open(table: &Table, target_file_size: Option<usize>) -> Result<Self> {
        Self::open_with_config(table, target_file_size, None)
    }

    pub(crate) fn open_with_config(table: &Table, target_file_size: Option<usize>, config: Option<&ParquetWriterConfig>) -> Result<Self> {
        let schema = table.metadata().current_schema().clone();
        let arrow = Arc::new(schema_to_arrow_schema(&schema)?);
        let spec = table.metadata().default_partition_spec().clone();
        let rolling = rolling_with_config(table, schema, target_file_size, config)?;
        let builder = DataFileWriterBuilder::new(rolling);
        let writers = if spec.is_unpartitioned() {
            Writers::Plain(Box::new(UnpartitionedWriter::new(builder)))
        } else {
            let splitter = RecordBatchPartitionSplitter::try_new_with_computed_values(table.metadata().current_schema().clone(), spec)?;
            Writers::Fanout(Box::new(FanoutWriter::new(builder)), Box::new(splitter))
        };
        Ok(Self {
            writers,
            streams: HashMap::new(),
            arrow,
        })
    }

    pub(crate) async fn write(&mut self, batch: RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let batch = crate::arrow_util::conform(&batch, &self.arrow)?;
        match &mut self.writers {
            Writers::Plain(w) => {
                self.streams.entry(Struct::empty()).or_default().push(batch.clone());
                w.write(batch).await?;
            }
            Writers::Fanout(w, splitter) => {
                for (pk, part) in splitter.split(&batch)? {
                    if part.num_rows() == 0 {
                        continue;
                    }
                    self.streams.entry(pk.data().clone()).or_default().push(part.clone());
                    w.write(pk, part).await?;
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn close(self) -> Result<ClosedTap> {
        let files = match self.writers {
            Writers::Plain(w) => w.close().await?,
            Writers::Fanout(w, _) => w.close().await?,
        };
        let streams = self.streams.into_iter().map(|(partition, batches)| DataStream { partition, batches }).collect();
        Ok(ClosedTap { files, streams })
    }
}

#[allow(dead_code)]
fn rolling(table: &Table, schema: Arc<Schema>, target_file_size: Option<usize>) -> Result<Rolling> {
    rolling_with_config(table, schema, target_file_size, None)
}

fn rolling_with_config(table: &Table, schema: Arc<Schema>, target_file_size: Option<usize>, config: Option<&ParquetWriterConfig>) -> Result<Rolling> {
    let props = writer_properties_for_table_with_config(table, config, |b| b);
    let parquet = ParquetWriterBuilder::new(props, schema);
    let file_io = table.file_io().clone();
    let location = DefaultLocationGenerator::new(table.metadata())?;
    let name = DefaultFileNameGenerator::new(uuid::Uuid::new_v4().to_string(), None, DataFileFormat::Parquet);
    Ok(match target_file_size {
        Some(size) => RollingFileWriterBuilder::new(parquet, size, file_io, location, name),
        None => RollingFileWriterBuilder::new_with_default_file_size(parquet, file_io, location, name),
    })
}

/// One index batch per data-file slice. Callers write these through [`crate::manager::IndexEntryWriter`].
pub(crate) struct IndexSlice {
    pub key: ArrayRef,
    pub path: ArrayRef,
    pub positions: ArrayRef,
    pub seqs: ArrayRef,
    pub includes: Vec<ArrayRef>,
}

pub(crate) fn index_slices(closed: &ClosedTap, seq: i64, def: &IndexDefinition) -> Result<Vec<IndexSlice>> {
    let mut out = Vec::new();
    for stream in &closed.streams {
        let mut files: Vec<&DataFile> = closed.files.iter().filter(|f| f.partition() == &stream.partition).collect();
        if files.is_empty() && closed.streams.len() == 1 {
            files = closed.files.iter().collect();
        }
        let mut pending = stream.batches.clone();
        for file in files {
            let need = usize::try_from(file.record_count()).map_err(|_| unexpected("file record count"))?;
            let mut got = 0usize;
            let mut piece = Vec::new();
            while got < need {
                let Some(batch) = pending.first() else {
                    return Err(unexpected(format!("data file {} has no matching rows", file.file_path())));
                };
                if got + batch.num_rows() > need {
                    return Err(unexpected(format!("writer split a batch across {}", file.file_path())));
                }
                got += batch.num_rows();
                piece.push(pending.remove(0));
            }
            let mut pos = 0i64;
            for batch in piece {
                let n = batch.num_rows();
                let (path, positions, seqs) = repeated_pointer_columns(file.file_path(), pos, n, seq)?;
                let mut includes = def.included.iter().map(|col| column_by_id(&batch, col.field_id)).collect::<Result<Vec<_>>>()?;
                for src in crate::schema::extra_partition_sources(def) {
                    includes.push(column_by_id(&batch, src.field_id)?);
                }
                out.push(IndexSlice {
                    key: column_by_id(&batch, def.column_field_id)?,
                    path,
                    positions,
                    seqs,
                    includes,
                });
                pos += n as i64;
            }
        }
        if !pending.is_empty() {
            return Err(unexpected("rows left over after every data file was filled"));
        }
    }
    Ok(out)
}

fn column_by_id(batch: &RecordBatch, id: i32) -> Result<ArrayRef> {
    batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .find(|(f, _)| field_id(f) == Some(id))
        .map(|(_, c)| c.clone())
        .ok_or_else(|| unexpected(format!("field {id} missing in written batch")))
}
