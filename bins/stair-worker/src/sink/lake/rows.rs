// SPDX-License-Identifier: Apache-2.0
//! The key reader (P12.37 PD15): the key columns and row positions of named data files, read
//! through the fork's `ArrowReader` over hand-built `FileScanTask`s. Ingest calls it on its new
//! files before the commit, the compactor on its output, catch-up on each snapshot's added
//! files. Rebuild uses one head `TableScan` so the fork applies the deletes.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{Int32Type, Int64Type, TimestampMicrosecondType};
use futures::stream::{self, BoxStream};
use futures::{StreamExt, TryStreamExt};
use iceberg::metadata_columns::{RESERVED_COL_NAME_POS, RESERVED_FIELD_ID_POS};
use iceberg::scan::FileScanTask;
use iceberg::spec::{
    DataContentType, DataFile, DataFileFormat, ManifestList, ManifestStatus, Schema,
};
use iceberg::table::Table;
use iceberg::writer::base_writer::position_delete_file_writer::POSITION_DELETE_SCHEMA;
use stair_codec::{CanonicalKey, Cell, ColumnId, LakeLayout, LakeType, LayoutSpec, Value};

use super::key_index::{FileKeys, FileRow, KeyRow};
use super::shape::field_name;
use super::stop::{LakeCause, LakeStop, permanent, retryable};

/// Rows of one head-scan chunk and of one `key_index` write (**UNVERIFIED**, B-IC9).
pub(crate) const INDEX_CHUNK_ROWS: usize = 50_000;
const FILE_COLUMN: &str = "_file";

/// The key columns of `layout` in declared order, with their types.
fn key_columns(layout: &LakeLayout) -> Result<Vec<(ColumnId, LakeType)>, LakeStop> {
    let spec = LayoutSpec::from(layout.clone());
    layout
        .key()
        .iter()
        .map(|id| {
            spec.columns
                .iter()
                .find(|c| c.id == *id)
                .map(|c| (*id, c.ty))
                .ok_or_else(|| permanent(LakeCause::Shape))
        })
        .collect()
}

fn shape_stop(what: &str) -> LakeStop {
    tracing::warn!(what, "lake.rows_shape");
    permanent(LakeCause::Shape)
}

/// One key cell from `column` at `row`, by the layout's column type. Anything else is a shape fault.
fn cell_at(column: &dyn Array, row: usize, id: ColumnId, ty: LakeType) -> Result<Cell, LakeStop> {
    if column.is_null(row) {
        return Err(shape_stop("a key is null"));
    }
    let wrong = || shape_stop("a key column has the wrong arrow type");
    let value = match ty {
        LakeType::Integer => Value::Integer(
            column
                .as_primitive_opt::<Int32Type>()
                .ok_or_else(wrong)?
                .value(row),
        ),
        LakeType::Bigint => Value::Bigint(
            column
                .as_primitive_opt::<Int64Type>()
                .ok_or_else(wrong)?
                .value(row),
        ),
        LakeType::Boolean => Value::Boolean(column.as_boolean_opt().ok_or_else(wrong)?.value(row)),
        LakeType::Varchar => Value::Varchar(
            column
                .as_string_opt::<i32>()
                .ok_or_else(wrong)?
                .value(row)
                .to_owned(),
        ),
        LakeType::Text => Value::Text(
            column
                .as_string_opt::<i32>()
                .ok_or_else(wrong)?
                .value(row)
                .to_owned(),
        ),
        LakeType::Timestamp | LakeType::Timestamptz => {
            let micros = column
                .as_primitive_opt::<TimestampMicrosecondType>()
                .ok_or_else(wrong)?
                .value(row);
            if ty == LakeType::Timestamp {
                Value::Timestamp(micros)
            } else {
                Value::Timestamptz(micros)
            }
        }
        LakeType::DoublePrecision | LakeType::Bytea => return Err(wrong()),
    };
    Ok(Cell { column: id, value })
}

fn column_named<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a Arc<dyn Array>, LakeStop> {
    batch
        .column_by_name(name)
        .ok_or_else(|| shape_stop("a projected column is missing"))
}

/// The `(key, position)` of every row of `batch`; `key_names` are the key field names.
fn keys_of(
    batch: &RecordBatch,
    layout: &LakeLayout,
    keys: &[(ColumnId, LakeType)],
    positions: &dyn Fn(&RecordBatch, usize) -> Result<i64, LakeStop>,
) -> Result<Vec<(CanonicalKey, i64)>, LakeStop> {
    let columns = keys
        .iter()
        .map(|(id, ty)| Ok((*id, *ty, column_named(batch, &field_name(*id))?)))
        .collect::<Result<Vec<_>, LakeStop>>()?;
    (0..batch.num_rows())
        .map(|row| {
            let cells = columns
                .iter()
                .map(|(id, ty, column)| cell_at(column.as_ref(), row, *id, *ty))
                .collect::<Result<Vec<_>, _>>()?;
            let key = CanonicalKey::of(layout, &cells).map_err(|err| {
                tracing::warn!(error = %err, "lake.stored_key_refused");
                permanent(LakeCause::Shape)
            })?;
            Ok((key, positions(batch, row)?))
        })
        .collect()
}

fn position_at(batch: &RecordBatch, row: usize) -> Result<i64, LakeStop> {
    let column = column_named(batch, RESERVED_COL_NAME_POS)?;
    column
        .as_primitive_opt::<Int64Type>()
        .map(|c| c.value(row))
        .ok_or_else(|| shape_stop("_pos is not a long"))
}

/// A task over the whole of `file`, with no delete applied, projecting `field_ids`.
fn raw_task(
    _table: &Table,
    schema: Arc<Schema>,
    file: &DataFile,
    field_ids: Vec<i32>,
) -> FileScanTask {
    FileScanTask::builder()
        .with_file_size_in_bytes(file.file_size_in_bytes())
        .with_start(0)
        .with_length(file.file_size_in_bytes())
        .with_record_count(Some(file.record_count()))
        .with_data_file_path(file.file_path().to_owned())
        .with_data_file_format(DataFileFormat::Parquet)
        .with_schema(schema)
        .with_project_field_ids(field_ids)
        .with_case_sensitive(true)
        .build()
}

async fn read_one(table: &Table, task: FileScanTask) -> Result<Vec<RecordBatch>, LakeStop> {
    let tasks: iceberg::scan::FileScanTaskStream = stream::iter([Ok(task)]).boxed();
    table
        .reader_builder()
        .with_data_file_concurrency_limit(1)
        .build()
        .read(tasks)
        .map_err(retryable)?
        .stream()
        .try_collect()
        .await
        .map_err(retryable)
}

/// The key and position of every row of each of `files`, one entry per file.
pub(crate) async fn key_rows(
    table: &Table,
    layout: &LakeLayout,
    files: &[DataFile],
) -> Result<Vec<FileKeys>, LakeStop> {
    let keys = key_columns(layout)?;
    let schema = table.metadata().current_schema().clone();
    let mut field_ids = Vec::with_capacity(keys.len() + 1);
    for (id, _) in &keys {
        let field = schema
            .field_by_name(&field_name(*id))
            .ok_or_else(|| shape_stop("a key column is not in the table"))?;
        field_ids.push(field.id);
    }
    field_ids.push(RESERVED_FIELD_ID_POS);
    let mut out = Vec::with_capacity(files.len());
    for file in files {
        let task = raw_task(table, Arc::clone(&schema), file, field_ids.clone());
        let mut rows = Vec::new();
        for batch in read_one(table, task).await? {
            rows.extend(keys_of(&batch, layout, &keys, &position_at)?);
        }
        out.push(FileKeys {
            file: file.file_path().to_owned(),
            rows,
        });
    }
    Ok(out)
}

/// The `(file, position)` rows one position-delete file names.
pub(crate) async fn delete_rows(
    table: &Table,
    delete_file: &DataFile,
) -> Result<Vec<FileRow>, LakeStop> {
    let schema = Arc::new(POSITION_DELETE_SCHEMA.clone());
    let ids = schema.as_struct().fields().iter().map(|f| f.id).collect();
    let task = raw_task(table, Arc::clone(&schema), delete_file, ids);
    let mut rows = Vec::new();
    for batch in read_one(table, task).await? {
        let paths = column_named(&batch, "file_path")?
            .as_string_opt::<i32>()
            .ok_or_else(|| shape_stop("file_path is not a string"))?;
        let positions = column_named(&batch, "pos")?
            .as_primitive_opt::<Int64Type>()
            .ok_or_else(|| shape_stop("pos is not a long"))?;
        rows.extend((0..batch.num_rows()).map(|i| FileRow {
            file: paths.value(i).to_owned(),
            pos: positions.value(i),
        }));
    }
    Ok(rows)
}

/// Every live key of the head, with the fork applying the deletes, in chunks of at most
/// `chunk_rows` rows.
pub(crate) fn head_key_rows(
    table: &Table,
    layout: &LakeLayout,
    chunk_rows: usize,
) -> BoxStream<'static, Result<Vec<KeyRow>, LakeStop>> {
    let (table, layout) = (table.clone(), layout.clone());
    stream::once(async move {
        let keys = key_columns(&layout)?;
        let mut names: Vec<String> = keys.iter().map(|(id, _)| field_name(*id)).collect();
        names.extend([FILE_COLUMN.to_owned(), RESERVED_COL_NAME_POS.to_owned()]);
        let scan = table
            .scan()
            .select(names)
            .with_batch_size(Some(chunk_rows))
            .build()
            .map_err(retryable)?;
        let batches = scan.to_arrow().await.map_err(retryable)?;
        Ok::<_, LakeStop>(batches.map(move |batch| {
            let batch = batch.map_err(retryable)?;
            // The fork gives `_file` as one run per file, not a string per row.
            let files = column_named(&batch, FILE_COLUMN)?
                .as_run_opt::<Int32Type>()
                .ok_or_else(|| shape_stop("_file is not run-end encoded"))?;
            let paths = files
                .values()
                .as_string_opt::<i32>()
                .ok_or_else(|| shape_stop("_file is not a string"))?;
            let rows = keys_of(&batch, &layout, &keys, &position_at)?;
            Ok(rows
                .into_iter()
                .enumerate()
                .map(|(row, (key, pos))| KeyRow {
                    key,
                    file: paths.value(files.get_physical_index(row)).to_owned(),
                    pos,
                })
                .collect())
        }))
    })
    .try_flatten()
    .boxed()
}

/// What one snapshot added and removed, by manifest entry status and entry snapshot id (U-PIC11).
pub(crate) struct SnapshotFiles {
    pub added_data: Vec<DataFile>,
    pub added_deletes: Vec<DataFile>,
    pub removed_data: Vec<String>,
}

pub(crate) async fn snapshot_files(
    table: &Table,
    snapshot_id: i64,
) -> Result<SnapshotFiles, LakeStop> {
    let snapshot = table
        .metadata()
        .snapshot_by_id(snapshot_id)
        .ok_or_else(|| retryable("a snapshot to catch up from is gone"))?;
    let bytes = table
        .file_io()
        .new_input(snapshot.manifest_list())
        .map_err(retryable)?
        .read()
        .await
        .map_err(retryable)?;
    let list = ManifestList::parse_with_version(&bytes, table.metadata().format_version())
        .map_err(retryable)?;
    let mut files = SnapshotFiles {
        added_data: Vec::new(),
        added_deletes: Vec::new(),
        removed_data: Vec::new(),
    };
    for manifest_file in list.entries() {
        let manifest = manifest_file
            .load_manifest(table.file_io())
            .await
            .map_err(retryable)?;
        for entry in manifest.entries() {
            let own = entry
                .snapshot_id()
                .unwrap_or(manifest_file.added_snapshot_id)
                == snapshot_id;
            let file = entry.data_file();
            match (entry.status(), file.content_type(), own) {
                (ManifestStatus::Added, DataContentType::Data, true) => {
                    files.added_data.push(file.clone());
                }
                (ManifestStatus::Added, _, true) => files.added_deletes.push(file.clone()),
                (ManifestStatus::Deleted, DataContentType::Data, true) => {
                    files.removed_data.push(file.file_path().to_owned());
                }
                _ => {}
            }
        }
    }
    Ok(files)
}

/// The position-delete files among `live`, by the data file each names. A delete file with no
/// `referenced_data_file` is a shape fault: only Stair writes deletes.
pub(crate) fn delete_files_by_target(
    live: &[DataFile],
) -> Result<HashMap<String, DataFile>, LakeStop> {
    live.iter()
        .filter(|f| f.content_type() != DataContentType::Data)
        .map(|f| {
            let target = f
                .referenced_data_file()
                .ok_or_else(|| shape_stop("a delete file names no data file"))?;
            Ok((target, f.clone()))
        })
        .collect()
}
