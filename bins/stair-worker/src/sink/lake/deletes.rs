// SPDX-License-Identifier: Apache-2.0
//! Merged position-delete files (P12.37 D-IC12 step 3): one file per data file, stamped with the
//! data file's partition (U-PIC14).

use std::sync::Arc;

use iceberg::spec::{DataFile, DataFileFormat, PartitionKey, TableProperties};
use iceberg::table::Table;
use iceberg::writer::base_writer::position_delete_file_writer::{
    POSITION_DELETE_SCHEMA, PositionDeleteFileWriterBuilder, PositionDeleteInput,
};
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};

use super::rows::delete_rows;
use super::stop::{LakeCause, LakeStop, permanent, retryable};

/// One position-delete file for `target`: the rows of `existing` plus `positions`, deduplicated
/// and sorted by position. A failure is `Retryable`; the written file becomes an orphan.
pub(crate) async fn merged_delete_file(
    table: &Table,
    target: &DataFile,
    existing: Option<&DataFile>,
    positions: &[i64],
) -> Result<DataFile, LakeStop> {
    let mut merged: Vec<i64> = positions.to_vec();
    if let Some(existing) = existing {
        merged.extend(
            delete_rows(table, existing)
                .await?
                .into_iter()
                .filter(|row| row.file == target.file_path())
                .map(|row| row.pos),
        );
    }
    merged.sort_unstable();
    merged.dedup();

    let metadata = table.metadata();
    let spec = metadata
        .partition_spec_by_id(target.partition_spec_id())
        .ok_or_else(|| permanent(LakeCause::Shape))?;
    let key = PartitionKey::new(
        spec.as_ref().clone(),
        metadata.current_schema().clone(),
        target.partition().clone(),
    );
    let props = TableProperties::try_from(metadata.properties()).map_err(retryable)?;
    let parquet = ParquetWriterBuilder::from_table_properties(
        &props,
        Arc::new(POSITION_DELETE_SCHEMA.clone()),
    )
    .map_err(retryable)?;
    let rolling = RollingFileWriterBuilder::new(
        parquet,
        props.write_target_file_size_bytes,
        table.file_io().clone(),
        DefaultLocationGenerator::new(metadata).map_err(retryable)?,
        DefaultFileNameGenerator::new(
            format!("del-{:032x}", rand::random::<u128>()),
            None,
            DataFileFormat::Parquet,
        ),
    );
    let mut writer = PositionDeleteFileWriterBuilder::new(rolling)
        .build(Some(key))
        .await
        .map_err(retryable)?;
    let path: Arc<str> = Arc::from(target.file_path());
    writer
        .write(
            merged
                .into_iter()
                .map(|pos| PositionDeleteInput::new(Arc::clone(&path), pos))
                .collect(),
        )
        .await
        .map_err(retryable)?;
    let mut files = writer.close().await.map_err(retryable)?;
    match files.len() {
        1 => Ok(files.remove(0)),
        _ => Err(permanent(LakeCause::Shape)),
    }
}
