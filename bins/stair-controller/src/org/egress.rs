// SPDX-License-Identifier: Apache-2.0
//! The controller's side of the sink exports (P12.36 D-EG1, D-EG9): where each declared table's
//! rows are. The edition's [`crate::export::SinkExport`] turns that into `Egress` specs.

use serde_json::Value;
use stair_catalog::{NamespaceDoc, PipelineId, SpecId, TaskSpec, TaskSpecRecord};
use stair_org::OrgDocument;

use super::lower::LowerError;
use crate::cdc::{TablePipeline, mirror_generation};
use crate::export::{BoundTable, SinkRecord, TableAt};
use crate::provision::{DeclaredKind, DeclaredTable, live_columns};

/// The `spec_key` of an egress spec: a pipeline holds one.
const EGRESS_KEY: &str = "egress";

/// The stream, layout and Iceberg table of a `Materialize` spec.
pub(crate) fn table_at(spec: &TaskSpecRecord) -> Option<TableAt> {
    let TaskSpec::Materialize { stream, .. } = &spec.body else {
        return None;
    };
    let input: Value = serde_json::from_str(spec.input.as_deref()?).ok()?;
    Some(TableAt {
        stream: stream.as_str().to_owned(),
        layout: input.get("layout")?.clone(),
        source: input.get("table")?.clone(),
    })
}

/// The spec of an Operational table's read generation: the mirror its egress reads.
pub(crate) fn read_mirror(pipeline: &TablePipeline) -> Option<&TaskSpecRecord> {
    let read = pipeline.read()?;
    pipeline
        .specs
        .iter()
        .find(|spec| mirror_generation(spec) == Some(read))
}

/// The mirror an apply binds an Operational egress to: the read generation's, or, before the
/// table has one, its newest generation's (P14.5 D-OW4). An integration layer egress skips the copy records
/// it meets there; a Postgres egress seeds from whatever the mirror holds and applies the rest.
fn apply_mirror(pipeline: &TablePipeline) -> Option<&TaskSpecRecord> {
    let generation = pipeline
        .read()
        .or_else(|| pipeline.generations().last().copied())?;
    pipeline
        .specs
        .iter()
        .find(|spec| mirror_generation(spec) == Some(generation))
}

/// The one spec of an egress pipeline, on the ids its reservation keeps.
pub(crate) fn egress_spec(
    record: SinkRecord,
    pipeline_id: PipelineId,
    spec_id: SpecId,
) -> TaskSpecRecord {
    TaskSpecRecord {
        spec_id,
        pipeline_id,
        spec_key: EGRESS_KEY.to_owned(),
        body: TaskSpec::Egress {
            table_id: record.table,
            sink: record.sink,
        },
        parallelism: None,
        input: Some(record.input),
    }
}

/// Every declared table whose stream is readable now, from the table specs the apply has just
/// written: the Lake table's `Materialize` spec, or the mirror spec of an Operational table's
/// read generation, or its newest one before the first read (P14.5 D-OW4). A table with neither
/// is left out (D-EG1).
pub(crate) fn bindings(doc: &NamespaceDoc, declared: &[DeclaredTable]) -> Vec<BoundTable> {
    declared
        .iter()
        .filter_map(|table| {
            let (DeclaredKind::Lake { schema, .. } | DeclaredKind::Operational { schema, .. }) =
                &table.kind;
            let at = match &table.kind {
                DeclaredKind::Lake { .. } => table_at(doc.specs.values().find(|spec| {
                    mirror_generation(spec).is_none()
                        && matches!(&spec.body, TaskSpec::Materialize { table_id, .. }
                            if *table_id == table.table_id)
                })?),
                DeclaredKind::Operational { .. } => {
                    table_at(apply_mirror(&TablePipeline::of(doc, table.table_id)?)?)
                }
            }?;
            Some(BoundTable {
                name: table.name.clone(),
                table_id: table.table_id,
                columns: live_columns(schema)
                    .into_iter()
                    .map(|column| (column.id.0, column.name.0.clone()))
                    .collect(),
                at,
            })
        })
        .collect()
}

/// `settings.cdc` needs the Postgres change log (`STAIR_LAKE_LOG=pg`).
pub(crate) fn admit_cdc(document: &OrgDocument, pg_log: bool) -> Result<(), LowerError> {
    if document.cdc() && !pg_log {
        return Err(LowerError::Egress(
            "`settings.cdc` needs `STAIR_LAKE_LOG=pg` on this deployment".to_owned(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cdc_setting_admission_needs_the_pg_log_only_when_the_document_asks() {
        let parse = |json: &str| OrgDocument::parse_authored(json).expect("document");
        let on = parse(r#"{"settings":{"cdc":true}}"#);
        let off = parse("{}");
        let text = admit_cdc(&on, false).expect_err("no pg log").to_string();
        assert!(
            text.contains("settings.cdc") && text.contains("STAIR_LAKE_LOG=pg"),
            "{text}"
        );
        admit_cdc(&on, true).expect("pg log");
        admit_cdc(&off, true).expect("off, pg");
        admit_cdc(&off, false).expect("off, no pg");
    }
}
