// SPDX-License-Identifier: Apache-2.0
//! The execution log's directory answer (P21.1 PD2). The log has no catalog row: its identity,
//! stamp and columns are fixed, its shape is that of the pipeline the apply published, and
//! `engine_owned` makes the generic write routes refuse it.

use stair_catalog::{NamespaceDoc, OrgId, TableId, TaskSpec};
use stair_control::pb::control as pb;
use tonic::Status;

use super::serving::facts;
use super::{lake_column_name, layout_wire, not_found, relation_ref};
use crate::deployment::Deployment;
use crate::names::storage::{
    RUN_LOG_VERSION, catalog_secret_for, lake_principals, lake_table, run_log_id,
};

/// The published pipeline of table `log` in `doc`: its `Materialize` or `Operational` spec.
pub(crate) fn published(doc: &NamespaceDoc, log: TableId) -> Option<&TaskSpec> {
    doc.specs
        .values()
        .map(|spec| &spec.body)
        .find(|body| match body {
            TaskSpec::Materialize { table_id, .. } | TaskSpec::Operational { table_id, .. } => {
                *table_id == log
            }
            _ => false,
        })
}

/// The entry for `org`'s log. `doc` is the org's published pipelines; `traces` is the org's
/// `settings.traces`.
///
/// # Errors
///
/// `NOT_FOUND` while no log pipeline is published; `FAILED_PRECONDITION` for a Lake log with the
/// Lake engine off.
pub(super) fn wire(
    org: &OrgId,
    doc: Option<&NamespaceDoc>,
    lake_engine: bool,
    deployment: Deployment,
    traces: bool,
) -> Result<pb::StairTable, Status> {
    let log = run_log_id(org);
    let layout = stair_runlog::layout(*log.0.as_bytes());
    // The stamp never moves: the log has one definition.
    let version = u64::from(RUN_LOG_VERSION);
    let schema_revision = u64::from(layout.revision().get());
    let (physical, reader_secret, lake, shape) = match doc.and_then(|doc| published(doc, log)) {
        Some(TaskSpec::Operational { relation, .. }) => {
            let relation = stair_catalog::PgRelation {
                schema: relation.schema.clone(),
                table: relation.table.clone(),
            };
            (
                format!("relation:{}.{}", relation.schema, relation.table),
                None,
                None,
                pb::stair_table::Shape::Operational(pb::OperationalShape {
                    relation: Some(relation_ref(&relation)),
                    mirror: None,
                    synced: false,
                }),
            )
        }
        Some(TaskSpec::Materialize { stream, .. }) => {
            if !lake_engine {
                return Err(Status::failed_precondition(
                    "table unavailable: the Lake engine is off",
                ));
            }
            let table = lake_table(org, log);
            let shape = pb::stair_table::Shape::Lake(pb::LakeShape {
                producer: "unspecified".to_owned(),
                table: Some(pb::LakeTableRef {
                    namespace: table.namespace.clone(),
                    table: table.table.clone(),
                }),
                stream: stream.as_str().to_owned(),
                sink_writer: facts(org, Some(table.clone()), None, false, None).sink_writer,
                layout: Some(layout_wire(layout)),
            });
            let reader = catalog_secret_for(deployment, &lake_principals(org).1)
                .map(|name| name.as_str().to_owned());
            (
                format!("stream:{}", stream.as_str()),
                reader,
                Some(table),
                shape,
            )
        }
        _ => return Err(not_found()),
    };
    Ok(pb::StairTable {
        table_id: log.0.as_bytes().to_vec(),
        physical,
        definition_version: version,
        schema_revision,
        columns: stair_runlog::COLUMNS
            .iter()
            .zip(1_u32..)
            .map(|((name, ty, nullable), id)| pb::StairTableColumn {
                id,
                name: (*name).to_owned(),
                data_type: lake_column_name(*ty).to_owned(),
                nullable: *nullable,
            })
            .collect(),
        key: Vec::new(),
        write_mode: "append_only".to_owned(),
        barrier_open: false,
        catalog_revision: version,
        org_db_secret_ref: facts(org, lake, None, false, None).org_db_secret_ref,
        shape: Some(shape),
        read_only: false,
        reader_secret,
        engine_owned: true,
        traces,
    })
}

#[cfg(test)]
mod tests {
    use stair_catalog::{PipelineId, SpecId, SpecRelation, TaskSpecRecord, TopicName};

    use super::*;

    fn org() -> OrgId {
        OrgId::new("acme".to_owned())
    }

    /// A namespace holding one published log spec.
    fn doc(body: TaskSpec) -> NamespaceDoc {
        let record = TaskSpecRecord {
            spec_id: SpecId::new(1),
            pipeline_id: PipelineId::new(1),
            spec_key: "log".to_owned(),
            body,
            parallelism: None,
            input: None,
        };
        let mut doc = NamespaceDoc::default();
        doc.specs.insert(record.spec_id, record);
        doc
    }

    fn operational() -> TaskSpec {
        TaskSpec::Operational {
            table_id: run_log_id(&org()),
            definition_version: 1,
            relation: SpecRelation {
                schema: "stair_meta".to_owned(),
                table: "run_log".to_owned(),
            },
            mirror: None,
            synced: false,
        }
    }

    fn lake() -> TaskSpec {
        TaskSpec::Materialize {
            stream: TopicName::new("stair.tag.lake.log"),
            table_id: run_log_id(&org()),
            definition_version: 1,
            relation: SpecRelation {
                schema: "stair_lake".to_owned(),
                table: "t_log".to_owned(),
            },
        }
    }

    fn answer(body: TaskSpec, lake_engine: bool) -> Result<pb::StairTable, Status> {
        wire(
            &org(),
            Some(&doc(body)),
            lake_engine,
            Deployment::Cloud,
            false,
        )
    }

    #[test]
    fn runlog_no_published_pipeline_answers_not_found() {
        let empty = NamespaceDoc::default();
        for doc in [None, Some(&empty)] {
            let err = wire(&org(), doc, true, Deployment::Cloud, false).expect_err("unpublished");
            assert_eq!(err.code(), tonic::Code::NotFound);
        }
    }

    #[test]
    fn runlog_the_answer_takes_the_published_shape() {
        let table = answer(operational(), false).expect("answers");
        assert!(table.engine_owned);
        assert_eq!(table.write_mode, "append_only");
        assert_eq!(table.columns.len(), 14);
        assert_eq!(table.columns[1].data_type, "timestamptz");
        assert_eq!(table.reader_secret, None);
        let Some(pb::stair_table::Shape::Operational(shape)) = table.shape else {
            panic!("operational");
        };
        assert_eq!(shape.relation.expect("relation").table, "run_log");

        let table = answer(lake(), true).expect("answers");
        assert!(table.reader_secret.is_some());
        let Some(pb::stair_table::Shape::Lake(shape)) = table.shape else {
            panic!("lake");
        };
        assert_eq!(shape.stream, "stair.tag.lake.log");
        assert_eq!(shape.layout.expect("layout").columns.len(), 14);
        assert!(!shape.sink_writer.is_empty());
    }

    #[test]
    fn runlog_a_lake_log_with_the_engine_off_answers_no_shape() {
        let err = answer(lake(), false).expect_err("off");
        assert_eq!(err.code(), tonic::Code::FailedPrecondition);
    }
}
