// SPDX-License-Identifier: Apache-2.0
//! Assemble [`CatalogRows`](super::mapping::CatalogRows) into [`DesiredState`].
//! Unknown enums or dangling refs fail the load — no partial store.

use std::collections::BTreeMap;
use std::sync::Arc;

use super::mapping::{self, CatalogRows, i64_to_u32};
use crate::{
    BackendError, DesiredState, Namespace, NamespaceDoc, Pipeline, PipelineReservation, Revision,
    SpecId, TaskSpecRecord,
};

pub(super) fn assemble(rows_in: CatalogRows) -> Result<DesiredState, BackendError> {
    let mut docs: BTreeMap<Namespace, NamespaceDoc> = BTreeMap::new();

    for row in rows_in.namespaces {
        let revision = mapping::i64_to_u64(row.revision, "namespace.revision")?;
        docs.entry(parse_namespace(&row.ns)?).or_default().revision = Revision::new(revision);
    }

    // Specs/bindings carry ids only; `ns` lives on the pipeline row.
    let mut pipeline_ns: BTreeMap<i64, Namespace> = BTreeMap::new();
    let mut spec_pipeline: BTreeMap<i64, i64> = BTreeMap::new();

    for row in rows_in.pipelines {
        let ns = parse_namespace(&row.ns)?;
        let pipeline_id = row.pipeline_id;
        let pipeline = Pipeline::try_from(&row).map_err(|e| {
            BackendError::new(format!(
                "pipeline {pipeline_id} (namespace {}) does not decode: {}; {}",
                row.ns,
                cause(&e),
                repair(pipeline_id)
            ))
        })?;
        pipeline_ns.insert(pipeline_id, ns.clone());
        docs.entry(ns)
            .or_default()
            .pipelines
            .insert(pipeline.pipeline_id, pipeline);
    }

    for row in rows_in.task_specs {
        let (spec_id, pipeline_id) = (row.spec_id, row.pipeline_id);
        let ns = pipeline_ns.get(&pipeline_id).cloned().ok_or_else(|| {
            BackendError::new(format!(
                "task_spec {spec_id} references unknown pipeline {pipeline_id}"
            ))
        })?;
        let spec_key = row.spec_key.clone();
        let spec = TaskSpecRecord::try_from(row).map_err(|e| {
            BackendError::new(format!(
                "task_spec {spec_id} (namespace {}, key {spec_key}) does not decode: {}; {}",
                ns.as_key(),
                cause(&e),
                repair(pipeline_id)
            ))
        })?;
        spec_pipeline.insert(spec_id, pipeline_id);
        docs.entry(ns).or_default().specs.insert(spec.spec_id, spec);
    }

    for row in rows_in.partition_bindings {
        let spec_id = row.spec_id;
        let pipeline_id = *spec_pipeline.get(&spec_id).ok_or_else(|| {
            BackendError::new(format!(
                "partition_binding {spec_id} references unknown task_spec"
            ))
        })?;
        let ns = pipeline_ns.get(&pipeline_id).cloned().ok_or_else(|| {
            BackendError::new(format!(
                "partition_binding {spec_id} references unknown pipeline {pipeline_id}"
            ))
        })?;
        docs.entry(ns).or_default().partition_bindings.insert(
            SpecId::new(i64_to_u32(spec_id, "partition_binding.spec_id")?),
            mapping::decode_partitions(&row.partitions)?,
        );
    }

    let reservations = rows_in
        .reservations
        .into_iter()
        .map(PipelineReservation::try_from)
        .collect::<Result<Vec<_>, _>>()?;

    Ok(docs
        .into_iter()
        .map(|(ns, doc)| (ns, Arc::new(doc)))
        .collect::<DesiredState>()
        .with_reservations(reservations))
}

/// The decode error's own cause, not the generic wrapper text.
fn cause(err: &BackendError) -> String {
    std::error::Error::source(err).map_or_else(|| err.to_string(), ToString::to_string)
}

/// Dropping the pipeline cascades its `task_spec` and `partition_binding` rows;
/// the org apply recreates them. `applied_plan` has no foreign key and is overwritten.
fn repair(pipeline_id: i64) -> String {
    format!(
        "repair: DELETE FROM pipeline WHERE pipeline_id = {pipeline_id}, then apply the org again"
    )
}

fn parse_namespace(key: &str) -> Result<Namespace, BackendError> {
    Namespace::parse(key).ok_or_else(|| BackendError::new(format!("unknown namespace key {key:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mapping::{NamespaceRow, PartitionBindingRow, PipelineRow, TaskSpecRow};

    fn pipeline_row(pipeline_id: i64, ns: &str) -> PipelineRow {
        PipelineRow {
            pipeline_id,
            ns: ns.to_string(),
            kind: "provision".to_string(),
            state: "pending".to_string(),
            parallelism: "\"Singleton\"".to_string(),
        }
    }

    fn task_spec_row(spec_id: i64, pipeline_id: i64) -> TaskSpecRow {
        TaskSpecRow {
            spec_id,
            pipeline_id,
            spec_key: format!("spec-{spec_id}"),
            body: r#"{"OrgStore":{"org":"acme"}}"#.to_string(),
            parallelism: None,
            input: None,
        }
    }

    fn rows_of(
        namespaces: Vec<NamespaceRow>,
        pipelines: Vec<PipelineRow>,
        task_specs: Vec<TaskSpecRow>,
        partition_bindings: Vec<PartitionBindingRow>,
    ) -> CatalogRows {
        CatalogRows {
            namespaces,
            pipelines,
            task_specs,
            partition_bindings,
            reservations: vec![],
        }
    }

    #[test]
    fn rows_group_under_their_pipelines_namespace() {
        let state = assemble(rows_of(
            vec![NamespaceRow {
                ns: "org:acme".to_string(),
                revision: 4,
            }],
            vec![pipeline_row(1, "org:acme")],
            vec![task_spec_row(10, 1)],
            vec![PartitionBindingRow {
                spec_id: 10,
                partitions: "[0,1]".to_string(),
            }],
        ))
        .unwrap();

        let doc = state
            .namespace(&Namespace::Org(crate::OrgId::new("acme")))
            .expect("org namespace should exist");
        assert_eq!(doc.revision, Revision::new(4));
        assert_eq!(doc.pipelines.len(), 1);
        assert_eq!(doc.specs.len(), 1);
        assert_eq!(doc.partition_bindings[&SpecId::new(10)].len(), 2);
    }

    #[test]
    fn orphan_task_spec_fails_the_load() {
        let err =
            assemble(rows_of(vec![], vec![], vec![task_spec_row(10, 99)], vec![])).unwrap_err();
        assert!(err.to_string().contains("unknown pipeline"));
    }

    #[test]
    fn undecodable_task_spec_names_the_row_and_one_repair() {
        let mut spec = task_spec_row(10, 1);
        spec.body = r#"{"Provision":{}}"#.to_string();
        let err = assemble(rows_of(
            vec![],
            vec![pipeline_row(1, "org:acme")],
            vec![spec],
            vec![],
        ))
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("task_spec 10 (namespace org:acme, key spec-10)"),
            "{err}"
        );
        assert!(
            err.contains("DELETE FROM pipeline WHERE pipeline_id = 1"),
            "{err}"
        );
    }

    #[test]
    fn orphan_partition_binding_fails_the_load() {
        let err = assemble(rows_of(
            vec![],
            vec![],
            vec![],
            vec![PartitionBindingRow {
                spec_id: 10,
                partitions: "[0]".to_string(),
            }],
        ))
        .unwrap_err();
        assert!(err.to_string().contains("unknown task_spec"));
    }

    #[test]
    fn unknown_namespace_key_fails_the_load() {
        let err = assemble(rows_of(
            vec![NamespaceRow {
                ns: "tenant:acme".to_string(),
                revision: 1,
            }],
            vec![],
            vec![],
            vec![],
        ))
        .unwrap_err();
        assert!(err.to_string().contains("unknown namespace key"));
    }

    #[test]
    fn reservation_rows_load_store_wide() {
        use crate::mapping::ReservationRow;
        let mut rows = rows_of(vec![], vec![], vec![], vec![]);
        rows.reservations = vec![ReservationRow {
            first_id: 6,
            last_id: 10,
            ns: "org:acme".to_string(),
            table_id: None,
            sink: None,
        }];

        let state = assemble(rows).unwrap();

        let loaded: Vec<_> = state.reservations().collect();
        assert_eq!(loaded.len(), 1);
        assert_eq!(loaded[0].last.get(), 10);
    }

    #[test]
    fn reservation_with_bad_table_id_fails_the_load() {
        use crate::mapping::ReservationRow;
        let mut rows = rows_of(vec![], vec![], vec![], vec![]);
        rows.reservations = vec![ReservationRow {
            first_id: 6,
            last_id: 6,
            ns: "org:acme".to_string(),
            table_id: Some("not-a-uuid".to_string()),
            sink: None,
        }];

        assert!(assemble(rows).is_err());
    }
}
