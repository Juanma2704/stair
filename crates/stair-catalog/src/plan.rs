// SPDX-License-Identifier: Apache-2.0
//! Pure half of `apply`: revision check, validation, and [`RowOp`] planning.

use super::mapping::{self, PipelineRow, ReservationRow, TaskSpecRow, u32_to_i64};
use crate::{
    ApplyError, DesiredState, JobSpecMutation, Namespace, NamespaceDoc, Pipeline, PipelineId,
    PipelineKind, PipelineReservation, ProvisionPhase, Reserve, Revision, SpecId, TableId,
    TaskSpec, TaskSpecRecord,
};

/// Encoded row write for a backend to bind.
#[derive(Debug)]
pub(super) enum RowOp {
    UpsertNamespace {
        revision: i64,
    },
    InsertPipeline {
        pipeline_id: i64,
        ns: String,
        kind: String,
        state: String,
        parallelism: String,
    },
    UpdatePipelinePhase {
        pipeline_id: i64,
        state: String,
    },
    DeletePipeline {
        pipeline_id: i64,
    },
    DeleteTaskSpecsForPipeline {
        pipeline_id: i64,
    },
    InsertTaskSpec {
        spec_id: i64,
        pipeline_id: i64,
        spec_key: String,
        body: String,
        parallelism: Option<String>,
        input: Option<String>,
    },
    UpsertPartitionBinding {
        spec_id: i64,
        partitions: String,
    },
    InsertReservation {
        first_id: PipelineId,
        last_id: i64,
        ns: String,
        table_id: Option<String>,
        sink: Option<String>,
    },
}

/// What a planned apply leaves behind once its rows commit.
#[derive(Debug)]
pub(crate) struct Applied {
    pub doc: NamespaceDoc,
    /// The reservation row this apply inserted.
    pub reservation: Option<PipelineReservation>,
    /// First id of a `ReservePipelineIds`.
    pub reserved: Option<PipelineId>,
    /// `false` when the apply committed nothing: no revision bump, no bell.
    pub wrote: bool,
}

/// Check `expected` against the live revision (`None` → revision 0), then plan.
pub(super) fn plan(
    ns: &Namespace,
    actual: Option<i64>,
    expected: Option<Revision>,
    mutation: JobSpecMutation,
    state: &DesiredState,
) -> Result<(Vec<RowOp>, Applied), ApplyError> {
    let actual_revision = Revision::new(match actual {
        Some(revision) => mapping::i64_to_u64(revision, "namespace.revision").map_err(backend)?,
        None => 0,
    });

    if let Some(expected) = expected
        && expected != actual_revision
    {
        return Err(ApplyError::RevisionConflict {
            expected,
            actual: actual_revision,
        });
    }

    plan_mutation(ns, actual_revision, mutation, state)
}

fn plan_mutation(
    ns: &Namespace,
    actual_revision: Revision,
    mutation: JobSpecMutation,
    state: &DesiredState,
) -> Result<(Vec<RowOp>, Applied), ApplyError> {
    let ns_key = ns.as_key();
    let ns_key = ns_key.as_str();
    let new_revision = actual_revision.next();
    let mut doc = state
        .namespace(ns)
        .map(|doc| (**doc).clone())
        .unwrap_or_default();
    doc.revision = new_revision;
    let mut reservation = None;
    let mut reserved = None;

    let mut ops = vec![RowOp::UpsertNamespace {
        revision: mapping::u64_to_i64(new_revision.get(), "namespace.revision").map_err(backend)?,
    }];

    match mutation {
        JobSpecMutation::CreatePipeline { pipeline, specs } => {
            if doc.pipelines.contains_key(&pipeline.pipeline_id) {
                return Err(ApplyError::AlreadyExists {
                    pipeline_id: pipeline.pipeline_id,
                });
            }
            let id = pipeline.pipeline_id;
            let table_kind = matches!(
                pipeline.kind,
                PipelineKind::Materialize | PipelineKind::Egress
            );
            if table_kind {
                let covered = state.reservation_covering(id);
                // The reservation's kind (table or egress) is the pipeline's kind.
                let kind_matches = covered.is_some_and(|row| {
                    row.sink.is_some() == (pipeline.kind == PipelineKind::Egress)
                });
                if !kind_matches || !table_row_matches(covered, ns, id, &specs) {
                    return Err(ApplyError::Reserved { pipeline_id: id });
                }
            }
            match state.reservation_covering(id) {
                Some(row) if row.table_id.is_some() && table_kind => {}
                // Org apply reserves multiple ids. A singleton is a legacy id
                // or a table reservation and cannot be used for an org run.
                Some(row) if row.ns == *ns && row.first < row.last => {}
                Some(_) => {
                    return Err(ApplyError::Reserved { pipeline_id: id });
                }
                None => {
                    let row = PipelineReservation {
                        first: id,
                        last: id,
                        ns: ns.clone(),
                        table_id: None,
                        sink: None,
                    };
                    ops.push(insert_reservation_op(&row));
                    reservation = Some(row);
                }
            }
            validate_specs(id, &specs)?;
            ops.push(insert_pipeline_op(&pipeline, ns_key)?);
            for spec in &specs {
                ops.push(insert_task_spec_op(spec)?);
            }
            doc.pipelines.insert(pipeline.pipeline_id, pipeline);
            for spec in specs {
                doc.specs.insert(spec.spec_id, spec);
            }
        }

        JobSpecMutation::ReplacePipelineSpecs { pipeline_id, specs } => {
            require_pipeline(&doc, pipeline_id)?;
            if let Some(row) = state
                .reservation_covering(pipeline_id)
                .filter(|row| row.table_id.is_some())
                && !specs.is_empty()
                && !table_row_matches(Some(row), ns, pipeline_id, &specs)
            {
                return Err(ApplyError::Reserved { pipeline_id });
            }
            validate_specs(pipeline_id, &specs)?;
            ops.push(RowOp::DeleteTaskSpecsForPipeline {
                pipeline_id: u32_to_i64(pipeline_id.get()),
            });
            for spec in &specs {
                ops.push(insert_task_spec_op(spec)?);
            }
            forget_specs_of(&mut doc, pipeline_id);
            for spec in specs {
                doc.specs.insert(spec.spec_id, spec);
            }

            // Ready / Failed → Provisioning in this apply so Replace is one
            // revision, not a race between spec swap and phase flip (P2.2 §9).
            let current_phase = require_pipeline(&doc, pipeline_id)?.phase;
            if matches!(
                current_phase,
                ProvisionPhase::Ready | ProvisionPhase::Failed
            ) {
                ops.push(RowOp::UpdatePipelinePhase {
                    pipeline_id: u32_to_i64(pipeline_id.get()),
                    state: ProvisionPhase::Provisioning.as_str().to_string(),
                });
                doc.pipelines
                    .get_mut(&pipeline_id)
                    .expect("checked by require_pipeline above")
                    .phase = ProvisionPhase::Provisioning;
            }
        }

        JobSpecMutation::DeletePipeline { pipeline_id } => {
            require_pipeline(&doc, pipeline_id)?;
            ops.push(RowOp::DeletePipeline {
                pipeline_id: u32_to_i64(pipeline_id.get()),
            });
            doc.pipelines.remove(&pipeline_id);
            forget_specs_of(&mut doc, pipeline_id);
        }

        JobSpecMutation::SetProvisionPhase { pipeline_id, phase } => {
            let current_phase = require_pipeline(&doc, pipeline_id)?.phase;
            if !current_phase.can_transition_to(phase) {
                return Err(ApplyError::IllegalTransition {
                    from: current_phase,
                    to: phase,
                });
            }
            ops.push(RowOp::UpdatePipelinePhase {
                pipeline_id: u32_to_i64(pipeline_id.get()),
                state: phase.as_str().to_string(),
            });
            doc.pipelines
                .get_mut(&pipeline_id)
                .expect("checked by require_pipeline above")
                .phase = phase;
        }

        JobSpecMutation::SetPartitionBinding {
            spec_id,
            mut partitions,
        } => {
            // Existence is enforced by FK; violation surfaces as Backend.
            partitions.sort_unstable();
            let encoded = mapping::encode_partitions(&partitions).map_err(backend)?;
            ops.push(RowOp::UpsertPartitionBinding {
                spec_id: u32_to_i64(spec_id.get()),
                partitions: encoded,
            });
            doc.partition_bindings.insert(spec_id, partitions);
        }

        JobSpecMutation::ReservePipelineIds(want) => {
            let (width, table_id, sink) = match want {
                Reserve::Run(width) => (width.get(), None, None),
                Reserve::Table(table) => (1, Some(table), None),
                Reserve::Egress { table, sink } => (1, Some(table), Some(sink)),
            };
            let held = table_id.as_ref().and_then(|table| match &sink {
                None => state.reservation_of(table),
                Some(sink) => state.egress_reservation_of(table, sink),
            });
            if let Some(row) = held {
                if row.ns != *ns {
                    return Err(ApplyError::Reserved {
                        pipeline_id: row.first,
                    });
                }
                row.first
                    .spec_id_block()
                    .ok_or(ApplyError::IdsExhausted { width: 1 })?;
                doc.revision = actual_revision;
                let applied = Applied {
                    doc,
                    reservation: None,
                    reserved: Some(row.first),
                    wrote: false,
                };
                return Ok((Vec::new(), applied));
            }
            let first = state
                .highest_id()
                .checked_add(1)
                .ok_or(ApplyError::IdsExhausted { width })?;
            let last = first
                .checked_add(width - 1)
                .ok_or(ApplyError::IdsExhausted { width })?;
            let first = PipelineId::new(first);
            if table_id.is_some() && first.spec_id_block().is_none() {
                return Err(ApplyError::IdsExhausted { width });
            }
            let row = PipelineReservation {
                first,
                last: PipelineId::new(last),
                ns: ns.clone(),
                table_id,
                sink,
            };
            ops.push(insert_reservation_op(&row));
            reserved = Some(row.first);
            reservation = Some(row);
        }
    }

    let applied = Applied {
        doc,
        reservation,
        reserved,
        wrote: true,
    };
    Ok((ops, applied))
}

fn insert_reservation_op(row: &PipelineReservation) -> RowOp {
    let encoded = ReservationRow::from(row);
    RowOp::InsertReservation {
        first_id: row.first,
        last_id: encoded.last_id,
        ns: encoded.ns,
        table_id: encoded.table_id,
        sink: encoded.sink,
    }
}

fn backend(e: crate::BackendError) -> ApplyError {
    ApplyError::Backend(e)
}

fn require_pipeline(doc: &NamespaceDoc, pipeline_id: PipelineId) -> Result<&Pipeline, ApplyError> {
    doc.pipelines
        .get(&pipeline_id)
        .ok_or(ApplyError::NotFound { pipeline_id })
}

/// A table pipeline holds `Materialize` or `Operational` specs, all for the `table_id` its
/// one-id reservation carries, in the writer's own namespace (P1.2 § 7.1). An Operational table
/// also holds one `Materialize` mirror spec per CDC generation (P12.38 PD4). An egress pipeline
/// holds exactly one `Egress` spec whose (table, sink) equals its egress reservation's (P12.36 D-EG1).
fn table_row_matches(
    covering: Option<&PipelineReservation>,
    ns: &Namespace,
    id: PipelineId,
    specs: &[TaskSpecRecord],
) -> bool {
    fn key_of(spec: &TaskSpecRecord) -> Option<(TableId, Option<&str>)> {
        match &spec.body {
            TaskSpec::Materialize { table_id, .. } | TaskSpec::Operational { table_id, .. } => {
                Some((*table_id, None))
            }
            TaskSpec::Egress { table_id, sink } => Some((*table_id, Some(sink.as_str()))),
            _ => None,
        }
    }
    let Some(first) = specs.first().and_then(key_of) else {
        return false;
    };
    specs.iter().all(|spec| key_of(spec) == Some(first))
        && (first.1.is_none() || specs.len() == 1)
        && covering.is_some_and(|row| {
            row.ns == *ns
                && row.first == id
                && row.last == id
                && row.table_id.as_ref() == Some(&first.0)
                && row.sink.as_deref() == first.1
        })
}

fn validate_specs(pipeline_id: PipelineId, specs: &[TaskSpecRecord]) -> Result<(), ApplyError> {
    let block = pipeline_id
        .spec_id_block()
        .ok_or(ApplyError::IdsExhausted { width: 1 })?;
    if let Some(spec) = specs
        .iter()
        .find(|spec| spec.pipeline_id != pipeline_id || !block.contains(&spec.spec_id.get()))
    {
        return Err(ApplyError::InvalidSpec {
            pipeline_id,
            spec_id: spec.spec_id,
        });
    }
    Ok(())
}

/// Mirror `ON DELETE CASCADE` in the cached doc.
fn forget_specs_of(doc: &mut NamespaceDoc, pipeline_id: PipelineId) {
    let dead: Vec<SpecId> = doc
        .specs
        .iter()
        .filter(|(_, spec)| spec.pipeline_id == pipeline_id)
        .map(|(spec_id, _)| *spec_id)
        .collect();
    for spec_id in dead {
        doc.specs.remove(&spec_id);
        doc.partition_bindings.remove(&spec_id);
    }
}

fn insert_pipeline_op(pipeline: &Pipeline, ns_key: &str) -> Result<RowOp, ApplyError> {
    let row = PipelineRow::from_pipeline(pipeline, ns_key).map_err(backend)?;
    Ok(RowOp::InsertPipeline {
        pipeline_id: row.pipeline_id,
        ns: row.ns,
        kind: row.kind,
        state: row.state,
        parallelism: row.parallelism,
    })
}

fn insert_task_spec_op(spec: &TaskSpecRecord) -> Result<RowOp, ApplyError> {
    let row = TaskSpecRow::try_from(spec).map_err(backend)?;
    Ok(RowOp::InsertTaskSpec {
        spec_id: row.spec_id,
        pipeline_id: row.pipeline_id,
        spec_key: row.spec_key,
        body: row.body,
        parallelism: row.parallelism,
        input: row.input,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ProvisionPhase;
    use crate::fixtures::{NS_KEY as NS, pipeline, spec};

    fn org() -> Namespace {
        Namespace::parse(NS).expect("fixture key parses")
    }

    fn plan_doc(
        revision: Revision,
        mutation: JobSpecMutation,
        doc: Option<&NamespaceDoc>,
    ) -> Result<(Vec<RowOp>, NamespaceDoc), ApplyError> {
        let state = doc.map_or_else(DesiredState::default, |doc| {
            DesiredState::default().with_namespace(org(), doc.clone())
        });
        plan_mutation(&org(), revision, mutation, &state).map(|(ops, applied)| (ops, applied.doc))
    }

    fn doc_with(pipeline: Pipeline, specs: Vec<TaskSpecRecord>) -> NamespaceDoc {
        let (_, doc) = plan_doc(
            Revision::new(0),
            JobSpecMutation::CreatePipeline { pipeline, specs },
            None,
        )
        .expect("create should plan cleanly");
        doc
    }

    #[test]
    fn absent_namespace_reads_as_revision_zero() {
        let err = plan(
            &org(),
            None,
            Some(Revision::new(3)),
            JobSpecMutation::DeletePipeline {
                pipeline_id: PipelineId::new(1),
            },
            &DesiredState::default(),
        )
        .unwrap_err();

        assert!(matches!(
            err,
            ApplyError::RevisionConflict { expected, actual }
                if expected == Revision::new(3) && actual == Revision::new(0)
        ));
    }

    #[test]
    fn create_plans_one_row_per_object_and_bumps_revision() {
        let (ops, doc) = plan_doc(
            Revision::new(4),
            JobSpecMutation::CreatePipeline {
                pipeline: pipeline(1),
                specs: vec![spec(110, 1), spec(111, 1)],
            },
            None,
        )
        .unwrap();

        // namespace + reservation (id 1 is uncovered) + pipeline + two specs
        assert_eq!(ops.len(), 5);
        assert_eq!(doc.revision, Revision::new(5));
        assert_eq!(doc.specs.len(), 2);
    }

    #[test]
    fn delete_pipeline_forgets_its_specs_and_bindings() {
        let mut doc = doc_with(pipeline(1), vec![spec(110, 1)]);
        doc.partition_bindings
            .insert(SpecId::new(110), vec![crate::PartitionId::new(0)]);

        let (_, after) = plan_doc(
            doc.revision,
            JobSpecMutation::DeletePipeline {
                pipeline_id: PipelineId::new(1),
            },
            Some(&doc),
        )
        .unwrap();

        assert!(after.pipelines.is_empty());
        assert!(after.specs.is_empty());
        assert!(after.partition_bindings.is_empty());
    }

    #[test]
    fn replace_on_ready_moves_phase_to_provisioning() {
        let mut doc = doc_with(pipeline(1), vec![spec(110, 1)]);
        doc.pipelines
            .get_mut(&PipelineId::new(1))
            .expect("created")
            .phase = ProvisionPhase::Ready;

        let (ops, after) = plan_doc(
            doc.revision,
            JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id: PipelineId::new(1),
                specs: vec![spec(111, 1)],
            },
            Some(&doc),
        )
        .unwrap();

        assert_eq!(
            after.pipelines[&PipelineId::new(1)].phase,
            ProvisionPhase::Provisioning
        );
        assert!(after.specs.contains_key(&SpecId::new(111)));
        assert!(!after.specs.contains_key(&SpecId::new(110)));
        assert!(
            ops.iter()
                .any(|op| matches!(op, RowOp::UpdatePipelinePhase { .. })),
            "Ready → Provisioning must write a phase row"
        );
    }

    #[test]
    fn replace_on_provisioning_leaves_phase() {
        let mut doc = doc_with(pipeline(1), vec![spec(110, 1)]);
        doc.pipelines
            .get_mut(&PipelineId::new(1))
            .expect("created")
            .phase = ProvisionPhase::Provisioning;

        let (ops, after) = plan_doc(
            doc.revision,
            JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id: PipelineId::new(1),
                specs: vec![spec(110, 1)],
            },
            Some(&doc),
        )
        .unwrap();

        assert_eq!(
            after.pipelines[&PipelineId::new(1)].phase,
            ProvisionPhase::Provisioning
        );
        assert!(
            !ops.iter()
                .any(|op| matches!(op, RowOp::UpdatePipelinePhase { .. })),
            "already-Provisioning must not write a phase row"
        );
    }

    #[test]
    fn replace_on_pending_leaves_phase() {
        let doc = doc_with(pipeline(1), vec![spec(110, 1)]);

        let (_, after) = plan_doc(
            doc.revision,
            JobSpecMutation::ReplacePipelineSpecs {
                pipeline_id: PipelineId::new(1),
                specs: vec![spec(110, 1)],
            },
            Some(&doc),
        )
        .unwrap();

        assert_eq!(
            after.pipelines[&PipelineId::new(1)].phase,
            ProvisionPhase::Pending
        );
    }

    #[test]
    fn illegal_phase_transition_is_rejected() {
        let doc = doc_with(pipeline(1), vec![]);

        let err = plan_doc(
            doc.revision,
            JobSpecMutation::SetProvisionPhase {
                pipeline_id: PipelineId::new(1),
                phase: ProvisionPhase::Ready,
            },
            Some(&doc),
        )
        .unwrap_err();

        assert!(matches!(
            err,
            ApplyError::IllegalTransition {
                from: ProvisionPhase::Pending,
                to: ProvisionPhase::Ready
            }
        ));
    }

    #[test]
    fn partition_binding_is_planned_sorted() {
        let doc = doc_with(pipeline(1), vec![spec(110, 1)]);

        let (ops, after) = plan_doc(
            doc.revision,
            JobSpecMutation::SetPartitionBinding {
                spec_id: SpecId::new(110),
                partitions: vec![crate::PartitionId::new(2), crate::PartitionId::new(0)],
            },
            Some(&doc),
        )
        .unwrap();

        let RowOp::UpsertPartitionBinding { partitions, .. } = &ops[1] else {
            panic!("expected a partition-binding upsert");
        };
        assert_eq!(partitions, "[0,2]");
        assert_eq!(
            after.partition_bindings[&SpecId::new(110)],
            vec![crate::PartitionId::new(0), crate::PartitionId::new(2)]
        );
    }

    fn plan_in(
        state: &DesiredState,
        ns: &Namespace,
        mutation: JobSpecMutation,
    ) -> Result<(Vec<RowOp>, Applied), ApplyError> {
        let revision = state
            .namespace(ns)
            .map_or(Revision::new(0), |doc| doc.revision);
        plan_mutation(ns, revision, mutation, state)
    }

    fn commit(state: &DesiredState, ns: &Namespace, applied: Applied) -> DesiredState {
        state.with_commit(ns.clone(), applied.doc, applied.reservation)
    }

    fn run(width: u32) -> JobSpecMutation {
        JobSpecMutation::ReservePipelineIds(Reserve::Run(width.try_into().unwrap()))
    }

    fn other() -> Namespace {
        Namespace::Org(crate::OrgId::new("globex"))
    }

    fn lr(n: u128) -> crate::TableId {
        crate::TableId(uuid::Uuid::from_u128(n))
    }

    fn reserve_in(state: &DesiredState, ns: &Namespace, mutation: JobSpecMutation) -> DesiredState {
        let (_, applied) = plan_in(state, ns, mutation).unwrap();
        commit(state, ns, applied)
    }

    fn row(first: u32, last: u32, ns: &Namespace) -> PipelineReservation {
        PipelineReservation {
            first: PipelineId::new(first),
            last: PipelineId::new(last),
            ns: ns.clone(),
            table_id: None,
            sink: None,
        }
    }

    #[test]
    fn runs_start_one_above_everything_and_never_overlap() {
        let state = DesiredState::default();
        let (_, first) = plan_in(&state, &org(), run(5)).unwrap();
        assert_eq!(first.reserved, Some(PipelineId::new(1)));
        let state = commit(&state, &org(), first);

        let (_, second) = plan_in(&state, &org(), run(5)).unwrap();
        assert_eq!(second.reserved, Some(PipelineId::new(6)));
    }

    #[test]
    fn run_starts_above_highest_pipeline_and_reservation() {
        let state = DesiredState::default()
            .with_reservations([row(50, 55, &other())])
            .with_namespace(org(), doc_with(pipeline(40), vec![]));

        let (_, applied) = plan_in(&state, &org(), run(5)).unwrap();

        assert_eq!(applied.reserved, Some(PipelineId::new(56)));
        assert_eq!(applied.reservation.unwrap().last, PipelineId::new(60));
        assert!(applied.wrote);
    }

    #[test]
    fn run_past_u32_max_is_exhausted_and_writes_nothing() {
        let state = DesiredState::default().with_reservations([row(1, u32::MAX - 2, &org())]);

        let err = plan_in(&state, &org(), run(5)).unwrap_err();

        assert!(matches!(err, ApplyError::IdsExhausted { width: 5 }));
        let full = DesiredState::default().with_reservations([row(1, u32::MAX, &org())]);
        let err = plan_in(&full, &org(), run(1)).unwrap_err();
        assert!(matches!(err, ApplyError::IdsExhausted { width: 1 }));
    }

    #[test]
    fn table_reserve_is_idempotent_and_commits_nothing() {
        let table = JobSpecMutation::ReservePipelineIds(Reserve::Table(lr(7)));
        let state = reserve_in(&DesiredState::default(), &org(), table.clone());
        let id = state.reservation_of(&lr(7)).unwrap().first;

        let (ops, again) = plan_in(&state, &org(), table).unwrap();

        assert!(ops.is_empty());
        assert!(!again.wrote);
        assert_eq!(again.reserved, Some(id));
        assert_eq!(
            again.doc.revision,
            state.namespace(&org()).unwrap().revision
        );
    }

    fn table_spec(
        pipeline: u32,
        spec_id: u32,
        key: &str,
        table: u128,
        mirror: bool,
    ) -> TaskSpecRecord {
        let relation = crate::SpecRelation {
            schema: "public".to_owned(),
            table: "t".to_owned(),
        };
        let body = if mirror {
            TaskSpec::Materialize {
                stream: crate::TopicName::new("s"),
                table_id: lr(table),
                definition_version: 1,
                relation,
            }
        } else {
            TaskSpec::Operational {
                table_id: lr(table),
                definition_version: 1,
                relation,
                mirror: None,
                synced: false,
            }
        };
        TaskSpecRecord {
            spec_id: SpecId::new(spec_id),
            pipeline_id: PipelineId::new(pipeline),
            spec_key: key.to_owned(),
            body,
            parallelism: None,
            input: None,
        }
    }

    #[test]
    fn a_table_pipeline_holds_the_operational_spec_and_its_mirrors_but_no_other_tables_spec() {
        let state = reserve_in(
            &DesiredState::default(),
            &org(),
            JobSpecMutation::ReservePipelineIds(Reserve::Table(lr(7))),
        );
        let id = state.reservation_of(&lr(7)).unwrap().first;
        let at = |specs| JobSpecMutation::CreatePipeline {
            pipeline: Pipeline {
                kind: PipelineKind::Materialize,
                ..pipeline(id.get())
            },
            specs,
        };
        let first = id.spec_id_block().unwrap().start().to_owned();

        let both = vec![
            table_spec(id.get(), first, "operational", 7, false),
            table_spec(id.get(), first + 1, "mirror-g0", 7, true),
        ];
        let planned = plan_in(&state, &org(), at(both));
        assert!(planned.is_ok(), "{:?}", planned.err());

        let foreign = vec![
            table_spec(id.get(), first, "operational", 7, false),
            table_spec(id.get(), first + 1, "mirror-g0", 8, true),
        ];
        let err = plan_in(&state, &org(), at(foreign)).unwrap_err();
        assert!(matches!(err, ApplyError::Reserved { .. }));
    }

    fn egress(table: u128, sink: &str) -> JobSpecMutation {
        JobSpecMutation::ReservePipelineIds(Reserve::Egress {
            table: lr(table),
            sink: sink.to_owned(),
        })
    }

    fn egress_spec(pipeline: u32, spec_id: u32, table: u128, sink: &str) -> TaskSpecRecord {
        TaskSpecRecord {
            spec_id: SpecId::new(spec_id),
            pipeline_id: PipelineId::new(pipeline),
            spec_key: sink.to_owned(),
            body: TaskSpec::Egress {
                table_id: lr(table),
                sink: sink.to_owned(),
            },
            parallelism: None,
            input: None,
        }
    }

    #[test]
    fn egress_reserve_returns_the_same_id_for_one_table_and_sink() {
        let first = reserve_in(&DesiredState::default(), &org(), egress(7, "a"));
        let id = first.egress_reservation_of(&lr(7), "a").unwrap().first;

        let (ops, again) = plan_in(&first, &org(), egress(7, "a")).unwrap();
        assert!(ops.is_empty());
        assert_eq!(again.reserved, Some(id));

        let (_, other_sink) = plan_in(&first, &org(), egress(7, "b")).unwrap();
        assert_ne!(other_sink.reserved, Some(id));
    }

    #[test]
    fn egress_reserve_does_not_touch_the_tables_own_reservation() {
        let state = reserve_in(&DesiredState::default(), &org(), egress(7, "a"));
        assert!(state.reservation_of(&lr(7)).is_none());

        let table = JobSpecMutation::ReservePipelineIds(Reserve::Table(lr(7)));
        let (_, applied) = plan_in(&state, &org(), table).unwrap();
        assert!(applied.reservation.is_some_and(|row| row.sink.is_none()));
    }

    #[test]
    fn egress_reserved_by_another_namespace_is_reserved() {
        let state = reserve_in(&DesiredState::default(), &other(), egress(7, "a"));

        let err = plan_in(&state, &org(), egress(7, "a")).unwrap_err();

        assert!(matches!(err, ApplyError::Reserved { .. }));
    }

    fn egress_pipeline(
        state: &DesiredState,
        specs: impl Fn(u32, u32) -> Vec<TaskSpecRecord>,
    ) -> (JobSpecMutation, JobSpecMutation) {
        let id = state.egress_reservation_of(&lr(7), "a").unwrap().first;
        let first = *id.spec_id_block().unwrap().start();
        let at = |kind| JobSpecMutation::CreatePipeline {
            pipeline: Pipeline {
                kind,
                ..pipeline(id.get())
            },
            specs: specs(id.get(), first),
        };
        (at(PipelineKind::Egress), at(PipelineKind::Materialize))
    }

    #[test]
    fn an_egress_pipeline_holds_only_its_own_egress_spec() {
        let state = reserve_in(&DesiredState::default(), &org(), egress(7, "a"));

        let (own, as_materialize) =
            egress_pipeline(&state, |id, first| vec![egress_spec(id, first, 7, "a")]);
        assert!(plan_in(&state, &org(), own).is_ok());
        let err = plan_in(&state, &org(), as_materialize).unwrap_err();
        assert!(matches!(err, ApplyError::Reserved { .. }), "{err:?}");

        let (wrong_sink, _) =
            egress_pipeline(&state, |id, first| vec![egress_spec(id, first, 7, "b")]);
        assert!(plan_in(&state, &org(), wrong_sink).is_err());
        let (wrong_table, _) =
            egress_pipeline(&state, |id, first| vec![egress_spec(id, first, 8, "a")]);
        assert!(plan_in(&state, &org(), wrong_table).is_err());
        let (two, _) = egress_pipeline(&state, |id, first| {
            vec![
                egress_spec(id, first, 7, "a"),
                egress_spec(id, first + 1, 7, "a"),
            ]
        });
        assert!(plan_in(&state, &org(), two).is_err());
        let (materialize_spec, _) = egress_pipeline(&state, |id, first| {
            vec![table_spec(id, first, "mirror", 7, true)]
        });
        assert!(plan_in(&state, &org(), materialize_spec).is_err());
    }

    #[test]
    fn a_materialize_pipeline_refuses_an_egress_spec() {
        let state = reserve_in(
            &DesiredState::default(),
            &org(),
            JobSpecMutation::ReservePipelineIds(Reserve::Table(lr(7))),
        );
        let id = state.reservation_of(&lr(7)).unwrap().first;
        let first = *id.spec_id_block().unwrap().start();
        let create = |spec| JobSpecMutation::CreatePipeline {
            pipeline: Pipeline {
                kind: PipelineKind::Materialize,
                ..pipeline(id.get())
            },
            specs: vec![spec],
        };

        let err =
            plan_in(&state, &org(), create(egress_spec(id.get(), first, 7, "a"))).unwrap_err();
        assert!(matches!(err, ApplyError::Reserved { .. }), "{err:?}");
        let baseline = create(table_spec(id.get(), first, "mirror", 7, true));
        assert!(plan_in(&state, &org(), baseline).is_ok());
    }

    #[test]
    fn table_reserved_by_another_namespace_is_reserved() {
        let table = JobSpecMutation::ReservePipelineIds(Reserve::Table(lr(7)));
        let state = reserve_in(&DesiredState::default(), &other(), table.clone());

        let err = plan_in(&state, &org(), table).unwrap_err();

        assert!(
            matches!(err, ApplyError::Reserved { pipeline_id } if pipeline_id == PipelineId::new(1))
        );
    }

    #[test]
    fn create_inside_another_namespaces_run_is_reserved() {
        let state = reserve_in(&DesiredState::default(), &other(), run(5));

        let err = plan_in(
            &state,
            &org(),
            JobSpecMutation::CreatePipeline {
                pipeline: pipeline(3),
                specs: vec![],
            },
        )
        .unwrap_err();

        assert!(
            matches!(err, ApplyError::Reserved { pipeline_id } if pipeline_id == PipelineId::new(3))
        );
    }

    #[test]
    fn create_at_own_run_writes_no_row_and_uncovered_writes_one() {
        let state = reserve_in(&DesiredState::default(), &org(), run(5));
        let create = |id| JobSpecMutation::CreatePipeline {
            pipeline: pipeline(id),
            specs: vec![],
        };

        let (ops, own) = plan_in(&state, &org(), create(1)).unwrap();
        assert!(own.reservation.is_none());
        assert!(
            !ops.iter()
                .any(|op| matches!(op, RowOp::InsertReservation { .. }))
        );

        let (ops, uncovered) = plan_in(&state, &org(), create(40)).unwrap();
        let inserted = uncovered.reservation.unwrap();
        assert_eq!(
            (inserted.first, inserted.last),
            (PipelineId::new(40), PipelineId::new(40))
        );
        assert!(
            ops.iter()
                .any(|op| matches!(op, RowOp::InsertReservation { .. }))
        );
    }

    #[test]
    fn delete_pipeline_leaves_its_reservation() {
        let state = reserve_in(&DesiredState::default(), &org(), run(5));
        let state = reserve_in(
            &state,
            &org(),
            JobSpecMutation::CreatePipeline {
                pipeline: pipeline(1),
                specs: vec![],
            },
        );

        let (ops, applied) = plan_in(
            &state,
            &org(),
            JobSpecMutation::DeletePipeline {
                pipeline_id: PipelineId::new(1),
            },
        )
        .unwrap();

        assert!(
            ops.iter()
                .all(|op| !matches!(op, RowOp::InsertReservation { .. }))
        );
        assert!(applied.reservation.is_none());
        assert_eq!(commit(&state, &org(), applied).reservations().count(), 1);
    }
}
