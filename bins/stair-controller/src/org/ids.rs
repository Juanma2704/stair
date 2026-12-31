// SPDX-License-Identifier: Apache-2.0
//! D5 pipeline identity: resolve the org's run, bind a reserved base to its
//! ids, refuse a shape the law does not describe. The catalog hands out bases
//! (P1.2 §7.1). Pure over a borrowed [`DesiredState`].

use std::num::NonZeroU32;

use stair_catalog::{DesiredState, Namespace, OrgId, PipelineId, PipelineKind};

/// Pipeline ids one org's first apply reserves: provision, batch, sink, parse and cdc.
pub(crate) const RUN_WIDTH: NonZeroU32 = NonZeroU32::new(5).unwrap();

/// Base a first apply lowers at before the catalog has reserved its run.
pub(crate) const PROVISIONAL: u32 = 1;

/// The org's provision / batch / sink / parse / cdc pipeline ids (`base` to `base + 4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PipelineIds {
    /// Provision pipeline id (the org's base).
    pub provision: u32,
    /// Batch pipeline id (`provision + 1`).
    pub batch: u32,
    /// Sink pipeline id (`provision + 2`).
    pub sink: u32,
    /// Parse pipeline id (`provision + 3`, P12.2 PD10).
    pub parse: u32,
    /// Cdc pipeline id (`provision + 4`, P12.38).
    pub cdc: u32,
}

/// Why resolve / allocate / the spec-id block refused. The service maps this
/// to a gRPC status; this module does not construct one.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum IdError {
    /// Two or more Provision pipelines in the org.
    #[error("ambiguous target")]
    AmbiguousTarget,
    /// A pipeline id the org's run does not contain.
    #[error("pipeline id {id} is outside the org's run {base}..={end}")]
    OutsideRun {
        /// Observed pipeline id.
        id: u64,
        /// Org base (the Provision pipeline id).
        base: u64,
        /// Inclusive end of the reserved run (`base + 4`).
        end: u64,
    },
    /// A batch, sink, parse or cdc pipeline whose id is not `base + 1` to `base + 4`.
    #[error("pipeline id {id} is not the org's {kind} id {expected}")]
    UnexpectedId {
        /// Observed pipeline id.
        id: u64,
        /// `batch`, `sink`, `parse` or `cdc`.
        kind: &'static str,
        /// Required id for that kind.
        expected: u64,
    },
    /// Spec-id block `[start, end]` has no free id for the requested count.
    #[error("pipeline {pipeline_id} spec-id block [{start}, {end}] is full")]
    BlockFull {
        /// Pipeline whose block is exhausted.
        pipeline_id: u64,
        /// Inclusive block start (`pipeline_id × 100`).
        start: u32,
        /// Inclusive block end (`start + 99`).
        end: u32,
    },
    /// `pipeline_id` does not fit a `u32` spec-id block (checked before × 100).
    #[error("pipeline_id {0} does not fit a spec-id block")]
    PipelineTooLarge(u64),
}

/// The org's run from its `Provision` pipeline; `None` on a first apply.
pub fn resolve(org: &str, snapshot: &DesiredState) -> Result<Option<PipelineIds>, IdError> {
    let ns = Namespace::Org(OrgId::new(org));
    let doc = snapshot.namespace(&ns);
    let provisions: Vec<_> = doc
        .into_iter()
        .flat_map(|d| {
            d.pipelines
                .values()
                .filter(|p| p.kind == PipelineKind::Provision)
        })
        .collect();

    let base = match provisions.as_slice() {
        [] => {
            // A first deploy cut after it published the execution log has no run yet.
            let stray = doc.and_then(|d| {
                d.pipelines
                    .values()
                    .find(|p| p.kind != PipelineKind::Materialize)
            });
            return match stray {
                Some(stray) => Err(IdError::OutsideRun {
                    id: u64::from(stray.pipeline_id.get()),
                    base: 0,
                    end: 0,
                }),
                None => Ok(None),
            };
        }
        [p] => u64::from(p.pipeline_id.get()),
        _ => return Err(IdError::AmbiguousTarget),
    };
    refuse_shape(doc.map(|d| d.as_ref()), base)?;
    ids_from_base(base).map(Some)
}

/// The ids of the run that starts at `base`.
pub fn bind_run(base: u32) -> Result<PipelineIds, IdError> {
    ids_from_base(u64::from(base))
}

/// Lowest free spec ids in the pipeline's block `[id × 100, id × 100 + 99]`.
pub fn alloc_spec_ids(
    snapshot: &DesiredState,
    pipeline_id: u64,
    count: usize,
) -> Result<Vec<u32>, IdError> {
    if count == 0 {
        return Ok(Vec::new());
    }
    let block = spec_id_block(pipeline_id)?;
    let start = *block.start();
    let end = *block.end();
    let mut used = std::collections::BTreeSet::new();
    for (_, doc) in snapshot.namespaces() {
        for id in doc.specs.keys() {
            if block.contains(&id.get()) {
                used.insert(id.get());
            }
        }
    }
    let out: Vec<u32> = block.filter(|id| !used.contains(id)).take(count).collect();
    if out.len() == count {
        Ok(out)
    } else {
        Err(IdError::BlockFull {
            pipeline_id,
            start,
            end,
        })
    }
}

/// Sequential ids from the block start. Same as an empty-snapshot
/// [`alloc_spec_ids`] — the replace path must keep these ids stable.
pub(super) fn sequential_spec_ids(pipeline_id: u64, count: usize) -> Result<Vec<u32>, IdError> {
    alloc_spec_ids(&DesiredState::default(), pipeline_id, count)
}

pub(super) fn spec_id_base(pipeline_id: u64) -> Result<u32, IdError> {
    Ok(*spec_id_block(pipeline_id)?.start())
}

fn spec_id_block(pipeline_id: u64) -> Result<std::ops::RangeInclusive<u32>, IdError> {
    let id = u32::try_from(pipeline_id).map_err(|_| IdError::PipelineTooLarge(pipeline_id))?;
    PipelineId::new(id)
        .spec_id_block()
        .ok_or(IdError::PipelineTooLarge(pipeline_id))
}

fn refuse_shape(doc: Option<&stair_catalog::NamespaceDoc>, base: u64) -> Result<(), IdError> {
    let Some(doc) = doc else {
        return Ok(());
    };
    let end = base + 4;
    for p in doc.pipelines.values() {
        // A table's pipeline id comes from its own reservation, outside the run.
        if matches!(p.kind, PipelineKind::Materialize | PipelineKind::Egress) {
            continue;
        }
        let id = u64::from(p.pipeline_id.get());
        if !(base..=end).contains(&id) {
            return Err(IdError::OutsideRun { id, base, end });
        }
        match p.kind {
            PipelineKind::Provision if id != base => {
                return Err(IdError::OutsideRun { id, base, end });
            }
            PipelineKind::Batch if id != base + 1 => {
                return Err(IdError::UnexpectedId {
                    id,
                    kind: "batch",
                    expected: base + 1,
                });
            }
            PipelineKind::Sink if id != base + 2 => {
                return Err(IdError::UnexpectedId {
                    id,
                    kind: "sink",
                    expected: base + 2,
                });
            }
            PipelineKind::Parse if id != base + 3 => {
                return Err(IdError::UnexpectedId {
                    id,
                    kind: "parse",
                    expected: base + 3,
                });
            }
            PipelineKind::Cdc if id != base + 4 => {
                return Err(IdError::UnexpectedId {
                    id,
                    kind: "cdc",
                    expected: base + 4,
                });
            }
            PipelineKind::Provision
            | PipelineKind::Batch
            | PipelineKind::Sink
            | PipelineKind::Parse
            | PipelineKind::Cdc
            | PipelineKind::Materialize
            | PipelineKind::Egress => {}
        }
    }
    Ok(())
}

fn ids_from_base(base: u64) -> Result<PipelineIds, IdError> {
    spec_id_base(base)?;
    spec_id_base(base.checked_add(4).ok_or(IdError::PipelineTooLarge(base))?)?;
    let provision = u32::try_from(base).map_err(|_| IdError::PipelineTooLarge(base))?;
    Ok(PipelineIds {
        provision,
        batch: provision + 1,
        sink: provision + 2,
        parse: provision + 3,
        cdc: provision + 4,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use stair_catalog::{NamespaceDoc, Parallelism, Pipeline, ProvisionPhase};

    use super::*;

    fn org_with(pipelines: &[(u32, PipelineKind)]) -> DesiredState {
        let mut doc = NamespaceDoc::default();
        for &(id, kind) in pipelines {
            let pipeline = Pipeline {
                pipeline_id: PipelineId::new(id),
                org_id: OrgId::new("acme"),
                kind,
                phase: ProvisionPhase::Ready,
                parallelism: Parallelism::Singleton,
            };
            doc.pipelines.insert(pipeline.pipeline_id, pipeline);
        }
        DesiredState::from_iter([(Namespace::Org(OrgId::new("acme")), Arc::new(doc))])
    }

    #[test]
    fn p1311_only_materialize_pipelines_is_no_run_yet() {
        let cut = org_with(&[(9, PipelineKind::Materialize)]);
        assert_eq!(resolve("acme", &cut), Ok(None));

        let run = org_with(&[(1, PipelineKind::Provision), (9, PipelineKind::Materialize)]);
        assert_eq!(resolve("acme", &run), bind_run(1).map(Some));

        let broken = org_with(&[(2, PipelineKind::Batch), (9, PipelineKind::Materialize)]);
        assert!(matches!(
            resolve("acme", &broken),
            Err(IdError::OutsideRun { id: 2, .. })
        ));
    }
}
