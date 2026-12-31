// SPDX-License-Identifier: Apache-2.0
//! `render` / `inputs_digest` / `explain_parallelism`.
//!
//! Pure: two arguments in, owned [`Plan`] out. No prior, clock, or I/O (L2).

use std::collections::BTreeMap;

use crate::assign::assign_instances_to_workers;
use crate::hash::CanonicalHasher;
use crate::ids::{PartitionId, SpecId, TaskId, TopicName, TopicPartition, WorkerId};
use crate::input::{Inventory, ParallelismPolicy, RenderInput, SourceShape, SpecShape};
use crate::plan::{
    ParallelismExplanation, Placement, Plan, RejectReason, ResolvedSpec, Warning, resolve_spec,
};

/// Hash of the canonicalised inputs. Equal digest ⇒ identical [`render`]
/// output, so the controller can skip the pass (A-8 / L8).
///
/// Encoding is explicit little-endian bytes (H-1), not `std::hash::Hash`.
#[must_use]
pub fn inputs_digest(input: &RenderInput<'_>, inv: &Inventory) -> u64 {
    let mut h = CanonicalHasher::new();

    let mut specs: Vec<&SpecShape> = input.specs.iter().collect();
    specs.sort_by_key(|s| s.spec_id);

    h.u32(u32::try_from(specs.len()).unwrap_or(u32::MAX));
    for spec in specs {
        digest_spec(&mut h, spec);
    }

    h.u32(u32::try_from(inv.len()).unwrap_or(u32::MAX));
    for (worker, slots) in inv {
        h.u32(worker.get());
        h.u32(slots.get());
    }

    h.finish()
}

fn digest_spec(h: &mut CanonicalHasher, spec: &SpecShape) {
    h.u32(spec.spec_id.get());
    h.u32(spec.scope_id.get());
    match spec.parallelism_policy {
        ParallelismPolicy::Singleton => h.u8(0),
        ParallelismPolicy::Partitioned(n) => {
            h.u8(1);
            h.u32(n.get());
        }
    }
    match spec.max_parallelism {
        None => h.u8(0),
        Some(n) => {
            h.u8(1);
            h.u32(n.get());
        }
    }
    match &spec.source {
        None => h.u8(0),
        Some(SourceShape { topic, partitions }) => {
            h.u8(1);
            h.bytes(topic.as_str().as_bytes());
            match partitions {
                None => h.u8(0),
                Some(ps) => {
                    h.u8(1);
                    let mut ordered = ps.clone();
                    ordered.sort_unstable();
                    ordered.dedup();
                    h.u32(u32::try_from(ordered.len()).unwrap_or(u32::MAX));
                    for p in ordered {
                        h.u32(p.get());
                    }
                }
            }
        }
    }
}

/// Place every spec in `input` onto `inv`. Infallible and total (A-1): a
/// rejected spec contributes zero instances and a [`RejectReason`] entry.
#[must_use]
pub fn render(input: &RenderInput<'_>, inv: &Inventory) -> Plan {
    let digest = inputs_digest(input, inv);
    let mut instances: BTreeMap<TaskId, Placement> = BTreeMap::new();
    let mut warnings: Vec<Warning> = Vec::new();
    let mut rejected: BTreeMap<SpecId, RejectReason> = BTreeMap::new();

    let mut specs: Vec<&SpecShape> = input.specs.iter().collect();
    specs.sort_by_key(|s| s.spec_id);

    let no_workers = inv.is_empty();
    let mut wanted_placement = false;

    for spec in specs {
        match resolve_spec(spec) {
            ResolvedSpec::Rejected(reason) => {
                rejected.insert(spec.spec_id, reason);
            }
            ResolvedSpec::Place {
                requested,
                effective,
                partition_count,
                clamp,
            } => {
                wanted_placement = true;
                if let Some(reason) = clamp {
                    warnings.push(Warning::ParallelismClamped {
                        spec_id: spec.spec_id,
                        requested,
                        effective,
                        reason,
                    });
                }
                if let Some(p) = partition_count
                    && p > effective
                {
                    warnings.push(Warning::MorePartitionsThanInstances {
                        spec_id: spec.spec_id,
                        partitions: p,
                        instances: effective,
                    });
                }

                if no_workers || effective == 0 {
                    continue;
                }

                place_spec(spec, inv, effective, &mut instances);
            }
        }
    }

    if no_workers && wanted_placement {
        warnings.insert(0, Warning::NoWorkers);
    }

    Plan::from_parts(instances, warnings, rejected, digest)
}

fn place_spec(
    spec: &SpecShape,
    inv: &Inventory,
    n: u32,
    instances: &mut BTreeMap<TaskId, Placement>,
) {
    let indices: Vec<u32> = (0..n).collect();
    // Stage 1: instances → workers (Hamilton + weighted rendezvous).
    let by_worker = assign_instances_to_workers(inv, &indices, spec.spec_id);

    let mut worker_of: BTreeMap<u32, WorkerId> = BTreeMap::new();
    for (worker, idxs) in &by_worker {
        for &idx in idxs {
            worker_of.insert(idx, *worker);
        }
    }

    let mut partitions_of: BTreeMap<u32, Vec<TopicPartition>> = BTreeMap::new();
    if let Some(source) = spec.source.as_ref() {
        // Stage 2: partition → instance by modulo, ascending partition_id (L1).
        // Not rendezvous — see PHASE1_P1.4_SCHEDULER.md §11.1.
        let mut parts: Vec<PartitionId> = source.partitions.clone().unwrap_or_default();
        parts.sort_unstable();
        parts.dedup();
        let topic: TopicName = source.topic.clone();
        for partition in parts {
            let instance_idx = partition.get() % n;
            partitions_of
                .entry(instance_idx)
                .or_default()
                .push(TopicPartition::new(topic.clone(), partition));
        }
    }

    for idx in 0..n {
        let Some(&worker_id) = worker_of.get(&idx) else {
            continue;
        };
        let mut partitions = partitions_of.remove(&idx).unwrap_or_default();
        partitions.sort();
        instances.insert(
            TaskId::new(spec.spec_id, idx),
            Placement {
                worker_id,
                scope_id: spec.scope_id,
                partitions,
            },
        );
    }
}

/// Explain one spec's parallelism decision without placing the cluster.
///
/// Signature (A-6): partition count is read from [`SpecShape::source`]; the
/// original `(spec, pipeline, inv)` form could not compute the clamp because
/// the binding was not an argument. `inv` is consulted only for the
/// empty-cluster flag — v1 does not clamp to slot count (`Adaptive`/`Ratio`
/// are deferred).
#[must_use]
pub fn explain_parallelism(spec: &SpecShape, inv: &Inventory) -> ParallelismExplanation {
    let no_workers = inv.is_empty();
    match resolve_spec(spec) {
        ResolvedSpec::Rejected(reason) => ParallelismExplanation {
            spec_id: spec.spec_id,
            requested: crate::plan::requested_parallelism(spec.parallelism_policy),
            effective: 0,
            partition_count: None,
            clamp: None,
            reject: Some(reason),
            no_workers,
        },
        ResolvedSpec::Place {
            requested,
            effective,
            partition_count,
            clamp,
        } => ParallelismExplanation {
            spec_id: spec.spec_id,
            requested,
            effective: if no_workers { 0 } else { effective },
            partition_count,
            clamp,
            reject: None,
            no_workers,
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::{ScopeId, WorkerSlots};
    use std::num::NonZeroU32;

    fn slots(n: u32) -> WorkerSlots {
        WorkerSlots::new(n).expect("slots > 0")
    }

    #[test]
    fn digest_is_order_invariant() {
        let a = spec(1, 10, 4);
        let b = spec(2, 10, 4);
        let inv: Inventory = [(WorkerId::new(1), slots(2))].into_iter().collect();

        let d1 = inputs_digest(
            &RenderInput {
                specs: &[a.clone(), b.clone()],
            },
            &inv,
        );
        let d2 = inputs_digest(&RenderInput { specs: &[b, a] }, &inv);
        assert_eq!(d1, d2);
    }

    fn spec(id: u32, scope: u32, n: u32) -> SpecShape {
        SpecShape {
            spec_id: SpecId::new(id),
            scope_id: ScopeId::new(scope),
            parallelism_policy: ParallelismPolicy::Partitioned(NonZeroU32::new(n).expect("n > 0")),
            max_parallelism: None,
            source: None,
        }
    }
}
