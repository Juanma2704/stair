// SPDX-License-Identifier: Apache-2.0
//! Property tests from P1.4 §6 / §14. Not stubs.

mod common;

use std::collections::{BTreeMap, BTreeSet};

use common::*;
use proptest::prelude::*;
use stair_scheduler::*;

#[test]
fn item_order_invariance_shuffled_specs_and_partitions() {
    let mut specs = vec![
        partitioned(10, 1, 6, "orders", 6),
        partitioned(20, 2, 3, "sinks", 8),
        provision(30, 3, 4),
    ];
    if let Some(src) = specs[1].source.as_mut()
        && let Some(ps) = src.partitions.as_mut()
    {
        ps.reverse();
    }
    let inv = inventory(&[(1, 2), (2, 1), (3, 4)]);
    let baseline = render(&RenderInput { specs: &specs }, &inv);

    let mut rng = XorShift64::new(0x00C0_5005_5EED);
    for _ in 0..32 {
        let mut perm = specs.clone();
        rng.shuffle(&mut perm);
        for spec in &mut perm {
            if let Some(src) = spec.source.as_mut()
                && let Some(ps) = src.partitions.as_mut()
            {
                rng.shuffle(ps);
            }
        }
        let plan = render(&RenderInput { specs: &perm }, &inv);
        assert_eq!(
            plan, baseline,
            "shuffled input must canonicalise to the same plan"
        );
    }
}

#[test]
fn fixpoint_render_apply_render_is_noop() {
    let specs = vec![
        partitioned(1, 1, 8, "t", 8),
        singleton(2, 1, "u", 5),
        provision(3, 2, 3),
    ];
    let inv = inventory(&[(7, 2), (8, 2), (9, 1)]);
    let input = RenderInput { specs: &specs };
    let p = render(&input, &inv);
    let q = render(&input, &inv);
    let d = diff(&p.clone().into_applied(), &q);
    assert!(
        d.is_noop(),
        "under L2, two renders of the same inputs must diff as a no-op"
    );
}

#[test]
fn bootstrap_absent_and_empty_are_distinct_states_same_outcome() {
    let inv = inventory(&[(1, 2)]);
    let absent = awaiting(1, 1, "new-topic");
    let empty = bound_empty(1, 1, "new-topic");
    assert_ne!(
        absent.source, empty.source,
        "absent vs present-empty must be distinct input states (K-3)"
    );

    let p_absent = render(
        &RenderInput {
            specs: std::slice::from_ref(&absent),
        },
        &inv,
    );
    let p_empty = render(
        &RenderInput {
            specs: std::slice::from_ref(&empty),
        },
        &inv,
    );

    assert!(p_absent.instances().is_empty());
    assert!(p_empty.instances().is_empty());
    assert_eq!(
        p_absent.rejected().get(&SpecId::new(1)),
        Some(&RejectReason::AwaitingBinding)
    );
    assert_eq!(
        p_empty.rejected().get(&SpecId::new(1)),
        Some(&RejectReason::AwaitingBinding)
    );

    let provisioned = provision(2, 2, 1);
    let p_prov = render(
        &RenderInput {
            specs: std::slice::from_ref(&provisioned),
        },
        &inv,
    );
    assert_eq!(
        p_prov.instances().len(),
        1,
        "no-source spec is not gated on discovery"
    );
    assert!(p_prov.rejected().is_empty());
}

#[test]
fn clamp_on_shrink_partitioned_gt_p_warns_does_not_panic() {
    let spec = partitioned(5, 1, 8, "orders", 3);
    let inv = inventory(&[(1, 4), (2, 4)]);
    let plan = render(
        &RenderInput {
            specs: std::slice::from_ref(&spec),
        },
        &inv,
    );
    assert_eq!(plan.instances().len(), 3, "clamp n to P=3");
    assert!(
        plan.warnings().iter().any(|w| matches!(
            w,
            Warning::ParallelismClamped {
                spec_id,
                requested: 8,
                effective: 3,
                reason: ClampReason::PartitionCount,
            } if *spec_id == SpecId::new(5)
        )),
        "warnings: {:?}",
        plan.warnings()
    );
}

#[test]
fn clamp_max_parallelism() {
    let spec = partitioned_max(5, 1, 16, "orders", 20, 4);
    let inv = inventory(&[(1, 8)]);
    let plan = render(
        &RenderInput {
            specs: std::slice::from_ref(&spec),
        },
        &inv,
    );
    assert_eq!(plan.instances().len(), 4);
    assert!(plan.warnings().iter().any(|w| matches!(
        w,
        Warning::ParallelismClamped {
            requested: 16,
            effective: 4,
            reason: ClampReason::MaxParallelism,
            ..
        }
    )));
}

#[test]
fn churn_under_partition_growth_identity_when_n_tracks_p() {
    let inv = inventory(&[(1, 2), (2, 2), (3, 2)]);
    let small = partitioned(1, 1, 12, "orders", 12);
    let large = partitioned(1, 1, 16, "orders", 16);
    let p12 = render(
        &RenderInput {
            specs: std::slice::from_ref(&small),
        },
        &inv,
    );
    let p16 = render(
        &RenderInput {
            specs: std::slice::from_ref(&large),
        },
        &inv,
    );

    for p in 0..12u32 {
        let tp = tp("orders", p);
        let a = p12.owner_of(&tp).expect("old partition placed");
        let b = p16.owner_of(&tp).expect("old partition still placed");
        assert_eq!(
            a.0.instance_idx(),
            b.0.instance_idx(),
            "partition {p} must keep instance_idx = p (L1 identity); stage-2 rendezvous would have moved it"
        );
        assert_eq!(a.0, TaskId::new(SpecId::new(1), p));
    }

    let mut instance_moves = 0u32;
    for p in 0..12u32 {
        let tp = tp("orders", p);
        let a = p12.owner_of(&tp).unwrap();
        let b = p16.owner_of(&tp).unwrap();
        if a.1 != b.1 {
            instance_moves += 1;
        }
    }
    // Stage 2 contributes 0. Any worker movement is stage 1 (M grew). Bound it.
    assert!(
        instance_moves <= 12,
        "worker movement on growth={instance_moves}"
    );
}

#[test]
fn worker_id_churn_is_bounded() {
    let specs = vec![partitioned(1, 1, 40, "t", 40)];
    let inv_a = inventory(&[(1, 1), (2, 1), (3, 1), (4, 1), (5, 1)]);
    let inv_b = inventory(&[(99, 1), (2, 1), (3, 1), (4, 1), (5, 1)]);
    let a = render(&RenderInput { specs: &specs }, &inv_a);
    let b = render(&RenderInput { specs: &specs }, &inv_b);

    let mut moved = 0usize;
    let total = a.instances().len();
    for (task, place) in a.instances() {
        let other = b.instances().get(task).expect("same TaskId set");
        if place.worker_id != other.worker_id {
            moved += 1;
        }
    }
    // Replacing 1 of 5 ids: rendezvous moves ≈ 2/N of items. Leave CI headroom.
    let n = 5usize;
    let bound = (2 * total).div_ceil(n) + total / n + 2;
    eprintln!("worker-id churn moved {moved}/{total} instances (bound {bound})");
    assert!(
        moved <= bound,
        "worker-id churn moved {moved}/{total} instances; bound {bound} (H-3 / L3)"
    );
}

#[test]
fn membership_churn_stability_fixed_seed() {
    // RW-style stability > 50% with a pinned RNG (not a live `rand` crate).
    const SEED: u64 = 0x4D1B_0000_0000_0042;
    let mut rng = XorShift64::new(SEED);
    let specs = vec![partitioned(1, 1, 30, "t", 30)];
    let base_ids: Vec<u32> = (1..=10).collect();
    let inv: Inventory = base_ids
        .iter()
        .map(|&id| (WorkerId::new(id), slots(1)))
        .collect();
    let original = render(&RenderInput { specs: &specs }, &inv);

    for _ in 0..20 {
        let drop_at = rng.gen_usize(base_ids.len());
        let dropped = base_ids[drop_at];
        let reduced: Inventory = base_ids
            .iter()
            .filter(|&&id| id != dropped)
            .map(|&id| (WorkerId::new(id), slots(1)))
            .collect();
        let next = render(&RenderInput { specs: &specs }, &reduced);
        let mut stable = 0usize;
        let mut comparable = 0usize;
        for (task, place) in original.instances() {
            if let Some(other) = next.instances().get(task) {
                comparable += 1;
                if other.worker_id == place.worker_id {
                    stable += 1;
                }
            }
        }
        let pct = (stable as f64) / (comparable as f64) * 100.0;
        assert!(
            pct > 50.0,
            "stability {pct:.1}% after dropping worker {dropped} (seed {SEED:#x})"
        );
    }
}

#[test]
fn handoff_soundness_and_transitional_double_ownership() {
    let specs_a = vec![partitioned(1, 1, 8, "orders", 8)];
    let specs_b = vec![partitioned(1, 1, 4, "orders", 8)];
    let inv_a = inventory(&[(1, 2), (2, 2), (3, 1)]);
    let inv_b = inventory(&[(1, 2), (2, 2), (4, 3)]);

    let p = render(&RenderInput { specs: &specs_a }, &inv_a);
    let q = render(&RenderInput { specs: &specs_b }, &inv_b);
    let d = diff(&p.clone().into_applied(), &q);

    let mut seen: BTreeSet<TopicPartition> = BTreeSet::new();
    for h in d.handoffs() {
        assert!(
            seen.insert(h.tp.clone()),
            "partition appears twice in handoffs"
        );
        let prev = p.owner_of(&h.tp).expect("handoff from must exist in prev");
        let next = q.owner_of(&h.tp).expect("handoff to must exist in next");
        assert_eq!(h.from, prev);
        assert_eq!(h.to, next);
        assert_ne!(h.from.1, h.to.1, "handoff is cross-worker");
        assert_ne!(h.from, h.to, "handoffs ⊆ moves");
    }

    for (tp, &prev_owner) in p.owners() {
        let Some(next_owner) = q.owner_of(tp) else {
            continue;
        };
        if prev_owner.1 != next_owner.1 {
            let count = d.handoffs().iter().filter(|h| &h.tp == tp).count();
            assert_eq!(
                count, 1,
                "every cross-worker move appears in exactly one handoff: {tp:?}"
            );
        } else {
            assert!(
                d.handoffs().iter().all(|h| &h.tp != tp),
                "same-worker owner change must not be a handoff"
            );
        }
    }

    // Transitional (K-5 / L6): WorkerId owners differ only on handoff partitions.
    let handoff_tps: BTreeSet<_> = d.handoffs().iter().map(|h| h.tp.clone()).collect();
    let all_tps: BTreeSet<_> = p
        .owners()
        .keys()
        .chain(q.owners().keys())
        .cloned()
        .collect();
    for tp in &all_tps {
        let w_prev = p.owner_of(tp).map(|(_, w)| w);
        let w_next = q.owner_of(tp).map(|(_, w)| w);
        match (w_prev, w_next) {
            (Some(a), Some(b)) if a != b => {
                assert!(
                    handoff_tps.contains(tp),
                    "worker owners differ on {tp:?} but it is not in handoffs"
                );
            }
            (Some(a), Some(b)) if a == b => {
                assert!(!handoff_tps.contains(tp));
            }
            _ => {
                assert!(
                    !handoff_tps.contains(tp),
                    "appear/disappear is not a handoff"
                );
            }
        }
    }
}

#[test]
fn disappeared_partitions_on_topic_shrink() {
    let inv = inventory(&[(1, 4)]);
    let wide = partitioned(1, 1, 4, "orders", 4);
    let narrow = partitioned(1, 1, 2, "orders", 2);
    let p = render(
        &RenderInput {
            specs: std::slice::from_ref(&wide),
        },
        &inv,
    );
    let q = render(
        &RenderInput {
            specs: std::slice::from_ref(&narrow),
        },
        &inv,
    );
    let d = diff(&p.into_applied(), &q);
    let gone: BTreeSet<_> = d.disappeared().iter().cloned().collect();
    assert!(gone.contains(&tp("orders", 2)));
    assert!(gone.contains(&tp("orders", 3)));
    assert_eq!(gone.len(), 2);
    assert_eq!(
        d.warnings(),
        vec![Warning::PartitionsDisappeared {
            topic: topic("orders"),
            partitions: vec![PartitionId::new(2), PartitionId::new(3)],
        }]
    );
}

#[test]
fn no_workers_is_plan_level_not_per_spec() {
    let specs = vec![provision(1, 1, 1), provision(2, 1, 1), provision(3, 1, 1)];
    let plan = render(&RenderInput { specs: &specs }, &BTreeMap::new());
    let n_no_workers = plan
        .warnings()
        .iter()
        .filter(|w| matches!(w, Warning::NoWorkers))
        .count();
    assert_eq!(n_no_workers, 1, "P-4: one plan-level warning, not O(specs)");
    assert!(plan.instances().is_empty());
    assert!(plan.rejected().is_empty());
}

#[test]
fn singleton_takes_all_partitions() {
    let spec = singleton(1, 1, "all", 12);
    let inv = inventory(&[(1, 1), (2, 1)]);
    let plan = render(
        &RenderInput {
            specs: std::slice::from_ref(&spec),
        },
        &inv,
    );
    assert_eq!(plan.instances().len(), 1);
    let place = plan.instances().values().next().expect("one instance");
    assert_eq!(place.partitions.len(), 12);
}

#[test]
fn owner_of_answers_topic_partition() {
    let spec = partitioned(9, 4, 4, "orders", 4);
    let inv = inventory(&[(1, 1)]);
    let plan = render(
        &RenderInput {
            specs: std::slice::from_ref(&spec),
        },
        &inv,
    );
    for p in 0..4u32 {
        let owner = plan.owner_of(&tp("orders", p)).expect("placed");
        assert_eq!(owner.0.instance_idx(), p);
        assert_eq!(owner.0.spec_id(), SpecId::new(9));
    }
    assert!(plan.owner_of(&tp("orders", 99)).is_none());
    assert!(plan.owner_of(&tp("other", 0)).is_none());
}

#[test]
fn every_partition_appears_exactly_once() {
    let spec = partitioned(1, 1, 5, "t", 17);
    let inv = inventory(&[(1, 2), (2, 2)]);
    let plan = render(
        &RenderInput {
            specs: std::slice::from_ref(&spec),
        },
        &inv,
    );
    let mut seen = BTreeSet::new();
    for place in plan.instances().values() {
        for tp in &place.partitions {
            assert!(seen.insert(tp.clone()), "duplicate placement of {tp:?}");
        }
    }
    assert_eq!(seen.len(), 17);
}

#[test]
fn explain_parallelism_uses_source_binding() {
    let spec = partitioned(1, 1, 16, "t", 3);
    let inv = inventory(&[(1, 8)]);
    let expl = explain_parallelism(&spec, &inv);
    assert_eq!(expl.requested, 16);
    assert_eq!(expl.effective, 3);
    assert_eq!(expl.partition_count, Some(3));
    assert_eq!(expl.clamp, Some(ClampReason::PartitionCount));
    assert!(expl.reject.is_none());
}

#[test]
fn explain_awaiting_binding() {
    let spec = awaiting(1, 1, "t");
    let expl = explain_parallelism(&spec, &inventory(&[(1, 1)]));
    assert_eq!(expl.effective, 0);
    assert_eq!(expl.reject, Some(RejectReason::AwaitingBinding));
}

#[test]
fn rejected_spec_does_not_fail_the_pass() {
    let specs = vec![awaiting(1, 1, "missing"), provision(2, 2, 2)];
    let inv = inventory(&[(1, 2)]);
    let plan = render(&RenderInput { specs: &specs }, &inv);
    assert_eq!(plan.rejected().len(), 1);
    assert_eq!(
        plan.instances()
            .keys()
            .filter(|t| t.spec_id() == SpecId::new(2))
            .count(),
        2
    );
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 64,
        ..ProptestConfig::default()
    })]

    #[test]
    fn task_id_packing_is_total_and_injective(spec in any::<u32>(), idx in any::<u32>()) {
        let id = TaskId::new(SpecId::new(spec), idx);
        prop_assert_eq!(id.spec_id(), SpecId::new(spec));
        prop_assert_eq!(id.instance_idx(), idx);
        prop_assert_eq!(TaskId::from_packed(id.get()), id);
        prop_assert_eq!(id.get(), ((spec as u64) << 32) | u64::from(idx));
    }

    #[test]
    fn distinct_pairs_never_collide(
        a in any::<u32>(),
        b in any::<u32>(),
        c in any::<u32>(),
        d in any::<u32>(),
    ) {
        let left = TaskId::new(SpecId::new(a), b);
        let right = TaskId::new(SpecId::new(c), d);
        prop_assert_eq!(left == right, a == c && b == d);
    }
}
