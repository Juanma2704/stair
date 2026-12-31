// SPDX-License-Identifier: Apache-2.0
//! Stage 1 only: Hamilton apportionment then weighted rendezvous.
//!
//! Port of `inspiration/risingwave/src/meta/src/stream/stream_graph/assignment.rs:22-211`
//! with two Stair-required substitutions:
//! - canonical LE bytes instead of `T: Hash` (H-1)
//! - `libm::log` instead of `f64::ln` (H-7)
//!
//! Capacity scaling is omitted: `Weighted` with factor 1.0 is the identity on
//! Hamilton quotas (`max(base, ceil(base * 1.0)) == base`). Stair v1 has no
//! `Unbounded` path.
//!
//! **Do not call this for stage 2.** L1 maps partitions with
//! `instance_idx = partition_id % n`.

use std::collections::BTreeMap;

use crate::hash::{hash_quota_tie, hash_rendezvous};
use crate::ids::{SpecId, WorkerId};
use crate::input::Inventory;

/// Assign `instance_indices` to workers. Empty inventory or empty items → empty map.
///
/// Items are visited in slice order. The caller must pass ascending
/// `instance_idx` (H-2); [`crate::render`] does.
pub(crate) fn assign_instances_to_workers(
    workers: &Inventory,
    instance_indices: &[u32],
    salt: SpecId,
) -> BTreeMap<WorkerId, Vec<u32>> {
    if workers.is_empty() || instance_indices.is_empty() {
        return BTreeMap::new();
    }

    let total_weight: u128 = workers.values().map(|w| u128::from(w.get())).sum();
    debug_assert!(total_weight > 0, "WorkerSlots is NonZero; sum cannot be 0");

    struct QuotaInfo {
        worker: WorkerId,
        quota: usize,
        rem_part: u128,
    }

    let item_count = instance_indices.len() as u128;
    let mut infos: Vec<QuotaInfo> = workers
        .iter()
        .map(|(&worker, slots)| {
            let ideal_num = item_count.saturating_mul(u128::from(slots.get()));
            QuotaInfo {
                worker,
                quota: (ideal_num / total_weight) as usize,
                rem_part: ideal_num % total_weight,
            }
        })
        .collect();

    let used: usize = infos.iter().map(|info| info.quota).sum();
    let remainder = instance_indices.len().saturating_sub(used);

    // Descending remainder; ties broken by descending `hash(worker, salt)`,
    // matching `assignment.rs:141-149`.
    infos.sort_by(|a, b| {
        b.rem_part
            .cmp(&a.rem_part)
            .then_with(|| hash_quota_tie(b.worker, salt).cmp(&hash_quota_tie(a.worker, salt)))
    });
    for info in infos.iter_mut().take(remainder) {
        info.quota += 1;
    }

    let quotas: BTreeMap<WorkerId, usize> = infos
        .into_iter()
        .map(|info| (info.worker, info.quota))
        .collect();

    let mut assignment: BTreeMap<WorkerId, Vec<u32>> = BTreeMap::new();

    for &item in instance_indices {
        let mut best: Option<(WorkerId, f64)> = None;
        for (&worker, slots) in workers {
            let assigned = assignment.get(&worker).map_or(0, Vec::len);
            let quota = quotas.get(&worker).copied().unwrap_or(0);
            if assigned >= quota {
                continue;
            }

            // r in (0, 1]: `(h + 1) / (MAX + 2)` — `assignment.rs:184-188`.
            let raw_hash = hash_rendezvous(item, worker, salt);
            let r = (raw_hash as f64 + 1.0) / (u64::MAX as f64 + 2.0);
            // Weighted rendezvous: `key = -ln(r) / w`; smaller wins.
            let key = -libm::log(r) / f64::from(slots.get());

            match best {
                None => best = Some((worker, key)),
                Some((_, best_key)) if key < best_key => best = Some((worker, key)),
                _ => {}
            }
        }

        // Σquota == items.len(), so some container remains eligible.
        let (winner, _) = best.expect("quota invariant: some container remains eligible");
        let quota = quotas.get(&winner).copied().unwrap_or(0);
        assignment
            .entry(winner)
            .or_insert_with(|| Vec::with_capacity(quota))
            .push(item);
    }

    assignment
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::WorkerSlots;

    fn inv(pairs: &[(u32, u32)]) -> Inventory {
        pairs
            .iter()
            .map(|&(id, slots)| {
                (
                    WorkerId::new(id),
                    WorkerSlots::new(slots).expect("slots > 0"),
                )
            })
            .collect()
    }

    #[test]
    fn empty_inputs_yield_empty_map() {
        let salt = SpecId::new(1);
        assert!(assign_instances_to_workers(&BTreeMap::new(), &[0], salt).is_empty());
        assert!(assign_instances_to_workers(&inv(&[(1, 1)]), &[], salt).is_empty());
    }

    #[test]
    fn equal_weights_divisible_split_evenly() {
        let workers = inv(&[(1, 1), (2, 1), (3, 1)]);
        let items: Vec<u32> = (0..6).collect();
        let assigned = assign_instances_to_workers(&workers, &items, SpecId::new(7));
        let counts: Vec<usize> = assigned.values().map(Vec::len).collect();
        assert!(counts.iter().all(|&c| c == 2), "{counts:?}");
        let total: usize = counts.iter().sum();
        assert_eq!(total, 6);
    }

    #[test]
    fn weights_proportion_exact_when_divisible() {
        let workers = inv(&[(1, 3), (2, 1)]);
        let items: Vec<u32> = (0..8).collect();
        let assigned = assign_instances_to_workers(&workers, &items, SpecId::new(3));
        assert_eq!(assigned.get(&WorkerId::new(1)).map(Vec::len), Some(6));
        assert_eq!(assigned.get(&WorkerId::new(2)).map(Vec::len), Some(2));
    }

    #[test]
    fn every_item_assigned_exactly_once() {
        let workers = inv(&[(10, 2), (20, 5), (30, 1)]);
        let items: Vec<u32> = (0..17).collect();
        let assigned = assign_instances_to_workers(&workers, &items, SpecId::new(99));
        let mut seen = Vec::new();
        for idxs in assigned.values() {
            seen.extend(idxs.iter().copied());
        }
        seen.sort_unstable();
        assert_eq!(seen, items);
    }
}
