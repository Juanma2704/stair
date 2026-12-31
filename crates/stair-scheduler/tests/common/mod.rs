// SPDX-License-Identifier: Apache-2.0
//! Shared fixtures for scheduler integration tests.

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use stair_scheduler::*;

pub fn slots(n: u32) -> WorkerSlots {
    WorkerSlots::new(n).expect("slots > 0")
}

pub fn inventory(pairs: &[(u32, u32)]) -> Inventory {
    pairs
        .iter()
        .map(|&(id, n)| (WorkerId::new(id), slots(n)))
        .collect()
}

pub fn topic(name: &str) -> TopicName {
    TopicName::new(name)
}

pub fn parts(n: u32) -> Vec<PartitionId> {
    (0..n).map(PartitionId::new).collect()
}

pub fn tp(name: &str, p: u32) -> TopicPartition {
    TopicPartition::new(topic(name), PartitionId::new(p))
}

pub fn partitioned(spec: u32, scope: u32, n: u32, topic_name: &str, p: u32) -> SpecShape {
    SpecShape {
        spec_id: SpecId::new(spec),
        scope_id: ScopeId::new(scope),
        parallelism_policy: ParallelismPolicy::Partitioned(NonZeroU32::new(n).expect("n > 0")),
        max_parallelism: None,
        source: Some(SourceShape::bound(topic(topic_name), parts(p))),
    }
}

pub fn partitioned_max(
    spec: u32,
    scope: u32,
    n: u32,
    topic_name: &str,
    p: u32,
    max: u32,
) -> SpecShape {
    let mut s = partitioned(spec, scope, n, topic_name, p);
    s.max_parallelism = Some(NonZeroU32::new(max).expect("max > 0"));
    s
}

pub fn singleton(spec: u32, scope: u32, topic_name: &str, p: u32) -> SpecShape {
    SpecShape {
        spec_id: SpecId::new(spec),
        scope_id: ScopeId::new(scope),
        parallelism_policy: ParallelismPolicy::Singleton,
        max_parallelism: None,
        source: Some(SourceShape::bound(topic(topic_name), parts(p))),
    }
}

pub fn provision(spec: u32, scope: u32, n: u32) -> SpecShape {
    SpecShape {
        spec_id: SpecId::new(spec),
        scope_id: ScopeId::new(scope),
        parallelism_policy: ParallelismPolicy::Partitioned(NonZeroU32::new(n).expect("n > 0")),
        max_parallelism: None,
        source: None,
    }
}

pub fn awaiting(spec: u32, scope: u32, topic_name: &str) -> SpecShape {
    SpecShape {
        spec_id: SpecId::new(spec),
        scope_id: ScopeId::new(scope),
        parallelism_policy: ParallelismPolicy::Partitioned(NonZeroU32::new(2).expect("n")),
        max_parallelism: None,
        source: Some(SourceShape::awaiting(topic(topic_name))),
    }
}

pub fn bound_empty(spec: u32, scope: u32, topic_name: &str) -> SpecShape {
    SpecShape {
        spec_id: SpecId::new(spec),
        scope_id: ScopeId::new(scope),
        parallelism_policy: ParallelismPolicy::Partitioned(NonZeroU32::new(2).expect("n")),
        max_parallelism: None,
        source: Some(SourceShape::bound(topic(topic_name), Vec::new())),
    }
}

pub fn golden_input() -> (Vec<SpecShape>, Inventory) {
    let specs = vec![
        partitioned(10, 1, 4, "orders", 4),
        singleton(11, 1, "events", 3),
        provision(12, 2, 2),
    ];
    let inv = inventory(&[(1, 2), (2, 3), (3, 1)]);
    (specs, inv)
}

pub fn format_plan(plan: &Plan) -> String {
    use std::fmt::Write as _;
    let mut s = String::new();
    writeln!(s, "digest={:016x}", plan.inputs_digest()).expect("write");

    writeln!(s, "rejected:").expect("write");
    if plan.rejected().is_empty() {
        writeln!(s, "  (none)").expect("write");
    }
    for (id, reason) in plan.rejected() {
        writeln!(s, "  spec={} {:?}", id.get(), reason).expect("write");
    }

    writeln!(s, "warnings:").expect("write");
    if plan.warnings().is_empty() {
        writeln!(s, "  (none)").expect("write");
    }
    for w in plan.warnings() {
        writeln!(s, "  {w:?}").expect("write");
    }

    writeln!(s, "instances:").expect("write");
    for (task, place) in plan.instances() {
        let parts: Vec<String> = place
            .partitions
            .iter()
            .map(|tp| format!("{}:{}", tp.topic.as_str(), tp.partition.get()))
            .collect();
        writeln!(
            s,
            "  task={} spec={} idx={} worker={} scope={} partitions=[{}]",
            task.get(),
            task.spec_id().get(),
            task.instance_idx(),
            place.worker_id.get(),
            place.scope_id.get(),
            parts.join(","),
        )
        .expect("write");
    }
    s
}

/// Tiny xorshift64 with a pinned seed. Not the `rand` crate.
pub struct XorShift64(u64);

impl XorShift64 {
    pub fn new(seed: u64) -> Self {
        Self(seed | 1)
    }

    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    pub fn gen_usize(&mut self, n: usize) -> usize {
        if n == 0 {
            return 0;
        }
        (self.next_u64() as usize) % n
    }

    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            let j = self.gen_usize(i + 1);
            items.swap(i, j);
        }
    }
}

pub fn owner_map(plan: &Plan) -> BTreeMap<TopicPartition, (TaskId, WorkerId)> {
    plan.owners().clone()
}
