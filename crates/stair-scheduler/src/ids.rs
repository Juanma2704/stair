// SPDX-License-Identifier: Apache-2.0
//! Newtypes owned by `stair-scheduler`.
//!
//! Reimplemented here so this crate never names `stair-catalog` or
//! `stair-control` (P-1 / `impl/designs/RUST_LAYOUT.md`). [`TaskId`] packing
//! matches `crates/stair-control/src/ids.rs:100-140` byte-for-byte; the
//! cross-crate equality test lives in `bins/stair-controller`.

use std::fmt;
use std::num::NonZeroU32;

/// Durable spec identity. Catalog-assigned; the rendezvous salt (L4, H-6).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SpecId(u32);

impl SpecId {
    /// Wrap a raw id.
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    /// Inner value.
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for SpecId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Controller-assigned worker identity, stable within one incarnation (L3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkerId(u32);

impl WorkerId {
    /// Wrap a raw id.
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    /// Inner value.
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for WorkerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Pipeline scope. `ScopeId` == `PipelineId` (L7).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScopeId(u32);

impl ScopeId {
    /// Wrap a raw id.
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    /// Inner value.
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for ScopeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Kafka partition number. Non-negative; Kafka does not assign negative ids.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionId(u32);

impl PartitionId {
    /// Wrap a raw id.
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    /// Inner value.
    pub const fn get(self) -> u32 {
        self.0
    }
}

impl fmt::Display for PartitionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Kafka topic name. One topic per spec in v1 (L10).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicName(String);

impl TopicName {
    /// Wrap a topic name.
    pub fn new(name: impl Into<String>) -> Self {
        Self(name.into())
    }

    /// Borrowed name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TopicName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl AsRef<str> for TopicName {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

/// Ledger key: `(topic, partition)` (A-5).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicPartition {
    /// Topic the partition belongs to.
    pub topic: TopicName,
    /// Partition number on that topic.
    pub partition: PartitionId,
}

impl TopicPartition {
    /// Build a ledger key.
    pub fn new(topic: TopicName, partition: PartitionId) -> Self {
        Self { topic, partition }
    }
}

/// A task's identity, derived as `{ spec_id, instance_idx }` and packed into
/// the wire's opaque `uint64 task_id` (L5):
///
/// ```text
/// bits 63..32: spec_id (u32)
/// bits 31..0:  instance_idx (u32)
/// ```
///
/// A collision is silent task loss in the worker's `HashMap<TaskId, TaskHandle>`,
/// not a visible error (A-7). The packing is total over `u32 × u32`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId(u64);

impl TaskId {
    /// Pack `spec_id` into the high 32 bits and `instance_idx` into the low 32.
    pub const fn new(spec_id: SpecId, instance_idx: u32) -> Self {
        Self(((spec_id.get() as u64) << 32) | instance_idx as u64)
    }

    /// Wrap an already-packed wire value.
    pub const fn from_packed(task_id: u64) -> Self {
        Self(task_id)
    }

    /// High 32 bits.
    pub const fn spec_id(self) -> SpecId {
        SpecId::new((self.0 >> 32) as u32)
    }

    /// Low 32 bits.
    pub const fn instance_idx(self) -> u32 {
        self.0 as u32
    }

    /// Packed wire value.
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.spec_id().get(), self.instance_idx())
    }
}

/// Per-worker placement weight. A real newtype, not a `NonZeroU32` alias (A-9).
///
/// This is a *weight* for Hamilton/rendezvous, not a hard cap on how many
/// instances the worker may host.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkerSlots(NonZeroU32);

impl WorkerSlots {
    /// `None` when `n == 0`.
    pub const fn new(n: u32) -> Option<Self> {
        match NonZeroU32::new(n) {
            Some(n) => Some(Self(n)),
            None => None,
        }
    }

    /// Inner non-zero slot count.
    pub const fn get(self) -> u32 {
        self.0.get()
    }

    /// Inner `NonZeroU32`.
    pub const fn nonzero(self) -> NonZeroU32 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_id_round_trips_through_packing() {
        let spec = SpecId::new(0xDEAD_BEEF);
        let id = TaskId::new(spec, 0x1234_5678);

        assert_eq!(id.spec_id(), spec);
        assert_eq!(id.instance_idx(), 0x1234_5678);
        assert_eq!(TaskId::from_packed(id.get()), id);
    }

    #[test]
    fn worker_slots_rejects_zero() {
        assert!(WorkerSlots::new(0).is_none());
        assert_eq!(WorkerSlots::new(4).map(WorkerSlots::get), Some(4));
    }
}
