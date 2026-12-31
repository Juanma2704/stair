// SPDX-License-Identifier: Apache-2.0
//! Newtypes over the plain `uint32`/`uint64`/`string` ids on the wire
//! (PHASE1_P1.1_WIRE_STAIR_CONTROL.md §5 "Exports"). The wire stays
//! primitive-typed; conversions to/from `pb` happen at the pb boundary in
//! later tickets, not here.

use std::fmt;

/// Controller-assigned worker identity. Never the host address
/// (`stair-grpc-control-plane.md` §5 — `WorkerKey(host)` breaks under pod IP
/// reuse).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WorkerId(u32);

impl WorkerId {
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    pub const fn get(self) -> u32 {
        self.0
    }
}

/// Controller incarnation, a UUIDv4 string. Fencing is by **equality**, not
/// order — there is deliberately no `Ord` impl (LOCKED option A; ordered
/// `term_seq` is HA, step 10).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TermId(String);

impl TermId {
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn into_string(self) -> String {
        self.0
    }
}

impl fmt::Display for TermId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Controller-minted, non-durable handle for a pipeline/job scope
/// (`PHASE1_P1.1_WIRE_STAIR_CONTROL.md` §3, locked wire decision 2). Do not
/// widen without a wire amendment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ScopeId(u32);

impl ScopeId {
    pub const fn new(id: u32) -> Self {
        Self(id)
    }

    pub const fn get(self) -> u32 {
        self.0
    }
}

/// Per-worker, per-scope assignment ordering. Carries no cross-worker
/// meaning and is not an epoch (`stair-grpc-control-plane.md` §7).
/// `Ord` backs the `<=` drop rule (rule 4).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AssignmentVersion(u64);

impl AssignmentVersion {
    pub const fn new(version: u64) -> Self {
        Self(version)
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

/// Cordon/placement group a worker registers under
/// (`cluster-membership.md` §5). A newtype, not a bare `String`, so it
/// cannot be confused with `TermId` or an org id at a call site.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ResourceGroup(String);

impl ResourceGroup {
    pub fn new(group: impl Into<String>) -> Self {
        Self(group.into())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for ResourceGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A task's identity, derived as `{ spec_id, instance_idx }` and packed into
/// the wire's opaque `uint64 task_id`
/// (`scheduler-renderer-anatomy.md` §5/§6). Bit layout mirrors `scope_id`'s
/// packed-`uint64` precedent (`stair-grpc-control-plane.md` §9.2 vs RW's
/// `database_id << 32 | job_id`):
///
/// ```text
/// bits 63..32: spec_id (u32)
/// bits 31..0:  instance_idx (u32)
/// ```
///
/// `spec_id` must fit in `u32` for packing to round-trip; this is a Stair
/// simplification versus the wire's `uint64 spec_id`, same as `scope_id` —
/// do not widen without amending this layout. `stair-scheduler` must not
/// depend on this crate (`impl/designs/RUST_LAYOUT.md`) and reimplements this same
/// packing directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId(u64);

impl TaskId {
    pub const fn new(spec_id: u32, instance_idx: u32) -> Self {
        Self(((spec_id as u64) << 32) | instance_idx as u64)
    }

    pub const fn from_packed(task_id: u64) -> Self {
        Self(task_id)
    }

    pub const fn spec_id(self) -> u32 {
        (self.0 >> 32) as u32
    }

    pub const fn instance_idx(self) -> u32 {
        self.0 as u32
    }

    pub const fn get(self) -> u64 {
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_id_round_trips_through_packing() {
        let id = TaskId::new(0xDEAD_BEEF, 0x1234_5678);

        assert_eq!(id.spec_id(), 0xDEAD_BEEF);
        assert_eq!(id.instance_idx(), 0x1234_5678);
        assert_eq!(TaskId::from_packed(id.get()), id);
    }

    #[test]
    fn assignment_version_orders_by_value() {
        assert!(AssignmentVersion::new(1) < AssignmentVersion::new(2));
    }

    #[test]
    fn term_id_equality_ignores_no_order() {
        let a = TermId::new("a-uuid");
        let b = TermId::new("a-uuid");
        assert_eq!(a, b);
    }
}
