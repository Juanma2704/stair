// SPDX-License-Identifier: Apache-2.0
//! Pure placement renderer for the Stair control plane.
//!
//! `render` turns desired state + live inventory into a placement plan.
//! The crate compiles in isolation: no `stair-catalog`, no `tokio`, no
//! clock, no I/O (P-1, L2). Stage 1 (instance → worker) is Hamilton
//! apportionment plus weighted rendezvous; stage 2 (partition → instance)
//! is `partition_id % n` (L1) — the two must not share an assigner.
//!
//! Binding decisions: `impl/phases/phase-1/PHASE1_P1.4_SCHEDULER.md` §11.

#![warn(missing_docs)]

mod assign;
mod diff;
mod hash;
mod ids;
mod input;
mod plan;
mod render;

pub use diff::diff;
pub use ids::{
    PartitionId, ScopeId, SpecId, TaskId, TopicName, TopicPartition, WorkerId, WorkerSlots,
};
pub use input::{Inventory, ParallelismPolicy, RenderInput, SourceShape, SpecShape};
pub use plan::{
    AppliedPlan, ClampReason, ParallelismExplanation, PartitionHandoff, Placement, Plan, PlanDiff,
    RejectReason, ScopeAssignment, Warning,
};
pub use render::{explain_parallelism, inputs_digest, render};
