// SPDX-License-Identifier: Apache-2.0
//! Renderer inputs. The controller projects catalog rows into these types;
//! this crate cannot name a task kind (P-1).

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use crate::ids::{PartitionId, ScopeId, SpecId, TopicName, WorkerId, WorkerSlots};

/// How many instances a spec wants, before clamp.
///
/// `Adaptive` / `Ratio` are deferred (P1.4 DEFER list). v1 is Singleton or
/// a bounded `Partitioned(n)` plus a separate [`SpecShape::max_parallelism`] cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParallelismPolicy {
    /// Exactly one instance. Under L1, `n = 1` so every discovered partition
    /// lands on instance 0 (K-7, no special case).
    Singleton,
    /// Request `n` instances. Clamped at render to
    /// `min(n, P, max_parallelism)` when a source binding is present (L9).
    Partitioned(NonZeroU32),
}

/// Discovered source for one spec. `None` on [`SpecShape::source`] means the
/// spec does not consume Kafka (Provision): render normally, empty partitions.
///
/// Binding **absent** vs **present-and-empty** are distinct states (K-3 / L9).
/// Both reject with [`crate::RejectReason::AwaitingBinding`]; the bootstrap
/// test pins that they are representable separately.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceShape {
    /// Single source topic (L10). The ledger key's topic half (A-5).
    pub topic: TopicName,
    /// `None` = discovery has not written a binding yet (absent).
    /// `Some(v)` = binding present; empty `v` is treated as absent (L9).
    pub partitions: Option<Vec<PartitionId>>,
}

impl SourceShape {
    /// Binding not yet written.
    pub fn awaiting(topic: TopicName) -> Self {
        Self {
            topic,
            partitions: None,
        }
    }

    /// Binding written by discovery. Empty `partitions` is treated as absent.
    pub fn bound(topic: TopicName, partitions: Vec<PartitionId>) -> Self {
        Self {
            topic,
            partitions: Some(partitions),
        }
    }

    /// True when the spec must wait on discovery (absent or empty).
    pub fn is_awaiting(&self) -> bool {
        match &self.partitions {
            None => true,
            Some(p) => p.is_empty(),
        }
    }
}

/// One schedulable spec, already joined with pipeline policy (P-5).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SpecShape {
    /// Durable spec id — derived [`crate::TaskId`] high bits and rendezvous salt.
    pub spec_id: SpecId,
    /// Diff key / `AssignTasks` scope (L7).
    pub scope_id: ScopeId,
    /// Requested parallelism class.
    pub parallelism_policy: ParallelismPolicy,
    /// Additional cap (`Bounded`-style). `None` = no extra cap.
    pub max_parallelism: Option<NonZeroU32>,
    /// `None` = no Kafka consumption. `Some` = source declared.
    pub source: Option<SourceShape>,
}

/// Borrowed view of desired state for one render pass.
///
/// Named [`RenderInput`] rather than `DesiredState` so it is not confused with
/// the catalog's owned snapshot (A-9).
#[derive(Debug, Clone, Copy)]
pub struct RenderInput<'a> {
    /// Specs in this pass. Order does not matter: [`crate::render`]
    /// canonicalises by ascending `spec_id` (H-2).
    pub specs: &'a [SpecShape],
}

/// Live, already-filtered worker inventory: alive / activated / schedulable.
///
/// Cordon lives in the controller's filter, not here (§10.1).
pub type Inventory = BTreeMap<WorkerId, WorkerSlots>;
