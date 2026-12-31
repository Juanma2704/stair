// SPDX-License-Identifier: Apache-2.0
//! Handler → loop command mailbox (`PHASE1_P1.3_CONTROLLER.md` §8).
//!
//! One enum: the loop's work is identical for Background and Foreground; only
//! admission decides whether to wait on [`ReadyWaiters`](crate::admission::ReadyWaiters)
//! after the acked leg. `CreateType` stays in the handler. Drops are exempt from
//! `Blocked` and may buffer here until recovery reopens.

use stair_catalog::{ApplyError, Committed, Namespace, PipelineId, Revision};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot};

/// Reply from the loop's completion leg.
pub type CommandOutcome = Result<Committed, ApplyError>;

/// Oneshot reply; a dropped receiver (deadline / cancel) is ignored by the loop.
pub type CommandReply = oneshot::Sender<CommandOutcome>;

/// Work tonic handlers hand to the single-owner loop.
#[derive(Debug)]
pub enum ControllerCommand {
    /// Rows already `Pending`; resolve `acked` after the loop processes the command.
    ApplyPipeline {
        /// Namespace of the registered rows.
        ns: Namespace,
        /// Pipeline id.
        pipeline_id: PipelineId,
        /// Create permit (register→acked); dropped when `acked` resolves.
        permit: OwnedSemaphorePermit,
        /// Completion of the acked leg.
        acked: CommandReply,
    },
    /// Delete rows. No permit; may run while admission is `Blocked`.
    DropPipeline {
        /// Namespace of the rows.
        ns: Namespace,
        /// Pipeline to delete.
        pipeline_id: PipelineId,
        /// Optimistic concurrency, checked when the loop actually deletes.
        expected: Option<Revision>,
        /// Set by the public RPC: the loop refuses an org-owned id again (D-RW25 rule 2).
        public: bool,
        /// Completion when rows are gone.
        done: CommandReply,
    },
}

/// Producing half (bounded — handlers `send().await`).
pub type CommandSender = mpsc::Sender<ControllerCommand>;

/// Consuming half, owned by the loop.
pub type CommandReceiver = mpsc::Receiver<ControllerCommand>;

/// Both halves, `cap` deep.
pub fn mailbox(cap: usize) -> (CommandSender, CommandReceiver) {
    mpsc::channel(cap)
}
