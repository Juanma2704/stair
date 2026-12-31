// SPDX-License-Identifier: Apache-2.0
//! The seam a task kind implements. The loop owns the order; the handler owns the effects.

use std::future::Future;

use stair_log::{Partition, Position, Record};

/// One task kind's reaction to the records of its stream.
///
/// A `handle` that returns `Err` leaves the handler's buffer as it was before the call. The
/// loop cannot enforce that; each kind's tests prove it (P2.4b §16).
pub trait MessageHandler: Send {
    /// The kind's failure. Ends the loop.
    type Error: std::error::Error + Send + Sync + 'static;

    /// Buffer one record. Never write: `flush` makes the effects durable.
    fn handle(&mut self, record: Record) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Make the buffered effects and the `next` boundaries durable in one commit. An `Err`
    /// that leaves the outcome uncertain is returned as is: the task stops, and the next start
    /// claims the stored progress.
    fn flush(
        &mut self,
        next: &[(Partition, Position)],
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;
}
