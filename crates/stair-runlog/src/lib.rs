// SPDX-License-Identifier: Apache-2.0
//! Execution log of one project (P21.1): the entry, its buffer and how it is stored.
//!
//! Best effort (D1): [`RunLog::record`] never waits, and a batch that cannot be stored is
//! dropped and counted.

mod buffer;
mod entry;
mod store;
mod trace;

pub use buffer::{Flusher, LogSink, RunLog, Stamped, StoreError};
pub use entry::{Entry, EntryKind, ErrorCode, Name, Origin, Outcome, RunId};
pub use store::{COLUMNS, insert, layout, org_statements, records, table_id};
pub use trace::{SpanId, TraceContext, TraceId};

/// Reserved table label of the log.
pub const LABEL: &str = "stair_run_log";
/// Relation of an Operational log, in schema `stair_meta`.
pub const RELATION: &str = "run_log";
