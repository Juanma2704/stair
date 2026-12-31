// SPDX-License-Identifier: Apache-2.0
//! Log capability traits, position and record types (Phase 12 Log Stage 1).

mod chain;
#[cfg(feature = "conformance")]
pub mod conformance;
mod error;
mod mem;
mod model;
mod traits;

pub use chain::read_checked;
pub use error::{AppendError, LogError, ProvisionError, RefusedReason};
pub use mem::{Fault, MemLog, ProvisionCall};
pub use model::{
    Appended, ConsumerId, LogRecord, MAX_PART_LEN, Partition, Position, ReadFrom, Record, StreamId,
    StreamInfo, StreamSpec,
};
pub use traits::{
    LogAdmin, LogAppend, LogProvision, LogRead, RecordStream, SAVED_PORTION_BYTES,
    SAVED_PORTION_ROWS, SavedRow, SavedRows,
};
