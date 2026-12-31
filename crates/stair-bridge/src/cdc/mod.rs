// SPDX-License-Identifier: Apache-2.0
//! P12.38 CDC relay, Postgres side. Behind `cdc`.
//!
//! [`ReplicationSession`] and [`ChangeStream`] speak the replication protocol; [`CdcMeta`] is the
//! relay role's normal session. Every type is relay-only.

mod conn;
mod meta;
mod pgoutput;
mod session;

pub use meta::{
    CdcMeta, CopyDone, Progress, RebuildRequest, Recorded, Relation, SlotHealth, SourcePoint,
    TableProgress,
};
pub use pgoutput::{Datum, Message, RelColumn, RelationMsg, Tuple};
pub use session::{ChangeStream, CreatedSlot, DirectEndpoint, ReplicationSession, SystemId};

use crate::ids::is_plain_identifier;

/// Why a relay operation failed. Slot facts are data, not errors, so the relay's CDC-L2 rule
/// stays in the worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CdcError {
    /// Retry the task: socket, timeout, or a slot another session still holds.
    #[error("transient cdc failure")]
    Transient,
    /// Stop the task: refused login, bad name, undecodable message.
    #[error("permanent cdc failure: {0}")]
    Permanent(&'static str),
}

/// `name` when it is a plain identifier, which is the only form interpolated into SQL here.
fn identifier(name: &str) -> Result<&str, CdcError> {
    if is_plain_identifier(name) {
        Ok(name)
    } else {
        Err(CdcError::Permanent("identifier"))
    }
}
