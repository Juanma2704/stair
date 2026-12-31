// SPDX-License-Identifier: Apache-2.0
//! One Kafka message as the planner sees it.

use stair_bridge::{Position, Reason, StoredPayload};
use stair_stream::Event;

/// What a message turned into.
#[derive(Debug)]
pub enum Intent {
    /// A decoded row.
    Row {
        /// The decoded event.
        event: Box<Event>,
    },
    /// A key with no value. Planning turns it into a delete or a bad row.
    Tombstone,
    /// A message that cannot be written. It is parked.
    Bad {
        /// Why it was rejected.
        reason: Reason,
    },
}

/// A message with its position and raw payloads, kept so a bad one can be parked.
pub struct Record {
    /// Partition and offset.
    pub at: Position,
    /// Broker timestamp, milliseconds.
    pub timestamp_ms: i64,
    /// Raw key.
    pub key: Option<StoredPayload>,
    /// Raw value.
    pub value: Option<StoredPayload>,
    /// Row or rejection.
    pub intent: Intent,
}
