// SPDX-License-Identifier: Apache-2.0
//! Where a stored log boundary meets `stair_log::Position`.
//!
//! The store types hold a boundary as opaque bytes (`write.rs`), so the store needs no
//! `stair-log` edge. Every log backend converts through here.

use stair_log::{LogError, Position};

use crate::write::StoredPosition;

impl From<&Position> for StoredPosition {
    fn from(position: &Position) -> Self {
        Self {
            frame: position.to_bytes().to_vec(),
            instance: position.instance().to_vec(),
            ordinal: position.ordinal().to_vec(),
        }
    }
}

impl TryFrom<&StoredPosition> for Position {
    type Error = LogError;

    fn try_from(stored: &StoredPosition) -> Result<Self, LogError> {
        Position::from_bytes(&stored.frame)
    }
}
