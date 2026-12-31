// SPDX-License-Identifier: Apache-2.0
//! Ids and shared values of the authority records (program T1). Opaque byte
//! values are encoded by another owner and never parsed here.

use std::num::NonZeroU32;

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

/// Never reused (AUTH-2.1).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TableId(pub Uuid);

/// Server UUID.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AttemptId(pub Uuid);

/// Server UUID, minted at T1.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ChangeId(pub Uuid);

/// Read-only in the core.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ObligationId(pub Uuid);

/// Client UUID. Nil and max are refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProposalId(Uuid);

impl ProposalId {
    #[must_use]
    pub fn new(id: Uuid) -> Option<Self> {
        (!id.is_nil() && !id.is_max()).then_some(Self(id))
    }

    #[must_use]
    pub fn get(self) -> Uuid {
        self.0
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DefinitionVersion(pub NonZeroU32);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SchemaVersion(pub NonZeroU32);

/// AUTH-8 version row number (read-only in the core).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Version(pub NonZeroU32);

/// SHA-256 of stored bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Digest(pub [u8; 32]);

impl Digest {
    #[must_use]
    pub fn of(bytes: &[u8]) -> Self {
        Self(Sha256::digest(bytes).into())
    }
}

/// NAMES' label key as stored: which namespace, which normalized label.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LabelSlot {
    pub namespace: String,
    pub label: String,
}

/// NAMES-G6.2 declaration key, NAMES-encoded.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DeclarationKey(pub Vec<u8>);

/// AUTH-2 `kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LrKind {
    Table,
    Source,
    Export,
    ServingRoute,
    Job,
    StreamGroup,
}

/// NAMES-G9 refusal, NAMES-encoded. Stored as status detail, never interpreted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal(pub Vec<u8>);

/// AUTH-1.5 baseline; never `namespace.revision`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BaselineToken {
    Version {
        lr: TableId,
        version: Version,
    },
    Definition {
        lr: TableId,
        version: DefinitionVersion,
    },
    Schema {
        lr: TableId,
        version: SchemaVersion,
    },
}
