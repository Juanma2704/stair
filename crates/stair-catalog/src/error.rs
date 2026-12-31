// SPDX-License-Identifier: Apache-2.0
use std::error::Error as StdError;

use crate::{PipelineId, ProvisionPhase, Revision, SpecId};

/// New revision after a committed `apply`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Committed {
    pub revision: Revision,
    /// First id of a `ReservePipelineIds`; `None` for every other mutation.
    pub reserved: Option<PipelineId>,
}

/// Opaque backend failure — keeps sqlx out of the public API.
#[derive(Debug, thiserror::Error)]
#[error("{message}")]
pub struct BackendError {
    message: String,
    #[source]
    source: Option<Box<dyn StdError + Send + Sync + 'static>>,
}

impl BackendError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            source: None,
        }
    }

    /// SA12: nothing is upgraded, so the operator has to reset.
    pub(crate) fn earlier_release() -> Self {
        Self::new(
            "the catalog holds an org of an earlier release, which is not upgraded. Nothing was \
             changed. To reset, drop the catalog database, drop the org databases and empty the \
             Lake's storage; all data of every org is lost",
        )
    }

    pub fn from_source(
        message: impl Into<String>,
        source: impl StdError + Send + Sync + 'static,
    ) -> Self {
        Self {
            message: message.into(),
            source: Some(Box::new(source)),
        }
    }
}

/// Why `JobSpecStore::apply` was rejected.
#[derive(Debug, thiserror::Error)]
pub enum ApplyError {
    #[error("revision conflict: expected {expected:?}, actual {actual:?}")]
    RevisionConflict {
        expected: Revision,
        actual: Revision,
    },

    #[error("pipeline {pipeline_id:?} already exists")]
    AlreadyExists { pipeline_id: PipelineId },

    #[error("pipeline {pipeline_id:?} not found")]
    NotFound { pipeline_id: PipelineId },

    #[error("illegal ProvisionPhase transition: {from:?} -> {to:?}")]
    IllegalTransition {
        from: ProvisionPhase,
        to: ProvisionPhase,
    },

    #[error("pipeline id {pipeline_id:?} is reserved")]
    Reserved { pipeline_id: PipelineId },

    #[error(
        "task spec {spec_id:?} must belong to pipeline {pipeline_id:?} and use an id in its block"
    )]
    InvalidSpec {
        pipeline_id: PipelineId,
        spec_id: SpecId,
    },

    #[error("no room for {width} more pipeline ids")]
    IdsExhausted { width: u32 },

    #[error(transparent)]
    Backend(#[from] BackendError),

    /// A newer owner holds the fence epoch (D1). Nothing was written.
    #[error("a newer controller leads")]
    Fenced,
}
