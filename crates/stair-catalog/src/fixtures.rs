// SPDX-License-Identifier: Apache-2.0
//! Shared fixtures for unit tests that touch private items.

use std::num::NonZeroU32;

use crate::{
    OrgId, Parallelism, Pipeline, PipelineId, PipelineKind, ProvisionPhase, SpecId, TaskSpec,
    TaskSpecRecord,
};

pub(crate) const NS_KEY: &str = "org:acme";

pub(crate) fn pipeline(id: u32) -> Pipeline {
    Pipeline {
        pipeline_id: PipelineId::new(id),
        org_id: OrgId::new("acme"),
        kind: PipelineKind::Provision,
        phase: ProvisionPhase::Pending,
        parallelism: Parallelism::Partitioned(NonZeroU32::new(3).unwrap()),
    }
}

pub(crate) fn spec(spec_id: u32, pipeline_id: u32) -> TaskSpecRecord {
    TaskSpecRecord {
        spec_id: SpecId::new(spec_id),
        pipeline_id: PipelineId::new(pipeline_id),
        spec_key: format!("spec-{spec_id}"),
        body: TaskSpec::OrgStore {
            org: OrgId::new("acme"),
        },
        parallelism: None,
        input: None,
    }
}
