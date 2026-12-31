// SPDX-License-Identifier: Apache-2.0
//! Wire format for `ApplyPipelineRequest.spec` (§10.1 step 2) and the
//! validated request types `AdmissionGate` acts on.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use stair_catalog::{
    JobSpecMutation, Namespace, OrgId, Parallelism, Pipeline, PipelineId, PipelineKind,
    ProvisionPhase, Revision, SpecId, TaskSpec, TaskSpecRecord, TopicName,
};
use stair_control::pb;

use super::AdmissionError;

/// Which completion leg the caller returns on. Lives in [`ApplySpec`] JSON, not the proto.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CreateType {
    /// Return once the reconcile loop has accepted the pipeline.
    #[default]
    Background,
    /// Return once the pipeline reaches a terminal phase (requires a request deadline).
    Foreground,
}

/// One task spec as a client states it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SpecEntry {
    /// Durable spec id within the pipeline (never zero).
    pub spec_id: u32,
    /// Spec body; its variant decides the pipeline kind.
    pub body: TaskSpec,
    /// Optional per-spec parallelism override.
    #[serde(default)]
    pub parallelism: Option<Parallelism>,
    /// Opaque input reference.
    #[serde(default)]
    pub input: Option<String>,
}

/// Typed payload inside `ApplyPipelineRequest.spec` (canonical JSON).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApplySpec {
    /// Which completion leg the caller returns on.
    #[serde(default)]
    pub create_type: CreateType,
    /// Treat an existing pipeline as success and join it.
    #[serde(default)]
    pub if_not_exists: bool,
    /// Instances to render per spec.
    pub parallelism: Parallelism,
    /// At least one; all the same kind.
    pub specs: Vec<SpecEntry>,
}

impl ApplySpec {
    /// Canonical JSON bytes for `ApplyPipelineRequest.spec`.
    ///
    /// # Panics
    ///
    /// Never — every field is a plain serde value.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("ApplySpec has no non-serializable field")
    }

    /// Visible to [`super`] (admission's `apply_pipeline`) and its test module.
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, AdmissionError> {
        serde_json::from_slice(bytes)
            .map_err(|err| AdmissionError::Invalid(format!("spec is not a valid ApplySpec: {err}")))
    }
}

/// Validated apply request, parsed once.
#[derive(Debug)]
pub(super) struct ApplyRequest {
    pub(super) ns: Namespace,
    pub(super) pipeline_id: PipelineId,
    pub(super) expected: Option<Revision>,
    pub(super) create_type: CreateType,
    pub(super) if_not_exists: bool,
    pub(super) create: JobSpecMutation,
}

/// The org whose lock guards a request; admission only parses org namespaces.
fn org_of(ns: &Namespace) -> &str {
    match ns {
        Namespace::Org(org) => org.as_str(),
        Namespace::Cluster => "",
    }
}

impl ApplyRequest {
    pub(super) fn org(&self) -> &str {
        org_of(&self.ns)
    }

    /// `OrgStore`, `Materialize`, `Operational`, `Cdc` and `Egress` specs belong to the org apply
    /// alone.
    pub(super) fn holds_internal_spec(&self) -> bool {
        let JobSpecMutation::CreatePipeline { specs, .. } = &self.create else {
            return false;
        };
        specs.iter().any(|spec| {
            matches!(
                spec.body,
                TaskSpec::OrgStore { .. }
                    | TaskSpec::Materialize { .. }
                    | TaskSpec::Operational { .. }
                    | TaskSpec::Cdc { .. }
                    | TaskSpec::Egress { .. }
            )
        })
    }

    pub(super) fn parse(req: pb::control::ApplyPipelineRequest) -> Result<Self, AdmissionError> {
        let org_id = parse_org(&req.org_id)?;
        let pipeline_id = parse_pipeline_id(req.pipeline_id)?;
        let spec = ApplySpec::decode(&req.spec)?;
        let kind = validate_specs(&spec.specs)?;
        validate_admissible(&spec)?;

        let specs = spec
            .specs
            .into_iter()
            .map(|entry| TaskSpecRecord {
                spec_id: SpecId::new(entry.spec_id),
                pipeline_id,
                // Stand-in until admission carries a real natural key (P1.4 L4).
                spec_key: entry.spec_id.to_string(),
                body: entry.body,
                parallelism: entry.parallelism,
                input: entry.input,
            })
            .collect();

        Ok(Self {
            ns: Namespace::Org(org_id.clone()),
            pipeline_id,
            expected: req.expected_revision.map(Revision::new),
            create_type: spec.create_type,
            if_not_exists: spec.if_not_exists,
            create: JobSpecMutation::CreatePipeline {
                pipeline: Pipeline {
                    pipeline_id,
                    org_id,
                    kind,
                    // Loop advances phase from Pending.
                    phase: ProvisionPhase::Pending,
                    parallelism: spec.parallelism,
                },
                specs,
            },
        })
    }
}

/// Validated drop request.
#[derive(Debug)]
pub(super) struct DropRequest {
    pub(super) ns: Namespace,
    pub(super) pipeline_id: PipelineId,
    pub(super) expected: Option<Revision>,
}

impl DropRequest {
    pub(super) fn org(&self) -> &str {
        org_of(&self.ns)
    }

    pub(super) fn parse(req: pb::control::DropPipelineRequest) -> Result<Self, AdmissionError> {
        Ok(Self {
            ns: Namespace::Org(parse_org(&req.org_id)?),
            pipeline_id: parse_pipeline_id(req.pipeline_id)?,
            expected: req.expected_revision.map(Revision::new),
        })
    }
}

fn parse_org(org_id: &str) -> Result<OrgId, AdmissionError> {
    if org_id.trim().is_empty() {
        return Err(AdmissionError::Invalid("org_id is required".to_owned()));
    }
    Ok(OrgId::new(org_id))
}

/// Reject zero (probe scope) and values that do not fit `u32` / `ScopeId`.
fn parse_pipeline_id(pipeline_id: u64) -> Result<PipelineId, AdmissionError> {
    match u32::try_from(pipeline_id) {
        Ok(0) => Err(AdmissionError::Invalid(
            "pipeline_id 0 is reserved for the bootstrap probe scope".to_owned(),
        )),
        Ok(id) => Ok(PipelineId::new(id)),
        Err(_) => Err(AdmissionError::Invalid(format!(
            "pipeline_id {pipeline_id} does not fit a scope id"
        ))),
    }
}

/// Derive kind from specs (must be non-empty and unanimous) and check spec ids.
fn validate_specs(specs: &[SpecEntry]) -> Result<PipelineKind, AdmissionError> {
    let mut kinds = specs.iter().map(|entry| kind_of(&entry.body));
    let kind = kinds
        .next()
        .ok_or_else(|| AdmissionError::Invalid("a pipeline needs at least one spec".to_owned()))?;
    if kinds.any(|other| other != kind) {
        return Err(AdmissionError::Invalid(
            "every spec in a pipeline must have the same kind".to_owned(),
        ));
    }

    let mut seen = BTreeMap::new();
    for entry in specs {
        if entry.spec_id == 0 {
            return Err(AdmissionError::Invalid("spec_id 0 is not valid".to_owned()));
        }
        if seen.insert(entry.spec_id, ()).is_some() {
            return Err(AdmissionError::Invalid(format!(
                "spec_id {} appears twice",
                entry.spec_id
            )));
        }
    }
    Ok(kind)
}

const fn kind_of(spec: &TaskSpec) -> PipelineKind {
    match spec {
        TaskSpec::OrgStore { .. } => PipelineKind::Provision,
        TaskSpec::Materialize { .. } | TaskSpec::Operational { .. } => PipelineKind::Materialize,
        TaskSpec::Parse { .. } => PipelineKind::Parse,
        TaskSpec::Sink { .. } => PipelineKind::Sink,
        TaskSpec::Batch => PipelineKind::Batch,
        TaskSpec::Cdc { .. } => PipelineKind::Cdc,
        TaskSpec::Egress { .. } => PipelineKind::Egress,
    }
}

/// Unique source topic among consuming specs in this apply. Parse specs may share one: each
/// Parse table reads its source stream on its own (P12.2 PD3).
fn validate_admissible(spec: &ApplySpec) -> Result<(), AdmissionError> {
    let mut seen: BTreeMap<&str, u32> = BTreeMap::new();
    for entry in &spec.specs {
        if matches!(entry.body, TaskSpec::Parse { .. }) {
            continue;
        }
        let Some(topic) = crate::discovery::source_topic(&entry.body) else {
            continue;
        };
        if seen.insert(topic.as_str(), entry.spec_id).is_some() {
            return Err(AdmissionError::Invalid(format!(
                "source topic {} is used by more than one spec",
                topic.as_str()
            )));
        }
    }
    Ok(())
}

pub(super) fn incoming_source_topics(mutation: &JobSpecMutation) -> Vec<TopicName> {
    let JobSpecMutation::CreatePipeline { specs, .. } = mutation else {
        return Vec::new();
    };
    specs
        .iter()
        .filter(|s| !matches!(s.body, TaskSpec::Parse { .. }))
        .filter_map(|s| crate::discovery::source_topic(&s.body).cloned())
        .collect()
}
