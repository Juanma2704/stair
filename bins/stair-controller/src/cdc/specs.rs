// SPDX-License-Identifier: Apache-2.0
//! The catalog's view of one org's CDC specs: the `Cdc` spec, and the specs of an Operational
//! table's pipeline, which holds the `Operational` spec and one `mirror-g<n>` `Materialize` spec
//! per generation (P12.38 PD4). Pure reads and builders; the writes sit with their callers.

use stair_catalog::{
    NamespaceDoc, OrgId, PartitionId, PipelineId, SpecId, SpecRelation, TableId, TaskSpec,
    TaskSpecRecord, TopicName,
};
use stair_codec::LakeLayout;

use super::config::CdcConfig;
use crate::deployment::Deployment;
use crate::names::storage::{MIRROR_KEY_PREFIX, mirror_key, mirror_table};
use crate::org::materialize_input;
use crate::provision::Provisioned;

/// The one partition of every CDC stream (D-CDC1).
pub(crate) const CDC_PARTITION: u32 = 0;

/// A spec block holds 100 ids: the `Operational` spec takes the first, mirrors share the rest.
const MIRROR_SLOTS: u32 = 99;

/// The `Cdc` spec and its config, when the org has one.
pub(crate) fn cdc_of(doc: &NamespaceDoc) -> Option<(&TaskSpecRecord, CdcConfig)> {
    doc.specs.values().find_map(|spec| {
        let TaskSpec::Cdc { .. } = spec.body else {
            return None;
        };
        let config = serde_json::from_str(spec.input.as_deref()?).ok()?;
        Some((spec, config))
    })
}

/// A table's pipeline: the one that holds its `Operational` spec.
#[derive(Debug, Clone)]
pub(crate) struct TablePipeline {
    pub pipeline_id: PipelineId,
    pub specs: Vec<TaskSpecRecord>,
}

impl TablePipeline {
    pub(crate) fn of(doc: &NamespaceDoc, table: TableId) -> Option<Self> {
        let pipeline_id = doc.specs.values().find_map(|spec| match spec.body {
            TaskSpec::Operational { table_id, .. } if table_id == table => Some(spec.pipeline_id),
            _ => None,
        })?;
        let mut specs: Vec<_> = doc
            .specs
            .values()
            .filter(|spec| spec.pipeline_id == pipeline_id)
            .cloned()
            .collect();
        specs.sort_by_key(|spec| spec.spec_id);
        Some(Self { pipeline_id, specs })
    }

    pub(crate) fn operational(&self) -> Option<&TaskSpecRecord> {
        self.specs
            .iter()
            .find(|spec| matches!(spec.body, TaskSpec::Operational { .. }))
    }

    /// The read generation: the `Operational` spec's `mirror`.
    pub(crate) fn read(&self) -> Option<u32> {
        match self.operational()?.body {
            TaskSpec::Operational { mirror, .. } => mirror,
            _ => None,
        }
    }

    /// The generations that hold a mirror spec, ascending.
    pub(crate) fn generations(&self) -> Vec<u32> {
        let mut generations: Vec<u32> = self.specs.iter().filter_map(mirror_generation).collect();
        generations.sort_unstable();
        generations
    }

    /// The first id of the pipeline's spec block.
    pub(crate) fn block_start(&self) -> Option<u32> {
        self.operational().map(|spec| spec.spec_id.get())
    }

    /// These specs with `record` in place of the spec of the same key, or added.
    pub(crate) fn with(&self, record: TaskSpecRecord) -> Vec<TaskSpecRecord> {
        let mut specs: Vec<_> = self
            .specs
            .iter()
            .filter(|spec| spec.spec_key != record.spec_key)
            .cloned()
            .collect();
        specs.push(record);
        specs.sort_by_key(|spec| spec.spec_id);
        specs
    }

    /// These specs without the mirror spec of `generation`.
    pub(crate) fn without_mirror(&self, generation: u32) -> Vec<TaskSpecRecord> {
        self.specs
            .iter()
            .filter(|spec| spec.spec_key != mirror_key(generation))
            .cloned()
            .collect()
    }
}

/// `mirror-g<n>` to `n`.
pub(crate) fn mirror_generation(spec: &TaskSpecRecord) -> Option<u32> {
    spec.spec_key
        .strip_prefix(MIRROR_KEY_PREFIX)?
        .strip_prefix('g')?
        .parse()
        .ok()
}

/// What a mirror spec needs from its table.
pub(crate) struct MirrorOf<'a> {
    pub org: &'a OrgId,
    pub table: TableId,
    pub definition_version: i64,
    pub relation: &'a SpecRelation,
    pub layout: &'a LakeLayout,
    pub stream: &'a str,
    pub deployment: Deployment,
}

/// The `mirror-g<n>` spec of one generation, in the table pipeline whose block starts at
/// `block_start`. Its `input` is the Materialize task's whole config, on the table's CDC layout.
///
/// # Errors
///
/// The config does not serialize.
pub(crate) fn mirror_record(
    of: &MirrorOf<'_>,
    generation: u32,
    pipeline_id: PipelineId,
    block_start: u32,
) -> Result<TaskSpecRecord, serde_json::Error> {
    let provisioned = Provisioned {
        relation: stair_catalog::PgRelation {
            schema: of.relation.schema.clone(),
            table: of.relation.table.clone(),
        },
        layout: of.layout.clone(),
        partitions: Vec::new(),
        table: mirror_table(of.org, of.table, generation),
        partition: None,
    };
    Ok(TaskSpecRecord {
        spec_id: SpecId::new(block_start + 1 + generation % MIRROR_SLOTS),
        pipeline_id,
        spec_key: mirror_key(generation),
        body: TaskSpec::Materialize {
            stream: TopicName::new(of.stream),
            table_id: of.table,
            definition_version: of.definition_version,
            relation: of.relation.clone(),
        },
        parallelism: None,
        input: Some(materialize_input(of.org, &provisioned, "", of.deployment)?),
    })
}

/// The binding of a mirror spec to its stream's only partition.
pub(crate) fn mirror_partitions() -> Vec<PartitionId> {
    vec![PartitionId::new(CDC_PARTITION)]
}

#[cfg(test)]
mod tests {
    use super::*;

    fn record(key: &str, id: u32) -> TaskSpecRecord {
        TaskSpecRecord {
            spec_id: SpecId::new(id),
            pipeline_id: PipelineId::new(1),
            spec_key: key.to_owned(),
            body: TaskSpec::Batch,
            parallelism: None,
            input: None,
        }
    }

    #[test]
    fn a_mirror_key_names_its_generation_and_no_other_key_does() {
        assert_eq!(mirror_generation(&record("mirror-g7", 1)), Some(7));
        for other in ["operational", "mirror-7", "mirror-gx", "materialize"] {
            assert_eq!(mirror_generation(&record(other, 1)), None, "{other}");
        }
    }
}
