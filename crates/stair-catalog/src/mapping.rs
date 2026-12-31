// SPDX-License-Identifier: Apache-2.0
//! Domain ↔ SQL row mapping (shared by SQLite and Postgres).

use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde::de::DeserializeOwned;
use sqlx::FromRow;

use crate::{
    BackendError, Parallelism, PartitionId, Pipeline, PipelineId, PipelineKind,
    PipelineReservation, ProvisionPhase, SpecId, TableId, TaskSpec, TaskSpecRecord,
};

#[derive(Clone)]
pub(super) struct CatalogRows {
    pub namespaces: Vec<NamespaceRow>,
    pub pipelines: Vec<PipelineRow>,
    pub task_specs: Vec<TaskSpecRow>,
    pub partition_bindings: Vec<PartitionBindingRow>,
    pub reservations: Vec<ReservationRow>,
}

#[derive(Clone, FromRow)]
pub(super) struct NamespaceRow {
    pub ns: String,
    pub revision: i64,
}

#[derive(Clone, FromRow)]
pub(super) struct PipelineRow {
    pub pipeline_id: i64,
    pub ns: String,
    pub kind: String,
    /// DB column is still `state`; Rust name is [`ProvisionPhase`].
    pub state: String,
    pub parallelism: String,
}

#[derive(Clone, FromRow)]
pub(super) struct TaskSpecRow {
    pub spec_id: i64,
    pub pipeline_id: i64,
    pub spec_key: String,
    pub body: String,
    pub parallelism: Option<String>,
    pub input: Option<String>,
}

#[derive(Clone, FromRow)]
pub(super) struct PartitionBindingRow {
    pub spec_id: i64,
    pub partitions: String,
}

#[derive(Clone, FromRow)]
pub(super) struct ReservationRow {
    pub first_id: i64,
    pub last_id: i64,
    pub ns: String,
    pub table_id: Option<String>,
    pub sink: Option<String>,
}

impl From<&PipelineReservation> for ReservationRow {
    fn from(reservation: &PipelineReservation) -> Self {
        Self {
            first_id: u32_to_i64(reservation.first.get()),
            last_id: u32_to_i64(reservation.last.get()),
            ns: reservation.ns.as_key(),
            table_id: reservation.table_id.map(|lr| lr.0.to_string()),
            sink: reservation.sink.clone(),
        }
    }
}

impl TryFrom<ReservationRow> for PipelineReservation {
    type Error = BackendError;

    fn try_from(row: ReservationRow) -> Result<Self, Self::Error> {
        let ns = crate::Namespace::parse(&row.ns)
            .ok_or_else(|| BackendError::new(format!("unknown namespace key {:?}", row.ns)))?;
        let table_id = row
            .table_id
            .map(|text| {
                uuid::Uuid::parse_str(&text).map(TableId).map_err(|e| {
                    BackendError::from_source(
                        format!("pipeline_reservation {}: bad table_id", row.first_id),
                        e,
                    )
                })
            })
            .transpose()?;
        Ok(Self {
            first: PipelineId::new(i64_to_u32(row.first_id, "pipeline_reservation.first_id")?),
            last: PipelineId::new(i64_to_u32(row.last_id, "pipeline_reservation.last_id")?),
            ns,
            table_id,
            sink: row.sink,
        })
    }
}

pub(super) fn u32_to_i64(id: u32) -> i64 {
    i64::from(id)
}

pub(super) fn i64_to_u32(id: i64, context: &'static str) -> Result<u32, BackendError> {
    u32::try_from(id)
        .map_err(|e| BackendError::from_source(format!("{context}: id {id} out of range"), e))
}

pub(super) fn u64_to_i64(revision: u64, context: &'static str) -> Result<i64, BackendError> {
    i64::try_from(revision).map_err(|e| {
        BackendError::from_source(format!("{context}: revision {revision} out of range"), e)
    })
}

pub(super) fn i64_to_u64(revision: i64, context: &'static str) -> Result<u64, BackendError> {
    u64::try_from(revision).map_err(|e| {
        BackendError::from_source(format!("{context}: revision {revision} out of range"), e)
    })
}

fn to_json<T: Serialize>(value: &T) -> Result<String, BackendError> {
    serde_json::to_string(value)
        .map_err(|e| BackendError::from_source("failed to encode catalog payload as JSON", e))
}

fn from_json<T: DeserializeOwned>(text: &str) -> Result<T, BackendError> {
    serde_json::from_str(text)
        .map_err(|e| BackendError::from_source("failed to decode catalog payload JSON", e))
}

impl TryFrom<&PipelineRow> for Pipeline {
    type Error = BackendError;

    fn try_from(row: &PipelineRow) -> Result<Self, Self::Error> {
        let org_id = match crate::Namespace::parse(&row.ns) {
            Some(crate::Namespace::Org(org_id)) => org_id,
            Some(crate::Namespace::Cluster) => {
                return Err(BackendError::new(format!(
                    "pipeline {} is bound to the cluster namespace, which owns no pipelines",
                    row.pipeline_id
                )));
            }
            None => {
                return Err(BackendError::new(format!(
                    "unknown namespace key {:?}",
                    row.ns
                )));
            }
        };

        Ok(Self {
            pipeline_id: PipelineId::new(i64_to_u32(row.pipeline_id, "pipeline.pipeline_id")?),
            org_id,
            kind: PipelineKind::parse(&row.kind).ok_or_else(|| {
                BackendError::new(format!("unknown pipeline kind {:?}", row.kind))
            })?,
            phase: ProvisionPhase::parse(&row.state).ok_or_else(|| {
                BackendError::new(format!("unknown provision phase {:?}", row.state))
            })?,
            parallelism: from_json::<Parallelism>(&row.parallelism)?,
        })
    }
}

impl PipelineRow {
    /// `ns_key` is authoritative; not re-derived from `org_id`.
    pub(super) fn from_pipeline(pipeline: &Pipeline, ns_key: &str) -> Result<Self, BackendError> {
        Ok(Self {
            pipeline_id: u32_to_i64(pipeline.pipeline_id.get()),
            ns: ns_key.to_string(),
            kind: pipeline.kind.as_str().to_string(),
            state: pipeline.phase.as_str().to_string(),
            parallelism: to_json(&pipeline.parallelism)?,
        })
    }
}

impl TryFrom<TaskSpecRow> for TaskSpecRecord {
    type Error = BackendError;

    fn try_from(row: TaskSpecRow) -> Result<Self, Self::Error> {
        Ok(Self {
            spec_id: SpecId::new(i64_to_u32(row.spec_id, "task_spec.spec_id")?),
            pipeline_id: PipelineId::new(i64_to_u32(row.pipeline_id, "task_spec.pipeline_id")?),
            spec_key: row.spec_key,
            body: from_json::<TaskSpec>(&row.body)?,
            parallelism: row
                .parallelism
                .as_deref()
                .map(from_json::<Parallelism>)
                .transpose()?,
            input: row.input,
        })
    }
}

impl TryFrom<&TaskSpecRecord> for TaskSpecRow {
    type Error = BackendError;

    fn try_from(spec: &TaskSpecRecord) -> Result<Self, Self::Error> {
        Ok(Self {
            spec_id: u32_to_i64(spec.spec_id.get()),
            pipeline_id: u32_to_i64(spec.pipeline_id.get()),
            spec_key: spec.spec_key.clone(),
            body: to_json(&spec.body)?,
            parallelism: spec.parallelism.as_ref().map(to_json).transpose()?,
            input: spec.input.clone(),
        })
    }
}

/// Sorted so worker fingerprints stay stable regardless of discovery order.
pub(super) fn encode_partitions(partitions: &[PartitionId]) -> Result<String, BackendError> {
    let mut sorted = partitions.to_vec();
    sorted.sort_unstable();
    to_json(&sorted)
}

pub(super) fn decode_partitions(text: &str) -> Result<Vec<PartitionId>, BackendError> {
    from_json(text)
}

pub(super) fn now_utc() -> DateTime<Utc> {
    let secs = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_secs()).ok())
        .unwrap_or(0);
    DateTime::from_timestamp(secs, 0).unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
}

pub(crate) fn encode_rfc3339(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(SecondsFormat::AutoSi, true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Parallelism;
    use crate::fixtures::{NS_KEY as NS, pipeline, spec};

    #[test]
    fn pipeline_round_trips_through_row() {
        let pipeline = pipeline(7);
        let row = PipelineRow::from_pipeline(&pipeline, NS).unwrap();
        assert_eq!(Pipeline::try_from(&row).unwrap(), pipeline);
    }

    #[test]
    fn task_spec_round_trips_through_row() {
        let mut spec = spec(9, 7);
        spec.parallelism = Some(Parallelism::Singleton);
        spec.input = Some("opaque".to_string());

        let row = TaskSpecRow::try_from(&spec).unwrap();
        assert_eq!(TaskSpecRecord::try_from(row).unwrap(), spec);
    }

    #[test]
    fn partitions_round_trip_sorted() {
        let unsorted = vec![
            PartitionId::new(3),
            PartitionId::new(1),
            PartitionId::new(2),
        ];
        let text = encode_partitions(&unsorted).unwrap();
        assert_eq!(
            decode_partitions(&text).unwrap(),
            vec![
                PartitionId::new(1),
                PartitionId::new(2),
                PartitionId::new(3)
            ]
        );
    }

    #[test]
    fn decode_pipeline_rejects_unknown_kind() {
        let mut row = PipelineRow::from_pipeline(&pipeline(7), NS).unwrap();
        row.kind = "bogus".to_string();
        assert!(Pipeline::try_from(&row).is_err());
    }

    #[test]
    fn decode_pipeline_rejects_unknown_phase() {
        let mut row = PipelineRow::from_pipeline(&pipeline(7), NS).unwrap();
        row.state = "READY".to_string();
        assert!(Pipeline::try_from(&row).is_err());
    }

    #[test]
    fn decode_pipeline_rejects_cluster_namespace() {
        let mut row = PipelineRow::from_pipeline(&pipeline(7), NS).unwrap();
        row.ns = "cluster".to_string();
        assert!(Pipeline::try_from(&row).is_err());
    }

    #[test]
    fn batch_kind_round_trips_through_row() {
        let mut pipeline = pipeline(7);
        pipeline.kind = PipelineKind::Batch;
        let row = PipelineRow::from_pipeline(&pipeline, NS).unwrap();
        assert_eq!(row.kind, "batch");
        assert_eq!(Pipeline::try_from(&row).unwrap(), pipeline);
    }

    #[test]
    fn batch_task_spec_round_trips_through_row() {
        let spec = TaskSpecRecord {
            spec_id: SpecId::new(9),
            pipeline_id: PipelineId::new(7),
            spec_key: "spec-9".to_string(),
            body: TaskSpec::Batch,
            parallelism: None,
            input: Some(r#"{"workflows":[]}"#.to_string()),
        };
        let row = TaskSpecRow::try_from(&spec).unwrap();
        assert_eq!(TaskSpecRecord::try_from(row).unwrap(), spec);
    }

    #[test]
    fn parse_kind_and_spec_round_trip_through_rows() {
        let mut pipeline = pipeline(7);
        pipeline.kind = PipelineKind::Parse;
        let row = PipelineRow::from_pipeline(&pipeline, NS).unwrap();
        assert_eq!(row.kind, "parse");
        assert_eq!(Pipeline::try_from(&row).unwrap(), pipeline);

        let spec = TaskSpecRecord {
            spec_id: SpecId::new(9),
            pipeline_id: PipelineId::new(7),
            spec_key: "spec-9".to_string(),
            body: TaskSpec::Parse {
                stream: crate::TopicName::new("cnc.state"),
            },
            parallelism: None,
            input: Some("{}".to_string()),
        };
        let row = TaskSpecRow::try_from(&spec).unwrap();
        assert_eq!(row.body, r#"{"Parse":{"stream":"cnc.state"}}"#);
        assert_eq!(TaskSpecRecord::try_from(row).unwrap(), spec);
    }
}
