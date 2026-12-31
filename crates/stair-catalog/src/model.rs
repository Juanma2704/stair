// SPDX-License-Identifier: Apache-2.0
//! Durable desired-state object model.
//!
//! [`ProvisionPhase`] is one pipeline's lifecycle; [`DesiredState`] is a
//! whole-store snapshot. `TaskInstance` is not stored here.

use std::collections::BTreeMap;
use std::fmt;
use std::num::NonZeroU32;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use stair_bridge::{OrgId, TopicName};
use stair_control::ScopeId;

use crate::TableId;

/// Shared `u32` newtype for catalog ids. `u32` (not `u64`) is required so
/// [`PipelineId`] converts losslessly to `ScopeId` (wire `uint32`).
macro_rules! u32_newtype {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
        pub struct $name(u32);

        impl $name {
            pub const fn new(id: u32) -> Self {
                Self(id)
            }

            pub const fn get(self) -> u32 {
                self.0
            }
        }
    };
}

u32_newtype!(
    /// Durable id for a [`Pipeline`]. Same width as `ScopeId`.
    PipelineId
);

impl PipelineId {
    /// Inclusive spec-id block, if all 100 ids fit in a `u32`.
    pub fn spec_id_block(self) -> Option<std::ops::RangeInclusive<u32>> {
        const WIDTH: u32 = 100;
        const MAX_PIPELINE_ID: u32 = (u32::MAX - (WIDTH - 1)) / WIDTH;
        if self.get() > MAX_PIPELINE_ID {
            return None;
        }
        let first = self.get() * WIDTH;
        Some(first..=first + (WIDTH - 1))
    }
}

impl From<PipelineId> for ScopeId {
    fn from(id: PipelineId) -> Self {
        ScopeId::new(id.get())
    }
}

u32_newtype!(
    /// Durable id for a [`TaskSpecRecord`]. Packed into `TaskId` high bits.
    SpecId
);

u32_newtype!(
    /// Kafka partition number assigned by the controller.
    #[derive(Serialize, Deserialize)]
    PartitionId
);

/// Per-[`Namespace`] optimistic-concurrency counter. Absent namespace → `0`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Revision(u64);

impl Revision {
    pub const fn new(revision: u64) -> Self {
        Self(revision)
    }

    pub const fn get(self) -> u64 {
        self.0
    }

    pub const fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

macro_rules! opaque_string_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        // Newtype as bare string in JSON (not `{"0": "..."}`).
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Self {
                Self(value.into())
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }
    };
}

opaque_string_id!(
    /// Sink destination for a Sink task.
    SinkRef
);

/// Revision and row scope — revisions are per-namespace, never global.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Namespace {
    Org(OrgId),
    Cluster,
}

impl Namespace {
    /// Primary key form: `'cluster' | 'org:<org_id>'`.
    pub fn as_key(&self) -> String {
        match self {
            Self::Cluster => "cluster".to_string(),
            Self::Org(org) => format!("org:{org}"),
        }
    }

    /// `None` for unknown keys — a boot error, never a silent default.
    pub fn parse(key: &str) -> Option<Self> {
        if key == "cluster" {
            return Some(Self::Cluster);
        }
        key.strip_prefix("org:")
            .map(|org_id| Self::Org(OrgId::new(org_id)))
    }
}

/// Stair's own provisioning attempt for one [`Pipeline`] — not RisingWave's
/// catalog. Named `Phase` to avoid colliding with [`DesiredState`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProvisionPhase {
    Pending,
    Provisioning,
    Ready,
    Failed,
}

impl ProvisionPhase {
    pub const fn can_transition_to(self, next: Self) -> bool {
        use ProvisionPhase::*;

        matches!(
            (self, next),
            (Pending, Provisioning)
                | (Provisioning, Ready)
                | (Provisioning, Failed)
                | (Failed, Provisioning)
                | (Ready, Provisioning)
                | (Ready, Failed)
        )
    }

    /// Stored in `pipeline.state` as a plain string (not a SQL ENUM).
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Provisioning => "provisioning",
            Self::Ready => "ready",
            Self::Failed => "failed",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "pending" => Some(Self::Pending),
            "provisioning" => Some(Self::Provisioning),
            "ready" => Some(Self::Ready),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// How many task instances to render — Kafka partition count, not worker count.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Parallelism {
    Singleton,
    Partitioned(NonZeroU32),
}

/// Matches the [`TaskSpec`] discriminant a pipeline's specs share.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PipelineKind {
    Provision,
    Sink,
    Batch,
    Materialize,
    Parse,
    Cdc,
    Egress,
}

impl PipelineKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Provision => "provision",
            Self::Sink => "sink",
            Self::Batch => "batch",
            Self::Materialize => "materialize",
            Self::Parse => "parse",
            Self::Cdc => "cdc",
            Self::Egress => "egress",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "provision" => Some(Self::Provision),
            "sink" => Some(Self::Sink),
            "batch" => Some(Self::Batch),
            "materialize" => Some(Self::Materialize),
            "parse" => Some(Self::Parse),
            "cdc" => Some(Self::Cdc),
            "egress" => Some(Self::Egress),
            _ => None,
        }
    }
}

/// Durable job analog.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Pipeline {
    pub pipeline_id: PipelineId,
    pub org_id: OrgId,
    pub kind: PipelineKind,
    pub phase: ProvisionPhase,
    pub parallelism: Parallelism,
}

/// Fragment analog. Ordered / scalar fields only so JSON re-encode is stable.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TaskSpec {
    Sink {
        stream: TopicName,
        destination: SinkRef,
    },
    /// Runs the org's Batch workflows. It names no stream: the clock and the Lake
    /// streams it watches ride on `config_blob`, so an org SQL edit is a config
    /// change and a fingerprint bump, never a spec-shape change (P12.31 D-BS17).
    Batch,
    /// The only spec of a Lake-only org's `Provision` pipeline. Places nothing;
    /// it anchors the org's id block (PD-RW14).
    OrgStore { org: OrgId },
    /// Copies one Lake stream into its org-database relation. `relation` is the
    /// name step 6 stored; serving derives from it and `definition_version` (PD-RW10).
    Materialize {
        stream: TopicName,
        table_id: TableId,
        definition_version: i64,
        relation: SpecRelation,
    },
    /// The serving record of one Operational table, written after step 5's audit passes
    /// (P12.24 PD-RW15). Places nothing: its table pipeline settles without a job.
    Operational {
        table_id: TableId,
        definition_version: i64,
        relation: SpecRelation,
        /// The generation reads use (P12.38 PD4). `None`: no mirror is readable yet.
        #[serde(default)]
        mirror: Option<u32>,
        /// A pipeline syncs the table, so a write asks for its lock first (P12.48 ST6).
        #[serde(default)]
        synced: bool,
    },
    /// Reads one source stream's topic into one Parse table's relation (P12.2 PD10). The
    /// table, relation and org database ride on `input`, so a declaration edit is a config
    /// change, never a spec-shape change.
    Parse { stream: TopicName },
    /// The org's CDC relay (P12.38). Its `CdcConfig` rides on `input`, so a layout or
    /// generation change is a config change and a re-placement.
    Cdc { org: OrgId },
    /// One export of one Lake or Operational table to one `sinks` entry (P12.36 D-EG1).
    /// The binding rides on `input`, so a stream or layout change is a config change.
    Egress { table_id: TableId, sink: String },
}

/// A Postgres relation named in a [`TaskSpec::Materialize`] or [`TaskSpec::Operational`] row.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SpecRelation {
    pub schema: String,
    pub table: String,
}

/// Durable row behind one [`TaskSpec`]. `input` stays opaque `TEXT` for now.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TaskSpecRecord {
    pub spec_id: SpecId,
    pub pipeline_id: PipelineId,
    /// Natural key unique per [`PipelineId`]. `ReplacePipelineSpecs` reuses
    /// `spec_id` by this key (P1.4 L4); ids are never recycled after delete.
    pub spec_key: String,
    pub body: TaskSpec,
    pub parallelism: Option<Parallelism>,
    pub input: Option<String>,
}

/// One namespace's rows at one revision. `BTreeMap` for deterministic iteration.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NamespaceDoc {
    pub revision: Revision,
    pub pipelines: BTreeMap<PipelineId, Pipeline>,
    pub specs: BTreeMap<SpecId, TaskSpecRecord>,
    pub partition_bindings: BTreeMap<SpecId, Vec<PartitionId>>,
}

/// Whole-store point-in-time view. Immutable for the duration of a render pass.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DesiredState {
    namespaces: BTreeMap<Namespace, Arc<NamespaceDoc>>,
    /// Store-wide, keyed by first id: the check crosses orgs and rows outlive pipelines.
    reservations: Arc<BTreeMap<PipelineId, PipelineReservation>>,
}

/// Pipeline ids handed out to one namespace; a table's single id carries its `table_id`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PipelineReservation {
    pub first: PipelineId,
    pub last: PipelineId,
    pub ns: Namespace,
    pub table_id: Option<TableId>,
    /// `Some` only with `table_id`: an egress reservation of that table to that `sinks` entry.
    pub sink: Option<String>,
}

impl DesiredState {
    pub fn namespace(&self, ns: &Namespace) -> Option<&Arc<NamespaceDoc>> {
        self.namespaces.get(ns)
    }

    pub fn namespaces(&self) -> impl Iterator<Item = (&Namespace, &Arc<NamespaceDoc>)> {
        self.namespaces.iter()
    }

    /// Every reservation, in first-id order.
    pub fn reservations(&self) -> impl Iterator<Item = &PipelineReservation> {
        self.reservations.values()
    }

    /// The table's own reservation, never an egress one.
    pub fn reservation_of(&self, table_id: &TableId) -> Option<&PipelineReservation> {
        self.reservations.values().find(|reservation| {
            reservation.table_id.as_ref() == Some(table_id) && reservation.sink.is_none()
        })
    }

    /// The egress reservation of `table_id` to the `sinks` entry `sink`.
    pub fn egress_reservation_of(
        &self,
        table_id: &TableId,
        sink: &str,
    ) -> Option<&PipelineReservation> {
        self.reservations.values().find(|reservation| {
            reservation.table_id.as_ref() == Some(table_id)
                && reservation.sink.as_deref() == Some(sink)
        })
    }

    /// The reservation whose range holds `id`.
    pub(crate) fn reservation_covering(&self, id: PipelineId) -> Option<&PipelineReservation> {
        self.reservations
            .range(..=id)
            .next_back()
            .map(|(_, reservation)| reservation)
            .filter(|reservation| reservation.last >= id)
    }

    /// Highest pipeline or reserved id in any namespace; 0 when none.
    pub(crate) fn highest_id(&self) -> u32 {
        let pipelines = self
            .namespaces
            .values()
            .filter_map(|doc| doc.pipelines.keys().next_back());
        let reserved = self.reservations.values().map(|r| &r.last);
        pipelines
            .chain(reserved)
            .map(|id| id.get())
            .max()
            .unwrap_or(0)
    }

    /// New snapshot after one namespace commits — does not mutate `self`.
    #[must_use]
    pub fn with_namespace(&self, ns: Namespace, doc: NamespaceDoc) -> Self {
        let mut namespaces = self.namespaces.clone();
        namespaces.insert(ns, Arc::new(doc));
        Self {
            namespaces,
            reservations: Arc::clone(&self.reservations),
        }
    }

    /// [`Self::with_namespace`] plus the row that commit inserted, if any.
    #[must_use]
    pub(crate) fn with_commit(
        &self,
        ns: Namespace,
        doc: NamespaceDoc,
        inserted: Option<PipelineReservation>,
    ) -> Self {
        let mut next = self.with_namespace(ns, doc);
        if let Some(reservation) = inserted {
            let mut reservations = (*next.reservations).clone();
            reservations.insert(reservation.first, reservation);
            next.reservations = Arc::new(reservations);
        }
        next
    }

    /// Replace the store-wide reservation map, as the load does.
    #[must_use]
    pub(crate) fn with_reservations(
        mut self,
        rows: impl IntoIterator<Item = PipelineReservation>,
    ) -> Self {
        self.reservations = Arc::new(rows.into_iter().map(|r| (r.first, r)).collect());
        self
    }
}

impl FromIterator<(Namespace, Arc<NamespaceDoc>)> for DesiredState {
    fn from_iter<I: IntoIterator<Item = (Namespace, Arc<NamespaceDoc>)>>(iter: I) -> Self {
        Self {
            namespaces: iter.into_iter().collect(),
            reservations: Arc::default(),
        }
    }
}

/// What a [`JobSpecMutation::ReservePipelineIds`] asks for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reserve {
    /// `width` consecutive ids, no `table_id`.
    Run(NonZeroU32),
    /// One id for one table, forever.
    Table(TableId),
    /// One id for one (table, `sinks` entry) export, forever (P12.36 D-EG1).
    Egress { table: TableId, sink: String },
}

/// Sole write surface for [`JobSpecStore`](crate::JobSpecStore)::apply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobSpecMutation {
    CreatePipeline {
        pipeline: Pipeline,
        specs: Vec<TaskSpecRecord>,
    },
    /// Replace the specs of an existing pipeline.
    ///
    /// When the pipeline is [`ProvisionPhase::Ready`] or
    /// [`ProvisionPhase::Failed`], the same apply moves it to
    /// [`ProvisionPhase::Provisioning`] so a config change is a new plan.
    /// Already-`Provisioning` and `Pending` pipelines keep their phase.
    ReplacePipelineSpecs {
        pipeline_id: PipelineId,
        specs: Vec<TaskSpecRecord>,
    },
    DeletePipeline {
        pipeline_id: PipelineId,
    },
    SetProvisionPhase {
        pipeline_id: PipelineId,
        phase: ProvisionPhase,
    },
    SetPartitionBinding {
        spec_id: SpecId,
        partitions: Vec<PartitionId>,
    },
    /// Hand out pipeline ids (P1.2 §7.1). `Committed.reserved` is the first id.
    ReservePipelineIds(Reserve),
}

#[cfg(test)]
mod tests {
    use super::ProvisionPhase::*;
    use super::*;

    #[test]
    fn pipeline_id_converts_losslessly_to_scope_id() {
        let pipeline_id = PipelineId::new(42);
        let scope_id: ScopeId = pipeline_id.into();
        assert_eq!(scope_id.get(), 42);
    }

    #[test]
    fn revision_next_increments_by_one() {
        assert_eq!(Revision::new(0).next(), Revision::new(1));
    }

    #[test]
    fn cluster_round_trips_through_key() {
        assert_eq!(
            Namespace::parse(&Namespace::Cluster.as_key()),
            Some(Namespace::Cluster)
        );
    }

    #[test]
    fn org_round_trips_through_key() {
        let ns = Namespace::Org(OrgId::new("acme"));
        assert_eq!(Namespace::parse(&ns.as_key()), Some(ns));
    }

    #[test]
    fn parse_rejects_unknown_keys() {
        assert_eq!(Namespace::parse(""), None);
        assert_eq!(Namespace::parse("Cluster"), None);
        assert_eq!(Namespace::parse("org"), None);
    }

    const ALL_PHASES: [ProvisionPhase; 4] = [Pending, Provisioning, Ready, Failed];
    const LEGAL_EDGES: [(ProvisionPhase, ProvisionPhase); 6] = [
        (Pending, Provisioning),
        (Provisioning, Ready),
        (Provisioning, Failed),
        (Failed, Provisioning),
        (Ready, Provisioning),
        (Ready, Failed),
    ];

    #[test]
    fn diagram_edges_are_legal() {
        for (from, to) in LEGAL_EDGES {
            assert!(
                from.can_transition_to(to),
                "{from:?} -> {to:?} should be legal"
            );
        }
    }

    #[test]
    fn everything_else_is_illegal() {
        for from in ALL_PHASES {
            for to in ALL_PHASES {
                let expected = LEGAL_EDGES.contains(&(from, to));
                assert_eq!(
                    from.can_transition_to(to),
                    expected,
                    "{from:?} -> {to:?} legality mismatch"
                );
            }
        }
    }

    #[test]
    fn no_phase_transitions_to_itself() {
        for phase in ALL_PHASES {
            assert!(!phase.can_transition_to(phase), "{phase:?} self-loop");
        }
    }

    #[test]
    fn pending_only_advances_to_provisioning() {
        assert!(!Pending.can_transition_to(Ready));
        assert!(!Pending.can_transition_to(Failed));
    }

    #[test]
    fn ready_can_go_directly_to_failed() {
        assert!(Ready.can_transition_to(Failed));
    }

    #[test]
    fn failed_cannot_go_directly_to_ready() {
        assert!(!Failed.can_transition_to(Ready));
    }

    #[test]
    fn phase_as_str_round_trips_through_parse() {
        for phase in ALL_PHASES {
            assert_eq!(ProvisionPhase::parse(phase.as_str()), Some(phase));
        }
    }

    #[test]
    fn phase_parse_rejects_unknown_strings() {
        assert_eq!(ProvisionPhase::parse("PENDING"), None);
        assert_eq!(ProvisionPhase::parse("bogus"), None);
    }

    #[test]
    fn pipeline_kind_as_str_round_trips_through_parse() {
        for kind in [
            PipelineKind::Provision,
            PipelineKind::Sink,
            PipelineKind::Batch,
            PipelineKind::Materialize,
            PipelineKind::Cdc,
            PipelineKind::Egress,
        ] {
            assert_eq!(PipelineKind::parse(kind.as_str()), Some(kind));
        }
    }

    #[test]
    fn pipeline_kind_parse_rejects_unknown_strings() {
        assert_eq!(PipelineKind::parse("ingest"), None);
        assert_eq!(PipelineKind::parse("INGEST"), None);
        assert_eq!(PipelineKind::parse("bogus"), None);
    }

    #[test]
    fn task_spec_rejects_retired_ingest_tag() {
        let json =
            r#"{"Ingest":{"topic":"acme.orders","parser":"json","produce_to":"{org}.{event_id}"}}"#;
        let err = serde_json::from_str::<TaskSpec>(json).unwrap_err();
        assert!(
            err.to_string().contains("unknown variant"),
            "stored Ingest JSON is not migrated: {err}"
        );
    }

    #[test]
    fn task_spec_batch_json_discriminant_is_variant_name() {
        let json = serde_json::to_string(&TaskSpec::Batch).unwrap();
        assert_eq!(json, "\"Batch\"");
        assert_eq!(
            serde_json::from_str::<TaskSpec>(&json).unwrap(),
            TaskSpec::Batch
        );
    }

    #[test]
    fn waiting_place_a_stored_operational_spec_without_synced_reads_as_false() {
        let stored = r#"{"Operational":{"table_id":"00000000-0000-0000-0000-000000000000",
            "definition_version":1,"relation":{"schema":"public","table":"orders"}}}"#;
        let spec: TaskSpec = serde_json::from_str(stored).unwrap();
        assert!(matches!(spec, TaskSpec::Operational { synced: false, .. }));
    }

    #[test]
    fn task_spec_batch_with_a_stored_topic_key_fails_decode() {
        let json = r#"{"Batch":{"topic":"acme.trigger.batch.workflow"}}"#;
        assert!(serde_json::from_str::<TaskSpec>(json).is_err());
    }

    #[test]
    fn parallelism_canonical_json_round_trips() {
        let singleton = serde_json::to_string(&Parallelism::Singleton).unwrap();
        assert_eq!(
            serde_json::from_str::<Parallelism>(&singleton).unwrap(),
            Parallelism::Singleton
        );

        let partitioned = Parallelism::Partitioned(NonZeroU32::new(4).unwrap());
        let encoded = serde_json::to_string(&partitioned).unwrap();
        assert_eq!(
            serde_json::from_str::<Parallelism>(&encoded).unwrap(),
            partitioned
        );
    }
}
