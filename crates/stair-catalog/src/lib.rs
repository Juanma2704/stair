// SPDX-License-Identifier: Apache-2.0
//! Stair desired-state catalog: durable object model, [`JobSpecStore`]
//! contract, and SQL-backed [`SqlJobSpecStore`] (SQLite / Postgres).
//!
//! See `impl/phases/phase-1/PHASE1_P1.2_CATALOG.md`. No type here is named `Catalog`
//! — that word already means RisingWave's system catalog and the Iceberg REST
//! catalog. The whole-store snapshot is [`DesiredState`].

mod access_token;
mod applied;
mod backend;
mod catalog_url;
mod credentials;
mod db;
mod deploy;
mod error;
#[cfg(test)]
mod fixtures;
mod ids;
mod instance;
mod load;
mod mapping;
mod model;
mod org_document;
mod org_record;
mod plan;
mod postgres;
mod schema;
mod sql_store;
mod sqlite;
mod store;
mod table;
mod usage;

pub use access_token::{AccessTokenRow, AccessTokenStore};
pub use applied::{AppliedPlanError, AppliedPlanStore};
pub use catalog_url::{CatalogScheme, CatalogUrl, CatalogUrlError};
pub use credentials::{
    CredentialError, CredentialStore, DatabaseLoginRow, QueryTokenRow, RoleKind, RoleRow,
    ServiceTokenRow, TokenKind,
};
pub use db::{Hold, LostReason, StoreError, StoreOptions};
pub use deploy::{Creation, DeployId, DeployRecord, DeployResult, DeployState, Deploys};
pub use error::{ApplyError, BackendError, Committed};
pub use ids::{
    AttemptId, BaselineToken, ChangeId, DeclarationKey, DefinitionVersion, Digest, LabelSlot,
    LrKind, ObligationId, ProposalId, Refusal, SchemaVersion, TableId, Version,
};
pub use instance::{BindOutcome, InstanceBinding};
pub use model::{
    DesiredState, JobSpecMutation, Namespace, NamespaceDoc, Parallelism, PartitionId, Pipeline,
    PipelineId, PipelineKind, PipelineReservation, ProvisionPhase, Reserve, Revision, SinkRef,
    SpecId, SpecRelation, TaskSpec, TaskSpecRecord,
};
pub use org_document::{OrgDocumentError, OrgDocuments, StoredOrgDocument, org_document_revision};
pub use org_record::{AppRecord, Limits, OrgRecord, OrgRecords, Reserved, RetiredView, RuntimeKey};
pub use schema::{
    ColdProjection, ColumnDecl, ColumnId, ColumnLabel, DeclaredSchema, DerivationOrigin,
    DerivationRoute, EngineVersion, EvidenceRef, FORMAT_V1, FrozenColumn, FrozenSchema, FrozenType,
    InitialSchema, ParsePresence, PartitionSpec, RowClass, SchemaDefect, SchemaReadError,
    TableMeta, TablePlacement, TemporalSchemaRef,
};
pub use sql_store::SqlJobSpecStore;
pub use stair_bridge::{
    BatchConfig, ColumnName, KafkaConnect, KeyColumns, KeyEncode, LoopCadence, LoopColdStart,
    ObjectName, OrgId, ProvisionAction, ProvisionConfig, ProvisionPlan, ProvisionStep,
    RwObjectSpec, SchemaName, SecretName, SecretRef, SinkConfig, TopicName, WriteMode,
};
pub use store::{CatalogStoreBackend, JobSpecStore};
pub use table::records::{
    DefinitionRow, LabelRow, LabelState, PublishedBinding, RefTarget, TypedRef, TypedRefKind,
};
pub use table::{
    Abandon, Alter, BODY_VERSION, Define, Dependent, LabelHold, LakeIsolation, LakeProducer,
    ListPage, PgRelation, Physical, Publish, ReserveTable, Retire, StairTable, Step, TableCatalog,
    TableDefinitionBody, TableIdentity, TableKind, TableListing, TableLookup, TableReadError,
    TableSelection, TableState, TableWriter,
};
pub use usage::{
    CloseOutcome, HourRow, InsertReport, Month, StoredEvent, USAGE_MIGRATOR, UsageError, UsagePool,
    UsageQuery, UsageStore, open_usage,
};
