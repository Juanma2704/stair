// SPDX-License-Identifier: Apache-2.0
//! Org-database provisioner, steps 1 to 7 (P12.24 § 1.5, § 4.1; D-RW12 to D-RW16).

// shortcut: interim provisioner under a P7.16 exception (D-RW16); successor is P7.16's Generations and steps slice.

// The `live_provision` test target compiles this module without the org service.
#[cfg_attr(test, allow(dead_code))]
pub(crate) mod app_objects;
pub(crate) mod files;
pub(crate) mod functions;
pub(crate) mod preflight;
pub(crate) mod roles;
pub(crate) mod run_log;
pub(crate) mod steps;

use std::collections::BTreeMap;
use std::num::NonZeroU16;
use std::time::Instant;

use stair_bridge::provision::IndexDdl;
use stair_bridge::synced::SyncShape;
use stair_bridge::{LakeLogKind, LakeTableRef, WriteError};
use stair_catalog::{
    FrozenColumn, FrozenSchema, OrgId, PartitionId, PgRelation, TableId, TopicName,
};
use stair_codec::LakeLayout;
use stair_log::{LogProvision, StreamId};
use stair_org::names::Dataset;

use crate::config::OrgDbAdmin;
pub(crate) use run_log::RunLogKind;

/// One Stair Table of the document, from `org::declare::declare_tables`.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct DeclaredTable {
    pub name: String,
    pub table_id: TableId,
    pub definition_version: i64,
    pub kind: DeclaredKind,
    /// The entry's `indexes`; step 5 adds them to an Operational relation (P14.2 PD4).
    pub indexes: Vec<IndexDdl>,
    /// The entry's dataset, `default` when it names none (P13.6 D2).
    pub dataset: Dataset,
    /// The entry named its dataset with the old spelling `schema` (P13.6 PD30).
    pub old_spelling: bool,
}

/// Program § 1.5 fixes this shape: the schema stays inline.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum DeclaredKind {
    /// Step 5 (PD-RW15). `relation` is the name the catalog body holds.
    Operational {
        schema: FrozenSchema,
        relation: PgRelation,
        /// The store that step 5 sets up: `Some` for an entry with `from` (P12.48 ST14).
        synced: Option<SyncShape>,
    },
    Lake {
        stream: TopicName,
        schema: FrozenSchema,
        partitions: NonZeroU16,
        max_message_bytes: i32,
        log: LakeLogKind,
        /// The partition `ColumnId` stored in the catalog body (P12.37 PD8).
        partition: Option<u32>,
    },
}

/// The live columns of `schema` at its own version, in id order: the columns the
/// relation holds, the binding names and the key resolve against.
pub(crate) fn live_columns(schema: &FrozenSchema) -> Vec<&FrozenColumn> {
    let mut live: Vec<_> = schema
        .columns
        .iter()
        .filter(|column| {
            column.added_in <= schema.schema_version
                && column
                    .dropped_in
                    .is_none_or(|dropped| dropped > schema.schema_version)
        })
        .collect();
    live.sort_by_key(|column| column.id);
    live
}

/// What the org's CDC relay adds to the apply (P12.38): its role in step 2, its progress tables
/// in step 3, the publication, replica identity and CHECKs in step 5.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct CdcPlan {
    /// The relay login-with-replication role (D-RW13).
    pub relay: String,
    /// The org's main publication, for keyed tables (CDC-L5, D-CDC15).
    pub main_publication: String,
    /// The org's insert publication, for keyless tables (D-CDC14).
    pub insert_publication: String,
    /// Each Operational table's current CDC stream, ensured before step 5 runs for it.
    pub streams: BTreeMap<TableId, StreamId>,
    /// The record limit a CDC stream is created with, in bytes.
    pub max_message_bytes: i32,
}

/// The tables of one org apply, in declared order.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct OrgPlan {
    pub org: OrgId,
    pub tables: Vec<DeclaredTable>,
    /// `Some` when the deployment runs CDC and the org declares an Operational table.
    pub cdc: Option<CdcPlan>,
    /// The org exports to the integration layer, so it needs the egress progress role (P12.36 A-EG3).
    pub egress: bool,
    /// The ids of the document's batch workflow outputs; the kernel's `output` holds exactly
    /// these after step 5 (PD8).
    pub outputs: Vec<[u8; 16]>,
    /// `user:<id>` of the creator of a new project: step 5 writes its `admin` row (P17.2 PD17).
    /// Every other apply sets `None`.
    pub first_admin: Option<String>,
    /// The org record's runtime principal when the record names an app and a non-empty runtime,
    /// whoever applies: step 5 grants it each new output (D9, PD16).
    pub output_grant: Option<String>,
}

/// What steps 6 and 7 left and audited for one Lake table.
#[derive(Debug)]
pub(crate) struct Provisioned {
    /// The name in the table's `table_binding` row, inserted or found.
    pub relation: PgRelation,
    /// The layout step 7 built and audited the relation against.
    pub layout: LakeLayout,
    /// Partitions from `describe` after `ensure` (PD11).
    pub partitions: Vec<PartitionId>,
    /// The Iceberg table in the org's Lakekeeper namespace (P12.37 PD3).
    pub table: LakeTableRef,
    /// The partition `ColumnId`, fixed at create (P12.37 PD8).
    pub partition: Option<u32>,
}

/// One table's result. Never persisted (D-RW16 rule 4).
#[derive(Debug)]
pub(crate) enum TableOutcome {
    Ready(Provisioned),
    /// Step 5 passed. `relation` is the name in the table's `table_binding` row, and `synced`
    /// whether the table has a row of a synced table (P12.48).
    OperationalReady {
        relation: PgRelation,
        synced: bool,
    },
    Deferred {
        condition: &'static str,
    },
    NotReached,
}

/// Implemented by the org apply (§ 4.2).
pub(crate) trait TablePublisher {
    /// Called once per table, as soon as that table's steps end. Returns
    /// before the next table starts.
    async fn table_done(
        &mut self,
        table: &DeclaredTable,
        outcome: &TableOutcome,
    ) -> Result<(), PublishFailed>;

    /// Publishes the log pipeline. A failure is a warning, never an apply failure (P21.1 D1).
    async fn run_log_done(&mut self, kind: RunLogKind);
}

/// The publisher keeps the cause; `apply_org` only stops.
#[derive(Debug)]
pub(crate) struct PublishFailed;

#[derive(Debug)]
pub(crate) enum OrgFailure {
    /// A transient error in steps 1 to 4. No table step ran.
    Transient(WriteError),
    /// Steps 1 to 4 found a state they refuse. `object` names it.
    Permanent {
        object: String,
        reason: &'static str,
    },
    /// The enable-time preflight or the relay role check refused CDC. No table pipeline is
    /// retired: the refusal says CDC cannot start, not that an org table is wrong.
    Refused { reason: String },
    /// `table_done` failed. No later table was reported.
    Publish,
    /// `until` passed at a step boundary; no further step started.
    Deadline,
    /// PA-RC10: a `Live` table's binding holds a committed retirement cut. No
    /// work ran for it.
    Cut(TableId),
    /// Postgres refused a function of the function step (P12.32 D-SF4). `message` is the
    /// server's own text about the author's SQL.
    Function { name: String, message: String },
    /// Step 5, the function step or `reconcile` did not get a lock in time, or lost a deadlock
    /// over one (P12.48 PD10). The apply asks again. `relation` is the Postgres name of what was
    /// asked for.
    Busy { relation: String },
    /// A table with `from` is not ready to be synced, so the document stays as it was
    /// (P12.48 ST14). Sending the same document again goes on from where this apply stopped.
    NotReady { table: String, condition: String },
}

/// The condition of [`OrgFailure::NotReady`] when no table step reached a verdict.
const NOT_REACHED: &str = "the org database did not answer";

/// Where a test stops an apply inside one of this module's own steps, as a controller that dies
/// there would (P12.48 ticket 10). The other steps are stopped at their callers.
#[cfg(test)]
pub(crate) mod stop_at {
    use std::sync::Mutex;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub(crate) enum Point {
        /// The relation and its store are committed; no row is marked.
        Prepared,
        /// The triggers, the store and the row of one table are gone.
        TakenDown,
        /// P13.13 E1: the server's databases are checked; no password is stored yet.
        LoginChecked,
        /// E1: the password is stored; the login does not sign in.
        LoginStored,
        /// E2: the new password is stored; the login is as it was.
        PasswordStored,
        /// E2: the login is closed; its connections are open.
        LoginClosed,
        /// E2: the old connections are gone; the login is closed.
        ConnectionsEnded,
    }

    static ARMED: Mutex<Vec<(String, Point)>> = Mutex::new(Vec::new());

    /// The next apply of the org database `database` that comes to `point` stops there.
    pub(crate) fn arm(database: &str, point: Point) {
        ARMED.lock().unwrap().push((database.to_owned(), point));
    }

    /// Whether an armed stop is here. It stops once.
    pub(crate) fn hit(database: &str, point: Point) -> bool {
        let mut armed = ARMED.lock().unwrap();
        let found = armed
            .iter()
            .position(|(name, at)| name == database && *at == point);
        found.map(|index| armed.remove(index)).is_some()
    }
}

impl OrgFailure {
    /// A failed statement of a step that asks for its locks briefly: [`Self::Busy`] when a
    /// lock of `relation` did not come, else as every org-database step.
    pub(crate) fn of_locking(relation: &str, err: WriteError) -> Self {
        if err.is_lock_busy() {
            return Self::Busy {
                relation: relation.to_owned(),
            };
        }
        crate::install::InstallError::from_write(relation, err).into()
    }
}

impl From<crate::install::InstallError> for OrgFailure {
    fn from(err: crate::install::InstallError) -> Self {
        use crate::install::InstallError;
        match err {
            InstallError::Transient(err) => Self::Transient(err),
            InstallError::Permanent { object, reason } => Self::Permanent { object, reason },
        }
    }
}

/// The condition a Lake table is deferred with when the org's namespace or grants are missing.
pub(crate) const LAKEKEEPER_GRANTS: &str = "lakekeeper grants";

/// The deferral a failed namespace or grant step puts on a table: Lake tables only, so an
/// Operational table never waits on Lakekeeper.
fn lake_deferral(is_lake: bool, grants: &Result<(), &'static str>) -> Option<&'static str> {
    match grants {
        Err(condition) if is_lake => Some(condition),
        _ => None,
    }
}

/// The org's Lakekeeper namespace and grants (P12.37 PD9).
#[async_trait::async_trait]
pub(crate) trait LakeNamespaces: Send + Sync {
    /// Creates the org's namespace, then grants its writer and reader. Idempotent. `Err` is
    /// the condition the org's Lake tables defer with; the next apply retries.
    async fn ensure(&self, org: &OrgId) -> Result<(), &'static str>;
}

/// Publishes the log that [`run_log::run_log`] created. A failed step, or a Lake log without its
/// namespace grants, is a warning: the apply succeeds and the next one retries.
async fn publish_run_log<P: TablePublisher>(
    org: &OrgId,
    created: Result<RunLogKind, OrgFailure>,
    grants: &Result<(), &'static str>,
    publisher: &mut P,
) {
    let org = org.as_str();
    match created {
        Ok(kind) => match lake_deferral(kind == RunLogKind::Lake, grants) {
            None => publisher.run_log_done(kind).await,
            Some(condition) => tracing::warn!(org, condition, "execution log deferred"),
        },
        Err(OrgFailure::Transient(err)) => {
            tracing::warn!(
                org,
                error = err.redacted_message(),
                "execution log deferred"
            );
        }
        Err(failure) => tracing::warn!(org, ?failure, "execution log deferred"),
    }
}

/// Runs steps 1 to 4, then reports each table in declared order. The caller
/// runs it when the document declares a table in any section (D-RW12 rule 1), so
/// a Batch-only document gets its org database with no table to report. `until`
/// is checked only between steps. The Lakekeeper admin comes from `STAIR_ICEBERG_*`.
///
/// # Errors
///
/// [`OrgFailure`] as documented on each variant.
pub(crate) async fn apply_org<P: TablePublisher>(
    plan: &OrgPlan,
    pg: &OrgDbAdmin,
    provision: &dyn LogProvision,
    lake_engine: bool,
    until: Instant,
    publisher: &mut P,
) -> Result<(), OrgFailure> {
    let lakekeeper = steps::Lakekeeper {
        grant: !pg.deployment.anonymous_catalog(),
    };
    apply_org_with(
        plan,
        pg,
        provision,
        &lakekeeper,
        lake_engine,
        until,
        publisher,
    )
    .await
}

/// [`apply_org`] with the Lakekeeper side injected. The namespace and grants are ensured once,
/// after steps 1 to 4, when the Lake engine is on or the plan holds a Lake table; a failure defers
/// every Lake table with [`LAKEKEEPER_GRANTS`] and leaves Operational tables alone. The execution
/// log follows the tables (P21.1).
///
/// # Errors
///
/// [`OrgFailure`] as documented on each variant.
pub(crate) async fn apply_org_with<P: TablePublisher>(
    plan: &OrgPlan,
    pg: &OrgDbAdmin,
    provision: &dyn LogProvision,
    lakekeeper: &dyn LakeNamespaces,
    lake_engine: bool,
    until: Instant,
    publisher: &mut P,
) -> Result<(), OrgFailure> {
    let org = steps::run(plan, pg, until).await?;
    // A CDC org's Operational mirror also lives in the org's Lakekeeper namespace.
    let needs_namespace = lake_engine
        || plan.cdc.is_some()
        || plan
            .tables
            .iter()
            .any(|table| matches!(table.kind, DeclaredKind::Lake { .. }));
    let grants = if needs_namespace {
        lakekeeper.ensure(&plan.org).await
    } else {
        Ok(())
    };
    for table in &plan.tables {
        let outcome = match &table.kind {
            DeclaredKind::Operational {
                schema,
                relation,
                synced,
            } => {
                let cdc = plan.cdc.as_ref();
                let stream = cdc.and_then(|cdc| cdc.streams.get(&table.table_id));
                let ensured = match stream {
                    Some(stream) => {
                        let limit = plan.cdc.as_ref().map_or(1, |cdc| cdc.max_message_bytes);
                        steps::ensure_cdc_stream(provision, stream, limit).await
                    }
                    None => Ok(()),
                };
                match ensured {
                    Err(outcome) => outcome,
                    Ok(()) => {
                        let operational = steps::OperationalTable {
                            table_id: table.table_id,
                            definition_version: table.definition_version,
                            schema,
                            relation,
                            table_name: &table.name,
                            indexes: &table.indexes,
                            cdc,
                            synced: synced.as_ref(),
                        };
                        steps::operational_table(&org, pg, &operational, until).await?
                    }
                }
            }
            DeclaredKind::Lake { .. } if lake_deferral(true, &grants).is_some() => {
                TableOutcome::Deferred {
                    condition: LAKEKEEPER_GRANTS,
                }
            }
            DeclaredKind::Lake {
                stream,
                schema,
                partitions,
                max_message_bytes,
                log: _,
                partition,
            } => {
                let lake = steps::LakeTable {
                    table_id: table.table_id,
                    definition_version: table.definition_version,
                    stream,
                    schema,
                    partitions: *partitions,
                    max_message_bytes: *max_message_bytes,
                    partition: *partition,
                };
                steps::lake_table(&org, pg, provision, &lake, until).await?
            }
        };
        // E1: the apply ends here, before the document changes. The table is not published,
        // so its records stay as they are.
        if let DeclaredKind::Operational {
            synced: Some(_), ..
        } = &table.kind
            && !matches!(outcome, TableOutcome::OperationalReady { .. })
        {
            let condition = match outcome {
                TableOutcome::Deferred { condition } => condition,
                _ => NOT_REACHED,
            };
            return Err(OrgFailure::NotReady {
                table: table.name.clone(),
                condition: condition.to_owned(),
            });
        }
        publisher
            .table_done(table, &outcome)
            .await
            .map_err(|PublishFailed| OrgFailure::Publish)?;
    }
    let created = run_log::run_log(&org, pg, provision, lake_engine, until).await;
    publish_run_log(&plan.org, created, &grants, publisher).await;
    Ok(())
}

#[cfg(test)]
mod run_log_publish_tests {
    use super::*;

    #[derive(Default)]
    struct Published(Vec<RunLogKind>);

    impl TablePublisher for Published {
        async fn table_done(
            &mut self,
            _: &DeclaredTable,
            _: &TableOutcome,
        ) -> Result<(), PublishFailed> {
            Ok(())
        }

        async fn run_log_done(&mut self, kind: RunLogKind) {
            self.0.push(kind);
        }
    }

    #[tokio::test]
    async fn runlog_a_failed_step_or_a_lake_log_without_grants_publishes_nothing() {
        let org = OrgId::new("acme".to_owned());
        let (granted, refused) = (Ok(()), Err(LAKEKEEPER_GRANTS));
        let mut published = Published::default();

        let failed = Err(OrgFailure::Permanent {
            object: "stair_meta.run_log".to_owned(),
            reason: "table step refused",
        });
        publish_run_log(&org, failed, &granted, &mut published).await;
        publish_run_log(&org, Ok(RunLogKind::Lake), &refused, &mut published).await;
        assert!(published.0.is_empty());

        publish_run_log(&org, Ok(RunLogKind::Operational), &refused, &mut published).await;
        publish_run_log(&org, Ok(RunLogKind::Lake), &granted, &mut published).await;
        assert_eq!(published.0, [RunLogKind::Operational, RunLogKind::Lake]);
    }
}

#[cfg(test)]
mod lake_ns_tests {
    use super::*;

    #[test]
    fn lake_ns_a_failed_grant_defers_lake_tables_and_never_operational_ones() {
        let failed = Err(LAKEKEEPER_GRANTS);

        assert_eq!(lake_deferral(true, &failed), Some("lakekeeper grants"));
        assert_eq!(lake_deferral(false, &failed), None);
        assert_eq!(lake_deferral(true, &Ok(())), None);
    }
}
