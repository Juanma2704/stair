// SPDX-License-Identifier: Apache-2.0
//! Steps 1 to 4 and 6 of the org apply (P12.24 § 4.1). Each step observes, then
//! creates, then audits. An audit difference is refused, never repaired.

use std::num::{NonZeroU16, NonZeroU32};
use std::time::Instant;

use stair_bridge::app_login::{self, AppLogin};
use stair_bridge::provision::{
    BindingRow, ColumnDdl, IndexDdl, OrgRoles, PUBLISH_INSERT, PUBLISH_MAIN,
    PgRelation as RelationName, UNMARKED_DATABASE, audit_database, audit_meta, audit_roles,
    audit_schema, audit_synced_relation, observe_binding, observe_binding_retired,
    observe_cdc_checks, observe_column_count, observe_database, observe_egress_role,
    observe_publication, observe_published, observe_reader_group, observe_relation,
    observe_relay_role, observe_schema, render_add_columns, render_binding_delete,
    render_binding_insert, render_binding_retire, render_binding_version, render_cdc_checks,
    render_cdc_meta, render_cdc_off, render_drop_database, render_egress_meta, render_indexes,
    render_key_index_purge, render_meta, render_operational_relation, render_operational_revoke,
    render_org_database, render_org_database_from_template0, render_org_grants, render_org_marker,
    render_publication_with, render_publish_keyless_relation, render_publish_relation,
    render_reader_group, render_relation_drop, render_relay_drop, render_rename_database,
    render_reset_role, render_set_writer_role,
};
use stair_bridge::synced::{self, LockFor, Owner, Phase, SyncColumn, SyncShape, SyncedRow};
use stair_bridge::table_sql::{Param, Statement};
use stair_bridge::{
    CatalogName, ColumnName, IcebergAuth, IcebergCatalog, IcebergConfig, IcebergError,
    NamespaceIdent, ObjectName, PgConfig, PgSchema, PgSession, PrincipalId, RetryHint, S3Keys,
    S3Storage, Secret, SecretName, SecretRef, SecretSource, WriteError, is_plain_identifier,
    parse_namespace,
};
use stair_catalog::{FrozenSchema, OrgId, PartitionId, PgRelation, RoleKind, TableId, TopicName};
use stair_log::{LogProvision, ProvisionError, StreamId, StreamSpec};

use super::app_objects;
use super::roles::{drop_org_then_rows, drop_role_then_row, reconcile_roles};
use super::{CdcPlan, OrgFailure, OrgPlan, Provisioned, TableOutcome, live_columns};
use crate::config::{OrgDbAdmin, PasswordMode};
use crate::credentials::Credentials;
use crate::install::{InstallError, OrgInstallHook, OrgInstallPlan};
use crate::names::storage::{
    PublicationKind, cdc_publication, cdc_slot, egress_role, lake_principals,
    lake_table as lake_ref, org_database, org_marker, org_roles, relay_role, writer_schema,
};
use crate::table::layout::lake_layout;

const PROVISION_LOCK: &str = "SELECT pg_advisory_lock(hashtext('stair_provision'))";
const PROVISION_UNLOCK: &str = "SELECT pg_advisory_unlock(hashtext('stair_provision'))";
const OWNED_DATABASE: &str = "SELECT 'owned' FROM pg_catalog.pg_database \
WHERE datname = $1::text AND pg_catalog.pg_get_userbyid(datdba) = $2::text";
const META_LOCK: &str = "SELECT pg_advisory_xact_lock(hashtext('stair_meta'))";
const ROLE_EXISTS: &str = "42710";
const UNIQUE_VIOLATION: &str = "23505";
const CHECK_VIOLATION: &str = "23514";

pub(super) struct OrgNames {
    pub(super) database: String,
    marker: String,
    schema: PgSchema,
    pub(super) roles: OrgRoles,
}

pub(super) fn fail(object: &str, err: WriteError) -> OrgFailure {
    InstallError::from_write(object, err).into()
}

pub(super) fn permanent(object: &str, reason: &'static str) -> OrgFailure {
    OrgFailure::Permanent {
        object: object.to_owned(),
        reason,
    }
}

/// What steps 1 to 4 leave for the table steps.
pub(super) struct OrgReady {
    pub(super) org: OrgId,
    pub(super) names: OrgNames,
    pub(super) password: Secret<String>,
}

/// Steps 1 to 4. `Deadline` when `until` passed at a step boundary.
pub(super) async fn run(
    plan: &OrgPlan,
    pg: &OrgDbAdmin,
    until: Instant,
) -> Result<OrgReady, OrgFailure> {
    let names = OrgNames {
        database: org_database(&plan.org),
        marker: org_marker(&plan.org),
        schema: writer_schema(),
        roles: org_roles(&plan.org, &pg.user),
    };
    let creds = credentials(pg)?;
    let password = SecretSource::from_env()
        .resolve(&pg.password)
        .map_err(|_| permanent(pg.password.as_str(), "org database secret unreadable"))?;

    let mut admin = open(pg, &password, &pg.maintenance_database).await?;
    let first = step1_database(&mut admin, &names).await;
    admin.close().await;
    first?;
    past(until)?;

    let relay = plan.cdc.as_ref().map(|cdc| cdc.relay.as_str());
    let egress_name = egress_role(&plan.org);
    let mut org = open(pg, &password, &names.database).await?;
    let rest = async {
        // An egress role that exists stays audited, with its policies, after the org's last
        // The integration layer export goes: the row-level security is not undone on the way out.
        let egress_state = cell(&mut org, &observe_egress_role(&egress_name))
            .await
            .map_err(|err| fail(&egress_name, err))?;
        if egress_state == "foreign" {
            return Err(permanent(&egress_name, EGRESS_ROLE_FOREIGN));
        }
        let egress = (plan.egress || egress_state == "ours").then_some(egress_name.as_str());
        if relay.is_none() {
            drop_relay(&mut org, &plan.org, creds).await?;
        }
        // An org whose relay role is ours was enabled before; only a first enable is checked.
        if let Some(relay) = relay
            && cell(&mut org, &observe_relay_role(relay))
                .await
                .map_err(|err| fail(relay, err))?
                == "absent"
        {
            super::preflight::check(&mut org, &plan.org).await?;
        }
        step2_roles_and_grants(&mut org, &names, creds, &plan.org, relay, egress, pg).await?;
        if let Some(relay) = relay {
            ensure_relay_role(
                &mut org,
                creds,
                &plan.org,
                &names.roles.owner,
                relay,
                pg.password_mode,
            )
            .await?;
            let state = cell(&mut org, &observe_relay_role(relay))
                .await
                .map_err(|err| fail(relay, err))?;
            if let Some(refusal) = super::preflight::role_refusal(&state, relay) {
                return Err(refusal);
            }
        }
        if plan.egress {
            reconcile_roles(
                &mut org,
                creds,
                &plan.org,
                &names.roles.owner,
                &[RoleKind::Egress],
                pg.password_mode,
            )
            .await?;
        }
        past(until)?;
        steps3_and_4_meta(&mut org, &names, relay, egress).await?;
        past(until)?;
        let install = install_plan(plan, &names.roles);
        pg.install.install(&mut org, &install).await?;
        past(until)
    }
    .await;
    org.close().await;
    rest?;
    Ok(OrgReady {
        org: plan.org.clone(),
        names,
        password,
    })
}

/// What step 5 hands the install hook: the plan's outputs and its tables' datasets.
pub(crate) fn install_plan<'a>(plan: &'a OrgPlan, roles: &'a OrgRoles) -> OrgInstallPlan<'a> {
    OrgInstallPlan {
        roles,
        outputs: &plan.outputs,
        table_datasets: plan
            .tables
            .iter()
            .map(|table| {
                (
                    *table.table_id.0.as_bytes(),
                    table.dataset.as_str().to_owned(),
                )
            })
            .collect(),
        first_admin: plan.first_admin.as_deref(),
        output_grant: plan.output_grant.as_deref(),
    }
}

fn quoted_ident(name: &str) -> Result<String, OrgFailure> {
    if is_plain_identifier(name) {
        Ok(format!("\"{name}\""))
    } else {
        Err(permanent(name, "identifier refused"))
    }
}

/// The store and key the apply sets login roles from; a controller built without them refuses.
fn credentials(pg: &OrgDbAdmin) -> Result<&Credentials, OrgFailure> {
    pg.credentials
        .as_ref()
        .ok_or_else(|| permanent("credential store", "credential store not attached"))
}

/// The retirement cut (PA-RC8, PA-RC9): one org-database transaction that marks
/// the binding and moves the fence of its stream's progress rows. A binding with no
/// stream names an Operational relation, so the same transaction revokes the Table API
/// role's `INSERT`, `UPDATE` and `DELETE` on it (D-CT60). A synced one also loses the
/// writer's row rights, and its row turns `leaving`; its store stays until the purge
/// (P12.48 ST13). Its commit is the cut. A missing binding or relation, as for a table
/// never provisioned, writes nothing. A transient error, a held synced table among them,
/// leaves the catalog untouched for the caller to retry.
// The `live_provision` test target compiles this module without the org service.
#[cfg_attr(test, allow(dead_code))]
pub(crate) async fn retire_binding(
    pg: &OrgDbAdmin,
    org: &OrgId,
    table: TableId,
) -> Result<(), OrgFailure> {
    let database = org_database(org);
    let password = SecretSource::from_env()
        .resolve(&pg.password)
        .map_err(|_| permanent(pg.password.as_str(), "org database secret unreadable"))?;
    let mut session = open(pg, &password, &database).await?;
    let roles = org_roles(org, &pg.user);
    let cut = async {
        // The database login's view of the table, when it has one (P13.13 D3).
        let view = app_objects::view_of(&mut session, table)
            .await
            .map_err(|err| fail(&database, err))?;
        session.begin().await.map_err(|err| fail(&database, err))?;
        let cut = async {
            if let Some(label) = &view {
                let revoke = app_login::render_revoke_writes(&AppLogin::of(org), label)
                    .map_err(|err| fail(&database, err))?;
                session
                    .execute_statement(&revoke)
                    .await
                    .map_err(|err| fail(&database, err))?;
            }
            revoke_and_mark(&mut session, &database, &roles, *table.0.as_bytes()).await
        }
        .await;
        if cut.is_err() {
            let _ = session.rollback().await;
            return cut;
        }
        session.commit().await.map_err(|err| fail(&database, err))?;
        // After the cut, the rows that wait for the change log have nowhere to go.
        if view.is_some() {
            let delete = app_login::render_delete_saved_rows(*table.0.as_bytes());
            session
                .execute_statement(&delete)
                .await
                .map_err(|err| fail(&database, err))?;
        }
        Ok(())
    }
    .await;
    session.close().await;
    cut
}

/// Drops the binding's relation, when it names one, then deletes the table's key index rows, its
/// `table_binding` row and its kernel access rows (D3). A synced table first loses its triggers,
/// their functions, its store and its row (P12.48 ST13), in the same transaction, so a stopped
/// purge is done again from the start. The retire cut already tombstoned the log stream. No
/// binding row: the deletes still run, and they remove nothing but access rows.
// The `live_provision` test target compiles this module without the org service.
#[cfg_attr(test, allow(dead_code))]
pub(crate) async fn purge_binding(
    pg: &OrgDbAdmin,
    org: &OrgId,
    table: TableId,
) -> Result<(), OrgFailure> {
    let database = org_database(org);
    let password = SecretSource::from_env()
        .resolve(&pg.password)
        .map_err(|_| permanent(pg.password.as_str(), "org database secret unreadable"))?;
    let mut session = open(pg, &password, &database).await?;
    let roles = org_roles(org, &pg.user);
    let cleared = async {
        // The database login's view goes first: the stored table cannot be dropped under it.
        app_objects::drop_view_of(&mut session, table)
            .await
            .map_err(|err| fail(&database, err))?;
        let stored = cell(&mut session, &observe_binding(table.0.as_bytes()))
            .await
            .map_err(|err| fail(&database, err))?;
        let relation = match parse_binding(&stored) {
            Some((schema, relation, _)) if !schema.is_empty() && !relation.is_empty() => {
                Some(RelationName {
                    schema: PgSchema::new(schema).map_err(|err| fail(&database, err))?,
                    table: ObjectName::new(relation),
                })
            }
            _ => None,
        };
        session.begin().await.map_err(|err| fail(&database, err))?;
        let purged = drop_and_delete(
            &mut session,
            &database,
            &roles,
            relation.as_ref(),
            table,
            pg.install.as_ref(),
        )
        .await;
        if purged.is_err() {
            let _ = session.rollback().await;
            return purged;
        }
        session
            .commit()
            .await
            .map(drop)
            .map_err(|err| fail(&database, err))
    }
    .await;
    session.close().await;
    cleared
}

/// The purge's statements, in the caller's transaction.
async fn drop_and_delete(
    session: &mut PgSession,
    database: &str,
    roles: &OrgRoles,
    relation: Option<&RelationName>,
    table: TableId,
    hook: &dyn OrgInstallHook,
) -> Result<(), OrgFailure> {
    if let Some(relation) = relation {
        let id = *table.0.as_bytes();
        if is_synced(session, database, id).await? {
            synced::take_down(session, id, relation, roles)
                .await
                .map_err(|err| fail(database, err))?;
        }
        let drop_relation = render_relation_drop(relation).map_err(|err| fail(database, err))?;
        session
            .execute_statement(&drop_relation)
            .await
            .map_err(|err| fail(database, err))?;
    }
    for statement in purge_deletes(table, hook) {
        session
            .execute_statement(&statement)
            .await
            .map_err(|err| fail(database, err))?;
    }
    Ok(())
}

/// Whether the table has a row of a synced table (P12.48).
async fn is_synced(
    session: &mut PgSession,
    database: &str,
    table: [u8; 16],
) -> Result<bool, OrgFailure> {
    let rows = synced::synced_rows(session)
        .await
        .map_err(|err| fail(database, err))?;
    Ok(rows.contains_key(&table))
}

/// The key index rows of a keyed Lake table go before the binding (D-IC15); the install hook's
/// rows for the table (an enterprise edition's access rows) go with them (P13.7 D5).
fn purge_deletes(table: TableId, hook: &dyn OrgInstallHook) -> Vec<Statement> {
    let id = *table.0.as_bytes();
    render_key_index_purge(id)
        .into_iter()
        .chain([render_binding_delete(id)])
        .chain(hook.purge_table(table))
        .collect()
}

/// Drops the org database when this controller created it. Absent is success
/// and no `DROP`. A database without our marker is refused.
#[cfg_attr(test, allow(dead_code))]
pub(crate) async fn drop_org_database(pg: &OrgDbAdmin, org: &OrgId) -> Result<(), OrgFailure> {
    let creds = credentials(pg)?;
    let database = org_database(org);
    let marker = org_marker(org);
    let password = SecretSource::from_env()
        .resolve(&pg.password)
        .map_err(|_| permanent(pg.password.as_str(), "org database secret unreadable"))?;
    let mut admin = open(pg, &password, &pg.maintenance_database).await?;
    let owner = org_roles(org, &pg.user).owner;
    let dropped = drop_org_then_rows(creds, org, async {
        let state = cell(&mut admin, &observe_database(&database, &owner, &marker))
            .await
            .map_err(|err| fail(&database, err))?;
        match state.as_str() {
            "absent" => {}
            "ours" => {
                let statement =
                    render_drop_database(&database).map_err(|err| fail(&database, err))?;
                admin
                    .execute_statement(&statement)
                    .await
                    .map_err(|err| fail(&database, err))?;
            }
            "unmarked" => return Err(permanent(&database, "org database unmarked")),
            _ => return Err(permanent(&database, "org database not ours")),
        }
        // The database login, and first what it left in other databases (P13.13 E4): Postgres
        // drops no role that owns something.
        let login = AppLogin::of(org);
        let holding_databases = admin
            .query_statement_rows(&app_login::observe_login_leftovers(&login))
            .await
            .map_err(|err| fail(login.role(), err))?;
        for holding in holding_databases.into_iter().flatten().flatten() {
            drop_owned(pg, &password, &holding, &login).await?;
        }
        admin
            .execute_statement(&app_login::render_drop_login(&login))
            .await
            .map(drop)
            .map_err(|err| fail(login.role(), err))
    })
    .await;
    admin.close().await;
    dropped
}

/// Runs `DROP OWNED BY` for the login in `database`. Every failure is Permanent, so that the
/// destroy's error names the database.
async fn drop_owned(
    pg: &OrgDbAdmin,
    password: &Secret<String>,
    database: &str,
    login: &AppLogin,
) -> Result<(), OrgFailure> {
    let failed = || permanent(database, "database login's objects not removed");
    let mut session = open(pg, password, database).await.map_err(|error| {
        tracing::warn!(
            database,
            ?error,
            "destroy cannot connect to remove the login's objects"
        );
        failed()
    })?;
    let dropped = session
        .execute_statement(&app_login::render_drop_owned(login))
        .await;
    session.close().await;
    dropped.map(drop).map_err(|error| {
        tracing::warn!(
            database,
            sqlstate = error.sqlstate(),
            reason = error.redacted_message(),
            "destroy cannot remove the login's objects"
        );
        failed()
    })
}

async fn revoke_and_mark(
    session: &mut PgSession,
    database: &str,
    roles: &OrgRoles,
    table_id: [u8; 16],
) -> Result<(), OrgFailure> {
    let stored = cell(session, &observe_binding(&table_id))
        .await
        .map_err(|err| fail(database, err))?;
    if let Some(relation) = operational_relation_of(session, database, &stored).await? {
        if is_synced(session, database, table_id).await? {
            stop_sync(session, database, roles, &relation, table_id).await?;
        }
        let revoke =
            render_operational_revoke(&relation, roles).map_err(|err| fail(database, err))?;
        session
            .execute_statement(&revoke)
            .await
            .map_err(|err| fail(database, err))?;
    }
    for stmt in render_binding_retire(table_id) {
        session
            .execute_statement(&stmt)
            .await
            .map_err(|err| fail(database, err))?;
    }
    Ok(())
}

/// Binding cell: `schema.table|stream`. Empty stream is Operational.
pub(super) fn parse_binding(stored: &str) -> Option<(&str, &str, &str)> {
    let (name, stream) = stored.split_once('|')?;
    let (schema, table) = name.split_once('.')?;
    Some((schema, table, stream))
}

/// The half of the cut that only a synced table has. A merge holds the table until its commit,
/// so the lock waits for an open one, and no sync writes after the cut.
async fn stop_sync(
    session: &mut PgSession,
    database: &str,
    roles: &OrgRoles,
    relation: &RelationName,
    table: [u8; 16],
) -> Result<(), OrgFailure> {
    synced::lock(session, relation, LockFor::Rows)
        .await
        .map_err(|err| fail(database, err))?;
    let revoke = format!(
        "REVOKE SELECT, INSERT, UPDATE, DELETE ON {}.{} FROM {}",
        quoted_ident(relation.schema.as_str())?,
        quoted_ident(relation.table.as_str())?,
        quoted_ident(&roles.writer)?,
    );
    session
        .execute(&revoke)
        .await
        .map_err(|err| fail(database, err))?;
    synced::stop(session, table)
        .await
        .map_err(|err| fail(database, err))
}

/// The relation of an Operational binding, when it exists. `stored` is the binding as
/// `relation|stream`; an empty stream marks an Operational relation. `None` when there is no
/// binding or no relation yet.
async fn operational_relation_of(
    session: &mut PgSession,
    database: &str,
    stored: &str,
) -> Result<Option<RelationName>, OrgFailure> {
    let Some((schema, table, "")) = parse_binding(stored) else {
        return Ok(None);
    };
    let relation = RelationName {
        schema: PgSchema::new(schema).map_err(|err| fail(database, err))?,
        table: ObjectName::new(table),
    };
    let present = cell(session, &observe_relation(&relation))
        .await
        .map_err(|err| fail(database, err))?;
    Ok((!present.is_empty()).then_some(relation))
}

pub(super) fn past(until: Instant) -> Result<(), OrgFailure> {
    if Instant::now() >= until {
        return Err(OrgFailure::Deadline);
    }
    Ok(())
}

pub(crate) async fn open(
    pg: &OrgDbAdmin,
    password: &Secret<String>,
    database: &str,
) -> Result<PgSession, OrgFailure> {
    let mut config = PgConfig::new(
        pg.host.as_str(),
        pg.port,
        pg.user.as_str(),
        password.clone(),
        database,
    );
    config.ssl_mode = pg.ssl_mode;
    config.lead = pg.lead.clone();
    config.connect().await.map_err(|err| fail(database, err))
}

/// First cell of the one row an observe or audit statement returns.
pub(super) async fn cell(session: &mut PgSession, stmt: &Statement) -> Result<String, WriteError> {
    let row = session.query_row_text(stmt).await?;
    Ok(row.into_iter().next().flatten().unwrap_or_default())
}

async fn audit(session: &mut PgSession, stmt: &Statement) -> Result<(), OrgFailure> {
    let problem = cell(session, stmt)
        .await
        .map_err(|err| fail("audit", err))?;
    if problem.is_empty() {
        Ok(())
    } else {
        Err(permanent(&problem, "audit difference"))
    }
}

/// Step 1: the org database, under the cluster-wide provision lock. Only a
/// database this controller created and marked is continued (PD-RW12).
async fn step1_database(admin: &mut PgSession, names: &OrgNames) -> Result<(), OrgFailure> {
    let db = names.database.as_str();
    admin
        .execute(PROVISION_LOCK)
        .await
        .map_err(|err| fail(db, err))?;
    let owner = names.roles.owner.as_str();
    let state = cell(admin, &observe_database(db, owner, &names.marker))
        .await
        .map_err(|err| fail(db, err))?;
    match state.as_str() {
        "ours" => {}
        "absent" => create_marked_database(admin, db, owner, &names.marker).await?,
        "unmarked" => return Err(permanent(db, "org database unmarked")),
        _ => return Err(permanent(db, "org database not ours")),
    }
    admin
        .execute(PROVISION_UNLOCK)
        .await
        .map_err(|err| fail(db, err))?;
    Ok(())
}

/// D11: the database gets its final name after its mark. The temporary name is fixed and the
/// caller holds the provision lock, so a database that has it is what a cut step left.
async fn create_marked_database(
    admin: &mut PgSession,
    db: &str,
    owner: &str,
    marker: &str,
) -> Result<(), OrgFailure> {
    let text = |value: &str| Param::Text(Some(value.to_owned()));
    let owned = Statement::rendered(
        OWNED_DATABASE.to_owned(),
        vec![text(UNMARKED_DATABASE), text(owner)],
    );
    let leftover = admin
        .query_statement_rows(&owned)
        .await
        .map_err(|err| fail(db, err))?;
    let template0 = cell(admin, &app_login::observe_vendor_template1())
        .await
        .map_err(|err| fail(db, err))?;
    let mut statements = Vec::new();
    if !leftover.is_empty() {
        statements.push(render_drop_database(UNMARKED_DATABASE));
    }
    statements.extend([
        if template0 == "t" {
            render_org_database_from_template0(UNMARKED_DATABASE)
        } else {
            render_org_database(UNMARKED_DATABASE)
        },
        render_org_marker(UNMARKED_DATABASE, marker),
        // Closed before it has its name, so no login of another project gets in (DL-4).
        app_login::render_close_database(UNMARKED_DATABASE),
        render_rename_database(UNMARKED_DATABASE, db),
    ]);
    for statement in statements {
        let statement = statement.map_err(|err| fail(db, err))?;
        admin
            .execute_statement(&statement)
            .await
            .map_err(|err| fail(db, err))?;
    }
    Ok(())
}

/// Step 2: the reader group, then (first apply only) the database, role and
/// schema grants in one transaction, then the audits.
async fn step2_roles_and_grants(
    session: &mut PgSession,
    names: &OrgNames,
    creds: &Credentials,
    org: &OrgId,
    relay: Option<&str>,
    egress: Option<&str>,
    pg: &OrgDbAdmin,
) -> Result<(), OrgFailure> {
    create_reader_group(session).await?;
    let kinds = [RoleKind::Writer, RoleKind::TableApi];
    reconcile_roles(
        session,
        creds,
        org,
        &names.roles.owner,
        &kinds,
        pg.password_mode,
    )
    .await?;
    let schema = names.schema.as_str();
    if cell(session, &observe_schema(schema))
        .await
        .map_err(|err| fail(schema, err))?
        == "absent"
    {
        let grants = render_org_grants(&names.database, &names.schema, &names.roles)
            .map_err(|err| fail(schema, err))?;
        in_transaction(session, schema, &grants).await?;
    }
    // Local stack: the strict role/database/schema audits add nothing. Production keeps them
    // (D-RW13).
    if pg.deployment.dev_org_mode() {
        return Ok(());
    }
    audit(session, &audit_roles(&names.roles)).await?;
    audit_database_without_relay(session, names, relay, egress).await?;
    audit(session, &audit_schema(schema, &names.roles, true, egress)).await
}

/// The database audit knows three roles. The relay's `CONNECT` is taken away inside a
/// transaction for the audit and given back before the commit, so no session sees the gap.
async fn audit_database_without_relay(
    session: &mut PgSession,
    names: &OrgNames,
    relay: Option<&str>,
    egress: Option<&str>,
) -> Result<(), OrgFailure> {
    let audited = audit_database(&names.database, &names.roles, &names.marker, egress);
    let Some(relay) = relay else {
        return audit(session, &audited).await;
    };
    let object = names.database.as_str();
    let present = cell(session, &observe_relay_role(relay))
        .await
        .map_err(|err| fail(object, err))?
        == "ours";
    if !present {
        return audit(session, &audited).await;
    }
    let database = quoted_ident(object)?;
    let relay = quoted_ident(relay)?;
    session.begin().await.map_err(|err| fail(object, err))?;
    let result = async {
        session
            .execute(&format!(
                "REVOKE CONNECT ON DATABASE {database} FROM {relay}"
            ))
            .await
            .map_err(|err| fail(object, err))?;
        audit(session, &audited).await?;
        session
            .execute(&format!("GRANT CONNECT ON DATABASE {database} TO {relay}"))
            .await
            .map_err(|err| fail(object, err))?;
        Ok(())
    }
    .await;
    end_transaction(session, object, result).await
}

const RELAY_ROLE_FOREIGN: &str = "relay role not ours";
const EGRESS_ROLE_FOREIGN: &str = "egress role not ours";

/// Step 2, CDC: the relay login role with `REPLICATION` (D-RW13, P13.1 D16), set from its
/// catalog row by [`reconcile_roles`].
async fn ensure_relay_role(
    session: &mut PgSession,
    creds: &Credentials,
    org: &OrgId,
    owner: &str,
    relay: &str,
    mode: PasswordMode,
) -> Result<(), OrgFailure> {
    let state = cell(session, &observe_relay_role(relay))
        .await
        .map_err(|err| fail(relay, err))?;
    if !matches!(state.as_str(), "ours" | "absent") {
        return Err(permanent(relay, RELAY_ROLE_FOREIGN));
    }
    reconcile_roles(session, creds, org, owner, &[RoleKind::Relay], mode).await
}

/// An org with no CDC plan (no Operational table left, or `settings.cdc` off) keeps no relay: the
/// publication, the slot, the role's grants and the role go, so the schema audits see only the
/// three roles they know. A role that is not ours is left for the audit to name.
async fn drop_relay(
    session: &mut PgSession,
    org: &OrgId,
    creds: &Credentials,
) -> Result<(), OrgFailure> {
    let relay = relay_role(org);
    let state = cell(session, &observe_relay_role(&relay))
        .await
        .map_err(|err| fail(&relay, err))?;
    if state != "ours" {
        return Ok(());
    }
    let off = render_cdc_off(
        &cdc_publication(org, PublicationKind::Main),
        &cdc_publication(org, PublicationKind::Insert),
        &cdc_slot(org),
    )
    .map_err(|err| fail(&relay, err))?;
    let end = render_relay_drop(&org_database(org), &relay).map_err(|err| fail(&relay, err))?;
    let dropped = async {
        for stmt in off.iter().chain(&end) {
            session
                .execute_statement(stmt)
                .await
                .map_err(|err| fail(&relay, err))?;
        }
        Ok(())
    };
    drop_role_then_row(creds, &relay, dropped).await
}

/// Creates `stair_table_reader` when absent. A concurrent creation by another
/// org's job counts as present after a re-read.
async fn create_reader_group(session: &mut PgSession) -> Result<(), OrgFailure> {
    let object = "stair_table_reader";
    let present = |state: String| state == "present";
    let state = cell(session, &observe_reader_group())
        .await
        .map_err(|err| fail(object, err))?;
    if present(state) {
        return Ok(());
    }
    let Err(err) = session.execute_statement(&render_reader_group()).await else {
        return Ok(());
    };
    if !matches!(err.sqlstate(), ROLE_EXISTS | UNIQUE_VIOLATION) {
        return Err(fail(object, err));
    }
    let reread = cell(session, &observe_reader_group())
        .await
        .map_err(|err| fail(object, err))?;
    if present(reread) {
        Ok(())
    } else {
        Err(fail(object, err))
    }
}

/// Steps 3 and 4: `stair_meta` under its advisory lock, audited before commit.
async fn steps3_and_4_meta(
    session: &mut PgSession,
    names: &OrgNames,
    relay: Option<&str>,
    egress: Option<&str>,
) -> Result<(), OrgFailure> {
    let object = "stair_meta";
    let mut statements = render_meta(&names.roles).map_err(|err| fail(object, err))?;
    // The egress role's grants, policies and row-level security go in this transaction, so the
    // writer role is never without its policy while security is on (PD7).
    if let Some(egress) = egress {
        statements
            .extend(render_egress_meta(&names.roles, egress).map_err(|err| fail(object, err))?);
    }
    // The relay's progress tables and grants (D-CDC2, PD10). The schema audit knows three roles,
    // so the relay's `USAGE` is revoked for the audit and granted again by these statements,
    // all inside this one transaction.
    let cdc = match relay {
        Some(relay) => render_cdc_meta(relay).map_err(|err| fail(object, err))?,
        None => Vec::new(),
    };
    let hide = match relay {
        Some(relay) => Some(format!(
            "REVOKE USAGE ON SCHEMA stair_meta FROM {}",
            quoted_ident(relay)?
        )),
        None => None,
    };
    session.begin().await.map_err(|err| fail(object, err))?;
    let result = async {
        session
            .execute(META_LOCK)
            .await
            .map_err(|err| fail(object, err))?;
        for stmt in &statements {
            session
                .execute_statement(stmt)
                .await
                .map_err(|err| fail(object, err))?;
        }
        if let Some(hide) = &hide {
            session
                .execute(hide)
                .await
                .map_err(|err| fail(object, err))?;
        }
        audit(session, &audit_schema(object, &names.roles, false, egress)).await?;
        audit(session, &audit_meta(&names.roles, egress)).await?;
        for stmt in &cdc {
            session
                .execute_statement(stmt)
                .await
                .map_err(|err| fail(object, err))?;
        }
        Ok(())
    }
    .await;
    end_transaction(session, object, result).await
}

pub(super) async fn in_transaction(
    session: &mut PgSession,
    object: &str,
    statements: &[Statement],
) -> Result<(), OrgFailure> {
    session.begin().await.map_err(|err| fail(object, err))?;
    let result = async {
        for stmt in statements {
            session
                .execute_statement(stmt)
                .await
                .map_err(|err| fail(object, err))?;
        }
        Ok(())
    }
    .await;
    end_transaction(session, object, result).await
}

/// Commits on `Ok`, rolls back on `Err`.
async fn end_transaction(
    session: &mut PgSession,
    object: &str,
    result: Result<(), OrgFailure>,
) -> Result<(), OrgFailure> {
    if result.is_err() {
        let _ = session.rollback().await;
        return result;
    }
    session.commit().await.map_err(|err| fail(object, err))?;
    Ok(())
}

/// One Lake table's inputs to steps 6 and 7.
pub(super) struct LakeTable<'a> {
    pub table_id: TableId,
    pub definition_version: i64,
    pub stream: &'a TopicName,
    pub schema: &'a FrozenSchema,
    pub partitions: NonZeroU16,
    pub max_message_bytes: i32,
    pub partition: Option<u32>,
}

/// Why a table's steps stopped short of `Ready`.
#[derive(Debug)]
enum Stop {
    /// An audit found a difference; the table is deferred.
    Defer(&'static str),
    /// A transient error; the table is not reached.
    Transient,
    /// A lock did not come in time, or a deadlock over one ended the transaction. Step 5 makes
    /// the apply ask again (P12.48 PD10).
    Busy,
}

const TABLE_REFUSED: &str = "table step refused";
const TOPIC_NOT_DURABLE: &str = "topic config";
const LOG_STREAM_DROPPED: &str = "log stream dropped";
const LOG_STREAM_MISSING: &str = "log stream missing";

fn write_stop(err: &WriteError) -> Stop {
    if err.is_lock_busy() {
        return Stop::Busy;
    }
    match err.retry_hint() {
        RetryHint::Retryable => Stop::Transient,
        _ => Stop::Defer(TABLE_REFUSED),
    }
}

/// A transient failure retries on the next pass. `NotDurable` and a refusal defer with a named
/// condition and create nothing else.
fn provision_stop(err: &ProvisionError) -> Stop {
    match err {
        ProvisionError::Unavailable(_) => Stop::Transient,
        ProvisionError::NotDurable => Stop::Defer(TOPIC_NOT_DURABLE),
        ProvisionError::Refused(msg) if msg.contains(LOG_STREAM_DROPPED) => {
            Stop::Defer(LOG_STREAM_DROPPED)
        }
        ProvisionError::Refused(_) => Stop::Defer(TABLE_REFUSED),
    }
}

#[allow(clippy::result_large_err)] // the outcome to record, returned early
async fn open_for_table(
    pg: &OrgDbAdmin,
    password: &Secret<String>,
    database: &str,
) -> Result<PgSession, TableOutcome> {
    match open(pg, password, database).await {
        Ok(session) => Ok(session),
        Err(OrgFailure::Transient(_)) => Err(TableOutcome::NotReached),
        Err(_) => Err(TableOutcome::Deferred {
            condition: TABLE_REFUSED,
        }),
    }
}

/// Step 6 for one Lake table. A running step finishes; `until` is checked
/// between steps. Only a passed deadline is an `Err`.
pub(super) async fn lake_table(
    org: &OrgReady,
    pg: &OrgDbAdmin,
    provision: &dyn LogProvision,
    table: &LakeTable<'_>,
    until: Instant,
) -> Result<TableOutcome, OrgFailure> {
    let Ok(layout) = lake_layout(table.schema) else {
        return Ok(TableOutcome::Deferred {
            condition: "layout refused",
        });
    };
    let mut session = match open_for_table(pg, &org.password, &org.names.database).await {
        Ok(session) => session,
        Err(outcome) => return Ok(outcome),
    };
    let lake = lake_ref(&org.org, table.table_id);
    let relation = step6(
        &mut session,
        &org.names,
        provision,
        table,
        &lake.table,
        until,
    )
    .await;
    let (relation, partitions) = match relation {
        Ok(ready) => ready,
        Err(Step::Stop(stop)) => {
            session.close().await;
            return Ok(outcome_of(stop));
        }
        Err(Step::Deadline) => {
            session.close().await;
            return Err(OrgFailure::Deadline);
        }
        Err(Step::Cut) => {
            session.close().await;
            return Err(OrgFailure::Cut(table.table_id));
        }
        // Only step 5 builds CDC checks; a Lake table never reaches one.
        Err(Step::Check(_)) => {
            session.close().await;
            return Ok(TableOutcome::Deferred {
                condition: CDC_CHECK_REFUSED,
            });
        }
    };
    session.close().await;
    Ok(TableOutcome::Ready(Provisioned {
        relation,
        layout,
        partitions,
        table: lake,
        partition: table.partition,
    }))
}

enum Step {
    Stop(Stop),
    /// D-CDC9: a CHECK constraint refused the table's rows. Names the column.
    Check(String),
    Deadline,
    /// PA-RC10: the binding holds a retirement cut.
    Cut,
}

impl From<Stop> for Step {
    fn from(stop: Stop) -> Self {
        Self::Stop(stop)
    }
}

fn outcome_of(stop: Stop) -> TableOutcome {
    match stop {
        Stop::Defer(condition) => TableOutcome::Deferred { condition },
        Stop::Transient | Stop::Busy => TableOutcome::NotReached,
    }
}

/// Step 6: the `table_binding` row, then `ensure` and `describe`. Returns the
/// relation the binding names and the partitions `describe` listed (PD11).
async fn step6(
    session: &mut PgSession,
    names: &OrgNames,
    provision: &dyn LogProvision,
    table: &LakeTable<'_>,
    iceberg_table: &str,
    until: Instant,
) -> Result<(PgRelation, Vec<PartitionId>), Step> {
    let lr_bytes = *table.table_id.0.as_bytes();
    let stream = table.stream.as_str();
    let observed = cell(session, &observe_binding(&lr_bytes))
        .await
        .map_err(|err| write_stop(&err))?;
    if !observed.is_empty() {
        let cut = cell(session, &observe_binding_retired(&lr_bytes))
            .await
            .map_err(|err| write_stop(&err))?;
        if !cut.is_empty() {
            return Err(Step::Cut);
        }
        let stmt = render_binding_version(&lr_bytes, table.definition_version);
        session
            .execute_statement(&stmt)
            .await
            .map_err(|err| write_stop(&err))?;
    }
    let relation = if observed.is_empty() {
        let relation = PgRelation {
            schema: names.schema.as_str().to_owned(),
            table: iceberg_table.to_owned(),
        };
        let row = BindingRow {
            relation: RelationName {
                schema: names.schema.clone(),
                table: ObjectName::new(relation.table.clone()),
            },
            table_id: lr_bytes,
            definition_version: table.definition_version,
            stream: Some(stream.to_owned()),
        };
        let insert = render_binding_insert(&row).map_err(|err| write_stop(&err))?;
        session
            .execute_statement(&insert)
            .await
            .map_err(|err| write_stop(&err))?;
        relation
    } else {
        parse_binding(&observed)
            .filter(|(_, _, found)| *found == stream)
            .map(|(schema, table, _)| PgRelation {
                schema: schema.to_owned(),
                table: table.to_owned(),
            })
            .ok_or(Stop::Defer("binding mismatch"))?
    };
    if Instant::now() >= until {
        return Err(Step::Deadline);
    }
    let partitions = ensure_stream(
        provision,
        table.stream,
        table.partitions,
        table.max_message_bytes,
    )
    .await?;
    Ok((relation, partitions))
}

/// `ensure` then `describe`. Bind from `describe`, never from the spec's partition count.
async fn ensure_stream(
    provision: &dyn LogProvision,
    stream: &TopicName,
    partitions: NonZeroU16,
    max_message_bytes: i32,
) -> Result<Vec<PartitionId>, Stop> {
    let spec = StreamSpec {
        partitions: NonZeroU32::from(partitions),
        max_record_bytes: u32::try_from(max_message_bytes)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or(Stop::Defer(TABLE_REFUSED))?,
    };
    let id = StreamId::new(stream.as_str());
    provision
        .ensure(&id, &spec)
        .await
        .map_err(|err| provision_stop(&err))?;
    let info = provision
        .describe(&id)
        .await
        .map_err(|err| provision_stop(&err))?;
    let Some(info) = info else {
        return Err(provision_stop(&ProvisionError::Unavailable(
            LOG_STREAM_MISSING.to_owned(),
        )));
    };
    Ok(info
        .partitions
        .iter()
        .map(|partition| PartitionId::new(partition.index()))
        .collect())
}

/// The Operational relation's columns and key, from the live columns of `schema`. A keyless
/// table has an empty key and gets no primary key (D-RW29).
pub(crate) fn operational_ddl(schema: &FrozenSchema) -> Option<(Vec<ColumnDdl>, Vec<ColumnName>)> {
    let live = live_columns(schema);
    let columns = live
        .iter()
        .map(|column| {
            Some(ColumnDdl {
                name: ColumnName::new(column.name.0.clone()),
                ty: crate::column_types::logical(column.ty)?,
                nullable: column.nullable,
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let key = schema
        .table
        .key
        .iter()
        .map(|id| {
            live.iter()
                .find(|column| column.id == *id)
                .map(|column| ColumnName::new(column.name.0.clone()))
        })
        .collect::<Option<Vec<_>>>()?;
    Some((columns, key))
}

/// D-RW28: the audit's difference is `columns`, so append the trailing columns the
/// relation lacks. `skip` is the leading `_record_id`. `writer` is set for a Lake relation,
/// which the writer owns. The caller's second audit refuses anything but the exact result.
async fn add_trailing_columns(
    session: &mut PgSession,
    relation: &RelationName,
    columns: &[ColumnDdl],
    skip: usize,
    writer: Option<&OrgRoles>,
) -> Result<(), Stop> {
    let have = cell(session, &observe_column_count(relation))
        .await
        .map_err(|err| write_stop(&err))?
        .parse::<usize>()
        .ok()
        .and_then(|count| count.checked_sub(skip))
        .filter(|have| *have < columns.len())
        .ok_or(Stop::Defer("relation audit"))?;
    let add = render_add_columns(relation, &columns[have..])
        .map_err(|_| Stop::Defer("relation audit"))?;
    if let Some(roles) = writer {
        let set = render_set_writer_role(roles).map_err(|_| Stop::Defer("relation name"))?;
        session
            .execute_statement(&set)
            .await
            .map_err(|err| write_stop(&err))?;
    }
    session
        .execute_statement(&add)
        .await
        .map_err(|err| write_stop(&err))?;
    if writer.is_some() {
        session
            .execute_statement(&render_reset_role())
            .await
            .map_err(|err| write_stop(&err))?;
    }
    Ok(())
}

/// One Operational table's inputs to step 5.
pub(super) struct OperationalTable<'a> {
    pub table_id: TableId,
    pub definition_version: i64,
    pub schema: &'a FrozenSchema,
    /// The name the catalog body holds; the binding row must carry the same one.
    pub relation: &'a PgRelation,
    /// The document's table name, for a refusal that names it.
    pub table_name: &'a str,
    /// The entry's indexes; created when absent, never dropped (PD4).
    pub indexes: &'a [IndexDdl],
    /// The org's CDC relay, when the deployment runs it (P12.38).
    pub cdc: Option<&'a CdcPlan>,
    /// The store of an entry with `from` (P12.48).
    pub synced: Option<&'a SyncShape>,
}

const CDC_CHECK_REFUSED: &str = "cdc check refused";
/// Why a table with `from` that is still in a publication is not ready.
const LAKE_COPY: &str = "it has a lake copy";

/// `ensure` of one table's current CDC stream, one partition (D-CDC1). `Err` is the table's
/// outcome when the stream cannot be had.
#[allow(clippy::result_large_err)]
pub(super) async fn ensure_cdc_stream(
    provision: &dyn LogProvision,
    stream: &StreamId,
    max_message_bytes: i32,
) -> Result<(), TableOutcome> {
    ensure_stream(
        provision,
        &TopicName::new(stream.as_str()),
        NonZeroU16::MIN,
        max_message_bytes,
    )
    .await
    .map(drop)
    .map_err(outcome_of)
}

/// Step 5 for one Operational table. Only a passed deadline is an `Err`, besides a
/// retirement cut (PA-RC10) and a CDC check the table's rows fail (D-CDC9). A table with `from`
/// is also marked: every row that it has becomes the app's (P12.48 ST14).
pub(super) async fn operational_table(
    org: &OrgReady,
    pg: &OrgDbAdmin,
    table: &OperationalTable<'_>,
    until: Instant,
) -> Result<TableOutcome, OrgFailure> {
    past(until)?;
    let Some((columns, key)) = operational_ddl(table.schema) else {
        return Ok(TableOutcome::Deferred {
            condition: "relation columns",
        });
    };
    let mut session = match open_for_table(pg, &org.password, &org.names.database).await {
        Ok(session) => session,
        Err(outcome) => return Ok(outcome),
    };
    let built = match step5(&mut session, &org.names, table, &columns, &key).await {
        Ok(built) => match table.synced.filter(|_| built.marking) {
            Some(shape) => mark_rows(&mut session, &org.names.database, shape, until)
                .await
                .map(|()| built.has_row),
            None => Ok(built.has_row),
        },
        Err(step) => Err(step),
    };
    session.close().await;
    match built {
        Ok(synced) => Ok(TableOutcome::OperationalReady {
            relation: table.relation.clone(),
            synced,
        }),
        Err(Step::Stop(Stop::Busy)) => Err(OrgFailure::Busy {
            relation: table.relation.table.clone(),
        }),
        Err(Step::Stop(stop)) => Ok(outcome_of(stop)),
        Err(Step::Check(column)) => Err(OrgFailure::Permanent {
            object: format!("{}.{column}", table.table_name),
            reason: CDC_CHECK_REFUSED,
        }),
        Err(Step::Cut) => Err(OrgFailure::Cut(table.table_id)),
        Err(Step::Deadline) => Err(OrgFailure::Deadline),
    }
}

/// Creates `name` with the `publish` flags when absent; a publication that exists with other
/// flags, or lists every table (CDC-L5), is refused (CDC-L6).
async fn ensure_publication(
    session: &mut PgSession,
    name: &str,
    publish: &'static str,
) -> Result<(), Step> {
    let observed = cell(session, &observe_publication(name))
        .await
        .map_err(|err| write_stop(&err))?;
    if observed.is_empty() {
        let create = render_publication_with(name, publish).map_err(|err| write_stop(&err))?;
        session
            .execute_statement(&create)
            .await
            .map_err(|err| write_stop(&err))?;
    } else if observed != publish {
        return Err(Stop::Defer("publication audit").into());
    }
    Ok(())
}

/// Whether `publication` lists `relation`.
async fn is_published(
    session: &mut PgSession,
    publication: &str,
    relation: &RelationName,
) -> Result<bool, Step> {
    Ok(!cell(session, &observe_published(publication, relation))
        .await
        .map_err(|err| write_stop(&err))?
        .is_empty())
}

/// Takes the table's lock when step 5 first changes a relation that exists (P12.48 PD7).
/// `held` starts true for a relation that this transaction creates.
async fn lock_once(
    session: &mut PgSession,
    relation: &RelationName,
    why: LockFor,
    held: &mut bool,
) -> Result<(), Stop> {
    if !*held {
        synced::lock(session, relation, why)
            .await
            .map_err(|err| write_stop(&err))?;
        *held = true;
    }
    Ok(())
}

/// The replica identity of a relation that a role may read, else `''`. Binds: schema, table,
/// role.
const OBSERVE_READ_GRANT: &str = "\
SELECT coalesce(min(c.relreplident::text), '') FROM pg_catalog.pg_class AS c \
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
CROSS JOIN LATERAL pg_catalog.aclexplode(c.relacl) AS a \
WHERE n.nspname = $1::text AND c.relname = $2::text AND a.privilege_type = 'SELECT' \
AND pg_catalog.pg_get_userbyid(a.grantee) = $3::text";

/// The replica identity of `relation` when `role` holds `SELECT` on it, else `''`.
async fn read_grant(
    session: &mut PgSession,
    relation: &RelationName,
    role: &str,
) -> Result<String, WriteError> {
    let stmt = Statement::rendered(
        OBSERVE_READ_GRANT.to_owned(),
        [relation.schema.as_str(), relation.table.as_str(), role]
            .map(|value| Param::Text(Some(value.to_owned())))
            .into(),
    );
    cell(session, &stmt).await
}

/// Whether a relation has the replica identity that joining CDC gives a keyed table, which
/// nothing takes back. Binds: schema, table.
const OBSERVE_FULL_IDENTITY: &str = "\
SELECT (EXISTS (SELECT 1 FROM pg_catalog.pg_class AS c \
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
WHERE n.nspname = $1::text AND c.relname = $2::text AND c.relreplident = 'f'))::text";

pub(crate) async fn full_identity(
    session: &mut PgSession,
    schema: &str,
    table: &str,
) -> Result<bool, WriteError> {
    let params = [schema, table].map(|value| Param::Text(Some(value.to_owned())));
    let stmt = Statement::rendered(OBSERVE_FULL_IDENTITY.to_owned(), params.into());
    Ok(cell(session, &stmt).await? == "true")
}

/// Whether the relay's `SELECT` and, for a keyed relation, `REPLICA IDENTITY FULL` are there.
/// Both statements lock the table, so they are not sent again.
async fn relay_reads(
    session: &mut PgSession,
    relation: &RelationName,
    relay: &str,
    keyless: bool,
) -> Result<bool, Stop> {
    let identity = read_grant(session, relation, relay)
        .await
        .map_err(|err| write_stop(&err))?;
    Ok(if keyless {
        !identity.is_empty()
    } else {
        identity == "f"
    })
}

/// The names of a schema's relations that look like an index of an entry. Binds: schema.
const OBSERVE_INDEX_NAMES: &str = "\
SELECT c.relname::text FROM pg_catalog.pg_class AS c \
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
WHERE n.nspname = $1::text AND c.relname LIKE 'ix\\_%'";

/// The statements of `indexes` whose index is not there. `IF NOT EXISTS` alone would still
/// take the table's write lock, and so wait for a merge (P12.48 ST14).
async fn missing_indexes(
    session: &mut PgSession,
    relation: &RelationName,
    indexes: &[IndexDdl],
) -> Result<Vec<Statement>, Stop> {
    let mut statements =
        render_indexes(relation, indexes).map_err(|_| Stop::Defer("index definition"))?;
    if statements.is_empty() {
        return Ok(statements);
    }
    let schema = Param::Text(Some(relation.schema.as_str().to_owned()));
    let held = session
        .query_statement_rows(&Statement::rendered(
            OBSERVE_INDEX_NAMES.to_owned(),
            vec![schema],
        ))
        .await
        .map_err(|err| write_stop(&err))?;
    for name in held.into_iter().flatten().flatten() {
        // The names are the renderer's own, so the statement's head says which one it makes.
        let creates = format!("CREATE INDEX IF NOT EXISTS \"{name}\" ON ");
        statements.retain(|statement| !statement.sql().starts_with(&creates));
    }
    Ok(statements)
}

/// D-CDC7, D-CDC3, D-CDC9, D-CDC15, in step 5's transaction: both publications when absent, the
/// relation in the one its key picks (keyless: `insert`, no replica identity; keyed: `main`,
/// `REPLICA IDENTITY FULL`), the relay's `SELECT`, then the CHECK constraints `NOT VALID` and
/// validated. A relation in the other publication, or a publication with the wrong flags, defers
/// the table (CDC-L6). Checks that are all present and validated stay as they are unless the
/// columns just changed.
async fn publish_for_relay(
    session: &mut PgSession,
    cdc: &CdcPlan,
    relation: &RelationName,
    columns: &[ColumnDdl],
    key: &[ColumnName],
    added_columns: bool,
    locked: &mut bool,
) -> Result<(), Step> {
    ensure_publication(session, &cdc.main_publication, PUBLISH_MAIN).await?;
    ensure_publication(session, &cdc.insert_publication, PUBLISH_INSERT).await?;
    let keyless = key.is_empty();
    let (own, other) = if keyless {
        (&cdc.insert_publication, &cdc.main_publication)
    } else {
        (&cdc.main_publication, &cdc.insert_publication)
    };
    if is_published(session, other, relation).await? {
        return Err(Stop::Defer("publication audit").into());
    }
    let published = is_published(session, own, relation).await?;
    let publish = if keyless {
        render_publish_keyless_relation(own, relation, &cdc.relay)
    } else {
        render_publish_relation(own, relation, &cdc.relay)
    }
    .map_err(|err| write_stop(&err))?;
    if !published || !relay_reads(session, relation, &cdc.relay, keyless).await? {
        lock_once(session, relation, LockFor::Ddl, locked).await?;
        // The first statement adds the relation to the publication; the server refuses a repeat.
        for stmt in publish.iter().skip(usize::from(published)) {
            session
                .execute_statement(stmt)
                .await
                .map_err(|err| write_stop(&err))?;
        }
    }
    let checks = render_cdc_checks(
        relation,
        columns,
        key,
        stair_codec::MAX_KEY_BYTES,
        stair_codec::MAX_RECORD_BYTES,
    )
    .map_err(|_| Stop::Defer("cdc check bounds"))?;
    let observed = cell(session, &observe_cdc_checks(relation))
        .await
        .map_err(|err| write_stop(&err))?;
    let all = format!("{0}/{0}", checks.len());
    if observed == all && !added_columns {
        return Ok(());
    }
    lock_once(session, relation, LockFor::Ddl, locked).await?;
    for check in &checks {
        session
            .execute_statement(&check.add)
            .await
            .map_err(|err| write_stop(&err))?;
    }
    for check in &checks {
        if let Err(err) = session.execute_statement(&check.validate).await {
            return Err(match err.sqlstate() {
                CHECK_VIOLATION => Step::Check(
                    check
                        .column
                        .as_ref()
                        .map_or_else(|| "(row)".to_owned(), |name| name.as_str().to_owned()),
                ),
                _ => write_stop(&err).into(),
            });
        }
    }
    Ok(())
}

/// Whether `relation` is in any publication. Binds: schema, table.
const OBSERVE_IN_A_PUBLICATION: &str = "\
SELECT (EXISTS (SELECT 1 FROM pg_catalog.pg_publication_rel AS p \
JOIN pg_catalog.pg_class AS c ON c.oid = p.prrelid \
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace \
WHERE n.nspname = $1::text AND c.relname = $2::text))::text";

/// The row of one synced table, when it has one.
async fn synced_row(session: &mut PgSession, table: [u8; 16]) -> Result<Option<SyncedRow>, Stop> {
    let mut rows = synced::synced_rows(session)
        .await
        .map_err(|err| write_stop(&err))?;
    Ok(rows.remove(&table))
}

/// What step 5 keeps of a table whose document no longer has `from` while the row is not
/// `leaving`: the row's owners, and each new column is an own one. The triggers stay until the
/// document has changed (P12.48 ST14).
fn kept_shape(
    table: &OperationalTable<'_>,
    relation: &RelationName,
    row: &SyncedRow,
) -> Option<SyncShape> {
    let columns = live_columns(table.schema)
        .into_iter()
        .map(|column| {
            let held = row.columns.iter().find(|held| held.id == column.id.0);
            Some(SyncColumn {
                id: column.id.0,
                name: ColumnName::new(column.name.0.clone()),
                ty: crate::column_types::logical(column.ty)?,
                owner: held.map_or(Owner::Own, |held| held.owner),
                returned: false,
            })
        })
        .collect::<Option<_>>()?;
    Some(SyncShape {
        table_id: *table.table_id.0.as_bytes(),
        relation: relation.clone(),
        columns,
    })
}

/// ST14: every row that was there is marked the app's before the document names the view, in
/// batches that each hold the table for a fraction of a second. A marking that stopped goes on
/// from the key that the row holds.
async fn mark_rows(
    session: &mut PgSession,
    database: &str,
    shape: &SyncShape,
    until: Instant,
) -> Result<(), Step> {
    #[cfg(test)]
    if super::stop_at::hit(database, super::stop_at::Point::Prepared) {
        return Err(Step::Deadline);
    }
    #[cfg(not(test))]
    let _ = database;
    loop {
        if Instant::now() >= until {
            return Err(Step::Deadline);
        }
        let more = synced::mark_batch(session, shape)
            .await
            .map_err(|err| write_stop(&err))?;
        if !more {
            return Ok(());
        }
    }
}

/// What step 5 leaves of a table.
struct Built {
    /// The table has a row of a synced table.
    has_row: bool,
    /// Its existing rows are not all marked yet.
    marking: bool,
}

/// Step 5: in one transaction the relation when absent, the store of a synced table, the
/// `table_binding` row when absent, then the exact audit. A difference rolls back.
async fn step5(
    session: &mut PgSession,
    names: &OrgNames,
    table: &OperationalTable<'_>,
    columns: &[ColumnDdl],
    key: &[ColumnName],
) -> Result<Built, Step> {
    let relation = RelationName {
        schema: PgSchema::new(table.relation.schema.clone())
            .map_err(|_| Stop::Defer("relation name"))?,
        table: ObjectName::new(table.relation.table.clone()),
    };
    session.begin().await.map_err(|err| write_stop(&err))?;
    let built = async {
        let lr_bytes = *table.table_id.0.as_bytes();
        let observed = cell(session, &observe_binding(&lr_bytes))
            .await
            .map_err(|err| write_stop(&err))?;
        if !observed.is_empty() {
            let cut = cell(session, &observe_binding_retired(&lr_bytes))
                .await
                .map_err(|err| write_stop(&err))?;
            if !cut.is_empty() {
                return Err(Step::Cut);
            }
            if parse_binding(&observed)
                != Some((
                    table.relation.schema.as_str(),
                    table.relation.table.as_str(),
                    "",
                ))
            {
                return Err(Stop::Defer("binding mismatch").into());
            }
        }
        if table.synced.is_some() {
            let publication = Statement::rendered(
                OBSERVE_IN_A_PUBLICATION.to_owned(),
                [relation.schema.as_str(), relation.table.as_str()]
                    .map(|value| Param::Text(Some(value.to_owned())))
                    .into(),
            );
            let published = cell(session, &publication)
                .await
                .map_err(|err| write_stop(&err))?;
            // Who made that publication reads the table from it, and nothing here takes it out.
            if published == "true" {
                return Err(Stop::Defer(LAKE_COPY).into());
            }
        }
        let mut locked = false;
        let mut row = synced_row(session, lr_bytes).await?;
        let shape = match (table.synced, &row) {
            (Some(shape), _) => Some(shape.clone()),
            (None, Some(row)) if row.phase != Phase::Leaving => {
                Some(kept_shape(table, &relation, row).ok_or(Stop::Defer("relation columns"))?)
            }
            (None, _) => None,
        };
        let relay = table.cdc.map_or("", |cdc| cdc.relay.as_str());
        let audit = |row: Option<&SyncedRow>| {
            audit_synced_relation(&relation, columns, key, &names.roles, row, relay)
        };
        let first = cell(session, &audit(row.as_ref()))
            .await
            .map_err(|err| write_stop(&err))?;
        let mut added_columns = false;
        if first == format!("relation {} missing", relation.table.as_str()) {
            locked = true;
            let ddl = render_operational_relation(&relation, columns, key, &names.roles)
                .map_err(|_| Stop::Defer("relation name"))?;
            for stmt in &ddl {
                session
                    .execute_statement(stmt)
                    .await
                    .map_err(|err| write_stop(&err))?;
            }
        } else if first == format!("relation {} columns", relation.table.as_str()) {
            lock_once(session, &relation, LockFor::Ddl, &mut locked).await?;
            add_trailing_columns(session, &relation, columns, 0, None).await?;
            added_columns = true;
        } else if table.cdc.is_some()
            && first == format!("relation {} relay privileges", relation.table.as_str())
        {
            // The publish statements below grant the relay's `SELECT`; the second audit checks it.
        } else if !first.is_empty() {
            return Err(Stop::Defer("relation audit").into());
        }
        let mut marking = false;
        if let Some(shape) = &shape {
            synced::prepare(session, shape, &names.roles)
                .await
                .map_err(|err| write_stop(&err))?;
            row = synced_row(session, lr_bytes).await?;
            marking = table.synced.is_some()
                && row.as_ref().is_some_and(|row| row.phase == Phase::Marking);
        }
        // A table with a row joins no publication (ST12).
        if let Some(cdc) = table.cdc.filter(|_| row.is_none()) {
            publish_for_relay(
                session,
                cdc,
                &relation,
                columns,
                key,
                added_columns,
                &mut locked,
            )
            .await?;
        }
        // U-1: `CREATE INDEX IF NOT EXISTS` runs here, inside the step transaction begun above
        // and after the PA-RC cut check, so a rollback or a cut leaves no index behind.
        let indexes = missing_indexes(session, &relation, table.indexes).await?;
        if !indexes.is_empty() {
            // An index build stops writes only, so reads are not made to wait for it.
            lock_once(session, &relation, LockFor::Rows, &mut locked).await?;
        }
        for stmt in &indexes {
            session
                .execute_statement(stmt)
                .await
                .map_err(|err| write_stop(&err))?;
        }
        if !observed.is_empty() {
            let stmt = render_binding_version(&lr_bytes, table.definition_version);
            session
                .execute_statement(&stmt)
                .await
                .map_err(|err| write_stop(&err))?;
        }
        if observed.is_empty() {
            let row = BindingRow {
                relation: relation.clone(),
                table_id: lr_bytes,
                definition_version: table.definition_version,
                stream: None,
            };
            let insert = render_binding_insert(&row).map_err(|err| write_stop(&err))?;
            session
                .execute_statement(&insert)
                .await
                .map_err(|err| write_stop(&err))?;
        }
        let again = cell(session, &audit(row.as_ref()))
            .await
            .map_err(|err| write_stop(&err))?;
        if again.is_empty() {
            Ok(Built {
                has_row: row.is_some(),
                marking,
            })
        } else {
            Err(Stop::Defer("relation audit").into())
        }
    }
    .await;
    if built.is_err() {
        let _ = session.rollback().await;
        return built;
    }
    session.commit().await.map_err(|err| write_stop(&err))?;
    built
}

#[cfg(test)]
mod tests {
    use stair_log::{MemLog, ProvisionCall};

    use super::*;

    #[test]
    fn wire_provision_pg_defers_on_a_dropped_stream() {
        assert!(matches!(
            provision_stop(&ProvisionError::Refused("log stream dropped".to_owned())),
            Stop::Defer("log stream dropped")
        ));
        assert!(matches!(
            provision_stop(&ProvisionError::Unavailable(
                "log stream missing".to_owned()
            )),
            Stop::Transient
        ));
    }

    const TWO: NonZeroU16 = NonZeroU16::new(2).unwrap();

    #[tokio::test]
    async fn wire_provision_ensures_then_describes_the_derived_stream_once() {
        let name = TopicName::new("lake.k");
        let log = MemLog::new(4);

        let partitions = ensure_stream(&log, &name, TWO, 1024).await.expect("ensure");

        assert_eq!(partitions, vec![PartitionId::new(0), PartitionId::new(1)]);
        assert_eq!(
            log.provision_calls(),
            [
                ProvisionCall::Ensure(StreamId::new("lake.k")),
                ProvisionCall::Describe(StreamId::new("lake.k")),
            ]
        );
    }

    #[tokio::test]
    async fn a_transient_ensure_defers_to_the_next_pass_and_a_non_durable_one_names_its_condition()
    {
        let name = TopicName::new("lake.k");
        let log = MemLog::new(4);

        log.fail_next_provision();
        assert!(matches!(
            ensure_stream(&log, &name, TWO, 1024).await,
            Err(Stop::Transient)
        ));
        log.set_durable(false);
        assert!(matches!(
            ensure_stream(&log, &name, TWO, 1024).await,
            Err(Stop::Defer("topic config"))
        ));
        assert_eq!(log.describe(&StreamId::new("lake.k")).await, Ok(None));
    }

    #[tokio::test]
    async fn a_record_limit_that_is_not_positive_creates_nothing() {
        let name = TopicName::new("lake.k");
        let log = MemLog::new(4);

        let refused = ensure_stream(&log, &name, TWO, 0).await;

        assert!(matches!(refused, Err(Stop::Defer(TABLE_REFUSED))));
        assert!(log.provision_calls().is_empty());
    }
}

/// The Lakekeeper side of the org apply, from the controller's `STAIR_ICEBERG_*` admin
/// principal (P12.37 PD9): the org's namespace, then its writer and reader grants unless `grant`
/// is false (an anonymous catalog has nothing to grant, P13.1 D15).
pub(super) struct Lakekeeper {
    pub(super) grant: bool,
}

/// The two catalog calls of the namespace step, so a test can see their order.
#[async_trait::async_trait]
pub(super) trait NamespaceOps: Send + Sync {
    async fn create(&self, namespace: &NamespaceIdent) -> Result<(), String>;
    async fn grant(
        &self,
        namespace: &NamespaceIdent,
        writer: &PrincipalId,
        reader: &PrincipalId,
    ) -> Result<(), String>;
}

#[async_trait::async_trait]
impl NamespaceOps for IcebergCatalog {
    async fn create(&self, namespace: &NamespaceIdent) -> Result<(), String> {
        self.create_namespace(namespace, &std::collections::BTreeMap::new())
            .await
            .map(drop)
            .map_err(|err| err.to_string())
    }

    async fn grant(
        &self,
        namespace: &NamespaceIdent,
        writer: &PrincipalId,
        reader: &PrincipalId,
    ) -> Result<(), String> {
        self.grant_namespace(namespace, writer, reader)
            .await
            .map_err(|err| grant_error_text(&err))
    }
}

/// A grant refusal keeps the upstream message (it names the HTTP status). `IcebergError`'s
/// `Display` hides it on purpose, so only this path reads it (P13.1 PD9).
fn grant_error_text(err: &IcebergError) -> String {
    match err {
        IcebergError::Catalog { message, .. } => message.clone(),
        other => other.to_string(),
    }
}

/// Creates the org's namespace, then grants its principals when `grant`. Idempotent, so a
/// failed apply is simply run again.
pub(super) async fn ensure_namespace(
    ops: &dyn NamespaceOps,
    org: &OrgId,
    grant: bool,
) -> Result<(), &'static str> {
    let refused = |err: &dyn std::fmt::Display| {
        tracing::warn!(error = %err, org = org.as_str(), "lakekeeper namespace or grants refused");
        super::LAKEKEEPER_GRANTS
    };
    let namespace = parse_namespace(&[org_database(org).as_str()]).map_err(|err| refused(&err))?;
    ops.create(&namespace).await.map_err(|err| refused(&err))?;
    if !grant {
        return Ok(());
    }
    let (writer, reader) = lake_principals(org);
    ops.grant(&namespace, &writer, &reader)
        .await
        .map_err(|err| refused(&err))
}

#[async_trait::async_trait]
impl super::LakeNamespaces for Lakekeeper {
    async fn ensure(&self, org: &OrgId) -> Result<(), &'static str> {
        let refused = |err: &dyn std::fmt::Display| {
            tracing::warn!(error = %err, org = org.as_str(), "lakekeeper connection refused");
            super::LAKEKEEPER_GRANTS
        };
        let config = admin_config().map_err(|err| refused(&err))?;
        let catalog = IcebergCatalog::connect(&config, &SecretSource::from_env())
            .await
            .map_err(|err| refused(&err))?;
        ensure_namespace(&catalog, org, self.grant).await
    }
}

/// The admin catalog connection. `STAIR_ICEBERG_URI` is required. The admin authenticates by
/// OAuth2 client credentials held in the secret named by `STAIR_ICEBERG_ADMIN_SECRET_NAME`
/// (content `clientId:secret`), with `STAIR_ICEBERG_SCOPE` and `STAIR_ICEBERG_OAUTH2_SERVER_URI`:
/// realm access tokens last 60 s, so a static token would expire.
pub(crate) fn admin_config() -> Result<IcebergConfig, String> {
    let env = |key: &str| std::env::var(key).ok().filter(|v| !v.trim().is_empty());
    let uri = env("STAIR_ICEBERG_URI").ok_or("STAIR_ICEBERG_URI is required")?;
    let keys = match (
        env("STAIR_ICEBERG_S3_ACCESS_KEY_ID"),
        env("STAIR_ICEBERG_S3_SECRET_ACCESS_KEY"),
    ) {
        (Some(access), Some(secret)) => Some(S3Keys {
            access_key_id: SecretRef::Literal(Secret::new(access)),
            secret_access_key: SecretRef::Literal(Secret::new(secret)),
        }),
        _ => None,
    };
    let endpoint = env("STAIR_ICEBERG_S3_ENDPOINT");
    IcebergConfig::new(
        uri,
        env("STAIR_ICEBERG_WAREHOUSE").unwrap_or_else(|| "stair-engine-warehouse".to_owned()),
        CatalogName::new(
            env("STAIR_ICEBERG_CATALOG_NAME").unwrap_or_else(|| "stair-engine".to_owned()),
        ),
        match env("STAIR_ICEBERG_ADMIN_SECRET_NAME") {
            Some(name) => IcebergAuth::OAuth2 {
                credential: SecretRef::Named(SecretName::parse(&name).map_err(|e| e.to_string())?),
                scope: env("STAIR_ICEBERG_SCOPE"),
                server_uri: env("STAIR_ICEBERG_OAUTH2_SERVER_URI"),
            },
            None => IcebergAuth::Anonymous,
        },
        S3Storage {
            region: env("STAIR_ICEBERG_S3_REGION"),
            path_style: endpoint.is_some(),
            endpoint,
            credentials: keys,
        },
    )
    .map_err(|err| err.to_string())
}

#[cfg(test)]
mod lake_ns_tests {
    use std::sync::Mutex;

    use super::*;

    /// Records every call; `grants_fail` of them refuse the grant.
    #[derive(Default)]
    struct Calls {
        log: Mutex<Vec<String>>,
        grants_fail: Mutex<u32>,
    }

    #[async_trait::async_trait]
    impl NamespaceOps for Calls {
        async fn create(&self, namespace: &NamespaceIdent) -> Result<(), String> {
            self.log.lock().unwrap().push(format!("create {namespace}"));
            Ok(())
        }

        async fn grant(
            &self,
            namespace: &NamespaceIdent,
            writer: &PrincipalId,
            reader: &PrincipalId,
        ) -> Result<(), String> {
            self.log.lock().unwrap().push(format!(
                "grant {namespace} {} {}",
                writer.as_str(),
                reader.as_str()
            ));
            let mut failing = self.grants_fail.lock().unwrap();
            if *failing > 0 {
                *failing -= 1;
                return Err("refused".to_owned());
            }
            Ok(())
        }
    }

    #[tokio::test]
    async fn lake_ns_creates_the_namespace_then_grants_the_orgs_own_principals() {
        let calls = Calls::default();
        let (acme, globex) = (OrgId::new("acme"), OrgId::new("globex"));

        ensure_namespace(&calls, &acme, true).await.expect("acme");
        ensure_namespace(&calls, &globex, true)
            .await
            .expect("globex");

        let log = calls.log.lock().unwrap().clone();
        let (writer_a, reader_a) = lake_principals(&acme);
        let (writer_b, reader_b) = lake_principals(&globex);
        assert_eq!(log.len(), 4);
        assert!(
            log[0].starts_with(&format!("create {}", org_database(&acme))),
            "{log:?}"
        );
        assert!(
            log[1].ends_with(&format!("{} {}", writer_a.as_str(), reader_a.as_str())),
            "{log:?}"
        );
        assert!(log[2].starts_with(&format!("create {}", org_database(&globex))));
        assert!(log[3].ends_with(&format!("{} {}", writer_b.as_str(), reader_b.as_str())));
        assert_ne!(log[1], log[3], "org A's grants differ from org B's");
    }

    #[tokio::test]
    async fn lake_ns_a_grant_failure_defers_with_the_condition_and_the_next_apply_retries() {
        let calls = Calls::default();
        *calls.grants_fail.lock().unwrap() = 1;
        let org = OrgId::new("acme");

        let first = ensure_namespace(&calls, &org, true).await;
        let second = ensure_namespace(&calls, &org, true).await;

        assert_eq!(first, Err("lakekeeper grants"));
        assert_eq!(second, Ok(()), "the next apply retries and succeeds");
        assert_eq!(calls.log.lock().unwrap().len(), 4);
    }

    #[tokio::test]
    async fn grant_skip_creates_the_namespace_and_never_grants() {
        let calls = Calls::default();
        let org = OrgId::new("acme");

        ensure_namespace(&calls, &org, false).await.expect("acme");

        let log = calls.log.lock().unwrap().clone();
        assert_eq!(log.len(), 1, "{log:?}");
        assert!(log[0].starts_with("create "), "{log:?}");
    }

    #[tokio::test]
    async fn grant_skip_a_failed_create_is_still_refused() {
        struct CreateFails(Mutex<Vec<&'static str>>);

        #[async_trait::async_trait]
        impl NamespaceOps for CreateFails {
            async fn create(&self, _: &NamespaceIdent) -> Result<(), String> {
                self.0.lock().unwrap().push("create");
                Err("refused".to_owned())
            }

            async fn grant(
                &self,
                _: &NamespaceIdent,
                _: &PrincipalId,
                _: &PrincipalId,
            ) -> Result<(), String> {
                self.0.lock().unwrap().push("grant");
                Ok(())
            }
        }
        let ops = CreateFails(Mutex::default());

        let result = ensure_namespace(&ops, &OrgId::new("acme"), false).await;

        assert_eq!(result, Err("lakekeeper grants"));
        assert_eq!(*ops.0.lock().unwrap(), ["create"]);
    }

    #[test]
    fn grant_skip_error_text_keeps_the_catalog_message_only() {
        let catalog = IcebergError::Catalog {
            kind: "Unexpected",
            retry_hint: RetryHint::Permanent,
            message: "namespace grant: status 404".to_owned(),
            source: None,
        };
        let missing = IcebergError::NamespaceNotFound {
            ns: "acme".to_owned(),
        };

        assert!(grant_error_text(&catalog).contains("status 404"));
        assert!(
            !catalog.to_string().contains("status 404"),
            "Display stays closed"
        );
        assert_eq!(grant_error_text(&missing), missing.to_string());
    }
}

#[cfg(test)]
mod install_hook_tests {
    use super::*;
    use crate::install::NoInstallHook;

    /// Adds one marker statement for every purged table.
    #[derive(Debug)]
    struct Marker;

    #[async_trait::async_trait]
    impl OrgInstallHook for Marker {
        async fn install(
            &self,
            _: &mut PgSession,
            _: &OrgInstallPlan<'_>,
        ) -> Result<(), InstallError> {
            Ok(())
        }

        fn purge_table(&self, _: TableId) -> Option<Statement> {
            Some(Statement::rendered("MARKER".to_owned(), Vec::new()))
        }

        fn function_rows(&self, _: &[String], _: &[(String, [u8; 16], bool)]) -> Vec<Statement> {
            Vec::new()
        }
    }

    // V23: a purge in the open build deletes the key index and the binding row, nothing else.
    #[test]
    fn install_hook_none_purges_no_extra_row() {
        let table = TableId(uuid::Uuid::from_u128(0xabcd));

        let open = purge_deletes(table, &NoInstallHook);

        assert!(open.iter().all(|statement| statement.sql() != "MARKER"));
        assert!(
            open.last()
                .is_some_and(|last| last.sql().contains("table_binding"))
        );
    }

    // V23: the hook's statement runs after the binding row goes, in the same transaction.
    #[test]
    fn install_hook_purge_statement_follows_the_binding_delete() {
        let table = TableId(uuid::Uuid::from_u128(0xabcd));

        let hooked = purge_deletes(table, &Marker);
        let open = purge_deletes(table, &NoInstallHook);

        assert_eq!(hooked[..open.len()], open[..]);
        assert_eq!(hooked.len(), open.len() + 1);
        assert_eq!(hooked.last().map(Statement::sql), Some("MARKER"));
    }
}
