// SPDX-License-Identifier: Apache-2.0
//! What a project's database login sees (P13.13 D2, D3): the login, closed, the link to the
//! Lake front, and one view in `public` for each table. [`sync`] compares and repairs, so a
//! second run over the same tables runs no DDL.
//!
//! Each view carries its table's id in its comment. A purge, a retirement and a later apply find
//! it by that id, also when another table has the label by then.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use stair_bridge::app_login::{self, AppLogin, FrontAddress, LakeKeyColumn};
use stair_bridge::provision::{ColumnDdl, PgRelation};
use stair_bridge::table_sql::Statement;
use stair_bridge::{
    ColumnName, LogicalType, ObjectName, PgSchema, PgSession, RetryHint, Secret, SecretSource,
    WriteError,
};
use stair_catalog::{OrgId, Physical, StairTable, TableId, TableKind};
use stair_org::ColumnType;
use stair_org::view_shape::ViewShape;
use tokio::time::{Instant, sleep};
use uuid::Uuid;

use super::steps::{cell, fail, open, permanent};
use super::{OrgFailure, live_columns};
use crate::column_types::{frozen, logical};
use crate::config::OrgDbAdmin;
use crate::credentials::{Credentials, query_token_context};
use crate::names::storage::org_database;

/// How long [`sync`] tries again for a view that stays held. One try waits one second.
const SYNC_WAIT: Duration = Duration::from_secs(10);
const SYNC_PAUSE: Duration = Duration::from_millis(100);
/// The stored table of an Operational view is not there: its step has not run yet.
const UNDEFINED_TABLE: &str = "42P01";

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AppColumn {
    /// The column's id, which the key of a Lake row holds.
    pub id: u32,
    pub ddl: ColumnDdl,
}

/// One table as the login sees it: a published or retired row of the catalog, or a materialized
/// view. Never `files` or the execution log.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct AppTable {
    pub id: TableId,
    pub label: ObjectName,
    /// Empty when the columns are not known now: a view that exists stays as it is.
    pub columns: Vec<AppColumn>,
    pub body: AppBody,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum AppBody {
    /// A retired one takes no writes.
    Operational {
        relation: PgRelation,
        takes_writes: bool,
    },
    /// A retired one takes no rows.
    Lake { takes_rows: bool, key: Vec<String> },
    /// A materialized view.
    View,
}

impl AppTable {
    /// A published or retired table of the catalog. `None` for a body that names no table.
    pub(crate) fn of_catalog(
        id: TableId,
        label: &str,
        table: &StairTable,
        retired: bool,
    ) -> Option<Self> {
        let schema = table
            .schema
            .as_ref()
            .and_then(|schema| schema.as_ref().ok());
        let columns = schema
            .and_then(|schema| {
                live_columns(schema)
                    .iter()
                    .map(|column| {
                        Some(AppColumn {
                            id: column.id.0,
                            ddl: ColumnDdl {
                                name: ColumnName::new(column.name.0.clone()),
                                ty: logical(column.ty)?,
                                nullable: column.nullable,
                            },
                        })
                    })
                    .collect::<Option<Vec<_>>>()
            })
            .unwrap_or_default();
        let body = match TableKind::try_from(table.body.kind) {
            Ok(TableKind::Operational) => {
                let Some(Physical::Relation(relation)) = &table.body.physical else {
                    return None;
                };
                AppBody::Operational {
                    relation: PgRelation {
                        schema: PgSchema::new(relation.schema.clone()).ok()?,
                        table: ObjectName::new(relation.table.clone()),
                    },
                    takes_writes: !retired,
                }
            }
            Ok(TableKind::Lake) => AppBody::Lake {
                takes_rows: !retired,
                key: schema.map_or_else(Vec::new, |schema| {
                    schema
                        .table
                        .key
                        .iter()
                        .filter_map(|id| schema.columns.iter().find(|column| column.id == *id))
                        .map(|column| column.name.0.clone())
                        .collect()
                }),
            },
            _ => return None,
        };
        Some(Self {
            id,
            label: ObjectName::new(label),
            columns,
            body,
        })
    }

    /// A materialized view with the columns its Iceberg table holds. Without a `shape`, as before
    /// its first refresh, or with a type that no relation stores, the columns are not known.
    pub(crate) fn view(id: TableId, label: &str, shape: Option<&ViewShape>) -> Self {
        let column = |(index, (name, token)): (usize, &(String, String))| {
            let declared = ColumnType::SUPPORTED
                .iter()
                .find(|ty| ty.token() == token)?;
            Some(AppColumn {
                id: u32::try_from(index).ok()? + 1,
                ddl: ColumnDdl {
                    name: ColumnName::new(name.clone()),
                    ty: logical(frozen(*declared))?,
                    nullable: true,
                },
            })
        };
        Self {
            id,
            label: ObjectName::new(label),
            columns: shape
                .and_then(|shape| shape.columns.iter().enumerate().map(column).collect())
                .unwrap_or_default(),
            body: AppBody::View,
        }
    }

    fn ddl(&self) -> Vec<ColumnDdl> {
        self.columns
            .iter()
            .map(|column| column.ddl.clone())
            .collect()
    }

    /// The login's rights on the view, as [`app_login::observe_public_relations`] spells them.
    fn privileges(&self) -> &'static str {
        match self.body {
            AppBody::Operational {
                takes_writes: true, ..
            } => "DELETE,INSERT,SELECT,UPDATE",
            AppBody::Lake {
                takes_rows: true, ..
            } => "INSERT,SELECT",
            _ => "SELECT",
        }
    }

    /// The statements that make the view and what it reads, in one transaction.
    fn create(&self, login: &AppLogin) -> Result<Vec<Statement>, WriteError> {
        let (label, id, columns) = (&self.label, *self.id.0.as_bytes(), self.ddl());
        let mut statements = Vec::new();
        match &self.body {
            AppBody::Operational {
                relation,
                takes_writes,
            } => statements.extend(app_login::render_table_view(
                login,
                label,
                relation,
                &columns,
                *takes_writes,
            )?),
            AppBody::Lake { .. } | AppBody::View => {
                statements.push(app_login::render_foreign_table(label, &columns)?);
                statements.extend(app_login::render_lake_view(login, label, &columns)?);
            }
        }
        statements.push(app_login::render_mark_view(label, id)?);
        statements.extend(self.inserts(login)?);
        Ok(statements)
    }

    /// The statements that give a view that exists its columns after the first `held`, and its
    /// rights. A Lake table's view is locked first, so the app's statements and this transaction
    /// take the view before what it reads.
    fn extend(&self, login: &AppLogin, held: usize) -> Result<Vec<Statement>, WriteError> {
        let (label, columns) = (&self.label, self.ddl());
        match &self.body {
            AppBody::Operational {
                relation,
                takes_writes,
            } => {
                let mut statements = vec![app_login::render_lock_wait()];
                statements.extend(app_login::render_table_view(
                    login,
                    label,
                    relation,
                    &columns,
                    *takes_writes,
                )?);
                Ok(statements)
            }
            AppBody::Lake { .. } | AppBody::View => {
                let mut statements = app_login::render_lock_view(label)?;
                let added = columns.get(held..).unwrap_or_default();
                if !added.is_empty() {
                    statements.push(app_login::render_add_foreign_columns(label, added)?);
                }
                statements.extend(app_login::render_lake_view(login, label, &columns)?);
                statements.extend(self.inserts(login)?);
                Ok(statements)
            }
        }
    }

    /// The trigger of a Lake table that takes rows.
    fn inserts(&self, login: &AppLogin) -> Result<Vec<Statement>, WriteError> {
        let AppBody::Lake {
            takes_rows: true,
            key,
        } = &self.body
        else {
            return Ok(Vec::new());
        };
        let key = key
            .iter()
            .map(|name| {
                let column = self
                    .columns
                    .iter()
                    .find(|column| column.ddl.name.as_str() == name)
                    .ok_or_else(|| WriteError::refused("identifier: key column"))?;
                Ok(LakeKeyColumn {
                    name: column.ddl.name.clone(),
                    column_id: column.id,
                })
            })
            .collect::<Result<Vec<_>, WriteError>>()?;
        app_login::render_lake_inserts(login, &self.label, *self.id.0.as_bytes(), &self.ddl(), &key)
    }
}

/// How `format_type` names a column of this type.
fn type_name(ty: LogicalType) -> &'static str {
    match ty {
        LogicalType::Integer => "integer",
        LogicalType::BigInt => "bigint",
        LogicalType::DoublePrecision => "double precision",
        LogicalType::Boolean => "boolean",
        LogicalType::Timestamp => "timestamp without time zone",
        LogicalType::Timestamptz => "timestamp with time zone",
        LogicalType::Varchar => "character varying",
        LogicalType::Text => "text",
        LogicalType::Bytea => "bytea",
        LogicalType::Jsonb => "jsonb",
    }
}

/// Whether the Lake part of the database is there, and if not, the first part that is missing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LakePart {
    Ready,
    Missing(LakeMissing),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LakeMissing {
    Address,
    Extension,
    Collation,
}

/// What the link to the Lake front is made of.
pub(crate) struct Link {
    pub front: FrontAddress,
    /// The project's query token.
    pub token: Secret<String>,
    /// stair's owning role, whose user mapping holds the token.
    pub owner: String,
}

/// What [`sync`] left undone. Each name is a table's label.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Synced {
    pub lake: LakePart,
    /// Lake tables and materialized views that the missing Lake part keeps out, or out of date.
    pub left_out: Vec<String>,
    /// The name is taken in `public`, or Postgres refused the objects.
    pub skipped: Vec<String>,
    /// The view stayed held for [`SYNC_WAIT`].
    pub busy: Vec<String>,
}

/// Makes the login of `org` when it is missing, closed, and makes its database fit `tables`
/// (E6 of P13.13). `front` is where the database server reaches the Lake front.
///
/// # Errors
///
/// [`OrgFailure`] when the org database or the catalog store does not answer or refuses.
pub(crate) async fn apply(
    pg: &OrgDbAdmin,
    org: &OrgId,
    tables: &[AppTable],
    front: Option<&FrontAddress>,
) -> Result<Synced, OrgFailure> {
    let creds = pg
        .credentials
        .as_ref()
        .ok_or_else(|| permanent("credential store", "credential store not attached"))?;
    let link = match front {
        Some(front) => Some(Link {
            front: front.clone(),
            token: query_token(creds, org).await?,
            owner: pg.user.clone(),
        }),
        None => None,
    };
    let password = SecretSource::from_env()
        .resolve(&pg.password)
        .map_err(|_| permanent(pg.password.as_str(), "org database secret unreadable"))?;
    let login = AppLogin::of(org);

    let mut admin = open(pg, &password, &pg.maintenance_database).await?;
    let made = make_login(&mut admin, &login, &pg.user).await;
    admin.close().await;
    made?;

    let database = org_database(org);
    let mut session = open(pg, &password, &database).await?;
    let synced = async {
        let granted = cell(&mut session, &app_login::observe_login_grants(&login))
            .await
            .map_err(|err| fail(&database, err))?;
        if granted != "t" {
            run(&mut session, &app_login::render_login_grants(&login))
                .await
                .map_err(|err| fail(&database, err))?;
        }
        sync(&mut session, org, tables, link.as_ref()).await
    }
    .await;
    session.close().await;
    synced
}

/// The role, closed. [`crate::login`] opens it.
async fn make_login(
    admin: &mut PgSession,
    login: &AppLogin,
    owner: &str,
) -> Result<(), OrgFailure> {
    let failed = |err| fail(login.role(), err);
    let state = cell(admin, &app_login::observe_login(login))
        .await
        .map_err(failed)?;
    if state != "absent" {
        return Ok(());
    }
    let create = app_login::render_create_login(login, owner).map_err(failed)?;
    run(admin, &create).await.map_err(failed)
}

async fn query_token(creds: &Credentials, org: &OrgId) -> Result<Secret<String>, OrgFailure> {
    let unreadable = || permanent("query token", "the project's query token is not readable");
    let rows = creds.store.query_tokens().await.map_err(|_| unreadable())?;
    let row = rows
        .into_iter()
        .find(|row| row.org == *org)
        .ok_or_else(unreadable)?;
    creds
        .sealer
        .open(&row.key_id, &query_token_context(org.as_str()), &row.sealed)
        .map_err(|_| unreadable())
}

/// `statements` in one transaction.
pub(crate) async fn run(
    session: &mut PgSession,
    statements: &[Statement],
) -> Result<(), WriteError> {
    session.begin().await?;
    for statement in statements {
        if let Err(err) = session.execute_statement(statement).await {
            let _ = session.rollback().await;
            return Err(err);
        }
    }
    session.commit().await.map(drop)
}

/// What `public` holds now.
#[derive(Debug, Default)]
struct Seen {
    /// stair's views: name, and the table id of the comment.
    views: BTreeMap<String, TableId>,
    /// Each relation, with the login's rights on it.
    relations: BTreeMap<String, String>,
    /// The columns of each view: name and type.
    columns: BTreeMap<String, Vec<(String, String)>>,
}

async fn observe(session: &mut PgSession, login: &AppLogin) -> Result<Seen, WriteError> {
    let mut seen = Seen {
        views: view_marks(session).await?,
        ..Seen::default()
    };
    let relations = app_login::observe_public_relations(login);
    for row in session.query_statement_rows(&relations).await? {
        if let [Some(name), _, Some(rights)] = row.as_slice() {
            seen.relations.insert(name.clone(), rights.clone());
        }
    }
    let columns = app_login::observe_columns("public");
    for row in session.query_statement_rows(&columns).await? {
        if let [Some(view), Some(column), Some(ty), _] = row.as_slice() {
            seen.columns
                .entry(view.clone())
                .or_default()
                .push((column.clone(), ty.clone()));
        }
    }
    Ok(seen)
}

async fn view_marks(session: &mut PgSession) -> Result<BTreeMap<String, TableId>, WriteError> {
    let rows = session
        .query_statement_rows(&app_login::observe_view_marks())
        .await?;
    Ok(rows
        .iter()
        .filter_map(|row| match row.as_slice() {
            [Some(name), Some(id)] => Some((name.clone(), TableId(Uuid::try_parse(id).ok()?))),
            _ => None,
        })
        .collect())
}

/// The statements of one table, which run in one transaction.
#[derive(Debug)]
struct Change {
    label: String,
    statements: Vec<Statement>,
}

#[derive(Debug, Default)]
struct Plan {
    changes: Vec<Change>,
    left_out: BTreeSet<String>,
    skipped: BTreeSet<String>,
}

/// Drops the view of `table`, what it reads and the table's saved rows.
fn drop_statements(label: &ObjectName, table: TableId) -> Result<Vec<Statement>, WriteError> {
    let id = *table.0.as_bytes();
    let mut statements = vec![app_login::render_lock_wait()];
    statements.extend(app_login::render_drop_lake(label, id)?);
    statements.push(app_login::render_delete_saved_rows(id));
    Ok(statements)
}

/// The changes that make what `seen` holds fit `tables`. A Lake table and a materialized view
/// are made or changed only when `lake_ready`.
fn plan(login: &AppLogin, tables: &[AppTable], seen: &Seen, lake_ready: bool) -> Plan {
    let mut plan = Plan::default();
    let mut wanted: BTreeMap<&str, &AppTable> = BTreeMap::new();
    for table in tables {
        let name = table.label.as_str();
        // The first of one name has it: the catalog's tables come before the views.
        if wanted.entry(name).or_insert(table).id != table.id {
            plan.skipped.insert(name.to_owned());
        }
    }

    for (name, held) in &seen.views {
        if !wanted.contains_key(name.as_str()) {
            let label = ObjectName::new(name.clone());
            plan.push(name, drop_statements(&label, *held));
        }
    }
    for table in wanted.into_values() {
        plan.table(login, table, seen, lake_ready);
    }
    plan
}

impl Plan {
    /// What `table`, which has its name, still needs.
    fn table(&mut self, login: &AppLogin, table: &AppTable, seen: &Seen, lake_ready: bool) {
        let name = table.label.as_str();
        if let AppBody::Lake {
            takes_rows: false, ..
        } = table.body
        {
            let delete = app_login::render_delete_saved_rows(*table.id.0.as_bytes());
            self.push(name, Ok(vec![delete]));
        }
        let held = seen.views.get(name);
        if held.is_none() && seen.relations.contains_key(name) {
            self.skipped.insert(name.to_owned());
            return;
        }
        let (own, stale) = match held {
            Some(id) if *id == table.id => (true, None),
            other => (false, other.copied()),
        };
        let stale = stale.map(|id| drop_statements(&table.label, id));
        if table.columns.is_empty() {
            if let Some(drop) = stale {
                self.push(name, drop);
            }
            return;
        }
        let columns: Vec<(&str, &str)> = table
            .columns
            .iter()
            .map(|column| (column.ddl.name.as_str(), type_name(column.ddl.ty)))
            .collect();
        let have: Vec<(&str, &str)> =
            seen.columns
                .get(name)
                .filter(|_| own)
                .map_or_else(Vec::new, |columns| {
                    columns
                        .iter()
                        .map(|(column, ty)| (column.as_str(), ty.as_str()))
                        .collect()
                });
        let rights = seen.relations.get(name).map_or("", String::as_str);
        if own && have == columns {
            if rights == table.privileges() {
                return;
            }
            // Only the writes go: no lock of the view, and the Lake part is not needed.
            if table.privileges() == "SELECT" && rights.split(',').any(|right| right == "SELECT") {
                let revoke = app_login::render_revoke_writes(login, &table.label);
                self.push(name, revoke.map(|revoke| vec![revoke]));
                return;
            }
        }
        if !lake_ready && !matches!(table.body, AppBody::Operational { .. }) {
            self.left_out.insert(name.to_owned());
            if let Some(drop) = stale {
                self.push(name, drop);
            }
            return;
        }
        let statements = if own && columns.starts_with(&have) {
            table.extend(login, have.len())
        } else {
            // A view that exists cannot lose a column or change a type: made again.
            let old = if own {
                Some(drop_statements(&table.label, table.id))
            } else {
                stale
            };
            old.unwrap_or_else(|| Ok(vec![app_login::render_lock_wait()]))
                .and_then(|mut statements| {
                    statements.extend(table.create(login)?);
                    Ok(statements)
                })
        };
        self.push(name, statements);
    }

    /// One change. A name that no statement takes leaves its table out.
    fn push(&mut self, label: &str, statements: Result<Vec<Statement>, WriteError>) {
        match statements {
            Ok(statements) => self.changes.push(Change {
                label: label.to_owned(),
                statements,
            }),
            Err(err) => {
                tracing::warn!(
                    table = label,
                    error = err.redacted_message(),
                    "no view for the database login"
                );
                self.skipped.insert(label.to_owned());
            }
        }
    }
}

/// What a database holds of the Lake link: the row of [`app_login::observe_link`], read by
/// column here only. A part that is missing is `false` or empty.
#[derive(Debug, Default)]
pub(crate) struct LinkHeld {
    schema: bool,
    collation: bool,
    host: String,
    port: String,
    /// The user of the owning role's mapping.
    pub user: String,
    holds_token: bool,
}

impl LinkHeld {
    /// `token` is what [`Self::holds_token`] is asked about.
    pub(crate) async fn read(
        session: &mut PgSession,
        token: &Secret<String>,
    ) -> Result<Self, WriteError> {
        let rows = session
            .query_statement_rows(&app_login::observe_link(token))
            .await?;
        let Some(row) = rows.into_iter().next() else {
            return Ok(Self::default());
        };
        let mut cells = row.into_iter().map(Option::unwrap_or_default);
        let mut cell = || cells.next().unwrap_or_default();
        // In the order of the statement's columns.
        Ok(Self {
            schema: cell() == "t",
            collation: cell() == "t",
            host: cell(),
            port: cell(),
            user: cell(),
            holds_token: cell() == "t",
        })
    }
}

/// The parts of the Lake link that are missing or differ. A part that the server refuses for
/// good leaves the Lake tables out.
async fn link_part(
    session: &mut PgSession,
    org: &OrgId,
    link: Option<&Link>,
) -> Result<LakePart, OrgFailure> {
    let Some(link) = link else {
        return Ok(LakePart::Missing(LakeMissing::Address));
    };
    let failed = |err| fail("stair_link", err);
    let held = LinkHeld::read(session, &link.token).await.map_err(failed)?;

    if held.host.is_empty() && !made(session, &app_login::render_link_extension()).await? {
        return Ok(LakePart::Missing(LakeMissing::Extension));
    }
    if !held.schema {
        session
            .execute_statement(&app_login::render_link_schema())
            .await
            .map_err(failed)?;
    }
    if !held.collation && !made(session, &app_login::render_link_collation()).await? {
        return Ok(LakePart::Missing(LakeMissing::Collation));
    }
    let server = if held.host.is_empty() {
        Some(app_login::render_link_server(&link.front))
    } else if held.host != link.front.host || held.port != link.front.port.to_string() {
        Some(app_login::render_alter_link_server(&link.front))
    } else {
        None
    };
    // A role that may not use the wrapper cannot make the server.
    if let Some(server) = server
        && !made(session, &server.map_err(failed)?).await?
    {
        return Ok(LakePart::Missing(LakeMissing::Extension));
    }
    let mapping = if held.user.is_empty() {
        Some(app_login::render_link_mapping(
            &link.owner,
            org,
            &link.token,
        ))
    } else if !held.holds_token {
        Some(app_login::render_alter_link_mapping(
            &link.owner,
            &link.token,
        ))
    } else {
        None
    };
    if let Some(mapping) = mapping {
        session
            .execute_statement(&mapping.map_err(failed)?)
            .await
            .map_err(failed)?;
    }
    Ok(LakePart::Ready)
}

/// The Lake part as the database holds it, without changing it. `front` is where the database
/// server reaches the Lake front, when the controller knows it.
pub(crate) async fn lake_part(
    session: &mut PgSession,
    front: Option<&FrontAddress>,
) -> Result<LakePart, WriteError> {
    if front.is_none() {
        return Ok(LakePart::Missing(LakeMissing::Address));
    }
    // Whether the mapping holds a token is not asked here.
    let held = LinkHeld::read(session, &Secret::new(String::new())).await?;
    // In the order in which [`link_part`] makes them.
    Ok(if !held.schema {
        LakePart::Missing(LakeMissing::Extension)
    } else if !held.collation {
        LakePart::Missing(LakeMissing::Collation)
    } else if held.host.is_empty() {
        LakePart::Missing(LakeMissing::Extension)
    } else {
        LakePart::Ready
    })
}

/// Runs one statement of the link. `false` when the server refuses it for good.
async fn made(session: &mut PgSession, statement: &Statement) -> Result<bool, OrgFailure> {
    match session.execute_statement(statement).await {
        Ok(_) => Ok(true),
        Err(err) if err.retry_hint() == RetryHint::Retryable => Err(fail("stair_link", err)),
        Err(err) => {
            tracing::warn!(
                sqlstate = err.sqlstate(),
                error = err.redacted_message(),
                "a part of the Lake link is refused"
            );
            Ok(false)
        }
    }
}

/// Makes the database fit `tables`: the Lake link, then for each table its view and the rights
/// on it, in a transaction of its own. Changes nothing where nothing differs.
///
/// # Errors
///
/// [`OrgFailure`] when the database does not answer.
pub(crate) async fn sync(
    session: &mut PgSession,
    org: &OrgId,
    tables: &[AppTable],
    link: Option<&Link>,
) -> Result<Synced, OrgFailure> {
    let login = AppLogin::of(org);
    let lake = link_part(session, org, link).await?;
    let seen = observe(session, &login)
        .await
        .map_err(|err| fail(login.database(), err))?;
    let Plan {
        mut changes,
        left_out,
        mut skipped,
    } = plan(&login, tables, &seen, lake == LakePart::Ready);

    let until = Instant::now() + SYNC_WAIT;
    let busy = loop {
        let mut held = Vec::new();
        for change in changes {
            match run(session, &change.statements).await {
                Ok(()) => {}
                Err(err) if err.is_lock_busy() => held.push(change),
                Err(err) if err.retry_hint() == RetryHint::Retryable => {
                    return Err(fail(&change.label, err));
                }
                // The next apply makes the view, after the stored table.
                Err(err) if err.sqlstate() == UNDEFINED_TABLE => {}
                Err(err) => {
                    tracing::warn!(
                        table = change.label,
                        sqlstate = err.sqlstate(),
                        error = err.redacted_message(),
                        "no view for the database login"
                    );
                    skipped.insert(change.label);
                }
            }
        }
        if held.is_empty() || Instant::now() >= until {
            break held.into_iter().map(|change| change.label).collect();
        }
        changes = held;
        sleep(SYNC_PAUSE).await;
    };
    Ok(Synced {
        lake,
        left_out: left_out.into_iter().collect(),
        skipped: skipped.into_iter().collect(),
        busy,
    })
}

/// Drops stair's view of `table`, what it reads and the table's saved rows, in a transaction of
/// its own that waits one second at most. Nothing when the table has no view.
pub(crate) async fn drop_view_of(
    session: &mut PgSession,
    table: TableId,
) -> Result<(), WriteError> {
    let Some(label) = view_of(session, table).await? else {
        return Ok(());
    };
    run(session, &drop_statements(&label, table)?).await
}

/// The name of stair's view of `table` in `public`, when there is one.
pub(crate) async fn view_of(
    session: &mut PgSession,
    table: TableId,
) -> Result<Option<ObjectName>, WriteError> {
    Ok(view_marks(session)
        .await?
        .into_iter()
        .find_map(|(name, id)| (id == table).then(|| ObjectName::new(name))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn login() -> AppLogin {
        AppLogin::of(&OrgId::new("acme"))
    }

    fn lake(id: u128, label: &str, columns: &[&str], takes_rows: bool) -> AppTable {
        AppTable {
            id: TableId(Uuid::from_u128(id)),
            label: ObjectName::new(label),
            columns: (1u32..)
                .zip(columns)
                .map(|(id, name)| AppColumn {
                    id,
                    ddl: ColumnDdl {
                        name: ColumnName::new(*name),
                        ty: LogicalType::BigInt,
                        nullable: true,
                    },
                })
                .collect(),
            body: AppBody::Lake {
                takes_rows,
                key: Vec::new(),
            },
        }
    }

    fn holds(label: &str, id: u128, columns: &[&str], rights: &str) -> Seen {
        let mut seen = Seen::default();
        seen.views
            .insert(label.to_owned(), TableId(Uuid::from_u128(id)));
        seen.relations.insert(label.to_owned(), rights.to_owned());
        seen.columns.insert(
            label.to_owned(),
            columns
                .iter()
                .map(|name| ((*name).to_owned(), "bigint".to_owned()))
                .collect(),
        );
        seen
    }

    /// The statements of every change, as text.
    fn sql(plan: &Plan) -> String {
        plan.changes
            .iter()
            .flat_map(|change| &change.statements)
            .map(|statement| format!("{};\n", statement.sql()))
            .collect()
    }

    #[test]
    fn p1313_a_view_that_fits_is_left_alone() {
        let seen = holds("events", 1, &["a", "b"], "INSERT,SELECT");

        let planned = plan(
            &login(),
            &[lake(1, "events", &["a", "b"], true)],
            &seen,
            true,
        );

        assert!(planned.changes.is_empty(), "{}", sql(&planned));
    }

    #[test]
    fn p1313_a_new_column_locks_the_view_and_a_lost_one_makes_it_again() {
        let seen = holds("events", 1, &["a", "b"], "INSERT,SELECT");

        let added = sql(&plan(
            &login(),
            &[lake(1, "events", &["a", "b", "c"], true)],
            &seen,
            true,
        ));
        assert!(added.contains("LOCK TABLE public.\"events\""), "{added}");
        assert!(added.contains("ADD COLUMN \"c\""), "{added}");
        assert!(!added.contains("DROP "), "{added}");

        let lost = sql(&plan(
            &login(),
            &[lake(1, "events", &["b"], true)],
            &seen,
            true,
        ));
        assert!(lost.contains("DROP VIEW IF EXISTS public.\"events\""));
        assert!(lost.contains("CREATE FOREIGN TABLE stair_link.\"events\""));
    }

    #[test]
    fn p1313_a_retired_table_loses_the_writes_and_its_saved_rows() {
        let seen = holds("events", 1, &["a"], "INSERT,SELECT");

        let retired = sql(&plan(
            &login(),
            &[lake(1, "events", &["a"], false)],
            &seen,
            false,
        ));

        assert!(
            retired.contains("REVOKE INSERT, UPDATE, DELETE"),
            "{retired}"
        );
        assert!(retired.contains("DELETE FROM stair_meta.saved_row"));
        assert!(!retired.contains("LOCK TABLE"), "{retired}");
    }

    #[test]
    fn p1313_a_view_whose_table_is_gone_is_dropped_also_under_a_new_table() {
        let seen = holds("events", 1, &["a"], "INSERT,SELECT");

        let gone = sql(&plan(&login(), &[], &seen, true));
        assert!(gone.contains("DROP FOREIGN TABLE IF EXISTS stair_link.\"events\""));

        let again = sql(&plan(
            &login(),
            &[lake(2, "events", &["a"], true)],
            &seen,
            true,
        ));
        assert!(again.contains("DROP VIEW IF EXISTS"), "{again}");
        assert!(again.contains("COMMENT ON VIEW public.\"events\" IS 'stair table 0000"));
    }

    #[test]
    fn p1313_a_taken_name_and_a_missing_lake_part_leave_the_table_out() {
        let mut seen = Seen::default();
        seen.relations.insert("events".to_owned(), String::new());

        let taken = plan(&login(), &[lake(1, "events", &["a"], true)], &seen, true);
        assert!(taken.changes.is_empty());
        assert!(taken.skipped.contains("events"));

        let missing = plan(
            &login(),
            &[lake(1, "logs", &["a"], true)],
            &Seen::default(),
            false,
        );
        assert!(missing.changes.is_empty());
        assert!(missing.left_out.contains("logs"));
    }

    #[test]
    fn p1313_columns_that_are_not_known_leave_a_view_as_it_is() {
        let seen = holds("per_day", 1, &["a"], "SELECT");
        let unknown = AppTable::view(TableId(Uuid::from_u128(1)), "per_day", None);

        assert!(plan(&login(), &[unknown], &seen, true).changes.is_empty());
    }
}
