// SPDX-License-Identifier: Apache-2.0
//! Stage 1 reads: Operational through `render_select` in the org database; Lake through the
//! `LakeEngine`, which opens no org database session (D-IC10).

use stair_bridge::table_sql::{Isolation, Select, Source, Target, render_select};
use stair_bridge::{ObjectName, PgSchema, PgSession};

use crate::error::{QueryFault, RecordFault, TableError};
use crate::gate::Privilege;
use crate::lake_read::{LakeEngine, render_lake_select};
use crate::model::{PgRelation, ReadReply, ReadRequest, ResolvedTable, TableShape};
use crate::orgdb::{OrgDatabases, OrgSession};
use crate::query::{BoundQuery, Bounds, bind_operational, conjunction};
use crate::token::{LogFormat, PositionToken};

/// Runs after `TableService` has checked the schema revision and the
/// capability, so it re-checks neither.
pub async fn read_table(
    orgs: &OrgDatabases,
    bounds: &Bounds,
    table: &ResolvedTable,
    request: &ReadRequest,
    log_format: LogFormat,
) -> Result<ReadReply, TableError> {
    let Some(relation) = table.pg_relation() else {
        tracing::error!("an Operational read was asked for a Lake table");
        return Err(TableError::NotFound);
    };
    let bound = bind_read(bounds, table, request)?;
    let token = decode_token(request.token.as_deref(), table, log_format)?;
    read_operational(orgs, bounds, table, request, relation, &bound, token).await
}

/// A Lake read: the Operational read capabilities, answered by the `LakeEngine`. `engine` is
/// `None` when no engine is configured, which is a transient refusal. No org database
/// session opens (D-IC10).
pub async fn read_lake(
    engine: Option<&dyn LakeEngine>,
    bounds: &Bounds,
    table: &ResolvedTable,
    request: &ReadRequest,
    log_format: LogFormat,
) -> Result<ReadReply, TableError> {
    if is_unrun_output(table) {
        let token = decode_token(request.token.as_deref(), table, log_format)?;
        return Ok(no_rows(request, token, table));
    }
    let bound = bind_read(bounds, table, request)?;
    let token = decode_token(request.token.as_deref(), table, log_format)?;
    let engine = engine.ok_or_else(|| bounds.unavailable())?;
    let select = render_lake_select(&table.name, &bound)?;
    let page = engine.read(&table.org, &select).await?;
    let page = Page {
        rows: page.rows,
        body: page.body,
    };
    Ok(reply(
        page,
        &bound,
        false,
        request.query.page.offset,
        token,
        table,
    ))
}

/// A view whose table the engine does not know yet has no columns (D-BI7). Before
/// the first run a read answers no rows, so no query term is bound against an empty list.
fn is_unrun_output(table: &ResolvedTable) -> bool {
    matches!(table.shape, TableShape::View { .. }) && table.columns.is_empty()
}

fn no_rows(request: &ReadRequest, token: PositionToken, table: &ResolvedTable) -> ReadReply {
    ReadReply {
        body: "[]".to_owned(),
        offset: request.query.page.offset,
        rows: 0,
        more: false,
        total: None,
        token: token.encode(),
        schema_revision: table.schema_revision,
    }
}

fn bind_read(
    bounds: &Bounds,
    table: &ResolvedTable,
    request: &ReadRequest,
) -> Result<BoundQuery, TableError> {
    bind_operational(&request.query, table, bounds)
}

async fn read_operational(
    orgs: &OrgDatabases,
    bounds: &Bounds,
    table: &ResolvedTable,
    request: &ReadRequest,
    relation: &PgRelation,
    bound: &BoundQuery,
    token: PositionToken,
) -> Result<ReadReply, TableError> {
    let mut lease = orgs.session(table, &request.principal, bounds).await?;
    let db = lease.db();
    db.begin_with(Isolation::ReadCommitted, bounds.statement_timeout_ms)
        .await
        .map_err(|error| classify_select(error.sqlstate(), bounds))?;
    if let Err(refused) = lease.gate(table, &request.principal, Privilege::Read).await {
        roll_back(lease).await;
        return Err(refused);
    }
    match select_page(lease.db(), relation, bound, bounds).await {
        Ok(page) => match lease.db().commit().await {
            Ok(_) => {
                lease.release();
                Ok(reply(
                    page,
                    bound,
                    true,
                    request.query.page.offset,
                    token,
                    table,
                ))
            }
            Err(error) => Err(classify_select(error.sqlstate(), bounds)),
        },
        Err(error) => {
            roll_back(lease).await;
            Err(error)
        }
    }
}

struct Page {
    rows: u64,
    body: String,
}

async fn select_page(
    db: &mut PgSession,
    relation: &PgRelation,
    bound: &BoundQuery,
    bounds: &Bounds,
) -> Result<Page, TableError> {
    let schema = PgSchema::new(&relation.schema).map_err(|_| {
        tracing::error!("declared schema is not a plain identifier");
        TableError::NotFound
    })?;
    let object = ObjectName::new(relation.table.clone());
    let filter = conjunction(bound.filter.clone());
    let stmt = render_select(&Select {
        source: Source::Relation(Target {
            schema: &schema,
            table: &object,
        }),
        projection: &bound.projection,
        filter: Some(&filter),
        order: &bound.order,
        limit: bound.limit,
        offset: bound.offset,
    });
    let cells = db
        .query_row_text(&stmt)
        .await
        .map_err(|error| classify_select(error.sqlstate(), bounds))?;
    let rows = cells
        .get(1)
        .and_then(|cell| cell.as_deref())
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| bounds.unavailable())?;
    let body = cells
        .get(2)
        .cloned()
        .flatten()
        .unwrap_or_else(|| "[]".to_owned());
    Ok(Page { rows, body })
}

fn decode_token(
    text: Option<&str>,
    table: &ResolvedTable,
    log_format: LogFormat,
) -> Result<PositionToken, TableError> {
    match text {
        None => Ok(PositionToken::for_table(table.physical.clone(), log_format)),
        Some(text) => PositionToken::decode(text, &table.physical, &log_format),
    }
}

/// `page.rows` counts the fetched rows, one beyond the bound at most; the body holds the bound.
fn reply(
    page: Page,
    bound: &BoundQuery,
    operational: bool,
    offset: u64,
    token: PositionToken,
    table: &ResolvedTable,
) -> ReadReply {
    let page_bound = bound.limit.map_or(u64::MAX, |limit| limit as u64);
    ReadReply {
        body: page.body,
        offset,
        rows: page.rows.min(page_bound),
        more: operational && page_bound > 0 && page.rows > page_bound,
        total: None,
        token: token.encode(),
        schema_revision: table.schema_revision,
    }
}

async fn roll_back(mut lease: OrgSession) {
    if lease.db().rollback().await.is_ok() {
        lease.release();
    }
}

fn classify_select(sqlstate: &str, bounds: &Bounds) -> TableError {
    match sqlstate {
        "22P02" | "22003" | "22007" | "22008" => TableError::InvalidQuery {
            fault: QueryFault::TypeMismatch {
                operator: "filter",
                column_type: "declared",
            },
        },
        "23502" | "23514" | "22001" => TableError::InvalidRecord {
            row: None,
            reason: RecordFault::BadType,
        },
        "42501" => TableError::Unauthorized,
        "42P01" | "42703" => {
            tracing::error!(sqlstate, "declared relation does not match the database");
            TableError::NotFound
        }
        _ => bounds.unavailable(),
    }
}
