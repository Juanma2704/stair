// SPDX-License-Identifier: Apache-2.0
//! Resolve every relation through the path org's directory, then choose the engine
//! (P12.43 D-ST2, D-ST3, D-ST5).

use super::Engine;
use super::validate::Scan;
use crate::error::{QueryFault, Refusal, TableError, Unsupported};
use crate::gate::Privilege;
use crate::model::{OrgId, Principal, ResolvedTable, TableName, TableShape};
use crate::service::TableService;

fn refuse(error: TableError) -> Refusal {
    Refusal {
        error,
        schema_revision: None,
        token_decoded: false,
    }
}

/// A lookup or a permission refusal, as opposed to a store or engine failure. The Table API
/// records these: a new one also goes in its `RefusedName::mark`.
pub(super) fn refuses_name(error: &TableError) -> bool {
    matches!(
        error,
        TableError::NotFound | TableError::Unauthorized | TableError::McpOff
    )
}

/// Every name goes through `TableService::resolve` for the path org, so a table of another
/// org and a table that exists nowhere both answer the same `NotFound`. The first miss ends it.
pub(super) async fn resolve(
    service: &TableService,
    org: &OrgId,
    caller: &Principal,
    scan: &Scan,
    refused: &mut Option<TableName>,
) -> Result<Vec<ResolvedTable>, Refusal> {
    let mut tables = Vec::with_capacity(scan.relations.len());
    for name in &scan.relations {
        let table = service.resolve(org, caller, name).await;
        if table.as_ref().is_err_and(|no| refuses_name(&no.error)) {
            *refused = Some(name.clone());
        }
        tables.push(table?);
    }
    Ok(tables)
}

/// A CTE alias that names a table the caller may read is refused: the rewrite goes by name.
/// Runs after `require_readable`, and a table the caller may not read answers like an unknown
/// alias, so the alias never shows a table the caller cannot see.
pub(super) async fn check_aliases(
    service: &TableService,
    org: &OrgId,
    caller: &Principal,
    scan: &Scan,
) -> Result<(), Refusal> {
    for alias in &scan.cte_aliases {
        let named = service
            .resolve(org, caller, &TableName::new(alias.clone()))
            .await;
        let visible = match named {
            Ok(table) => service.gate_alone(&table, caller, Privilege::Read).await,
            Err(refused) => Err(refused),
        };
        match visible {
            Ok(()) => {
                return Err(refuse(TableError::InvalidQuery {
                    fault: QueryFault::SqlSyntax,
                }));
            }
            Err(Refusal {
                error: TableError::NotFound,
                ..
            }) => {}
            Err(other) => return Err(other),
        }
    }
    Ok(())
}

/// Operational only is Postgres. A Lake or Batch table makes it Iceberg, and every Operational
/// table then needs its mirror. `EXPLAIN` stays on Postgres.
pub(super) fn choose(tables: &[ResolvedTable], explain: bool) -> Result<Engine, TableError> {
    if tables.is_empty() {
        return Err(TableError::InvalidQuery {
            fault: QueryFault::NoTable,
        });
    }
    let operational = |table: &ResolvedTable| match table.shape {
        TableShape::Operational { .. } => true,
        TableShape::Lake { .. } | TableShape::View { .. } => false,
    };
    if tables.iter().all(operational) {
        return Ok(Engine::Postgres);
    }
    if explain {
        return Err(TableError::NotSupported {
            what: Unsupported::Excluded,
        });
    }
    let unmirrored = tables.iter().find(|table| match table.shape {
        TableShape::Operational { mirrored, .. } => !mirrored,
        TableShape::Lake { .. } | TableShape::View { .. } => false,
    });
    match unmirrored {
        Some(table) => Err(TableError::NotSupported {
            what: Unsupported::Unmirrored {
                table: table.name.as_str().to_owned(),
            },
        }),
        None => Ok(Engine::Iceberg),
    }
}
