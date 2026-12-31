// SPDX-License-Identifier: Apache-2.0
//! Table-kind capability. The stage gate runs before [`check`].

use crate::error::{Feature, QueryFault, TableError, deferred, excluded};
use crate::model::{ColumnDecl, ResolvedTable, TableKind, TableShape};
use crate::query::{self, Expr, Logic, Query};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Method {
    Get,
    Post,
    Patch,
    Delete,
    Head,
    Other,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capabilities {
    pub read: bool,
    pub select: bool,
    pub order: bool,
    pub limit_offset: bool,
    pub or_group: bool,
    pub insert: bool,
    pub upsert: bool,
    pub upsert_needs_on_conflict: bool,
    pub update: bool,
    pub delete: bool,
    pub representation: bool,
    pub idempotency_key: bool,
}

pub struct RouteRequest<'a> {
    pub method: Method,
    pub query: &'a Query,
    pub count_exact: bool,
    pub expect_one: bool,
    pub merge_duplicates: bool,
    pub representation: bool,
    pub idempotency_key: bool,
}

pub fn capabilities(table: &ResolvedTable) -> Capabilities {
    if matches!(table.shape, TableShape::View { .. }) {
        return Capabilities {
            read: true,
            select: true,
            order: true,
            limit_offset: true,
            or_group: true,
            insert: false,
            upsert: false,
            upsert_needs_on_conflict: false,
            update: false,
            delete: false,
            representation: false,
            idempotency_key: false,
        };
    }
    match table.kind() {
        TableKind::Operational => Capabilities {
            read: true,
            select: true,
            order: true,
            limit_offset: true,
            or_group: true,
            insert: true,
            upsert: true,
            upsert_needs_on_conflict: false,
            update: true,
            delete: true,
            representation: true,
            idempotency_key: true,
        },
        TableKind::Lake => {
            let keyed = table.write_mode == stair_codec::WriteMode::Upsert && !table.key.is_empty();
            Capabilities {
                read: true,
                select: true,
                order: true,
                limit_offset: true,
                or_group: true,
                insert: !keyed,
                upsert: keyed,
                upsert_needs_on_conflict: keyed,
                update: false,
                delete: keyed,
                representation: false,
                idempotency_key: false,
            }
        }
    }
}

pub fn column_operators(column: &ColumnDecl) -> &'static [&'static str] {
    const CMP: &[&str] = &["eq", "neq", "gt", "gte", "lt", "lte", "in", "is"];
    const TEXT: &[&str] = &["eq", "neq", "gt", "gte", "lt", "lte", "in", "is", "ilike"];
    const NONE: &[&str] = &[];
    match query::logical_of(&column.data_type) {
        Some(stair_bridge::LogicalType::Varchar | stair_bridge::LogicalType::Text) => TEXT,
        Some(_) => CMP,
        None => NONE,
    }
}

pub fn check(table: &ResolvedTable, request: &RouteRequest<'_>) -> Result<(), TableError> {
    let is_write = matches!(
        request.method,
        Method::Post | Method::Patch | Method::Delete
    );
    if is_write && (!table.shape.accepts_writes() || table.engine_owned) {
        return Err(TableError::ReadOnlyTable);
    }
    if request.count_exact {
        return Err(deferred(Feature::CountExact));
    }
    if request.expect_one {
        return Err(deferred(Feature::SingleObject));
    }
    let caps = capabilities(table);
    match request.method {
        Method::Get => check_read(request, caps),
        Method::Post => check_post(request, caps),
        Method::Patch => check_write(request, caps, caps.update),
        Method::Delete => check_write(request, caps, caps.delete),
        Method::Head => Err(deferred(Feature::Head)),
        Method::Other => Err(excluded()),
    }
}

fn check_read(request: &RouteRequest<'_>, caps: Capabilities) -> Result<(), TableError> {
    if !caps.read {
        return Err(excluded());
    }
    let query = request.query;
    if !query.order.is_empty() && !caps.order {
        return Err(excluded());
    }
    if (query.page.limit.is_some() || query.page.offset != 0) && !caps.limit_offset {
        return Err(excluded());
    }
    if query.filter.iter().any(is_or_group) && !caps.or_group {
        return Err(excluded());
    }
    if query.on_conflict.is_some() || request.merge_duplicates {
        return Err(excluded());
    }
    Ok(())
}

/// The idempotency key and the returned representation, for both write verbs.
fn check_reply_options(request: &RouteRequest<'_>, caps: Capabilities) -> Result<(), TableError> {
    if (request.idempotency_key && !caps.idempotency_key)
        || (request.representation && !caps.representation)
    {
        return Err(excluded());
    }
    Ok(())
}

fn check_post(request: &RouteRequest<'_>, caps: Capabilities) -> Result<(), TableError> {
    check_reply_options(request, caps)?;
    let has_conflict = request.query.on_conflict.is_some();
    if request.merge_duplicates {
        if !caps.upsert {
            return Err(excluded());
        }
        if caps.upsert_needs_on_conflict && !has_conflict {
            return Err(excluded());
        }
        return Ok(());
    }
    if has_conflict && (caps.upsert_needs_on_conflict || !caps.upsert) {
        return Err(excluded());
    }
    if !caps.insert {
        return Err(excluded());
    }
    Ok(())
}

fn check_write(
    request: &RouteRequest<'_>,
    caps: Capabilities,
    allowed: bool,
) -> Result<(), TableError> {
    if !allowed {
        return Err(excluded());
    }
    check_reply_options(request, caps)?;
    if !request.query.order.is_empty()
        || request.query.page.limit.is_some()
        || request.query.page.offset != 0
        || request.query.on_conflict.is_some()
    {
        return Err(excluded());
    }
    if request.query.filter.is_empty() {
        return Err(TableError::InvalidQuery {
            fault: QueryFault::FilterRequired,
        });
    }
    Ok(())
}

fn is_or_group(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::Group {
            logic: Logic::Or,
            ..
        }
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Unsupported;
    use crate::model::{
        ColumnDecl, ColumnName, LakeProducer, OrgId, PgRelation, PhysicalTableId, SecretRef,
        TableName, TableShape, WriterId,
    };
    use crate::query::{CmpKind, Op, OrderItem, Page, Query, SelectItem};
    use stair_codec::WriteMode;
    use stair_log::StreamId;

    fn table(owner_lake: bool, mode: WriteMode, key: &[&str]) -> ResolvedTable {
        let columns = vec![
            ColumnDecl {
                name: ColumnName::new("id"),
                data_type: "bigint".into(),
                nullable: false,
                column_id: 0,
            },
            ColumnDecl {
                name: ColumnName::new("name"),
                data_type: "varchar".into(),
                nullable: true,
                column_id: 0,
            },
        ];
        let shape = if owner_lake {
            TableShape::Lake {
                producer: LakeProducer::KafkaTopic,
                stream: StreamId::new("items"),
                sink_writer: WriterId::new("sink"),
                layout: crate::model::test_layout(),
            }
        } else {
            TableShape::Operational {
                relation: PgRelation {
                    schema: "acme".into(),
                    table: "items".into(),
                },
                mirrored: false,
                synced: false,
            }
        };
        ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new("items"),
            physical: PhysicalTableId::new("phys"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 1,
            columns,
            key: key.iter().copied().map(ColumnName::new).collect(),
            write_mode: mode,
            barrier_open: false,
            read_only: false,
            shape,
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new("db"),
            kafka_secret_ref: None,
        }
    }

    fn req(method: Method, query: &Query) -> RouteRequest<'_> {
        RouteRequest {
            method,
            query,
            count_exact: false,
            expect_one: false,
            merge_duplicates: false,
            representation: false,
            idempotency_key: false,
        }
    }

    #[test]
    fn an_engine_owned_table_is_readable_and_every_write_is_refused() {
        let mut files = table(false, WriteMode::Upsert, &["id"]);
        files.engine_owned = true;
        let query = Query::empty();
        assert_eq!(check(&files, &req(Method::Get, &query)), Ok(()));
        for method in [Method::Post, Method::Patch, Method::Delete] {
            assert_eq!(
                check(&files, &req(method, &query)),
                Err(TableError::ReadOnlyTable),
                "{method:?}"
            );
        }
    }

    #[test]
    fn capabilities_agree_with_check() {
        let cases = [
            table(false, WriteMode::Upsert, &["id"]),
            table(true, WriteMode::Upsert, &["id"]),
            table(true, WriteMode::AppendOnly, &[]),
        ];
        for table in cases {
            let caps = capabilities(&table);
            let empty = Query::empty();
            assert_eq!(
                check(&table, &req(Method::Get, &empty)).is_ok(),
                caps.read,
                "{caps:?}"
            );
            let ordered = Query {
                order: vec![OrderItem {
                    column: "id".into(),
                    descending: false,
                    nulls: None,
                }],
                ..Query::empty()
            };
            assert_eq!(
                check(&table, &req(Method::Get, &ordered)).is_ok(),
                caps.read && caps.order
            );
            let paged = Query {
                page: Page {
                    offset: 1,
                    limit: Some(1),
                },
                ..Query::empty()
            };
            assert_eq!(
                check(&table, &req(Method::Get, &paged)).is_ok(),
                caps.read && caps.limit_offset
            );
            let mut post = req(Method::Post, &empty);
            assert_eq!(check(&table, &post).is_ok(), caps.insert);
            let conflict = Query {
                on_conflict: Some(vec!["id".into()]),
                ..Query::empty()
            };
            post = req(Method::Post, &conflict);
            post.merge_duplicates = true;
            assert_eq!(check(&table, &post).is_ok(), caps.upsert);
            let filtered = Query {
                filter: vec![crate::query::Expr::Leaf {
                    column: "id".into(),
                    negated: false,
                    op: Op::Cmp(CmpKind::Eq, "1".into()),
                }],
                ..Query::empty()
            };
            assert_eq!(
                check(&table, &req(Method::Patch, &filtered)).is_ok(),
                caps.update
            );
            assert_eq!(
                check(&table, &req(Method::Delete, &filtered)).is_ok(),
                caps.delete
            );
        }
    }

    #[test]
    fn column_operators_follow_the_type_for_every_table_kind() {
        let op = table(false, WriteMode::Upsert, &["id"]);
        assert_eq!(
            column_operators(&op.columns[0]),
            ["eq", "neq", "gt", "gte", "lt", "lte", "in", "is"]
        );
        assert!(column_operators(&op.columns[1]).contains(&"ilike"));
        let lake = table(true, WriteMode::AppendOnly, &[]);
        assert_eq!(
            column_operators(&lake.columns[0]),
            column_operators(&op.columns[0])
        );
    }

    #[test]
    fn a_keyless_lake_table_takes_the_operational_read_features() {
        let lake = table(true, WriteMode::AppendOnly, &[]);
        let ordered = Query {
            order: vec![OrderItem {
                column: "id".into(),
                descending: true,
                nulls: None,
            }],
            page: Page {
                offset: 1,
                limit: Some(1),
            },
            ..Query::empty()
        };
        assert!(check(&lake, &req(Method::Get, &ordered)).is_ok());
        assert!(!capabilities(&lake).update && !capabilities(&lake).upsert);
    }

    #[test]
    fn empty_filter_on_patch_is_invalid_and_deferred_flags_lose() {
        let op = table(false, WriteMode::Upsert, &["id"]);
        assert!(matches!(
            check(&op, &req(Method::Delete, &Query::empty())),
            Err(TableError::InvalidQuery {
                fault: QueryFault::FilterRequired
            })
        ));
        let empty = Query::empty();
        let mut counted = req(Method::Get, &empty);
        counted.count_exact = true;
        assert!(matches!(
            check(&op, &counted),
            Err(TableError::NotSupported {
                what: Unsupported::Deferred(Feature::CountExact)
            })
        ));
        let lake = table(true, WriteMode::AppendOnly, &[]);
        let selected = Query {
            select: Some(vec![SelectItem::Column {
                alias: None,
                column: "id".into(),
            }]),
            ..Query::empty()
        };
        assert!(check(&lake, &req(Method::Get, &selected)).is_ok());
    }
}
