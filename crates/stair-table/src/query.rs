// SPDX-License-Identifier: Apache-2.0
//! Query AST and binding. SQL text stays in `stair-bridge`.

use std::time::Duration;

use stair_bridge::table_sql::{CmpOp, IsTest, OrderBy, Projection, TypedColumn, Where};
use stair_bridge::{ColumnName as SqlName, LogicalType};

use crate::error::{Feature, QueryFault, TableError, deferred, excluded};
use crate::instant::canonical;
use crate::model::{ColumnDecl, ColumnName, DECLARED_HINT_CAP, ResolvedTable};

#[derive(Clone)]
pub struct Bounds {
    pub max_rows: u64,
    pub max_in_list: usize,
    pub max_alias_bytes: usize,
    pub request_timeout: Duration,
    pub statement_timeout_ms: u32,
    pub retry_count: u8,
    pub unavailable_retry_after: Duration,
    /// A statement result ends at a row boundary past this many bytes (P12.43 D-ST7).
    pub max_result_bytes: usize,
    /// Flight statements one org runs at once in this process (P12.43 D-ST7); 4 since the
    /// owner's answer to OQ5 of the Lake read tickets (LR6).
    pub flight_statements_per_org: usize,
    /// How long a Flight statement waits for its org's permit before it is refused (LR6, OQ5).
    pub flight_permit_wait: Duration,
}

impl Default for Bounds {
    fn default() -> Self {
        // shortcut: unmeasured (Q94), replace when S46 measures it
        Self {
            max_rows: 1_000,
            max_in_list: 500,
            max_alias_bytes: 63,
            request_timeout: Duration::from_secs(10),
            statement_timeout_ms: 5_000,
            retry_count: 2,
            unavailable_retry_after: Duration::from_secs(1),
            max_result_bytes: 10 * 1024 * 1024,
            flight_statements_per_org: 4,
            flight_permit_wait: Duration::from_secs(10),
        }
    }
}

impl Bounds {
    /// `Unavailable` carrying the configured retry hint.
    pub(crate) fn unavailable(&self) -> TableError {
        TableError::Unavailable {
            retry_after: self.unavailable_retry_after,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Query {
    pub filter: Vec<Expr>,
    pub select: Option<Vec<SelectItem>>,
    pub order: Vec<OrderItem>,
    pub page: Page,
    pub on_conflict: Option<Vec<String>>,
}

impl Query {
    pub fn empty() -> Self {
        Self {
            filter: Vec::new(),
            select: None,
            order: Vec::new(),
            page: Page {
                offset: 0,
                limit: None,
            },
            on_conflict: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Expr {
    Leaf {
        column: String,
        negated: bool,
        op: Op,
    },
    Group {
        negated: bool,
        logic: Logic,
        terms: Vec<Expr>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Logic {
    And,
    Or,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Cmp(CmpKind, String),
    In(Vec<String>),
    Like {
        case_insensitive: bool,
        pattern: String,
    },
    Is(IsValue),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpKind {
    Eq,
    Neq,
    Gt,
    Gte,
    Lt,
    Lte,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IsValue {
    Null,
    True,
    False,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectItem {
    Star,
    Column {
        alias: Option<String>,
        column: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OrderItem {
    pub column: String,
    pub descending: bool,
    pub nulls: Option<Nulls>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Nulls {
    First,
    Last,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Page {
    pub offset: u64,
    pub limit: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NonEmptyFilter(Vec<Expr>);

impl NonEmptyFilter {
    pub fn new(filter: Vec<Expr>) -> Option<Self> {
        if filter.is_empty() {
            None
        } else {
            Some(Self(filter))
        }
    }

    pub fn exprs(&self) -> &[Expr] {
        &self.0
    }
}

/// Bound read. `filter` terms are ANDed; a caller folds them into `Where::All`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BoundQuery {
    pub filter: Vec<Where>,
    pub projection: Projection,
    pub order: Vec<OrderBy>,
    pub offset: i64,
    pub limit: Option<i64>,
}

pub fn bind(
    query: &Query,
    table: &ResolvedTable,
    bounds: &Bounds,
) -> Result<BoundQuery, TableError> {
    let columns = Columns::of(table);
    let filter = bind_filter(&query.filter, &columns, bounds)?;
    finish(query, &columns, bounds, filter)
}

/// A function's result: the column slice stands for the table and the key is empty.
/// An unordered read sorts by every column, so paging repeats and skips nothing.
pub fn bind_function(
    query: &Query,
    columns: &[ColumnDecl],
    bounds: &Bounds,
) -> Result<BoundQuery, TableError> {
    let columns = Columns { columns, key: &[] };
    let filter = bind_filter(&query.filter, &columns, bounds)?;
    with_default_order(finish(query, &columns, bounds, filter)?, &columns)
}

/// The columns a query binds against: a table's, or a function result's with no key.
pub(crate) struct Columns<'a> {
    columns: &'a [ColumnDecl],
    key: &'a [ColumnName],
}

impl<'a> Columns<'a> {
    fn of(table: &'a ResolvedTable) -> Self {
        Self {
            columns: &table.columns,
            key: &table.key,
        }
    }

    fn declared_hint(&self) -> Vec<String> {
        self.columns
            .iter()
            .take(DECLARED_HINT_CAP)
            .map(|decl| decl.name.as_str().to_owned())
            .collect()
    }
}

/// A REST read binds as is, then takes the default order.
pub(crate) fn bind_operational(
    query: &Query,
    table: &ResolvedTable,
    bounds: &Bounds,
) -> Result<BoundQuery, TableError> {
    with_default_order(bind(query, table, bounds)?, &Columns::of(table))
}

/// An unordered read sorts by the declared key, else by every column, so paging by
/// `offset` repeats and skips nothing (D-CT70).
fn with_default_order(
    mut bound: BoundQuery,
    table: &Columns<'_>,
) -> Result<BoundQuery, TableError> {
    if !bound.order.is_empty() {
        return Ok(bound);
    }
    let names: Vec<&str> = if table.key.is_empty() {
        table
            .columns
            .iter()
            .filter(|decl| logical_of(&decl.data_type).is_some())
            .map(|decl| decl.name.as_str())
            .collect()
    } else {
        table.key.iter().map(|name| name.as_str()).collect()
    };
    let items: Vec<OrderItem> = names
        .into_iter()
        .map(|column| OrderItem {
            column: column.to_owned(),
            descending: false,
            nulls: None,
        })
        .collect();
    bound.order = bind_order(&items, table)?;
    Ok(bound)
}

fn finish(
    query: &Query,
    table: &Columns<'_>,
    bounds: &Bounds,
    filter: Vec<Where>,
) -> Result<BoundQuery, TableError> {
    let projection = bind_select(query.select.as_deref(), table, bounds)?;
    let order = bind_order(&query.order, table)?;
    check_conflict(query.on_conflict.as_deref(), table)?;
    if query.page.offset > i64::MAX as u64 {
        return Err(limit_fault("offset", i64::MAX as u64));
    }
    let limit = cap_limit(query.page.limit, bounds)?;
    let offset = i64::try_from(query.page.offset).unwrap_or(i64::MAX);
    Ok(BoundQuery {
        filter,
        projection,
        order,
        offset,
        limit,
    })
}

fn bind_filter(
    exprs: &[Expr],
    table: &Columns<'_>,
    bounds: &Bounds,
) -> Result<Vec<Where>, TableError> {
    exprs
        .iter()
        .map(|expr| bind_expr(expr, table, bounds))
        .collect()
}

fn bind_expr(expr: &Expr, table: &Columns<'_>, bounds: &Bounds) -> Result<Where, TableError> {
    match expr {
        Expr::Leaf {
            column,
            negated,
            op,
        } => {
            if *negated {
                return Err(deferred(Feature::Negation));
            }
            bind_leaf(column, op, table, bounds)
        }
        Expr::Group {
            negated,
            logic,
            terms,
        } => {
            if *negated {
                return Err(deferred(Feature::Negation));
            }
            if *logic != Logic::Or {
                return Err(deferred(Feature::AndGroup));
            }
            if terms.iter().any(|term| matches!(term, Expr::Group { .. })) {
                return Err(deferred(Feature::NestedGroup));
            }
            let leaves = bind_filter(terms, table, bounds)?;
            Ok(Where::Any(leaves))
        }
    }
}

fn bind_leaf(
    column: &str,
    op: &Op,
    table: &Columns<'_>,
    bounds: &Bounds,
) -> Result<Where, TableError> {
    let decl = find_column(table, column)?;
    let ty = logical_of(&decl.data_type).ok_or_else(excluded)?;
    match op {
        Op::Cmp(kind, value) => Ok(Where::Cmp {
            column: typed(decl, ty),
            op: cmp_op(*kind),
            value: filter_value(ty, value)?,
        }),
        Op::In(values) => {
            if values.len() > bounds.max_in_list {
                return Err(limit_fault("max_in_list", bounds.max_in_list as u64));
            }
            Ok(Where::In {
                column: typed(decl, ty),
                values: values
                    .iter()
                    .map(|value| filter_value(ty, value))
                    .collect::<Result<_, _>>()?,
            })
        }
        Op::Like {
            case_insensitive,
            pattern,
        } => {
            if !matches!(ty, LogicalType::Varchar | LogicalType::Text) {
                return Err(type_fault(like_name(*case_insensitive), ty));
            }
            Ok(Where::Like {
                column: sql_name(decl),
                case_insensitive: *case_insensitive,
                pattern: pattern.clone(),
            })
        }
        Op::Is(value) => {
            let test = match value {
                IsValue::Null => IsTest::Null,
                IsValue::True => IsTest::True,
                IsValue::False => IsTest::False,
            };
            if *value != IsValue::Null && ty != LogicalType::Boolean {
                return Err(type_fault("is", ty));
            }
            Ok(Where::Is {
                column: sql_name(decl),
                test,
            })
        }
    }
}

/// A timestamp filter value in its canonical text, so Postgres and the Lake engine compare
/// the same instant (timestamp input D-TS1). Other types pass through unchanged.
fn filter_value(ty: LogicalType, value: &str) -> Result<String, TableError> {
    match canonical(ty, value) {
        None => Ok(value.to_owned()),
        Some(parsed) => parsed.map_err(|_| type_fault("filter", ty)),
    }
}

fn bind_select(
    select: Option<&[SelectItem]>,
    table: &Columns<'_>,
    bounds: &Bounds,
) -> Result<Projection, TableError> {
    let star = [SelectItem::Star];
    let mut pairs = Vec::new();
    for item in select.unwrap_or(&star) {
        match item {
            SelectItem::Star => {
                pairs.extend(addressable(table).map(|decl| (sql_name(decl), sql_name(decl))));
            }
            SelectItem::Column { alias, column } => {
                let decl = find_column(table, column)?;
                if logical_of(&decl.data_type).is_none() {
                    return Err(excluded());
                }
                let key = alias.as_deref().unwrap_or(column);
                if key.len() > bounds.max_alias_bytes {
                    return Err(limit_fault(
                        "max_alias_bytes",
                        bounds.max_alias_bytes as u64,
                    ));
                }
                pairs.push((sql_name(decl), SqlName::new(key)));
            }
        }
    }
    Projection::new(pairs).ok_or_else(|| invalid(QueryFault::Malformed { position: 0 }))
}

fn bind_order(order: &[OrderItem], table: &Columns<'_>) -> Result<Vec<OrderBy>, TableError> {
    order
        .iter()
        .map(|item| {
            let decl = find_column(table, &item.column)?;
            if logical_of(&decl.data_type).is_none() {
                return Err(excluded());
            }
            Ok(OrderBy {
                column: sql_name(decl),
                descending: item.descending,
                nulls: item.nulls.map(nulls_order),
            })
        })
        .collect()
}

/// `on_conflict` may only name the declared key, each column once, in any order.
fn check_conflict(names: Option<&[String]>, table: &Columns<'_>) -> Result<(), TableError> {
    let Some(names) = names else {
        return Ok(());
    };
    let mut wanted = names.to_vec();
    let mut declared: Vec<&str> = table.key.iter().map(|name| name.as_str()).collect();
    wanted.sort();
    wanted.dedup();
    declared.sort_unstable();
    declared.dedup();
    if wanted.len() != names.len()
        || wanted
            .iter()
            .map(String::as_str)
            .ne(declared.iter().copied())
    {
        return Err(excluded());
    }
    Ok(())
}

fn cap_limit(limit: Option<u64>, bounds: &Bounds) -> Result<Option<i64>, TableError> {
    let cap = bounds.max_rows.min(i64::MAX as u64);
    let requested = limit.unwrap_or(u64::MAX);
    if let Some(value) = limit
        && value > i64::MAX as u64
    {
        return Err(limit_fault("limit", i64::MAX as u64));
    }
    let effective = requested.min(cap);
    Ok(Some(i64::try_from(effective).unwrap_or(i64::MAX)))
}

pub(crate) fn logical_of(data_type: &str) -> Option<LogicalType> {
    match data_type.trim().to_ascii_lowercase().as_str() {
        "integer" => Some(LogicalType::Integer),
        "bigint" => Some(LogicalType::BigInt),
        "double precision" => Some(LogicalType::DoublePrecision),
        "boolean" => Some(LogicalType::Boolean),
        "timestamp" => Some(LogicalType::Timestamp),
        "timestamptz" => Some(LogicalType::Timestamptz),
        "varchar" => Some(LogicalType::Varchar),
        "text" => Some(LogicalType::Text),
        _ => None,
    }
}

pub(crate) fn type_token(ty: LogicalType) -> &'static str {
    match ty {
        LogicalType::Integer => "integer",
        LogicalType::BigInt => "bigint",
        LogicalType::DoublePrecision => "double precision",
        LogicalType::Boolean => "boolean",
        LogicalType::Timestamp => "timestamp",
        LogicalType::Timestamptz => "timestamptz",
        LogicalType::Varchar => "varchar",
        LogicalType::Text => "text",
        LogicalType::Bytea => "bytea",
        LogicalType::Jsonb => "jsonb",
    }
}

fn addressable<'a>(table: &Columns<'a>) -> impl Iterator<Item = &'a ColumnDecl> {
    table
        .columns
        .iter()
        .filter(|decl| logical_of(&decl.data_type).is_some())
}

fn find_column<'a>(table: &Columns<'a>, name: &str) -> Result<&'a ColumnDecl, TableError> {
    table
        .columns
        .iter()
        .find(|decl| decl.name.as_str() == name)
        .ok_or_else(|| {
            invalid(QueryFault::UnknownColumn {
                declared: table.declared_hint(),
            })
        })
}

fn typed(decl: &ColumnDecl, ty: LogicalType) -> TypedColumn {
    TypedColumn {
        name: sql_name(decl),
        ty,
    }
}

fn sql_name(decl: &ColumnDecl) -> SqlName {
    SqlName::new(decl.name.as_str())
}

fn cmp_op(kind: CmpKind) -> CmpOp {
    match kind {
        CmpKind::Eq => CmpOp::Eq,
        CmpKind::Neq => CmpOp::Neq,
        CmpKind::Gt => CmpOp::Gt,
        CmpKind::Gte => CmpOp::Gte,
        CmpKind::Lt => CmpOp::Lt,
        CmpKind::Lte => CmpOp::Lte,
    }
}

fn nulls_order(nulls: Nulls) -> stair_bridge::table_sql::NullsOrder {
    match nulls {
        Nulls::First => stair_bridge::table_sql::NullsOrder::First,
        Nulls::Last => stair_bridge::table_sql::NullsOrder::Last,
    }
}

fn like_name(case_insensitive: bool) -> &'static str {
    if case_insensitive { "ilike" } else { "like" }
}

fn type_fault(operator: &'static str, ty: LogicalType) -> TableError {
    invalid(QueryFault::TypeMismatch {
        operator,
        column_type: type_token(ty),
    })
}

fn limit_fault(limit: &str, n: u64) -> TableError {
    invalid(QueryFault::LimitExceeded {
        limit: limit.to_owned(),
        n,
    })
}

/// The top-level AND of a bound filter.
pub(crate) fn conjunction(filter: Vec<Where>) -> Where {
    match <[Where; 1]>::try_from(filter) {
        Ok([only]) => only,
        Err(many) => Where::All(many),
    }
}

fn invalid(fault: QueryFault) -> TableError {
    TableError::InvalidQuery { fault }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Unsupported;
    use crate::model::{
        ColumnDecl, ColumnName, OrgId, PgRelation, PhysicalTableId, SecretRef, TableName,
        TableShape,
    };
    use stair_codec::WriteMode;

    fn decl(name: &str, ty: &str) -> ColumnDecl {
        ColumnDecl {
            name: ColumnName::new(name),
            data_type: ty.into(),
            nullable: true,
            column_id: 0,
        }
    }

    fn operational(columns: Vec<ColumnDecl>, key: &[&str]) -> ResolvedTable {
        ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new("items"),
            physical: PhysicalTableId::new("phys"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 7,
            columns,
            key: key.iter().copied().map(ColumnName::new).collect(),
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: "acme".into(),
                    table: "items".into(),
                },
                mirrored: false,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new("db"),
            kafka_secret_ref: None,
        }
    }

    fn items() -> ResolvedTable {
        operational(
            vec![
                decl("id", "bigint"),
                decl("name", "varchar"),
                decl("qty", "bigint"),
                decl("active", "boolean"),
                decl("blob", "jsonb"),
            ],
            &["id"],
        )
    }

    fn leaf(column: &str, op: Op) -> Expr {
        Expr::Leaf {
            column: column.into(),
            negated: false,
            op,
        }
    }

    fn order_names(bound: &BoundQuery) -> Vec<&str> {
        bound.order.iter().map(|key| key.column.as_str()).collect()
    }

    #[test]
    fn an_unordered_read_sorts_by_key_else_by_every_orderable_column() {
        let keyed = bind_operational(&Query::empty(), &items(), &Bounds::default()).unwrap();
        assert_eq!(order_names(&keyed), ["id"]);

        let keyless = operational(
            vec![decl("a", "text"), decl("b", "bigint"), decl("c", "jsonb")],
            &[],
        );
        let bound = bind_operational(&Query::empty(), &keyless, &Bounds::default()).unwrap();
        assert_eq!(order_names(&bound), ["a", "b"]);

        let asked = Query {
            order: vec![OrderItem {
                column: "qty".into(),
                descending: true,
                nulls: None,
            }],
            ..Query::empty()
        };
        let bound = bind_operational(&asked, &items(), &Bounds::default()).unwrap();
        assert_eq!(order_names(&bound), ["qty"]);
    }

    #[test]
    fn two_filters_stay_two_where_nodes() {
        let query = Query {
            filter: vec![
                leaf("qty", Op::Cmp(CmpKind::Gt, "2".into())),
                leaf("qty", Op::Cmp(CmpKind::Lte, "5".into())),
            ],
            ..Query::empty()
        };
        let bound = bind(&query, &items(), &Bounds::default()).unwrap();
        assert_eq!(bound.filter.len(), 2);
        assert!(matches!(bound.filter[0], Where::Cmp { op: CmpOp::Gt, .. }));
    }

    #[test]
    fn or_group_is_any() {
        let query = Query {
            filter: vec![Expr::Group {
                negated: false,
                logic: Logic::Or,
                terms: vec![
                    leaf("id", Op::Cmp(CmpKind::Eq, "1".into())),
                    leaf("id", Op::Cmp(CmpKind::Eq, "2".into())),
                ],
            }],
            ..Query::empty()
        };
        let bound = bind(&query, &items(), &Bounds::default()).unwrap();
        assert!(matches!(&bound.filter[0], Where::Any(terms) if terms.len() == 2));
    }

    /// Timestamp input D-TS1: a timestamp filter value is bound in canonical UTC text; one in
    /// neither accepted form is a type mismatch.
    #[test]
    fn timestamp_filter_values_bind_in_canonical_text() {
        let mut table = items();
        table.columns.push(ColumnDecl {
            name: ColumnName::new("at"),
            data_type: "timestamptz".into(),
            nullable: true,
            column_id: 0,
        });
        let query = Query {
            filter: vec![
                leaf("at", Op::Cmp(CmpKind::Gte, "1797888590123000".into())),
                leaf("at", Op::In(vec!["2026-12-21T18:29:50.123-03:00".into()])),
            ],
            ..Query::empty()
        };
        let bound = bind(&query, &table, &Bounds::default()).expect("bound");
        let want = "2026-12-21T21:29:50.123000+00:00";
        assert!(matches!(&bound.filter[0], Where::Cmp { value, .. } if value == want));
        assert!(matches!(&bound.filter[1], Where::In { values, .. } if values == &[want]));

        let refused = Query {
            filter: vec![leaf("at", Op::Cmp(CmpKind::Eq, "yesterday".into()))],
            ..Query::empty()
        };
        assert!(matches!(
            bind(&refused, &table, &Bounds::default()),
            Err(TableError::InvalidQuery {
                fault: QueryFault::TypeMismatch { .. }
            })
        ));
    }

    #[test]
    fn unknown_column_lists_declared_names() {
        let query = Query {
            filter: vec![leaf("nope", Op::Cmp(CmpKind::Eq, "1".into()))],
            ..Query::empty()
        };
        let err = bind(&query, &items(), &Bounds::default()).unwrap_err();
        match err {
            TableError::InvalidQuery {
                fault: QueryFault::UnknownColumn { declared },
            } => {
                assert_eq!(declared, vec!["id", "name", "qty", "active", "blob"]);
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn cmp_keeps_text_and_logical_type() {
        let query = Query {
            filter: vec![leaf("qty", Op::Cmp(CmpKind::Gt, "2".into()))],
            ..Query::empty()
        };
        let bound = bind(&query, &items(), &Bounds::default()).unwrap();
        match &bound.filter[0] {
            Where::Cmp { column, value, .. } => {
                assert_eq!(column.ty, LogicalType::BigInt);
                assert_eq!(value, "2");
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn like_requires_varchar_and_is_null_allows_any() {
        let bounds = Bounds::default();
        let table = items();
        let ilike = Query {
            filter: vec![leaf(
                "name",
                Op::Like {
                    case_insensitive: true,
                    pattern: "a%".into(),
                },
            )],
            ..Query::empty()
        };
        assert!(bind(&ilike, &table, &bounds).is_ok());
        let like_on_int = Query {
            filter: vec![leaf(
                "qty",
                Op::Like {
                    case_insensitive: false,
                    pattern: "1%".into(),
                },
            )],
            ..Query::empty()
        };
        assert!(matches!(
            bind(&like_on_int, &table, &bounds),
            Err(TableError::InvalidQuery {
                fault: QueryFault::TypeMismatch {
                    operator: "like",
                    ..
                }
            })
        ));
        let flag = Query {
            filter: vec![leaf("qty", Op::Is(IsValue::True))],
            ..Query::empty()
        };
        assert!(matches!(
            bind(&flag, &table, &bounds),
            Err(TableError::InvalidQuery {
                fault: QueryFault::TypeMismatch { .. }
            })
        ));
        let null = Query {
            filter: vec![leaf("qty", Op::Is(IsValue::Null))],
            ..Query::empty()
        };
        assert!(bind(&null, &table, &bounds).is_ok());
        let truth = Query {
            filter: vec![leaf("active", Op::Is(IsValue::False))],
            ..Query::empty()
        };
        assert!(bind(&truth, &table, &bounds).is_ok());
    }

    #[test]
    fn star_skips_untyped_and_alias_renames_key() {
        let query = Query {
            select: Some(vec![
                SelectItem::Star,
                SelectItem::Column {
                    alias: Some("label".into()),
                    column: "name".into(),
                },
            ]),
            ..Query::empty()
        };
        let bound = bind(&query, &items(), &Bounds::default()).unwrap();
        let expect = Projection::new(vec![
            (SqlName::new("id"), SqlName::new("id")),
            (SqlName::new("name"), SqlName::new("name")),
            (SqlName::new("qty"), SqlName::new("qty")),
            (SqlName::new("active"), SqlName::new("active")),
            (SqlName::new("name"), SqlName::new("label")),
        ])
        .unwrap();
        assert_eq!(bound.projection, expect);
    }

    #[test]
    fn order_uses_column_not_alias_and_conflict_must_be_the_key() {
        let mut query = Query {
            select: Some(vec![SelectItem::Column {
                alias: Some("label".into()),
                column: "name".into(),
            }]),
            order: vec![OrderItem {
                column: "label".into(),
                descending: false,
                nulls: None,
            }],
            ..Query::empty()
        };
        assert!(matches!(
            bind(&query, &items(), &Bounds::default()),
            Err(TableError::InvalidQuery {
                fault: QueryFault::UnknownColumn { .. }
            })
        ));
        query.order[0].column = "id".into();
        query.on_conflict = Some(vec!["name".into()]);
        assert!(matches!(
            bind(&query, &items(), &Bounds::default()),
            Err(TableError::NotSupported {
                what: Unsupported::Excluded
            })
        ));
        query.on_conflict = Some(vec!["id".into()]);
        assert!(bind(&query, &items(), &Bounds::default()).is_ok());
    }

    #[test]
    fn limit_and_in_list_and_alias_honor_bounds() {
        let bounds = Bounds {
            max_rows: 10,
            max_in_list: 2,
            max_alias_bytes: 3,
            ..Bounds::default()
        };
        let mut query = Query {
            page: Page {
                offset: 0,
                limit: Some(50),
            },
            ..Query::empty()
        };
        let bound = bind(&query, &items(), &bounds).unwrap();
        assert_eq!(bound.limit, Some(10));
        query.page.limit = None;
        assert_eq!(bind(&query, &items(), &bounds).unwrap().limit, Some(10));
        query.filter = vec![leaf("id", Op::In(vec!["1".into(), "2".into()]))];
        assert!(bind(&query, &items(), &bounds).is_ok());
        query.filter = vec![leaf("id", Op::In(vec!["1".into(), "2".into(), "3".into()]))];
        assert!(matches!(
            bind(&query, &items(), &bounds),
            Err(TableError::InvalidQuery {
                fault: QueryFault::LimitExceeded { .. }
            })
        ));
        query.filter.clear();
        query.select = Some(vec![SelectItem::Column {
            alias: Some("long".into()),
            column: "id".into(),
        }]);
        assert!(matches!(
            bind(&query, &items(), &bounds),
            Err(TableError::InvalidQuery {
                fault: QueryFault::LimitExceeded { .. }
            })
        ));
    }

    #[test]
    fn untyped_column_is_not_addressable() {
        let query = Query {
            filter: vec![leaf("blob", Op::Cmp(CmpKind::Eq, "1".into()))],
            ..Query::empty()
        };
        assert!(matches!(
            bind(&query, &items(), &Bounds::default()),
            Err(TableError::NotSupported {
                what: Unsupported::Excluded
            })
        ));
    }

    #[test]
    fn negated_and_nested_stay_deferred() {
        let negated = Query {
            filter: vec![Expr::Leaf {
                column: "id".into(),
                negated: true,
                op: Op::Cmp(CmpKind::Eq, "1".into()),
            }],
            ..Query::empty()
        };
        assert!(matches!(
            bind(&negated, &items(), &Bounds::default()),
            Err(TableError::NotSupported {
                what: Unsupported::Deferred(Feature::Negation)
            })
        ));
        let nested = Query {
            filter: vec![Expr::Group {
                negated: false,
                logic: Logic::Or,
                terms: vec![Expr::Group {
                    negated: false,
                    logic: Logic::Or,
                    terms: vec![leaf("id", Op::Cmp(CmpKind::Eq, "1".into()))],
                }],
            }],
            ..Query::empty()
        };
        assert!(matches!(
            bind(&nested, &items(), &Bounds::default()),
            Err(TableError::NotSupported {
                what: Unsupported::Deferred(Feature::NestedGroup)
            })
        ));
    }
}
