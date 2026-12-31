// SPDX-License-Identifier: Apache-2.0
//! Rewrites relations, clamps the limit, binds parameters and renders (P12.43 PD3, PD4, PD5).
//!
//! The text that leaves here is rendered from the validated tree, never from the caller's
//! string. Only this module and `validate` build a [`LakeStatement`].

use std::collections::HashMap;
use std::ops::ControlFlow;

use sqlparser::ast::{
    CastKind, DataType, Expr, Ident, LimitClause, ObjectName, ObjectNamePart, Query, Statement,
    TableAlias, TableFactor, TimezoneInfo, Value, VisitMut, VisitorMut, visit_expressions_mut,
};
use stair_bridge::table_sql::Param;

use super::validate::{BoundParam, Scopes, ValidatedStatement, folded, marker_name};
use super::{Engine, ParamType};
use crate::error::{QueryFault, TableError};
use crate::lake_read::{LakeStatement, quote_literal};
use crate::model::{ResolvedTable, Scalar, TableShape};

/// A Postgres statement and its `$n` binds. `explain` runs without the column wrapper.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PgStatement {
    pub(crate) sql: String,
    pub(crate) params: Vec<Param>,
    pub(crate) explain: bool,
}

pub(crate) enum Rendered {
    Postgres(PgStatement),
    Flight(LakeStatement),
}

fn invalid() -> TableError {
    TableError::InvalidQuery {
        fault: QueryFault::SqlSyntax,
    }
}

/// `row_limit + 1` rows at most leave the engine, so `truncated` needs no count.
pub(crate) fn render(
    validated: ValidatedStatement,
    tables: &[ResolvedTable],
    row_limit: u64,
) -> Result<Rendered, TableError> {
    let (mut tree, engine, explain, params) = validated.into_parts();
    let params: HashMap<String, BoundParam> = params.into_iter().collect();
    if engine == Engine::Postgres {
        rewrite_relations(&mut tree, tables);
    }
    if let Statement::Query(query) = &mut tree {
        clamp(query, row_limit, &params)?;
    }
    match engine {
        Engine::Postgres => {
            let params = bind_postgres(&mut tree, &params);
            Ok(Rendered::Postgres(PgStatement {
                sql: tree.to_string(),
                params,
                explain,
            }))
        }
        Engine::Iceberg => {
            bind_flight(&mut tree, &params);
            Ok(Rendered::Flight(LakeStatement::new(tree.to_string())))
        }
    }
}

/// A directory name becomes its `PgRelation`. A table without an alias is aliased to its
/// directory name, so `orders.id` still resolves.
struct Relations<'a> {
    scopes: Scopes,
    tables: HashMap<&'a str, &'a ResolvedTable>,
}

fn rewrite_relations(tree: &mut Statement, tables: &[ResolvedTable]) {
    let mut rewriter = Relations {
        scopes: Scopes::default(),
        tables: tables.iter().map(|t| (t.name.as_str(), t)).collect(),
    };
    let _ = tree.visit(&mut rewriter);
}

impl VisitorMut for Relations<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        self.scopes.enter(query);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &mut Query) -> ControlFlow<()> {
        self.scopes.leave(query);
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &mut TableFactor) -> ControlFlow<()> {
        let TableFactor::Table { name, alias, .. } = factor else {
            return ControlFlow::Continue(());
        };
        let [ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
            return ControlFlow::Continue(());
        };
        let original = ident.clone();
        let key = folded(&original);
        if self.scopes.is_cte(&key) {
            return ControlFlow::Continue(());
        }
        let Some(TableShape::Operational { relation, .. }) =
            self.tables.get(key.as_str()).map(|t| &t.shape)
        else {
            return ControlFlow::Continue(());
        };
        *name = ObjectName::from(vec![
            Ident::with_quote('"', relation.schema.clone()),
            Ident::with_quote('"', relation.table.clone()),
        ]);
        if alias.is_none() {
            *alias = Some(TableAlias {
                explicit: true,
                name: original,
                columns: Vec::new(),
                at: None,
            });
        }
        ControlFlow::Continue(())
    }
}

/// `LIMIT min(own, row_limit + 1)`. A limit or offset marker becomes its number here, so no
/// bind is left for it. Anything that is not an integer or an `Int` marker is refused.
fn clamp(
    query: &mut Query,
    row_limit: u64,
    params: &HashMap<String, BoundParam>,
) -> Result<(), TableError> {
    let cap = row_limit.saturating_add(1);
    let (limit, offset) = match query.limit_clause.take() {
        None => (None, None),
        Some(LimitClause::LimitOffset { limit, offset, .. }) => (limit, offset),
        Some(other @ LimitClause::OffsetCommaLimit { .. }) => {
            query.limit_clause = Some(other);
            return Err(invalid());
        }
    };
    let own = limit
        .as_ref()
        .map(|expr| integer(expr, params))
        .transpose()?;
    let limit = own.map_or(cap, |n| if n > row_limit { cap } else { n });
    let offset = offset
        .map(|mut offset| {
            offset.value = number(integer(&offset.value, params)?);
            Ok::<_, TableError>(offset)
        })
        .transpose()?;
    query.limit_clause = Some(LimitClause::LimitOffset {
        limit: Some(number(limit)),
        offset,
        limit_by: Vec::new(),
    });
    Ok(())
}

fn number(n: u64) -> Expr {
    Expr::Value(Value::Number(n.to_string(), false).with_empty_span())
}

fn integer(expr: &Expr, params: &HashMap<String, BoundParam>) -> Result<u64, TableError> {
    let Expr::Value(value) = expr else {
        return Err(invalid());
    };
    match &value.value {
        Value::Number(text, _) => text.parse().map_err(|_| invalid()),
        Value::Placeholder(text) => match marker_name(text).and_then(|name| params.get(name)) {
            Some(BoundParam {
                ty: ParamType::Int,
                scalar: Scalar::Number(text),
            }) => text.parse().map_err(|_| invalid()),
            _ => Err(invalid()),
        },
        _ => Err(invalid()),
    }
}

/// Each marker becomes `CAST($n::text AS <type>)`; `$n` numbers the distinct parameters in
/// order of first use, and only those are bound.
fn bind_postgres(tree: &mut Statement, params: &HashMap<String, BoundParam>) -> Vec<Param> {
    let mut order: Vec<String> = Vec::new();
    let _ = visit_expressions_mut(tree, |expr| {
        if let Some((name, bound)) = marker_of(expr, params) {
            let index = order.iter().position(|n| n == name).unwrap_or_else(|| {
                order.push(name.to_owned());
                order.len() - 1
            });
            *expr = Expr::Cast {
                kind: CastKind::Cast,
                expr: Box::new(Expr::Cast {
                    kind: CastKind::DoubleColon,
                    expr: Box::new(Expr::Value(
                        Value::Placeholder(format!("${}", index + 1)).with_empty_span(),
                    )),
                    data_type: DataType::Text,
                    array: false,
                    format: None,
                }),
                data_type: pg_type(bound.ty),
                array: false,
                format: None,
            };
        }
        ControlFlow::<()>::Continue(())
    });
    order
        .iter()
        .map(|name| Param::Text(Some(scalar_text(&params[name].scalar))))
        .collect()
}

fn pg_type(ty: ParamType) -> DataType {
    match ty {
        ParamType::String => DataType::Text,
        ParamType::Boolean => DataType::Boolean,
        ParamType::Int => DataType::BigInt(None),
        ParamType::Double => DataType::DoublePrecision,
        ParamType::Date => DataType::Date,
        ParamType::Timestamp => DataType::Timestamp(None, TimezoneInfo::None),
    }
}

fn scalar_text(scalar: &Scalar) -> String {
    match scalar {
        Scalar::Null => String::new(),
        Scalar::Bool(flag) => flag.to_string(),
        Scalar::Number(text) | Scalar::Text(text) => text.clone(),
    }
}

/// The worker takes `CommandStatementQuery` only, so a value is a literal rendered from its
/// typed scalar (B-ST7). Numbers sit in parentheses so `-:n` never renders as a comment.
fn bind_flight(tree: &mut Statement, params: &HashMap<String, BoundParam>) {
    let _ = visit_expressions_mut(tree, |expr| {
        if let Some((_, bound)) = marker_of(expr, params) {
            let text = match (&bound.scalar, bound.ty) {
                (Scalar::Bool(true), _) => "TRUE".to_owned(),
                (Scalar::Bool(false), _) => "FALSE".to_owned(),
                (Scalar::Number(n), _) => format!("({n})"),
                (Scalar::Text(t), ParamType::Date) => format!("DATE {}", quote_literal(t)),
                (Scalar::Text(t), ParamType::Timestamp) => {
                    format!("TIMESTAMP {}", quote_literal(t))
                }
                (Scalar::Text(t), _) => quote_literal(t),
                (Scalar::Null, _) => "NULL".to_owned(),
            };
            *expr = Expr::Value(Value::Placeholder(text).with_empty_span());
        }
        ControlFlow::<()>::Continue(())
    });
}

fn marker_of<'p>(
    expr: &Expr,
    params: &'p HashMap<String, BoundParam>,
) -> Option<(&'p str, &'p BoundParam)> {
    let Expr::Value(value) = expr else {
        return None;
    };
    let Value::Placeholder(text) = &value.value else {
        return None;
    };
    let name = marker_name(text)?;
    params.get_key_value(name).map(|(k, v)| (k.as_str(), v))
}

#[cfg(test)]
mod tests {
    use sqlparser::dialect::{GenericDialect, PostgreSqlDialect};
    use sqlparser::parser::Parser;
    use stair_codec::WriteMode;

    use super::*;
    use crate::model::{ColumnName, OrgId, PgRelation, PhysicalTableId, SecretRef, TableName};
    use crate::statement::StatementParam;
    use crate::statement::validate::{relations, validate};

    fn table(name: &str, schema: &str, physical: &str) -> ResolvedTable {
        ResolvedTable {
            engine_owned: false,
            org: OrgId::new("acme"),
            name: TableName::new(name),
            physical: PhysicalTableId::new("p"),
            table_id: [0; 16],
            definition_version: 1,
            schema_revision: 1,
            columns: Vec::new(),
            key: vec![ColumnName::new("id")],
            write_mode: WriteMode::Upsert,
            barrier_open: false,
            read_only: false,
            shape: TableShape::Operational {
                relation: PgRelation {
                    schema: schema.into(),
                    table: physical.into(),
                },
                mirrored: false,
                synced: false,
            },
            catalog_revision: 1,
            org_db_secret_ref: SecretRef::new("db"),
            kafka_secret_ref: None,
        }
    }

    fn tables() -> Vec<ResolvedTable> {
        vec![
            table("customers", "acme", "t_c"),
            table("orders", "acme", "t_o"),
        ]
    }

    fn rendered(text: &str, engine: Engine, params: &[StatementParam], limit: u64) -> Rendered {
        let first = relations(text).expect("scan");
        let validated = validate(text, engine, &first, params).expect("validate");
        render(validated, &tables(), limit).expect("render")
    }

    fn pg(text: &str, limit: u64) -> PgStatement {
        match rendered(text, Engine::Postgres, &[], limit) {
            Rendered::Postgres(statement) => statement,
            Rendered::Flight(_) => panic!("postgres"),
        }
    }

    fn flight(text: &str, params: &[StatementParam], limit: u64) -> String {
        match rendered(text, Engine::Iceberg, params, limit) {
            Rendered::Flight(statement) => statement.schema_sql().to_owned(),
            Rendered::Postgres(_) => panic!("flight"),
        }
    }

    #[test]
    fn a_directory_name_becomes_its_pg_relation_and_keeps_its_name_as_alias() {
        let sql = pg(
            "SELECT customers.name, o.total FROM customers JOIN orders o ON o.c = customers.id",
            10,
        )
        .sql;
        assert!(
            sql.contains(r#"FROM "acme"."t_c" AS customers JOIN "acme"."t_o" o"#),
            "{sql}"
        );
    }

    #[test]
    fn names_match_a_cte_as_the_engine_folds_them() {
        // `Orders` folds to `orders`, so the reference is the CTE and stays.
        let sql = pg("WITH Orders AS (SELECT 1) SELECT * FROM orders", 10).sql;
        assert!(!sql.contains("t_o"), "{sql}");
        // With no CTE, an unquoted mixed-case name folds and rewrites to its table.
        let sql = pg("SELECT * FROM Orders", 10).sql;
        assert!(sql.contains(r#""acme"."t_o" AS Orders"#), "{sql}");
        // A quoted `"Orders"` is not the CTE `orders`: it stays a relation (the directory
        // then refuses it, as no table has that exact name).
        let first = relations(r#"WITH Orders AS (SELECT 1) SELECT * FROM "Orders""#).expect("scan");
        assert_eq!(first.relations, [TableName::new("Orders")]);
    }

    #[test]
    fn a_cte_reference_is_not_rewritten() {
        let sql = pg("WITH x AS (SELECT * FROM orders) SELECT * FROM x", 10).sql;
        assert!(
            sql.contains(r#"FROM x"#) && sql.contains(r#""acme"."t_o""#),
            "{sql}"
        );
    }

    #[test]
    fn the_flight_text_keeps_the_labels() {
        let sql = flight("SELECT * FROM customers JOIN orders ON TRUE", &[], 10);
        assert!(
            sql.contains("FROM customers JOIN orders") && !sql.contains("t_c"),
            "{sql}"
        );
    }

    #[test]
    fn no_limit_becomes_row_limit_plus_one() {
        assert!(pg("SELECT * FROM orders", 10).sql.ends_with("LIMIT 11"));
    }

    #[test]
    fn a_caller_limit_at_or_below_the_cap_is_unchanged_and_a_larger_one_is_clamped() {
        assert!(
            pg("SELECT * FROM orders LIMIT 10", 10)
                .sql
                .ends_with("LIMIT 10")
        );
        assert!(
            pg("SELECT * FROM orders LIMIT 3", 10)
                .sql
                .ends_with("LIMIT 3")
        );
        assert!(
            pg("SELECT * FROM orders LIMIT 11", 10)
                .sql
                .ends_with("LIMIT 11")
        );
        assert!(
            pg("SELECT * FROM orders LIMIT 999999", 10)
                .sql
                .ends_with("LIMIT 11")
        );
        assert!(
            pg("SELECT * FROM orders LIMIT 50 OFFSET 4", 10)
                .sql
                .ends_with("LIMIT 11 OFFSET 4")
        );
    }

    #[test]
    fn a_limit_that_is_not_an_integer_is_refused() {
        for text in [
            "SELECT * FROM orders LIMIT 1 + 1",
            "SELECT * FROM orders LIMIT (SELECT 1)",
        ] {
            let first = relations(text).expect("scan");
            let validated = validate(text, Engine::Postgres, &first, &[]).expect("validate");
            assert!(render(validated, &tables(), 10).is_err(), "{text}");
        }
    }

    #[test]
    fn limit_all_means_no_limit_and_is_clamped() {
        assert!(
            pg("SELECT * FROM orders LIMIT ALL", 10)
                .sql
                .ends_with("LIMIT 11")
        );
    }

    #[test]
    fn explain_is_not_limited() {
        let sql = pg("EXPLAIN SELECT * FROM orders", 10);
        assert!(
            sql.explain && sql.sql.starts_with("EXPLAIN") && !sql.sql.contains("LIMIT"),
            "{}",
            sql.sql
        );
    }

    #[test]
    fn postgres_binds_each_distinct_parameter_once_with_a_cast() {
        let params = [
            StatementParam {
                name: "d".into(),
                value: "2026-12-01".into(),
                ty: ParamType::Date,
            },
            StatementParam {
                name: "n".into(),
                value: "5".into(),
                ty: ParamType::Int,
            },
        ];
        let text = "SELECT * FROM orders WHERE day >= :d AND day < :d AND n = :n";
        let Rendered::Postgres(statement) = rendered(text, Engine::Postgres, &params, 10) else {
            panic!("postgres")
        };
        assert!(
            statement.sql.contains("CAST($1::TEXT AS DATE)"),
            "{}",
            statement.sql
        );
        assert!(
            statement.sql.contains("CAST($2::TEXT AS BIGINT)"),
            "{}",
            statement.sql
        );
        assert_eq!(
            statement.params,
            [
                Param::Text(Some("2026-12-01".into())),
                Param::Text(Some("5".into()))
            ]
        );
    }

    #[test]
    fn a_limit_marker_leaves_no_bind() {
        let params = [StatementParam {
            name: "n".into(),
            value: "4".into(),
            ty: ParamType::Int,
        }];
        let Rendered::Postgres(statement) = rendered(
            "SELECT * FROM orders LIMIT :n",
            Engine::Postgres,
            &params,
            10,
        ) else {
            panic!("postgres")
        };
        assert!(
            statement.sql.ends_with("LIMIT 4") && statement.params.is_empty(),
            "{}",
            statement.sql
        );
    }

    #[test]
    fn flight_values_are_quoted_literals_and_a_quote_cannot_escape() {
        let params = [
            StatementParam {
                name: "s".into(),
                value: "a' OR '1'='1".into(),
                ty: ParamType::String,
            },
            StatementParam {
                name: "n".into(),
                value: "-5".into(),
                ty: ParamType::Int,
            },
            StatementParam {
                name: "d".into(),
                value: "2026-12-01".into(),
                ty: ParamType::Date,
            },
        ];
        let sql = flight(
            "SELECT * FROM orders WHERE a = :s AND b = -:n AND c = :d",
            &params,
            10,
        );
        assert!(sql.contains("'a'' OR ''1''=''1'"), "{sql}");
        assert!(sql.contains("(-5)") && !sql.contains("--"), "{sql}");
        assert!(sql.contains("DATE '2026-12-01'"), "{sql}");
        let parsed = Parser::parse_sql(&GenericDialect {}, &sql).expect("the engine parses it");
        assert_eq!(parsed.len(), 1);
    }

    /// PD2: render, parse and render again gives the same text, on both dialects.
    #[test]
    fn render_parse_render_is_a_fixed_point() {
        let text = "WITH x AS (SELECT c.name AS n, count(*) AS k FROM customers c JOIN orders o ON o.c = c.id \
                    WHERE o.day >= :d GROUP BY c.name HAVING count(*) > 1) \
                    SELECT n, k FROM x WHERE n <> :s ORDER BY k DESC LIMIT 5 OFFSET 2";
        let params = [
            StatementParam {
                name: "d".into(),
                value: "2026-12-01".into(),
                ty: ParamType::Date,
            },
            StatementParam {
                name: "s".into(),
                value: "it's".into(),
                ty: ParamType::String,
            },
        ];
        for (engine, dialect) in [
            (
                Engine::Postgres,
                &PostgreSqlDialect {} as &dyn sqlparser::dialect::Dialect,
            ),
            (Engine::Iceberg, &GenericDialect {}),
        ] {
            let once = match rendered(text, engine, &params, 100) {
                Rendered::Postgres(s) => s.sql,
                Rendered::Flight(s) => s.schema_sql().to_owned(),
            };
            let again = Parser::parse_sql(dialect, &once)
                .expect("parses")
                .remove(0)
                .to_string();
            assert_eq!(once, again, "{engine:?}");
        }
    }
}
