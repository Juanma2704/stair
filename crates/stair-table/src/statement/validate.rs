// SPDX-License-Identifier: Apache-2.0
//! Two parses, the allowlist, the relation rule and parameter binding (P12.43 D-ST4, PD2, PD7).
//!
//! `scan` is the one checker: parse 1 runs it under the Postgres dialect to list relations for
//! routing, parse 2 runs it under the chosen engine's dialect and must list the same
//! relations. Only `validate` builds a [`ValidatedStatement`].

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use chrono::{NaiveDate, NaiveDateTime};
use sqlparser::ast::{
    BinaryOperator, DescribeAlias, Expr, Ident, LimitClause, ObjectNamePart, Query, SelectFlavor,
    SetExpr, Statement, TableFactor, Value, Visit, Visitor,
};
use sqlparser::dialect::{Dialect, GenericDialect, PostgreSqlDialect};
use sqlparser::parser::Parser;

use super::{Engine, ParamType, StatementParam, functions};
use crate::error::{QueryFault, TableError, Unsupported};
use crate::model::{Scalar, TableName};

fn invalid(fault: QueryFault) -> TableError {
    TableError::InvalidQuery { fault }
}

fn syntax() -> TableError {
    invalid(QueryFault::SqlSyntax)
}

fn excluded() -> TableError {
    TableError::NotSupported {
        what: Unsupported::Excluded,
    }
}

/// The name an engine resolves: a quoted identifier keeps its case, an unquoted one folds its
/// ASCII letters to lowercase (Postgres and DataFusion leave other characters alone). CTE names, directory names and rewrites all compare this, so a reference never
/// matches a CTE the engine would not match.
pub(super) fn folded(ident: &Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

/// What parse 1 learns: the directory names to resolve, the CTE aliases (which must not be
/// directory names) and whether the statement is an `EXPLAIN`.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct Scan {
    pub(super) relations: Vec<TableName>,
    pub(super) cte_aliases: Vec<String>,
    pub(super) explain: bool,
    markers: BTreeSet<String>,
}

/// One parameter after its value parsed into a [`Scalar`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct BoundParam {
    pub(super) ty: ParamType,
    pub(super) scalar: Scalar,
}

/// A statement that passed the allowlist: the tree of parse 2 and its bound parameters.
#[derive(Debug)]
pub(crate) struct ValidatedStatement {
    tree: Statement,
    engine: Engine,
    explain: bool,
    params: Vec<(String, BoundParam)>,
}

impl ValidatedStatement {
    pub(super) fn into_parts(self) -> (Statement, Engine, bool, Vec<(String, BoundParam)>) {
        (self.tree, self.engine, self.explain, self.params)
    }
}

/// Parse 1 (Postgres dialect): the relation names, or the first refusal.
pub(super) fn relations(text: &str) -> Result<Scan, TableError> {
    scan(text, &PostgreSqlDialect {}).map(|(_, scan)| scan)
}

/// Parse 2 under the engine's dialect (U-P2: the worker's DataFusion session parses the
/// generic dialect). The relation set must equal parse 1's, and every `:name` marker needs
/// exactly one parameter, each used.
pub(super) fn validate(
    text: &str,
    engine: Engine,
    first: &Scan,
    parameters: &[StatementParam],
) -> Result<ValidatedStatement, TableError> {
    let (tree, second) = match engine {
        Engine::Postgres => scan(text, &PostgreSqlDialect {})?,
        Engine::Iceberg => scan(text, &GenericDialect {})?,
    };
    if second.relations != first.relations
        || second.cte_aliases != first.cte_aliases
        || second.explain != first.explain
    {
        return Err(syntax());
    }
    let params = bind(&second.markers, parameters)?;
    Ok(ValidatedStatement {
        tree,
        engine,
        explain: second.explain,
        params,
    })
}

fn scan(text: &str, dialect: &dyn Dialect) -> Result<(Statement, Scan), TableError> {
    let statements = Parser::parse_sql(dialect, text).map_err(|_| syntax())?;
    let (tree, explain) = top(statements)?;
    let mut checker = Checker::default();
    if let ControlFlow::Break(error) = tree.visit(&mut checker) {
        return Err(error);
    }
    let scan = Scan {
        relations: checker.relations,
        cte_aliases: checker.cte_aliases,
        explain,
        markers: checker.markers,
    };
    Ok((tree, scan))
}

/// One `SELECT`, or one plain `EXPLAIN` of one.
fn top(mut statements: Vec<Statement>) -> Result<(Statement, bool), TableError> {
    let statement = statements.pop().ok_or_else(syntax)?;
    if !statements.is_empty() {
        return Err(invalid(QueryFault::SqlMultipleStatements));
    }
    let read_only = || TableError::NotSupported {
        what: Unsupported::ReadOnlySql,
    };
    match &statement {
        Statement::Query(_) => Ok((statement, false)),
        Statement::Explain {
            describe_alias,
            analyze,
            verbose,
            query_plan,
            estimate,
            statement: inner,
            format,
            options,
        } => {
            if !matches!(describe_alias, DescribeAlias::Explain)
                || !matches!(**inner, Statement::Query(_))
            {
                return Err(read_only());
            }
            if *analyze
                || *verbose
                || *query_plan
                || *estimate
                || format.is_some()
                || options.is_some()
            {
                return Err(excluded());
            }
            Ok((statement, true))
        }
        _ => Err(read_only()),
    }
}

/// The CTE names visible at each point of the walk. A non-recursive CTE sees the ones defined
/// before it, so `WITH pg_roles AS (SELECT * FROM pg_roles)` still names the real relation in
/// its own body, and the relation rule then refuses it.
#[derive(Default)]
pub(super) struct Scopes {
    frames: Vec<Frame>,
}

struct Frame {
    names: Vec<String>,
    bodies: Vec<*const Query>,
    visible: usize,
}

impl Scopes {
    pub(super) fn enter(&mut self, query: &Query) {
        let ptr: *const Query = query;
        if let Some(parent) = self.frames.last_mut()
            && let Some(i) = parent
                .bodies
                .iter()
                .position(|body| std::ptr::eq(*body, ptr))
        {
            parent.visible = i;
        }
        let ctes = query.with.iter().flat_map(|with| &with.cte_tables);
        self.frames.push(Frame {
            names: ctes.clone().map(|cte| folded(&cte.alias.name)).collect(),
            bodies: ctes
                .map(|cte| std::ptr::from_ref::<Query>(&cte.query))
                .collect(),
            visible: 0,
        });
    }

    pub(super) fn leave(&mut self, query: &Query) {
        let ptr: *const Query = query;
        self.frames.pop();
        if let Some(parent) = self.frames.last_mut()
            && let Some(i) = parent
                .bodies
                .iter()
                .position(|body| std::ptr::eq(*body, ptr))
        {
            parent.visible = i + 1;
        }
    }

    pub(super) fn is_cte(&self, name: &str) -> bool {
        self.frames.iter().any(|frame| {
            frame.names[..frame.visible]
                .iter()
                .any(|known| known == name)
        })
    }
}

#[derive(Default)]
struct Checker {
    scopes: Scopes,
    relations: Vec<TableName>,
    cte_aliases: Vec<String>,
    markers: BTreeSet<String>,
}

impl Visitor for Checker {
    type Break = TableError;

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<TableError> {
        if let Err(error) = check_query(query) {
            return ControlFlow::Break(error);
        }
        self.scopes.enter(query);
        let aliases = query.with.iter().flat_map(|with| &with.cte_tables);
        self.cte_aliases
            .extend(aliases.map(|cte| folded(&cte.alias.name)));
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, query: &Query) -> ControlFlow<TableError> {
        self.scopes.leave(query);
        ControlFlow::Continue(())
    }

    fn pre_visit_table_factor(&mut self, factor: &TableFactor) -> ControlFlow<TableError> {
        match factor {
            TableFactor::Table {
                name,
                args: None,
                with_hints,
                version: None,
                with_ordinality: false,
                partitions,
                json_path: None,
                sample: None,
                index_hints,
                ..
            } if with_hints.is_empty() && partitions.is_empty() && index_hints.is_empty() => {
                let [ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
                    return ControlFlow::Break(invalid(QueryFault::SqlQualifiedName));
                };
                let name = folded(ident);
                let table = TableName::new(name.clone());
                if !self.scopes.is_cte(&name) && !self.relations.contains(&table) {
                    self.relations.push(table);
                }
                ControlFlow::Continue(())
            }
            TableFactor::Derived { lateral: false, .. } | TableFactor::NestedJoin { .. } => {
                ControlFlow::Continue(())
            }
            _ => ControlFlow::Break(excluded()),
        }
    }

    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<TableError> {
        match expr {
            Expr::Function(function) => match function.name.0.as_slice() {
                [ObjectNamePart::Identifier(ident)] if functions::allowed(&ident.value) => {
                    ControlFlow::Continue(())
                }
                _ => ControlFlow::Break(excluded()),
            },
            Expr::Value(value) => match &value.value {
                Value::Placeholder(text) => match marker_name(text) {
                    Some(name) => {
                        self.markers.insert(name.to_owned());
                        ControlFlow::Continue(())
                    }
                    None => ControlFlow::Break(invalid(QueryFault::BadParameter)),
                },
                _ => ControlFlow::Continue(()),
            },
            Expr::BinaryOp {
                op: BinaryOperator::PGCustomBinaryOperator(_),
                ..
            } => ControlFlow::Break(excluded()),
            _ => ControlFlow::Continue(()),
        }
    }
}

/// `:name` with a plain identifier; `$1`, `?` and the rest are not markers.
pub(super) fn marker_name(text: &str) -> Option<&str> {
    let name = text.strip_prefix(':')?;
    let mut chars = name.chars();
    let first = chars.next()?;
    (first.is_ascii_alphabetic() || first == '_')
        .then_some(())
        .filter(|()| chars.all(|c| c.is_ascii_alphanumeric() || c == '_'))
        .map(|()| name)
}

fn check_query(query: &Query) -> Result<(), TableError> {
    if query.with.as_ref().is_some_and(|with| with.recursive)
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return Err(excluded());
    }
    if !matches!(
        &query.limit_clause,
        None | Some(LimitClause::LimitOffset { .. })
    ) || matches!(&query.limit_clause, Some(LimitClause::LimitOffset { limit_by, .. }) if !limit_by.is_empty())
    {
        return Err(excluded());
    }
    check_body(&query.body)
}

/// Only `SELECT`, set operations and `VALUES`: a data-modifying body inside a `WITH` is a
/// write.
fn check_body(body: &SetExpr) -> Result<(), TableError> {
    match body {
        SetExpr::Select(select) => {
            let plain = select.top.is_none()
                && select.into.is_none()
                && select.lateral_views.is_empty()
                && select.prewhere.is_none()
                && select.connect_by.is_empty()
                && select.cluster_by.is_empty()
                && select.distribute_by.is_empty()
                && select.sort_by.is_empty()
                && select.qualify.is_none()
                && select.value_table_mode.is_none()
                && select.exclude.is_none()
                && select.select_modifiers.is_none()
                && select.optimizer_hints.is_empty()
                && select.flavor == SelectFlavor::Standard;
            if plain { Ok(()) } else { Err(excluded()) }
        }
        SetExpr::SetOperation { left, right, .. } => {
            check_body(left)?;
            check_body(right)
        }
        SetExpr::Query(_) | SetExpr::Values(_) => Ok(()),
        _ => Err(excluded()),
    }
}

/// Every marker has exactly one parameter, every parameter is used and no name repeats.
fn bind(
    markers: &BTreeSet<String>,
    parameters: &[StatementParam],
) -> Result<Vec<(String, BoundParam)>, TableError> {
    let names: BTreeSet<&str> = parameters.iter().map(|p| p.name.as_str()).collect();
    let used = names.len() == parameters.len()
        && names.iter().copied().eq(markers.iter().map(String::as_str));
    if !used {
        return Err(invalid(QueryFault::BadParameter));
    }
    parameters
        .iter()
        .map(|p| Ok((p.name.clone(), parse_value(p.ty, &p.value)?)))
        .collect()
}

fn parse_value(ty: ParamType, value: &str) -> Result<BoundParam, TableError> {
    let bad = || invalid(QueryFault::BadParameter);
    let scalar = match ty {
        ParamType::String if value.contains('\0') => return Err(bad()),
        ParamType::String => Scalar::Text(value.to_owned()),
        ParamType::Boolean => match value.to_ascii_lowercase().as_str() {
            "true" => Scalar::Bool(true),
            "false" => Scalar::Bool(false),
            _ => return Err(bad()),
        },
        ParamType::Int => Scalar::Number(value.parse::<i64>().map_err(|_| bad())?.to_string()),
        ParamType::Double => {
            let number: f64 = value.parse().map_err(|_| bad())?;
            if !number.is_finite() {
                return Err(bad());
            }
            Scalar::Number(format!("{number:?}"))
        }
        ParamType::Date => Scalar::Text(
            NaiveDate::parse_from_str(value, "%Y-%m-%d")
                .map_err(|_| bad())?
                .format("%Y-%m-%d")
                .to_string(),
        ),
        ParamType::Timestamp => {
            let at = ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"]
                .iter()
                .find_map(|format| NaiveDateTime::parse_from_str(value, format).ok())
                .ok_or_else(bad)?;
            Scalar::Text(at.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
        }
    };
    Ok(BoundParam { ty, scalar })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn refusal(text: &str) -> TableError {
        relations(text).expect_err(text)
    }

    fn not_supported(error: &TableError) -> bool {
        matches!(error, TableError::NotSupported { .. })
    }

    fn param(name: &str, value: &str, ty: ParamType) -> StatementParam {
        StatementParam {
            name: name.into(),
            value: value.into(),
            ty,
        }
    }

    /// U-P1: the Postgres dialect reads `:name` as a placeholder. If this fails, stop.
    #[test]
    fn up1_postgres_dialect_parses_colon_name_as_a_placeholder() {
        let scan = relations("SELECT a FROM t WHERE b >= :since").expect("parses");
        assert_eq!(scan.markers.into_iter().collect::<Vec<_>>(), ["since"]);
    }

    #[test]
    fn the_generic_dialect_of_the_worker_also_reads_colon_name() {
        let first = relations("SELECT a FROM t WHERE b >= :since").expect("parses");
        let params = [param("since", "2026-12-01", ParamType::Date)];
        assert!(
            validate(
                "SELECT a FROM t WHERE b >= :since",
                Engine::Iceberg,
                &first,
                &params
            )
            .is_ok()
        );
    }

    #[test]
    fn relations_list_each_directory_name_once_in_order() {
        let scan = relations(
            "SELECT * FROM customers c JOIN orders o ON o.c = c.id WHERE c.id IN (SELECT c FROM orders)",
        )
        .expect("ok");
        let names: Vec<&str> = scan.relations.iter().map(TableName::as_str).collect();
        assert_eq!(names, ["customers", "orders"]);
    }

    #[test]
    fn a_write_or_any_other_statement_is_read_only_501() {
        for text in [
            "INSERT INTO t VALUES (1)",
            "UPDATE t SET a = 1",
            "DELETE FROM t",
            "CREATE TABLE x (a int)",
            "DROP TABLE t",
            "SET statement_timeout = 0",
            "COPY t TO '/tmp/x'",
            "CALL p()",
        ] {
            assert_eq!(
                refusal(text),
                TableError::NotSupported {
                    what: Unsupported::ReadOnlySql
                },
                "{text}"
            );
        }
    }

    #[test]
    fn many_statements_and_garbage_are_400() {
        assert_eq!(
            refusal("SELECT 1 FROM t; SELECT 2 FROM t"),
            invalid(QueryFault::SqlMultipleStatements)
        );
        assert_eq!(refusal("SELEC nope"), syntax());
        assert_eq!(refusal(""), syntax());
    }

    #[test]
    fn select_into_for_update_and_explain_analyze_are_refused() {
        for text in [
            "SELECT * INTO x FROM t",
            "SELECT * FROM t FOR UPDATE",
            "SELECT * FROM t FOR SHARE",
            "EXPLAIN ANALYZE SELECT * FROM t",
            "EXPLAIN (ANALYZE) SELECT * FROM t",
            "SELECT * FROM t FETCH FIRST 5 ROWS ONLY",
            "WITH RECURSIVE r AS (SELECT 1) SELECT * FROM r",
        ] {
            assert!(not_supported(&refusal(text)), "{text}");
        }
    }

    #[test]
    fn a_data_modifying_with_is_refused() {
        for text in [
            "WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d",
            "WITH i AS (INSERT INTO t VALUES (1) RETURNING *) SELECT * FROM i",
            "WITH u AS (UPDATE t SET a = 1 RETURNING *) SELECT * FROM u",
        ] {
            assert!(relations(text).is_err(), "{text}");
        }
    }

    #[test]
    fn a_function_off_the_list_is_refused() {
        for text in [
            "SELECT pg_read_file('/etc/passwd') FROM t",
            "SELECT pg_sleep(10) FROM t",
            "SELECT set_config('a', 'b', false) FROM t",
            "SELECT nextval('s') FROM t",
            "SELECT * FROM t WHERE lower(a) = pg_sleep(1)::text",
            "SELECT pg_catalog.lower(a) FROM t",
            "SELECT current_user FROM t",
            "SELECT a OPERATOR(pg_catalog.+) b FROM t",
        ] {
            assert!(not_supported(&refusal(text)), "{text}");
        }
        assert!(
            relations("SELECT lower(a), count(*), sum(b) OVER (PARTITION BY c) FROM t").is_ok()
        );
    }

    #[test]
    fn a_qualified_name_is_400_and_a_table_function_is_refused() {
        assert_eq!(
            refusal("SELECT * FROM public.orders"),
            invalid(QueryFault::SqlQualifiedName)
        );
        assert_eq!(
            refusal("SELECT * FROM a.b.c"),
            invalid(QueryFault::SqlQualifiedName)
        );
        assert!(not_supported(&refusal(
            "SELECT * FROM generate_series(1, 10)"
        )));
        assert!(not_supported(&refusal(
            "SELECT * FROM t, LATERAL (SELECT 1) x"
        )));
    }

    #[test]
    fn pg_roles_is_just_a_name_for_the_directory_to_refuse() {
        let scan = relations("SELECT * FROM pg_roles").expect("a plain name");
        assert_eq!(scan.relations, [TableName::new("pg_roles")]);
    }

    #[test]
    fn a_cte_name_is_not_a_relation_but_its_alias_is_listed() {
        let scan =
            relations("WITH x AS (SELECT 1 AS a) SELECT * FROM x JOIN t ON t.a = x.a").expect("ok");
        assert_eq!(scan.relations, [TableName::new("t")]);
        assert_eq!(scan.cte_aliases, ["x"]);
    }

    #[test]
    fn a_cte_is_not_visible_in_its_own_body_or_outside_its_scope() {
        let scan = relations("WITH pg_roles AS (SELECT * FROM pg_roles) SELECT * FROM pg_roles")
            .expect("ok");
        assert_eq!(scan.relations, [TableName::new("pg_roles")]);
        assert_eq!(scan.cte_aliases, ["pg_roles"]);
        let scan =
            relations("SELECT * FROM (WITH x AS (SELECT 1) SELECT * FROM x) a JOIN x ON TRUE")
                .expect("ok");
        assert_eq!(scan.relations, [TableName::new("x")]);
        let scan =
            relations("WITH a AS (SELECT 1), b AS (SELECT * FROM a) SELECT * FROM b").expect("ok");
        assert!(scan.relations.is_empty());
    }

    /// Identifiers compare as the engine resolves them: a quoted `"X"` is not the CTE `X`
    /// (which Postgres folds to `x`), so it stays a relation for the directory to refuse.
    #[test]
    fn identifiers_fold_like_the_engine_before_they_match_a_cte() {
        let scan = relations(r#"WITH X AS (SELECT 1) SELECT * FROM "X""#).expect("ok");
        assert_eq!(scan.relations, [TableName::new("X")]);
        let scan = relations(r#"WITH "X" AS (SELECT 1) SELECT * FROM X"#).expect("ok");
        assert_eq!(scan.relations, [TableName::new("x")]);
        let scan =
            relations("WITH X AS (SELECT 1) SELECT * FROM x JOIN Orders ON TRUE").expect("ok");
        assert_eq!(scan.relations, [TableName::new("orders")]);
        assert_eq!(scan.cte_aliases, ["x"]);
        let scan = relations(r#"WITH "X" AS (SELECT 1) SELECT * FROM "X""#).expect("ok");
        assert!(scan.relations.is_empty());
        // Only ASCII folds: the CTE `É` is not the relation "é".
        let scan = relations(r#"WITH É AS (SELECT 1) SELECT * FROM "é""#).expect("ok");
        assert_eq!(scan.relations, [TableName::new("é")]);
    }

    #[test]
    fn explain_of_a_select_is_explain_and_a_limit_form_is_not_a_markers_only_syntax() {
        assert!(relations("EXPLAIN SELECT * FROM t").expect("ok").explain);
        assert!(!relations("SELECT * FROM t").expect("ok").explain);
        assert!(relations("SELECT * FROM t LIMIT 5, 10").is_err());
    }

    #[test]
    fn both_parses_name_the_same_relations() {
        let text = "SELECT * FROM a JOIN b ON a.x = b.x";
        let first = relations(text).expect("ok");
        assert!(validate(text, Engine::Postgres, &first, &[]).is_ok());
        let other = relations("SELECT * FROM a").expect("ok");
        assert_eq!(
            validate(text, Engine::Postgres, &other, &[]).err(),
            Some(syntax())
        );
    }

    #[test]
    fn parameters_need_one_value_per_marker_each_used_and_a_fitting_type() {
        let text = "SELECT * FROM t WHERE a = :a AND b > :b";
        let first = relations(text).expect("ok");
        let bad = invalid(QueryFault::BadParameter);
        let a = param("a", "x", ParamType::String);
        let b = param("b", "5", ParamType::Int);
        assert!(validate(text, Engine::Postgres, &first, &[a.clone(), b.clone()]).is_ok());
        assert_eq!(
            validate(text, Engine::Postgres, &first, std::slice::from_ref(&a)).err(),
            Some(bad.clone()),
            "missing"
        );
        let unused = param("c", "1", ParamType::Int);
        assert_eq!(
            validate(
                text,
                Engine::Postgres,
                &first,
                &[a.clone(), b.clone(), unused]
            )
            .err(),
            Some(bad.clone()),
            "unused"
        );
        assert_eq!(
            validate(text, Engine::Postgres, &first, &[a.clone(), a.clone(), b]).err(),
            Some(bad.clone()),
            "repeated"
        );
        let wrong = param("b", "five", ParamType::Int);
        assert_eq!(
            validate(text, Engine::Postgres, &first, &[a, wrong]).err(),
            Some(bad),
            "wrong type"
        );
    }

    #[test]
    fn a_numbered_or_anonymous_placeholder_in_the_text_is_refused() {
        assert_eq!(
            refusal("SELECT * FROM t WHERE a = $1"),
            invalid(QueryFault::BadParameter)
        );
        assert!(relations("SELECT * FROM t WHERE a = ?").is_err());
    }

    #[test]
    fn values_parse_into_their_scalar() {
        for (ty, text, want) in [
            (ParamType::Boolean, "TRUE", Scalar::Bool(true)),
            (ParamType::Int, "-7", Scalar::Number("-7".into())),
            (ParamType::Double, "1.5", Scalar::Number("1.5".into())),
            (
                ParamType::Date,
                "2026-12-01",
                Scalar::Text("2026-12-01".into()),
            ),
            (
                ParamType::Timestamp,
                "2026-12-01T03:04:05",
                Scalar::Text("2026-12-01 03:04:05.000000".into()),
            ),
        ] {
            assert_eq!(parse_value(ty, text).expect(text).scalar, want);
        }
        for (ty, text) in [
            (ParamType::Boolean, "maybe"),
            (ParamType::Int, "1 OR 1=1"),
            (ParamType::Double, "NaN"),
            (ParamType::Date, "yesterday"),
            (ParamType::Timestamp, "2026-13-45"),
            (ParamType::String, "a\0b"),
        ] {
            assert!(parse_value(ty, text).is_err(), "{ty:?} {text}");
        }
    }
}
