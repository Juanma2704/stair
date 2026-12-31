// SPDX-License-Identifier: Apache-2.0
//! The Lake front's closed list (P13.13 D4, DL-6): a query of `postgres_fdw` is parsed,
//! checked against the list with the columns' types, and written again for DataFusion.
//!
//! Nothing of the received text goes on as text. Labels and columns come from the lookup,
//! aliases are made here, and each constant is parsed to its type and rendered from the value.
//! Anything that the list does not name is refused.

use std::collections::BTreeSet;
use std::ops::ControlFlow;

use chrono::{NaiveDate, NaiveTime};
use sqlparser::ast::{
    Array, ArrayElemTypeDef, BinaryOperator, CaseWhen, CastKind, DataType, Distinct,
    DuplicateTreatment, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArgumentList,
    FunctionArguments, GroupByExpr, Ident, JoinConstraint, JoinOperator, LimitClause, ObjectName,
    ObjectNamePart, OrderBy, OrderByExpr, OrderByKind, Query, Select, SelectFlavor, SelectItem,
    SetExpr, Statement, TableFactor, TableWithJoins, TimezoneInfo, UnaryOperator, Value,
    visit_relations,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use stair_bridge::LogicalType;

use crate::lake_read::quote_literal;
use crate::model::ColumnDecl;
use crate::query::logical_of;

/// The schema in which the Lake front finds a label.
const SCHEMA: &str = "org";

/// How deep an expression or a join may nest. `AND` and `OR` chains do not count.
const MAX_DEPTH: usize = 64;

macro_rules! forms {
    ($($form:ident),+ $(,)?) => {
        /// One entry of the list. The comparison test has a case for each of them.
        #[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub enum FrontForm { $($form),+ }

        impl FrontForm {
            pub const ALL: &[Self] = &[$(Self::$form),+];
        }
    };
}

forms!(
    Eq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    IsDistinctFrom,
    AnyArray,
    AllArray,
    Like,
    NotLike,
    IsNull,
    IsNotNull,
    And,
    Or,
    Not,
    Case,
    BooleanColumn,
    Constant,
    Parameter,
    Cast,
    CountAll,
    Count,
    CountDistinct,
    Min,
    Max,
    Sum,
    Filter,
    GroupBy,
    Having,
    OrderBy,
    Limit,
    Offset,
    InnerJoin,
    LeftJoin,
    RightJoin,
    FullJoin,
    Exists,
);

/// The type of one output column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrontType {
    Column(LogicalType),
    /// The `sum` of a `bigint`, which Postgres answers as `numeric`.
    Numeric,
}

/// Whether the list compares a value of type `left` with one of type `right`.
pub fn front_comparable(left: LogicalType, right: LogicalType) -> bool {
    use LogicalType::{
        BigInt, Boolean, DoublePrecision, Integer, Text, Timestamp, Timestamptz, Varchar,
    };
    match left {
        Integer | BigInt | DoublePrecision => {
            matches!(right, Integer | BigInt | DoublePrecision)
        }
        Text | Varchar => matches!(right, Text | Varchar),
        // A comparison of the two depends on the time zone, so Postgres never sends it.
        Boolean | Timestamp | Timestamptz => left == right,
        LogicalType::Bytea | LogicalType::Jsonb => false,
    }
}

/// A query that passed the list, written for DataFusion.
#[derive(Debug)]
pub struct FrontQuery {
    sql: String,
    types: Vec<FrontType>,
    sorted_only: bool,
    forms: BTreeSet<FrontForm>,
    /// Where `sql` takes a `LIMIT`: before its `OFFSET`.
    limit_at: usize,
}

impl FrontQuery {
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// One for each column of the answer, in order.
    pub fn types(&self) -> &[FrontType] {
        &self.types
    }

    /// The query returns nothing but columns that it sorts by, and has no `LIMIT`.
    pub fn sorted_only(&self) -> bool {
        self.sorted_only
    }

    /// The entries of the list that the query used.
    pub fn forms(&self) -> &BTreeSet<FrontForm> {
        &self.forms
    }

    /// This query for its first `rows` only. It must have no `LIMIT`, as a sorted-only one.
    pub(crate) fn first(&self, rows: usize) -> Self {
        let mut sql = self.sql.clone();
        sql.insert_str(self.limit_at, &format!(" LIMIT {rows}"));
        Self {
            sql,
            types: self.types.clone(),
            sorted_only: false,
            forms: self.forms.clone(),
            limit_at: self.limit_at,
        }
    }
}

/// The labels that `text` names as `org.<label>`: what [`front_query`] will ask the columns of.
pub(crate) fn front_labels(text: &str) -> Result<BTreeSet<String>, FrontRefusal> {
    let statements =
        Parser::parse_sql(&PostgreSqlDialect {}, text).map_err(|_| FrontRefusal::Unreadable)?;
    let mut labels = BTreeSet::new();
    let _: ControlFlow<()> = visit_relations(&statements, |name| {
        if let [
            ObjectNamePart::Identifier(schema),
            ObjectNamePart::Identifier(label),
        ] = name.0.as_slice()
            && folded(schema) == SCHEMA
        {
            labels.insert(folded(label));
        }
        ControlFlow::Continue(())
    });
    Ok(labels)
}

/// Why the front does not run a query.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum FrontRefusal {
    #[error(
        "stair cannot run {what} on a Lake table. Put the Lake part into WITH e AS \
         MATERIALIZED (SELECT … FROM {table} WHERE …) and use e."
    )]
    NotOnList { what: String, table: String },
    #[error("a Lake table cannot be locked")]
    Locked,
    #[error("relation \"{0}\" does not exist")]
    UnknownTable(String),
    #[error("stair cannot read this query")]
    Unreadable,
}

/// Checks `text` against the list and writes it again. `params` holds the text of `$1..`,
/// and `tables` the columns of a label.
pub fn front_query(
    text: &str,
    params: &[Option<String>],
    tables: &dyn Fn(&str) -> Option<Vec<ColumnDecl>>,
) -> Result<FrontQuery, FrontRefusal> {
    let mut statements =
        Parser::parse_sql(&PostgreSqlDialect {}, text).map_err(|_| FrontRefusal::Unreadable)?;
    let (Some(Statement::Query(query)), true) = (statements.pop(), statements.is_empty()) else {
        return Err(FrontRefusal::Unreadable);
    };
    let mut walk = Walk {
        tables,
        params,
        scope: Vec::new(),
        label: String::new(),
        aliases: 0,
        level: 0,
        depth: 0,
        where_term: false,
        forms: BTreeSet::new(),
    };
    let answer = walk.query(&query)?;
    Ok(FrontQuery {
        sql: answer.sql,
        types: answer.types,
        sorted_only: answer.sorted_only,
        forms: walk.forms,
        limit_at: answer.limit_at,
    })
}

/// A rendered expression.
struct Sql {
    text: String,
    ty: FrontType,
}

/// One relation that a column reference can name.
struct Rel {
    /// The name in the received text.
    name: String,
    /// The alias written here.
    alias: String,
    /// The received name, the written name and the type of each column.
    columns: Vec<(String, String, FrontType)>,
    /// The `SELECT` that it belongs to.
    level: usize,
}

/// The parts of a query that the list reads. Every other clause is refused.
struct Clauses<'q> {
    from: &'q TableWithJoins,
    selection: Option<&'q Expr>,
    projection: &'q [SelectItem],
    group_by: &'q GroupByExpr,
    having: Option<&'q Expr>,
    order_by: Option<&'q OrderBy>,
    limit_clause: Option<&'q LimitClause>,
}

struct Answer {
    sql: String,
    types: Vec<FrontType>,
    sorted_only: bool,
    limit_at: usize,
}

struct Walk<'a> {
    tables: &'a dyn Fn(&str) -> Option<Vec<ColumnDecl>>,
    params: &'a [Option<String>],
    scope: Vec<Rel>,
    /// The first table of the query, for the text of a refusal.
    label: String,
    aliases: usize,
    level: usize,
    depth: usize,
    /// The next expression is an `= ANY` that is itself a `WHERE` term.
    where_term: bool,
    forms: BTreeSet<FrontForm>,
}

const BOOLEAN: FrontType = FrontType::Column(LogicalType::Boolean);
const INF: &str = "CAST('inf' AS DOUBLE)";
const NEG_INF: &str = "CAST('-inf' AS DOUBLE)";

/// One `NaN` and one zero, so that DataFusion's total order equals the order of Postgres:
/// `-0` equals `0`, and a `NaN` with the sign bit set equals any other.
fn canonical_double(x: &str) -> String {
    format!(
        "CASE WHEN {x} > {INF} OR {x} < {NEG_INF} THEN CAST('NaN' AS DOUBLE) ELSE {x} + 0.0 END"
    )
}

fn type_name(ty: FrontType) -> &'static str {
    match ty {
        FrontType::Numeric => "numeric",
        FrontType::Column(ty) => match ty {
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
        },
    }
}

/// The type a cast or an array names. A type with a modifier is not one of them.
fn named_type(data_type: &DataType) -> Option<FrontType> {
    Some(FrontType::Column(match data_type {
        DataType::Integer(None) | DataType::Int(None) => LogicalType::Integer,
        DataType::BigInt(None) => LogicalType::BigInt,
        DataType::DoublePrecision => LogicalType::DoublePrecision,
        DataType::Boolean | DataType::Bool => LogicalType::Boolean,
        DataType::Text => LogicalType::Text,
        DataType::CharacterVarying(None) | DataType::Varchar(None) => LogicalType::Varchar,
        DataType::Timestamp(None, TimezoneInfo::None | TimezoneInfo::WithoutTimeZone) => {
            LogicalType::Timestamp
        }
        DataType::Timestamp(None, TimezoneInfo::Tz | TimezoneInfo::WithTimeZone) => {
            LogicalType::Timestamptz
        }
        DataType::Numeric(_) => return Some(FrontType::Numeric),
        _ => return None,
    }))
}

fn unnested(mut expr: &Expr) -> &Expr {
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    expr
}

/// A constant or a parameter, and whether a minus stands before it.
fn signed_value(expr: &Expr) -> Option<(&Value, bool)> {
    match unnested(expr) {
        Expr::Value(value) => Some((&value.value, false)),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match unnested(expr) {
            Expr::Value(value) => Some((&value.value, true)),
            _ => None,
        },
        _ => None,
    }
}

/// A constant or a parameter with no cast: `postgres_fdw` leaves the cast out where the
/// other side of an operator says the type. Only a number takes a minus.
fn is_bare(expr: &Expr) -> bool {
    matches!(
        signed_value(expr),
        Some((_, false) | (Value::Number(..), true))
    )
}

fn is_column(expr: &Expr) -> bool {
    match unnested(expr) {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => true,
        Expr::Cast { expr, .. } => is_column(expr),
        _ => false,
    }
}

fn is_constant(expr: &Expr) -> bool {
    match unnested(expr) {
        Expr::Cast { expr, .. } => is_constant(expr),
        other => is_bare(other),
    }
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The same answer, as an expression that DataFusion does not look into when it joins lists.
fn closed(condition: &str) -> String {
    format!("({condition} > CAST(FALSE AS BOOLEAN))")
}

/// Microseconds of a time as Postgres writes it with `DateStyle = ISO`. A `timestamptz` has an
/// offset and is turned into UTC. The session's zone can put the first and the last moment of
/// the Lake before year 1 or after year 9999. `infinity` is not read.
fn micros(text: &str, zoned: bool) -> Option<i64> {
    let (text, before_christ) = match text.strip_suffix(" BC") {
        Some(text) => (text, true),
        None => (text, false),
    };
    let (date, time) = text.split_once(' ')?;
    let (time, offset) = if zoned {
        let (time, offset) = time.split_at(time.rfind(['+', '-'])?);
        let mut parts = offset[1..].split(':');
        let mut seconds = 0;
        for unit in [3600, 60, 1] {
            let Some(part) = parts.next() else { break };
            seconds += i64::from(part.parse::<u8>().ok()?) * unit;
        }
        if parts.next().is_some() {
            return None;
        }
        (
            time,
            if offset.starts_with('-') {
                -seconds
            } else {
                seconds
            },
        )
    } else {
        (time, 0)
    };
    let mut parts = date.split('-');
    let year: i32 = parts.next()?.parse().ok()?;
    let date = NaiveDate::from_ymd_opt(
        if before_christ { 1 - year } else { year },
        parts.next()?.parse().ok()?,
        parts.next()?.parse().ok()?,
    )?;
    date.and_time(NaiveTime::parse_from_str(time, "%H:%M:%S%.f").ok()?)
        .and_utc()
        .timestamp_micros()
        .checked_sub(offset * 1_000_000)
}

/// The DataFusion literal of `text` as a value of `ty`; `None` text is a null.
fn literal(ty: LogicalType, text: Option<&str>) -> Option<String> {
    let cast = |value: String, to: &str| format!("CAST({value} AS {to})");
    let time = |value: String, zone: &str| {
        format!("arrow_cast({value}, 'Timestamp(Microsecond, {zone})')")
    };
    let value = |parsed: Option<String>| match text {
        Some(_) => parsed,
        None => Some("NULL".to_owned()),
    };
    let text_value = text.unwrap_or_default();
    Some(match ty {
        LogicalType::Integer => cast(
            value(text_value.parse::<i32>().ok().map(|n| n.to_string()))?,
            "INT",
        ),
        LogicalType::BigInt => cast(
            value(text_value.parse::<i64>().ok().map(|n| n.to_string()))?,
            "BIGINT",
        ),
        LogicalType::DoublePrecision => cast(
            value(
                text_value
                    .parse::<f64>()
                    .ok()
                    // `+ 0.0` turns -0 into 0.
                    .map(|n| format!("'{:?}'", n + 0.0)),
            )?,
            "DOUBLE",
        ),
        LogicalType::Boolean => cast(
            value(match text_value {
                "t" | "true" => Some("TRUE".to_owned()),
                "f" | "false" => Some("FALSE".to_owned()),
                _ => None,
            })?,
            "BOOLEAN",
        ),
        LogicalType::Varchar | LogicalType::Text => {
            cast(value(text.map(quote_literal))?, "VARCHAR")
        }
        LogicalType::Timestamp => time(
            value(micros(text_value, false).map(|n| n.to_string()))?,
            "None",
        ),
        LogicalType::Timestamptz => time(
            value(micros(text_value, true).map(|n| n.to_string()))?,
            "Some(\"+00:00\")",
        ),
        LogicalType::Bytea | LogicalType::Jsonb => return None,
    })
}

/// The elements of a one-dimensional array as Postgres writes it.
fn array_elements(text: &str) -> Option<Vec<Option<String>>> {
    let body = text.strip_prefix('{')?.strip_suffix('}')?;
    let mut elements = Vec::new();
    let mut chars = body.chars().peekable();
    if chars.peek().is_none() {
        return Some(elements);
    }
    loop {
        let mut element = String::new();
        if chars.next_if_eq(&'"').is_some() {
            loop {
                match chars.next()? {
                    '"' => break,
                    '\\' => element.push(chars.next()?),
                    c => element.push(c),
                }
            }
            elements.push(Some(element));
        } else {
            while let Some(c) = chars.next_if(|&c| c != ',') {
                if matches!(c, '{' | '}' | '"' | '\\') {
                    return None;
                }
                element.push(c);
            }
            elements.push((element != "NULL").then_some(element));
        }
        match chars.next() {
            None => return Some(elements),
            Some(',') => {}
            Some(_) => return None,
        }
    }
}

/// A `LIKE` pattern with only `%`, `_` and `\` escaped, which both engines read alike.
/// `None` is a pattern that ends in an escape.
fn like_pattern(pattern: &str) -> Option<String> {
    let mut out = String::with_capacity(pattern.len());
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        let literal = match c {
            '%' | '_' => {
                out.push(c);
                continue;
            }
            '\\' => chars.next()?,
            c => c,
        };
        if matches!(literal, '%' | '_' | '\\') {
            out.push('\\');
        }
        out.push(literal);
    }
    Some(out)
}

fn single_name(name: &ObjectName) -> Option<&Ident> {
    match name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => Some(ident),
        _ => None,
    }
}

/// The name Postgres resolves: a quoted identifier keeps its case.
fn folded(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    }
}

/// Whether `expr` calls an aggregate, so that its `SELECT` is grouped.
fn has_aggregate(expr: &Expr) -> bool {
    sqlparser::ast::visit_expressions(expr, |e| match e {
        Expr::Function(_) => ControlFlow::Break(()),
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

impl Walk<'_> {
    fn not(&self, what: impl Into<String>) -> FrontRefusal {
        FrontRefusal::NotOnList {
            what: what.into(),
            table: self.label.clone(),
        }
    }

    fn used(&mut self, form: FrontForm) {
        self.forms.insert(form);
    }

    fn deeper(&mut self) -> Result<(), FrontRefusal> {
        self.depth += 1;
        if self.depth > MAX_DEPTH {
            return Err(self.not("an expression that nests this deep"));
        }
        Ok(())
    }

    fn alias(&mut self) -> String {
        self.aliases += 1;
        format!("t{}", self.aliases)
    }

    /// One `SELECT` with its clauses. Its relations leave the scope when it ends.
    fn query(&mut self, query: &Query) -> Result<Answer, FrontRefusal> {
        self.deeper()?;
        self.level += 1;
        let outer = self.scope.len();
        let answer = self.select(query);
        self.scope.truncate(outer);
        self.level -= 1;
        self.depth -= 1;
        answer
    }

    fn clauses<'q>(&self, query: &'q Query) -> Result<Clauses<'q>, FrontRefusal> {
        let Query {
            with,
            body,
            order_by,
            limit_clause,
            fetch,
            locks,
            for_clause,
            settings,
            format_clause,
            pipe_operators,
        } = query;
        if !locks.is_empty() {
            return Err(FrontRefusal::Locked);
        }
        if with.is_some()
            || fetch.is_some()
            || for_clause.is_some()
            || settings.is_some()
            || format_clause.is_some()
            || !pipe_operators.is_empty()
        {
            return Err(self.not("this clause"));
        }
        let SetExpr::Select(select) = body.as_ref() else {
            return Err(self.not("a set operation"));
        };
        // Every field is named, so that no clause is ever dropped in silence.
        let Select {
            select_token: _,
            optimizer_hints,
            distinct,
            select_modifiers,
            top,
            top_before_distinct: _,
            projection,
            exclude,
            into,
            from,
            lateral_views,
            prewhere,
            selection,
            connect_by,
            group_by,
            cluster_by,
            distribute_by,
            sort_by,
            having,
            named_window,
            qualify,
            window_before_qualify: _,
            value_table_mode,
            flavor,
        } = select.as_ref();
        if matches!(distinct, Some(Distinct::Distinct | Distinct::On(_))) {
            return Err(self.not("SELECT DISTINCT"));
        }
        if !optimizer_hints.is_empty()
            || select_modifiers.is_some()
            || top.is_some()
            || exclude.is_some()
            || into.is_some()
            || !lateral_views.is_empty()
            || prewhere.is_some()
            || !connect_by.is_empty()
            || !cluster_by.is_empty()
            || !distribute_by.is_empty()
            || !sort_by.is_empty()
            || !named_window.is_empty()
            || qualify.is_some()
            || value_table_mode.is_some()
            || *flavor != SelectFlavor::Standard
        {
            return Err(self.not("this clause"));
        }
        let [from] = from.as_slice() else {
            return Err(self.not("this FROM list"));
        };
        Ok(Clauses {
            from,
            selection: selection.as_ref(),
            projection,
            group_by,
            having: having.as_ref(),
            order_by: order_by.as_ref(),
            limit_clause: limit_clause.as_ref(),
        })
    }

    fn select(&mut self, query: &Query) -> Result<Answer, FrontRefusal> {
        let clauses = self.clauses(query)?;
        let from = self.join_tree(clauses.from)?;
        let filter = match clauses.selection {
            Some(selection) => Some(self.filter(selection)?),
            None => None,
        };

        let items = clauses
            .projection
            .iter()
            .map(|item| match item {
                SelectItem::UnnamedExpr(expr) => Ok(expr),
                _ => Err(self.not("this select list")),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let group_by = match clauses.group_by {
            GroupByExpr::Expressions(exprs, modifiers) if modifiers.is_empty() => exprs,
            _ => return Err(self.not("this GROUP BY")),
        };
        let order = match clauses.order_by {
            None => &[][..],
            Some(order) => match (&order.kind, &order.interpolate) {
                (OrderByKind::Expressions(exprs), None) => exprs.as_slice(),
                _ => return Err(self.not("this ORDER BY")),
            },
        };
        let grouped = !group_by.is_empty()
            || clauses.having.is_some()
            || items.iter().any(|item| has_aggregate(item))
            || order.iter().any(|key| has_aggregate(&key.expr));
        let (columns, types) = self.output(&items, grouped)?;

        let mut sql = format!("SELECT {columns} FROM {from}");
        if let Some(filter) = filter {
            sql.push_str(" WHERE ");
            sql.push_str(&filter);
        }
        sql.push_str(&self.grouping(group_by, clauses.having, &items)?);
        let (order_sql, sorted) = self.ordering(order, &items)?;
        sql.push_str(&order_sql);
        // `FrontQuery::first` puts its `LIMIT` here, where one of the query's own stands.
        let limit_at = sql.len();
        let (paging, limited) = self.paging(clauses.limit_clause)?;
        sql.push_str(&paging);

        let sorted_only = !sorted.is_empty()
            && !limited
            && items.iter().all(|item| sorted.contains(&unnested(item)));
        Ok(Answer {
            sql,
            types,
            sorted_only,
            limit_at,
        })
    }

    /// The select list, and the type of each column.
    fn output(
        &mut self,
        items: &[&Expr],
        grouped: bool,
    ) -> Result<(String, Vec<FrontType>), FrontRefusal> {
        let mut columns = Vec::with_capacity(items.len());
        let mut types = Vec::with_capacity(items.len());
        for (i, item) in items.iter().enumerate() {
            // A bare column of a query that does not group is answered as it is stored.
            let stored = !grouped
                && matches!(
                    unnested(item),
                    Expr::Identifier(_) | Expr::CompoundIdentifier(_)
                );
            let item = self.expr(item, None, !stored)?;
            columns.push(format!("{} AS \"_{}\"", item.text, i + 1));
            types.push(item.ty);
        }
        Ok((columns.join(", "), types))
    }

    /// `GROUP BY` and `HAVING`, empty for a query that has neither.
    fn grouping(
        &mut self,
        group_by: &[Expr],
        having: Option<&Expr>,
        items: &[&Expr],
    ) -> Result<String, FrontRefusal> {
        let mut sql = String::new();
        if !group_by.is_empty() {
            self.used(FrontForm::GroupBy);
            let keys = group_by
                .iter()
                .map(|key| {
                    let key = self.position(key, items)?;
                    Ok(self.expr(key, None, true)?.text)
                })
                .collect::<Result<Vec<_>, FrontRefusal>>()?;
            sql.push_str(" GROUP BY ");
            sql.push_str(&keys.join(", "));
        }
        let mut groups = Vec::new();
        if let Some(having) = having {
            self.used(FrontForm::Having);
            groups.push(self.predicate(having)?);
        }
        if !group_by.is_empty() {
            // DataFusion drops a key that it folds into a constant, and with no key left it
            // answers one row over no rows. Every group of Postgres has a row.
            groups.push("count(*) > CAST(0 AS BIGINT)".to_owned());
        }
        if !groups.is_empty() {
            sql.push_str(" HAVING ");
            sql.push_str(&groups.join(" AND "));
        }
        Ok(sql)
    }

    /// `ORDER BY`, and the expressions that it sorts by.
    fn ordering<'e>(
        &mut self,
        order: &'e [OrderByExpr],
        items: &[&'e Expr],
    ) -> Result<(String, Vec<&'e Expr>), FrontRefusal> {
        let mut sorted = Vec::with_capacity(order.len());
        let mut keys = Vec::with_capacity(order.len());
        for key in order {
            self.used(FrontForm::OrderBy);
            if key.with_fill.is_some() {
                return Err(self.not("this ORDER BY"));
            }
            let expr = self.position(&key.expr, items)?;
            sorted.push(unnested(expr));
            let descending = key.options.asc == Some(false);
            // Postgres's default, written out: nulls are larger than every value.
            let nulls_first = key.options.nulls_first.unwrap_or(descending);
            keys.push(format!(
                "{} {} NULLS {}",
                self.expr(expr, None, true)?.text,
                if descending { "DESC" } else { "ASC" },
                if nulls_first { "FIRST" } else { "LAST" },
            ));
        }
        let sql = if keys.is_empty() {
            String::new()
        } else {
            format!(" ORDER BY {}", keys.join(", "))
        };
        Ok((sql, sorted))
    }

    /// `LIMIT` and `OFFSET`, and whether there is a `LIMIT`.
    fn paging(&mut self, clause: Option<&LimitClause>) -> Result<(String, bool), FrontRefusal> {
        let (limit, offset) = match clause {
            None => (None, None),
            Some(LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            }) if limit_by.is_empty() => {
                (limit.as_ref(), offset.as_ref().map(|offset| &offset.value))
            }
            Some(_) => return Err(self.not("this LIMIT")),
        };
        let limit = match limit {
            Some(limit) => self.count_of(limit)?,
            None => None,
        };
        let mut sql = String::new();
        if let Some(limit) = limit {
            self.used(FrontForm::Limit);
            sql.push_str(&format!(" LIMIT {limit}"));
        }
        if let Some(offset) = offset
            && let Some(offset) = self.count_of(offset)?
        {
            self.used(FrontForm::Offset);
            sql.push_str(&format!(" OFFSET {offset}"));
        }
        Ok((sql, limit.is_some()))
    }

    /// The item that a `GROUP BY` or `ORDER BY` position names, or the expression itself.
    fn position<'e>(&self, key: &'e Expr, items: &[&'e Expr]) -> Result<&'e Expr, FrontRefusal> {
        match key {
            Expr::Value(value) => match &value.value {
                Value::Number(n, _) => n
                    .parse::<usize>()
                    .ok()
                    .and_then(|n| items.get(n.checked_sub(1)?).copied())
                    .ok_or_else(|| self.not("this position")),
                _ => Ok(key),
            },
            _ => Ok(key),
        }
    }

    /// The number of a `LIMIT` or an `OFFSET`; a null is none.
    fn count_of(&mut self, expr: &Expr) -> Result<Option<u64>, FrontRefusal> {
        let (value, data_type) = match unnested(expr) {
            Expr::Cast {
                kind: CastKind::DoubleColon,
                expr,
                data_type,
                array: false,
                format: None,
            } => (unnested(expr), named_type(data_type)),
            other => (other, Some(FrontType::Column(LogicalType::BigInt))),
        };
        let Expr::Value(value) = value else {
            return Err(self.not("this LIMIT"));
        };
        if data_type != Some(FrontType::Column(LogicalType::BigInt)) {
            return Err(self.not("this LIMIT"));
        }
        match self.value_text(&value.value)? {
            Some(text) => text
                .parse::<u64>()
                .map(Some)
                .map_err(|_| self.not("this LIMIT")),
            None => Ok(None),
        }
    }

    fn join_tree(&mut self, tree: &TableWithJoins) -> Result<String, FrontRefusal> {
        self.deeper()?;
        let mut sql = self.relation(&tree.relation)?;
        for join in &tree.joins {
            if join.global {
                return Err(self.not("this join"));
            }
            let right = self.relation(&join.relation)?;
            let (form, kind, on) = match &join.join_operator {
                JoinOperator::Join(on) | JoinOperator::Inner(on) => {
                    (FrontForm::InnerJoin, "INNER", on)
                }
                JoinOperator::Left(on) | JoinOperator::LeftOuter(on) => {
                    (FrontForm::LeftJoin, "LEFT", on)
                }
                JoinOperator::Right(on) | JoinOperator::RightOuter(on) => {
                    (FrontForm::RightJoin, "RIGHT", on)
                }
                JoinOperator::FullOuter(on) => (FrontForm::FullJoin, "FULL", on),
                _ => return Err(self.not("this join")),
            };
            let JoinConstraint::On(on) = on else {
                return Err(self.not("this join"));
            };
            self.used(form);
            let on = self.predicate(on)?;
            sql = format!("{sql} {kind} JOIN {right} ON {on}");
        }
        self.depth -= 1;
        Ok(sql)
    }

    fn relation(&mut self, factor: &TableFactor) -> Result<String, FrontRefusal> {
        match factor {
            TableFactor::Table {
                name,
                alias,
                args: None,
                with_hints,
                version: None,
                with_ordinality: false,
                partitions,
                json_path: None,
                sample: None,
                index_hints,
            } if with_hints.is_empty() && partitions.is_empty() && index_hints.is_empty() => {
                let [
                    ObjectNamePart::Identifier(schema),
                    ObjectNamePart::Identifier(table),
                ] = name.0.as_slice()
                else {
                    return Err(self.not("this table name"));
                };
                if folded(schema) != SCHEMA {
                    return Err(self.not("this table name"));
                }
                let label = folded(table);
                let columns = (self.tables)(&label)
                    .ok_or_else(|| FrontRefusal::UnknownTable(label.clone()))?;
                if self.label.is_empty() {
                    self.label.clone_from(&label);
                }
                let name = match alias {
                    Some(alias) if alias.columns.is_empty() => folded(&alias.name),
                    Some(_) => return Err(self.not("this table alias")),
                    None => label.clone(),
                };
                let columns = columns
                    .iter()
                    .filter_map(|column| {
                        let ty = match column.data_type.as_str() {
                            "bytea" => LogicalType::Bytea,
                            other => logical_of(other)?,
                        };
                        let name = column.name.as_str();
                        Some((name.to_owned(), quote_ident(name), FrontType::Column(ty)))
                    })
                    .collect();
                let alias = self.alias();
                let sql = format!("{} AS {alias}", quote_ident(&label));
                self.scope.push(Rel {
                    name,
                    alias,
                    columns,
                    level: self.level,
                });
                Ok(sql)
            }
            // `postgres_fdw` puts a side of a join that has its own filter into a subquery.
            TableFactor::Derived {
                lateral: false,
                subquery,
                alias: Some(alias),
                sample: None,
            } => {
                let answer = self.query(subquery)?;
                if alias.columns.len() != answer.types.len() {
                    return Err(self.not("this table alias"));
                }
                let columns = alias
                    .columns
                    .iter()
                    .zip(&answer.types)
                    .enumerate()
                    .map(|(i, (column, ty))| (folded(&column.name), format!("\"_{}\"", i + 1), *ty))
                    .collect();
                let name = folded(&alias.name);
                let alias = self.alias();
                let sql = format!("({}) AS {alias}", answer.sql);
                self.scope.push(Rel {
                    name,
                    alias,
                    columns,
                    level: self.level,
                });
                Ok(sql)
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias: None,
            } => Ok(format!("({})", self.join_tree(table_with_joins)?)),
            _ => Err(self.not("this FROM item")),
        }
    }

    /// The `WHERE` clause. `EXISTS` stands only here, as one of its `AND` terms.
    fn filter(&mut self, selection: &Expr) -> Result<String, FrontRefusal> {
        let terms = chain(selection, &BinaryOperator::And);
        if terms.len() > 1 {
            self.used(FrontForm::And);
        }
        let terms = terms
            .into_iter()
            .map(|term| match term {
                Expr::Exists {
                    subquery,
                    negated: false,
                } => {
                    self.used(FrontForm::Exists);
                    Ok(format!("EXISTS ({})", self.query(subquery)?.sql))
                }
                term => {
                    self.where_term = matches!(term, Expr::AnyOp { .. });
                    self.predicate(term)
                }
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(terms.join(" AND "))
    }

    /// A boolean expression.
    fn predicate(&mut self, expr: &Expr) -> Result<String, FrontRefusal> {
        if matches!(
            unnested(expr),
            Expr::Identifier(_) | Expr::CompoundIdentifier(_)
        ) {
            self.used(FrontForm::BooleanColumn);
        }
        let sql = self.expr(expr, Some(BOOLEAN), true)?;
        if sql.ty != BOOLEAN {
            return Err(self.not(format!("a {} as a condition", type_name(sql.ty))));
        }
        Ok(sql.text)
    }

    /// One expression. `hint` types a constant without a cast. `canonical` is false only where
    /// a column is answered or tested for null as it is stored.
    fn expr(
        &mut self,
        expr: &Expr,
        hint: Option<FrontType>,
        canonical: bool,
    ) -> Result<Sql, FrontRefusal> {
        self.deeper()?;
        let sql = self.expr_at_depth(expr, hint, canonical);
        self.depth -= 1;
        sql
    }

    fn expr_at_depth(
        &mut self,
        expr: &Expr,
        hint: Option<FrontType>,
        canonical: bool,
    ) -> Result<Sql, FrontRefusal> {
        let boolean = |text| Sql { text, ty: BOOLEAN };
        let where_term = std::mem::take(&mut self.where_term);
        if is_bare(expr) {
            return self.bare(unnested(expr), hint);
        }
        Ok(match expr {
            Expr::Nested(inner) => self.expr(inner, hint, canonical)?,
            Expr::Identifier(column) => self.column(None, column, canonical)?,
            Expr::CompoundIdentifier(parts) => match parts.as_slice() {
                [table, column] => self.column(Some(table), column, canonical)?,
                _ => return Err(self.not("this column name")),
            },
            Expr::BinaryOp {
                op: op @ (BinaryOperator::And | BinaryOperator::Or),
                ..
            } => boolean(self.junction(expr, op)?),
            Expr::BinaryOp {
                left,
                op: op @ (BinaryOperator::PGLikeMatch | BinaryOperator::PGNotLikeMatch),
                right,
            } => boolean(self.like(left, op, right)?),
            Expr::BinaryOp { left, op, right } => boolean(self.comparison(left, op, right)?),
            Expr::IsDistinctFrom(left, right) => {
                let (left, right) = self.pair(left, right)?;
                self.compared("IS DISTINCT FROM", left.ty, right.ty)?;
                self.used(FrontForm::IsDistinctFrom);
                boolean(format!("({} IS DISTINCT FROM {})", left.text, right.text))
            }
            Expr::AnyOp {
                left,
                compare_op,
                right,
                is_some: false,
            } => {
                if *compare_op != BinaryOperator::Eq {
                    return Err(self.not(format!("{compare_op} ANY")));
                }
                self.used(FrontForm::AnyArray);
                let list = self.in_list(left, right, false)?;
                // A null and a false drop a row alike, and a list as it stands prunes files.
                boolean(if where_term { list } else { closed(&list) })
            }
            Expr::AllOp {
                left,
                compare_op,
                right,
            } => {
                if *compare_op != BinaryOperator::NotEq {
                    return Err(self.not(format!("{compare_op} ALL")));
                }
                self.used(FrontForm::AllArray);
                boolean(closed(&self.in_list(left, right, true)?))
            }
            Expr::IsNull(inner) => {
                self.used(FrontForm::IsNull);
                boolean(format!("({} IS NULL)", self.expr(inner, None, false)?.text))
            }
            Expr::IsNotNull(inner) => {
                self.used(FrontForm::IsNotNull);
                boolean(format!(
                    "({} IS NOT NULL)",
                    self.expr(inner, None, false)?.text
                ))
            }
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => {
                self.used(FrontForm::Not);
                boolean(format!("(NOT {})", self.predicate(expr)?))
            }
            Expr::UnaryOp { op, expr } => {
                let inner = self.expr(expr, None, canonical)?;
                return Err(self.refuse_operator(&op.to_string(), &[inner.ty]));
            }
            Expr::Case {
                case_token: _,
                end_token: _,
                operand,
                conditions,
                else_result,
            } => self.case(
                operand.as_deref(),
                conditions,
                else_result.as_deref(),
                hint,
                canonical,
            )?,
            Expr::Cast {
                kind: CastKind::DoubleColon,
                expr,
                data_type,
                array: false,
                format: None,
            } => self.cast(expr, data_type)?,
            Expr::Function(function) => self.aggregate(function)?,
            // Three names that the parser does not read as calls.
            Expr::Ceil { expr, .. } => return Err(self.unlisted_call("ceil", &[expr])?),
            Expr::Floor { expr, .. } => return Err(self.unlisted_call("floor", &[expr])?),
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let args: Vec<&Expr> =
                    [Some(expr), substring_from.as_ref(), substring_for.as_ref()]
                        .into_iter()
                        .flatten()
                        .map(|arg| &**arg)
                        .collect();
                return Err(self.unlisted_call("substr", &args)?);
            }
            Expr::Exists { .. } => return Err(self.not("EXISTS here")),
            _ => return Err(self.not("this expression")),
        })
    }

    /// A chain of `AND` or of `OR`.
    fn junction(&mut self, expr: &Expr, op: &BinaryOperator) -> Result<String, FrontRefusal> {
        let (form, word) = match op {
            BinaryOperator::And => (FrontForm::And, " AND "),
            _ => (FrontForm::Or, " OR "),
        };
        self.used(form);
        let terms = chain(expr, op)
            .into_iter()
            .map(|term| self.predicate(term))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(format!("({})", terms.join(word)))
    }

    /// One of the six comparisons. Every other operator is refused by name.
    fn comparison(
        &mut self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
    ) -> Result<String, FrontRefusal> {
        let columns = (is_column(left), is_column(right));
        let constants = (is_constant(left), is_constant(right));
        let (left, right) = self.pair(left, right)?;
        let form = match op {
            BinaryOperator::Eq => FrontForm::Eq,
            BinaryOperator::NotEq => FrontForm::NotEq,
            BinaryOperator::Lt => FrontForm::Lt,
            BinaryOperator::LtEq => FrontForm::LtEq,
            BinaryOperator::Gt => FrontForm::Gt,
            BinaryOperator::GtEq => FrontForm::GtEq,
            _ => return Err(self.refuse_operator(&op.to_string(), &[left.ty, right.ty])),
        };
        self.compared(&op.to_string(), left.ty, right.ty)?;
        self.used(form);
        let (l, r) = (&left.text, &right.text);
        let plain = format!("({l} {op} {r})");
        // DataFusion joins equalities and lists of one column into one list, and loses the
        // null as it does. `NOT` makes an equality of a `<>`.
        Ok(match op {
            // No list is made of booleans, nor of two columns, a join's key.
            BinaryOperator::Eq | BinaryOperator::NotEq
                if left.ty != BOOLEAN && columns != (true, true) =>
            {
                let bounds = (columns.0 && constants.1) || (constants.0 && columns.1);
                match op {
                    // Two bounds are no equality, and prune files as one does.
                    BinaryOperator::Eq if bounds => format!("({l} >= {r} AND {l} <= {r})"),
                    _ if bounds => format!("({l} < {r} OR {l} > {r})"),
                    // A side with its own terms is written once.
                    _ => closed(&plain),
                }
            }
            _ => plain,
        })
    }

    fn case(
        &mut self,
        operand: Option<&Expr>,
        conditions: &[CaseWhen],
        else_result: Option<&Expr>,
        hint: Option<FrontType>,
        canonical: bool,
    ) -> Result<Sql, FrontRefusal> {
        self.used(FrontForm::Case);
        let mut sql = String::from("CASE");
        let operand = match operand {
            Some(operand) => {
                let operand = self.expr(operand, None, true)?;
                sql.push(' ');
                sql.push_str(&operand.text);
                Some(operand.ty)
            }
            None => None,
        };
        let branches: Vec<&Expr> = conditions
            .iter()
            .map(|when| &when.result)
            .chain(else_result)
            .collect();
        // A branch that is not a bare constant says the type of those that are. Each branch is
        // written once.
        let mut written = branches
            .iter()
            .map(|branch| match is_bare(branch) {
                true => Ok(None),
                false => self.expr(branch, None, canonical).map(Some),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let typed = written.iter().flatten().map(|sql| sql.ty).next().or(hint);
        for (branch, slot) in branches.iter().zip(&mut written) {
            if slot.is_none() {
                *slot = Some(self.expr(branch, typed, canonical)?);
            }
        }
        let written: Vec<Sql> = written.into_iter().flatten().collect();
        for (when, value) in conditions.iter().zip(&written) {
            let condition = match operand {
                Some(operand) => {
                    let matched = self.expr(&when.condition, Some(operand), true)?;
                    self.compared("=", operand, matched.ty)?;
                    matched.text
                }
                None => self.predicate(&when.condition)?,
            };
            sql.push_str(&format!(" WHEN {condition} THEN {}", value.text));
        }
        if else_result.is_some()
            && let Some(otherwise) = written.last()
        {
            sql.push_str(&format!(" ELSE {}", otherwise.text));
        }
        let types: Vec<FrontType> = written.iter().map(|value| value.ty).collect();
        sql.push_str(" END");
        Ok(Sql {
            text: sql,
            ty: self.unified(&types)?,
        })
    }

    fn column(
        &mut self,
        table: Option<&Ident>,
        column: &Ident,
        canonical: bool,
    ) -> Result<Sql, FrontRefusal> {
        let column = folded(column);
        let table = table.map(folded);
        let mut found = self.scope.iter().rev().filter(|rel| match &table {
            Some(table) => rel.name == *table,
            None => rel.level == self.level,
        });
        let found = match &table {
            // The innermost relation of that name.
            Some(_) => found
                .next()
                .and_then(|rel| Some((rel, rel.columns.iter().find(|c| c.0 == column)?))),
            None => {
                let mut matches = found
                    .filter_map(|rel| Some((rel, rel.columns.iter().find(|c| c.0 == column)?)));
                matches.next().filter(|_| matches.next().is_none())
            }
        };
        let Some((rel, (_, written, ty))) = found else {
            return Err(self.not("a column that the table does not have"));
        };
        let text = format!("{}.{written}", rel.alias);
        let text = match ty {
            FrontType::Column(LogicalType::DoublePrecision) if canonical => canonical_double(&text),
            // The same three values. DataFusion turns other forms into `NOT column`, which
            // keeps the column's Parquet metadata, and a query with that twice then fails.
            FrontType::Column(LogicalType::Boolean) if canonical => {
                format!("({text} > CAST(FALSE AS BOOLEAN))")
            }
            _ => text,
        };
        Ok(Sql { text, ty: *ty })
    }

    /// The text of a constant or of a parameter; a null has none.
    fn value_text(&mut self, value: &Value) -> Result<Option<String>, FrontRefusal> {
        Ok(match value {
            Value::Null => None,
            Value::Number(text, false) => Some(text.clone()),
            Value::Boolean(value) => Some(value.to_string()),
            Value::SingleQuotedString(text) | Value::EscapedStringLiteral(text) => {
                Some(text.clone())
            }
            Value::Placeholder(marker) => {
                self.used(FrontForm::Parameter);
                marker
                    .strip_prefix('$')
                    .and_then(|n| n.parse::<usize>().ok())
                    .and_then(|n| self.params.get(n.checked_sub(1)?))
                    .ok_or(FrontRefusal::Unreadable)?
                    .clone()
            }
            _ => return Err(self.not("this constant")),
        })
    }

    /// [`Self::value_text`] with the minus that stood before the value.
    fn signed_text(&mut self, value: &Value, minus: bool) -> Result<Option<String>, FrontRefusal> {
        Ok(self
            .value_text(value)?
            .map(|text| if minus { format!("-{text}") } else { text }))
    }

    /// A constant without a cast.
    fn bare(&mut self, expr: &Expr, hint: Option<FrontType>) -> Result<Sql, FrontRefusal> {
        let Some((value, minus)) = signed_value(expr) else {
            return Err(self.not("this constant"));
        };
        if matches!(value, Value::Placeholder(_)) {
            return Err(self.not("a parameter without a cast"));
        }
        let text = self.signed_text(value, minus)?;
        let hint = match hint {
            Some(FrontType::Column(ty)) => Some(ty),
            Some(FrontType::Numeric) => return Err(self.not("a numeric constant")),
            None => None,
        };
        let ty = match value {
            // A number is what Postgres reads it as, unless the other side is a double.
            Value::Number(..) if hint != Some(LogicalType::DoublePrecision) => {
                let number = text.as_deref().unwrap_or_default();
                if number.parse::<i32>().is_ok() {
                    LogicalType::Integer
                } else if number.parse::<i64>().is_ok() {
                    LogicalType::BigInt
                } else {
                    return Err(self.not("a numeric constant"));
                }
            }
            Value::Number(..) => LogicalType::DoublePrecision,
            Value::Boolean(_) => LogicalType::Boolean,
            _ => hint.unwrap_or(LogicalType::Text),
        };
        self.constant(ty, text.as_deref())
    }

    fn constant(&mut self, ty: LogicalType, text: Option<&str>) -> Result<Sql, FrontRefusal> {
        self.used(FrontForm::Constant);
        let ty_name = type_name(FrontType::Column(ty));
        let text = literal(ty, text)
            .ok_or_else(|| self.not(format!("this constant of type {ty_name}")))?;
        Ok(Sql {
            text,
            ty: FrontType::Column(ty),
        })
    }

    /// The two sides of an operator. A bare constant takes its type from the other side.
    fn pair(&mut self, left: &Expr, right: &Expr) -> Result<(Sql, Sql), FrontRefusal> {
        if is_bare(left) && !is_bare(right) {
            let right = self.expr(right, None, true)?;
            let left = self.expr(left, Some(right.ty), true)?;
            Ok((left, right))
        } else {
            let left = self.expr(left, None, true)?;
            let right = self.expr(right, Some(left.ty), true)?;
            Ok((left, right))
        }
    }

    /// The refusal of a call, or that of one of its arguments.
    fn unlisted_call(&mut self, name: &str, args: &[&Expr]) -> Result<FrontRefusal, FrontRefusal> {
        let types = args
            .iter()
            .map(|arg| Ok(self.expr(arg, None, true)?.ty))
            .collect::<Result<Vec<_>, FrontRefusal>>()?;
        Ok(self.refuse_operator(name, &types))
    }

    fn refuse_operator(&self, op: &str, types: &[FrontType]) -> FrontRefusal {
        let types: Vec<&str> = types.iter().map(|ty| type_name(*ty)).collect();
        self.not(format!("{op}({})", types.join(", ")))
    }

    fn compared(&self, op: &str, left: FrontType, right: FrontType) -> Result<(), FrontRefusal> {
        match (left, right) {
            (FrontType::Column(l), FrontType::Column(r)) if front_comparable(l, r) => Ok(()),
            _ => Err(self.refuse_operator(op, &[left, right])),
        }
    }

    /// The type of a `CASE` from the types of its branches.
    fn unified(&self, types: &[FrontType]) -> Result<FrontType, FrontRefusal> {
        use LogicalType::{BigInt, DoublePrecision, Integer, Text, Varchar};
        let mut types = types.iter();
        let first = *types.next().ok_or_else(|| self.not("this CASE"))?;
        types.try_fold(first, |so_far, &next| {
            Ok(match (so_far, next) {
                (a, b) if a == b => a,
                (FrontType::Column(a), FrontType::Column(b)) if front_comparable(a, b) => {
                    FrontType::Column(match (a, b) {
                        (DoublePrecision, _) | (_, DoublePrecision) => DoublePrecision,
                        (BigInt, _) | (_, BigInt) => BigInt,
                        (Integer, _) => Integer,
                        (Text, Varchar) | (Varchar, Text) => Text,
                        _ => a,
                    })
                }
                _ => return Err(self.refuse_operator("CASE", &[so_far, next])),
            })
        })
    }

    fn cast(&mut self, expr: &Expr, data_type: &DataType) -> Result<Sql, FrontRefusal> {
        let to = named_type(data_type);
        if is_bare(expr) {
            let Some(FrontType::Column(to)) = to else {
                return Err(self.not(format!("a constant of type {data_type}")));
            };
            let Some((value, minus)) = signed_value(expr) else {
                return Err(self.not("this constant"));
            };
            let text = self.signed_text(value, minus)?;
            return self.constant(to, text.as_deref());
        }
        let from = self.expr(expr, None, true)?;
        use LogicalType::{BigInt, DoublePrecision, Integer};
        let written = match (from.ty, to) {
            (FrontType::Column(Integer), Some(FrontType::Column(BigInt))) => "BIGINT",
            (FrontType::Column(Integer | BigInt), Some(FrontType::Column(DoublePrecision))) => {
                "DOUBLE"
            }
            _ => {
                return Err(self.not(format!("cast({} AS {data_type})", type_name(from.ty))));
            }
        };
        self.used(FrontForm::Cast);
        Ok(Sql {
            text: format!("CAST({} AS {written})", from.text),
            ty: to.unwrap_or(from.ty),
        })
    }

    /// `x = ANY (array)` as `IN`, and `x <> ALL (array)` as `NOT IN`.
    fn in_list(
        &mut self,
        left: &Expr,
        right: &Expr,
        negated: bool,
    ) -> Result<String, FrontRefusal> {
        let left = self.expr(left, None, true)?;
        let op = if negated { "<> ALL" } else { "= ANY" };
        let items = match unnested(right) {
            Expr::Array(Array { elem, .. }) => elem
                .iter()
                .map(|item| {
                    let item = self.expr(item, Some(left.ty), true)?;
                    self.compared(op, left.ty, item.ty)?;
                    Ok(item.text)
                })
                .collect::<Result<Vec<_>, FrontRefusal>>()?,
            Expr::Cast {
                kind: CastKind::DoubleColon,
                expr,
                data_type: DataType::Array(ArrayElemTypeDef::SquareBracket(element, None)),
                array: false,
                format: None,
            } => {
                let Some(FrontType::Column(ty)) = named_type(element) else {
                    return Err(self.not(format!("an array of {element}")));
                };
                self.compared(op, left.ty, FrontType::Column(ty))?;
                let Expr::Value(value) = unnested(expr) else {
                    return Err(self.not("this array"));
                };
                let Some(array) = self.value_text(&value.value)? else {
                    return Ok("CAST(NULL AS BOOLEAN)".to_owned());
                };
                array_elements(&array)
                    .ok_or_else(|| self.not("this array"))?
                    .iter()
                    .map(|item| Ok(self.constant(ty, item.as_deref())?.text))
                    .collect::<Result<Vec<_>, FrontRefusal>>()?
            }
            _ => return Err(self.not("this array")),
        };
        // Also for a null on the left, as in Postgres.
        if items.is_empty() {
            return Ok(if negated { "TRUE" } else { "FALSE" }.to_owned());
        }
        Ok(format!(
            "({} {}IN ({}))",
            left.text,
            if negated { "NOT " } else { "" },
            items.join(", ")
        ))
    }

    /// `LIKE` with a constant or a parameter as the pattern.
    fn like(
        &mut self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
    ) -> Result<String, FrontRefusal> {
        let left = self.expr(left, None, true)?;
        let negated = *op == BinaryOperator::PGNotLikeMatch;
        let constant = match unnested(right) {
            Expr::Cast {
                kind: CastKind::DoubleColon,
                expr,
                data_type: DataType::Text,
                array: false,
                format: None,
            } => unnested(expr),
            other => other,
        };
        let text = matches!(
            left.ty,
            FrontType::Column(LogicalType::Text | LogicalType::Varchar)
        );
        // The outer `None` is a pattern that is refused, the inner one a null.
        let pattern = match constant {
            Expr::Value(value)
                if text
                    && matches!(
                        value.value,
                        Value::SingleQuotedString(_)
                            | Value::EscapedStringLiteral(_)
                            | Value::Placeholder(_)
                            | Value::Null
                    ) =>
            {
                match self.value_text(&value.value)? {
                    Some(pattern) => like_pattern(&pattern).map(Some),
                    None => Some(None),
                }
            }
            _ => None,
        };
        let Some(pattern) = pattern else {
            return Err(self.not(format!("{op}({}) with this pattern", type_name(left.ty))));
        };
        self.used(if negated {
            FrontForm::NotLike
        } else {
            FrontForm::Like
        });
        let Some(pattern) = pattern else {
            return Ok("CAST(NULL AS BOOLEAN)".to_owned());
        };
        let sql = format!(
            "({} {}LIKE {})",
            left.text,
            if negated { "NOT " } else { "" },
            quote_literal(&pattern)
        );
        // With no wildcard, DataFusion makes an equality of it, and of that a list.
        Ok(if pattern.contains(['%', '_', '\\']) {
            sql
        } else {
            closed(&sql)
        })
    }

    /// `count`, `min`, `max` and `sum`. Every other function is refused by name.
    fn aggregate(&mut self, function: &Function) -> Result<Sql, FrontRefusal> {
        let Function {
            name,
            uses_odbc_syntax,
            parameters,
            args,
            filter,
            null_treatment,
            over,
            within_group,
        } = function;
        let called = single_name(name)
            .map(folded)
            .unwrap_or_else(|| name.to_string());
        let FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment,
            args,
            clauses,
        }) = args
        else {
            return Err(self.not(format!("{called}()")));
        };
        let star = matches!(
            args.as_slice(),
            [FunctionArg::Unnamed(FunctionArgExpr::Wildcard)]
        );
        let args = args
            .iter()
            .filter(|_| !star)
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => self.expr(expr, None, true),
                _ => Err(self.not(format!("{called}()"))),
            })
            .collect::<Result<Vec<_>, _>>()?;
        let types: Vec<FrontType> = args.iter().map(|arg| arg.ty).collect();
        let distinct = *duplicate_treatment == Some(DuplicateTreatment::Distinct);
        let plain = !uses_odbc_syntax
            && matches!(parameters, FunctionArguments::None)
            && clauses.is_empty()
            && null_treatment.is_none()
            && over.is_none()
            && within_group.is_empty()
            && (!distinct || called == "count");
        if !plain || !matches!(called.as_str(), "count" | "min" | "max" | "sum") {
            return Err(self.refuse_operator(&called, &types));
        }
        let condition = match filter {
            Some(filter) => {
                self.used(FrontForm::Filter);
                Some(self.predicate(filter)?)
            }
            None => None,
        };
        let filter = condition.as_ref().map_or_else(String::new, |condition| {
            format!(" FILTER (WHERE {condition})")
        });
        if called == "count" && star {
            self.used(FrontForm::CountAll);
            return Ok(Sql {
                text: format!("count(*){filter}"),
                ty: FrontType::Column(LogicalType::BigInt),
            });
        }
        let [arg] = args.as_slice() else {
            return Err(self.refuse_operator(&called, &types));
        };
        use LogicalType::{
            BigInt, DoublePrecision, Integer, Text, Timestamp, Timestamptz, Varchar,
        };
        let (form, text, ty) = match (called.as_str(), arg.ty) {
            ("count", _) if distinct => (
                FrontForm::CountDistinct,
                format!("count(DISTINCT {}){filter}", arg.text),
                FrontType::Column(BigInt),
            ),
            ("count", _) => (
                FrontForm::Count,
                format!("count({}){filter}", arg.text),
                FrontType::Column(BigInt),
            ),
            (
                "min" | "max",
                FrontType::Column(
                    of @ (Integer | BigInt | DoublePrecision | Text | Varchar | Timestamp
                    | Timestamptz),
                ),
            ) => (
                if called == "min" {
                    FrontForm::Min
                } else {
                    FrontForm::Max
                },
                if of == DoublePrecision {
                    double_extremum(&called, &arg.text, condition.as_deref())
                } else {
                    format!("{called}({}){filter}", arg.text)
                },
                // Postgres has no `max(varchar)`: it answers `text`.
                FrontType::Column(if of == Varchar { Text } else { of }),
            ),
            ("sum", FrontType::Column(Integer)) => (
                FrontForm::Sum,
                format!("sum({}){filter}", arg.text),
                FrontType::Column(BigInt),
            ),
            ("sum", FrontType::Column(BigInt)) => (
                FrontForm::Sum,
                format!("sum(CAST({} AS DECIMAL(38, 0))){filter}", arg.text),
                FrontType::Numeric,
            ),
            ("sum", FrontType::Column(DoublePrecision)) => (
                FrontForm::Sum,
                double_sum(&format!("sum({}){filter}", arg.text)),
                FrontType::Column(DoublePrecision),
            ),
            _ => return Err(self.refuse_operator(&called, &types)),
        };
        self.used(form);
        Ok(Sql { text, ty })
    }
}

/// `min` or `max` of doubles. DataFusion's grouped `min` and `max` of doubles start at the
/// largest finite value and lose a `NaN` by the order of the rows. A sort does neither. Its
/// grouped `first_value` ignores parts of a `FILTER`, so the condition goes into the value,
/// where a null sorts last.
fn double_extremum(called: &str, arg: &str, condition: Option<&str>) -> String {
    let direction = if called == "min" { "ASC" } else { "DESC" };
    let value = match condition {
        Some(condition) => format!("CASE WHEN {condition} THEN {arg} END"),
        None => arg.to_owned(),
    };
    format!("first_value({value} ORDER BY {value} {direction} NULLS LAST)")
}

/// A `sum` of doubles. An infinite sum is an error: the cast of this text fails when it runs.
/// The other branches are those of [`canonical_double`].
fn double_sum(sum: &str) -> String {
    format!(
        "CASE WHEN {sum} = {INF} OR {sum} = {NEG_INF} \
         THEN CAST(CAST({sum} AS VARCHAR) || ' is out of range for a sum' AS DOUBLE) \
         WHEN {sum} > {INF} OR {sum} < {NEG_INF} THEN CAST('NaN' AS DOUBLE) \
         ELSE {sum} + 0.0 END"
    )
}

/// The terms of a chain of one of `AND` and `OR`, in order, without recursion.
fn chain<'e>(expr: &'e Expr, joined_by: &BinaryOperator) -> Vec<&'e Expr> {
    let mut terms = Vec::new();
    let mut stack = vec![expr];
    while let Some(next) = stack.pop() {
        match unnested(next) {
            Expr::BinaryOp { left, op, right } if op == joined_by => {
                stack.push(right);
                stack.push(left);
            }
            term => terms.push(term),
        }
    }
    terms
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ColumnName;

    fn run(text: &str) -> Result<FrontQuery, FrontRefusal> {
        run_with(text, &[])
    }

    fn run_with(text: &str, params: &[Option<String>]) -> Result<FrontQuery, FrontRefusal> {
        front_query(text, params, &|label| {
            (label == "t").then(|| {
                vec![ColumnDecl {
                    name: ColumnName::new("s"),
                    data_type: "text".to_owned(),
                    nullable: true,
                    column_id: 1,
                }]
            })
        })
    }

    #[test]
    fn p1313_a_refusal_names_what_it_refuses_and_the_way_out() {
        let refused = run("SELECT lower(s) FROM org.t").unwrap_err();
        assert_eq!(
            refused.to_string(),
            "stair cannot run lower(text) on a Lake table. Put the Lake part into WITH e AS \
             MATERIALIZED (SELECT … FROM t WHERE …) and use e."
        );
        assert_eq!(
            run("SELECT s FROM org.t FOR UPDATE").unwrap_err(),
            FrontRefusal::Locked
        );
        assert_eq!(
            run("SELECT s FROM org.u").unwrap_err(),
            FrontRefusal::UnknownTable("u".to_owned())
        );
        assert_eq!(
            run("DELETE FROM org.t").unwrap_err(),
            FrontRefusal::Unreadable
        );
    }

    #[test]
    fn p1313_a_like_pattern_from_a_parameter_is_checked_as_a_constant_is() {
        let text = "SELECT s FROM org.t WHERE s ~~ $1::text";
        let written = |pattern: &str| run_with(text, &[Some(pattern.to_owned())]);
        assert!(written("o'o%").unwrap().sql().contains("LIKE 'o''o%'"));
        assert!(matches!(
            written("a\\").unwrap_err(),
            FrontRefusal::NotOnList { .. }
        ));
        let null = run_with(text, &[None]).unwrap();
        assert!(
            null.sql().contains("CAST(NULL AS BOOLEAN)"),
            "{}",
            null.sql()
        );
    }

    #[test]
    fn p1313_a_sorted_query_takes_a_limit_before_its_offset() {
        let query = run("SELECT s FROM org.t ORDER BY s OFFSET 2").unwrap();
        assert!(query.sorted_only());
        let first = query.first(1_000);
        assert!(
            first.sql().ends_with(" NULLS LAST LIMIT 1000 OFFSET 2"),
            "{}",
            first.sql()
        );
        assert!(!first.sorted_only());
        assert_eq!(
            front_labels("SELECT 1 FROM org.t a JOIN (SELECT s FROM ORG.\"U\") b ON a.s = b.s")
                .unwrap(),
            BTreeSet::from(["U".to_owned(), "t".to_owned()])
        );
    }

    /// DataFusion joins two lists of one column and loses the null, so none may reach it
    /// but an `= ANY` that is itself a `WHERE` term.
    #[test]
    fn p1313_no_list_or_equality_that_datafusion_can_join() {
        let sql = |text: &str| run(text).unwrap().sql().to_owned();
        let equal = sql("SELECT s FROM org.t WHERE s = 'a'");
        assert!(equal.contains(">=") && equal.contains("<="), "{equal}");
        let term = sql("SELECT s FROM org.t WHERE s = ANY ('{a,b}'::text[])");
        assert!(!term.contains("> CAST(FALSE"), "{term}");
        for text in [
            "SELECT s FROM org.t WHERE s <> ALL ('{a,b}'::text[])",
            "SELECT s FROM org.t WHERE NOT (s = ANY ('{a,b}'::text[]))",
            "SELECT s = ANY ('{a,b}'::text[]) FROM org.t",
            "SELECT s FROM org.t WHERE s ~~ 'a'",
        ] {
            let written = sql(text);
            assert!(written.contains("> CAST(FALSE"), "{written}");
        }
    }
}
