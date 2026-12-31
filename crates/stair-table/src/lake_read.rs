// SPDX-License-Identifier: Apache-2.0
//! The Lake read seam (D-IC14, PD5): one `SELECT` over a table label, executed by the worker.
//!
//! `stair-table` links no tonic, so the engine is a trait and the Table API binary
//! implements it. The SQL names the label only, never a namespace or an Iceberg name.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

use arrow::record_batch::RecordBatch;
use async_trait::async_trait;
use stair_bridge::LogicalType;
use stair_bridge::table_sql::{CmpOp, IsTest, NullsOrder, OrderBy, Projection, Where};

use crate::error::{QueryFault, TableError, Unsupported};
use crate::front::FrontQuery;
use crate::instant::{instant_text, parse_instant};
use crate::model::{OrgId, TableName};
use crate::query::{BoundQuery, conjunction, type_token};
use crate::statement::StatementColumn;

/// One rendered `SELECT`. Built only by [`render_lake_select`], so no caller passes raw SQL.
#[derive(Debug, PartialEq, Eq)]
pub struct LakeSelect(String);

impl LakeSelect {
    /// The statement text, for the engine to send.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// One validated statement for the worker engine. Built only by `statement::render`, so no
/// caller passes raw SQL (P12.43 PD1).
#[derive(Debug, PartialEq, Eq)]
pub struct LakeStatement {
    plain: String,
}

impl LakeStatement {
    pub(crate) fn new(plain: String) -> Self {
        Self { plain }
    }

    /// The statement as rendered. The engine plans it for the column names and types.
    pub fn schema_sql(&self) -> &str {
        &self.plain
    }

    /// The statement under positional aliases `c1..cn`, so duplicate output names do not
    /// collide (PD5). `n` is the column count the engine read from the plan of
    /// [`Self::schema_sql`].
    pub fn data_sql(&self, columns: usize) -> String {
        let aliases: Vec<String> = (1..=columns).map(|i| format!("c{i}")).collect();
        format!(
            "SELECT * FROM ({}) AS q({})",
            self.plain,
            aliases.join(", ")
        )
    }
}

/// The columns and cell rows of one statement.
#[derive(Debug, PartialEq)]
pub struct StatementRows {
    pub columns: Vec<StatementColumn>,
    pub rows: Vec<Vec<serde_json::Value>>,
}

/// The REST JSON row array of one read and its row count.
#[derive(Debug, PartialEq, Eq)]
pub struct LakePage {
    pub rows: u64,
    pub body: String,
}

/// One column the engine reports for a table: its name and exact SQL type name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LakeColumnInfo {
    pub name: String,
    pub data_type: String,
}

/// What the answer to one query of the Lake front may hold, and all answers of the process
/// (P13.13 D8).
const ANSWER_BYTES: usize = 64 << 20;
const ALL_ANSWERS_BYTES: usize = 256 << 20;

/// The bytes that the answers of one process hold.
#[derive(Debug, Default)]
pub struct AnswerMemory(Arc<AtomicUsize>);

impl AnswerMemory {
    /// The room of one answer.
    pub fn room(&self) -> AnswerRoom {
        AnswerRoom(Arc::new(Held {
            all: Arc::clone(&self.0),
            bytes: AtomicUsize::new(0),
            full: OnceLock::new(),
        }))
    }
}

/// What one answer holds of its [`AnswerMemory`]. The last clone to go gives it back.
#[derive(Clone, Debug)]
pub struct AnswerRoom(Arc<Held>);

#[derive(Debug)]
struct Held {
    all: Arc<AtomicUsize>,
    bytes: AtomicUsize,
    full: OnceLock<&'static str>,
}

impl Drop for Held {
    fn drop(&mut self) {
        self.all.fetch_sub(*self.bytes.get_mut(), Ordering::Relaxed);
    }
}

impl AnswerRoom {
    /// Takes `bytes` of an answer as they arrive. `false` when the answer or the process has
    /// no room for them.
    #[must_use]
    pub fn take(&self, bytes: usize) -> bool {
        let held = &self.0;
        let limit = if held.bytes.load(Ordering::Relaxed).saturating_add(bytes) > ANSWER_BYTES {
            "64 MiB for the answer to one query"
        } else if held
            .all
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes)
            > ALL_ANSWERS_BYTES
        {
            held.all.fetch_sub(bytes, Ordering::Relaxed);
            "256 MiB for all answers that stair holds"
        } else {
            held.bytes.fetch_add(bytes, Ordering::Relaxed);
            return true;
        };
        // The first refusal stays.
        let _ = held.full.set(limit);
        false
    }

    /// The limit that refused bytes, if one did.
    pub(crate) fn full(&self) -> Option<&'static str> {
        self.0.full.get().copied()
    }
}

#[async_trait]
pub trait LakeEngine: Send + Sync + 'static {
    /// Runs `sql` over one table label of `org`.
    async fn read(&self, org: &OrgId, sql: &LakeSelect) -> Result<LakePage, TableError>;

    /// Runs one validated statement for `org`. An engine that cannot run statements refuses.
    async fn query(&self, _org: &OrgId, _sql: &LakeStatement) -> Result<StatementRows, TableError> {
        Err(TableError::NotSupported {
            what: Unsupported::Excluded,
        })
    }

    /// Runs one query of the Lake front. Counts bytes as they arrive and stops at `room`. An
    /// engine that cannot run one refuses.
    async fn batches(
        &self,
        _org: &OrgId,
        _sql: &FrontQuery,
        _room: &AnswerRoom,
    ) -> Result<Vec<RecordBatch>, TableError> {
        Err(TableError::NotSupported {
            what: Unsupported::Excluded,
        })
    }

    /// The columns of table `label` of `org` (P12.42 D-BI7). `None` is a table that does not
    /// exist. An engine that cannot describe knows no table.
    async fn describe(
        &self,
        _org: &OrgId,
        _label: &TableName,
    ) -> Result<Option<Vec<LakeColumnInfo>>, TableError> {
        Ok(None)
    }

    /// The source position the mirror of `label` has applied, as `lsn.class.ordinal` (P12.43
    /// D-ST3). `None` when the engine cannot tell, so the position is unknown.
    async fn mirror_position(
        &self,
        _org: &OrgId,
        _label: &TableName,
    ) -> Result<Option<String>, TableError> {
        Ok(None)
    }
}

/// Renders the v1 read features: filters, `order`, `limit` and `offset`.
///
/// Identifiers come from the label and the bound column set. Literals come from the filter
/// text parsed to its declared type and then through [`quote_literal`] or a number's own
/// rendering, never from the request text itself.
pub fn render_lake_select(label: &TableName, bound: &BoundQuery) -> Result<LakeSelect, TableError> {
    let mut sql = String::from("SELECT ");
    push_projection(&mut sql, &bound.projection);
    sql.push_str(" FROM ");
    sql.push_str(&quote_ident(label.as_str()));
    if !bound.filter.is_empty() {
        sql.push_str(" WHERE ");
        push_where(&mut sql, &conjunction(bound.filter.clone()))?;
    }
    push_order(&mut sql, &bound.order);
    if let Some(limit) = bound.limit {
        sql.push_str(&format!(" LIMIT {limit}"));
    }
    if bound.offset > 0 {
        sql.push_str(&format!(" OFFSET {}", bound.offset));
    }
    Ok(LakeSelect(sql))
}

/// A double-quoted identifier, `"` doubled.
fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The only function that turns text into a SQL string literal: `'` doubled.
pub(crate) fn quote_literal(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

fn push_projection(sql: &mut String, projection: &Projection) {
    let items: Vec<String> = projection
        .columns()
        .iter()
        .map(|(column, key)| {
            format!(
                "{} AS {}",
                quote_ident(column.as_str()),
                quote_ident(key.as_str())
            )
        })
        .collect();
    sql.push_str(&items.join(", "));
}

fn push_order(sql: &mut String, order: &[OrderBy]) {
    if order.is_empty() {
        return;
    }
    let items: Vec<String> = order
        .iter()
        .map(|item| {
            let mut text = quote_ident(item.column.as_str());
            if item.descending {
                text.push_str(" DESC");
            }
            match item.nulls {
                Some(NullsOrder::First) => text.push_str(" NULLS FIRST"),
                Some(NullsOrder::Last) => text.push_str(" NULLS LAST"),
                None => {}
            }
            text
        })
        .collect();
    sql.push_str(" ORDER BY ");
    sql.push_str(&items.join(", "));
}

fn push_where(sql: &mut String, filter: &Where) -> Result<(), TableError> {
    match filter {
        Where::Cmp { column, op, value } => {
            sql.push_str(&quote_ident(column.name.as_str()));
            sql.push_str(match op {
                CmpOp::Eq => " = ",
                CmpOp::Neq => " <> ",
                CmpOp::Gt => " > ",
                CmpOp::Gte => " >= ",
                CmpOp::Lt => " < ",
                CmpOp::Lte => " <= ",
            });
            sql.push_str(&literal(column.ty, value)?);
        }
        Where::In { column, values } => match values.as_slice() {
            [only] if only.is_empty() => sql.push_str("FALSE"),
            _ => {
                let items = values
                    .iter()
                    .map(|value| literal(column.ty, value))
                    .collect::<Result<Vec<_>, _>>()?;
                sql.push_str(&quote_ident(column.name.as_str()));
                sql.push_str(" IN (");
                sql.push_str(&items.join(", "));
                sql.push(')');
            }
        },
        Where::Like {
            column,
            case_insensitive,
            pattern,
        } => {
            sql.push_str(&quote_ident(column.as_str()));
            sql.push_str(if *case_insensitive {
                " ILIKE "
            } else {
                " LIKE "
            });
            sql.push_str(&quote_literal(pattern));
        }
        Where::Is { column, test } => {
            sql.push_str(&quote_ident(column.as_str()));
            sql.push_str(match test {
                IsTest::Null => " IS NULL",
                IsTest::True => " IS TRUE",
                IsTest::False => " IS FALSE",
            });
        }
        Where::Any(terms) if terms.is_empty() => sql.push_str("FALSE"),
        Where::Any(terms) => push_joined(sql, terms, " OR ")?,
        Where::All(terms) if terms.is_empty() => sql.push_str("TRUE"),
        Where::All(terms) => push_joined(sql, terms, " AND ")?,
    }
    Ok(())
}

fn push_joined(sql: &mut String, terms: &[Where], separator: &str) -> Result<(), TableError> {
    sql.push('(');
    for (i, term) in terms.iter().enumerate() {
        if i > 0 {
            sql.push_str(separator);
        }
        push_where(sql, term)?;
    }
    sql.push(')');
    Ok(())
}

/// `text` parsed as `ty`, then rendered from the parsed value.
fn literal(ty: LogicalType, text: &str) -> Result<String, TableError> {
    let mismatch = || TableError::InvalidQuery {
        fault: QueryFault::TypeMismatch {
            operator: "filter",
            column_type: type_token(ty),
        },
    };
    match ty {
        LogicalType::Integer => text.parse::<i32>().map(|n| n.to_string()).map_err(|_| ()),
        LogicalType::BigInt => text.parse::<i64>().map(|n| n.to_string()).map_err(|_| ()),
        LogicalType::DoublePrecision => text
            .parse::<f64>()
            .ok()
            .filter(|n| n.is_finite())
            .map(|n| format!("{n:?}"))
            .ok_or(()),
        LogicalType::Boolean => match text.to_ascii_lowercase().as_str() {
            "true" => Ok("TRUE".to_owned()),
            "false" => Ok("FALSE".to_owned()),
            _ => Err(()),
        },
        LogicalType::Timestamp | LogicalType::Timestamptz => parse_instant(text)
            .map(|micros| format!("TIMESTAMP '{}'", instant_text(micros, ty)))
            .map_err(|_| ()),
        LogicalType::Varchar | LogicalType::Text => Ok(quote_literal(text)),
        LogicalType::Bytea | LogicalType::Jsonb => Err(()),
    }
    .map_err(|_| mismatch())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use sqlparser::ast::{
        BinaryOperator, Expr, ObjectNamePart, SetExpr, Statement, TableFactor, UnaryOperator, Value,
    };
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;
    use stair_bridge::ColumnName;
    use stair_bridge::table_sql::TypedColumn;

    /// V14: 64 MiB for one answer, 256 MiB for all, and each is given back with its room.
    #[test]
    fn p1313_the_answers_of_a_process_share_their_memory() {
        let memory = AnswerMemory::default();
        let room = memory.room();
        assert!(room.take(ANSWER_BYTES));
        assert!(!room.take(1), "above one answer");
        assert_eq!(room.full(), Some("64 MiB for the answer to one query"));

        let mut held = vec![room];
        for _ in 1..ALL_ANSWERS_BYTES / ANSWER_BYTES {
            let room = memory.room();
            assert!(room.take(ANSWER_BYTES));
            held.push(room);
        }
        let last = memory.room();
        assert!(!last.take(1), "above all answers");
        assert_eq!(
            last.full(),
            Some("256 MiB for all answers that stair holds")
        );

        let shared = held.pop().expect("a room");
        let other = shared.clone();
        drop(shared);
        assert!(!memory.room().take(1), "a clone still holds it");
        drop(other);
        assert!(memory.room().take(ANSWER_BYTES));
    }

    fn projection() -> Projection {
        Projection::new(vec![(ColumnName::new("id"), ColumnName::new("id"))]).expect("one column")
    }

    fn bound(filter: Vec<Where>) -> BoundQuery {
        BoundQuery {
            filter,
            projection: projection(),
            order: Vec::new(),
            offset: 0,
            limit: Some(10),
        }
    }

    fn compare(ty: LogicalType, value: &str) -> BoundQuery {
        bound(vec![Where::Cmp {
            column: TypedColumn {
                name: ColumnName::new("c"),
                ty,
            },
            op: CmpOp::Eq,
            value: value.to_owned(),
        }])
    }

    /// The single `SELECT`'s `FROM` identifier and the right side of its one comparison.
    fn parsed(sql: &LakeSelect) -> (String, Option<Expr>) {
        let mut statements =
            Parser::parse_sql(&GenericDialect {}, sql.as_str()).expect("the engine parses it");
        assert_eq!(statements.len(), 1, "exactly one statement");
        let Statement::Query(query) = statements.remove(0) else {
            panic!("not a query");
        };
        let SetExpr::Select(select) = *query.body else {
            panic!("not a SELECT");
        };
        let TableFactor::Table { name, .. } = &select.from[0].relation else {
            panic!("FROM is not a table");
        };
        let [ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
            panic!("FROM is not one identifier");
        };
        let right = match select.selection {
            Some(Expr::BinaryOp { right, .. }) => Some(*right),
            _ => None,
        };
        (ident.value.clone(), right)
    }

    fn text_of(expr: &Expr) -> String {
        match expr {
            Expr::Value(value) => match &value.value {
                Value::SingleQuotedString(text) => text.clone(),
                other => panic!("not a string literal: {other:?}"),
            },
            other => panic!("not a value: {other:?}"),
        }
    }

    fn number_of(expr: &Expr) -> String {
        match expr {
            Expr::Value(value) => match &value.value {
                Value::Number(text, _) => text.clone(),
                other => panic!("not a number: {other:?}"),
            },
            Expr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
            } => format!("-{}", number_of(expr)),
            other => panic!("not a number: {other:?}"),
        }
    }

    #[test]
    fn lake_quote_fixed_strings_parse_back_to_their_input() {
        for text in [
            "",
            "'",
            "''",
            "a'b",
            "\"",
            "\\",
            "\\'",
            "'; DROP TABLE x; --",
            "\0",
            "é日本\u{1F600}",
        ] {
            let sql =
                render_lake_select(&TableName::new("orders"), &compare(LogicalType::Text, text))
                    .expect("renders");
            let (from, right) = parsed(&sql);
            assert_eq!(from, "orders");
            assert_eq!(text_of(&right.expect("a comparison")), text, "{sql:?}");
        }
    }

    #[test]
    fn lake_quote_fixed_labels_stay_one_identifier() {
        for label in ["a b", "a\"b", "\"", "x\" WHERE 1=1 --", "t_00ff"] {
            let sql =
                render_lake_select(&TableName::new(label), &bound(Vec::new())).expect("renders");
            assert_eq!(parsed(&sql).0, label, "{sql:?}");
        }
    }

    #[test]
    fn lake_quote_extreme_numbers_and_timestamps_render_from_parsed_values() {
        for (ty, text, want) in [
            (
                LogicalType::BigInt,
                "9223372036854775807",
                "9223372036854775807",
            ),
            (
                LogicalType::BigInt,
                "-9223372036854775808",
                "-9223372036854775808",
            ),
            (LogicalType::Integer, "-2147483648", "-2147483648"),
        ] {
            let sql = render_lake_select(&TableName::new("t"), &compare(ty, text)).expect("ok");
            assert_eq!(number_of(&parsed(&sql).1.expect("comparison")), want);
        }
        let sql = render_lake_select(
            &TableName::new("t"),
            &compare(LogicalType::Timestamptz, "2026-01-02T03:04:05.5+02:00"),
        )
        .expect("ok");
        let (_, right) = parsed(&sql);
        assert!(
            sql.as_str()
                .contains("TIMESTAMP '2026-01-02T01:04:05.500000+00:00'"),
            "{sql:?} {right:?}"
        );
    }

    #[test]
    fn lake_quote_a_value_of_the_wrong_type_is_a_refusal_not_sql() {
        for (ty, text) in [
            (LogicalType::BigInt, "1 OR 1=1"),
            (LogicalType::Integer, "2147483648"),
            (LogicalType::Boolean, "maybe"),
            (LogicalType::Timestamp, "yesterday"),
            (LogicalType::DoublePrecision, "NaN"),
        ] {
            assert!(
                matches!(
                    render_lake_select(&TableName::new("t"), &compare(ty, text)),
                    Err(TableError::InvalidQuery { .. })
                ),
                "{ty:?} {text:?}"
            );
        }
    }

    /// The near-miss: a renderer that does not double `'` must fail the property.
    #[test]
    fn lake_quote_the_near_miss_without_doubling_is_caught() {
        let text = "a' OR '1'='1";
        let broken = format!("SELECT \"id\" AS \"id\" FROM \"t\" WHERE \"c\" = '{text}'");
        let holds = Parser::parse_sql(&GenericDialect {}, &broken)
            .ok()
            .and_then(|mut statements| match statements.pop()? {
                Statement::Query(query) => match *query.body {
                    SetExpr::Select(select) => select.selection,
                    _ => None,
                },
                _ => None,
            })
            .is_some_and(|selection| matches!(
                selection,
                Expr::BinaryOp { right, .. } if matches!(
                    &*right,
                    Expr::Value(value) if value.value == Value::SingleQuotedString(text.to_owned())
                )
            ));
        assert!(!holds, "an undoubled quote must not round-trip");
    }

    proptest! {
        #[test]
        fn lake_quote_any_string_is_one_select_and_one_equal_literal(
            text in any::<String>(),
            label in any::<String>(),
        ) {
            let sql = render_lake_select(
                &TableName::new(label.as_str()),
                &compare(LogicalType::Varchar, &text),
            )
            .expect("renders");
            let (from, right) = parsed(&sql);
            prop_assert_eq!(from, label);
            prop_assert_eq!(text_of(&right.expect("a comparison")), text);
        }

        #[test]
        fn lake_quote_any_i64_parses_back_to_itself(n in any::<i64>()) {
            let sql = render_lake_select(
                &TableName::new("t"),
                &compare(LogicalType::BigInt, &n.to_string()),
            )
            .expect("renders");
            prop_assert_eq!(number_of(&parsed(&sql).1.expect("comparison")), n.to_string());
        }

        #[test]
        fn lake_quote_an_in_list_keeps_every_item(
            items in proptest::collection::vec(any::<String>(), 2..6),
        ) {
            let filter = vec![Where::In {
                column: TypedColumn { name: ColumnName::new("c"), ty: LogicalType::Text },
                values: items.clone(),
            }];
            let sql = render_lake_select(&TableName::new("t"), &bound(filter)).expect("renders");
            let mut statements = Parser::parse_sql(&GenericDialect {}, sql.as_str()).expect("parses");
            prop_assert_eq!(statements.len(), 1);
            let Statement::Query(query) = statements.remove(0) else { panic!("query") };
            let SetExpr::Select(select) = *query.body else { panic!("select") };
            let Some(Expr::InList { list, .. }) = select.selection else { panic!("in list") };
            let got: Vec<String> = list.iter().map(text_of).collect();
            prop_assert_eq!(got, items);
        }
    }

    #[test]
    fn lake_quote_the_from_is_the_label_and_names_no_iceberg_table() {
        let sql = render_lake_select(&TableName::new("orders"), &bound(Vec::new())).expect("ok");
        let (from, _) = parsed(&sql);
        assert_eq!(from, "orders");
        assert!(!sql.as_str().contains("t_"), "{sql:?}");
        assert!(sql.as_str().contains("FROM \"orders\""));
    }

    #[test]
    fn lake_quote_an_operator_is_not_a_literal() {
        let sql =
            render_lake_select(&TableName::new("t"), &compare(LogicalType::Text, "x")).expect("ok");
        let mut statements = Parser::parse_sql(&GenericDialect {}, sql.as_str()).expect("parses");
        let Statement::Query(query) = statements.remove(0) else {
            panic!("query")
        };
        let SetExpr::Select(select) = *query.body else {
            panic!("select")
        };
        assert!(matches!(
            select.selection,
            Some(Expr::BinaryOp {
                op: BinaryOperator::Eq,
                ..
            })
        ));
    }
}
