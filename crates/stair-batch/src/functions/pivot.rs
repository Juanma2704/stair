// SPDX-License-Identifier: Apache-2.0
//! Stair `PIVOT` wrapper: parse at compile, distinct-then-CASE at execute.

use std::collections::HashSet;

use arrow::datatypes::SchemaRef;
use arrow::record_batch::RecordBatch;
use datafusion::common::ScalarValue;
use datafusion::error::DataFusionError;

use super::{find_keyword, matching_paren, skip_ws, take_ident};
use crate::compile::is_plain_identifier;
use crate::env::sql_quote;
use crate::session::{BatchError, BatchSession};

/// Cap on discovered PIVOT value columns. Checked at execute, after DISTINCT.
pub(crate) const MAX_PIVOT_COLUMNS: usize = 1_000;

/// Parsed Stair PIVOT wrapper. The inner SELECT is returned separately and is
/// the only text DataFusion ever sees.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PivotSpec {
    /// `ON` column. Discovered values become CASE arms at execute.
    pub on_column: String,
    /// Aggregate as written (`SUM`, `AVG`, ...). Unknown names fail at execute.
    pub agg_func: String,
    /// Column the aggregate is applied to.
    pub value_column: String,
    /// `GROUP BY` columns, first-seen order.
    pub group_by: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PivotAggKind {
    Sum,
    Avg,
    Count,
    Max,
    Min,
}

impl PivotAggKind {
    fn from_str(s: &str) -> Option<Self> {
        match s.to_ascii_uppercase().as_str() {
            "SUM" => Some(PivotAggKind::Sum),
            "AVG" => Some(PivotAggKind::Avg),
            "COUNT" => Some(PivotAggKind::Count),
            "MAX" => Some(PivotAggKind::Max),
            "MIN" => Some(PivotAggKind::Min),
            _ => None,
        }
    }
}

/// Consume a Stair `PIVOT (...)` wrapper. `None` if the grammar does not match.
pub fn parse_pivot(sql: &str) -> Option<(String, PivotSpec)> {
    let start = find_keyword(sql, "PIVOT")?;
    let mut i = skip_ws(sql, start + 5);
    if i >= sql.len() || sql.as_bytes()[i] != b'(' {
        return None;
    }
    let close = matching_paren(sql, i)?;
    let inner = sql[i + 1..close].trim();
    if !starts_select(inner) {
        return None;
    }
    i = skip_ws(sql, close + 1);
    if !take_kw(sql, &mut i, "ON") {
        return None;
    }
    i = skip_ws(sql, i);
    let (on_column, next) = take_ident(sql, i)?;
    i = skip_ws(sql, next);
    if !take_kw(sql, &mut i, "USING") {
        return None;
    }
    i = skip_ws(sql, i);
    let (agg_func, next) = take_ident(sql, i)?;
    i = skip_ws(sql, next);
    if i >= sql.len() || sql.as_bytes()[i] != b'(' {
        return None;
    }
    let args_close = matching_paren(sql, i)?;
    let value_column = sql[i + 1..args_close].trim();
    if value_column.is_empty() || value_column.contains(|c: char| !is_ident_char(c)) {
        return None;
    }
    i = skip_ws(sql, args_close + 1);
    if !take_kw(sql, &mut i, "GROUP") {
        return None;
    }
    i = skip_ws(sql, i);
    if !take_kw(sql, &mut i, "BY") {
        return None;
    }
    i = skip_ws(sql, i);
    let mut rest = sql[i..].trim();
    if let Some(stripped) = rest.strip_suffix(';') {
        rest = stripped.trim();
    }
    if rest.is_empty() {
        return None;
    }
    let group_by = rest
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect::<Vec<_>>();
    if group_by.is_empty() {
        return None;
    }
    Some((
        inner.to_owned(),
        PivotSpec {
            on_column: on_column.to_owned(),
            agg_func: agg_func.to_owned(),
            value_column: value_column.to_owned(),
            group_by,
        },
    ))
}

/// Distinct values from `inner_sql`, then the CASE-rendered aggregate.
pub(crate) async fn run_pivot(
    session: &BatchSession,
    table: &str,
    inner_sql: &str,
    spec: &PivotSpec,
) -> Result<(Vec<RecordBatch>, SchemaRef), BatchError> {
    if PivotAggKind::from_str(&spec.agg_func).is_none() {
        return Err(pivot_plan_err(
            table,
            &format!("unknown pivot aggregate {}", spec.agg_func),
        ));
    }
    let distinct_sql = format!(
        "SELECT DISTINCT {} FROM ({}) AS _pivot_src",
        spec.on_column, inner_sql
    );
    let (batches, _) = execute(session, table, &distinct_sql).await?;
    let values = distinct_values(table, &spec.on_column, &batches)?;
    if values.len() > MAX_PIVOT_COLUMNS {
        return Err(pivot_plan_err(
            table,
            &format!("pivot exceeded {MAX_PIVOT_COLUMNS} columns"),
        ));
    }
    let sql = render_pivot_sql(table, inner_sql, spec, &values)?;
    execute(session, table, &sql).await
}

async fn execute(
    session: &BatchSession,
    table: &str,
    sql: &str,
) -> Result<(Vec<RecordBatch>, SchemaRef), BatchError> {
    let batches = session.run(sql).await?;
    let schema = batches.first().map(RecordBatch::schema).ok_or_else(|| {
        BatchError::Exec(DataFusionError::Internal(format!(
            "{table}: result schema missing"
        )))
    })?;
    Ok((batches, schema))
}

fn render_pivot_sql(
    table: &str,
    inner: &str,
    spec: &PivotSpec,
    values: &[String],
) -> Result<String, BatchError> {
    let mut select = spec.group_by.join(", ");
    for value in values {
        // CASE matches the cell as stored (`TA`); the alias must pass the
        // write-path identifier gate, which is lowercase-only. Python folds
        // only at validation and keeps Polars' original case.
        let alias = value.to_ascii_lowercase();
        if !is_plain_identifier(&alias) {
            return Err(pivot_plan_err(
                table,
                "pivot value is not a plain identifier",
            ));
        }
        let literal = sql_quote(value);
        if !select.is_empty() {
            select.push_str(", ");
        }
        select.push_str(&format!(
            "COALESCE({agg}(CASE WHEN {col} = {lit} THEN {x} END), 0) AS \"{alias}\"",
            agg = spec.agg_func,
            col = spec.on_column,
            lit = literal.as_str(),
            x = spec.value_column,
            alias = alias,
        ));
    }
    let group_by = spec.group_by.join(", ");
    Ok(format!(
        "SELECT {select} FROM ({inner}) AS _pivot_src GROUP BY {group_by}"
    ))
}

fn distinct_values(
    table: &str,
    column: &str,
    batches: &[RecordBatch],
) -> Result<Vec<String>, BatchError> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for batch in batches {
        let Some(array) = batch.column_by_name(column) else {
            return Err(pivot_plan_err(table, "pivot DISTINCT missing ON column"));
        };
        for i in 0..array.len() {
            let scalar = ScalarValue::try_from_array(array, i).map_err(BatchError::Exec)?;
            match utf8_scalar(scalar) {
                Ok(None) => {}
                Ok(Some(value)) => {
                    if seen.insert(value.clone()) {
                        out.push(value);
                    }
                }
                Err(()) => {
                    return Err(pivot_plan_err(table, "pivot ON column is not text"));
                }
            }
        }
    }
    Ok(out)
}

pub(crate) fn utf8_scalar(value: ScalarValue) -> Result<Option<String>, ()> {
    match value {
        ScalarValue::Utf8(v) | ScalarValue::LargeUtf8(v) | ScalarValue::Utf8View(v) => Ok(v),
        ScalarValue::Dictionary(_, inner) => utf8_scalar(*inner),
        ScalarValue::Null => Ok(None),
        _ => Err(()),
    }
}

fn pivot_plan_err(table: &str, detail: &str) -> BatchError {
    BatchError::Plan(DataFusionError::Plan(format!("{table}: {detail}")))
}

fn starts_select(inner: &str) -> bool {
    let bytes = inner.as_bytes();
    bytes.len() >= 6
        && bytes[..6].eq_ignore_ascii_case(b"SELECT")
        && (bytes.len() == 6 || !is_ident_char(bytes[6] as char))
}

fn take_kw(sql: &str, i: &mut usize, kw: &str) -> bool {
    let bytes = sql.as_bytes();
    let needle = kw.as_bytes();
    if *i + needle.len() > bytes.len() {
        return false;
    }
    if !bytes[*i..*i + needle.len()].eq_ignore_ascii_case(needle) {
        return false;
    }
    let after = *i + needle.len();
    if after < bytes.len() && is_ident_char(bytes[after] as char) {
        return false;
    }
    *i = after;
    true
}

fn is_ident_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '_'
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pivot_alias_folds_case_and_keeps_the_cell_literal() {
        let spec = PivotSpec {
            on_column: "state".into(),
            agg_func: "SUM".into(),
            value_column: "duration".into(),
            group_by: vec!["batch_id".into()],
        };
        let sql = render_pivot_sql("pivot_state", "SELECT 1", &spec, &["TA".into()]).expect("sql");
        assert!(sql.contains("AS \"ta\""), "{sql}");
        assert!(sql.contains("'TA'"), "{sql}");
        assert!(!sql.contains("AS \"TA\""), "{sql}");
    }
}
