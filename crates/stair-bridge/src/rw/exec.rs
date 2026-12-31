// SPDX-License-Identifier: Apache-2.0
//! [`RwExecutor`] trait, text [`Row`]s, and catalog probe helpers.

use std::future::Future;

use super::error::RwError;
use super::ids::SchemaName;
use super::render::{Statement, render_columns_of, render_object_exists, render_relation_columns};
use super::spec::RwObjectKind;
use crate::ids::{ColumnName, ObjectName};
use crate::types::{Column, ColumnType};

/// One `simple_query` row. Cells are text-format; `None` is SQL NULL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Row(pub Vec<Option<String>>);

impl Row {
    /// Cells in ordinal order.
    pub fn cells(&self) -> &[Option<String>] {
        &self.0
    }

    /// Cell `i`, or `None` if missing or SQL NULL.
    pub fn get(&self, i: usize) -> Option<&str> {
        self.0.get(i).and_then(|c| c.as_deref())
    }
}

/// Send one rendered statement. Implementors: [`super::RwSession`], [`Recorder`].
pub trait RwExecutor {
    /// Execute `stmt` and return text rows (empty for DDL).
    fn execute(
        &mut self,
        stmt: &Statement,
    ) -> impl Future<Output = Result<Vec<Row>, RwError>> + Send;
}

/// True when `kind` named `name` exists in `schema`.
///
/// # Errors
///
/// Returns [`RwError`] if the probe statement fails.
pub async fn object_exists<E: RwExecutor>(
    exec: &mut E,
    kind: RwObjectKind,
    schema: SchemaName,
    name: &ObjectName,
) -> Result<bool, RwError> {
    let stmt = render_object_exists(kind, schema, name);
    let rows = exec.execute(&stmt).await?;
    Ok(!rows.is_empty())
}

/// Columns of `schema.name` in ordinal order, parsed to [`ColumnType`].
///
/// # Errors
///
/// Returns [`RwError::UnknownColumnType`] if a display type is not in the
/// closed set, [`RwError::Decode`] if a row is missing name or type.
pub async fn columns_of<E: RwExecutor>(
    exec: &mut E,
    schema: SchemaName,
    name: &ObjectName,
) -> Result<Vec<Column>, RwError> {
    let stmt = render_columns_of(schema, name);
    let rows = exec.execute(&stmt).await?;
    if rows.is_empty() {
        return Err(RwError::decode("no columns found"));
    }
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let col_name = row
            .get(0)
            .ok_or_else(|| RwError::decode("columns_of row missing column_name"))?;
        let data_type = row
            .get(1)
            .ok_or_else(|| RwError::decode("columns_of row missing data_type"))?;
        let ty: ColumnType = data_type.parse()?;
        out.push(Column::new(ColumnName::new(col_name), ty));
    }
    Ok(out)
}

/// A column observed on a RisingWave relation (`rw_catalog.rw_columns`).
///
/// `ty` is [`None`] when the display type is outside [`ColumnType`] — that
/// column is unarchivable, not a failed observation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ObservedColumn {
    /// Column name.
    pub name: ColumnName,
    /// Parsed RisingWave type, or `None` if the display type is not ours.
    pub ty: Option<ColumnType>,
    /// `rw_columns.is_primary_key`.
    pub primary_key: bool,
}

impl ObservedColumn {
    /// Observed column. `ty` is `None` for types outside [`ColumnType`].
    pub fn new(name: ColumnName, ty: Option<ColumnType>, primary_key: bool) -> Self {
        Self {
            name,
            ty,
            primary_key,
        }
    }
}

/// Visible columns of `kind` named `schema.name` in ordinal order.
///
/// Returns [`None`] when that kind does not exist (empty result). A same-name
/// relation of another kind is not a match. A display type outside
/// [`ColumnType`] is [`ObservedColumn::ty`] `None`, not an error.
///
/// # Errors
///
/// Returns [`RwError::Decode`] if a row is missing name or data type, or if
/// `is_primary_key` is not RisingWave boolean text (`t`/`f`/`true`/`false`).
pub async fn relation_columns<E: RwExecutor>(
    exec: &mut E,
    kind: RwObjectKind,
    schema: SchemaName,
    name: &ObjectName,
) -> Result<Option<Vec<ObservedColumn>>, RwError> {
    let stmt = render_relation_columns(kind, schema, name);
    let rows = exec.execute(&stmt).await?;
    if rows.is_empty() {
        return Ok(None);
    }
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let col_name = row
            .get(0)
            .ok_or_else(|| RwError::decode("relation_columns row missing name"))?;
        let data_type = row
            .get(1)
            .ok_or_else(|| RwError::decode("relation_columns row missing data_type"))?;
        let pk_raw = row
            .get(2)
            .ok_or_else(|| RwError::decode("relation_columns row missing is_primary_key"))?;
        let ty = data_type.parse::<ColumnType>().ok();
        let primary_key = parse_rw_bool(pk_raw)?;
        out.push(ObservedColumn::new(
            ColumnName::new(col_name),
            ty,
            primary_key,
        ));
    }
    Ok(Some(out))
}

fn parse_rw_bool(raw: &str) -> Result<bool, RwError> {
    match raw {
        "t" | "true" => Ok(true),
        "f" | "false" => Ok(false),
        other => Err(RwError::decode(format!(
            "relation_columns unparseable is_primary_key {other:?}"
        ))),
    }
}

/// Scripted-row fake. Records every statement. Behind `test-util` / crate tests.
#[cfg(any(test, feature = "test-util"))]
#[derive(Debug, Default)]
pub struct Recorder {
    recorded: Vec<Statement>,
    scripted: std::collections::VecDeque<Vec<Row>>,
    fail_next: Option<RwError>,
}

#[cfg(any(test, feature = "test-util"))]
impl Recorder {
    /// Empty recorder.
    pub fn new() -> Self {
        Self::default()
    }

    /// Queue rows for the next [`RwExecutor::execute`].
    pub fn push_rows(&mut self, rows: Vec<Row>) {
        self.scripted.push_back(rows);
    }

    /// Next [`RwExecutor::execute`] returns `err`.
    pub fn fail_next(&mut self, err: RwError) {
        self.fail_next = Some(err);
    }

    /// Statements executed, in order.
    pub fn statements(&self) -> &[Statement] {
        &self.recorded
    }
}

#[cfg(any(test, feature = "test-util"))]
impl RwExecutor for Recorder {
    fn execute(
        &mut self,
        stmt: &Statement,
    ) -> impl Future<Output = Result<Vec<Row>, RwError>> + Send {
        self.recorded.push(stmt.clone());
        if let Some(err) = self.fail_next.take() {
            return std::future::ready(Err(err));
        }
        // DDL always yields no rows and does not consume the scripted-query
        // queue. Worker tests enqueue probe results only.
        let rows = if stmt.sql().trim_start().starts_with("SELECT") {
            self.scripted.pop_front().unwrap_or_default()
        } else {
            Vec::new()
        };
        std::future::ready(Ok(rows))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::ObjectName;
    use crate::types::ColumnType;

    #[tokio::test]
    async fn recorder_captures_statements_and_returns_scripted_rows() {
        let mut rec = Recorder::new();
        rec.push_rows(vec![Row(vec![Some("1".to_string())])]);
        let stmt = render_object_exists(
            RwObjectKind::Table,
            SchemaName::Staging,
            &ObjectName::new("orders"),
        );
        let rows = rec.execute(&stmt).await.expect("execute");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get(0), Some("1"));
        assert_eq!(rec.statements().len(), 1);
        assert!(rec.statements()[0].sql().contains("rw_tables"));

        rec.push_rows(vec![Row(vec![Some("1".to_string())])]);
        assert!(
            object_exists(
                &mut rec,
                RwObjectKind::Table,
                SchemaName::Staging,
                &ObjectName::new("orders"),
            )
            .await
            .expect("exists")
        );
        rec.push_rows(Vec::new());
        assert!(
            !object_exists(
                &mut rec,
                RwObjectKind::Table,
                SchemaName::Staging,
                &ObjectName::new("orders"),
            )
            .await
            .expect("missing")
        );
    }

    #[tokio::test]
    async fn columns_of_parses_display_names_and_rejects_empty() {
        let mut rec = Recorder::new();
        rec.push_rows(vec![Row(vec![
            Some("id".to_string()),
            Some("bigint".to_string()),
            None,
        ])]);
        let cols = columns_of(&mut rec, SchemaName::Staging, &ObjectName::new("orders"))
            .await
            .expect("columns");
        assert_eq!(cols.len(), 1);
        assert_eq!(cols[0].name.as_str(), "id");
        assert_eq!(cols[0].ty, ColumnType::BigInt);

        let mut empty = Recorder::new();
        let err = columns_of(&mut empty, SchemaName::Public, &ObjectName::new("missing"))
            .await
            .expect_err("empty");
        assert!(matches!(err, RwError::Decode { .. }));
    }

    #[tokio::test]
    async fn relation_columns_empty_is_absent() {
        let mut rec = Recorder::new();
        rec.push_rows(Vec::new());
        let got = relation_columns(
            &mut rec,
            RwObjectKind::Table,
            SchemaName::Staging,
            &ObjectName::new("missing"),
        )
        .await
        .expect("empty");
        assert!(got.is_none());
    }

    #[tokio::test]
    async fn relation_columns_parses_types_and_pk_text() {
        let mut rec = Recorder::new();
        rec.push_rows(vec![
            Row(vec![
                Some("id".to_string()),
                Some("bigint".to_string()),
                Some("t".to_string()),
            ]),
            Row(vec![
                Some("payload".to_string()),
                Some("geometry".to_string()),
                Some("false".to_string()),
            ]),
            Row(vec![
                Some("ok".to_string()),
                Some("boolean".to_string()),
                Some("true".to_string()),
            ]),
            Row(vec![
                Some("flag".to_string()),
                Some("boolean".to_string()),
                Some("f".to_string()),
            ]),
        ]);
        let cols = relation_columns(
            &mut rec,
            RwObjectKind::Table,
            SchemaName::Staging,
            &ObjectName::new("orders"),
        )
        .await
        .expect("columns")
        .expect("present");
        assert_eq!(cols.len(), 4);
        assert_eq!(
            cols[0],
            ObservedColumn::new(ColumnName::new("id"), Some(ColumnType::BigInt), true,)
        );
        assert_eq!(cols[1].name.as_str(), "payload");
        assert_eq!(cols[1].ty, None);
        assert!(!cols[1].primary_key);
        assert!(cols[2].primary_key);
        assert!(!cols[3].primary_key);
    }

    #[tokio::test]
    async fn relation_columns_decode_errors() {
        let mut missing_name = Recorder::new();
        missing_name.push_rows(vec![Row(vec![
            None,
            Some("bigint".to_string()),
            Some("t".to_string()),
        ])]);
        let err = relation_columns(
            &mut missing_name,
            RwObjectKind::Table,
            SchemaName::Staging,
            &ObjectName::new("orders"),
        )
        .await
        .expect_err("missing name");
        assert!(matches!(err, RwError::Decode { .. }));

        let mut missing_ty = Recorder::new();
        missing_ty.push_rows(vec![Row(vec![
            Some("id".to_string()),
            None,
            Some("t".to_string()),
        ])]);
        let err = relation_columns(
            &mut missing_ty,
            RwObjectKind::Table,
            SchemaName::Staging,
            &ObjectName::new("orders"),
        )
        .await
        .expect_err("missing type");
        assert!(matches!(err, RwError::Decode { .. }));

        let mut bad_pk = Recorder::new();
        bad_pk.push_rows(vec![Row(vec![
            Some("id".to_string()),
            Some("bigint".to_string()),
            Some("yes".to_string()),
        ])]);
        let err = relation_columns(
            &mut bad_pk,
            RwObjectKind::Table,
            SchemaName::Staging,
            &ObjectName::new("orders"),
        )
        .await
        .expect_err("bad pk");
        assert!(matches!(err, RwError::Decode { .. }));

        let mut missing_pk = Recorder::new();
        missing_pk.push_rows(vec![Row(vec![
            Some("id".to_string()),
            Some("bigint".to_string()),
        ])]);
        let err = relation_columns(
            &mut missing_pk,
            RwObjectKind::Table,
            SchemaName::Staging,
            &ObjectName::new("orders"),
        )
        .await
        .expect_err("missing pk");
        assert!(matches!(err, RwError::Decode { .. }));
    }
}
