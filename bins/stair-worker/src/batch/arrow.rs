// SPDX-License-Identifier: Apache-2.0
//! A view's result batches to the columns its table stores (P12.46 SA7).

use std::sync::Arc;

use arrow::array::{Array, AsArray, new_null_array};
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Schema, SchemaRef, TimeUnit, TimestampMicrosecondType};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use stair_batch::{BatchType, fits, to_micros};
use stair_org::{ColumnType as DeclaredType, MaterializedView};

/// One column a view's table holds for a result (P12.46 SA7).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ViewColumn {
    pub(crate) name: String,
    /// Its position in the result. A lake scan's batches keep the stored names (`c{id}`), so
    /// only the position names a column of a batch.
    pub(crate) source: Option<usize>,
    pub(crate) ty: BatchType,
    pub(crate) nullable: bool,
}

/// The columns of one result of `view`: the declared ones, then those only the result has (a
/// `PIVOT` names its columns at run time).
///
/// # Errors
///
/// A text that names the column, never a value: its type cannot be stored, or the result's type
/// does not fit the declared one.
pub(crate) fn view_columns(
    view: &MaterializedView,
    result: &Schema,
) -> Result<Vec<ViewColumn>, String> {
    let mut columns = Vec::with_capacity(result.fields().len());
    for declared in &view.columns {
        let name = &declared.name;
        let ty = declared_type(declared.ty)
            .ok_or_else(|| format!("column `{name}` has a type a view cannot store"))?;
        let source = result.index_of(name).ok();
        if let Some(at) = source {
            fits(result.field(at).data_type(), ty)
                .map_err(|lossy| format!("column `{name}`: {lossy}; cast in the query"))?;
        }
        columns.push(ViewColumn {
            name: name.clone(),
            source,
            ty,
            nullable: declared.nullable,
        });
    }
    for (at, field) in result.fields().iter().enumerate() {
        let name = field.name();
        if view.columns.iter().any(|declared| declared.name == *name) {
            continue;
        }
        let ty = inferred_type(field.data_type()).ok_or_else(|| {
            format!(
                "column `{name}` has Arrow type {}; cast it in the query",
                field.data_type()
            )
        })?;
        columns.push(ViewColumn {
            name: name.clone(),
            source: Some(at),
            ty,
            nullable: true,
        });
    }
    Ok(columns)
}

fn declared_type(ty: DeclaredType) -> Option<BatchType> {
    Some(match ty {
        DeclaredType::Integer => BatchType::Integer,
        DeclaredType::Bigint => BatchType::BigInt,
        DeclaredType::DoublePrecision => BatchType::DoublePrecision,
        DeclaredType::Text => BatchType::Text,
        DeclaredType::Varchar => BatchType::Varchar,
        DeclaredType::Boolean => BatchType::Boolean,
        DeclaredType::Bytea => BatchType::Bytea,
        DeclaredType::Timestamp => BatchType::Timestamp,
        DeclaredType::Timestamptz => BatchType::Timestamptz,
        DeclaredType::Date | DeclaredType::Interval | DeclaredType::Jsonb => return None,
    })
}

/// The widest stored type of an undeclared column: integers are `bigint`, strings `varchar`.
fn inferred_type(data_type: &DataType) -> Option<BatchType> {
    [
        BatchType::BigInt,
        BatchType::DoublePrecision,
        BatchType::Varchar,
        BatchType::Boolean,
        BatchType::Bytea,
        BatchType::Timestamp,
        BatchType::Timestamptz,
    ]
    .into_iter()
    .find(|ty| fits(data_type, *ty).is_ok())
}

/// `batch` as the view's table stores it: one array per field of `target`, from the column at
/// the same position of `columns`. `None` is a stored column the view no longer has: it is null.
///
/// # Errors
///
/// A text that names the column, never a value: a null in a `not null` column, or a value the
/// stored type cannot hold.
pub(crate) fn fit_batch(
    batch: &RecordBatch,
    target: &SchemaRef,
    columns: &[Option<&ViewColumn>],
) -> Result<RecordBatch, String> {
    let rows = batch.num_rows();
    // A value out of the stored type's range is an error, never a null.
    let options = CastOptions {
        safe: false,
        ..CastOptions::default()
    };
    let arrays = target
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, column)| {
            let Some(column) = column else {
                return Ok(new_null_array(field.data_type(), rows));
            };
            let found = column.source.and_then(|at| batch.columns().get(at));
            let nulls = found.map_or(rows, |array| array.logical_null_count());
            if !column.nullable && nulls > 0 {
                return Err(format!(
                    "column `{}` is declared not null but holds NULL",
                    column.name
                ));
            }
            let Some(array) = found else {
                return Ok(new_null_array(field.data_type(), rows));
            };
            let out_of_range = || {
                format!(
                    "column `{}` holds a value its type cannot store",
                    column.name
                )
            };
            let cast = cast_with_options(array, field.data_type(), &options)
                .map_err(|_| out_of_range())?;
            if let Some(times) = cast.as_primitive_opt::<TimestampMicrosecondType>() {
                let edges = [arrow::compute::min(times), arrow::compute::max(times)];
                for micros in edges.into_iter().flatten() {
                    to_micros(TimeUnit::Microsecond, micros).map_err(|_| out_of_range())?;
                }
            }
            Ok(cast)
        })
        .collect::<Result<Vec<_>, String>>()?;
    let count = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::clone(target), arrays, &count)
        .map_err(|_| "the result does not match the table's schema".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Int32Array, Int64Array, TimestampMicrosecondArray};
    use arrow::datatypes::{Field, Int64Type};
    use stair_org::ColumnEntry;

    fn view(columns: &[(&str, DeclaredType, bool)]) -> MaterializedView {
        MaterializedView {
            name: "daily".to_owned(),
            columns: columns
                .iter()
                .map(|(name, ty, nullable)| ColumnEntry {
                    name: (*name).to_owned(),
                    ty: *ty,
                    nullable: *nullable,
                })
                .collect(),
            query: "select 1".to_owned(),
        }
    }

    #[test]
    fn refresh_columns_are_the_declared_ones_then_the_results_own() {
        let result = Schema::new(vec![
            Field::new("shop", DataType::Utf8View, true),
            Field::new("n", DataType::Int32, true),
        ]);
        let declared = view(&[("n", DeclaredType::Bigint, false)]);
        let columns = view_columns(&declared, &result).expect("columns");
        let got: Vec<_> = columns
            .iter()
            .map(|c| (c.name.as_str(), c.ty.to_string(), c.nullable))
            .collect();
        assert_eq!(
            got,
            [
                ("n", "bigint".to_owned(), false),
                ("shop", "varchar".to_owned(), true)
            ]
        );

        let lossy = view(&[("shop", DeclaredType::Bigint, true)]);
        let refused = view_columns(&lossy, &result).expect_err("misfit");
        assert!(refused.contains("`shop`"), "{refused}");
        let unstorable = view(&[("n", DeclaredType::Jsonb, true)]);
        assert!(view_columns(&unstorable, &result).is_err());
    }

    #[test]
    fn refresh_a_batch_is_cast_to_the_table_and_a_dropped_column_is_null() {
        let result = batch(
            vec![Field::new("n", DataType::Int32, true)],
            vec![Arc::new(Int32Array::from(vec![Some(7), None]))],
        );
        let target = Arc::new(Schema::new(vec![
            Field::new("c1", DataType::Int64, true),
            Field::new("c2", DataType::Utf8, true),
        ]));
        let mut column = ViewColumn {
            name: "n".to_owned(),
            source: Some(0),
            ty: BatchType::BigInt,
            nullable: true,
        };
        let fitted = fit_batch(&result, &target, &[Some(&column), None]).expect("fitted");
        let numbers = fitted.column(0).as_primitive::<Int64Type>();
        assert_eq!(numbers.value(0), 7);
        assert!(numbers.is_null(1));
        assert_eq!(fitted.column(1).null_count(), 2);

        column.nullable = false;
        let refused = fit_batch(&result, &target, &[Some(&column), None])
            .expect_err("a null in a not null column");
        assert!(refused.contains("`n`"), "{refused}");
    }

    #[test]
    fn refresh_a_batch_is_read_by_position_whatever_its_names() {
        let declared = view(&[("n", DeclaredType::Bigint, false)]);
        let planned = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
        let columns = view_columns(&declared, &planned).expect("columns");
        // A lake scan yields the stored name, not the query's.
        let scanned = batch(
            vec![Field::new("c1", DataType::Int64, true)],
            vec![Arc::new(Int64Array::from(vec![7]))],
        );
        let target = Arc::new(Schema::new(vec![Field::new("c1", DataType::Int64, true)]));
        let fitted = fit_batch(&scanned, &target, &[columns.first()]).expect("fitted");
        assert_eq!(fitted.column(0).as_primitive::<Int64Type>().value(0), 7);
    }

    #[test]
    fn refresh_a_timestamp_outside_the_stored_range_is_refused() {
        let late: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![i64::MAX]));
        let result = batch(
            vec![Field::new("at", late.data_type().clone(), true)],
            vec![late],
        );
        let target = Arc::new(Schema::new(vec![Field::new(
            "c1",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        )]));
        let column = ViewColumn {
            name: "at".to_owned(),
            source: Some(0),
            ty: BatchType::Timestamp,
            nullable: true,
        };
        assert!(fit_batch(&result, &target, &[Some(&column)]).is_err());
    }

    fn batch(fields: Vec<Field>, arrays: Vec<ArrayRef>) -> RecordBatch {
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("batch")
    }
}
