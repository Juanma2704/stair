// SPDX-License-Identifier: Apache-2.0
//! Filter pushdown for Lake tables (P12.37 D-IC10): DataFusion filters to one Iceberg
//! predicate, so the fork prunes manifests and files by the bucket and day fields and by file
//! statistics. A port of `vendor/iceberg-rust/crates/integrations/datafusion/src/physical_plan/
//! expr_to_predicate.rs`, narrowed to what a Lake table needs; stair-batch never imports
//! `iceberg-datafusion`.
//!
//! The scan reports `Inexact`, so DataFusion re-applies every filter. A converted predicate
//! therefore only has to be implied by the filter: it may keep extra rows, never drop one.
//! `AND` may drop a side it cannot convert. `OR` and `NOT` convert whole or not at all.

use datafusion::logical_expr::{BinaryExpr, Expr, Operator};
use datafusion::scalar::ScalarValue;
use iceberg::expr::{BinaryExpression, Predicate, PredicateOperator, Reference, UnaryExpression};
use iceberg::spec::Datum;

/// The filters it can convert, combined with `AND`; `None` when none converts.
/// `stored_name` maps a declared column name to its stored `c<id>` name; a column it does not
/// know leaves the expression out.
pub(crate) fn to_predicate(
    filters: &[Expr],
    stored_name: &dyn Fn(&str) -> Option<String>,
) -> Option<Predicate> {
    filters
        .iter()
        .filter_map(|filter| convert(filter, stored_name, false))
        .reduce(Predicate::and)
}

/// `negated` is set under a `NOT`: only a leaf converts there, with its operator flipped.
fn convert(
    expr: &Expr,
    stored_name: &dyn Fn(&str) -> Option<String>,
    negated: bool,
) -> Option<Predicate> {
    match expr {
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::And,
            right,
        }) if !negated => {
            let (left, right) = (
                convert(left, stored_name, false),
                convert(right, stored_name, false),
            );
            match (left, right) {
                (Some(left), Some(right)) => Some(left.and(right)),
                (left, right) => left.or(right),
            }
        }
        Expr::BinaryExpr(BinaryExpr {
            left,
            op: Operator::Or,
            right,
        }) if !negated => {
            Some(convert(left, stored_name, false)?.or(convert(right, stored_name, false)?))
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            compare(left, *op, right, stored_name, negated)
        }
        Expr::Not(inner) if !negated => convert(inner, stored_name, true),
        Expr::InList(list) => {
            let column = column(&list.expr, stored_name)?;
            let datums: Option<Vec<Datum>> = list.list.iter().map(datum).collect();
            Some(if list.negated != negated {
                column.is_not_in(datums?)
            } else {
                column.is_in(datums?)
            })
        }
        Expr::IsNull(inner) => Some(null_test(column(inner, stored_name)?, !negated)),
        Expr::IsNotNull(inner) => Some(null_test(column(inner, stored_name)?, negated)),
        _ => None,
    }
}

fn null_test(column: Reference, is_null: bool) -> Predicate {
    let op = if is_null {
        PredicateOperator::IsNull
    } else {
        PredicateOperator::NotNull
    };
    Predicate::Unary(UnaryExpression::new(op, column))
}

fn column(expr: &Expr, stored_name: &dyn Fn(&str) -> Option<String>) -> Option<Reference> {
    match expr {
        Expr::Column(column) => stored_name(&column.name).map(Reference::new),
        _ => None,
    }
}

/// `column op literal`, or `literal op column` with the operator turned around.
fn compare(
    left: &Expr,
    op: Operator,
    right: &Expr,
    stored_name: &dyn Fn(&str) -> Option<String>,
    negated: bool,
) -> Option<Predicate> {
    let (column, datum, op) = match (column(left, stored_name), datum(right)) {
        (Some(column), Some(datum)) => (column, datum, op),
        _ => (column(right, stored_name)?, datum(left)?, op.swap()?),
    };
    let op = match (op, negated) {
        (Operator::Eq, false) | (Operator::NotEq, true) => PredicateOperator::Eq,
        (Operator::NotEq, false) | (Operator::Eq, true) => PredicateOperator::NotEq,
        (Operator::Lt, false) | (Operator::GtEq, true) => PredicateOperator::LessThan,
        (Operator::LtEq, false) | (Operator::Gt, true) => PredicateOperator::LessThanOrEq,
        (Operator::Gt, false) | (Operator::LtEq, true) => PredicateOperator::GreaterThan,
        (Operator::GtEq, false) | (Operator::Lt, true) => PredicateOperator::GreaterThanOrEq,
        _ => return None,
    };
    Some(Predicate::Binary(BinaryExpression::new(op, column, datum)))
}

fn datum(expr: &Expr) -> Option<Datum> {
    let Expr::Literal(value, _) = expr else {
        return None;
    };
    Some(match value {
        ScalarValue::Boolean(Some(v)) => Datum::bool(*v),
        ScalarValue::Int32(Some(v)) => Datum::int(*v),
        ScalarValue::Int64(Some(v)) => Datum::long(*v),
        ScalarValue::Float64(Some(v)) => Datum::double(*v),
        ScalarValue::Utf8(Some(v))
        | ScalarValue::LargeUtf8(Some(v))
        | ScalarValue::Utf8View(Some(v)) => Datum::string(v),
        ScalarValue::TimestampMicrosecond(Some(v), None) => Datum::timestamp_micros(*v),
        ScalarValue::TimestampMicrosecond(Some(v), Some(_)) => Datum::timestamptz_micros(*v),
        _ => return None,
    })
}

#[cfg(test)]
#[path = "lake_filter_tests.rs"]
pub(crate) mod tests;
