// SPDX-License-Identifier: Apache-2.0
//! An answer's rows as Postgres text, one portion for each `FETCH` (P13.13 D4). Times are UTC
//! with microseconds; `NaN`, the infinities and `bytea` are written as Postgres reads them.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch};
use arrow::datatypes::{
    DataType, Decimal128Type, Field, Float64Type, Int32Type, Int64Type, Schema, SchemaRef,
    TimeUnit, TimestampMicrosecondType,
};
use chrono::{DateTime, Datelike, Timelike};
use pgwire::api::Type;
use pgwire::api::results::{DataRowEncoder, FieldFormat, FieldInfo};
use pgwire::messages::data::DataRow;
use stair_table::{AnswerRoom, FrontQuery, FrontType, LogicalType};

use super::{Answer, Refusal};

fn unsupported(data_type: &DataType) -> Refusal {
    Refusal::new(
        "0A000",
        format!("stair cannot return a {data_type} value of a Lake table"),
    )
}

/// The Postgres type of a column. A column of any other Arrow type is refused.
fn pg_type(data_type: &DataType) -> Result<Type, Refusal> {
    Ok(match data_type {
        DataType::Int32 => Type::INT4,
        DataType::Int64 => Type::INT8,
        DataType::Float64 => Type::FLOAT8,
        DataType::Boolean => Type::BOOL,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => Type::TEXT,
        DataType::Binary | DataType::LargeBinary | DataType::BinaryView => Type::BYTEA,
        DataType::Timestamp(TimeUnit::Microsecond, None) => Type::TIMESTAMP,
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => Type::TIMESTAMPTZ,
        DataType::Decimal128(_, 0) => Type::NUMERIC,
        other => return Err(unsupported(other)),
    })
}

/// The columns of an answer of the list, which also an answer without a batch has.
pub(super) fn schema(types: &[FrontType]) -> SchemaRef {
    let data_type = |ty: &FrontType| match ty {
        FrontType::Numeric => DataType::Decimal128(38, 0),
        FrontType::Column(ty) => match ty {
            LogicalType::Integer => DataType::Int32,
            LogicalType::BigInt => DataType::Int64,
            LogicalType::DoublePrecision => DataType::Float64,
            LogicalType::Boolean => DataType::Boolean,
            LogicalType::Varchar | LogicalType::Text | LogicalType::Jsonb => DataType::Utf8,
            LogicalType::Bytea => DataType::Binary,
            LogicalType::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
            LogicalType::Timestamptz => {
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
            }
        },
    };
    let fields: Vec<Field> = types
        .iter()
        .enumerate()
        .map(|(i, ty)| Field::new(format!("_{}", i + 1), data_type(ty), true))
        .collect();
    Arc::new(Schema::new(fields))
}

/// Each row of `batches` as the text of its cells.
fn lines(
    batches: &[RecordBatch],
) -> impl Iterator<Item = Result<Vec<Option<String>>, Refusal>> + '_ {
    batches.iter().flat_map(|batch| {
        (0..batch.num_rows()).map(move |row| batch.columns().iter().map(|c| cell(c, row)).collect())
    })
}

fn rows_of(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}

fn double(value: f64) -> String {
    if value.is_nan() {
        "NaN".to_owned()
    } else if value.is_infinite() {
        let sign = if value < 0.0 { "-" } else { "" };
        format!("{sign}Infinity")
    } else {
        // The shortest text that reads back to the same value, `-0` included.
        format!("{value:?}")
    }
}

/// `micros` since 1970 as Postgres writes a timestamp, years before 1 as `BC`.
fn timestamp(micros: i64, with_zone: bool) -> Result<String, Refusal> {
    let at = DateTime::from_timestamp_micros(micros)
        .ok_or_else(|| Refusal::new("22008", "timestamp out of range".to_owned()))?;
    let (year, era) = match at.year() {
        year if year > 0 => (year, ""),
        year => (1 - year, " BC"),
    };
    let zone = if with_zone { "+00" } else { "" };
    Ok(format!(
        "{year:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:06}{zone}{era}",
        at.month(),
        at.day(),
        at.hour(),
        at.minute(),
        at.second(),
        at.timestamp_subsec_micros()
    ))
}

fn bytea(value: &[u8]) -> String {
    let mut text = String::with_capacity(2 + value.len() * 2);
    text.push_str("\\x");
    for byte in value {
        // Writing to a String does not fail.
        let _ = write!(text, "{byte:02x}");
    }
    text
}

/// The text of one cell, `None` for a null.
fn cell(column: &ArrayRef, row: usize) -> Result<Option<String>, Refusal> {
    if column.data_type() == &DataType::Null || column.is_null(row) {
        return Ok(None);
    }
    Ok(Some(match column.data_type() {
        DataType::Int32 => column.as_primitive::<Int32Type>().value(row).to_string(),
        DataType::Int64 => column.as_primitive::<Int64Type>().value(row).to_string(),
        DataType::Float64 => double(column.as_primitive::<Float64Type>().value(row)),
        DataType::Boolean => {
            let value = column.as_boolean().value(row);
            (if value { "t" } else { "f" }).to_owned()
        }
        DataType::Utf8 => column.as_string::<i32>().value(row).to_owned(),
        DataType::LargeUtf8 => column.as_string::<i64>().value(row).to_owned(),
        DataType::Utf8View => column.as_string_view().value(row).to_owned(),
        DataType::Binary => bytea(column.as_binary::<i32>().value(row)),
        DataType::LargeBinary => bytea(column.as_binary::<i64>().value(row)),
        DataType::BinaryView => bytea(column.as_binary_view().value(row)),
        DataType::Timestamp(TimeUnit::Microsecond, zone) => timestamp(
            column.as_primitive::<TimestampMicrosecondType>().value(row),
            zone.is_some(),
        )?,
        DataType::Decimal128(_, 0) => column
            .as_primitive::<Decimal128Type>()
            .value(row)
            .to_string(),
        other => return Err(unsupported(other)),
    }))
}

/// The answer of one cursor and how far it was read.
pub(super) struct Rows {
    fields: Arc<Vec<FieldInfo>>,
    batches: Vec<RecordBatch>,
    batch: usize,
    row: usize,
    /// The whole query, where `batches` holds its first rows only.
    rest: Option<Arc<FrontQuery>>,
    /// Gives the bytes of the answer back when the cursor goes.
    room: AnswerRoom,
}

impl Rows {
    pub(super) fn new(answer: Answer, room: AnswerRoom) -> Result<Self, Refusal> {
        let fields = answer
            .schema
            .fields()
            .iter()
            .map(|field| {
                let data_type = pg_type(field.data_type())?;
                let name = field.name().clone();
                Ok(FieldInfo::new(
                    name,
                    None,
                    None,
                    data_type,
                    FieldFormat::Text,
                ))
            })
            .collect::<Result<_, Refusal>>()?;
        Ok(Self {
            fields: Arc::new(fields),
            batches: answer.batches,
            batch: 0,
            row: 0,
            rest: answer.rest.map(Arc::new),
            room,
        })
    }

    /// The query to run whole before the next `count` rows can be read.
    pub(super) fn rest_for(&self, count: usize) -> Option<Arc<FrontQuery>> {
        let read = rows_of(&self.batches[..self.batch]) + self.row;
        let short = rows_of(&self.batches) - read < count;
        self.rest.clone().filter(|_| short)
    }

    /// Puts the whole answer in place of its first rows, which it must begin with. If not, the
    /// table changed between the two runs, and the two are not one answer (P13.13 D4).
    pub(super) fn complete(
        &mut self,
        whole: Vec<RecordBatch>,
        room: AnswerRoom,
    ) -> Result<(), Refusal> {
        let mut again = lines(&whole);
        for first in lines(&self.batches) {
            if again.next().transpose()? != Some(first?) {
                return Err(Refusal::new(
                    "40001",
                    "the Lake table changed while stair read it; run the query again",
                ));
            }
        }
        drop(again);
        // Where the reading stands, counted from the first row; `take` finds the batch.
        self.row += rows_of(&self.batches[..self.batch]);
        self.batch = 0;
        self.batches = whole;
        self.rest = None;
        self.room = room;
        Ok(())
    }

    pub(super) fn fields(&self) -> Arc<Vec<FieldInfo>> {
        Arc::clone(&self.fields)
    }

    /// The next `count` rows, or what is left of them.
    pub(super) fn take(&mut self, count: usize) -> Result<Vec<DataRow>, Refusal> {
        let internal = |error: pgwire::error::PgWireError| Refusal::new("XX000", error.to_string());
        let mut encoder = DataRowEncoder::new(self.fields());
        let mut portion = Vec::new();
        while portion.len() < count {
            let Some(batch) = self.batches.get(self.batch) else {
                break;
            };
            if self.row >= batch.num_rows() {
                self.row -= batch.num_rows();
                self.batch += 1;
                continue;
            }
            for column in batch.columns() {
                encoder
                    .encode_field(&cell(column, self.row)?)
                    .map_err(internal)?;
            }
            portion.push(encoder.take_row());
            self.row += 1;
        }
        Ok(portion)
    }
}

#[cfg(test)]
mod tests {
    use arrow::array::{
        BinaryArray, BooleanArray, Decimal128Array, Float32Array, Float64Array, Int32Array,
        Int64Array, StringArray, TimestampMicrosecondArray,
    };

    use super::*;

    fn texts(column: impl Array + 'static) -> Vec<Option<String>> {
        let column: ArrayRef = Arc::new(column);
        (0..column.len())
            .map(|row| cell(&column, row).expect("a cell"))
            .collect()
    }

    fn some(texts: &[&str]) -> Vec<Option<String>> {
        texts.iter().map(|text| Some((*text).to_owned())).collect()
    }

    #[test]
    fn p1313_front_writes_each_type_as_postgres_text() {
        assert_eq!(
            texts(Int32Array::from(vec![i32::MIN])),
            some(&["-2147483648"])
        );
        assert_eq!(
            texts(Int64Array::from(vec![Some(i64::MAX), None])),
            vec![Some("9223372036854775807".to_owned()), None]
        );
        assert_eq!(
            texts(Float64Array::from(vec![
                f64::NAN,
                f64::INFINITY,
                f64::NEG_INFINITY,
                -0.0,
                0.1 + 0.2,
                1e300,
            ])),
            some(&[
                "NaN",
                "Infinity",
                "-Infinity",
                "-0.0",
                "0.30000000000000004",
                "1e300"
            ])
        );
        assert_eq!(
            texts(BooleanArray::from(vec![true, false])),
            some(&["t", "f"])
        );
        assert_eq!(texts(StringArray::from(vec!["", "İ%"])), some(&["", "İ%"]));
        assert_eq!(
            texts(BinaryArray::from(vec![&[0u8, 0xff, 0x5c][..], &[][..]])),
            some(&["\\x00ff5c", "\\x"])
        );
        assert_eq!(
            texts(
                Decimal128Array::from(vec![-18_446_744_073_709_551_616_i128])
                    .with_precision_and_scale(38, 0)
                    .expect("decimal")
            ),
            some(&["-18446744073709551616"])
        );
    }

    #[test]
    fn p1313_front_writes_times_in_utc_with_full_precision() {
        let micros = vec![-1, 1_700_000_000_000_001, -62_167_219_200_000_000];
        assert_eq!(
            texts(TimestampMicrosecondArray::from(micros.clone())),
            some(&[
                "1969-12-31 23:59:59.999999",
                "2023-11-14 22:13:20.000001",
                "0001-01-01 00:00:00.000000 BC",
            ])
        );
        // The array holds UTC, whatever zone its type names.
        let zoned = TimestampMicrosecondArray::from(micros).with_timezone("+05:00");
        assert_eq!(
            texts(zoned)[1].as_deref(),
            Some("2023-11-14 22:13:20.000001+00")
        );
        let out: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![i64::MAX]));
        assert_eq!(cell(&out, 0).expect_err("out of range").code, "22008");
    }

    #[test]
    fn p1313_front_refuses_a_type_it_does_not_know() {
        assert_eq!(
            pg_type(&DataType::Float32).expect_err("float4").code,
            "0A000"
        );
        let column: ArrayRef = Arc::new(Float32Array::from(vec![1.0]));
        assert!(cell(&column, 0).is_err());
    }
}
