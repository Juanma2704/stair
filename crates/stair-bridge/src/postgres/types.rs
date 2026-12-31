// SPDX-License-Identifier: Apache-2.0
//! [`LogicalType`] ↔ Postgres DDL tokens and types, and [`ToSql`] for [`Value`] and
//! [`SyncValue`].

use std::error::Error as StdError;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::{BufMut, BytesMut};
use tokio_postgres::types::{IsNull, ToSql, Type, to_sql_checked};

use super::synced::SyncValue;
use crate::types::Value;
use crate::write::LogicalType;

/// DDL token written into serving `CREATE` / `ALTER`. Bare `VARCHAR`, no length.
pub fn logical_to_ddl(ty: LogicalType) -> &'static str {
    match ty {
        LogicalType::Integer => "INTEGER",
        LogicalType::BigInt => "BIGINT",
        LogicalType::DoublePrecision => "DOUBLE PRECISION",
        LogicalType::Boolean => "BOOLEAN",
        LogicalType::Timestamp => "TIMESTAMP",
        LogicalType::Timestamptz => "TIMESTAMPTZ",
        LogicalType::Varchar => "VARCHAR",
        LogicalType::Text => "TEXT",
        LogicalType::Bytea => "BYTEA",
        LogicalType::Jsonb => "JSONB",
    }
}

/// The type of a column that [`logical_to_ddl`] declares.
pub(super) fn logical_to_type(ty: LogicalType) -> Type {
    match ty {
        LogicalType::Integer => Type::INT4,
        LogicalType::BigInt => Type::INT8,
        LogicalType::DoublePrecision => Type::FLOAT8,
        LogicalType::Boolean => Type::BOOL,
        LogicalType::Timestamp => Type::TIMESTAMP,
        LogicalType::Timestamptz => Type::TIMESTAMPTZ,
        LogicalType::Varchar => Type::VARCHAR,
        LogicalType::Text => Type::TEXT,
        LogicalType::Bytea => Type::BYTEA,
        LogicalType::Jsonb => Type::JSONB,
    }
}

/// Microseconds from 1970-01-01 to Postgres' zero, 2000-01-01.
const POSTGRES_EPOCH_US: i64 = 946_684_800_000_000;

/// Microseconds since 1970 as Postgres counts them. `i64::MIN` and `MAX` are its infinities
/// too. A time so early that it has no count becomes one that Postgres refuses with `22008`,
/// never `-infinity`.
fn postgres_micros(unix: i64) -> i64 {
    match unix {
        i64::MIN | i64::MAX => unix,
        _ => unix.saturating_sub(POSTGRES_EPOCH_US).max(i64::MIN + 1),
    }
}

impl SyncValue {
    /// Whether the binary form of this value is that of a column of `ty`.
    pub(super) fn fits(&self, ty: &Type) -> bool {
        match self {
            Self::Null => true,
            Self::Bool(_) => *ty == Type::BOOL,
            Self::Integer(_) => *ty == Type::INT4,
            Self::BigInt(_) => *ty == Type::INT8,
            Self::Double(_) => *ty == Type::FLOAT8,
            Self::Text(_) => matches!(*ty, Type::TEXT | Type::VARCHAR),
            Self::Bytes(_) => *ty == Type::BYTEA,
            Self::Json(_) => *ty == Type::JSONB,
            Self::Timestamp(_) => *ty == Type::TIMESTAMP,
            Self::Timestamptz(_) => *ty == Type::TIMESTAMPTZ,
        }
    }
}

/// The binary form that `COPY` reads. Every value keeps its bits; `jsonb` is its version byte
/// and the text, which Postgres parses.
impl ToSql for SyncValue {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn StdError + Sync + Send>> {
        if !self.fits(ty) {
            return Err("synced value of another type".into());
        }
        match self {
            Self::Null => return Ok(IsNull::Yes),
            Self::Bool(v) => out.put_u8(u8::from(*v)),
            Self::Integer(v) => out.put_i32(*v),
            Self::BigInt(v) => out.put_i64(*v),
            Self::Double(v) => out.put_f64(*v),
            Self::Text(v) => out.put_slice(v.as_bytes()),
            Self::Bytes(v) => out.put_slice(v),
            Self::Json(v) => {
                out.put_u8(1);
                out.put_slice(v.as_bytes());
            }
            Self::Timestamp(v) | Self::Timestamptz(v) => out.put_i64(postgres_micros(*v)),
        }
        Ok(IsNull::No)
    }

    fn accepts(ty: &Type) -> bool {
        matches!(
            *ty,
            Type::BOOL
                | Type::INT4
                | Type::INT8
                | Type::FLOAT8
                | Type::TEXT
                | Type::VARCHAR
                | Type::BYTEA
                | Type::JSONB
                | Type::TIMESTAMP
                | Type::TIMESTAMPTZ
        )
    }

    to_sql_checked!();
}

/// `information_schema.columns.data_type` (and aliases) → [`LogicalType`].
///
/// `smallint` ⇒ [`LogicalType::BigInt`]; `real` / `numeric` ⇒
/// [`LogicalType::DoublePrecision`]. Types outside this map are `None`.
pub fn logical_from_display(display: &str) -> Option<LogicalType> {
    let collapsed: String = display
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_lowercase();
    match collapsed.as_str() {
        "integer" => Some(LogicalType::Integer),
        "bigint" | "smallint" => Some(LogicalType::BigInt),
        "double precision" | "real" | "numeric" => Some(LogicalType::DoublePrecision),
        "boolean" => Some(LogicalType::Boolean),
        "timestamp" | "timestamp without time zone" => Some(LogicalType::Timestamp),
        "timestamptz" | "timestamp with time zone" => Some(LogicalType::Timestamptz),
        "varchar" | "character varying" => Some(LogicalType::Varchar),
        "text" => Some(LogicalType::Text),
        "bytea" => Some(LogicalType::Bytea),
        "jsonb" => Some(LogicalType::Jsonb),
        _ => None,
    }
}

fn epoch_offset_to_system_time(
    offset: i64,
    unit: fn(u64) -> Duration,
) -> Result<SystemTime, Box<dyn StdError + Sync + Send>> {
    let shifted = if offset >= 0 {
        UNIX_EPOCH.checked_add(unit(offset as u64))
    } else {
        UNIX_EPOCH.checked_sub(unit(offset.unsigned_abs()))
    };
    shifted.ok_or_else(|| "timestamptz out of range".into())
}

fn timestamptz_to_system_time(millis: i64) -> Result<SystemTime, Box<dyn StdError + Sync + Send>> {
    epoch_offset_to_system_time(millis, Duration::from_millis)
}

impl ToSql for Value {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn StdError + Sync + Send>> {
        match self {
            Self::Null => Ok(IsNull::Yes),
            _ => bind(self, ty, out),
        }
    }

    fn accepts(ty: &Type) -> bool {
        matches!(
            *ty,
            Type::INT2
                | Type::INT4
                | Type::INT8
                | Type::FLOAT4
                | Type::FLOAT8
                | Type::BOOL
                | Type::TIMESTAMP
                | Type::TIMESTAMPTZ
                | Type::BYTEA
        ) || <String as ToSql>::accepts(ty)
    }

    to_sql_checked!();
}

/// Encode by the prepared parameter type, not the [`Value`] variant.
///
/// `logical_from_display` folds `integer`/`smallint` into [`LogicalType::BigInt`]
/// and `real` into [`LogicalType::DoublePrecision`], so classify will not ALTER
/// an existing INT4/FLOAT4 column. The old `accepts` union then let INT4 through
/// (via `i32`) while `to_sql` still wrote an 8-byte INT8 payload, which Postgres
/// rejects as `22P03`. Bind width follows `ty`.
fn bind(
    value: &Value,
    ty: &Type,
    out: &mut BytesMut,
) -> Result<IsNull, Box<dyn StdError + Sync + Send>> {
    match *ty {
        Type::INT2 => {
            let n = i16::try_from(int_i64(value)?)?;
            <i16 as ToSql>::to_sql(&n, ty, out)
        }
        Type::INT4 => {
            let n = i32::try_from(int_i64(value)?)?;
            <i32 as ToSql>::to_sql(&n, ty, out)
        }
        Type::INT8 => {
            let n = int_i64(value)?;
            <i64 as ToSql>::to_sql(&n, ty, out)
        }
        Type::FLOAT4 => {
            let n = float_f64(value)? as f32;
            <f32 as ToSql>::to_sql(&n, ty, out)
        }
        Type::FLOAT8 => {
            let n = float_f64(value)?;
            <f64 as ToSql>::to_sql(&n, ty, out)
        }
        Type::BOOL => {
            let n = bool_value(value)?;
            <bool as ToSql>::to_sql(&n, ty, out)
        }
        Type::TIMESTAMP | Type::TIMESTAMPTZ => {
            let st = instant_to_system_time(value)?;
            <SystemTime as ToSql>::to_sql(&st, ty, out)
        }
        Type::BYTEA => match value {
            Value::Bytes(bytes) => <&[u8] as ToSql>::to_sql(&bytes.as_slice(), ty, out),
            _ => Err("cannot bind as bytea".into()),
        },
        _ if <String as ToSql>::accepts(ty) => bind_text(value, ty, out),
        _ => Err(format!("cannot bind to {ty}").into()),
    }
}

fn int_i64(value: &Value) -> Result<i64, Box<dyn StdError + Sync + Send>> {
    match value {
        Value::Int(v) => Ok(i64::from(*v)),
        Value::BigInt(v) => Ok(*v),
        _ => Err("cannot bind as integer".into()),
    }
}

fn float_f64(value: &Value) -> Result<f64, Box<dyn StdError + Sync + Send>> {
    match value {
        Value::Float(v) => Ok(*v),
        Value::Int(v) => Ok(f64::from(*v)),
        Value::BigInt(v) => Ok(*v as f64),
        _ => Err("cannot bind as float".into()),
    }
}

fn bool_value(value: &Value) -> Result<bool, Box<dyn StdError + Sync + Send>> {
    match value {
        Value::Bool(v) => Ok(*v),
        _ => Err("cannot bind as boolean".into()),
    }
}

fn instant_to_system_time(value: &Value) -> Result<SystemTime, Box<dyn StdError + Sync + Send>> {
    match value {
        Value::Timestamptz(ms) => timestamptz_to_system_time(*ms),
        Value::TimestampMicros(us) => epoch_offset_to_system_time(*us, Duration::from_micros),
        _ => Err("cannot bind as timestamp".into()),
    }
}

fn bind_text(
    value: &Value,
    ty: &Type,
    out: &mut BytesMut,
) -> Result<IsNull, Box<dyn StdError + Sync + Send>> {
    match value {
        Value::Text(s) | Value::Json(s) => <&str as ToSql>::to_sql(&s.as_str(), ty, out),
        Value::Int(v) => <&str as ToSql>::to_sql(&v.to_string().as_str(), ty, out),
        Value::BigInt(v) => <&str as ToSql>::to_sql(&v.to_string().as_str(), ty, out),
        Value::Float(v) => <&str as ToSql>::to_sql(&v.to_string().as_str(), ty, out),
        Value::Bool(v) => <&str as ToSql>::to_sql(&v.to_string().as_str(), ty, out),
        Value::Timestamptz(ms) => <&str as ToSql>::to_sql(&ms.to_string().as_str(), ty, out),
        Value::TimestampMicros(_) => Err("cannot bind microsecond timestamp as text".into()),
        Value::Bytes(_) => Err("cannot bind bytes as text".into()),
        Value::Null => Err("cannot bind null as text".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jsonb_maps_and_binds_as_text() {
        assert_eq!(logical_to_ddl(LogicalType::Jsonb), "JSONB");
        assert_eq!(logical_from_display("JSONB"), Some(LogicalType::Jsonb));
        let json = r#"{"body":"quote'\\slash"}"#;
        let mut bytes = BytesMut::new();
        let null = Value::Json(json.to_owned())
            .to_sql_checked(&Type::TEXT, &mut bytes)
            .expect("text bind");
        assert!(matches!(null, IsNull::No));
        assert_eq!(bytes.as_ref(), json.as_bytes());
        assert!(
            !<Value as ToSql>::accepts(&Type::JSONB),
            "cast must keep the parameter textual"
        );
    }

    #[test]
    fn ddl_tokens_are_bare_varchar_and_not_rw_column_type() {
        assert_eq!(logical_to_ddl(LogicalType::BigInt), "BIGINT");
        assert_eq!(
            logical_to_ddl(LogicalType::DoublePrecision),
            "DOUBLE PRECISION"
        );
        assert_eq!(logical_to_ddl(LogicalType::Boolean), "BOOLEAN");
        assert_eq!(logical_to_ddl(LogicalType::Timestamp), "TIMESTAMP");
        assert_eq!(logical_to_ddl(LogicalType::Timestamptz), "TIMESTAMPTZ");
        assert_eq!(logical_to_ddl(LogicalType::Varchar), "VARCHAR");
        assert_ne!(logical_to_ddl(LogicalType::Varchar), "TEXT");
        assert!(!logical_to_ddl(LogicalType::Varchar).contains('('));
    }

    #[test]
    fn display_map_coerces_integer_aliases_unlike_rw() {
        assert_eq!(logical_from_display("bigint"), Some(LogicalType::BigInt));
        assert_eq!(logical_from_display("integer"), Some(LogicalType::Integer));
        assert_eq!(logical_from_display("SMALLINT"), Some(LogicalType::BigInt));
        assert_eq!(
            logical_from_display("double precision"),
            Some(LogicalType::DoublePrecision)
        );
        assert_eq!(
            logical_from_display("real"),
            Some(LogicalType::DoublePrecision)
        );
        assert_eq!(
            logical_from_display("numeric"),
            Some(LogicalType::DoublePrecision)
        );
        assert_eq!(logical_from_display("boolean"), Some(LogicalType::Boolean));
        assert_eq!(
            logical_from_display("timestamp without time zone"),
            Some(LogicalType::Timestamp)
        );
        assert_eq!(
            logical_from_display("timestamp with time zone"),
            Some(LogicalType::Timestamptz)
        );
        assert_eq!(
            logical_from_display("TIMESTAMPTZ"),
            Some(LogicalType::Timestamptz)
        );
        assert_eq!(
            logical_from_display("character varying"),
            Some(LogicalType::Varchar)
        );
        assert_eq!(logical_from_display("varchar"), Some(LogicalType::Varchar));
        assert_eq!(logical_from_display("jsonb"), Some(LogicalType::Jsonb));
        assert_eq!(logical_from_display("text"), Some(LogicalType::Text));
        assert_eq!(logical_from_display("bytea"), Some(LogicalType::Bytea));
    }

    #[test]
    fn ddl_round_trip_every_logical_type() {
        for ty in [
            LogicalType::Integer,
            LogicalType::BigInt,
            LogicalType::DoublePrecision,
            LogicalType::Boolean,
            LogicalType::Timestamp,
            LogicalType::Timestamptz,
            LogicalType::Varchar,
            LogicalType::Text,
            LogicalType::Bytea,
        ] {
            let back = logical_from_display(logical_to_ddl(ty)).expect("ddl token");
            assert_eq!(back, ty, "from_display(to_ddl) for {ty:?}");
        }
    }

    #[test]
    fn timestamptz_epoch_is_unix_epoch() {
        let st = timestamptz_to_system_time(0).expect("epoch");
        assert_eq!(st, UNIX_EPOCH);
        let before = timestamptz_to_system_time(-1000).expect("before epoch");
        assert!(before < UNIX_EPOCH);
    }

    fn encode(value: &Value, ty: &Type) -> BytesMut {
        let mut out = BytesMut::new();
        value.to_sql(ty, &mut out).expect("encode");
        out
    }

    #[test]
    fn bigint_to_int4_is_four_bytes() {
        let out = encode(&Value::BigInt(42), &Type::INT4);
        assert_eq!(out.len(), 4);
        assert_eq!(out.as_ref(), &42i32.to_be_bytes());
    }

    #[test]
    fn bigint_to_int8_is_eight_bytes() {
        let out = encode(&Value::BigInt(42), &Type::INT8);
        assert_eq!(out.len(), 8);
        assert_eq!(out.as_ref(), &42i64.to_be_bytes());
    }

    #[test]
    fn bigint_too_wide_for_int4_errors() {
        let mut out = BytesMut::new();
        let err = match Value::BigInt(i64::from(i32::MAX) + 1).to_sql(&Type::INT4, &mut out) {
            Err(err) => err,
            Ok(_) => panic!("overflow should not encode"),
        };
        assert!(out.is_empty());
        assert!(!err.to_string().contains("2147483648"));
    }

    #[test]
    fn timestamptz_to_timestamp_is_eight_bytes() {
        let out = encode(&Value::Timestamptz(0), &Type::TIMESTAMP);
        assert_eq!(out.len(), 8);
        let tstz = encode(&Value::Timestamptz(0), &Type::TIMESTAMPTZ);
        assert_eq!(tstz.len(), 8);
    }

    #[test]
    fn micros_bind_exactly_to_timestamp_and_timestamptz_including_before_1970() {
        // Postgres counts microseconds from 2000-01-01 (946_684_800 s after the Unix epoch).
        let postgres_epoch_us = 946_684_800_000_000i64;
        for ty in [Type::TIMESTAMP, Type::TIMESTAMPTZ] {
            for micros in [postgres_epoch_us + 1, postgres_epoch_us + 2, -1, -1_000_001] {
                let out = encode(&Value::TimestampMicros(micros), &ty);
                assert_eq!(out.as_ref(), &(micros - postgres_epoch_us).to_be_bytes());
            }
        }
    }

    #[test]
    fn millisecond_timestamptz_binding_is_unchanged() {
        let out = encode(&Value::Timestamptz(1_000), &Type::TIMESTAMPTZ);
        assert_eq!(
            out.as_ref(),
            &(1_000_000i64 - 946_684_800_000_000).to_be_bytes()
        );
    }

    #[test]
    fn text_binder_refuses_microsecond_timestamp() {
        let mut out = BytesMut::new();
        let refused = Value::TimestampMicros(1).to_sql(&Type::TEXT, &mut out);
        assert!(refused.is_err());
        assert!(out.is_empty());
    }

    #[test]
    fn text_to_varchar_is_utf8() {
        let out = encode(&Value::Text("PR".into()), &Type::VARCHAR);
        assert_eq!(out.as_ref(), b"PR");
    }

    #[test]
    fn a_synced_value_has_the_binary_form_of_its_column_only() {
        let form = |value: SyncValue, ty: Type| {
            let mut out = BytesMut::new();
            value.to_sql_checked(&ty, &mut out).map(|_| out.to_vec())
        };
        let micros = |us| form(SyncValue::Timestamptz(us), Type::TIMESTAMPTZ).expect("time");
        assert_eq!(micros(POSTGRES_EPOCH_US + 1), 1i64.to_be_bytes());
        assert_eq!(micros(i64::MIN), i64::MIN.to_be_bytes());
        assert_eq!(micros(i64::MAX), i64::MAX.to_be_bytes());
        // Too early for Postgres, and not `-infinity`.
        assert_eq!(micros(i64::MIN + 1), (i64::MIN + 1).to_be_bytes());
        let json = SyncValue::Json("{}".to_owned());
        assert_eq!(form(json, Type::JSONB).expect("jsonb"), b"\x01{}");
        let nan = form(SyncValue::Double(-0.0), Type::FLOAT8).expect("double");
        assert_eq!(nan, (-0.0f64).to_be_bytes());
        assert!(form(SyncValue::BigInt(1), Type::INT4).is_err());
    }

    #[test]
    fn ct_bridge_new_type_tokens() {
        assert_eq!(logical_to_ddl(LogicalType::Integer), "INTEGER");
        assert_eq!(logical_to_ddl(LogicalType::Text), "TEXT");
        assert_eq!(logical_to_ddl(LogicalType::Bytea), "BYTEA");
        assert_eq!(logical_from_display("integer"), Some(LogicalType::Integer));
        assert_eq!(logical_from_display("text"), Some(LogicalType::Text));
        assert_eq!(logical_from_display("bytea"), Some(LogicalType::Bytea));
        assert_eq!(logical_from_display("smallint"), Some(LogicalType::BigInt));
    }

    #[test]
    fn ct_bridge_bind_new_values() {
        assert_eq!(
            encode(&Value::Int(7), &Type::INT4).as_ref(),
            &7i32.to_be_bytes()
        );
        assert_eq!(
            encode(&Value::Text("hi".into()), &Type::TEXT).as_ref(),
            b"hi"
        );
        assert_eq!(
            encode(&Value::Bytes(vec![0, 255]), &Type::BYTEA).as_ref(),
            &[0u8, 255]
        );
        let micros = Value::TimestampMicros(1_500_000);
        let expected = 1_500_000i64 - 946_684_800_000_000;
        for ty in [Type::TIMESTAMP, Type::TIMESTAMPTZ] {
            assert_eq!(encode(&micros, &ty).as_ref(), &expected.to_be_bytes());
        }
    }
}
