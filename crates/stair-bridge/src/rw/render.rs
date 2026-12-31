// SPDX-License-Identifier: Apache-2.0
//! SQL rendering. The only module that constructs statement text.
//!
//! Identifiers are quoted here; callers cannot concatenate SQL. `Statement::sql`
//! is the wire text; `Display` / `Debug` are redacted (`provision-rw-ddl.md` §5).

use std::fmt;

use super::ids::SchemaName;
use super::spec::{
    IcebergConnect, IcebergSinkRender, KafkaConnect, KeyEncode, ParseField, ParseType, RwObjectKind,
};
use crate::ids::{ColumnName, ObjectName, OrgId, TopicName};
use crate::secret::Secret;
use crate::types::{Column, Value};
use crate::write::WriteMode;

/// Rendered SQL. Logs use [`Display`]/[`Debug`] (redacted); the session uses [`Self::sql`].
#[derive(Clone, PartialEq, Eq)]
pub struct Statement {
    sql: String,
    redacted: String,
}

impl Statement {
    /// Wire text, including secret WITH values. Only the session and golden tests
    /// should read this.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Wrap an already-quoted SELECT. Identifiers and literals must already be
    /// quoted; this does not concatenate. [`Display`] / [`Debug`] stay redacted
    /// so a tag value in the wire text cannot leak.
    #[must_use]
    pub fn from_sql(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            redacted: "SELECT".to_owned(),
        }
    }
}

impl fmt::Display for Statement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.redacted)
    }
}

impl fmt::Debug for Statement {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Statement").field(&self.redacted).finish()
    }
}

struct SqlBuf {
    sql: String,
    redacted: String,
}

impl SqlBuf {
    fn new() -> Self {
        Self {
            sql: String::new(),
            redacted: String::new(),
        }
    }

    fn push(&mut self, s: &str) {
        self.sql.push_str(s);
        self.redacted.push_str(s);
    }

    fn push_literal(&mut self, value: &str) {
        let quoted = quote_literal(value);
        self.push(&quoted);
    }

    fn push_secret_literal(&mut self, value: &str) {
        self.sql.push_str(&quote_literal(value));
        self.redacted.push_str("'***'");
    }

    fn push_sql(&mut self, s: &str) {
        self.sql.push_str(s);
    }

    fn push_redacted(&mut self, s: &str) {
        self.redacted.push_str(s);
    }

    fn push_sql_value(&mut self, value: &Value) {
        match value {
            Value::Null => self.push_sql("NULL"),
            Value::Text(s) => self.push_sql(&quote_literal(s)),
            Value::Json(s) => {
                self.push_sql(&quote_literal(s));
                self.push_sql("::jsonb");
            }
            Value::Int(n) => {
                let s = n.to_string();
                self.push_sql(&s);
            }
            Value::BigInt(n) => {
                let s = n.to_string();
                self.push_sql(&s);
            }
            Value::Float(n) => {
                let s = n.to_string();
                self.push_sql(&s);
            }
            Value::Bool(true) => self.push_sql("TRUE"),
            Value::Bool(false) => self.push_sql("FALSE"),
            Value::Timestamptz(millis) => {
                self.push_sql(&quote_literal(&rfc3339_utc_millis(*millis)));
            }
            Value::TimestampMicros(micros) => {
                self.push_sql(&quote_literal(&rfc3339_utc_micros(*micros)));
            }
            Value::Bytes(bytes) => self.push_sql(&bytea_hex(bytes)),
        }
    }

    fn push_value(&mut self, value: &Value) {
        match value {
            Value::Null => self.push("NULL"),
            Value::Text(s) => self.push_literal(s),
            Value::Json(s) => {
                self.push_literal(s);
                self.push("::jsonb");
            }
            Value::Int(n) => {
                let s = n.to_string();
                self.push(&s);
            }
            Value::BigInt(n) => {
                let s = n.to_string();
                self.push(&s);
            }
            Value::Float(n) => {
                let s = n.to_string();
                self.push(&s);
            }
            Value::Bool(true) => self.push("TRUE"),
            Value::Bool(false) => self.push("FALSE"),
            Value::Timestamptz(millis) => {
                self.push_literal(&rfc3339_utc_millis(*millis));
            }
            Value::TimestampMicros(micros) => {
                self.push_literal(&rfc3339_utc_micros(*micros));
            }
            Value::Bytes(bytes) => self.push(&bytea_hex(bytes)),
        }
    }

    fn finish(self) -> Statement {
        Statement {
            sql: self.sql,
            redacted: self.redacted,
        }
    }
}

fn quote_ident(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 2);
    out.push('"');
    for c in name.chars() {
        if c == '"' {
            out.push_str("\"\"");
        } else {
            out.push(c);
        }
    }
    out.push('"');
    out
}

/// Hex-decoded literal; the hex digits need no escaping.
fn bytea_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    let mut out = String::from("decode('");
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out.push_str("', 'hex')");
    out
}

fn quote_literal(value: &str) -> String {
    let mut out = String::with_capacity(value.len() + 2);
    out.push('\'');
    for c in value.chars() {
        if c == '\'' {
            out.push_str("''");
        } else {
            out.push(c);
        }
    }
    out.push('\'');
    out
}

/// Maximum rows in one RisingWave `INSERT`.
///
/// Callers that write more than this must split into multiple statements and
/// issue one [`render_flush`] after the last chunk.
pub const MAX_ROWS_PER_INSERT: usize = 1024;

fn civil_from_unix_days(days: i64) -> (i32, u8, u8) {
    // Howard Hinnant, "chrono-Compatible Low-Level Date Algorithms".
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 }.div_euclid(146_097);
    let doe = (z - era * 146_097) as u32;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = i64::from(yoe) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y as i32, m as u8, d as u8)
}

/// `YYYY-MM-DDTHH:MM:SS` of whole epoch seconds, UTC.
fn utc_seconds(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    let hour = (tod / 3600) as u8;
    let min = ((tod % 3600) / 60) as u8;
    let sec = (tod % 60) as u8;
    let (year, month, day) = civil_from_unix_days(days);
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{min:02}:{sec:02}")
}

/// Epoch milliseconds as RFC-3339 UTC (`+00:00`). Whole seconds omit a
/// fractional part; otherwise three millisecond digits.
fn rfc3339_utc_millis(millis: i64) -> String {
    let base = utc_seconds(millis.div_euclid(1000));
    match millis.rem_euclid(1000) {
        0 => format!("{base}+00:00"),
        sub => format!("{base}.{sub:03}+00:00"),
    }
}

/// Epoch microseconds as RFC-3339 UTC (`+00:00`). Whole seconds omit a
/// fractional part; otherwise six microsecond digits.
fn rfc3339_utc_micros(micros: i64) -> String {
    let base = utc_seconds(micros.div_euclid(1_000_000));
    match micros.rem_euclid(1_000_000) {
        0 => format!("{base}+00:00"),
        sub => format!("{base}.{sub:06}+00:00"),
    }
}

fn safe_ident(name: &str) -> String {
    let s: String = name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    match s.as_bytes().first() {
        Some(b) if b.is_ascii_digit() => {
            let mut prefixed = String::with_capacity(s.len() + 2);
            prefixed.push_str("t_");
            prefixed.push_str(&s);
            prefixed
        }
        _ => s,
    }
}

fn split_name<'a>(fallback_schema: &'a str, name: &'a ObjectName) -> (&'a str, String) {
    match name.as_str().split_once('.') {
        Some((schema, ident)) => (schema, safe_ident(ident)),
        None => (fallback_schema, safe_ident(name.as_str())),
    }
}

fn push_qualified(buf: &mut SqlBuf, schema: SchemaName, name: &ObjectName) {
    let (schema_raw, ident) = split_name(schema.as_str(), name);
    buf.push(&quote_ident(schema_raw));
    buf.push(".");
    buf.push(&quote_ident(&ident));
}

/// `CREATE DATABASE IF NOT EXISTS "{org}"`. Database names are not `_safe_ident`'d.
pub fn render_create_database(org: &OrgId) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE DATABASE IF NOT EXISTS ");
    buf.push(&quote_ident(org.as_str()));
    buf.finish()
}

/// `CREATE SCHEMA IF NOT EXISTS "{schema}"`. Schema names are not `_safe_ident`'d.
pub fn render_create_schema(schema: SchemaName) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE SCHEMA IF NOT EXISTS ");
    buf.push(&quote_ident(schema.as_str()));
    buf.finish()
}

/// `CREATE TABLE IF NOT EXISTS` with column tokens as given (no inference).
pub fn render_create_table(
    schema: SchemaName,
    name: &ObjectName,
    columns: &[Column],
    primary_key: Option<&[ColumnName]>,
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE TABLE IF NOT EXISTS ");
    push_qualified(&mut buf, schema, name);
    buf.push(" (");
    for (i, col) in columns.iter().enumerate() {
        if i > 0 {
            buf.push(", ");
        }
        buf.push(&quote_ident(col.name.as_str()));
        buf.push(" ");
        buf.push(col.ty.as_ddl());
    }
    if let Some(pk) = primary_key.filter(|p| !p.is_empty()) {
        buf.push(", PRIMARY KEY (");
        for (i, col) in pk.iter().enumerate() {
            if i > 0 {
                buf.push(", ");
            }
            buf.push(&quote_ident(col.as_str()));
        }
        buf.push(")");
    }
    buf.push(")");
    buf.finish()
}

/// `ALTER TABLE … ADD COLUMN`.
pub fn render_add_column(schema: SchemaName, name: &ObjectName, column: &Column) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("ALTER TABLE ");
    push_qualified(&mut buf, schema, name);
    buf.push(" ADD COLUMN ");
    buf.push(&quote_ident(column.name.as_str()));
    buf.push(" ");
    buf.push(column.ty.as_ddl());
    buf.finish()
}

/// `ALTER TABLE … ALTER COLUMN … SET DATA TYPE` (widening).
pub fn render_alter_column_type(
    schema: SchemaName,
    name: &ObjectName,
    column: &Column,
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("ALTER TABLE ");
    push_qualified(&mut buf, schema, name);
    buf.push(" ALTER COLUMN ");
    buf.push(&quote_ident(column.name.as_str()));
    buf.push(" SET DATA TYPE ");
    buf.push(column.ty.as_ddl());
    buf.finish()
}

/// `CREATE MATERIALIZED VIEW IF NOT EXISTS` in `public`. `select_sql` is opaque.
pub fn render_stream_workflow_mv(name: &ObjectName, select_sql: &str) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE MATERIALIZED VIEW IF NOT EXISTS ");
    push_qualified(&mut buf, SchemaName::Public, name);
    buf.push(" AS ");
    buf.push(select_sql);
    buf.finish()
}

/// Kafka `CREATE SINK`. Topic is on the spec; credentials on `kafka`.
/// `FORMAT`/`ENCODE` are SQL clauses, never WITH keys.
#[allow(clippy::too_many_arguments)]
pub fn render_kafka_sink(
    name: &ObjectName,
    from: &ObjectName,
    topic: &TopicName,
    columns: &[String],
    upsert: &[String],
    key_encode: Option<KeyEncode>,
    kafka: &KafkaConnect,
    sasl_password: Option<&Secret<String>>,
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE SINK IF NOT EXISTS ");
    push_qualified(&mut buf, SchemaName::Public, name);
    buf.push("\n");
    if columns.is_empty() {
        buf.push("FROM ");
        push_qualified(&mut buf, SchemaName::Public, from);
    } else {
        buf.push("AS SELECT ");
        for (i, frag) in columns.iter().enumerate() {
            if i > 0 {
                buf.push(", ");
            }
            buf.push(frag);
        }
        buf.push(" FROM ");
        push_qualified(&mut buf, SchemaName::Public, from);
    }
    buf.push("\nWITH (\n    connector = 'kafka',\n    topic = ");
    buf.push_value(&Value::Text(topic.as_str().to_owned()));
    buf.push(",\n    properties.bootstrap.server = ");
    buf.push_value(&Value::Text(kafka.bootstrap_servers.clone()));
    if let Some(protocol) = kafka.security_protocol.as_deref() {
        buf.push(",\n    properties.security.protocol = ");
        buf.push_value(&Value::Text(protocol.to_owned()));
    }
    if let Some(mechanism) = kafka.sasl_mechanism.as_deref() {
        buf.push(",\n    properties.sasl.mechanism = ");
        buf.push_value(&Value::Text(mechanism.to_owned()));
    }
    if let Some(username) = kafka.sasl_username.as_deref() {
        buf.push(",\n    properties.sasl.username = ");
        buf.push_value(&Value::Text(username.to_owned()));
    }
    if let Some(password) = sasl_password {
        buf.push(",\n    properties.sasl.password = ");
        buf.push_secret_literal(password.expose());
    }
    if !upsert.is_empty() {
        buf.push(",\n    primary_key = ");
        buf.push_value(&Value::Text(upsert.join(",")));
    }
    buf.push("\n)");
    if upsert.is_empty() {
        buf.push(" FORMAT PLAIN ENCODE JSON");
    } else {
        buf.push(" FORMAT UPSERT ENCODE JSON");
    }
    if let Some(encode) = key_encode {
        buf.push(" KEY ENCODE ");
        buf.push(encode.as_sql());
    }
    buf.finish()
}

fn push_kafka_with(
    buf: &mut SqlBuf,
    topic: &TopicName,
    kafka: &KafkaConnect,
    sasl_password: Option<&Secret<String>>,
) {
    buf.push("WITH (\n    connector = 'kafka',\n    topic = ");
    buf.push_value(&Value::Text(topic.as_str().to_owned()));
    buf.push(",\n    scan.startup.mode = ");
    buf.push_value(&Value::Text("earliest".to_owned()));
    buf.push(",\n    properties.bootstrap.server = ");
    buf.push_value(&Value::Text(kafka.bootstrap_servers.clone()));
    if let Some(protocol) = kafka.security_protocol.as_deref() {
        buf.push(",\n    properties.security.protocol = ");
        buf.push_value(&Value::Text(protocol.to_owned()));
    }
    if let Some(mechanism) = kafka.sasl_mechanism.as_deref() {
        buf.push(",\n    properties.sasl.mechanism = ");
        buf.push_value(&Value::Text(mechanism.to_owned()));
    }
    if let Some(username) = kafka.sasl_username.as_deref() {
        buf.push(",\n    properties.sasl.username = ");
        buf.push_value(&Value::Text(username.to_owned()));
    }
    if let Some(password) = sasl_password {
        buf.push(",\n    properties.sasl.password = ");
        buf.push_secret_literal(password.expose());
    }
}

/// Iceberg `CREATE SOURCE IF NOT EXISTS`. Connector props only; no `s3.*`.
pub fn render_iceberg_source(
    schema: SchemaName,
    name: &ObjectName,
    cold_namespace: &str,
    cold_table: &str,
    connect: &IcebergConnect,
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE SOURCE IF NOT EXISTS ");
    push_qualified(&mut buf, schema, name);
    buf.push("\n");
    push_iceberg_connector(&mut buf, cold_namespace, cold_table, connect);
    buf.push("\n)");
    buf.finish()
}

/// Iceberg `CREATE SINK IF NOT EXISTS … FROM <hot>`.
///
/// Never emits `create_table_if_not_exists`, `write_mode`, `format_version`,
/// or `auto.schema.change`. `from` is the hot staging table, qualified with
/// `schema`.
#[allow(clippy::too_many_arguments)]
pub fn render_iceberg_sink(
    schema: SchemaName,
    name: &ObjectName,
    from: &ObjectName,
    cold_namespace: &str,
    cold_table: &str,
    connect: &IcebergConnect,
    render: &IcebergSinkRender<'_>,
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE SINK IF NOT EXISTS ");
    push_qualified(&mut buf, schema, name);
    buf.push("\nFROM ");
    push_qualified(&mut buf, schema, from);
    buf.push("\n");
    push_iceberg_connector(&mut buf, cold_namespace, cold_table, connect);
    match render.write {
        WriteMode::AppendOnly => {
            buf.push(",\n    type = 'append-only',\n    force_append_only = 'true'");
        }
        WriteMode::Upsert { key } => {
            buf.push(",\n    type = 'upsert'");
            let mut pk = String::new();
            for (i, col) in key.as_slice().iter().enumerate() {
                if i > 0 {
                    pk.push(',');
                }
                pk.push_str(col.as_str());
            }
            buf.push(",\n    primary_key = ");
            buf.push_literal(&pk);
        }
    }
    buf.push(",\n    is_exactly_once = 'true',\n    commit_checkpoint_interval = ");
    buf.push_literal(&render.commit_checkpoint_interval.to_string());
    buf.push(",\n    enable_compaction = 'true',\n    compaction_interval_sec = ");
    buf.push_literal(&render.compaction_interval_secs.to_string());
    buf.push(",\n    compaction.type = 'full',\n    compaction.target_file_size_mb = ");
    buf.push_literal(&render.target_file_size_mb.to_string());
    if matches!(render.write, WriteMode::Upsert { .. })
        && let Some(threshold) = render.delete_files_threshold
    {
        buf.push(",\n    compaction.delete_files_count_threshold = ");
        buf.push_literal(&threshold.to_string());
    }
    buf.push(
        ",\n    enable_snapshot_expiration = 'true',\n    snapshot_expiration_max_age_millis = ",
    );
    buf.push_literal(&render.snapshot_max_age_ms.to_string());
    buf.push(",\n    snapshot_expiration_retain_last = ");
    buf.push_literal(&render.snapshot_retain_last.to_string());
    buf.push("\n)");
    buf.finish()
}

fn push_iceberg_connector(
    buf: &mut SqlBuf,
    cold_namespace: &str,
    cold_table: &str,
    connect: &IcebergConnect,
) {
    buf.push("WITH (\n    connector = 'iceberg',\n    warehouse.path = ");
    buf.push_literal(&connect.warehouse);
    buf.push(",\n    database.name = ");
    buf.push_literal(cold_namespace);
    buf.push(",\n    table.name = ");
    buf.push_literal(cold_table);
    buf.push(",\n    catalog.type = 'rest_rust',\n    catalog.name = ");
    buf.push_literal(&connect.catalog_name);
    buf.push(",\n    catalog.uri = ");
    buf.push_literal(&connect.catalog_uri);
}

fn push_ident_list(buf: &mut SqlBuf, columns: &[ColumnName]) {
    for (i, col) in columns.iter().enumerate() {
        if i > 0 {
            buf.push(", ");
        }
        buf.push(&quote_ident(col.as_str()));
    }
}

/// Kafka key–payload–timestamp `CREATE TABLE IF NOT EXISTS` in `public`.
///
/// No parenthesised column list: `INCLUDE KEY` / `INCLUDE payload` /
/// `INCLUDE timestamp` supply the three columns. Scan starts at `earliest`.
/// [`Display`] redacts SASL password WITH values as `'***'`.
pub fn render_source_stream_table(
    name: &ObjectName,
    topic: &TopicName,
    kafka: &KafkaConnect,
    sasl_password: Option<&Secret<String>>,
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE TABLE IF NOT EXISTS ");
    push_qualified(&mut buf, SchemaName::Public, name);
    buf.push("\nINCLUDE KEY AS ");
    buf.push(&quote_ident("kafka_key"));
    buf.push("\nINCLUDE payload AS ");
    buf.push(&quote_ident("payload"));
    buf.push("\nINCLUDE timestamp AS ");
    buf.push(&quote_ident("arrived_time"));
    buf.push("\n");
    push_kafka_with(&mut buf, topic, kafka, sasl_password);
    buf.push("\n) FORMAT PLAIN ENCODE JSON");
    buf.finish()
}

fn parse_column_ddl(ty: ParseType) -> &'static str {
    match ty {
        ParseType::Str => "VARCHAR",
        ParseType::Int => "BIGINT",
        ParseType::Float => "DOUBLE PRECISION",
        ParseType::Bool => "BOOLEAN",
        ParseType::Json => "JSONB",
        ParseType::UnixMs | ParseType::UnixS | ParseType::TimestampTz => "TIMESTAMPTZ",
    }
}

/// `CREATE TABLE IF NOT EXISTS` for a [`super::spec::RwObjectSpec::ParseTable`].
///
/// Field columns, optional Kafka-key VARCHAR, then `_record_id` VARCHAR as
/// PRIMARY KEY. Not `APPEND ONLY`.
pub fn render_parse_table(
    name: &ObjectName,
    key: Option<&ColumnName>,
    fields: &[ParseField],
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE TABLE IF NOT EXISTS ");
    push_qualified(&mut buf, SchemaName::Public, name);
    buf.push(" (");
    let mut first = true;
    for field in fields {
        push_comma(&mut buf, &mut first);
        buf.push(&quote_ident(field.name.as_str()));
        buf.push(" ");
        buf.push(parse_column_ddl(field.ty));
    }
    if let Some(key_name) = key {
        push_comma(&mut buf, &mut first);
        buf.push(&quote_ident(key_name.as_str()));
        buf.push(" VARCHAR");
    }
    push_comma(&mut buf, &mut first);
    buf.push(&quote_ident("_record_id"));
    buf.push(" VARCHAR, PRIMARY KEY (");
    buf.push(&quote_ident("_record_id"));
    buf.push("))");
    buf.finish()
}

/// `CREATE SINK IF NOT EXISTS … INTO` for a [`super::spec::RwObjectSpec::ParseSink`].
///
/// Internal table write: no Kafka connector, no `blackhole`. Projections and
/// `WHERE` follow D3/G9; `_record_id` is last. `force_append_only` so dump
/// `DELETE` does not retract parse rows (P2.12 D3).
pub fn render_parse_sink(
    name: &ObjectName,
    into: &ObjectName,
    from: &ObjectName,
    key: Option<&ColumnName>,
    fields: &[ParseField],
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("CREATE SINK IF NOT EXISTS ");
    push_qualified(&mut buf, SchemaName::Public, name);
    buf.push(" INTO ");
    push_qualified(&mut buf, SchemaName::Public, into);
    buf.push(" AS SELECT ");
    let mut first = true;
    for field in fields {
        push_comma(&mut buf, &mut first);
        push_parse_projection(&mut buf, field);
    }
    if let Some(key_name) = key {
        push_comma(&mut buf, &mut first);
        buf.push("convert_from(");
        buf.push(&quote_ident("kafka_key"));
        buf.push(", 'UTF8') AS ");
        buf.push(&quote_ident(key_name.as_str()));
    }
    push_comma(&mut buf, &mut first);
    push_record_id(&mut buf, from, fields);
    buf.push(" FROM ");
    push_qualified(&mut buf, SchemaName::Public, from);
    push_parse_where(&mut buf, fields);
    buf.push(" WITH (type = 'append-only', force_append_only = 'true')");
    buf.finish()
}

fn push_payload_get(buf: &mut SqlBuf, path: &str, as_text: bool) {
    buf.push(&quote_ident("payload"));
    buf.push(if as_text { " ->> " } else { " -> " });
    buf.push_literal(path);
}

fn push_jsonb_cast(buf: &mut SqlBuf, path: &str, ty: &str) {
    buf.push("(");
    push_payload_get(buf, path, false);
    buf.push(")::");
    buf.push(ty);
}

fn push_parse_projection(buf: &mut SqlBuf, field: &ParseField) {
    match field.ty {
        ParseType::Str => push_payload_get(buf, &field.path, true),
        ParseType::Json => push_payload_get(buf, &field.path, false),
        ParseType::Int => push_jsonb_cast(buf, &field.path, "BIGINT"),
        ParseType::Float => push_jsonb_cast(buf, &field.path, "DOUBLE PRECISION"),
        ParseType::Bool => push_jsonb_cast(buf, &field.path, "BOOLEAN"),
        ParseType::UnixMs | ParseType::UnixS => {
            buf.push("to_timestamp((");
            push_payload_get(buf, &field.path, true);
            buf.push(")::DOUBLE PRECISION");
            if field.ty == ParseType::UnixMs {
                buf.push(" / 1000.0");
            }
            buf.push(")");
        }
        ParseType::TimestampTz => {
            buf.push("(");
            push_payload_get(buf, &field.path, true);
            buf.push(")::TIMESTAMPTZ");
        }
    }
    buf.push(" AS ");
    buf.push(&quote_ident(field.name.as_str()));
}

fn jsonb_typeof_kind(ty: ParseType) -> Option<&'static str> {
    match ty {
        ParseType::Str | ParseType::TimestampTz => Some("string"),
        ParseType::Int | ParseType::Float | ParseType::UnixMs | ParseType::UnixS => Some("number"),
        ParseType::Bool => Some("boolean"),
        ParseType::Json => None,
    }
}

fn push_jsonb_exists(buf: &mut SqlBuf, path: &str) {
    buf.push("jsonb_exists(");
    buf.push(&quote_ident("payload"));
    buf.push(", ");
    buf.push_literal(path);
    buf.push(")");
}

fn push_jsonb_typeof_in(buf: &mut SqlBuf, path: &str, kind: &str) {
    buf.push("jsonb_typeof(");
    push_payload_get(buf, path, false);
    buf.push(") IN ('");
    buf.push(kind);
    buf.push("','null')");
}

fn push_comma(buf: &mut SqlBuf, first: &mut bool) {
    if !*first {
        buf.push(", ");
    }
    *first = false;
}

fn push_parse_where(buf: &mut SqlBuf, fields: &[ParseField]) {
    let mut first = true;
    for field in fields {
        let kind = jsonb_typeof_kind(field.ty);
        match (field.required, kind) {
            (true, None) => {
                push_where_and(buf, &mut first);
                push_jsonb_exists(buf, &field.path);
            }
            (true, Some(kind)) => {
                push_where_and(buf, &mut first);
                push_jsonb_exists(buf, &field.path);
                push_where_and(buf, &mut first);
                push_jsonb_typeof_in(buf, &field.path, kind);
            }
            (false, Some(kind)) => {
                push_where_and(buf, &mut first);
                buf.push("(NOT ");
                push_jsonb_exists(buf, &field.path);
                buf.push(" OR ");
                push_jsonb_typeof_in(buf, &field.path, kind);
                buf.push(")");
            }
            (false, None) => {}
        }
    }
}

fn push_where_and(buf: &mut SqlBuf, first: &mut bool) {
    if *first {
        buf.push(" WHERE ");
        *first = false;
    } else {
        buf.push(" AND ");
    }
}

fn push_record_id(buf: &mut SqlBuf, from: &ObjectName, fields: &[ParseField]) {
    buf.push("md5(");
    buf.push_literal(from.as_str());
    buf.push(" || ':' || ");
    let encrypts = fields.iter().any(|f| f.encrypt_key.is_some());
    if encrypts {
        buf.push("(");
        buf.push(&quote_ident("payload"));
        for field in fields {
            if field.encrypt_key.is_some() {
                buf.push(" - ");
                buf.push_literal(&field.path);
            }
        }
        buf.push(")::VARCHAR");
    } else {
        buf.push(&quote_ident("payload"));
        buf.push("::VARCHAR");
    }
    buf.push(") AS ");
    buf.push(&quote_ident("_record_id"));
}

/// `DROP … IF EXISTS`. `CASCADE` for tables and materialized views.
pub fn render_drop(kind: RwObjectKind, schema: SchemaName, name: &ObjectName) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("DROP ");
    match kind {
        RwObjectKind::Table => buf.push("TABLE"),
        RwObjectKind::MaterializedView => buf.push("MATERIALIZED VIEW"),
        RwObjectKind::Sink => buf.push("SINK"),
        RwObjectKind::View => buf.push("VIEW"),
        RwObjectKind::Source => buf.push("SOURCE"),
    }
    buf.push(" IF EXISTS ");
    push_qualified(&mut buf, schema, name);
    match kind {
        RwObjectKind::Table | RwObjectKind::MaterializedView => buf.push(" CASCADE"),
        RwObjectKind::Sink | RwObjectKind::View | RwObjectKind::Source => {}
    }
    buf.finish()
}

/// How a completeness-proof row matches hot to the Iceberg source.
#[derive(Debug, Clone, Copy)]
pub enum ColdIdentity<'a> {
    /// Keyed: `s.k = h.k` for each key.
    Keys(&'a [ColumnName]),
    /// Append: every archivable column, `IS NOT DISTINCT FROM`.
    Columns(&'a [ColumnName]),
}

const RW_TIMESTAMP: &str = "_rw_timestamp";

/// `SELECT max(_rw_timestamp)` from the hot table. The column is RisingWave's.
pub fn render_max_rw_timestamp(schema: SchemaName, table: &ObjectName) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("SELECT max(");
    buf.push(&quote_ident(RW_TIMESTAMP));
    buf.push(") FROM ");
    push_qualified(&mut buf, schema, table);
    buf.finish()
}

/// Anti-join count of hot rows at or before `cutoff` missing from the source.
///
/// `cutoff` is a RisingWave `_rw_timestamp` rendered as RFC3339. It is quoted
/// as a literal here; callers do not concatenate it.
pub fn render_completeness(
    hot_schema: SchemaName,
    hot: &ObjectName,
    source_schema: SchemaName,
    source: &ObjectName,
    cutoff: &str,
    identity: ColdIdentity<'_>,
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("SELECT count(*) FROM ");
    push_qualified(&mut buf, hot_schema, hot);
    buf.push(" h WHERE h.");
    buf.push(&quote_ident(RW_TIMESTAMP));
    buf.push(" <= ");
    buf.push_literal(cutoff);
    buf.push("::timestamptz AND NOT EXISTS (SELECT 1 FROM ");
    push_qualified(&mut buf, source_schema, source);
    buf.push(" s WHERE ");
    push_identity(&mut buf, identity);
    buf.push(")");
    buf.finish()
}

fn push_identity(buf: &mut SqlBuf, identity: ColdIdentity<'_>) {
    let (columns, distinct) = match identity {
        ColdIdentity::Keys(columns) => (columns, false),
        ColdIdentity::Columns(columns) => (columns, true),
    };
    for (i, column) in columns.iter().enumerate() {
        if i > 0 {
            buf.push(" AND ");
        }
        let quoted = quote_ident(column.as_str());
        // Parentheses: `IS NOT DISTINCT FROM` binds looser than `AND` on RW 2.8.5.
        buf.push("(s.");
        buf.push(&quoted);
        if distinct {
            buf.push(" IS NOT DISTINCT FROM h.");
        } else {
            buf.push(" = h.");
        }
        buf.push(&quoted);
        buf.push(")");
    }
}

/// Existence probe against `rw_catalog` (RisingWave is the fact).
pub fn render_object_exists(
    kind: RwObjectKind,
    schema: SchemaName,
    name: &ObjectName,
) -> Statement {
    let (rel, alias) = match kind {
        RwObjectKind::Table => ("rw_catalog.rw_tables", "t"),
        RwObjectKind::MaterializedView => ("rw_catalog.rw_materialized_views", "mv"),
        RwObjectKind::Sink => ("rw_catalog.rw_sinks", "sk"),
        RwObjectKind::View => ("rw_catalog.rw_views", "v"),
        RwObjectKind::Source => ("rw_catalog.rw_sources", "src"),
    };
    let (schema_raw, ident) = split_name(schema.as_str(), name);
    let mut buf = SqlBuf::new();
    buf.push("SELECT 1 FROM ");
    buf.push(rel);
    buf.push(" ");
    buf.push(alias);
    buf.push(" JOIN rw_catalog.rw_schemas s ON ");
    buf.push(alias);
    buf.push(".schema_id = s.id WHERE ");
    buf.push(alias);
    buf.push(".name = ");
    buf.push_literal(&ident);
    buf.push(" AND s.name = ");
    buf.push_literal(schema_raw);
    buf.finish()
}

const LEGACY_STREAM1_SCHEMA: &str = "stream1";

fn push_legacy_stream1(buf: &mut SqlBuf, name: &ObjectName) {
    let (_, ident) = split_name(LEGACY_STREAM1_SCHEMA, name);
    buf.push(&quote_ident(LEGACY_STREAM1_SCHEMA));
    buf.push(".");
    buf.push(&quote_ident(&ident));
}

/// `DROP … IF EXISTS` leftover objects in schema `stream1`. Never CREATE.
///
/// `CASCADE` for tables and materialized views, same as [`render_drop`].
pub fn render_drop_legacy_stream1(kind: RwObjectKind, name: &ObjectName) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("DROP ");
    match kind {
        RwObjectKind::Table => buf.push("TABLE"),
        RwObjectKind::MaterializedView => buf.push("MATERIALIZED VIEW"),
        RwObjectKind::Sink => buf.push("SINK"),
        RwObjectKind::View => buf.push("VIEW"),
        RwObjectKind::Source => buf.push("SOURCE"),
    }
    buf.push(" IF EXISTS ");
    push_legacy_stream1(&mut buf, name);
    match kind {
        RwObjectKind::Table | RwObjectKind::MaterializedView => buf.push(" CASCADE"),
        RwObjectKind::Sink | RwObjectKind::View | RwObjectKind::Source => {}
    }
    buf.finish()
}

/// Existence probe against `rw_catalog` for leftover objects in schema `stream1`.
///
/// Same statement shape as [`render_object_exists`]; schema is the literal
/// `stream1`. Never CREATE. Does not take a raw schema argument on
/// [`render_object_exists`].
pub fn render_object_exists_legacy_stream1(kind: RwObjectKind, name: &ObjectName) -> Statement {
    let (rel, alias) = match kind {
        RwObjectKind::Table => ("rw_catalog.rw_tables", "t"),
        RwObjectKind::MaterializedView => ("rw_catalog.rw_materialized_views", "mv"),
        RwObjectKind::Sink => ("rw_catalog.rw_sinks", "sk"),
        RwObjectKind::View => ("rw_catalog.rw_views", "v"),
        RwObjectKind::Source => ("rw_catalog.rw_sources", "src"),
    };
    let (_, ident) = split_name(LEGACY_STREAM1_SCHEMA, name);
    let mut buf = SqlBuf::new();
    buf.push("SELECT 1 FROM ");
    buf.push(rel);
    buf.push(" ");
    buf.push(alias);
    buf.push(" JOIN rw_catalog.rw_schemas s ON ");
    buf.push(alias);
    buf.push(".schema_id = s.id WHERE ");
    buf.push(alias);
    buf.push(".name = ");
    buf.push_literal(&ident);
    buf.push(" AND s.name = ");
    buf.push_literal(LEGACY_STREAM1_SCHEMA);
    buf.finish()
}

/// Multi-row `INSERT`. Literals go in wire text; [`Display`] shows shape only.
///
/// Callers chunk at [`MAX_ROWS_PER_INSERT`]. This renderer prints the rows it
/// is given and does not split them.
pub fn render_insert(
    schema: SchemaName,
    table: &ObjectName,
    columns: &[ColumnName],
    rows: &[Vec<Value>],
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("INSERT INTO ");
    push_qualified(&mut buf, schema, table);
    buf.push(" (");
    for (i, col) in columns.iter().enumerate() {
        if i > 0 {
            buf.push(", ");
        }
        buf.push(&quote_ident(col.as_str()));
    }
    buf.push(") VALUES ");
    for (ri, row) in rows.iter().enumerate() {
        if ri > 0 {
            buf.push_sql(", ");
        }
        buf.push_sql("(");
        for (ci, value) in row.iter().enumerate() {
            if ci > 0 {
                buf.push_sql(", ");
            }
            buf.push_sql_value(value);
        }
        buf.push_sql(")");
    }
    buf.push_redacted("[");
    let n = rows.len();
    buf.push_redacted(&n.to_string());
    buf.push_redacted(" rows]");
    buf.finish()
}

/// `FLUSH` — closes a RisingWave staging batch. No values to redact.
pub fn render_flush() -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("FLUSH");
    buf.finish()
}

/// `ALTER TABLE <schema>.<from> RENAME TO <to>`.
///
/// The target is a bare identifier: RisingWave rejects a qualified one.
pub fn render_rename_table(schema: SchemaName, from: &ObjectName, to: &ObjectName) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("ALTER TABLE ");
    push_qualified(&mut buf, schema, from);
    buf.push(" RENAME TO ");
    let (_, ident) = split_name(schema.as_str(), to);
    buf.push(&quote_ident(&ident));
    buf.finish()
}

/// `INSERT INTO … SELECT … WHERE`. Explicit column list, never `*`.
///
/// `predicate` is already rendered by the caller and interpolated as given.
/// An empty `columns` slice is the caller's contract: this still renders
/// empty lists and never substitutes `*`.
pub fn render_insert_select(
    schema: SchemaName,
    into: &ObjectName,
    from: &ObjectName,
    columns: &[ColumnName],
    predicate: &str,
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("INSERT INTO ");
    push_qualified(&mut buf, schema, into);
    buf.push(" (");
    push_ident_list(&mut buf, columns);
    buf.push(") SELECT ");
    push_ident_list(&mut buf, columns);
    buf.push(" FROM ");
    push_qualified(&mut buf, schema, from);
    buf.push(" WHERE ");
    buf.push(predicate);
    buf.finish()
}

/// `SELECT 1 FROM schema.table WHERE col = 'literal' LIMIT 1`.
///
/// Live visibility probes use this; APPLY does not.
pub fn render_row_exists(
    schema: SchemaName,
    table: &ObjectName,
    column: &ColumnName,
    value: &str,
) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push("SELECT 1 FROM ");
    push_qualified(&mut buf, schema, table);
    buf.push(" WHERE ");
    buf.push(&quote_ident(column.as_str()));
    buf.push(" = ");
    buf.push_literal(value);
    buf.push(" LIMIT 1");
    buf.finish()
}

/// Visible columns of `kind` named `schema.name` from `rw_catalog.rw_columns`.
///
/// Joins through `rw_relations` / `rw_schemas`, filters `relation_type` to
/// `kind`, hides `is_hidden` columns, and orders by `position`. An empty
/// result means that kind is absent (a same-name relation of another kind
/// does not match).
pub fn render_relation_columns(
    kind: RwObjectKind,
    schema: SchemaName,
    name: &ObjectName,
) -> Statement {
    let relation_type = match kind {
        RwObjectKind::Table => "table",
        RwObjectKind::MaterializedView => "materialized view",
        RwObjectKind::Sink => "sink",
        RwObjectKind::View => "view",
        RwObjectKind::Source => "source",
    };
    let (schema_raw, ident) = split_name(schema.as_str(), name);
    let mut buf = SqlBuf::new();
    buf.push(
        "SELECT c.name, c.data_type, c.is_primary_key \
         FROM rw_catalog.rw_columns c \
         JOIN rw_catalog.rw_relations r ON c.relation_id = r.id \
         JOIN rw_catalog.rw_schemas s ON r.schema_id = s.id \
         WHERE r.name = ",
    );
    buf.push_literal(&ident);
    buf.push(" AND s.name = ");
    buf.push_literal(schema_raw);
    buf.push(" AND r.relation_type = ");
    buf.push_literal(relation_type);
    buf.push(" AND c.is_hidden = false ORDER BY c.position");
    buf.finish()
}

/// `information_schema.columns` in ordinal order, including length (discarded at parse).
pub fn render_columns_of(schema: SchemaName, name: &ObjectName) -> Statement {
    let (schema_raw, ident) = split_name(schema.as_str(), name);
    let mut buf = SqlBuf::new();
    buf.push(
        "SELECT column_name, data_type, character_maximum_length \
         FROM information_schema.columns WHERE table_schema = ",
    );
    buf.push_literal(schema_raw);
    buf.push(" AND table_name = ");
    buf.push_literal(&ident);
    buf.push(" ORDER BY ordinal_position");
    buf.finish()
}

/// Live projection of one Iceberg sink's compaction track.
pub fn render_iceberg_compaction_schedule(sink: &ObjectName) -> Statement {
    let mut buf = SqlBuf::new();
    buf.push(
        "SELECT schedule_state, pending_snapshot_count, next_compaction_after_sec, is_triggerable \
         FROM rw_catalog.rw_iceberg_compaction_schedules WHERE sink_name = ",
    );
    buf.push_literal(sink.as_str());
    buf.finish()
}

/// Count of workers flagged `is_iceberg_compactor`.
pub fn render_iceberg_compactor_count() -> Statement {
    Statement::from_sql(
        "SELECT count(*) FROM rw_catalog.rw_worker_nodes WHERE is_iceberg_compactor = TRUE",
    )
}

#[cfg(test)]
#[path = "render_tests.rs"]
mod tests;
