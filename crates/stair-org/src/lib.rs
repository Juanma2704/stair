// SPDX-License-Identifier: Apache-2.0
//! Stair-native organisation document. Decode only.
//!
//! Binding: `impl/phases/phase-7/PHASE7_P7.6_ORG_CONFIG.md` (P7.6 D1–D3, D5, D8, D9, D12).
//! Pure leaf: `serde` + `serde_json` + `thiserror`. No I/O, clock, or `stair-*`.

#![warn(missing_docs)]

mod batch;
mod error;
mod fields;
mod function;
pub mod kinds;
pub mod names;
mod schema;
mod synced;
pub mod view_shape;
mod warning;

pub use batch::{
    BatchInput, BatchWork, Every, FunctionCall, IcebergName, MaterializedView, OrgLogin, Pipeline,
    Refresh, Schedule, SourceTable,
};
pub use error::OrgError;
pub use fields::{FIELDS_MAX_BYTES, Fields, FieldsError, SECRET_KEYS};
pub use function::{
    DefaultEntry, FunctionEntry, FunctionProblem, ParamEntry, ReturnColumn, ReturnsEntry,
    Volatility,
};
pub use schema::document_schema;
pub use synced::{
    ColumnOwner, Resolved, StoredTable, SyncTarget, SyncedRefusal, SyncedTable, resolve,
};
pub use warning::{TableWarning, table_warnings};

use std::borrow::{Borrow, Cow};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// How long a sender waits for a deploy with this limit: twice the limit plus 60 s. It sends
/// the same deploy id again until then (P13.11 D15).
pub fn deploy_wait(limit: Duration) -> Duration {
    limit * 2 + Duration::from_secs(60)
}

/// The whole Stair-native org document.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OrgDocument {
    /// Keyed by source id. Non-empty after a successful decode, unless the document
    /// is a Lake-wave document: `tables` and no `stream` (P12.24 § 4.2 step 1).
    #[serde(default)]
    pub sources: BTreeMap<String, Source>,
    /// Stream product: `{ workflows: [...] }`. Absent when omitted.
    #[serde(default)]
    pub stream: Option<StreamSection>,
    /// Named destinations. Empty when omitted (D8).
    #[serde(default)]
    pub sinks: BTreeMap<SinkId, Sink>,
    /// Plain Stair Tables the Table API writes, keyed by label (P7.6 D14).
    #[serde(default)]
    pub tables: BTreeMap<String, TableEntry>,
    /// Tables to retire, by label and `table_id` (D-CT60). Empty when omitted.
    #[serde(default)]
    pub retire: Vec<RetireEntry>,
    /// Named SQL functions over Operational tables (P12.32). Empty when omitted.
    #[serde(default)]
    pub functions: Vec<FunctionEntry>,
    /// Clocks that start write functions (P12.46 SA2). Empty when omitted.
    #[serde(default)]
    pub schedules: Vec<Schedule>,
    /// Tables that a refresh replaces with a query's result (P12.46 SA7). Empty when omitted.
    #[serde(default)]
    pub materialized_views: Vec<MaterializedView>,
    /// Sets of views with one trigger each (P12.46 SA15). Empty when omitted.
    #[serde(default)]
    pub pipelines: Vec<Pipeline>,
    /// Per-org switches. Every switch is off when omitted.
    #[serde(default)]
    pub settings: Settings,
}

/// Per-org switches. An absent field is off.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct Settings {
    /// Relay this org's Operational tables through CDC. Needs `STAIR_LAKE_LOG=pg`.
    pub cdc: bool,
    /// Log a `read` or `write` entry for each table a sampled request names. Present is on.
    pub traces: Option<Traces>,
}

/// The tracing section (P21.3 D4). It has no field yet.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Traces {}

/// One `retire` entry: the label and the `table_id` the author believes it holds.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RetireEntry {
    /// Table label.
    pub label: String,
    /// Canonical UUID text. Parsed by the controller's admission.
    pub table_id: String,
}

/// One source and the streams it brings.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Source {
    /// Closed: `kafka`.
    #[serde(rename = "type")]
    pub kind: SourceType,
    /// Streams this source brings. Non-empty after a successful decode.
    pub streams: Vec<SourceStream>,
}

/// Closed source type. Only `kafka` is admitted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum SourceType {
    /// Kafka source. The topic is derived by the controller, never authored.
    Kafka,
}

/// One stream under a source. `label` is filled at decode. The topic is derived by the controller.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SourceStream {
    /// Stream identity; second topic component.
    pub name: String,
    /// Authored override; `None` → `{source}_{name}`.
    #[serde(default, rename = "label")]
    authored_label: Option<String>,
    #[serde(skip)]
    label: String,
}

impl SourceStream {
    /// `public` object name: authored `label`, or `{source}_{name}`.
    pub fn label(&self) -> &str {
        &self.label
    }
}

/// Borrowed view of one source stream (P6.1/P6.2 AAD lookup).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SourceStreamRef<'a> {
    /// Source map key.
    pub source: &'a str,
    /// Stream `name`.
    pub name: &'a str,
    /// Resolved label.
    pub label: &'a str,
}

/// `"stream": { "workflows": [...] }`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StreamSection {
    /// Stream workflows. Empty is legal.
    #[serde(default)]
    pub workflows: Vec<StreamWorkflow>,
}

/// One stream workflow: `{ name, tables[] }`. No `triggers`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StreamWorkflow {
    /// Workflow identity.
    pub name: String,
    /// Parse and query tables. Non-empty after a successful decode.
    pub tables: Vec<StreamTable>,
    /// Declared only so a present key can be refused (P2.11 law 8).
    #[serde(default)]
    #[schemars(skip)]
    triggers: Option<Value>,
}

/// One `stream.workflows[].tables[]` row.
///
/// Untagged: parse is selected when `operation` is present, otherwise query.
/// Dispatching on the key (not serde's try-each) keeps inner `deny_unknown_fields`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamTable {
    /// `operation: "parse"` + `from` + `parse_model`.
    Parse(ParseTable),
    /// `query` and no `operation`.
    Query(QueryTable),
}

impl<'de> Deserialize<'de> for StreamTable {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        if value.get("operation").is_some() {
            ParseTable::deserialize(&value)
                .map(Self::Parse)
                .map_err(serde::de::Error::custom)
        } else {
            QueryTable::deserialize(&value)
                .map(Self::Query)
                .map_err(serde::de::Error::custom)
        }
    }
}

impl JsonSchema for StreamTable {
    fn schema_name() -> Cow<'static, str> {
        "StreamTable".into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "oneOf": [
                generator.subschema_for::<ParseTable>(),
                generator.subschema_for::<QueryTable>(),
            ]
        })
    }
}

/// A parse table. Discriminant is `operation: "parse"`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ParseTable {
    /// Table name (`public` object).
    pub name: String,
    /// Wire discriminant.
    pub operation: ParseOp,
    /// Source-stream **label** (`SourceStreamTable.name`).
    pub from: String,
    /// Projection model.
    pub parse_model: ParseModel,
    /// Derive input. Empty is legal on a stream table.
    #[serde(default)]
    pub upsert_constraints: Vec<String>,
}

/// Closed parse operation. Only `"parse"`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ParseOp {
    /// Parse a source-stream payload into columns.
    Parse,
}

/// Parse-model body.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ParseModel {
    /// Optional Kafka-key column name.
    #[serde(default)]
    pub key: Option<String>,
    /// Ordered fields. Not a map: fingerprint-stable.
    pub fields: Vec<ParseField>,
}

/// One projected column of a parse table.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ParseField {
    /// Result column name.
    pub name: String,
    /// One top-level JSON object key.
    pub path: String,
    /// Projection kind. Same eight names and wire spelling as `stair-bridge`.
    pub ty: ParseType,
    /// Default `true`.
    #[serde(default = "default_true")]
    pub required: bool,
    /// P6.1 declaration: the secret name the sink encrypts this field under. The topic
    /// carries the field in plaintext (D-PS6); apply requires a [`SecretName`] that starts
    /// with the org id, one distinct name per table, and no upsert key on it.
    #[serde(default)]
    pub encrypt_key: Option<String>,
}

/// Closed parse-model scalar. Wire spelling matches `stair-bridge::ParseType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Deserialize, JsonSchema, Serialize)]
pub enum ParseType {
    /// `"payload" ->> 'p'` → VARCHAR.
    Str,
    /// `("payload" -> 'p')::BIGINT`.
    Int,
    /// `("payload" -> 'p')::DOUBLE PRECISION`.
    Float,
    /// `("payload" -> 'p')::BOOLEAN`.
    Bool,
    /// `"payload" -> 'p'` → JSONB.
    Json,
    /// `to_timestamp((… ->> 'p')::DOUBLE PRECISION / 1000.0)` → TIMESTAMPTZ.
    UnixMs,
    /// `to_timestamp((… ->> 'p')::DOUBLE PRECISION)` → TIMESTAMPTZ.
    UnixS,
    /// `("payload" ->> 'p')::TIMESTAMPTZ`.
    TimestampTz,
}

/// A stream query table (workflow MV).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QueryTable {
    /// Table name (`public` object).
    pub name: String,
    /// Org SQL. Non-empty after a successful decode.
    pub query: String,
    /// Derive input. Empty is legal on a stream table.
    #[serde(default)]
    pub upsert_constraints: Vec<String>,
}

/// Sink map key. Identity of the destination (D8).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, JsonSchema)]
#[serde(transparent)]
pub struct SinkId(String);

impl SinkId {
    /// Borrow the key.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for SinkId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

/// Closed sink `type`. Wire snake_case.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum SinkKind {
    /// Postgres.
    Postgresql,
    /// Timescale.
    Timescaledb,
    /// Supabase.
    Supabase,
    /// Influx; opaque body; build-time refusal is the worker's.
    Influxdb,
    /// The deployment's egress endpoint (P12.36 A-EG6). No connection fields.
    Webhook,
}

/// Longest [`SecretName`], as the worker's resolver allows.
const SECRET_NAME_MAX_LEN: usize = 128;
/// The [`SecretName`] rule as a schema pattern: dot-separated runs of `[A-Za-z0-9_-]`, so no
/// leading `.` and no `..`; a trailing `.` is allowed, as the parser allows it.
const SECRET_NAME_PATTERN: &str = r"^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)*\.?$";

/// A secret **name**. No literal spelling. 1 to 128 bytes of `[A-Za-z0-9._-]`, no leading
/// `.`, no `..` (P13.7 ticket 12b): the worker reads it as one file name under the org's own
/// secrets folder.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SecretName(String);

impl SecretName {
    /// Parse a bare secret name.
    ///
    /// # Errors
    ///
    /// [`OrgError::SecretNameEmpty`], [`OrgError::SecretNameWhitespace`] or
    /// [`OrgError::SecretNameCharacters`].
    pub fn parse(s: &str) -> Result<Self, OrgError> {
        if s.is_empty() {
            return Err(OrgError::SecretNameEmpty);
        }
        if s.chars().any(char::is_whitespace) {
            return Err(OrgError::SecretNameWhitespace);
        }
        let plain = s.len() <= SECRET_NAME_MAX_LEN
            && !s.starts_with('.')
            && !s.contains("..")
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if !plain {
            return Err(OrgError::SecretNameCharacters);
        }
        Ok(Self(s.to_owned()))
    }

    /// Borrow the name. Never a secret value.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for SecretName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Self::parse(&s).map_err(serde::de::Error::custom)
    }
}

impl JsonSchema for SecretName {
    fn schema_name() -> Cow<'static, str> {
        "SecretName".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "minLength": 1,
            "maxLength": SECRET_NAME_MAX_LEN,
            "pattern": SECRET_NAME_PATTERN
        })
    }
}

/// TLS policy. Wire spellings match `stair-bridge::SslMode`. Default `disabled`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum SslMode {
    /// No TLS.
    #[default]
    Disabled,
    /// Prefer TLS.
    Preferred,
    /// Require TLS.
    Required,
    /// Verify CA.
    #[serde(rename = "verify-ca")]
    VerifyCa,
    /// Verify CA and hostname.
    #[serde(rename = "verify-full")]
    VerifyFull,
}

/// Postgres-wire connection fields (`postgresql` / `timescaledb` / `supabase`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PostgresParams {
    /// Host.
    pub host: String,
    /// Port. Default `5432`.
    #[serde(default = "default_pg_port")]
    pub port: u16,
    /// User.
    pub user: String,
    /// Secret **name**, not a value.
    pub password: SecretName,
    /// Database.
    pub database: String,
    /// Schema. Default `public`. Plain identifier.
    #[serde(default = "default_pg_schema")]
    pub schema: String,
    /// TLS mode. Default `disabled`.
    #[serde(default)]
    pub ssl_mode: SslMode,
}

/// Connection body, selected by [`Sink::kind`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SinkParams {
    /// Postgres wire.
    Postgres(PostgresParams),
    /// Opaque influx body. Build-time refusal is the worker's (D8).
    Influx(Map<String, Value>),
    /// The deployment configures the endpoint and the secret (P12.36 D-EG10). `fields` is
    /// filled from each row by Stair and carried to the endpoint (P14.2 D-OR8).
    Webhook {
        /// The template, checked by `validate_structure`.
        fields: Option<Fields>,
    },
}

/// One named destination. `type` + connection + `exports[]` (D8, D9).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sink {
    /// Closed `type`.
    pub kind: SinkKind,
    /// Connection fields, or an opaque influx body.
    pub params: SinkParams,
    /// Table names this destination takes. Empty is a pause (D8).
    pub exports: Vec<String>,
}

impl<'de> Deserialize<'de> for Sink {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        let mut map = match value {
            Value::Object(m) => m,
            _ => return Err(serde::de::Error::custom("sink must be an object")),
        };
        let ty = match map.remove("type") {
            Some(Value::String(t)) => t,
            _ => return Err(serde::de::Error::missing_field("type")),
        };
        let exports = match map.remove("exports") {
            None => Vec::new(),
            Some(v) => Vec::<String>::deserialize(v).map_err(serde::de::Error::custom)?,
        };
        let (kind, params) = match ty.as_str() {
            "postgresql" => (SinkKind::Postgresql, SinkParams::Postgres(pg_params(map)?)),
            "timescaledb" => (SinkKind::Timescaledb, SinkParams::Postgres(pg_params(map)?)),
            "supabase" => (SinkKind::Supabase, SinkParams::Postgres(pg_params(map)?)),
            "influxdb" => (SinkKind::Influxdb, SinkParams::Influx(map)),
            "webhook" => {
                let fields = match map.remove("fields") {
                    None => None,
                    Some(Value::Object(fields)) => Some(Fields::unchecked(fields)),
                    Some(_) => {
                        return Err(serde::de::Error::custom(
                            "sink type `webhook`: `fields` must be an object",
                        ));
                    }
                };
                if !map.is_empty() {
                    return Err(serde::de::Error::custom(
                        "sink type `webhook` takes no connection fields",
                    ));
                }
                (SinkKind::Webhook, SinkParams::Webhook { fields })
            }
            other => {
                return Err(serde::de::Error::unknown_variant(
                    other,
                    &[
                        "postgresql",
                        "timescaledb",
                        "supabase",
                        "influxdb",
                        "webhook",
                    ],
                ));
            }
        };
        Ok(Self {
            kind,
            params,
            exports,
        })
    }
}

impl JsonSchema for Sink {
    fn schema_name() -> Cow<'static, str> {
        "Sink".into()
    }

    fn json_schema(generator: &mut SchemaGenerator) -> Schema {
        let postgres = PostgresParams::json_schema(generator);
        let mut branches: Vec<Schema> = ["postgresql", "timescaledb", "supabase"]
            .into_iter()
            .map(|kind| tagged_postgres(postgres.clone(), kind))
            .collect();
        let exports = json_schema!({ "type": "array", "items": { "type": "string" } });
        branches.push(json_schema!({
            "type": "object",
            "properties": { "type": { "const": "influxdb" }, "exports": exports },
            "required": ["type"],
        }));
        let fields_limits = format!(
            "Template object. Checked at apply: at most {FIELDS_MAX_BYTES} bytes compact, \
             no secret-named key ({}) at any depth, `{{{{column}}}}` placeholders only.",
            SECRET_KEYS.join(", ")
        );
        branches.push(json_schema!({
            "type": "object",
            "properties": {
                "type": { "const": "webhook" },
                "exports": exports,
                "fields": { "type": "object", "description": fields_limits },
            },
            "required": ["type"],
            "additionalProperties": false,
        }));
        json_schema!({ "oneOf": branches })
    }
}

/// A Postgres-wire branch of [`Sink`]: the connection object plus `type` and `exports`.
fn tagged_postgres(mut branch: Schema, kind: &str) -> Schema {
    let object = branch.ensure_object();
    if let Some(Value::Object(properties)) = object.get_mut("properties") {
        properties.insert("type".to_owned(), serde_json::json!({ "const": kind }));
        properties.insert(
            "exports".to_owned(),
            serde_json::json!({ "type": "array", "items": { "type": "string" } }),
        );
    }
    if let Some(Value::Array(required)) = object.get_mut("required") {
        required.push(Value::String("type".to_owned()));
    }
    branch
}

/// One `tables` entry (P7.6 D14). `external` and `producer` are refused by the closed shape.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TableEntry {
    /// Where the rows live.
    pub kind: TableEntryKind,
    /// Lake only: how a row finds its identity. Absent means the key decides; an Operational
    /// entry carries none (D-RW29).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub write: Option<TableWrite>,
    /// Key columns. Required for a Lake `upsert`, refused for `append_only`; empty on an
    /// Operational table means keyless.
    #[serde(default)]
    pub key: Vec<String>,
    /// Columns in declared order. Non-empty after a successful decode, except with `from`: then
    /// the author's own columns only, and maybe none.
    pub columns: Vec<ColumnEntry>,
    /// Lake only: the column the Iceberg table partitions by (P12.37 D-IC9).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partition: Option<String>,
    /// Operational only: indexes provisioning adds in step 5 (P14.2 PD4). Never dropped.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub indexes: Vec<IndexEntry>,
    /// The dataset of this table, its grant scope (P13.6 D2). Not a Postgres schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset: Option<names::Dataset>,
    /// The old spelling of `dataset`, read by kernel version 5 code only (D2). Never written.
    #[serde(default, skip_serializing)]
    #[schemars(extend("deprecated" = true))]
    pub schema: Option<names::Dataset>,
    /// The source that writes this table (P14.6 D4). Only the source routes write it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin: Option<TableOrigin>,
    /// Operational only: the materialized view that fills this table (P12.48 ST1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// With `from` only: stopped column → refreshed column that takes its edits (P12.48 ST11).
    #[serde(
        default,
        rename = "moveEdits",
        skip_serializing_if = "BTreeMap::is_empty"
    )]
    pub move_edits: BTreeMap<String, String>,
}

/// `origin` on a table entry (P14.6 D4, E3). Absent on every other table.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TableOrigin {
    /// The source id: 8 to 32 lower-case letters and digits.
    pub source: String,
    /// The `user:` or `service:` principal that started the destination. `agent:` names a
    /// source made before API keys (P13.10).
    pub creator: String,
    /// The id of the API key a `service:` creator used. Absent for a secret with no id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}

/// The kernel's principal id cap (`stair_bridge::MAX_PRINCIPAL_ID_BYTES`); this crate is a leaf.
const MAX_PRINCIPAL_ID_BYTES: usize = 128;

impl TableOrigin {
    fn validate(&self, table: &str) -> Result<(), OrgError> {
        let refuse = |reason| OrgError::InvalidOrigin {
            table: table.to_owned(),
            reason,
        };
        let source_ok = (8..=32).contains(&self.source.len())
            && self
                .source
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit());
        if !source_ok {
            return Err(refuse(
                "source must be 8 to 32 lower-case letters and digits",
            ));
        }
        let plain_id = |id: &str| {
            (1..=MAX_PRINCIPAL_ID_BYTES).contains(&id.len())
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
        };
        // `src-` names are the source principals themselves, which create no source.
        let creator_ok = match self.creator.split_once(':') {
            Some(("user" | "agent", id)) => plain_id(id),
            Some(("service", id)) => plain_id(id) && !id.starts_with("src-"),
            _ => false,
        };
        if !creator_ok {
            return Err(refuse(
                "creator must be a user:, service: or agent: principal",
            ));
        }
        let key_ok = self
            .key
            .as_deref()
            .is_none_or(|key| self.creator.starts_with("service:") && is_key_id(key));
        if !key_ok {
            return Err(refuse("key must be the key id of a service: creator"));
        }
        Ok(())
    }
}

/// The form of `stair_bridge::KeyId`, a lowercase hyphenated UUID; this crate is a leaf.
fn is_key_id(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(at, byte)| match at {
            8 | 13 | 18 | 23 => byte == b'-',
            _ => matches!(byte, b'0'..=b'9' | b'a'..=b'f'),
        })
}

impl TableEntry {
    /// `dataset`, else `schema`, else `default`.
    #[must_use]
    pub fn dataset_or_default(&self) -> names::Dataset {
        self.dataset
            .clone()
            .or_else(|| self.schema.clone())
            .unwrap_or_else(names::Dataset::default_dataset)
    }
}

/// One `tables[].indexes` entry: the indexed columns and an optional equality `where`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(deny_unknown_fields)]
pub struct IndexEntry {
    /// Declared columns, in index order. Never empty after a successful decode.
    pub columns: Vec<String>,
    /// Partial index: each declared column must equal its string, integer or boolean value.
    #[serde(default)]
    pub r#where: BTreeMap<String, Value>,
}

/// Closed `tables[].kind`. `external` is reserved (D-CT53) and unknown here.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TableEntryKind {
    /// Postgres relation in the org database.
    Operational,
    /// Kafka stream drained into the lake.
    Lake,
}

impl TableEntryKind {
    fn label(self) -> &'static str {
        match self {
            Self::Operational => "operational",
            Self::Lake => "lake",
        }
    }
}

/// Closed `tables[].write`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TableWrite {
    /// Rows replace the row with the same key.
    #[default]
    Upsert,
    /// Rows only add; identity is the record id.
    AppendOnly,
}

/// One declared column.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ColumnEntry {
    /// Column name.
    pub name: String,
    /// One of the twelve P7.17 § 4 tokens.
    #[serde(rename = "type")]
    pub ty: ColumnType,
    /// Default `true`.
    #[serde(default = "default_true")]
    pub nullable: bool,
}

/// The twelve P7.17 § 4 column tokens, spelled as P7.17 spells them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, JsonSchema, Serialize)]
pub enum ColumnType {
    /// `integer`.
    #[serde(rename = "integer")]
    Integer,
    /// `bigint`.
    #[serde(rename = "bigint")]
    Bigint,
    /// `double precision`.
    #[serde(rename = "double precision")]
    DoublePrecision,
    /// `text`.
    #[serde(rename = "text")]
    Text,
    /// `varchar`.
    #[serde(rename = "varchar")]
    Varchar,
    /// `boolean`.
    #[serde(rename = "boolean")]
    Boolean,
    /// `date`.
    #[serde(rename = "date")]
    Date,
    /// `timestamp`.
    #[serde(rename = "timestamp")]
    Timestamp,
    /// `timestamptz`.
    #[serde(rename = "timestamptz")]
    Timestamptz,
    /// `interval`.
    #[serde(rename = "interval")]
    Interval,
    /// `bytea`.
    #[serde(rename = "bytea")]
    Bytea,
    /// `jsonb`.
    #[serde(rename = "jsonb")]
    Jsonb,
}

impl ColumnType {
    /// Tokens a table can store on every kind (D-CY2).
    pub const SUPPORTED: [ColumnType; 9] = [
        Self::Integer,
        Self::Bigint,
        Self::DoublePrecision,
        Self::Text,
        Self::Varchar,
        Self::Boolean,
        Self::Timestamp,
        Self::Timestamptz,
        Self::Bytea,
    ];

    const ALL: [ColumnType; 12] = [
        Self::Integer,
        Self::Bigint,
        Self::DoublePrecision,
        Self::Text,
        Self::Varchar,
        Self::Boolean,
        Self::Date,
        Self::Timestamp,
        Self::Timestamptz,
        Self::Interval,
        Self::Bytea,
        Self::Jsonb,
    ];

    /// Whether any table kind can store the token.
    pub const fn is_supported(self) -> bool {
        !matches!(self, Self::Date | Self::Interval | Self::Jsonb)
    }

    /// The serde spelling.
    pub fn token(self) -> &'static str {
        match self {
            Self::Integer => "integer",
            Self::Bigint => "bigint",
            Self::DoublePrecision => "double precision",
            Self::Text => "text",
            Self::Varchar => "varchar",
            Self::Boolean => "boolean",
            Self::Date => "date",
            Self::Timestamp => "timestamp",
            Self::Timestamptz => "timestamptz",
            Self::Interval => "interval",
            Self::Bytea => "bytea",
            Self::Jsonb => "jsonb",
        }
    }

    /// The token closest to `unknown` by edit distance, at most 2.
    pub fn nearest(unknown: &str) -> Option<ColumnType> {
        Self::ALL
            .into_iter()
            .map(|ty| (edit_distance(unknown, ty.token()), ty))
            .filter(|(distance, _)| *distance <= 2)
            .min_by_key(|(distance, _)| *distance)
            .map(|(_, ty)| ty)
    }
}

/// The supported tokens, comma separated, for error text.
pub(crate) fn supported_list() -> String {
    let tokens: Vec<&str> = ColumnType::SUPPORTED.iter().map(|ty| ty.token()).collect();
    tokens.join(", ")
}

/// Levenshtein distance over chars; the token set is tiny.
fn edit_distance(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut diagonal = row[0];
        row[0] = i + 1;
        for (j, cb) in b.iter().enumerate() {
            let above = row[j + 1];
            row[j + 1] = (diagonal + usize::from(ca != *cb))
                .min(row[j] + 1)
                .min(above + 1);
            diagonal = above;
        }
    }
    row[b.len()]
}

const DECIMAL_HINT: &str = "decimals are not supported; use bigint minor units or double precision";

/// Hint for an unknown token: the decimal pointer, else the nearest token.
fn token_hint(token: &str) -> Option<String> {
    let lower = token.to_ascii_lowercase();
    if ["numeric", "decimal"]
        .iter()
        .any(|d| lower == *d || lower.starts_with(&format!("{d}(")))
    {
        return Some(DECIMAL_HINT.to_owned());
    }
    ColumnType::nearest(token).map(|ty| format!("did you mean `{}`", ty.token()))
}

/// Raw `tables.*.columns[*].type`: an unknown token
/// names its table and column, which the typed decode cannot (PD-CT1).
fn check_column_tokens(value: &Value) -> Result<(), OrgError> {
    let tables = value.get("tables").and_then(Value::as_object);
    for (table, entry) in tables.into_iter().flatten() {
        let columns = entry.get("columns").and_then(Value::as_array);
        for column in columns.into_iter().flatten() {
            let Some(token) = column.get("type").and_then(Value::as_str) else {
                continue;
            };
            if ColumnType::deserialize(Value::String(token.to_owned())).is_err() {
                let name = column.get("name").and_then(Value::as_str).unwrap_or("?");
                return Err(OrgError::UnknownColumnType {
                    table: table.to_owned(),
                    column: name.to_owned(),
                    token: token.to_owned(),
                    hint: token_hint(token),
                });
            }
        }
    }
    Ok(())
}

/// Raw `lakehouse[]`: an absent or empty array is accepted and dropped; a non-empty
/// array is retired. A non-array value stays and fails typed decode as unknown.
fn refuse_retired_lakehouse(obj: &mut Map<String, Value>) -> Result<(), OrgError> {
    let Some(rows) = obj.get("lakehouse") else {
        return Ok(());
    };
    let Some(rows) = rows.as_array() else {
        return Ok(());
    };
    if !rows.is_empty() {
        return Err(OrgError::RetiredKey {
            key: "lakehouse",
            replacement: "declare a `tables` entry of kind `lake` (P2.11)",
        });
    }
    obj.remove("lakehouse");
    Ok(())
}

/// A stream table never carries `time_column`, even when null or empty, and a stream query
/// table (no `operation`) is refused: it never ran (P12.46 SA12).
fn refuse_retired_stream_keys(value: &Value) -> Result<(), OrgError> {
    let workflows = value.pointer("/stream/workflows").and_then(Value::as_array);
    for workflow in workflows.into_iter().flatten() {
        let tables = workflow.get("tables").and_then(Value::as_array);
        for table in tables.into_iter().flatten() {
            if table
                .as_object()
                .is_some_and(|t| t.contains_key("time_column"))
            {
                return Err(OrgError::RetiredKey {
                    key: "time_column",
                    replacement: "a stream table takes no time column (P2.11)",
                });
            }
            if table.get("query").is_some() && table.get("operation").is_none() {
                return Err(OrgError::RetiredKey {
                    key: "stream.workflows[].tables[].query",
                    replacement: "declare the query in `materialized_views`",
                });
            }
        }
    }
    Ok(())
}

fn pg_params<E: serde::de::Error>(map: Map<String, Value>) -> Result<PostgresParams, E> {
    PostgresParams::deserialize(Value::Object(map)).map_err(E::custom)
}

/// Top-level keys that are refused, each with what to declare instead.
const RETIRED_KEYS: [(&str, &str); 4] = [
    ("events", "declare `sources` and parse tables (P2.11)"),
    (
        "message_models",
        "declare parse tables under `stream` (P2.11)",
    ),
    ("source_topic", "declare `sources` (P2.11)"),
    ("batch", "declare `materialized_views` and `pipelines`"),
];

fn default_true() -> bool {
    true
}

fn default_pg_port() -> u16 {
    5432
}

fn default_pg_schema() -> String {
    "public".to_owned()
}

fn is_plain_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(c) if c.is_ascii_alphabetic() || c == '_' => {
            chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
        }
        _ => false,
    }
}

fn require_ident(name: &str, what: &'static str) -> Result<(), OrgError> {
    if is_plain_identifier(name) {
        Ok(())
    } else {
        Err(OrgError::NotIdentifier {
            what,
            name: name.to_owned(),
        })
    }
}

impl OrgDocument {
    /// Whether the org switched CDC on. Absent is off.
    pub fn cdc(&self) -> bool {
        self.settings.cdc
    }

    /// Sources may be omitted when `stream` is absent.
    fn require_nonempty_sources(&self) -> Result<(), OrgError> {
        if self.sources.is_empty() && self.stream.is_some() {
            Err(OrgError::EmptySources)
        } else {
            Ok(())
        }
    }
}

fn require_source_streams(source_id: &str, source: &Source) -> Result<(), OrgError> {
    require_ident(source_id, "source id")?;
    if source.streams.is_empty() {
        return Err(OrgError::EmptyStreams {
            id: source_id.to_owned(),
        });
    }
    let mut names = BTreeSet::new();
    for stream in &source.streams {
        require_ident(&stream.name, "stream name")?;
        if !names.insert(stream.name.as_str()) {
            return Err(OrgError::DuplicateStreamName {
                id: source_id.to_owned(),
                name: stream.name.clone(),
            });
        }
    }
    Ok(())
}

fn require_no_stream_triggers(triggers: &Option<Value>) -> Result<(), OrgError> {
    if triggers.is_some() {
        Err(OrgError::StreamTriggers)
    } else {
        Ok(())
    }
}

fn require_nonempty_tables(name: &str, count: usize) -> Result<(), OrgError> {
    if count == 0 {
        Err(OrgError::EmptyTables {
            name: name.to_owned(),
        })
    } else {
        Ok(())
    }
}

fn require_parse_fields(parse: &ParseTable) -> Result<(), OrgError> {
    if let Some(key) = &parse.parse_model.key {
        require_ident(key, "parse key")?;
    }
    for field in &parse.parse_model.fields {
        require_ident(&field.name, "parse field name")?;
        if !is_plain_identifier(&field.path) {
            return Err(OrgError::NestedPath {
                name: field.name.clone(),
                path: field.path.clone(),
            });
        }
    }
    Ok(())
}

/// The apply refusals of a Parse table, shared by `validate` and `validate_structure`
/// (P12.2 PA-PS1, PA-PSP1, PA-PSP5; P6.1 PA-P61-2, PA-P61-3). The org prefix needs the org id
/// and is [`OrgDocument::require_org_encrypt_keys`].
fn require_parse_apply_rules(parse: &ParseTable) -> Result<(), OrgError> {
    for column in &parse.upsert_constraints {
        let optional = parse
            .parse_model
            .fields
            .iter()
            .any(|field| !field.required && field.name.eq_ignore_ascii_case(column));
        if optional {
            return Err(OrgError::OptionalUpsertKey {
                table: parse.name.clone(),
                column: column.clone(),
            });
        }
    }
    let mut first_key: Option<&str> = None;
    for field in &parse.parse_model.fields {
        let Some(key) = field.encrypt_key.as_deref() else {
            continue;
        };
        if SecretName::parse(key).is_err() {
            return Err(OrgError::EncryptKeyName {
                table: parse.name.clone(),
                field: field.name.clone(),
            });
        }
        match first_key {
            Some(first) if first != key => {
                return Err(OrgError::MultipleEncryptKeys {
                    table: parse.name.clone(),
                });
            }
            _ => first_key = Some(key),
        }
        if parse.upsert_constraints.is_empty() {
            return Err(OrgError::EncryptedInsertOnce {
                table: parse.name.clone(),
            });
        }
        if let Some(column) = parse
            .upsert_constraints
            .iter()
            .find(|column| column.eq_ignore_ascii_case(&field.name))
        {
            return Err(OrgError::EncryptedUpsertKey {
                table: parse.name.clone(),
                column: column.clone(),
            });
        }
    }
    Ok(())
}

/// `name` is `{org}` and one of `.`, `_`, `-`, then more. Case-insensitive on the org, as the
/// worker's serving-secret rule is.
fn secret_name_belongs_to_org(name: &str, org: &str) -> bool {
    let Some(rest) = name.get(org.len()..) else {
        return false;
    };
    matches!(rest.as_bytes().first(), Some(b'.' | b'_' | b'-'))
        && name[..org.len()].eq_ignore_ascii_case(org)
}

/// PA-PS2: a re-apply keeps every previous field with the same path, type, required flag and
/// `encrypt_key`, and may add only optional fields. The controller feeds `prev` from the
/// stored Parse spec (PA-PSP2).
///
/// # Errors
///
/// [`OrgError::ParseFieldChange`] names the table and the first field in `prev` order that
/// was removed or changed, or else the first added required field.
pub fn check_parse_revision(prev: &ParseTable, next: &ParseTable) -> Result<(), OrgError> {
    let changed = |field: &ParseField| OrgError::ParseFieldChange {
        table: next.name.clone(),
        field: field.name.clone(),
    };
    for before in &prev.parse_model.fields {
        let kept = next
            .parse_model
            .fields
            .iter()
            .find(|f| f.name == before.name);
        if !kept.is_some_and(|after| after == before) {
            return Err(changed(before));
        }
    }
    let added_required = next.parse_model.fields.iter().find(|after| {
        after.required && !prev.parse_model.fields.iter().any(|f| f.name == after.name)
    });
    added_required.map_or(Ok(()), |field| Err(changed(field)))
}

fn require_sink(id: &SinkId, sink: &Sink) -> Result<(), OrgError> {
    require_sink_key(id)?;
    match &sink.params {
        SinkParams::Webhook {
            fields: Some(fields),
        } => fields.check(id.as_str()),
        _ => Ok(()),
    }
}

fn require_sink_key(id: &SinkId) -> Result<(), OrgError> {
    if id.as_str().contains(':') {
        return Err(OrgError::SinkKeyColon {
            name: id.as_str().to_owned(),
        });
    }
    require_ident(id.as_str(), "sink key")
}

fn require_unique_export<'a>(
    seen: &mut BTreeSet<&'a str>,
    sink: &str,
    name: &'a str,
) -> Result<(), OrgError> {
    if seen.insert(name) {
        Ok(())
    } else {
        Err(OrgError::DuplicateExport {
            sink: sink.to_owned(),
            name: name.to_owned(),
        })
    }
}

impl OrgDocument {
    /// The sole authored JSON parser: strict serde shape, retired keys, derived fields.
    ///
    /// Preserves authored name/reference spelling; no legacy namespace validation.
    pub fn parse_authored(json: &str) -> Result<Self, OrgError> {
        let mut value: Value = serde_json::from_str(json)?;
        if let Some(obj) = value.as_object() {
            for (key, replacement) in RETIRED_KEYS {
                if obj.contains_key(key) {
                    return Err(OrgError::RetiredKey { key, replacement });
                }
            }
        }
        refuse_retired_stream_keys(&value)?;
        check_column_tokens(&value)?;
        if let Some(obj) = value.as_object_mut() {
            refuse_retired_lakehouse(obj)?;
        }
        let mut doc: Self = serde_json::from_value(value)?;
        doc.init_source_fields();
        Ok(doc)
    }

    fn init_source_fields(&mut self) {
        for (source_id, source) in &mut self.sources {
            for stream in &mut source.streams {
                stream.label = stream
                    .authored_label
                    .take()
                    .unwrap_or_else(|| format!("{source_id}_{}", stream.name));
            }
        }
    }

    /// Semantic structure/local configuration checks, without NAMES label/ref checks.
    pub fn validate_structure(&self) -> Result<(), OrgError> {
        self.require_nonempty_sources()?;
        for (source_id, source) in &self.sources {
            require_source_streams(source_id, source)?;
        }
        if let Some(stream) = &self.stream {
            stream.validate_structure()?;
        }
        self.validate_views()?;
        self.validate_sink_structure()?;
        self.validate_tables()?;
        function::validate_functions(&self.functions)?;
        self.validate_schedules()?;
        Ok(())
    }

    /// P6.1 gate 4 for Parse (PA-P61-3): every `encrypt_key` starts with `org` and a separator.
    /// Apart from the other Parse refusals because decode has no org id.
    ///
    /// # Errors
    ///
    /// [`OrgError::ForeignEncryptKey`] names the table and field, never the key.
    pub fn require_org_encrypt_keys(&self, org: &str) -> Result<(), OrgError> {
        let tables = self
            .stream
            .iter()
            .flat_map(|section| &section.workflows)
            .flat_map(|workflow| &workflow.tables);
        for table in tables {
            let StreamTable::Parse(parse) = table else {
                continue;
            };
            let foreign = parse.parse_model.fields.iter().find(|field| {
                field
                    .encrypt_key
                    .as_deref()
                    .is_some_and(|key| !secret_name_belongs_to_org(key, org))
            });
            if let Some(field) = foreign {
                return Err(OrgError::ForeignEncryptKey {
                    table: parse.name.clone(),
                    field: field.name.clone(),
                });
            }
        }
        Ok(())
    }

    /// Decode a whole Stair-native org document.
    ///
    /// Retired top-level keys are scanned before `deny_unknown_fields`.
    /// Compatibility wrapper: parse once, then retain today's legacy validation.
    ///
    /// ```
    /// use stair_org::OrgDocument;
    ///
    /// let error = OrgDocument::from_authored(r#"{"static": []}"#).unwrap_err();
    /// assert!(error.to_string().contains("unknown field `static`"));
    /// ```
    pub fn from_authored(json: &str) -> Result<Self, OrgError> {
        let doc = Self::parse_authored(json)?;
        doc.validate()?;
        Ok(doc)
    }

    /// Resolve a source-stream **label**. Unknown → `None`.
    pub fn source_stream(&self, label: &str) -> Option<SourceStreamRef<'_>> {
        for (source, src) in &self.sources {
            for stream in &src.streams {
                if stream.label() == label {
                    return Some(SourceStreamRef {
                        source,
                        name: &stream.name,
                        label: stream.label(),
                    });
                }
            }
        }
        None
    }

    /// Sinks that list `table` in `exports` (D9). Same name in two sinks is legal.
    pub fn exports_of(&self, table: &str) -> impl Iterator<Item = &Sink> {
        self.sinks
            .values()
            .filter(move |sink| sink.exports.iter().any(|name| name == table))
    }

    /// Names that sinks export (D11).
    pub fn republished(&self) -> BTreeSet<&str> {
        self.sinks
            .values()
            .flat_map(|sink| sink.exports.iter().map(String::as_str))
            .collect()
    }

    fn validate(&self) -> Result<(), OrgError> {
        self.require_nonempty_sources()?;
        let mut labels = BTreeSet::new();
        for (source_id, source) in &self.sources {
            require_source_streams(source_id, source)?;
            for stream in &source.streams {
                let label = stream.label();
                require_ident(label, "stream label")?;
                if !labels.insert(label.to_owned()) {
                    return Err(OrgError::DuplicateLabel {
                        label: label.to_owned(),
                    });
                }
            }
        }
        if let Some(stream) = &self.stream {
            stream.validate()?;
        }
        self.validate_views()?;
        self.validate_sinks()?;
        self.validate_tables()?;
        function::validate_functions(&self.functions)?;
        self.validate_schedules()?;
        Ok(())
    }

    /// D14: shape of each `tables` entry, and no name shared with another section.
    /// P13.6 D2, PD30: `dataset` or its old spelling `schema`, never both, must parse as a
    /// [`names::Dataset`].
    fn validate_tables(&self) -> Result<(), OrgError> {
        let (labels, stream_tables) = self.table_namespace();
        let mut taken: BTreeSet<String> = labels
            .into_iter()
            .chain(stream_tables)
            .map(str::to_lowercase)
            .collect();
        for (name, entry) in &self.tables {
            if !taken.insert(name.to_lowercase()) {
                return Err(OrgError::TableNameConflict { name: name.clone() });
            }
            entry.validate(name)?;
            let dataset = match (&entry.dataset, &entry.schema) {
                (Some(_), Some(_)) => {
                    return Err(OrgError::DatasetSpelledTwice {
                        table: name.clone(),
                    });
                }
                (Some(dataset), None) | (None, Some(dataset)) => dataset,
                (None, None) => continue,
            };
            names::Dataset::parse(dataset.as_str()).map_err(|_| OrgError::InvalidDataset {
                table: name.clone(),
                dataset: dataset.as_str().to_owned(),
            })?;
        }
        Ok(())
    }

    fn validate_sink_structure(&self) -> Result<(), OrgError> {
        for (id, sink) in &self.sinks {
            require_sink(id, sink)?;
            let mut seen = BTreeSet::new();
            for name in &sink.exports {
                require_unique_export(&mut seen, id.as_str(), name)?;
            }
        }
        Ok(())
    }

    fn validate_sinks(&self) -> Result<(), OrgError> {
        let (labels, stream_tables) = self.table_namespace();
        for (id, sink) in &self.sinks {
            require_sink(id, sink)?;
            if let SinkParams::Postgres(pg) = &sink.params {
                require_ident(&pg.schema, "schema")?;
            }
            let mut seen = BTreeSet::new();
            for name in &sink.exports {
                require_unique_export(&mut seen, id.as_str(), name)?;
                let mut kinds = Vec::new();
                if labels.contains(name.as_str()) {
                    kinds.push("source-stream label");
                }
                if stream_tables.contains(name.as_str()) {
                    kinds.push("stream table");
                }
                let is_stair_table = self.tables.contains_key(name);
                if is_stair_table {
                    kinds.push("stair table");
                    if sink.kind == SinkKind::Influxdb {
                        return Err(OrgError::InfluxStairTableExport {
                            sink: id.as_str().to_owned(),
                            name: name.clone(),
                        });
                    }
                } else if sink.kind == SinkKind::Webhook && !kinds.is_empty() {
                    return Err(OrgError::IntegrationNonStairExport {
                        sink: id.as_str().to_owned(),
                        name: name.clone(),
                    });
                }
                match kinds.len() {
                    0 => {
                        return Err(OrgError::UnknownExport {
                            sink: id.as_str().to_owned(),
                            name: name.clone(),
                        });
                    }
                    1 => {}
                    _ => {
                        return Err(OrgError::AmbiguousExport {
                            sink: id.as_str().to_owned(),
                            name: name.clone(),
                            kinds: kinds.join(" and "),
                        });
                    }
                }
            }
        }
        Ok(())
    }

    fn table_namespace(&self) -> (BTreeSet<&str>, BTreeSet<&str>) {
        let mut labels = BTreeSet::new();
        for source in self.sources.values() {
            for stream in &source.streams {
                labels.insert(stream.label());
            }
        }
        let mut stream_tables = BTreeSet::new();
        if let Some(stream) = &self.stream {
            for workflow in &stream.workflows {
                for table in &workflow.tables {
                    stream_tables.insert(match table {
                        StreamTable::Parse(parse) => parse.name.as_str(),
                        StreamTable::Query(query) => query.name.as_str(),
                    });
                }
            }
        }
        (labels, stream_tables)
    }
}

/// A non-empty list of distinct, plain columns that a table can store.
fn require_columns(
    name: &str,
    columns: &[ColumnEntry],
    kind: &'static str,
) -> Result<(), OrgError> {
    if columns.is_empty() {
        return Err(OrgError::EmptyColumns {
            name: name.to_owned(),
        });
    }
    check_columns(name, columns, kind)
}

/// Distinct, plain columns that a table can store.
fn check_columns(name: &str, columns: &[ColumnEntry], kind: &'static str) -> Result<(), OrgError> {
    let mut seen = BTreeSet::new();
    for column in columns {
        require_ident(&column.name, "column name")?;
        if !seen.insert(column.name.as_str()) {
            return Err(OrgError::DuplicateColumn {
                name: name.to_owned(),
                column: column.name.clone(),
            });
        }
        if !column.ty.is_supported() {
            return Err(OrgError::UnsupportedColumnType {
                table: name.to_owned(),
                column: column.name.clone(),
                ty: column.ty.token(),
                kind,
            });
        }
    }
    Ok(())
}

impl TableEntry {
    fn validate(&self, name: &str) -> Result<(), OrgError> {
        let table = || name.to_owned();
        // A synced entry lists only its own columns, so `resolve` checks what reads the whole
        // list: the key and the indexes (P12.48 PD5).
        let synced = self.from.is_some();
        if synced && self.kind != TableEntryKind::Operational {
            return Err(OrgError::FromNotOperational { name: table() });
        }
        if !synced && !self.move_edits.is_empty() {
            return Err(OrgError::MoveEditsWithoutFrom { name: table() });
        }
        if synced {
            check_columns(name, &self.columns, self.kind.label())?;
        } else {
            require_columns(name, &self.columns, self.kind.label())?;
            self.validate_key_types(name)?;
        }
        self.validate_partition(name)?;
        if !synced {
            self.validate_indexes(name)?;
        }
        if let Some(origin) = &self.origin {
            origin.validate(name)?;
        }
        match self.write {
            Some(_) if self.kind == TableEntryKind::Operational => {
                return Err(OrgError::OperationalWrite { name: table() });
            }
            Some(TableWrite::AppendOnly) if !self.key.is_empty() => {
                return Err(OrgError::AppendOnlyKey { name: table() });
            }
            Some(TableWrite::Upsert) if self.key.is_empty() => {
                return Err(OrgError::UpsertKey { name: table() });
            }
            _ => {}
        }
        if synced {
            return Ok(());
        }
        self.require_declared_key(name)
    }

    /// The checks of an entry that need its whole column list, for a synced table after
    /// `resolve` has built it.
    pub(crate) fn validate_column_uses(&self, name: &str) -> Result<(), OrgError> {
        self.validate_key_types(name)?;
        self.validate_indexes(name)?;
        self.require_declared_key(name)
    }

    fn validate_key_types(&self, name: &str) -> Result<(), OrgError> {
        let bytea_key = self
            .columns
            .iter()
            .find(|column| column.ty == ColumnType::Bytea && self.key.contains(&column.name));
        match bytea_key {
            Some(column) => Err(OrgError::ByteaKey {
                table: name.to_owned(),
                column: column.name.clone(),
            }),
            None => Ok(()),
        }
    }

    /// The key decides (D-RW29): empty is `AppendOnly`, else `Upsert`. A Lake entry's explicit
    /// `write` has already been checked against its key.
    #[must_use]
    pub fn effective_write(&self) -> TableWrite {
        if self.key.is_empty() {
            TableWrite::AppendOnly
        } else {
            TableWrite::Upsert
        }
    }

    /// D-IC9: a partition column is Lake only, declared, and of a type the shape module can
    /// partition by (`timestamp`, `timestamptz`, `integer`, `bigint`, `varchar`, `text`). A
    /// keyed table is already bucketed by its key, so it adds only a time column.
    fn validate_partition(&self, name: &str) -> Result<(), OrgError> {
        let Some(partition) = &self.partition else {
            return Ok(());
        };
        let refuse = |reason: &'static str| OrgError::BadPartition {
            table: name.to_owned(),
            column: partition.clone(),
            reason,
        };
        if self.kind != TableEntryKind::Lake {
            return Err(refuse("only a lake table partitions"));
        }
        let column = self
            .columns
            .iter()
            .find(|column| column.name == *partition)
            .ok_or_else(|| refuse("not a declared column"))?;
        let is_time = matches!(column.ty, ColumnType::Timestamp | ColumnType::Timestamptz);
        match column.ty {
            _ if self.effective_write() == TableWrite::Upsert
                && !is_time
                && !self.key.contains(partition) =>
            {
                Err(refuse(
                    "a keyed table partitions by its key or one time column",
                ))
            }
            ColumnType::Timestamp
            | ColumnType::Timestamptz
            | ColumnType::Integer
            | ColumnType::Bigint
            | ColumnType::Varchar
            | ColumnType::Text => Ok(()),
            _ => Err(refuse("type cannot partition")),
        }
    }

    /// PD4: indexes belong to an Operational table, list declared columns, and filter on
    /// declared columns with a string, integer or boolean value.
    fn validate_indexes(&self, name: &str) -> Result<(), OrgError> {
        if self.indexes.is_empty() {
            return Ok(());
        }
        let refuse = |reason: String| OrgError::IndexInvalid {
            table: name.to_owned(),
            reason,
        };
        if self.kind != TableEntryKind::Operational {
            return Err(refuse("only an operational table takes indexes".to_owned()));
        }
        let declared = |column: &str| self.columns.iter().any(|entry| entry.name == column);
        for index in &self.indexes {
            if index.columns.is_empty() {
                return Err(refuse("an index lists no columns".to_owned()));
            }
            if let Some(column) = index.columns.iter().find(|column| !declared(column)) {
                return Err(refuse(format!("column `{column}` is not declared")));
            }
            for (column, value) in &index.r#where {
                if !declared(column) {
                    return Err(refuse(format!("where key `{column}` is not declared")));
                }
                if !(value.is_string() || value.is_boolean() || value.is_i64()) {
                    return Err(refuse(format!(
                        "where value of `{column}` must be a string, integer or boolean"
                    )));
                }
            }
        }
        Ok(())
    }

    /// An empty key passes; a non-empty one names declared, non-null columns only.
    fn require_declared_key(&self, name: &str) -> Result<(), OrgError> {
        let declared = self.key.iter().all(|key| {
            self.columns
                .iter()
                .any(|column| column.name == *key && !column.nullable)
        });
        if declared {
            Ok(())
        } else {
            Err(OrgError::KeyColumns {
                name: name.to_owned(),
            })
        }
    }
}

impl StreamSection {
    fn validate(&self) -> Result<(), OrgError> {
        for workflow in &self.workflows {
            require_no_stream_triggers(&workflow.triggers)?;
            require_ident(&workflow.name, "workflow name")?;
            require_nonempty_tables(&workflow.name, workflow.tables.len())?;
            for table in &workflow.tables {
                table.validate()?;
            }
        }
        Ok(())
    }

    fn validate_structure(&self) -> Result<(), OrgError> {
        for workflow in &self.workflows {
            require_no_stream_triggers(&workflow.triggers)?;
            require_nonempty_tables(&workflow.name, workflow.tables.len())?;
            for table in &workflow.tables {
                table.validate_structure()?;
            }
        }
        Ok(())
    }
}

impl StreamTable {
    fn validate(&self) -> Result<(), OrgError> {
        match self {
            Self::Parse(parse) => parse.validate(),
            Self::Query(query) => query.validate(),
        }
    }

    fn validate_structure(&self) -> Result<(), OrgError> {
        match self {
            Self::Parse(parse) => {
                require_parse_fields(parse).and_then(|()| require_parse_apply_rules(parse))
            }
            // Refused at parse (`refuse_retired_stream_keys`).
            Self::Query(_) => Ok(()),
        }
    }
}

impl ParseTable {
    fn validate(&self) -> Result<(), OrgError> {
        require_ident(&self.name, "table name")?;
        require_ident(&self.from, "parse from")?;
        require_parse_fields(self)?;
        require_parse_apply_rules(self)
    }
}

impl QueryTable {
    fn validate(&self) -> Result<(), OrgError> {
        require_ident(&self.name, "table name")
    }
}

#[cfg(test)]
mod tests;
