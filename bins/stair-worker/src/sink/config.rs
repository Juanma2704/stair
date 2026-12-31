// SPDX-License-Identifier: Apache-2.0
//! Org-authored sink policy decoded from `SinkConfig.sink_config`.
//!
//! Wire JSON is Stair-native (`snake_case`, deny unknown fields). [`KeySpec`]
//! and [`SchemaPolicy`] have no serde in `stair-sink` — mapping happens here.

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;
use serde_json::{Map, Value};
use stair_bridge::{ColumnName, ObjectName, PgSchema, SecretRef, SslMode};
use stair_sink::{Binding, Bindings, Key, KeySpec, OnTombstone, SchemaPolicy};

/// Why [`OrgSinkConfig::from_sink_config`] rejected the string.
#[derive(Debug, thiserror::Error)]
pub(crate) enum OrgSinkError {
    /// Blank or missing JSON document.
    #[error("sink_config is blank")]
    Blank,
    /// JSON was not an object or a field had the wrong shape.
    #[error("malformed sink_config")]
    Malformed(#[from] serde_json::Error),
    /// A `serving` element was not a JSON object.
    #[error("serving destination must be an object")]
    ServingNotAnObject,
    /// Blank `id` / `host` / `user` / `database` on a serving row.
    #[error("serving destination has blank required field")]
    BlankServingField,
    /// `bridge` absent or blank. Python's key is `<btype>.<instance>`, so the
    /// system type is never implicit.
    #[error("serving destination bridge is required")]
    MissingBridge,
    /// `bridge` is outside `sql_sink`'s owned `BType` set.
    #[error("unknown serving bridge `{name}`")]
    UnknownBridge {
        /// Rejected `bridge` value.
        name: String,
    },
    /// Two serving rows share one `{system}.{id}` name. Python's `bridges` dict
    /// cannot express this; a `Vec` would write every row twice.
    #[error("duplicate serving destination `{name}`")]
    DuplicateDestination {
        /// Qualified name that appeared twice.
        name: String,
    },
    /// Password must be `SecretRef::Named` with a non-empty name.
    #[error("serving password must be a named secret")]
    PasswordNotNamed,
    /// v1 refuses upsert keys; staging must stay append-only.
    #[error("keys.columns is not supported")]
    ColumnsKey,
    /// A sink task config omitted `bindings`.
    #[error("sink_config bindings is required")]
    MissingBindings,
    /// Temporal batch triggers are not wired.
    #[error("trigger_mode temporal is not supported")]
    TemporalTrigger,
    /// `trigger_mode` is not `kafka` or omitted.
    #[error("unknown trigger_mode")]
    UnknownTriggerMode,
    /// Schema name failed the plain-identifier gate.
    #[error("invalid serving schema")]
    InvalidSchema,
    /// Org-authored name is not `{org}` plus `.` / `_` / `-` (PHASE2_SECRETS S3).
    #[error("serving destination `{id}` secret `{name}` is not prefixed by org")]
    ForeignSecret {
        /// Serving destination `id`.
        id: String,
        /// Rejected secret name (not a value).
        name: String,
    },
}

/// System type of one org serving destination.
///
/// Wire strings are `BType` values (`core/config/bridge_model.py:19-41`),
/// narrowed to what `sql_sink` owns (`core/config/service_config.py:28-31`):
/// `risingwave` belongs to `rw_sink`, and staging is Stair infra either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum ServingSystem {
    /// Postgres.
    Postgresql,
    /// Timescale.
    Timescaledb,
    /// Supabase.
    Supabase,
    /// Influx; not Postgres wire.
    Influxdb,
}

impl ServingSystem {
    fn parse(name: &str) -> Option<Self> {
        match name {
            "postgresql" => Some(Self::Postgresql),
            "timescaledb" => Some(Self::Timescaledb),
            "supabase" => Some(Self::Supabase),
            "influxdb" => Some(Self::Influxdb),
            _ => None,
        }
    }

    /// The `BType` value, and the first segment of the qualified name.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Postgresql => "postgresql",
            Self::Timescaledb => "timescaledb",
            Self::Supabase => "supabase",
            Self::Influxdb => "influxdb",
        }
    }
}

/// Connection params, decoded per system the way `_create_sink`
/// (`core/config/sink_config.py:50-58`) picks a model by `type`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServingParams {
    /// Postgres wire: `postgresql`, `timescaledb`, `supabase` — the three
    /// systems `_SQL_STORE_IMPL` maps onto a Postgres bridge class.
    Postgres(PgParams),
    /// A system with no writer in the tree. Its body was never parsed, so the
    /// only thing known about the row is that Stair cannot write it.
    Undecoded,
}

/// Postgres-wire connection params. Password stays a [`SecretRef`] until
/// `factory.build` resolves it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgParams {
    /// Host.
    pub host: String,
    /// Port.
    pub port: u16,
    /// User.
    pub user: String,
    /// Password name until connect.
    pub password: SecretRef,
    /// Database.
    pub database: String,
    /// Schema from the sink row; action sessions pin `public` at connect (D4).
    pub schema: PgSchema,
    /// TLS mode.
    pub ssl_mode: SslMode,
}

/// One org-authored serving destination: Python's `<btype>.<instance>` key and
/// the config model that key selected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServingDestination {
    /// Instance id (`demo_supabase`).
    pub id: String,
    /// System type.
    pub system: ServingSystem,
    /// Decoded params.
    pub params: ServingParams,
    /// Stream table names this destination writes. `None` means every table
    /// (absent wire key). Empty means write nothing (pause).
    pub tables: Option<Vec<String>>,
}

impl ServingDestination {
    /// Python's `qualified_name` — the `bridges` dict key, and the name that
    /// appears in serving errors (`serving_sink.py:155-168,274`).
    pub(crate) fn qualified_name(&self) -> String {
        format!("{}.{}", self.system.as_str(), self.id)
    }
}

/// Decoded `sink_config`. `trigger_mode` is validated and dropped.
///
/// `keys` stays for the current pump. `bindings` is the key policy the new pump reads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct OrgSinkConfig {
    pub(crate) serving: Vec<ServingDestination>,
    pub(crate) keys: KeySpec,
    pub(crate) bindings: Bindings,
    pub(crate) schema_policy: SchemaPolicy,
}

impl OrgSinkConfig {
    /// Decode and validate the org JSON inside `SinkConfig.sink_config`.
    ///
    /// # Errors
    ///
    /// Returns [`OrgSinkError`] when the document is blank, malformed, or
    /// violates the v1 bind (blank listed serving fields, non-PG bridge,
    /// `Columns`, Temporal). Missing `serving` and `serving: []` are legal.
    pub(crate) fn from_sink_config(json: &str) -> Result<Self, OrgSinkError> {
        if json.trim().is_empty() {
            return Err(OrgSinkError::Blank);
        }
        let raw: RawOrgSinkConfig = serde_json::from_str(json)?;
        match raw.trigger_mode.as_deref() {
            None | Some("kafka") => {}
            Some("temporal") => return Err(OrgSinkError::TemporalTrigger),
            Some(_) => return Err(OrgSinkError::UnknownTriggerMode),
        }
        let mut serving = Vec::with_capacity(raw.serving.len());
        let mut seen = BTreeSet::new();
        for dest in raw.serving {
            let dest = ServingDestination::from_value(dest)?;
            let name = dest.qualified_name();
            if !seen.insert(name.clone()) {
                return Err(OrgSinkError::DuplicateDestination { name });
            }
            serving.push(dest);
        }

        let keys = match raw.keys {
            None | Some(RawKeys::None) => KeySpec::None,
            Some(RawKeys::Columns) => return Err(OrgSinkError::ColumnsKey),
        };
        let bindings = match raw.bindings {
            Some(raw) => into_bindings(raw),
            None => return Err(OrgSinkError::MissingBindings),
        };

        let schema_policy = raw
            .schema_policy
            .map(SchemaPolicy::from)
            .unwrap_or_default();

        Ok(Self {
            serving,
            keys,
            bindings,
            schema_policy,
        })
    }

    /// Refuse org-authored named secrets that do not start with `{org}` plus a
    /// separator. Operator-authored names (Provision / Ingest) are not checked
    /// here — this is tenant input only.
    ///
    /// # Errors
    ///
    /// [`OrgSinkError::ForeignSecret`] names the destination id and the rejected
    /// name. [`OrgSinkError::PasswordNotNamed`] if a literal slipped through.
    pub(crate) fn require_org_prefixed_secrets(&self, org: &str) -> Result<(), OrgSinkError> {
        for dest in &self.serving {
            dest.require_org_secret(org)?;
        }
        Ok(())
    }
}

impl ServingDestination {
    /// Read `bridge`, then parse the rest with that system's model. Systems
    /// with no writer keep [`ServingParams::Undecoded`]: refusing them is
    /// construction's job (`_get_bridge_class`), not decode's, so the org's
    /// declared type survives into the built task's error.
    fn from_value(raw: Value) -> Result<Self, OrgSinkError> {
        let Value::Object(mut map) = raw else {
            return Err(OrgSinkError::ServingNotAnObject);
        };
        let bridge = match map.remove("bridge") {
            Some(Value::String(name)) if !name.trim().is_empty() => name,
            _ => return Err(OrgSinkError::MissingBridge),
        };
        let system =
            ServingSystem::parse(&bridge).ok_or(OrgSinkError::UnknownBridge { name: bridge })?;
        let id = match map.remove("id") {
            Some(Value::String(id)) if !id.trim().is_empty() => id,
            _ => return Err(OrgSinkError::BlankServingField),
        };
        let tables = match map.remove("tables") {
            None => None,
            Some(value) => Some(serde_json::from_value::<Vec<String>>(value)?),
        };
        let params = match system {
            ServingSystem::Postgresql | ServingSystem::Timescaledb | ServingSystem::Supabase => {
                ServingParams::Postgres(PgParams::from_map(map)?)
            }
            ServingSystem::Influxdb => ServingParams::Undecoded,
        };
        Ok(Self {
            id,
            system,
            params,
            tables,
        })
    }

    /// Params that were never decoded hold no secret to check; the build-time
    /// refusal is what stops them.
    pub(crate) fn require_org_secret(&self, org: &str) -> Result<(), OrgSinkError> {
        let ServingParams::Postgres(params) = &self.params else {
            return Ok(());
        };
        let SecretRef::Named(name) = &params.password else {
            return Err(OrgSinkError::PasswordNotNamed);
        };
        if secret_name_belongs_to_org(name.as_str(), org) {
            Ok(())
        } else {
            Err(OrgSinkError::ForeignSecret {
                id: self.id.clone(),
                name: name.as_str().to_owned(),
            })
        }
    }
}

impl PgParams {
    fn from_map(map: Map<String, Value>) -> Result<Self, OrgSinkError> {
        let raw: RawPgParams = serde_json::from_value(Value::Object(map))?;
        if raw.host.trim().is_empty()
            || raw.user.trim().is_empty()
            || raw.database.trim().is_empty()
        {
            return Err(OrgSinkError::BlankServingField);
        }
        let password = match raw.password {
            named @ SecretRef::Named(_) => named,
            SecretRef::Literal(_) => return Err(OrgSinkError::PasswordNotNamed),
        };
        let schema = match raw.schema {
            // `SERVING_SCHEMA` (`core/types.py:25`).
            None => PgSchema::public(),
            Some(name) => PgSchema::new(name).map_err(|_| OrgSinkError::InvalidSchema)?,
        };
        Ok(Self {
            host: raw.host,
            port: raw.port.unwrap_or(5432),
            user: raw.user,
            password,
            database: raw.database,
            schema,
            ssl_mode: raw.ssl_mode.unwrap_or(SslMode::Disabled),
        })
    }
}

/// True when `name` starts with `org` (ASCII case-insensitive) followed by
/// `.`, `_`, or `-`. The remainder is not rewritten.
fn secret_name_belongs_to_org(name: &str, org: &str) -> bool {
    let Some(rest) = name.get(org.len()..) else {
        return false;
    };
    let Some(&sep) = rest.as_bytes().first() else {
        return false;
    };
    matches!(sep, b'.' | b'_' | b'-') && name[..org.len()].eq_ignore_ascii_case(org)
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawOrgSinkConfig {
    /// Bodies stay `Value` until `bridge` says which model to apply.
    /// Omitted and `[]` both mean no serving destinations (P2.8 D7).
    #[serde(default)]
    serving: Vec<Value>,
    #[serde(default)]
    keys: Option<RawKeys>,
    #[serde(default)]
    bindings: Option<BTreeMap<String, RawBinding>>,
    #[serde(default)]
    schema_policy: Option<RawSchemaPolicy>,
    #[serde(default)]
    trigger_mode: Option<String>,
}

/// Postgres-wire body, after `bridge` and `id` have been taken off the object.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPgParams {
    host: String,
    #[serde(default)]
    port: Option<u16>,
    user: String,
    password: SecretRef,
    database: String,
    #[serde(default)]
    schema: Option<String>,
    #[serde(default)]
    ssl_mode: Option<SslMode>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawSchemaPolicy {
    #[serde(default = "default_true")]
    auto_add_columns: bool,
    #[serde(default = "default_true")]
    hold_on_breaking: bool,
}

fn default_true() -> bool {
    true
}

impl From<RawSchemaPolicy> for SchemaPolicy {
    fn from(raw: RawSchemaPolicy) -> Self {
        Self {
            auto_add_columns: raw.auto_add_columns,
            hold_on_breaking: raw.hold_on_breaking,
            provisioned: false,
        }
    }
}

/// Wire `keys`: omitted / null / `{ "none": null }` → None; `{ "columns": […] }` refused later.
#[derive(Debug)]
enum RawKeys {
    None,
    /// Decode accepted `columns`. The caller refuses this variant.
    Columns,
}

impl<'de> Deserialize<'de> for RawKeys {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        match value {
            Value::Null => Ok(Self::None),
            Value::Object(map) if map.len() == 1 && map.contains_key("none") => Ok(Self::None),
            Value::Object(map) if map.len() == 1 && map.contains_key("columns") => {
                let cols = map
                    .get("columns")
                    .and_then(Value::as_array)
                    .ok_or_else(|| serde::de::Error::custom("keys.columns must be an array"))?;
                for col in cols {
                    if !col.is_string() {
                        return Err(serde::de::Error::custom(
                            "keys.columns entry must be a string",
                        ));
                    }
                }
                Ok(Self::Columns)
            }
            _ => Err(serde::de::Error::custom("unsupported keys shape")),
        }
    }
}

fn dead_letter() -> OnTombstone {
    OnTombstone::DeadLetter
}

fn on_tombstone<'de, D>(deserializer: D) -> Result<OnTombstone, D::Error>
where
    D: serde::Deserializer<'de>,
{
    match String::deserialize(deserializer)?.as_str() {
        "delete" => Ok(OnTombstone::Delete),
        "dead_letter" => Ok(OnTombstone::DeadLetter),
        _ => Err(serde::de::Error::custom(
            "on_tombstone must be \"delete\" or \"dead_letter\"",
        )),
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBinding {
    key: RawBindingKey,
    #[serde(default = "dead_letter", deserialize_with = "on_tombstone")]
    on_tombstone: OnTombstone,
}

#[derive(Debug)]
enum RawBindingKey {
    Columns(Vec<String>),
    RecordId,
}

impl<'de> Deserialize<'de> for RawBindingKey {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let value = Value::deserialize(deserializer)?;
        match value {
            Value::Array(cols) => {
                let mut out = Vec::with_capacity(cols.len());
                for col in cols {
                    let name = col.as_str().ok_or_else(|| {
                        serde::de::Error::custom("binding key column must be a string")
                    })?;
                    out.push(name.to_owned());
                }
                Ok(Self::Columns(out))
            }
            Value::String(name) if name == "record_id" => Ok(Self::RecordId),
            _ => Err(serde::de::Error::custom(
                "binding key must be a string array or \"record_id\"",
            )),
        }
    }
}

fn into_bindings(raw: BTreeMap<String, RawBinding>) -> Bindings {
    Bindings::new(raw.into_iter().map(|(table, binding)| {
        let key = match binding.key {
            RawBindingKey::Columns(columns) => {
                Key::Columns(columns.into_iter().map(ColumnName::new).collect())
            }
            RawBindingKey::RecordId => Key::RecordId,
        };
        (
            ObjectName::new(table),
            Binding {
                key,
                on_tombstone: binding.on_tombstone,
            },
        )
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn accept(json: &str) -> Result<OrgSinkConfig, OrgSinkError> {
        let Ok(mut value) = serde_json::from_str::<Value>(json) else {
            return OrgSinkConfig::from_sink_config(json);
        };
        if let Some(obj) = value.as_object_mut() {
            obj.entry("bindings")
                .or_insert_with(|| Value::Object(Map::new()));
        }
        OrgSinkConfig::from_sink_config(&value.to_string())
    }

    fn minimal_serving() -> &'static str {
        r#"{
            "serving": [{
                "id": "warehouse",
                "bridge": "postgresql",
                "host": "serving.example",
                "user": "stair",
                "password": { "Named": "org-serving-password" },
                "database": "org_db"
            }]
        }"#
    }

    fn pg_params(dest: &ServingDestination) -> &PgParams {
        match &dest.params {
            ServingParams::Postgres(params) => params,
            ServingParams::Undecoded => {
                panic!("expected Postgres params for {}", dest.system.as_str())
            }
        }
    }

    #[test]
    fn ct_worker_auto_widen_key_refused_by_sink_config() {
        let mut value: Value = serde_json::from_str(minimal_serving()).expect("json");
        value["schema_policy"] = serde_json::json!({ "auto_widen": true });
        assert!(accept(&value.to_string()).is_err());
        value["schema_policy"] = serde_json::json!({ "auto_add_columns": true });
        accept(&value.to_string()).expect("baseline");
    }

    #[test]
    fn omitted_optional_fields_decode_to_defaults() {
        let cfg = accept(minimal_serving()).expect("decode");
        assert_eq!(cfg.serving.len(), 1);
        let params = pg_params(&cfg.serving[0]);
        assert_eq!(params.port, 5432);
        // SERVING_SCHEMA (core/types.py:25).
        assert_eq!(params.schema.as_str(), "public");
        assert_eq!(params.ssl_mode, SslMode::Disabled);
        assert_eq!(cfg.keys, KeySpec::None);
        assert_eq!(cfg.schema_policy, SchemaPolicy::default());
        assert!(cfg.serving[0].tables.is_none());
    }

    #[test]
    fn empty_tables_is_pause() {
        let json = r#"{
            "serving": [{
                "id": "warehouse",
                "bridge": "postgresql",
                "host": "serving.example",
                "user": "stair",
                "password": { "Named": "org-serving-password" },
                "database": "org_db",
                "tables": []
            }]
        }"#;
        let cfg = accept(json).expect("decode");
        assert_eq!(cfg.serving[0].tables.as_deref(), Some([].as_slice()));
    }

    #[test]
    fn listed_tables_decode() {
        let json = r#"{
            "serving": [{
                "id": "warehouse",
                "bridge": "postgresql",
                "host": "serving.example",
                "user": "stair",
                "password": { "Named": "org-serving-password" },
                "database": "org_db",
                "tables": ["piece"]
            }]
        }"#;
        let cfg = accept(json).expect("decode");
        assert_eq!(
            cfg.serving[0].tables.as_deref(),
            Some(["piece".to_owned()].as_slice())
        );
    }

    #[test]
    fn keys_none_object_is_append_only() {
        let json = r#"{
            "serving": [{
                "id": "w",
                "bridge": "postgresql",
                "host": "h",
                "user": "u",
                "password": { "Named": "pw" },
                "database": "db"
            }],
            "keys": { "none": null }
        }"#;
        let cfg = accept(json).expect("decode");
        assert_eq!(cfg.keys, KeySpec::None);
    }

    #[test]
    fn keys_columns_is_error() {
        let json = r#"{
            "serving": [{
                "id": "w",
                "bridge": "postgresql",
                "host": "h",
                "user": "u",
                "password": { "Named": "pw" },
                "database": "db"
            }],
            "keys": { "columns": ["_record_id"] }
        }"#;
        let err = accept(json).expect_err("columns");
        assert!(matches!(err, OrgSinkError::ColumnsKey));
    }

    #[test]
    fn a_retired_batch_triggers_key_is_refused() {
        let json = r#"{
            "serving": [{
                "id": "w",
                "bridge": "postgresql",
                "host": "h",
                "user": "u",
                "password": { "Named": "pw" },
                "database": "db"
            }],
            "batch_triggers": { "Machine_State": ["RootWorkflow"] }
        }"#;
        accept(json).expect_err("batch_triggers left the sink config (A-BS6)");
    }

    #[test]
    fn temporal_trigger_mode_is_error() {
        let json = r#"{
            "serving": [{
                "id": "w",
                "bridge": "postgresql",
                "host": "h",
                "user": "u",
                "password": { "Named": "pw" },
                "database": "db"
            }],
            "trigger_mode": "temporal"
        }"#;
        let err = accept(json).expect_err("temporal");
        assert!(matches!(err, OrgSinkError::TemporalTrigger));
    }

    #[test]
    fn timescaledb_and_supabase_decode_as_postgres_wire() {
        for bridge in ["timescaledb", "supabase"] {
            let json = format!(
                r#"{{
                    "serving": [{{
                        "id": "w",
                        "bridge": "{bridge}",
                        "host": "h",
                        "user": "u",
                        "password": {{ "Named": "pw" }},
                        "database": "db"
                    }}]
                }}"#
            );
            let cfg = accept(&json).expect("decode");
            assert_eq!(cfg.serving[0].system.as_str(), bridge);
            let _ = pg_params(&cfg.serving[0]);
        }
    }

    #[test]
    fn influxdb_decodes_as_its_own_system_with_no_params() {
        // Decode records what the org asked for; refusing it belongs to the
        // writer table (`_get_bridge_class`), not here.
        let json = r#"{
            "serving": [{
                "id": "metrics",
                "bridge": "influxdb",
                "token": { "Named": "acme_influx_token" },
                "bucket": "telemetry"
            }]
        }"#;
        let cfg = accept(json).expect("decode");
        assert_eq!(cfg.serving[0].system, ServingSystem::Influxdb);
        assert_eq!(cfg.serving[0].params, ServingParams::Undecoded);
        assert_eq!(cfg.serving[0].qualified_name(), "influxdb.metrics");
    }

    #[test]
    fn missing_bridge_is_error() {
        let json = r#"{
            "serving": [{
                "id": "w",
                "host": "h",
                "user": "u",
                "password": { "Named": "pw" },
                "database": "db"
            }]
        }"#;
        let err = accept(json).expect_err("no bridge");
        assert!(matches!(err, OrgSinkError::MissingBridge));
    }

    #[test]
    fn bridge_outside_sql_sink_ownership_is_error() {
        // `postgres` is not a BType spelling; `risingwave` is rw_sink's, and
        // staging is infra either way; `redis` is not a table destination.
        for bridge in ["postgres", "risingwave", "redis", ""] {
            let json = format!(
                r#"{{
                    "serving": [{{
                        "id": "w",
                        "bridge": "{bridge}",
                        "host": "h",
                        "user": "u",
                        "password": {{ "Named": "pw" }},
                        "database": "db"
                    }}]
                }}"#
            );
            let err = accept(&json).expect_err(bridge);
            assert!(
                matches!(
                    err,
                    OrgSinkError::UnknownBridge { .. } | OrgSinkError::MissingBridge
                ),
                "{bridge} gave {err:?}"
            );
        }
    }

    #[test]
    fn same_id_under_two_systems_is_allowed_but_a_repeat_is_not() {
        let two = r#"{
            "serving": [
                {"id": "w", "bridge": "postgresql", "host": "h", "user": "u",
                 "password": { "Named": "pw" }, "database": "db"},
                {"id": "w", "bridge": "influxdb"}
            ]
        }"#;
        let cfg = accept(two).expect("distinct systems");
        assert_eq!(cfg.serving.len(), 2);

        let dup = r#"{
            "serving": [
                {"id": "w", "bridge": "postgresql", "host": "h", "user": "u",
                 "password": { "Named": "pw" }, "database": "db"},
                {"id": "w", "bridge": "postgresql", "host": "h2", "user": "u",
                 "password": { "Named": "pw" }, "database": "db"}
            ]
        }"#;
        let err = accept(dup).expect_err("duplicate");
        match err {
            OrgSinkError::DuplicateDestination { name } => assert_eq!(name, "postgresql.w"),
            other => panic!("expected DuplicateDestination, got {other:?}"),
        }
    }

    #[test]
    fn empty_serving_is_legal() {
        let cfg = accept(r#"{"serving":[]}"#).expect("empty");
        assert!(cfg.serving.is_empty());
    }

    #[test]
    fn missing_serving_key_is_legal() {
        let cfg = accept(r#"{"keys":{"none":null}}"#).expect("missing");
        assert!(cfg.serving.is_empty());
        assert_eq!(cfg.keys, KeySpec::None);
    }

    #[test]
    fn blank_field_on_listed_destination_is_error() {
        let json = r#"{
            "serving": [{
                "id": "",
                "bridge": "postgresql",
                "host": "h",
                "user": "u",
                "password": { "Named": "pw" },
                "database": "db"
            }]
        }"#;
        let err = accept(json).expect_err("blank id");
        assert!(matches!(err, OrgSinkError::BlankServingField));
    }

    #[test]
    fn blank_sink_config_is_error() {
        let err = accept("  ").expect_err("blank");
        assert!(matches!(err, OrgSinkError::Blank));
    }

    #[test]
    fn acme_prefixed_name_belongs_to_org() {
        assert!(secret_name_belongs_to_org("acme_serving_pw", "acme"));
        assert!(secret_name_belongs_to_org("acme.serving-pw", "acme"));
        assert!(secret_name_belongs_to_org("acme-serving_pw", "acme"));
        assert!(secret_name_belongs_to_org("ACME_serving_pw", "acme"));
    }

    #[test]
    fn foreign_or_unseparated_name_does_not_belong_to_org() {
        assert!(!secret_name_belongs_to_org("globex_serving_pw", "acme"));
        assert!(!secret_name_belongs_to_org("acmeserving", "acme"));
        assert!(!secret_name_belongs_to_org("acme", "acme"));
    }

    #[test]
    fn require_org_prefixed_secrets_names_destination_and_rejected_name() {
        let json = r#"{
            "serving": [{
                "id": "warehouse",
                "bridge": "postgresql",
                "host": "h",
                "user": "u",
                "password": { "Named": "globex_serving_pw" },
                "database": "db"
            }]
        }"#;
        let cfg = accept(json).expect("decode");
        let err = cfg
            .require_org_prefixed_secrets("acme")
            .expect_err("foreign");
        match err {
            OrgSinkError::ForeignSecret { id, name } => {
                assert_eq!(id, "warehouse");
                assert_eq!(name, "globex_serving_pw");
            }
            other => panic!("expected ForeignSecret, got {other:?}"),
        }
    }

    #[test]
    fn refuse_sink_config_without_bindings() {
        let err = OrgSinkConfig::from_sink_config(r#"{"serving":[]}"#).expect_err("omitted");
        assert!(matches!(err, OrgSinkError::MissingBindings));
        let err = OrgSinkConfig::from_sink_config(r#"{"bindings":null}"#).expect_err("null");
        assert!(matches!(err, OrgSinkError::MissingBindings));

        let cfg = OrgSinkConfig::from_sink_config(
            r#"{"bindings":{"orders":{"key":["id"]},"events":{"key":"record_id"}}}"#,
        )
        .expect("bindings");
        assert_eq!(
            cfg.bindings.get(&ObjectName::new("orders")).map(|b| &b.key),
            Some(&Key::Columns(vec![ColumnName::new("id")]))
        );
        assert_eq!(
            cfg.bindings.get(&ObjectName::new("events")).map(|b| &b.key),
            Some(&Key::RecordId)
        );
        assert_eq!(
            cfg.bindings
                .get(&ObjectName::new("orders"))
                .map(|binding| binding.on_tombstone),
            Some(OnTombstone::DeadLetter)
        );

        let err = OrgSinkConfig::from_sink_config(r#"{"bindings":{"orders":{"key":"id"}}}"#)
            .expect_err("shape");
        assert!(matches!(err, OrgSinkError::Malformed(_)));
    }

    #[test]
    fn on_tombstone_delete_decodes_and_unknown_is_malformed() {
        let cfg = OrgSinkConfig::from_sink_config(
            r#"{"bindings":{"orders":{"key":["id"],"on_tombstone":"delete"}}}"#,
        )
        .expect("delete");
        assert_eq!(
            cfg.bindings
                .get(&ObjectName::new("orders"))
                .map(|binding| binding.on_tombstone),
            Some(OnTombstone::Delete)
        );
        let explicit = OrgSinkConfig::from_sink_config(
            r#"{"bindings":{"orders":{"key":["id"],"on_tombstone":"dead_letter"}}}"#,
        )
        .expect("dead letter");
        assert_eq!(
            explicit
                .bindings
                .get(&ObjectName::new("orders"))
                .map(|binding| binding.on_tombstone),
            Some(OnTombstone::DeadLetter)
        );
        let err = OrgSinkConfig::from_sink_config(
            r#"{"bindings":{"orders":{"key":["id"],"on_tombstone":"drop"}}}"#,
        )
        .expect_err("unknown");
        assert!(matches!(err, OrgSinkError::Malformed(_)));
    }
}
