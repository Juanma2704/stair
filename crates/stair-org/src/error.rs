// SPDX-License-Identifier: Apache-2.0
//! Decode vs exec errors. One type per concern (P7.6 D3).

fn hint_suffix(hint: &Option<String>) -> String {
    hint.as_ref().map_or_else(String::new, |h| format!("; {h}"))
}

/// Why [`crate::OrgDocument::from_authored`] refused the bytes.
#[derive(Debug, thiserror::Error)]
pub enum OrgError {
    /// A key that is no longer part of the document (P2.11 law 1, P12.46 SA12).
    #[error("retired key `{key}` is not a Stair document; {replacement}")]
    RetiredKey {
        /// The first matching key in scan order.
        key: &'static str,
        /// What to declare instead.
        replacement: &'static str,
    },
    /// `stream.workflows[]` declared `triggers` (P2.11 law 8).
    #[error("retired key `stream.workflows[].triggers` is not a Stair document (P2.11)")]
    StreamTriggers,
    /// `password` was empty.
    #[error("secret name is empty")]
    SecretNameEmpty,
    /// `password` contained whitespace.
    #[error("secret name contains whitespace")]
    SecretNameWhitespace,
    /// The name holds a character outside `[A-Za-z0-9._-]`, starts with `.`, contains `..` or
    /// is longer than 128 bytes (P13.7 ticket 12b).
    #[error(
        "secret name must be 1 to 128 of A-Z a-z 0-9 . _ -, not start with '.' and not contain '..'"
    )]
    SecretNameCharacters,
    /// Sink map key contains `:`, which `ServingId` cannot hold.
    #[error("sink key `{name}` contains ':'")]
    SinkKeyColon {
        /// The rejected map key.
        name: String,
    },
    /// An export name is not in the document's table namespace.
    #[error("sink `{sink}`: unknown export `{name}`")]
    UnknownExport {
        /// Sink map key.
        sink: String,
        /// The rejected export name.
        name: String,
    },
    /// The same name appears twice in one sink's `exports`.
    #[error("sink `{sink}`: duplicate export `{name}`")]
    DuplicateExport {
        /// Sink map key.
        sink: String,
        /// The repeated name.
        name: String,
    },
    /// An export name matches more than one of the three table sets (D9).
    #[error("sink `{sink}`: export `{name}` is ambiguous ({kinds})")]
    AmbiguousExport {
        /// Sink map key.
        sink: String,
        /// The colliding name.
        name: String,
        /// The matching kinds, joined with " and ".
        kinds: String,
    },
    /// An `influxdb` sink exports a Lake or Operational table, which only a Postgres-class
    /// sink can receive (P12.36 A-EG6).
    #[error("sink `{sink}`: `influxdb` cannot export the Stair table `{name}`")]
    InfluxStairTableExport {
        /// Sink map key.
        sink: String,
        /// The exported Stair table.
        name: String,
    },
    /// An `webhook` sink exports only Stair tables (P12.36 A-EG6).
    #[error("sink `{sink}`: `webhook` can export only a Stair table, not `{name}`")]
    IntegrationNonStairExport {
        /// Sink map key.
        sink: String,
        /// The exported name.
        name: String,
    },
    /// The controller's edition has no sinks (P13.7 egress E2).
    #[error(
        "sink `{sink}`: sinks are a Stair enterprise feature; remove the `sinks` entry to apply \
         on this server"
    )]
    SinkNotInThisEdition {
        /// Sink map key.
        sink: String,
    },
    /// An `webhook` sink's `fields` object broke a rule (P14.2 OR-L17).
    #[error("sink `{sink}`: `{field}`: {reason}")]
    WebhookFields {
        /// Sink map key.
        sink: String,
        /// Dotted path of the offending value, from `fields`.
        field: String,
        /// What is wrong.
        reason: String,
    },
    /// A `tables` entry declared no columns (P7.6 D14).
    #[error("table `{name}`: columns must not be empty")]
    EmptyColumns {
        /// Table name.
        name: String,
    },
    /// A `tables` entry names one column twice.
    #[error("table `{name}`: duplicate column `{column}`")]
    DuplicateColumn {
        /// Table name.
        name: String,
        /// The repeated column.
        column: String,
    },
    /// A column type token is not one of the twelve (D-CY1).
    #[error(
        "table `{table}` column `{column}`: unknown column type `{token}`{}",
        hint_suffix(.hint)
    )]
    UnknownColumnType {
        /// Table name.
        table: String,
        /// Column name, `?` when the column has none.
        column: String,
        /// The rejected token.
        token: String,
        /// The next step: nearest token or decimal pointer.
        hint: Option<String>,
    },
    /// A token decodes but no table of this kind stores it (D-CY2).
    #[error(
        "table `{table}` column `{column}`: type `{ty}` is not supported on {kind} tables; supported: {}",
        crate::supported_list()
    )]
    UnsupportedColumnType {
        /// Table name.
        table: String,
        /// Column name.
        column: String,
        /// The refused token.
        ty: &'static str,
        /// Table kind label.
        kind: &'static str,
    },
    /// A key column is `bytea` (D-CY2).
    #[error(
        "table `{table}` column `{column}`: a bytea column cannot be a key; use another key column"
    )]
    ByteaKey {
        /// Table name.
        table: String,
        /// Key column name.
        column: String,
    },
    /// An `operational` table declared `write`; its key decides (P12.24 D-RW29).
    #[error("table `{name}`: operational tables have no write field; the key decides")]
    OperationalWrite {
        /// Table name.
        name: String,
    },
    /// A non-empty `key` names an undeclared or nullable column.
    #[error("table `{name}`: key columns must be declared and non-null")]
    KeyColumns {
        /// Table name.
        name: String,
    },
    /// An `append_only` table declared a `key`; its identity is the record id.
    #[error("table `{name}`: append_only takes no key")]
    AppendOnlyKey {
        /// Table name.
        name: String,
    },
    /// A table's `partition` names a column the table cannot partition by (P12.37 D-IC9).
    #[error("table `{table}`: partition column `{column}`: {reason}")]
    BadPartition {
        /// Table name.
        table: String,
        /// The `partition` value as authored.
        column: String,
        /// Fixed reason key.
        reason: &'static str,
    },
    /// A table's `indexes` entry is not one provisioning can build (P14.2 PD4).
    #[error("table `{table}`: indexes: {reason}")]
    IndexInvalid {
        /// Table name.
        table: String,
        /// What is wrong with the entry.
        reason: String,
    },
    /// A table's `origin` names no source id, no `user:`, `service:` or `agent:` creator, or a
    /// bad key id (P14.6 D4, P13.10).
    #[error("table `{table}`: origin: {reason}")]
    InvalidOrigin {
        /// Table name.
        table: String,
        /// Fixed reason key.
        reason: &'static str,
    },
    /// An `upsert` table has no key, or a key column that is undeclared or nullable.
    #[error("table `{name}`: upsert needs a non-empty key of declared, non-null columns")]
    UpsertKey {
        /// Table name.
        name: String,
    },
    /// A table's `dataset` (or its old spelling `schema`) is not a dataset name (P13.6 D2).
    #[error("table `{table}`: dataset `{dataset}` must be 1 to 128 of A-Z, a-z, 0-9, `_`, `-`")]
    InvalidDataset {
        /// Table name.
        table: String,
        /// The dataset as written.
        dataset: String,
    },
    /// A dataset name is refused where no table is known (P13.6 D2).
    #[error("dataset `{dataset}` must be 1 to 128 of A-Z, a-z, 0-9, `_`, `-`")]
    InvalidDatasetName {
        /// The dataset as written.
        dataset: String,
    },
    /// A table entry sets both `dataset` and its old spelling `schema` (P13.6 PD30).
    #[error("table `{table}`: set `dataset` only; `schema` is its old spelling")]
    DatasetSpelledTwice {
        /// Table name.
        table: String,
    },
    /// A table that is not Operational declared `from` (P12.48 ST1).
    #[error("table `{name}`: only an operational table takes `from`")]
    FromNotOperational {
        /// Table name.
        name: String,
    },
    /// A table declared `moveEdits` and no `from` (P12.48 ST11).
    #[error("table `{name}`: `moveEdits` needs `from`")]
    MoveEditsWithoutFrom {
        /// Table name.
        name: String,
    },
    /// A `tables` name is also a source label or stream table.
    #[error("table `{name}` is declared in two sections")]
    TableNameConflict {
        /// Table name as authored.
        name: String,
    },
    /// JSON was not an object or a field had the wrong shape.
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    /// `sources` was present and empty.
    #[error("sources is required")]
    EmptySources,
    /// A source listed no streams.
    #[error("source `{id}`: streams must not be empty")]
    EmptyStreams {
        /// Source map key.
        id: String,
    },
    /// Two streams under one source share `name`.
    #[error("source `{id}`: duplicate stream name {name}")]
    DuplicateStreamName {
        /// Source map key.
        id: String,
        /// Stream `name`.
        name: String,
    },
    /// Two streams (any source) share a label, explicit or derived.
    #[error("duplicate stream label `{label}`")]
    DuplicateLabel {
        /// The colliding label.
        label: String,
    },
    /// A workflow listed no tables.
    #[error("workflow `{name}`: tables must not be empty")]
    EmptyTables {
        /// Workflow `name`.
        name: String,
    },
    /// Two entries of one list share a name (P12.46).
    #[error("duplicate {what} name `{name}`")]
    DuplicateName {
        /// What was being named.
        what: &'static str,
        /// The repeated name.
        name: String,
    },
    /// A materialized view's name is not one a table can have (P12.46 SA7).
    #[error("materialized view {name:?} is not a table name")]
    ViewName {
        /// The rejected name.
        name: String,
    },
    /// A view is listed twice, in one pipeline or in two (P12.46 SA15).
    #[error("materialized view `{view}` is listed twice; a view belongs to exactly one pipeline")]
    ViewListedTwice {
        /// View name.
        view: String,
    },
    /// A view that no pipeline lists (P12.46 SA15).
    #[error("materialized view `{view}` is in no pipeline; a view belongs to exactly one")]
    ViewWithoutPipeline {
        /// View name.
        view: String,
    },
    /// A pipeline lists a name that no view has.
    #[error("pipeline `{pipeline}`: `{view}` is not a materialized view")]
    UnknownView {
        /// Pipeline name.
        pipeline: String,
        /// The listed name.
        view: String,
    },
    /// A pipeline lists no view (P12.46 SA15).
    #[error("pipeline `{pipeline}`: views must not be empty")]
    EmptyPipeline {
        /// Pipeline name.
        pipeline: String,
    },
    /// `on_change` lists no table (P12.46 SA6).
    #[error("pipeline `{pipeline}`: on_change must name a table")]
    OnChangeEmpty {
        /// Pipeline name.
        pipeline: String,
    },
    /// `on_change` names a view (P12.46 SA6).
    #[error(
        "pipeline `{pipeline}`: on_change cannot watch the view `{view}`; put its reader in the \
         same pipeline"
    )]
    OnChangeView {
        /// Pipeline name.
        pipeline: String,
        /// The view.
        view: String,
    },
    /// `on_change` names no declared table.
    #[error("pipeline `{pipeline}`: on_change names `{table}`, which is not under `tables`")]
    OnChangeUnknownTable {
        /// Pipeline name.
        pipeline: String,
        /// The listed name.
        table: String,
    },
    /// `on_change` names an Operational table whose changes nothing reads (P12.46 SA6).
    #[error(
        "pipeline `{pipeline}`: on_change on the operational table `{table}` needs \
         `settings.cdc: true`"
    )]
    OnChangeCdcOff {
        /// Pipeline name.
        pipeline: String,
        /// The table.
        table: String,
    },
    /// A sink exports a view, whose dropped rows the copy would keep (P12.46 SA7).
    #[error("sink `{sink}`: `{view}` is a materialized view, which cannot be exported")]
    ExportsView {
        /// Sink map key.
        sink: String,
        /// The exported name.
        view: String,
    },
    /// A name is not `[A-Za-z_][A-Za-z0-9_]*`.
    #[error("{what} {name:?} is not a plain identifier")]
    NotIdentifier {
        /// What was being named.
        what: &'static str,
        /// The rejected string.
        name: String,
    },
    /// Parse `path` is not one top-level JSON object key.
    #[error("parse field `{name}`: path {path:?} is not a top-level JSON object key")]
    NestedPath {
        /// Parse field `name`.
        name: String,
        /// The rejected path.
        path: String,
    },
    /// A Parse table encrypts a field and declares no `upsert_constraints` (P12.2 PA-PS1).
    #[error("parse table `{table}`: an encrypted field needs upsert_constraints")]
    EncryptedInsertOnce {
        /// Parse table name.
        table: String,
    },
    /// An `upsert_constraints` column is an encrypted field (P12.2 PA-PSP1).
    #[error("parse table `{table}`: upsert column `{column}` is encrypted")]
    EncryptedUpsertKey {
        /// Parse table name.
        table: String,
        /// The `upsert_constraints` entry.
        column: String,
    },
    /// An `upsert_constraints` column is an optional field; a null key would stop the task
    /// at Postgres (P12.2 PA-PSP5).
    #[error("parse table `{table}`: upsert column `{column}` must be a required field")]
    OptionalUpsertKey {
        /// Parse table name.
        table: String,
        /// The `upsert_constraints` entry.
        column: String,
    },
    /// A Parse table names more than one distinct `encrypt_key` (P6.1 PA-P61-2).
    #[error("parse table `{table}`: more than one distinct encrypt_key")]
    MultipleEncryptKeys {
        /// Parse table name.
        table: String,
    },
    /// An `encrypt_key` is empty or has whitespace (P6.1 PA-P61-3).
    #[error("parse table `{table}`, field `{field}`: encrypt_key is not a secret name")]
    EncryptKeyName {
        /// Parse table name.
        table: String,
        /// Field whose `encrypt_key` was refused.
        field: String,
    },
    /// An `encrypt_key` does not start with the org id and a separator (P6.1 PA-P61-3).
    #[error("parse table `{table}`, field `{field}`: encrypt_key does not belong to the org")]
    ForeignEncryptKey {
        /// Parse table name.
        table: String,
        /// Field whose `encrypt_key` was refused.
        field: String,
    },
    /// A re-apply removed or changed a Parse field, or added a required one (P12.2 PA-PS2).
    #[error(
        "parse table `{table}`: field `{field}` changed; retire the table and declare a new one"
    )]
    ParseFieldChange {
        /// Parse table name.
        table: String,
        /// The removed, changed or added-required field.
        field: String,
    },
    /// A `functions` entry is malformed (P12.32 D-SF1).
    #[error("function `{name}`: {problem}")]
    Function {
        /// Function name.
        name: String,
        /// What is wrong.
        problem: crate::FunctionProblem,
    },
}
